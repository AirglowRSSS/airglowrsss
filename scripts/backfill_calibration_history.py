#!/usr/bin/env python
"""
Build the laser calibration history (calibration_history.py) from existing results.

For one instrument it lists {RESULTS_PATH}/{YYYY}/{instrument}_*.npz, downloads
one npz per night (the red line if present; the laser fit does not depend on
the sky line), summarizes its laser calibration, and gates each night against
the nights before it, in date order. Zenith-reference nights have no laser
calibration and are skipped. Records already stored before --start seed the
gates.

Without --write it is a dry run: nothing is written to the bucket; it prints
each record's gate result, the calibration breaks found, and a summary. With
--write it uploads {prefix}/{instrument}/{YYYY}/{instrument}_{site}_{date}.json;
dates that already have a record are kept unless --overwrite.

Usage:
    python scripts/backfill_calibration_history.py --instrument minime05 --start 20220101 --end 20261207
    python scripts/backfill_calibration_history.py --instrument minime05 --start 20220101 --end 20261207 --write
"""
import argparse
import logging
import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

import boto3
import numpy as np
from dotenv import load_dotenv

from airglow import calibration_history, fpi_names

logger = logging.getLogger("backfill_calibration_history")


def list_keys(client, bucket, prefix):
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


def night_npz(keys, instrument):
    """{(site, date): key}, one npz per night, preferring the red line."""
    rank = {"red": 0, "green": 1, None: 2}
    best = {}
    for k in keys:
        name = os.path.basename(k)
        if not name.endswith(".npz"):
            continue
        parts = name[:-4].split("_")
        if len(parts) < 3 or parts[0] != instrument or not parts[2].isdigit() or len(parts[2]) != 8:
            continue
        site, date = parts[1], parts[2]
        r = rank.get(fpi_names.line_of_basename(name[:-4]), 2)
        if (site, date) not in best or r < best[(site, date)][0]:
            best[(site, date)] = (r, k)
    return {sd: k for sd, (r, k) in best.items()}


def summarize_key(client, bucket, key, instrument, site, date, workdir):
    local = os.path.join(workdir, os.path.basename(key))
    client.download_file(Bucket=bucket, Key=key, Filename=local)
    try:
        with np.load(local, allow_pickle=True) as data:
            results = data["FPI_Results"].reshape(-1)[0]
        return calibration_history.summarize(results, instrument, site, date, source=os.path.basename(key))
    finally:
        os.remove(local)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--instrument", required=True)
    p.add_argument("--start", required=True, help="YYYYMMDD")
    p.add_argument("--end", required=True, help="YYYYMMDD (inclusive)")
    p.add_argument("--prefix", default=calibration_history.PREFIX)
    p.add_argument("--write", action="store_true", help="Upload the records (default: dry run)")
    p.add_argument("--overwrite", action="store_true", help="Replace records that already exist")
    p.add_argument("--workers", type=int, default=6)
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(args.env)
    bucket = os.environ["DEST_BUCKET"]
    results_path = os.environ["RESULTS_PATH"]
    client = boto3.client(
        "s3", endpoint_url=os.environ["AWS_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )
    if not args.write:
        logger.info("Dry run: nothing will be written to the bucket")

    instr = args.instrument
    y0, y1 = int(args.start[:4]), int(args.end[:4])
    keys = []
    for y in range(y0, y1 + 1):
        keys += list_keys(client, bucket, f"{results_path}/{y}/{instr}_")
    nights = {sd: k for sd, k in night_npz(keys, instr).items() if args.start <= sd[1] <= args.end}
    logger.info(f"{len(nights)} nights with results for {instr}")

    existing = calibration_history.list_dates(client, bucket, instr, range(y0 - 2, y1 + 1), args.prefix)
    seed = [r for d, k in sorted(existing.items()) if d < args.start
            for r in [calibration_history.get_record(client, bucket, k)] if r][-calibration_history.CHI_WINDOW:]

    with tempfile.TemporaryDirectory() as workdir:
        def work(item):
            (site, date), key = item
            try:
                return date, summarize_key(client, bucket, key, instr, site, date, workdir), None
            except Exception as e:
                return date, None, f"{key}: {e}"
        with ThreadPoolExecutor(args.workers) as ex:
            summaries = list(ex.map(work, sorted(nights.items(), key=lambda kv: kv[0][1])))

    records, history = {}, list(seed)
    n_zenith = 0
    for date, rec, err in sorted(summaries, key=lambda t: t[0]):
        if err:
            logger.warning(f"{date}: could not read ({err})")
            continue
        if rec is None:
            n_zenith += 1
            continue
        rec, amended = calibration_history.evaluate(rec, history)
        if amended is not None:
            history = [amended if h["date"] == amended["date"] else h for h in history]
            records[amended["date"]] = amended
            logger.info(f"{amended['date']}: re-marked as a one-night outlier (not a break)")
        history.append(rec)
        records[date] = rec
        g = rec["gate"]
        logger.info(f"{date} {rec['site']}: n_laser={rec['n_laser']} centre=({rec['center'][0]:.2f}, "
                    f"{rec['center'][1]:.2f}) gate={'pass' if g['passed'] else 'FAIL ' + ','.join(g['reasons'])}"
                    f"{'  BREAK' if rec['break'] else ''}")

    recs = [records[d] for d in sorted(records)]
    breaks = [r["date"] for r in recs if r["break"]]
    n_pass = sum(r["gate"]["passed"] for r in recs)
    logger.info(f"{len(recs)} laser nights ({n_pass} passed the gates, {len(recs) - n_pass} failed); "
                f"{n_zenith} zenith-reference nights skipped; breaks: {breaks or 'none'}")

    if args.write:
        n = 0
        for r in recs:
            if not args.overwrite and r["date"] in existing:
                continue
            calibration_history.put_record(client, bucket, r, args.prefix)
            n += 1
        logger.info(f"{n} records written under {args.prefix}/{instr}/")


if __name__ == "__main__":
    sys.exit(main())
