#!/usr/bin/env python
"""
Fill the cloud baseline history (cloud_baseline.py) for past dates.

For each date in the range it downloads cloudsensor/{site}/{YYYY}/Cloud_{site}_{date}.txt,
summarizes its night-time readings and, with --write, uploads the summary to
{prefix}/{site}/{YYYY}/Cloud_{site}_{date}.json. Without --write it is a dry run:
nothing is written to the bucket, and it prints each summary and the resulting
30-file baselines.

Dates whose summary already exists are skipped unless --overwrite.

Usage:
    python scripts/backfill_cloud_baseline.py --site uao --start 20220101 --end 20261207
    python scripts/backfill_cloud_baseline.py --site uao --start 20220101 --end 20261207 --write
"""
import argparse
import logging
import os
import sys
import tempfile
from datetime import datetime, timedelta

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

from airglow import cloud_baseline, fpiinfo

logger = logging.getLogger("backfill_cloud_baseline")


def cloud_keys(site, date):
    """Keys to try for one date's cloud file: its own year, then (for Jan 1) the
    previous year, where unzip_chunked_archive may have stored it."""
    d = datetime.strptime(date, "%Y%m%d")
    keys = [f"cloudsensor/{site}/{d:%Y}/Cloud_{site}_{date}.txt"]
    if d.month == 1 and d.day == 1:
        keys.append(f"cloudsensor/{site}/{d.year - 1}/Cloud_{site}_{date}.txt")
    return keys


def exists(client, bucket, key):
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def summarize_date(client, bucket, site, date, site_info, workdir):
    for key in cloud_keys(site, date):
        local = os.path.join(workdir, os.path.basename(key))
        try:
            client.download_file(Bucket=bucket, Key=key, Filename=local)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                continue
            raise
        try:
            return cloud_baseline.summarize_file(local, site, date, site_info)
        finally:
            os.remove(local)
    return None


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--site", required=True)
    p.add_argument("--start", required=True, help="YYYYMMDD")
    p.add_argument("--end", required=True, help="YYYYMMDD (inclusive)")
    p.add_argument("--prefix", default=cloud_baseline.SUMMARY_PREFIX)
    p.add_argument("--write", action="store_true", help="Upload the summaries (default: dry run)")
    p.add_argument("--overwrite", action="store_true", help="Recompute dates that already have a summary")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(args.env)
    bucket = os.environ["DEST_BUCKET"]
    client = boto3.client(
        "s3", endpoint_url=os.environ["AWS_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )
    site_info = fpiinfo.get_site_info(args.site)
    if not args.write:
        logger.info("Dry run: nothing will be written to the bucket")

    start = datetime.strptime(args.start, "%Y%m%d")
    end = datetime.strptime(args.end, "%Y%m%d")
    done = {}
    with tempfile.TemporaryDirectory() as workdir:
        d = start
        while d <= end:
            date = d.strftime("%Y%m%d")
            d += timedelta(days=1)
            key = cloud_baseline.summary_key(args.site, date, args.prefix)
            if not args.overwrite and exists(client, bucket, key):
                logger.info(f"{date}: summary exists, skipped")
                continue
            summary = summarize_date(client, bucket, args.site, date, site_info, workdir)
            if summary is None:
                logger.info(f"{date}: no cloud file")
                continue
            done[date] = summary
            if args.write:
                cloud_baseline.upload_summary(client, bucket, summary, args.prefix)
                logger.info(f"{date}: {summary['n']} night samples -> {key}")
            else:
                window = [done[w] for w in cloud_baseline.window_dates(date) if w in done]
                base = cloud_baseline.baseline(window)
                logger.info(f"{date}: {summary['n']} night samples; baseline from this run's "
                            f"previous files: {'none' if base is None else f'{base:.1f} C'}")
    logger.info(f"{len(done)} summaries {'written' if args.write else 'computed (dry run)'}")


if __name__ == "__main__":
    sys.exit(main())
