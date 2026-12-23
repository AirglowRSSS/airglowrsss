#!/usr/bin/env python
"""
Measure each instrument's sky-centre offset from the laser centre, per line and
calibration segment, on good laser nights (see airglow/sky_center_offsets.py).
Reads the bucket only (read-only client); raw images go to a temporary folder,
one night at a time per worker, and are deleted after use.

Prints a table, and the entries to paste into fpiinfo._sky_center_offsets: per
segment, the lines whose contrast offset passes (enough nights, stacked-laser
control within 0.1 px, night-to-night spread within 0.25 px), with the
FindCenter offset ('<line>_circle') where that too is consistent. A segment
with no line passing gets an empty entry, so its nights read as unmeasured.
Writes every night's numbers with --csv.

Example:
  python scripts/measure_sky_center_offsets.py -i minime05,minime10,minime11,minime12 \\
      --start 20210101 --end 20261215 --per-segment 20 --csv ~/airglow-test/sky_offsets.csv
"""
import argparse
import datetime
import logging
import os
import shutil
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor, as_completed

import pandas as pd

from airglow import calibration_history, fpiinfo, refit, sky_center_offsets as sco

logger = logging.getLogger("measure_sky_center_offsets")


def _night_job(args):
    """Download one laser night's images, measure, delete. Returns a list of rows."""
    import matplotlib
    matplotlib.use("Agg")
    from airglow import FPI, FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import fpi_night_data_paths
    env, instr, seg, rec = args
    d, stored = rec["date"], rec["center"]
    tmp = tempfile.mkdtemp(prefix="skyoff_")
    base = {"instrument": instr, "segment": seg, "night": d}
    try:
        s, day = refit.source_from_env(env), refit._d(d)
        site, ins = rec["site"], fpiinfo.get_instr_info(instr, day)
        folders = fpi_night_data_paths(instr, site, d)[1:]           # the night's and the next day's folders
        for p in folders:
            for k in s.list(p + "/"):
                s.download(k, os.path.join(tmp, k))
        noon = day + datetime.timedelta(hours=12)

        def night(fns):
            return sorted(f for f in fns if noon <= FPI.ReadIMG(f).info["LocalTime"] < noon + datetime.timedelta(days=1))

        found = {"laser": night([f for p in folders for f in FPIprocess.get_all_laser_images(os.path.join(tmp, p))])}
        for line in sco.LINES:
            fns = []
            for tag in (("XR", "X") if line == "red" else ("XG", "G")):
                fns += [f for p in folders for f in FPIprocess.get_all_sky_images(os.path.join(tmp, p), tag)]
            found[line] = night(sorted(set(fns)))
        res = sco.night_offsets(found, stored, ins)
        return [dict(base, kind=k, **v) for k, v in res.items()]
    except Exception as err:
        return [dict(base, kind="error", n=0, accepted=False, reason=f"{type(err).__name__}: {err}")]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instruments", help="Comma-separated, e.g. minime10,minime12")
    p.add_argument("--start", help="YYYYMMDD")
    p.add_argument("--end", help="YYYYMMDD (inclusive)")
    p.add_argument("--per-segment", type=int, default=20, help="Laser nights per calibration segment (default 20)")
    p.add_argument("--workers", type=int, default=4, help="Nights measured in parallel (default 4)")
    p.add_argument("--csv", help="Write every night's offsets to this CSV")
    p.add_argument("--from-csv", help="Summarize an earlier run's CSV instead of measuring (no bucket access)")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    if args.from_csv:
        df = pd.read_csv(os.path.expanduser(args.from_csv), dtype={"segment": str, "night": str})
        report(df)
        return 0
    if not (args.instruments and args.start and args.end):
        p.error("-i/--instruments, --start and --end are required unless --from-csv is given")

    source = refit.source_from_env(args.env)                     # read-only
    years = range(int(args.start[:4]), int(args.end[:4]) + 1)
    jobs = []
    for instr in [i.strip() for i in args.instruments.split(",") if i.strip()]:
        keys = calibration_history.list_dates(source.client, source.bucket, instr, years)
        recs = [calibration_history.get_record(source.client, source.bucket, keys[d])
                for d in sorted(keys) if args.start <= d <= args.end]
        segs = sco.segments(recs, calibration_history.manual_breaks(instr))
        for seg, rs in segs:
            chosen = sco.pick(rs, args.per_segment)
            logger.info(f"{instr} segment from {seg}: {len(rs)} good laser nights, measuring {len(chosen)}")
            jobs += [(args.env, instr, seg, r) for r in chosen]
    if not jobs:
        logger.error("No good laser nights in the range.")
        return 1

    rows = []
    with ProcessPoolExecutor(max(1, min(args.workers, len(jobs)))) as ex:
        for k, fut in enumerate(as_completed([ex.submit(_night_job, j) for j in jobs]), 1):
            out = fut.result()
            rows += out
            err = [r["reason"] for r in out if r["kind"] == "error"]
            logger.info(f"[{k}/{len(jobs)}] {out[0]['instrument']} {out[0]['night']}: {err[0] if err else 'done'}")
    df = pd.DataFrame(rows)
    if args.csv:
        df.to_csv(os.path.expanduser(args.csv), index=False)
        logger.info(f"Per-night offsets written to {args.csv}")
    report(df)
    return 0


def report(df):
    """Print the per-segment table and the fpiinfo entries for a run's rows."""
    errors = df[df.kind == "error"]
    if len(errors):
        logger.warning(f"{len(errors)} night(s) failed:\n{errors[['instrument', 'night', 'reason']].to_string(index=False)}")

    summary = sco.summarize(df[df.kind != "error"].to_dict("records"))
    with pd.option_context("display.width", 200, "display.max_rows", None):
        print("\nSky centre minus laser centre [px], per calibration segment and line: contrast estimate "
              "(dx, dy; applied) and FindCenter (circle; logged). Median of the nights that count; "
              "spread = night-to-night scatter")
        print(summary.round(3).to_string(index=False))
    print("\nEntries for fpiinfo._sky_center_offsets:")
    print(sco.fpiinfo_entries(summary) or "(none)")


if __name__ == "__main__":
    sys.exit(main())
