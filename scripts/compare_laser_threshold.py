#!/usr/bin/env python
"""
Process nights locally as live processing does, with the laser contrast test
off and on (FPI.LAS_CONTRAST_THRESH), and compare. Reads the bucket only;
outputs stay in --out.

For each night and threshold: the night's own laser first, zenith with the
history calibration on BadLaserError; the laser gate evaluated against the
history (not written). The table gives, per night, tag and threshold: how
it was fitted, laser frames used, frames dropped as too dim (FPI's p95 - p5
test) and as without laser light (the contrast test), the gate and its
verdict, the median T (flag < 2), flag counts, and the change against the
first threshold on the same sky images.

Live processing would then refit a night whose verdict is 'refit' with the
history calibration and re-flag a 'flag' night T1; the table only reports
the verdict.

Example:
  python scripts/compare_laser_threshold.py -e .env -i minime05 \\
      --dates 20240623,20240624,20240625,20240626,20260929 --out ~/airglow-test/laser_threshold
"""
import argparse
import logging
import os
from concurrent.futures import ProcessPoolExecutor, as_completed

import pandas as pd

from airglow import refit

logger = logging.getLogger("compare_laser_threshold")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-e", "--env", default=".env")
    ap.add_argument("-i", "--instrument", required=True)
    ap.add_argument("--dates", required=True, help="YYYYMMDD,YYYYMMDD,...")
    ap.add_argument("--thresholds", default="0,35", help="contrast thresholds to compare (default 0,35; 0 = off)")
    ap.add_argument("--out", default=os.path.expanduser("~/airglow-test/laser_threshold"))
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--csv", help="write the table here (default {out}/{instrument}_laser_threshold.csv)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    dates = [d.strip() for d in args.dates.split(",") if d.strip()]
    thresholds = tuple(float(t) for t in args.thresholds.split(","))
    jobs = [(args.env, args.instrument, d, args.out, thresholds) for d in dates]
    rows = []
    with ProcessPoolExecutor(max(1, min(args.workers, len(jobs)))) as ex:
        futs = {ex.submit(refit.live_refit_job, j): j[2] for j in jobs}
        for f in as_completed(futs):
            r = f.result()
            if r.get("error"):
                logger.warning(f"{futs[f]}: {r['error']}")
            for line in r.get("log", []):
                logger.info(line)
            rows += r["rows"]
    table = pd.DataFrame(rows)
    if len(table):
        table = table.sort_values(["date", "tag", "contrast_min"])
    path = args.csv or os.path.join(args.out, f"{args.instrument}_laser_threshold.csv")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    table.to_csv(path, index=False)
    cols = ["date", "tag", "contrast_min", "fitted", "laser_frames_used", "dropped_dim", "dropped_no_laser_light",
            "gate", "verdict", "T_median", "T012", "dT vs first", "mean |dT| vs first", "median |dLOS| vs first"]
    with pd.option_context("display.width", 250, "display.max_columns", 40, "display.max_rows", 500):
        logger.info("\n%s", table[[c for c in cols if c in table]].to_string(index=False) if len(table) else "(none)")
    logger.info(f"Written to {path}; results and logs under {args.out}/{args.instrument}/<date>/c<threshold>/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
