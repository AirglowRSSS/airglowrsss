#!/usr/bin/env python
"""
Review an instrument's laser calibration night by night (P5/P10). Read-only on
the bucket: results npz files are downloaded into a local cache.

Writes to --out:
    laser_review_{instr}_{start}_{end}.csv    one row per night (status, gate reasons, laser params)
    laser_review_{instr}_{start}_{end}.png    time series coloured by status
    nights/{instr}_{date}.png                 detail plots of the suspect and break nights (--detail N)

Statuses: laser_ok, laser_suspect (fails a calibration gate), laser_break
(centre moved > 3 px), no_laser (zenith reference), no_result (raw data, no npz).
See airglow/laser_review.py.

Usage:
    python scripts/review_laser_calibration.py --instrument minime12 --start 20250101 --end 20251231
"""
import argparse
import os
import sys


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--instrument", required=True)
    p.add_argument("--start", required=True, help="YYYYMMDD")
    p.add_argument("--end", required=True, help="YYYYMMDD (inclusive)")
    p.add_argument("--out", default=os.path.expanduser("~/airglow-test/laser_review"))
    p.add_argument("--workers", type=int, default=int(os.environ.get("AIRGLOW_DEMO_WORKERS", "8")))
    p.add_argument("--detail", type=int, default=20, help="Detail plots for up to N suspect/break nights")
    p.add_argument("--cache", default=None, help="Local cache (default $AIRGLOW_DEMO_CACHE or ~/airglow-test/cache)")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()

    import matplotlib
    matplotlib.use("Agg")
    from airglow import laser_review as lr
    from airglow.s3_readonly import CachedStore

    store = CachedStore.from_env(args.env, args.cache)
    os.makedirs(os.path.join(args.out, "nights"), exist_ok=True)
    df = lr.review(store, args.instrument, args.start, args.end, workers=args.workers)
    if df.empty:
        print("No nights found")
        return 1
    stem = os.path.join(args.out, f"laser_review_{args.instrument}_{args.start}_{args.end}")
    df.to_csv(stem + ".csv", index=False)
    lr.plot_overview(df, args.instrument, stem + ".png")
    counts, reasons = lr.summary(df)
    print(counts.to_string())
    if not reasons.empty:
        print(reasons.to_string())
    flagged = df[df.status.isin(["laser_suspect", "laser_break"])]
    for _, row in flagged.head(args.detail).iterrows():
        lr.plot_night(store, df, row["date"],
                      path=os.path.join(args.out, "nights", f"{args.instrument}_{row['date']:%Y%m%d}.png"))
    print(f"wrote {stem}.csv, {stem}.png and {min(len(flagged), args.detail)} night plots in {args.out}/nights")
    return 0


if __name__ == "__main__":
    sys.exit(main())
