#!/usr/bin/env python
"""
Survey the brightness of laser frames, with and without laser light, to
choose the threshold that tells them apart (airglow/laser_brightness.py).
Reads only; raw frames are downloaded one at a time and deleted after they
are measured (--keep to keep them).

Measures one frame from the middle of each night (--frames N for more) on
every night with results that the calibration history does not mark 'ok',
and on every --every-th 'ok' night. Writes:
  {out}/laser_brightness_frames.csv   one row per frame
  {out}/laser_brightness_summary.csv  per instrument and category: quantiles
  {out}/laser_brightness_suggest.csv  per instrument: where 'ok' and
                                      'no record' separate, and a threshold
  {out}/{instrument}_{measure}.png    histograms

Examples:
  python scripts/survey_laser_brightness.py -e .env -i minime05 minime10 minime11 minime12 \\
      --start 20210101 --end 20261231 --out ~/airglow-test/laser_brightness
  python scripts/survey_laser_brightness.py -e .env -i minime05 --start 20240801 --end 20241031 --every 1
"""
import argparse
import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd

from airglow import laser_brightness as lb
from airglow import refit

logger = logging.getLogger("survey_laser_brightness")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-e", "--env", default=".env", help="bucket credentials (.env)")
    ap.add_argument("-i", "--instruments", nargs="+", required=True)
    ap.add_argument("--start", required=True, help="YYYYMMDD")
    ap.add_argument("--end", required=True, help="YYYYMMDD")
    ap.add_argument("--every", type=int, default=7, help="survey every N-th 'ok' night (default 7; 1 = all)")
    ap.add_argument("--frames", type=int, default=1, help="frames per night, spread over the night (default 1)")
    ap.add_argument("--workers", type=int, default=8, help="nights in parallel (default 8)")
    ap.add_argument("--out", default=os.path.expanduser("~/airglow-test/laser_brightness"))
    ap.add_argument("--keep", action="store_true", help="keep the downloaded frames in {out}/raw")
    ap.add_argument("--local", help="a local copy of the bucket layout instead of the bucket (testing)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    os.makedirs(args.out, exist_ok=True)
    if args.local:
        from airglow.refit_review import LocalSource
        source = LocalSource(args.local)
    else:
        source = refit.source_from_env(args.env, readonly=True, workers=args.workers)
    cache = os.path.join(args.out, "raw")

    rows = []
    for instr in args.instruments:
        nights = lb.plan(source, instr, args.start, args.end, args.every, log=logger.info)
        with ThreadPoolExecutor(max(1, args.workers)) as ex:
            futs = {ex.submit(lb.survey_night, source, instr, n, cache, args.frames, args.keep): n for n in nights}
            for k, f in enumerate(as_completed(futs), 1):
                n = futs[f]
                try:
                    rows += f.result()
                except Exception as err:
                    logger.warning(f"{instr} {n['date']}: {type(err).__name__}: {err}")
                    rows.append({"instrument": instr, "date": n["date"], "category": n["category"],
                                 "error": f"{type(err).__name__}: {err}"})
                if k % 50 == 0 or k == len(nights):
                    logger.info(f"{instr}: {k}/{len(nights)} nights")
        # written after each instrument, so a long run can be looked at part way
        pd.DataFrame(rows).sort_values(["instrument", "date"]).to_csv(
            os.path.join(args.out, "laser_brightness_frames.csv"), index=False)

    df = pd.DataFrame(rows).sort_values(["instrument", "date"])
    df.to_csv(os.path.join(args.out, "laser_brightness_frames.csv"), index=False)
    summ = lb.summary(df)
    summ.to_csv(os.path.join(args.out, "laser_brightness_summary.csv"), index=False)
    sugg = pd.concat([lb.suggest(df, m) for m in ("contrast", "fpi_I")], ignore_index=True)
    sugg.to_csv(os.path.join(args.out, "laser_brightness_suggest.csv"), index=False)
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    for instr in args.instruments:
        for m in ("contrast", "fpi_I"):
            t = sugg[(sugg.instrument == instr) & (sugg.measure == m)]
            thr = [t.threshold.iloc[0]] if len(t) and "threshold" in t and pd.notna(t.threshold.iloc[0]) else []
            fig = lb.plot(df, instr, m, thr)
            fig.savefig(os.path.join(args.out, f"{instr}_{m}.png"), dpi=100)
            plt.close(fig)
    with pd.option_context("display.width", 250, "display.max_columns", 40, "display.max_rows", 200):
        logger.info("summary:\n%s", summ.to_string(index=False) if len(summ) else "(no frames)")
        logger.info("suggested thresholds:\n%s", sugg.to_string(index=False) if len(sugg) else "(none)")
        bad = df[df.get("error", pd.Series(index=df.index, dtype=object)).notna()] if "error" in df else df.iloc[:0]
        if len(bad):
            logger.info("%d frames or nights failed; see the error column of the frames CSV", len(bad))
        none = df[df.get("n_frames", pd.Series(index=df.index, dtype=float)).eq(0)] if "n_frames" in df else df.iloc[:0]
        logger.info("%d nights had no laser frames at all", len(none))
    logger.info(f"Written to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
