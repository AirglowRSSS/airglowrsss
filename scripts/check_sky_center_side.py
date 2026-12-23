#!/usr/bin/env python
"""
Which side of a centre jump is each night without a usable laser on? For
stretches whose laser nights before and after differ in centre
(check_calibration_brackets.py: new_segment, or a centre shift > 1 px), the
night's own sky-fringe centre (red line, offset removed when measured) is
compared with the laser centres before and after; the nearer one, by more than
1 px, is suggested. A run of nights that switches side dates the change (a
manual break). Reads the bucket only; images go to a temporary folder and are
deleted.

Example:
  python scripts/check_sky_center_side.py -e ~/airglow-test/airglowrsss/.env -i minime10 \\
      --dates 20250619,20250625,20251104,20251105
  python scripts/check_sky_center_side.py -e ~/airglow-test/airglowrsss/.env -i minime10 \\
      --start 20240720 --end 20240815
"""
import argparse
import datetime
import logging
import os
import shutil
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

from airglow import calibration_history as ch, fpiinfo, refit, sky_center

logger = logging.getLogger("check_sky_center_side")


def _record(source, instrument, night):
    keys = ch.list_dates(source.client, source.bucket, instrument, [int(night[:4])])
    return ch.get_record(source.client, source.bucket, keys[night]) if night in keys else None


def _night(args):
    import matplotlib
    matplotlib.use("Agg")
    from airglow import FPI, FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import fpi_night_data_paths
    env, instrument, date = args
    row = {"date": date}
    tmp = tempfile.mkdtemp(prefix="skyside_")
    try:
        source, day = refit.source_from_env(env), refit._d(date)
        site = fpiinfo.get_site_of(instrument, day)
        cal = ch.find_calibration(source.client, source.bucket, instrument, site, date,
                                  search="nearest", use_override=False)
        br = (cal or {}).get("bracket") or {}
        row.update(before=br.get("before"), after=br.get("after"), verdict=br.get("verdict"),
                   shift_px=br.get("center_shift_px"))
        if not (br.get("before") and br.get("after")):
            row["side"] = "no laser night on one side"
            return row
        cb = _record(source, instrument, br["before"])["center"]
        ca = _record(source, instrument, br["after"])["center"]
        row.update(before_centre=f"{cb[0]:.2f},{cb[1]:.2f}", after_centre=f"{ca[0]:.2f},{ca[1]:.2f}")
        folders = fpi_night_data_paths(instrument, site, date)[1:]
        for p in folders:
            for k in source.list(p + "/"):
                source.download(k, os.path.join(tmp, k))
        noon = day + datetime.timedelta(hours=12)
        fns = sorted({f for p in folders for tag in ("XR", "X")
                      for f in FPIprocess.get_all_sky_images(os.path.join(tmp, p), tag)
                      if noon <= FPI.ReadIMG(f).info["LocalTime"] < noon + datetime.timedelta(days=1)})
        row["n_images"] = len(fns)
        stacked = sky_center.stack_images(fns) if len(fns) >= sky_center.MIN_IMAGES else None
        if stacked is None:
            row["side"] = "too few sky images"
            return row
        ins = fpiinfo.get_instr_info(instrument, day)
        guess = ((cb[0] + ca[0]) / 2, (cb[1] + ca[1]) / 2)
        half = max(sky_center.COARSE_HALF_PX, int(np.ceil(np.hypot(ca[0] - cb[0], ca[1] - cb[1]) / 2)) + 8)
        (x, y), _, ratio = sky_center.find_center(stacked[0], ins, guess, half=half)
        (dx, dy), measured = fpiinfo.get_sky_center_offset(instrument, "red", day)
        sky = (x - dx, y - dy)
        row.update(sky_centre=f"{sky[0]:.2f},{sky[1]:.2f}", contrast_ratio=round(ratio, 2), offset_measured=measured)
        if not np.isfinite(ratio) or ratio < sky_center.MIN_CONTRAST_RATIO:
            row["side"] = "low contrast"
            return row
        row["side"], row["d_before_px"], row["d_after_px"] = sky_center.side_of(sky, cb, ca)
        return row
    except Exception as err:
        row["side"] = f"error: {type(err).__name__}: {err}"
        return row
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instrument", required=True)
    p.add_argument("--dates", help="Comma-separated YYYYMMDD")
    p.add_argument("--start", help="YYYYMMDD: every night with results from --start to --end")
    p.add_argument("--end", help="YYYYMMDD (inclusive)")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    if bool(args.dates) == bool(args.start and args.end):
        p.error("give --dates, or --start and --end")
    if args.dates:
        dates = sorted(d.strip() for d in args.dates.split(",") if d.strip())
    else:
        dates = sorted(refit.result_nights(refit.source_from_env(args.env), args.instrument, args.start, args.end))
    logger.info(f"{args.instrument}: {len(dates)} nights")
    with ProcessPoolExecutor(max(1, min(args.workers, len(dates)))) as ex:
        rows = list(ex.map(_night, [(args.env, args.instrument, d) for d in dates]))
    df = pd.DataFrame(rows)
    with pd.option_context("display.width", 250, "display.max_rows", None, "display.max_columns", None):
        print(df.to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
