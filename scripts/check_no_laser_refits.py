#!/usr/bin/env python
"""
Check the no-laser fit on laser nights: refit each night as if it had no laser
(zenith reference, a calibration from the history, the night's own sky centre)
and compare its temperatures with the archived laser fit of the same images.

Reads the bucket only (read-only client); refits go to OUT/{instrument}/{date}/
(raw images are deleted after each night). Prints, per night and line: the
calibration used, the centre (source, value, time-trend range) and the
temperature difference refit - archived (median, mean |dT|, 90th percentile).

The calibration: --calibration-night YYYYMMDD (that night's history record,
e.g. one across a gap, to test an old calibration), else the nearest other
good laser night (calibration_history.find_calibration, search 'nearest').

Example (the minime10 gap nights, each with the calibration from across the gap):
  python scripts/check_no_laser_refits.py -e ~/airglow-test/airglowrsss/.env -i minime10 \\
      --dates 20251112,20251113,20251114 --calibration-night 20260404 --out ~/airglow-test/refit_check
"""
import argparse
import contextlib
import datetime
import io
import logging
import os
import shutil
import sys
from concurrent.futures import ProcessPoolExecutor, as_completed

import numpy as np

from airglow import calibration_history, fpiinfo, refit


def _calibration_for(source, instrument, date, night):
    """The history calibration of a given night for date, or the nearest (None if none)."""
    site = fpiinfo.get_site_of(instrument, refit._d(date))
    if not night:
        return calibration_history.find_calibration(source.client, source.bucket, instrument, site, date,
                                                    search="nearest")
    keys = calibration_history.list_dates(source.client, source.bucket, instrument, [int(night[:4])])
    if night not in keys:
        raise ValueError(f"no calibration record for {instrument} {night}")
    rec = calibration_history.get_record(source.client, source.bucket, keys[night])
    if not (rec.get("gate") or {}).get("passed"):
        raise ValueError(f"the calibration record of {instrument} {night} did not pass its gate")
    across = calibration_history._break_between(calibration_history.manual_breaks(instrument),
                                                min(night, date), max(night, date))
    return calibration_history._calibration(rec, date, across)


def _job(args):
    env, instrument, date, cal_night, out = args
    logging.basicConfig(level=logging.WARNING)
    source = refit.source_from_env(env)                                  # read-only
    workdir = os.path.join(out, instrument, date)
    if os.path.exists(workdir):
        shutil.rmtree(workdir)
    try:
        cal = _calibration_for(source, instrument, date, cal_night)
        with contextlib.redirect_stdout(io.StringIO()):
            res = refit.refit_night(source, instrument, date, workdir, calibration=cal, log=lambda *a: None)
        rows = []
        for r in refit.compare_night(source, instrument, date, out):
            new, old = r["new"], r["old"]
            row = {"date": date, "line": r["line"], "status": "ok",
                   "calibration": f"{new.get('calibration_night')} ({new.get('calibration_age_days')} d"
                                  f"{', across break' if new.get('calibration_across_break') else ''})",
                   "centre": new.get("center_source"), "sky status": new.get("sky_center_status"),
                   "centre used": new.get("center_used"), "offset measured": new.get("sky_center_offset_measured"),
                   "archived reference": (old or {}).get("reference"), "new T012": r["new_T012"]}
            trend = new.get("center_trend")
            row["trend range x,y"] = (None if not trend else
                                      (round(max(trend["x"]) - min(trend["x"]), 2), round(max(trend["y"]) - min(trend["y"]), 2)))
            if old is not None:
                _, t_old, t_new, s_old, s_new = refit.matched_T(old, new)
                good = np.isfinite(t_old) & np.isfinite(t_new) & (s_old < 50) & (s_new < 50)
                d = (t_new - t_old)[good]
                if len(d):
                    row.update({"n": int(len(d)), "dT median": float(np.median(d)),
                                "mean |dT|": float(np.mean(np.abs(d))),
                                "p90 |dT|": float(np.percentile(np.abs(d), 90))})
            rows.append(row)
        failed = {t: s for t, s in res["tags"].items() if s != "ok"}
        if failed:
            rows.append({"date": date, "line": "-", "status": f"FAILED {failed}"})
        return rows
    except Exception as err:
        return [{"date": date, "line": "-", "status": f"{type(err).__name__}: {err}"}]
    finally:
        shutil.rmtree(os.path.join(workdir, "fpi"), ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instrument", required=True)
    p.add_argument("--dates", required=True, help="Comma-separated YYYYMMDD laser nights")
    p.add_argument("--calibration-night", help="Use this night's calibration record (default: the nearest other)")
    p.add_argument("--out", required=True, help="Local folder for the refits")
    p.add_argument("--workers", type=int, default=3, help="Nights refitted in parallel (default 3)")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    log = logging.getLogger("check_no_laser_refits")
    out = os.path.expanduser(args.out)
    dates = [d.strip() for d in args.dates.split(",") if d.strip()]
    jobs = [(args.env, args.instrument, d, args.calibration_night, out) for d in dates]
    rows = []
    with ProcessPoolExecutor(max(1, min(args.workers, len(jobs)))) as ex:
        for fut in as_completed([ex.submit(_job, j) for j in jobs]):
            r = fut.result()
            rows += r
            log.info(f"{r[0]['date']}: " + "; ".join(f"{x['line']} {x['status']}" for x in r))
    import pandas as pd
    df = pd.DataFrame(rows).sort_values(["date", "line"])
    with pd.option_context("display.width", 250, "display.max_columns", None, "display.max_colwidth", 40):
        print(f"\n{args.instrument}: no-laser refit minus archived fit, same images (sigma_T < 50 K on both)")
        print(df.round(1).to_string(index=False))
    bad = df[df.get("archived reference", pd.Series(dtype=object)).fillna("laser") != "laser"]
    if len(bad):
        log.warning("Some archived fits are not laser-referenced; their dT is not against a laser fit.")
    return 0 if (df.status == "ok").all() else 1


if __name__ == "__main__":
    sys.exit(main())
