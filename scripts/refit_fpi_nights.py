#!/usr/bin/env python
"""
Refit FPI nights from raw images with the laser calibration history (v2.0).

Which nights (see airglow/refit.py): 'no-laser' (archived with a zenith
reference) and 'suspect' (laser fringes unusable: too few images, centre scatter, failed fit),
found from the archived results and the calibration history, or given with
--dates.

Three modes:
  (default) list   reads only: lists the nights, the calibration each would use
                   (night, age, across a break), the T flag that implies, and the
                   cloud baseline. Writes a CSV with --csv.
  --local DIR      refits into DIR/{instrument}/{date}/ (results, temporary_plots)
                   and writes nothing to the bucket. Compare with the archive in
                   notebooks/refit_compare.ipynb.
  --write          refits and uploads results and summary images to the bucket,
                   backing up what they replace to results_previous/ and
                   SummaryImages_previous/ (processing_version.py). Nothing is
                   sent to the website or Madrigal.

Examples:
  python scripts/refit_fpi_nights.py -i minime12 --start 20250801 --end 20250831
  python scripts/refit_fpi_nights.py -i minime12 --start 20250801 --end 20250831 --local ~/airglow-test/refit
  python scripts/refit_fpi_nights.py -i minime12 --dates 20250805,20250806 --write
"""
import argparse
import logging
import os
import shutil
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor, as_completed

import pandas as pd

from airglow import calibration_history, refit

logger = logging.getLogger("refit_fpi_nights")


def make_source(env, workers=8, readonly=True):
    """S3 source from the .env file; read-only (s3_readonly.ReadOnlyS3) unless uploading."""
    return refit.source_from_env(env, readonly=readonly, workers=workers)


def _bracket_text(br):
    """Short text for the night table: the verdict, and the parameters that differ."""
    if not br:
        return None
    if br["verdict"] == "differ":
        return "differ: " + ",".join(br["reasons"])
    if br["verdict"] == "new_segment":
        return f"new segment after {br['after']} ({br['center_shift_px']} px)"
    return br["verdict"]


def _job(args):
    """One night, in a worker process: refit, then keep locally or upload."""
    env, instrument, date, outdir, write, search, cloud_method = args
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)      # noise from importing the Dagster code
    log = logging.getLogger("refit_fpi_nights").info
    source = make_source(env, readonly=not write)
    workdir = os.path.join(outdir, instrument, date) if outdir else tempfile.mkdtemp(prefix=f"refit_{date}_")
    if outdir and os.path.exists(workdir):
        shutil.rmtree(workdir)
    try:
        res = refit.refit_night(source, instrument, date, workdir, search=search, cloud_method=cloud_method, log=log)
        if write:
            res["uploaded"] = refit.upload_night(source.client, source.bucket, res, date[:4],
                                                 source.results_path, source.summary_path, log=log)
        return {"date": date, "tags": res["tags"], "uploaded": len(res.get("uploaded", []))}
    except Exception as err:
        return {"date": date, "tags": {}, "error": f"{type(err).__name__}: {err}"}
    finally:
        if not outdir:
            shutil.rmtree(workdir, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instrument", required=True)
    p.add_argument("--start", help="YYYYMMDD")
    p.add_argument("--end", help="YYYYMMDD (inclusive)")
    p.add_argument("--dates", help="Comma-separated YYYYMMDD; skips the night search")
    p.add_argument("--which", default="no-laser,suspect", help="no-laser, suspect or both (default)")
    p.add_argument("--search", default="nearest", choices=["nearest", "backward"],
                   help="Calibration history search (default nearest: the backlog may use later nights)")
    p.add_argument("--cloud-baseline", default="seasonal", choices=["seasonal", "daily"])
    p.add_argument("--local", metavar="DIR", help="Refit into DIR; write nothing to the bucket")
    p.add_argument("--write", action="store_true", help="Refit and upload (with backups)")
    p.add_argument("--csv", help="Write the night list (with calibration choices) to this CSV")
    p.add_argument("--workers", type=int, default=8, help="Nights fitted in parallel (default 8)")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    if args.local and args.write:
        p.error("use --local or --write, not both")
    if not args.dates and not (args.start and args.end):
        p.error("give --start and --end, or --dates")

    source = make_source(args.env, args.workers)                  # read-only: listing and planning
    if args.dates:
        dates = sorted(d.strip() for d in args.dates.split(",") if d.strip())
        nights = [{"date": d, "site": refit.fpiinfo.get_site_of(args.instrument, refit._d(d)),
                   "reason": "given", "detail": ""} for d in dates]
    else:
        which = tuple(w.strip() for w in args.which.split(","))
        nights = refit.candidate_nights(source, args.instrument, args.start, args.end, which, log=logger.info)
    refit.plan(source, args.instrument, nights, search=args.search, cloud_method=args.cloud_baseline)

    rows = []
    for n in nights:
        cal = n["calibration"]
        rows.append({"date": n["date"], "site": n["site"], "reason": n["reason"], "detail": n["detail"],
                     "calibration_night": cal["night"] if cal else None,
                     "age_days": cal["age_days"] if cal else None,
                     "across_break": cal["across_break"] if cal else None,
                     "t_flag": n["t_flag"],
                     "offset_missing": ",".join(n["offset_missing"]) or None,
                     "bracket": _bracket_text(n.get("bracket")),
                     "cloud_baseline": None if n["cloud"][0] is None else round(n["cloud"][0], 1),
                     "cloud_source": n["cloud"][2]})
    table = pd.DataFrame(rows)
    with pd.option_context("display.max_rows", None, "display.width", 200):
        logger.info(f"{len(table)} nights for {args.instrument}:\n{table.to_string(index=False) if len(table) else '(none)'}")
    if len(table):
        logger.info("by reason: %s; T flag from calibration age: %s",
                    table.reason.value_counts().to_dict(), table.t_flag.value_counts().sort_index().to_dict())
    if args.csv:
        table.to_csv(args.csv, index=False)
        logger.info(f"Night list written to {args.csv}")
    if not (args.local or args.write):
        logger.info("List only: nothing fitted. Add --local DIR to refit locally, or --write to refit and upload.")
        return 0

    missing = [n["date"] for n in nights if n["offset_missing"]]
    if args.write and missing:
        logger.error(f"No sky-centre offset measured (fpiinfo._sky_center_offsets) for {len(missing)} night(s) "
                     f"({missing[0]} to {missing[-1]}): their centres would be uncorrected. Measure the offsets "
                     "(scripts/measure_sky_center_offsets.py) before --write. Nothing was fitted or uploaded.")
        return 1
    differ = [n["date"] for n in nights
              if (n.get("bracket") or {}).get("verdict") in calibration_history.NEEDS_DECISION]
    if args.write and differ:
        logger.error(f"The laser nights before and after the outage disagree for {len(differ)} night(s) "
                     f"({differ[0]} to {differ[-1]}): the instrument probably changed. Choose the calibration "
                     "(a manual break in fpiinfo._calibration_breaks, or fpiinfo._calibration_overrides) "
                     "before --write. Nothing was fitted or uploaded.")
        return 1

    outdir = os.path.expanduser(args.local) if args.local else None
    jobs = [(args.env, args.instrument, n["date"], outdir, args.write, args.search, args.cloud_baseline)
            for n in nights]
    failed = 0
    with ProcessPoolExecutor(max(1, min(args.workers, len(jobs)))) as ex:
        for fut in as_completed([ex.submit(_job, j) for j in jobs]):
            r = fut.result()
            bad = r.get("error") or {t: s for t, s in r["tags"].items() if s != "ok"} or (not r["tags"] and "no sky tags")
            failed += bool(bad)
            logger.info(f"{r['date']}: {'FAILED ' + str(bad) if bad else 'ok ' + str(list(r['tags']))}"
                        f"{'; uploaded %d files' % r['uploaded'] if args.write and not r.get('error') else ''}")
    logger.info(f"{len(jobs) - failed} of {len(jobs)} nights refitted"
                f"{' and uploaded' if args.write else ' into ' + outdir}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
