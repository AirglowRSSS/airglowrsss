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
  python scripts/refit_fpi_nights.py -i minime10 --overrides          # nights given a calibration by hand
  python scripts/refit_fpi_nights.py -i minime12 --start 20210101 --end 20261214 --also 20220528 \
      --skip-unready --write       # plus a night to refit; nights not ready (no site, no offset) left as they are

Nights whose laser nights before and after the outage disagree
(calibration_history.bracket_action): 'review' (a short stretch) is written
with the nearest calibration, T2, and listed by check_calibration_brackets.py
--review; 'decide' is refused by --write until fpiinfo._calibration_breaks or
_calibration_overrides settles it.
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
    if br["verdict"] == "override":
        return "override: " + str(br.get("note") or "")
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
    p.add_argument("--overrides", action="store_true",
                   help="The nights in the instrument's fpiinfo._calibration_overrides ranges")
    p.add_argument("--also", metavar="DATES",
                   help="Comma-separated YYYYMMDD to refit as well as the nights found with --start/--end "
                        "(e.g. a flagged night fitted on sky rings instead of laser light)")
    p.add_argument("--skip-unready", action="store_true",
                   help="Leave out nights with no site or no measured sky-centre offset (listed, not fitted) "
                        "instead of refusing --write")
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
    if sum(map(bool, (args.dates, args.start or args.end, args.overrides))) != 1:
        p.error("give --start and --end, --dates, or --overrides")
    if (args.start or args.end) and not (args.start and args.end):
        p.error("give both --start and --end")
    if args.also and not args.start:
        p.error("--also adds nights to --start/--end; with --dates, list them there")

    source = make_source(args.env, args.workers)                  # read-only: listing and planning
    if args.dates:
        dates = sorted(d.strip() for d in args.dates.split(",") if d.strip())
        nights = [{"date": d, "site": refit.fpiinfo.get_site_of(args.instrument, refit._d(d)),
                   "reason": "given", "detail": ""} for d in dates]
    else:
        which = tuple(w.strip() for w in args.which.split(","))
        ranges = ([(a.strftime("%Y%m%d"), b.strftime("%Y%m%d"))
                   for a, b, *_ in refit.fpiinfo.get_calibration_overrides(args.instrument)]
                  if args.overrides else [(args.start, args.end)])
        if not ranges:
            logger.info(f"No calibration overrides for {args.instrument} in fpiinfo._calibration_overrides.")
            return 0
        nights = [n for a, b in ranges
                  for n in refit.candidate_nights(source, args.instrument, a, b, which, log=logger.info)]
        found = {n["date"] for n in nights}
        extra = sorted(d.strip() for d in (args.also or "").split(",") if d.strip() and d.strip() not in found)
        nights = sorted(nights + [{"date": d, "site": refit.fpiinfo.get_site_of(args.instrument, refit._d(d)),
                                   "reason": "given", "detail": "--also"} for d in extra],
                        key=lambda n: n["date"])
    unready = [n for n in nights if not n["site"]]
    if args.skip_unready and unready:
        logger.info(f"--skip-unready: {len(unready)} night(s) without a site in fpiinfo left out: "
                    f"{', '.join(n['date'] for n in unready)}")
        nights = [n for n in nights if n["site"]]
    refit.plan(source, args.instrument, nights, search=args.search, cloud_method=args.cloud_baseline)
    no_offset = [n["date"] for n in nights if n["offset_missing"]]
    if args.skip_unready and no_offset:
        logger.info(f"--skip-unready: {len(no_offset)} night(s) without a measured sky-centre offset left out: "
                    f"{', '.join(no_offset)}")
        nights = [n for n in nights if not n["offset_missing"]]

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
                     "action": n.get("bracket_action"),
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
    decide = [n["date"] for n in nights if n.get("bracket_action") == "decide"]
    if args.write and decide:
        logger.error(f"The laser nights before and after the outage disagree for {len(decide)} night(s) "
                     f"({', '.join(decide)}) in a long stretch or across a centre jump: the instrument "
                     "probably changed. Choose the calibration (a manual break in fpiinfo._calibration_breaks, "
                     "or fpiinfo._calibration_overrides) before --write. Nothing was fitted or uploaded.")
        return 1
    review = [n["date"] for n in nights if n.get("bracket_action") == "review"]
    if review:
        logger.info(f"{len(review)} night(s) in short stretches whose laser nights disagree ({', '.join(review)}): "
                    "fitted with the nearest calibration and flagged T2; inspect them "
                    "(check_calibration_brackets.py --review) and override if needed.")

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
