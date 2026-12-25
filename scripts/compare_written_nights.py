#!/usr/bin/env python
"""
Compare rewritten FPI nights with the results they replaced: results/ (the
refit, after refit_fpi_nights.py --write) against results_previous/v{version}/
(the backup made before the upload; processing_version.py). Reads only.

Per night and line: the reference and calibration of the refit, the T
difference (new - old) on the sky images both fits used (median, mean |dT|,
90th percentile |dT|), the median |LOS wind| change, and the T and wind
quality flag counts (0/1/2) before and after. Nights without a backup of that
version (not rewritten) are skipped.

Example:
  python scripts/compare_written_nights.py -e ~/airglow-test/airglowrsss/.env -i minime12 \\
      --start 20250801 --end 20250831 --csv ~/airglow-test/minime12_202508_compare.csv
"""
import argparse
import logging
import os
import shutil
import sys
import tempfile

import pandas as pd

from airglow import processing_version, refit

logger = logging.getLogger("compare_written_nights")


def compare(source, instrument, start, end, version="1", tmp=None):
    """Rows, one per rewritten night and tag."""
    rows = []
    for date, keys in sorted(refit.result_nights(source, instrument, start, end).items()):
        for key in sorted(keys):
            back = processing_version.backup_key(key, source.results_path, version)
            name = os.path.basename(key)
            old_path = source.download(back, os.path.join(tmp, "old_" + name), missing_ok=True)
            if not old_path:
                continue
            new_path = source.download(key, os.path.join(tmp, "new_" + name))
            old, new = refit.load_results(old_path), refit.load_results(new_path)
            row = {"date": date, "file": name[:-4],
                   "old ref": old.get("reference"), "new ref": new.get("reference"),
                   "version": new.get("processing_version"),
                   "calibration": new.get("calibration_night"), "age": new.get("calibration_age_days"),
                   "sky centre": new.get("sky_center_status")}
            row.update(refit.compare_results(old, new))
            rows.append(row)
            os.remove(old_path)
            os.remove(new_path)
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instrument", required=True)
    p.add_argument("--start", required=True, help="YYYYMMDD")
    p.add_argument("--end", required=True, help="YYYYMMDD (inclusive)")
    p.add_argument("--version", default="1", help="Version of the backups to compare against (default 1)")
    p.add_argument("--csv", help="Write the table to this CSV")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    source = refit.source_from_env(args.env)                    # read-only
    tmp = tempfile.mkdtemp(prefix="compare_written_")
    try:
        df = pd.DataFrame(compare(source, args.instrument, args.start, args.end, args.version, tmp))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    if df.empty:
        print(f"No rewritten nights (no results_previous/v{args.version} backups) in the range.")
        return 0
    with pd.option_context("display.width", 250, "display.max_rows", None, "display.max_columns", None):
        print(df.to_string(index=False))
        for line, g in df.groupby(df.file.str.extract(r"_(x?[rg])$", expand=False).fillna("?")):
            v = g["dT median"].dropna()
            print(f"\\n{line}: {len(g)} nights; median of nightly dT medians {v.median():+.1f} K, "
                  f"range {v.min():+.1f} to {v.max():+.1f} K")
    if args.csv:
        df.to_csv(os.path.expanduser(args.csv), index=False)
        logger.info(f"Written to {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
