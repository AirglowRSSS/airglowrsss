#!/usr/bin/env python
"""
Which nights with a laser calibration record were fitted mostly on laser
frames without laser light (sky rings leaking into the laser frames)?
Reads only: one results file (red line) per night, deleted after reading.

FPI now ignores laser frames whose contrast (p99.9 - median) is below
FPI.LAS_CONTRAST_THRESH (35 counts), and treats a night with fewer than
FPI.LAS_MIN_FRAMES_AFTER_CONTRAST (10) frames left as a bad laser (zenith
reference, history calibration). Nights processed before had no such test.
This reads each recorded night's stored laser fit: the fitted fringe
intensity I of each frame, which follows the contrast closely (I = ratio x
contrast; the ratio per instrument from the brightness survey's frames when
--survey is given, else 1.24). Frames with I < 35 x ratio count as without
laser light.

FPI also ignores laser frames whose fit failed: reduced chi^2 above
FPI.LAS_CHI_FACTOR (5) x the night's median (FPI.laser_chi_outliers), counted
here from the stored laser_chisqr of the frames with laser light.

Per night: category (ok / flagged / unusable, from the calibration
history), laser frames in the fit, frames without laser light, failed fits
(n_bad_fit), and what the new tests would do ('bad laser (fits)': fewer than
10 left after the chi^2 rule): 'bad laser' (frames dropped, fewer than 10 left: the
night would be refitted with the history calibration), 'frames dropped' (10
or more left), or 'no change'.

Example:
  python scripts/check_laser_light.py -e .env -i minime05 minime10 minime11 minime12 \\
      --start 20210101 --end 20261231 --survey ~/airglow-test/laser_brightness/laser_brightness_frames.csv \\
      --out ~/airglow-test/laser_light
"""
import argparse
import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd

from airglow import FPI
from airglow import calibration_history as ch
from airglow import laser_brightness as lb
from airglow import refit

logger = logging.getLogger("check_laser_light")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-e", "--env", default=".env")
    ap.add_argument("-i", "--instruments", nargs="+", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--survey", help="laser_brightness_frames.csv of survey_laser_brightness.py (I / contrast ratio)")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--out", default=os.path.expanduser("~/airglow-test/laser_light"))
    ap.add_argument("--local", help="a local copy of the bucket layout instead of the bucket (testing)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    os.makedirs(args.out, exist_ok=True)
    if args.local:
        from airglow.refit_review import LocalSource
        source = LocalSource(args.local)
    else:
        source = refit.source_from_env(args.env, readonly=True, workers=args.workers)
    survey = pd.read_csv(os.path.expanduser(args.survey), dtype={"date": str}) if args.survey else None
    cache = os.path.join(args.out, "tmp")

    fits = {}          # (instrument, date) -> check_night output
    meta = {}
    for instr in args.instruments:
        nights = refit.result_nights(source, instr, args.start, args.end)
        years = range(int(args.start[:4]), int(args.end[:4]) + 1)
        rec_keys = ch.list_dates(source.client, source.bucket, instr, years)
        todo = [d for d in sorted(nights) if d in rec_keys]
        logger.info(f"{instr}: {len(nights)} nights with results, {len(todo)} with a calibration record")
        with ThreadPoolExecutor(max(1, args.workers)) as ex:
            futs = {ex.submit(lambda d: (ch.get_record(source.client, source.bucket, rec_keys[d]),
                                         lb.check_night(source, instr, d, nights[d], cache)), d): d for d in todo}
            for k, f in enumerate(as_completed(futs), 1):
                d = futs[f]
                try:
                    rec, fit = f.result()
                    fits[(instr, d)] = fit
                    meta[(instr, d)] = rec
                except Exception as err:
                    logger.warning(f"{instr} {d}: {type(err).__name__}: {err}")
                if k % 100 == 0 or k == len(todo):
                    logger.info(f"{instr}: {k}/{len(todo)}")

    ratios = lb.i_per_contrast(survey, {k: v["I_by_file"] for k, v in fits.items()})
    for instr in args.instruments:
        r, n = ratios.get(instr, (lb.DEFAULT_I_PER_CONTRAST, 0))
        logger.info(f"{instr}: I / contrast = {r:.2f} ({'from ' + str(n) + ' survey frames' if n else 'default'}); "
                    f"no laser light: I < {FPI.LAS_CONTRAST_THRESH * r:.0f}")
    rows = []
    for (instr, d), fit in sorted(fits.items()):
        ratio = ratios.get(instr, (lb.DEFAULT_I_PER_CONTRAST, 0))[0]
        rec = meta[(instr, d)] or {}
        light = lb.night_light(fit["res"], FPI.LAS_CONTRAST_THRESH * ratio)
        fits_ = lb.night_bad_fits(fit["res"])
        left = None if light["n_no_light"] is None else light["n_laser"] - light["n_no_light"]
        # the chi^2 rule runs on the frames the contrast test keeps; on the stored fit, count the outliers among them
        if left is not None and fit["res"]["laser_chisqr"]:
            I = np.asarray(fit["res"]["laser_value"]["I"], float)
            chi = np.asarray(fit["res"]["laser_chisqr"], float)
            lit = I >= FPI.LAS_CONTRAST_THRESH * ratio
            fits_["n_bad_fit"] = len(FPI.laser_chi_outliers(chi[lit])) if lit.sum() >= FPI.LAS_MIN_FRAMES_AFTER_CONTRAST else 0
            left_fit = left - fits_["n_bad_fit"]
        else:
            left_fit = left
        if light["n_no_light"] is None:
            new = "no laser fit stored"
        elif light["n_no_light"] and left < FPI.LAS_MIN_FRAMES_AFTER_CONTRAST:
            new = "bad laser"
        elif fits_["n_bad_fit"] and left_fit < FPI.LAS_MIN_FRAMES_AFTER_CONTRAST:
            new = "bad laser (fits)"
        elif light["n_no_light"] or fits_["n_bad_fit"]:
            new = "frames dropped"
        else:
            new = "no change"
        rows.append({"instrument": instr, "date": d, "category": lb.night_category(rec),
                     "reasons": ",".join((rec.get("gate") or {}).get("reasons") or []),
                     "reference": fit["reference"], **light, "frames_with_light": left, **fits_,
                     "frames_left": left_fit, "new_test": new})
    df = pd.DataFrame(rows)
    path = os.path.join(args.out, "laser_light_nights.csv")
    df.to_csv(path, index=False)
    with pd.option_context("display.width", 250, "display.max_columns", 30, "display.max_rows", 500):
        if len(df):
            logger.info("nights by category and what the new test would do:\n%s",
                        pd.crosstab([df.instrument, df.category], df.new_test).to_string())
            hit = df[df.new_test.isin(["bad laser", "bad laser (fits)", "frames dropped"]) & (df.category != "unusable")]
            logger.info("nights that keep their own laser fit now (ok / flagged) and that the new test changes:\n%s",
                        hit.drop(columns=["reference"]).to_string(index=False) if len(hit) else "(none)")
    logger.info(f"Written to {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
