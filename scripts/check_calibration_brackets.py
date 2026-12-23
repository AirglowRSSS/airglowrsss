#!/usr/bin/env python
"""
Check the bracket test (calibration_history.bracket) on the calibration history:
for every night without a usable laser, compare the nearest good laser nights
before and after it, as postprocessing will. Reads the bucket only.

Nights without a usable laser: nights with archived results and either no
calibration record or a record whose laser was unusable (laser_verdict 'refit').
Consecutive such nights with the same two laser nights form a stretch.

Prints, per instrument, every stretch: its laser nights before and after, the
gap, the score of each parameter (|after - before| in units of the normal
night-to-night scatter; > 6 counts as different) and the verdict, both as
production sees it ('verdict': manual breaks respected) and ignoring the manual
breaks in fpiinfo ('raw verdict': would the test have found those changes by
itself?). Then a summary, and the spread of the scores across short gaps
(<= 7 days), where nothing should have changed.

The review log: 'action' says what an undecided stretch needs
(calibration_history.bracket_action): 'decide' (refit_fpi_nights.py --write
refuses it until a manual break or an override settles it) or 'review'
(written with the nearest calibration, T2: inspect it). 'override' shows a
calibration already chosen in fpiinfo._calibration_overrides. --review FILE
writes the stretches still undecided, and prints them as lines to paste into
_calibration_overrides once you choose: a laser night YYYYMMDD, 'before',
'after' or 'nearest' (the automatic choice, accepted). Then refit them:
  python scripts/refit_fpi_nights.py -i <instrument> --overrides            (list)
  python scripts/refit_fpi_nights.py -i <instrument> --overrides --write

Example:
  python scripts/check_calibration_brackets.py -e ~/airglow-test/airglowrsss/.env \\
      -i minime05,minime10,minime11,minime12 --start 20210101 --end 20261215 \\
      --csv ~/airglow-test/brackets.csv --review ~/airglow-test/calibration_review.csv
"""
import argparse
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

from airglow import calibration_history as ch, fpiinfo, refit

logger = logging.getLogger("check_calibration_brackets")
SHORT_GAP_DAYS = 7


def _no_laser_nights(source, instrument, start, end, records):
    """[(date, why)] of nights with results but no usable laser."""
    out = []
    for date in sorted(refit.result_nights(source, instrument, start, end)):
        rec = records.get(date)
        if rec is None:
            out.append((date, "no record"))
        elif ch.laser_verdict(rec.get("gate"))[0] == "refit":
            out.append((date, "laser unusable"))
    return out


def stretches(instrument, nights, records):
    """Rows, one per stretch of consecutive no-laser nights sharing the same brackets."""
    recs = list(records.values())
    rows = []
    for date, why in nights:
        site = fpiinfo.get_site_of(instrument, refit._d(date))
        br = ch.bracket(recs, site, date, instrument)
        raw = ch.bracket(recs, site, date, instrument, use_manual_breaks=False)
        key = (site, br["before"], br["after"], raw["before"], raw["after"])
        if rows and rows[-1]["_key"] == key:
            rows[-1]["last"] = date
            rows[-1]["nights"] += 1
            continue
        manual = [d for d in ch.manual_breaks(instrument)
                  if raw["before"] and raw["after"] and raw["before"] < d <= raw["after"]]
        row = {"_key": key, "instrument": instrument, "site": site, "first": date, "last": date, "nights": 1,
               "why": why, "before": br["before"], "after": br["after"], "gap_days": br["gap_days"],
               "verdict": br["verdict"], "reasons": ",".join(br["reasons"]), "shift px": br["center_shift_px"],
               "raw verdict": raw["verdict"], "raw reasons": ",".join(raw["reasons"]),
               "raw shift px": raw["center_shift_px"],
               "manual break": ",".join(manual)}
        scores = raw["scores"] if br["verdict"] == "one_sided" else br["scores"]
        for k in ch.BRACKET_PARAMS:
            row[k] = scores.get(k)
        rows.append(row)
    for r in rows:
        key = r.pop("_key")
        br = {"verdict": r["verdict"], "center_shift_px": r["shift px"]}
        r["action"] = ch.bracket_action(br, r["nights"]) or ""
        ov = {fpiinfo.get_calibration_override(instrument, d) for d in (r["first"], r["last"])}
        ov.discard(None)
        r["override"] = "; ".join(f"{night} ({note})" for night, note in sorted(ov)) if ov else ""
    return rows


def review_lines(df):
    """Undecided stretches as fpiinfo._calibration_overrides entries to edit and paste."""
    out = []
    for instrument, g in df.groupby("instrument"):
        out.append(f"    '{instrument}': [")
        for r in g.to_dict("records"):
            why = r["reasons"] or r["verdict"]
            out.append(f"        ('{r['first']}', '{r['last']}', 'nearest',   # {r['action']}: {r['nights']} night(s), "
                       f"before {r['before']} / after {r['after']}: {why}, centre shift {r['shift px']} px")
            out.append("         'reviewed: <who, why>'),")
        out.append("    ],")
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-i", "--instruments", required=True, help="Comma-separated, e.g. minime10,minime12")
    p.add_argument("--start", required=True, help="YYYYMMDD")
    p.add_argument("--end", required=True, help="YYYYMMDD (inclusive)")
    p.add_argument("--csv", help="Write every stretch to this CSV")
    p.add_argument("--review", help="Write the undecided stretches (action decide or review, no override) "
                                    "to this CSV, and print them as override entries")
    p.add_argument("--workers", type=int, default=16, help="Parallel record downloads (default 16)")
    p.add_argument("-e", "--env", default=".env")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    source = refit.source_from_env(args.env, workers=args.workers)            # read-only

    rows = []
    years = range(int(args.start[:4]) - 1, int(args.end[:4]) + 2)               # laser nights just outside the range
    for instrument in [i.strip() for i in args.instruments.split(",") if i.strip()]:
        keys = ch.list_dates(source.client, source.bucket, instrument, years)
        with ThreadPoolExecutor(args.workers) as ex:
            recs = dict(zip(keys, ex.map(lambda k: ch.get_record(source.client, source.bucket, k), keys.values())))
        recs = {d: r for d, r in recs.items() if r}
        nights = _no_laser_nights(source, instrument, args.start, args.end, recs)
        logger.info(f"{instrument}: {len(recs)} calibration records, {len(nights)} nights without a usable laser")
        rows += stretches(instrument, nights, recs)
    df = pd.DataFrame(rows)
    if df.empty:
        print("No nights without a usable laser in the range.")
        return 0
    if args.csv:
        df.to_csv(os.path.expanduser(args.csv), index=False)
        logger.info(f"Stretches written to {args.csv}")

    with pd.option_context("display.width", 250, "display.max_rows", None, "display.max_columns", None):
        for instrument, g in df.groupby("instrument"):
            print(f"\n=== {instrument}: stretches without a usable laser "
                  f"(scores: |after - before| / normal scatter; > {ch.BRACKET_MAX_MAD:g} differs) ===")
            g = g.drop(columns=["instrument"] + (["override"] if (g.override == "").all() else []))
            print(g.to_string(index=False))
        print("\n=== Summary: stretches (nights) by verdict ===")
        for col in ("verdict", "raw verdict"):
            t = df.groupby(["instrument", col]).agg(stretches=("nights", "size"), nights=("nights", "sum"))
            print(f"\n{col}:")
            print(t.to_string())
        known = df[df["manual break"] != ""]
        if len(known):
            print("\n=== Stretches across a manual break: would the test have found the change by itself? ===")
            print(known[["instrument", "first", "last", "manual break", "raw verdict", "raw reasons", "raw shift px"]
                        + list(ch.BRACKET_PARAMS)].to_string(index=False))
        short = df[(df.gap_days.notna()) & (df.gap_days <= SHORT_GAP_DAYS)]
        if len(short):
            print(f"\n=== Scores across short gaps (<= {SHORT_GAP_DAYS} days, {len(short)} stretches): "
                  "median / 95th percentile / max ===")
            for k in ch.BRACKET_PARAMS:
                v = short[k].dropna().astype(float)
                if len(v):
                    print(f"  {k:3s} {np.median(v):6.2f} {np.percentile(v, 95):6.2f} {v.max():6.2f}"
                          f"   ({(v > ch.BRACKET_MAX_MAD).sum()} of {len(v)} above {ch.BRACKET_MAX_MAD:g})")
            v = short["shift px"].dropna().astype(float)
            if len(v):
                print(f"  centre shift [px] {np.median(v):.2f} {np.percentile(v, 95):.2f} {v.max():.2f}"
                      f"   ({(v > ch.BRACKET_CENTER_MIN_PX).sum()} of {len(v)} above {ch.BRACKET_CENTER_MIN_PX:g} px)")
            flagged = short[short.action != ""]
            print(f"  short gaps needing a decision: {len(flagged)} of {len(short)}"
                  + ("" if flagged.empty else ": " + ", ".join(f"{r.instrument} {r.first} ({r.reasons or r.verdict})"
                                                            for r in flagged.itertuples())))
        todo = df[(df.action != "") & (df.override == "")]
        done = df[df.override != ""]
        print(f"\n=== Review log: {len(todo)} undecided stretches ({int(todo.nights.sum()) if len(todo) else 0} nights)"
              f", {len(done)} with an override ===")
        cols = ["instrument", "first", "last", "nights", "action", "before", "after", "gap_days", "verdict",
                "reasons", "shift px"]
        for action, label in (("decide", "Needs a decision before --write"),
                              ("review", "Written with the nearest calibration (T2): inspect")):
            g = todo[todo.action == action]
            print(f"\n{label}: {len(g)} stretches, {int(g.nights.sum()) if len(g) else 0} nights")
            if len(g):
                print(g[cols].to_string(index=False))
        if len(done):
            print("\nAlready decided (fpiinfo._calibration_overrides):")
            print(done[["instrument", "first", "last", "nights", "verdict", "override"]].to_string(index=False))
        if args.review and len(todo):
            todo[cols].to_csv(os.path.expanduser(args.review), index=False)
            logger.info(f"Undecided stretches written to {args.review}")
            print("\nAs fpiinfo._calibration_overrides entries (choose 'before', 'after', a laser night "
                  "YYYYMMDD, or keep 'nearest' to accept the automatic choice):")
            print("\n".join(review_lines(todo)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
