"""
Laser calibration history, for nights without a usable laser (P10).

After each laser night, one JSON record of that night's calibration (nightly
medians of the laser-fit parameters and the centre) is stored at
    {PREFIX}/{instrument}/{YYYY}/{instrument}_{site}_{YYYYMMDD}.json
When the laser is missing or bad, process_instr fits the sky with the closest
good record instead of fpiinfo's default_params.

Validation (PIPELINE_ISSUES.md P10, 2025, minime05/10/11/12, red and green):
median |T bias| vs the night's own laser is 7 K for a 1-day-old calibration,
13 K (7 d), 16 K (30 d), 23 K (90 d), 34 K (1 yr), against 125 K for
default_params (up to ~4,700 K when its centre is stale). Winds move by only
1.4-2 m/s for any history age. The large failures come from calibration
breaks (centre moves), not age.

Each record carries:
- gate: whether the night's own calibration looks sound, judged against the
  records before it in the same segment (enough laser images, centre scatter,
  laser chi-squared below the segment's 75th percentile, and no jump in a1,
  b0 or the centre). Bad laser nights exist (e.g. minime12 2025-12-03); they
  must not be used as history.
- break: the centre jumped by more than BREAK_PX from the previous good
  record (or the site changed): a new calibration segment starts here
  (e.g. minime10 2024-09-05, +11.8/+18.4 px). A one-night jump that returns
  is re-marked as an outlier when the next record arrives.

Records are written in date order (live runs, or the backfill script), so the
gate and break of a record only ever depend on earlier records.
"""
import datetime
import json

import numpy as np

PREFIX = "calibration"
VERSION = 1
PARAMS = ("R", "alpha", "a1", "a2", "b0", "b1", "b2", "t")

MIN_LASER_IMAGES = 10
MAX_CENTER_STD_PX = 0.3
CHI_PERCENTILE = 75          # laser chi2 must not exceed this percentile of recent records
CHI_WINDOW = 60
CHI_MIN_RECORDS = 10
# Jump test: |x - median| / MAD of the previous JUMP_WINDOW records of the
# segment (all of them, passed or not, so a drift cannot lock the gate shut).
# On 2024-26 records it rejects 5-18% of nights and catches the four known
# bad minime12 laser nights (2025-04-17/18, 11-30, 12-03; 7-30 MADs off).
# Only records from the previous JUMP_MAX_AGE_DAYS count: after a laser outage
# (e.g. minime12, Aug-Oct 2025) the parameters may have moved, and the test is
# skipped until JUMP_MIN_RECORDS new nights exist.
JUMP_WINDOW = 15
JUMP_MAX_AGE_DAYS = 30
JUMP_MIN_RECORDS = 5
JUMP_MAX_MAD = 6.0
JUMP_FLOOR = {"a1": 0.002, "b0": 0.005, "cx": 0.02, "cy": 0.02}
BREAK_PX = 3.0

# Bracket check (postprocessing, search 'nearest'): a no-laser night lies
# between two good laser nights of its segment. If their calibrations differ
# by more than BRACKET_MAX_MAD times the normal night-to-night scatter (MAD of
# the BRACKET_WINDOW passed records on each side, floored), the instrument
# probably changed during the outage: neither side can be trusted without a
# decision (a manual break in fpiinfo._calibration_breaks, or an override in
# fpiinfo._calibration_overrides). Until then the night is T2. bracket_action()
# sorts the undecided stretches: short ones ('review') are written with the
# nearest calibration and listed for inspection; long ones, and those across a
# centre jump ('decide'), are refused by refit_fpi_nights.py --write. The list:
# scripts/check_calibration_brackets.py --review.
BRACKET_PARAMS = ("a1", "b0", "t", "cx", "cy")
BRACKET_MAX_MAD = 6.0
BRACKET_WINDOW = 15
BRACKET_MIN_RECORDS = 5
BRACKET_FLOOR = dict(JUMP_FLOOR, t=5e-9)     # m; t was 12.80608 mm on both minime10 Jan and Nov 2025
# The centre counts only if it also moved by more than this: no-laser nights take
# their centre from their own sky, and the laser centre drifts by up to ~0.5 px
# within a night. On 72 short gaps (<= 7 days, 2021-26), stretches judged
# consistent moved up to 0.86 px (one 1.77 px); the known changes 1.7 px.
BRACKET_CENTER_MIN_PX = 1.0
# Longest undecided 'differ' stretch (nights) written without a decision.
REVIEW_MAX_NIGHTS = 4
# Verdicts that need a decision (a manual break or an override) before --write:
# 'differ', and 'new_segment' (the next laser night is past an automatic break,
# a centre jump > BREAK_PX: the instrument changed during the outage).
NEEDS_DECISION = ("differ", "new_segment")


def bracket_t2(br):
    """Whether the bracket makes a night T2: undecided ('differ', 'new_segment'),
    or an override marked T2 (a guess)."""
    v = (br or {}).get("verdict")
    return v in NEEDS_DECISION or (v == "override" and br.get("t_flag") == 2)


def bracket_action(br, nights=None):
    """What an undecided bracket needs: 'decide' (a manual break or an override
    before --write: a new segment, a centre shift > BREAK_PX, or a 'differ'
    stretch of more than REVIEW_MAX_NIGHTS nights or of unknown length),
    'review' (a short 'differ' stretch: written with the nearest calibration,
    T2, and listed for inspection), or None."""
    v = (br or {}).get("verdict")
    if v == "new_segment":
        return "decide"
    if v != "differ":
        return None
    if nights is None or nights > REVIEW_MAX_NIGHTS or (br.get("center_shift_px") or 0) > BREAK_PX:
        return "decide"
    return "review"

# A history calibration gives T1 up to this age, T2 beyond. minime10 nights
# refitted with a calibration 141-148 days old (across the Nov 2025 - Apr 2026
# laser gap) were 14-87 K off their own laser fit (1-5 days old: 1-32 K);
# P10 validation: median |T bias| 16 K at 30 days, 23 K at 90 days.
OLD_DAYS = 60


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------

def _date_str(d):
    return d if isinstance(d, str) else d.strftime("%Y%m%d")


def record_key(instrument, site, date, prefix=PREFIX):
    date = _date_str(date)
    return f"{prefix}/{instrument}/{date[:4]}/{instrument}_{site}_{date}.json"


def summarize(fpi_results, instrument, site, date, source=None):
    """Calibration record of one laser night from its FPI_Results, or None if
    the night has no laser calibration (zenith reference)."""
    lv = fpi_results.get("laser_value") or {}
    if fpi_results.get("reference") != "laser" or not lv:
        return None
    params, spread = {}, {}
    for p in PARAMS:
        v = np.asarray(lv.get(p, []), float)
        v = v[np.isfinite(v)]
        if len(v) == 0:
            return None
        params[p] = float(np.median(v))
        spread[p] = float(np.subtract(*np.percentile(v, [75, 25])))
    cp = np.atleast_2d(np.asarray(fpi_results.get("center_pixel"), float))
    if cp.size < 2:
        return None
    chi = np.asarray(fpi_results.get("laser_chisqr", []), float)
    return {
        "version": VERSION,
        "instrument": instrument,
        "site": site,
        "date": _date_str(date),
        "n_laser": int(len(fpi_results.get("laser_times", []))),
        "laser_chi": float(np.nanmedian(chi)) if chi.size else None,
        "params": params,
        "spread": spread,
        "center": [float(np.median(cp[:, 0])), float(np.median(cp[:, 1]))],
        "center_std": float(np.max(np.std(cp, 0))) if len(cp) > 1 else 0.0,
        "source": source,
        "gate": None,
        "break": False,
    }


def _basic_reasons(rec, chi_ref):
    reasons = []
    if rec["n_laser"] < MIN_LASER_IMAGES:
        reasons.append("few_laser_images")
    if rec["center_std"] > MAX_CENTER_STD_PX:
        reasons.append("center_scatter")
    if not all(np.isfinite(list(rec["params"].values()))):
        reasons.append("nonfinite_params")
    if chi_ref is not None and rec["laser_chi"] is not None and rec["laser_chi"] > chi_ref:
        reasons.append("laser_chi")
    return reasons


def _values(rec):
    return {"a1": rec["params"]["a1"], "b0": rec["params"]["b0"], "t": rec["params"].get("t"),
            "cx": rec["center"][0], "cy": rec["center"][1]}


# Gate reasons and what they mean for the night's own laser calibration.
# laser_chi alone (a poorer fit than usual) does not count: the fit still
# constrains the night. A jump in a1, b0 or the centre from the recent nights
# is an unusual laser night, not an unusable one: on minime12 in Dec 2025 the
# jumps came with a ~10% dimmer laser in cold weather (broader fringes, a1
# negative, centre +0.2-0.5 px) and the night's own temperatures were in line
# with its neighbours. Such a night keeps its laser fit, temperatures T1. Only
# missing or unusable fringes (too few laser images, a centre scattering
# within the night, a failed fit) send the night to the history calibration.
SOFT_REASONS = ("laser_chi",)
UNUSABLE_REASONS = ("few_laser_images", "center_scatter", "nonfinite_params")


def laser_verdict(gate):
    """What to do with a laser night given its gate: ('ok', []); ('refit',
    reasons) when a reason is in UNUSABLE_REASONS (fit with the history
    calibration instead); ('flag', reasons) for any other reason except
    SOFT_REASONS, i.e. jumps (keep the laser fit, temperatures T1)."""
    reasons = [r for r in ((gate or {}).get("reasons") or []) if r not in SOFT_REASONS]
    if not reasons:
        return "ok", []
    return ("refit" if any(r in UNUSABLE_REASONS for r in reasons) else "flag"), reasons


def manual_breaks(instrument):
    """Manual calibration break dates (YYYYMMDD) of an instrument, from fpiinfo."""
    if not instrument:
        return []
    from airglow import fpiinfo
    return [d.strftime("%Y%m%d") for d, _ in fpiinfo.get_calibration_breaks(instrument)]


def _break_between(breaks, a, b):
    """True if a manual break date d has a < d <= b (a, b: YYYYMMDD)."""
    return any(a < d <= b for d in breaks)


def _center_dist(a, b):
    return float(np.hypot(a["center"][0] - b["center"][0], a["center"][1] - b["center"][1]))


def evaluate(rec, previous):
    """Set rec['gate'] and rec['break'] from the earlier records of the same
    instrument (any order; only same-site records count).

    Returns (rec, amended): amended is an earlier record to rewrite (a
    one-night centre jump re-marked as an outlier), or None.
    """
    prev = sorted((p for p in previous if p and p.get("date", "") < rec["date"]),
                  key=lambda p: p["date"])
    amended = None
    same_site = [p for p in prev if p.get("site") == rec["site"]]
    breaks = manual_breaks(rec.get("instrument"))
    manual = bool(same_site) and _break_between(breaks, same_site[-1]["date"], rec["date"])

    # A one-night jump that returns: the previous record was a tentative break,
    # and this record is back near the record before it.
    if len(same_site) >= 2 and same_site[-1].get("break") and not same_site[-1].get("manual_break"):
        b, before = same_site[-1], same_site[-2]
        if _center_dist(rec, before) <= BREAK_PX < _center_dist(rec, b):
            b = dict(b, **{"break": False, "gate": {"passed": False, "reasons": ["outlier"]}})
            same_site[-1] = b
            amended = b

    # segment: records since the last break, at this site
    seg = []
    for p in same_site:
        seg = [p] if p.get("break") else seg + [p]
    passed = lambda p: (p.get("gate") or {}).get("passed")

    # Centre reference: the latest passed record of the segment, else the
    # segment's first record (a break whose night failed a gate), else the
    # latest passed record at the site.
    ref = next((p for p in reversed(seg) if passed(p)), None) or (seg[0] if seg else None)
    if ref is None:
        ref = next((p for p in reversed(same_site) if passed(p)), None)
    site_changed = bool(prev) and prev[-1].get("site") != rec["site"]
    rec["break"] = bool(site_changed or manual or (ref is not None and _center_dist(rec, ref) > BREAK_PX))
    rec["manual_break"] = manual
    if rec["break"]:
        seg = []

    chis = [p["laser_chi"] for p in seg[-CHI_WINDOW:] if p.get("laser_chi") is not None]
    chi_ref = float(np.percentile(chis, CHI_PERCENTILE)) if len(chis) >= CHI_MIN_RECORDS else None
    reasons = _basic_reasons(rec, chi_ref)

    window = [p for p in seg if (p.get("gate") or {}).get("reasons") != ["outlier"]
              and _days(rec["date"], p["date"]) <= JUMP_MAX_AGE_DAYS][-JUMP_WINDOW:]
    if len(window) >= JUMP_MIN_RECORDS:
        vals = _values(rec)
        for k in ("a1", "b0", "cx", "cy"):
            w = np.array([_values(p)[k] for p in window])
            med = np.median(w)
            scale = max(np.median(np.abs(w - med)), JUMP_FLOOR[k])
            if abs(vals[k] - med) / scale > JUMP_MAX_MAD:
                reasons.append(f"jump_{k}")
    rec["gate"] = {"passed": not reasons, "reasons": reasons}
    return rec, amended


# ---------------------------------------------------------------------------
# Selection
# ---------------------------------------------------------------------------

def _days(a, b):
    return (datetime.datetime.strptime(a, "%Y%m%d") - datetime.datetime.strptime(b, "%Y%m%d")).days


def select(records, site, date, search="backward", instrument=None):
    """Calibration for a night without a usable laser.

    records: the instrument's records (any order). Only passed records at the
    same site are used. 'backward' (live runs) uses earlier nights only;
    'nearest' (backlog reprocessing) also later ones. A record in the night's
    own segment (no break between them) is preferred; failing that, the most
    recent earlier record, marked across_break. None if nothing qualifies.
    Manual breaks (fpiinfo.get_calibration_breaks) count as breaks even
    where no record falls on them.
    """
    date = _date_str(date)
    if instrument is None:
        instrument = next((r.get("instrument") for r in records if r), None)
    breaks = manual_breaks(instrument)
    recs = sorted((r for r in records if r and r.get("site") == site and r.get("date") != date),
                  key=lambda r: r["date"])
    before = [r for r in recs if r["date"] < date]
    after = [r for r in recs if r["date"] > date]

    def walk_back(seq):
        """Latest passed earlier record, and whether a break lies between it and the night."""
        crossed = False
        for r in seq:                         # newest first
            if _break_between(breaks, r["date"], date):
                crossed = True
            if (r.get("gate") or {}).get("passed"):
                return r, crossed
            if r.get("break"):
                crossed = True                # older records belong to an earlier segment
        return None, crossed

    def walk_forward(seq):
        """Earliest passed later record in the night's segment."""
        for r in seq:                         # oldest first
            # a manual break record's segment starts at the break date (checked
            # directly), which may lie before the night
            if (r.get("break") and not r.get("manual_break")) or _break_between(breaks, date, r["date"]):
                return None                   # a new segment starts here
            if (r.get("gate") or {}).get("passed"):
                return r
        return None

    back, back_crossed = walk_back(list(reversed(before)))
    fwd = walk_forward(after) if search == "nearest" else None
    candidates = []
    if back is not None and not back_crossed:
        candidates.append(back)
    if fwd is not None:
        candidates.append(fwd)
    if candidates:
        best = min(candidates, key=lambda r: abs(_days(date, r["date"])))
        cal = _calibration(best, date, across_break=False)
        if search == "nearest":
            cal["bracket"] = bracket(records, site, date, instrument)
        return cal
    if back is not None:
        return _calibration(back, date, across_break=True)
    return None


def _passed(r):
    return bool((r.get("gate") or {}).get("passed"))


def bracket(records, site, date, instrument=None, use_manual_breaks=True):
    """The nearest passed laser records before and after a night, in its
    segment, and whether their calibrations agree.

    Returns {'before', 'after': YYYYMMDD or None, 'gap_days', 'scores': {param:
    |after - before| / scatter}, 'center_shift_px', 'verdict', 'reasons'}.
    verdict: 'consistent'; 'differ' (a1, b0 or t scores > BRACKET_MAX_MAD, or
    the centre scores > BRACKET_MAX_MAD and moved > BRACKET_CENTER_MIN_PX:
    reasons lists them); 'new_segment' (the next passed laser night lies past
    an automatic break, a centre jump: 'after' is that night); 'one_sided' (no
    passed record on one side, or a manual break, i.e. decided); or 'unchecked'
    (too few records to know the normal scatter). use_manual_breaks=False
    ignores fpiinfo's manual breaks (to see whether the check finds them by itself).
    """
    date = _date_str(date)
    if instrument is None:
        instrument = next((r.get("instrument") for r in records if r), None)
    breaks = manual_breaks(instrument) if use_manual_breaks else []
    recs = sorted((r for r in records if r and r.get("site") == site and r.get("date") != date),
                  key=lambda r: r["date"])
    back, fwd = [], []                        # passed records of the segment, nearest first
    for r in reversed([r for r in recs if r["date"] < date]):
        if _break_between(breaks, r["date"], date):
            break
        if _passed(r):
            back.append(r)
        if r.get("break") and (use_manual_breaks or not r.get("manual_break")):
            break                             # r starts the segment
    later = [r for r in recs if r["date"] > date]
    new_segment = None
    for i, r in enumerate(later):
        if _break_between(breaks, date, r["date"]) or (r.get("break") and r.get("manual_break") and use_manual_breaks):
            break                             # a manual break: decided by hand
        if r.get("break") and not (r.get("manual_break") and not use_manual_breaks):
            new_segment = next((x for x in later[i:] if _passed(x)), None)
            break                             # an automatic break (centre jump)
        if _passed(r):
            fwd.append(r)
    out = {"before": back[0]["date"] if back else None, "after": fwd[0]["date"] if fwd else None,
           "gap_days": None, "scores": {}, "center_shift_px": None, "verdict": "one_sided", "reasons": []}
    if back and not fwd and new_segment is not None:
        out.update(after=new_segment["date"], gap_days=_days(new_segment["date"], back[0]["date"]),
                   center_shift_px=round(_center_dist(new_segment, back[0]), 2), verdict="new_segment")
        return out
    if not (back and fwd):
        return out
    b, a = back[0], fwd[0]
    out["gap_days"] = _days(a["date"], b["date"])
    out["center_shift_px"] = round(_center_dist(a, b), 2)
    vb, va = _values(b), _values(a)
    for k in BRACKET_PARAMS:
        devs = []
        for side in (back[:BRACKET_WINDOW], fwd[:BRACKET_WINDOW]):
            w = np.array([_values(r)[k] for r in side if _values(r)[k] is not None], float)
            if len(w) >= 2:
                devs += list(np.abs(w - np.median(w)))
        if vb[k] is None or va[k] is None:
            continue
        if len(devs) < BRACKET_MIN_RECORDS:
            out["verdict"] = "unchecked"
            continue
        scale = max(float(np.median(devs)), BRACKET_FLOOR[k])
        out["scores"][k] = round(abs(va[k] - vb[k]) / scale, 2)
    if out["verdict"] == "unchecked":
        return out
    out["reasons"] = [k for k, v in out["scores"].items() if v > BRACKET_MAX_MAD
                      and (k not in ("cx", "cy") or out["center_shift_px"] > BRACKET_CENTER_MIN_PX)]
    out["verdict"] = "differ" if out["reasons"] else "consistent"
    return out


def _calibration(rec, date, across_break):
    return {"params": dict(rec["params"]), "center": list(rec["center"]),
            "night": rec["date"], "site": rec["site"],
            "age_days": abs(_days(date, rec["date"])), "across_break": bool(across_break)}


def t_flag(calibration_source, age_days=None, across_break=False, sky_break=False, sky_centre=True,
           bracket_differ=False):
    """Temperature quality flag implied by where the calibration came from.

    A night without its own laser is T1 at best, whatever the calibration's
    age: on minime12 (Dec 2025) a calibration from days before was 54-121 K
    off, and with the night's own parameters a no-laser fit still differs from
    the laser fit by up to ~30 K. T2 when the calibration is over OLD_DAYS
    old, lies across a calibration break, or the fringe centre could not be
    found from the night's sky (sky_centre False: the calibration's centre was
    used, which may be ~0.5 px and tens of K off), or the laser nights before
    and after the outage disagree (bracket_differ: the instrument probably
    changed; see bracket())."""
    if calibration_source == "laser":
        return 0
    if (calibration_source != "history" or across_break or sky_break or not sky_centre or bracket_differ
            or age_days is None or age_days > OLD_DAYS):
        return 2
    return 1


def apply_calibration(instrument, calibration=None, center=None):
    """Copy of instrument whose default_params/nominal_t hold the calibration,
    including its centre (process_instr's no-laser fit reads them); center, if
    given, overrides the centre."""
    import copy
    inst = copy.deepcopy(instrument)
    if calibration is not None:
        for p in ("R", "alpha", "a1", "a2", "b0", "b1", "b2"):
            inst["default_params"][p] = calibration["params"][p]
        t = calibration["params"].get("t")
        if t is not None and np.isfinite(t):
            inst["nominal_t"] = t
        if calibration.get("center") is not None:
            inst["default_params"]["center"] = (float(calibration["center"][0]), float(calibration["center"][1]))
    if center is not None:
        inst["default_params"]["center"] = (float(center[0]), float(center[1]))
    return inst


def choose_center(calibration_center, sky, offset=(0.0, 0.0)):
    """(centre, source, disagreement_px, sky_break) from the calibration centre
    and the sky_center.sky_center() result.

    An accepted sky centre is always used, less the instrument's offset of the
    sky centre from the laser centre for this line (fpiinfo.get_sky_center_offset),
    so a night without a laser is centred like the laser nights. sky_break: it
    lies more than BREAK_PX from the calibration's centre (the instrument moved)."""
    if sky is None or not sky.get("accepted"):
        return tuple(calibration_center), "calibration", None, False
    c = (float(sky["center"][0] - offset[0]), float(sky["center"][1] - offset[1]))
    d = float(np.hypot(c[0] - calibration_center[0], c[1] - calibration_center[1]))
    return c, "sky", d, d > BREAK_PX


def pick_night_npz(keys, instrument):
    """{(site, date): key} from a results listing, one npz per night, preferring
    the red line (the laser fit does not depend on the sky line)."""
    import os
    from airglow import fpi_names
    rank = {"red": 0, "green": 1}
    best = {}
    for k in keys:
        name = os.path.basename(k)
        if not name.endswith(".npz"):
            continue
        parts = name[:-4].split("_")
        if len(parts) < 3 or parts[0] != instrument or not (parts[2].isdigit() and len(parts[2]) == 8):
            continue
        sd = (parts[1], parts[2])
        r = rank.get(fpi_names.line_of_basename(name[:-4]), 2)
        if sd not in best or r < best[sd][0]:
            best[sd] = (r, k)
    return {sd: k for sd, (r, k) in best.items()}


# ---------------------------------------------------------------------------
# S3 (boto3-style client)
# ---------------------------------------------------------------------------

def _missing(err):
    return getattr(err, "response", {}).get("Error", {}).get("Code") in ("404", "NoSuchKey")


def list_dates(s3_client, bucket, instrument, years, prefix=PREFIX):
    """{date: key} of the instrument's records in the given years."""
    out = {}
    for y in years:
        token = None
        while True:
            kw = {"Bucket": bucket, "Prefix": f"{prefix}/{instrument}/{y}/"}
            if token:
                kw["ContinuationToken"] = token
            resp = s3_client.list_objects_v2(**kw)
            for o in resp.get("Contents", []):
                name = o["Key"].rsplit("/", 1)[-1]
                if name.endswith(".json"):
                    out[name[:-5].rsplit("_", 1)[-1]] = o["Key"]
            token = resp.get("NextContinuationToken")
            if resp.get("IsTruncated") is not True or not isinstance(token, str):
                break
    return out


def get_record(s3_client, bucket, key):
    try:
        return json.loads(s3_client.get_object(Bucket=bucket, Key=key)["Body"].read())
    except Exception as err:
        if _missing(err):
            return None
        raise


def put_record(s3_client, bucket, rec, prefix=PREFIX):
    key = record_key(rec["instrument"], rec["site"], rec["date"], prefix)
    s3_client.put_object(Bucket=bucket, Key=key, Body=json.dumps(rec).encode(),
                         ContentType="application/json")
    return key


def load_near(s3_client, bucket, instrument, date, n_before=CHI_WINDOW, n_after=0,
              years_back=2, prefix=PREFIX):
    """Up to n_before records before date and n_after after it (only those are
    downloaded; a record is a few hundred bytes)."""
    date = _date_str(date)
    y = int(date[:4])
    years = range(y - years_back, y + (2 if n_after else 1))
    keys = list_dates(s3_client, bucket, instrument, years, prefix)
    dates = sorted(keys)
    sel = [d for d in dates if d < date][-n_before:] + ([d for d in dates if d > date][:n_after] if n_after else [])
    return [r for r in (get_record(s3_client, bucket, keys[d]) for d in sel) if r]


def record_laser_night(s3_client, bucket, fpi_results, instrument, site, date, source=None, prefix=PREFIX):
    """Summarize, gate and store one laser night. Returns the record (or None)."""
    rec = summarize(fpi_results, instrument, site, date, source)
    if rec is None:
        return None
    previous = load_near(s3_client, bucket, instrument, date, prefix=prefix)
    rec, amended = evaluate(rec, previous)
    put_record(s3_client, bucket, rec, prefix)
    if amended is not None:
        put_record(s3_client, bucket, amended, prefix)
    return rec


def find_calibration(s3_client, bucket, instrument, site, date, search="backward",
                     prefix=PREFIX, years_back=3, use_override=True):
    """The calibration select() picks from the stored records, downloading them
    in growing batches outward from the night until the choice is settled.
    A manual override (fpiinfo.get_calibration_override) takes precedence: a
    night YYYYMMDD, or 'before' / 'after' (the laser night on that side of the
    outage) or 'nearest' (the automatic choice, reviewed and accepted)."""
    date = _date_str(date)
    y = int(date[:4])
    from airglow import fpiinfo
    override = fpiinfo.get_calibration_override(instrument, date, with_flag=True) if use_override else None
    if override is not None:
        night, note, flag = override
        br = {}
        if night in ("before", "after", "nearest"):
            auto = find_calibration(s3_client, bucket, instrument, site, date, search="nearest",
                                    prefix=prefix, years_back=years_back, use_override=False)
            br = (auto or {}).get("bracket") or {}
            chosen = (auto or {}).get("night") if night == "nearest" else br.get(night)
            if chosen is None:
                raise ValueError(f"calibration override '{night}' for {instrument} {date}: no such laser night")
            night = chosen
        okeys = list_dates(s3_client, bucket, instrument, [int(night[:4])], prefix)
        rec = get_record(s3_client, bucket, okeys[night]) if night in okeys else None
        if rec is None:
            raise ValueError(f"calibration override for {instrument} {date}: no record for {night}")
        cal = _calibration(rec, date, across_break=False)
        cal["bracket"] = {"before": br.get("before"), "after": br.get("after"), "gap_days": br.get("gap_days"),
                          "scores": br.get("scores", {}), "center_shift_px": br.get("center_shift_px"),
                          "verdict": "override", "reasons": br.get("reasons", []), "note": note,
                          "automatic": br.get("verdict"), "t_flag": flag}
        return cal
    keys = list_dates(s3_client, bucket, instrument,
                      range(y - years_back, y + (2 if search == "nearest" else 1)), prefix)
    before = sorted(d for d in keys if d < date)[::-1]          # newest first
    after = sorted(d for d in keys if d > date) if search == "nearest" else []
    cache = {}

    def fetch(ds):
        for d in ds:
            if d not in cache:
                cache[d] = get_record(s3_client, bucket, keys[d])
        return [cache[d] for d in ds if cache[d]]

    breaks = manual_breaks(instrument)

    def load_side(ds, forward):
        """Fetch outward until the side holds BRACKET_WINDOW passed records of
        the segment, or reaches its end (forward past an automatic break: up
        to the first passed record after it, for 'new_segment')."""
        passed, past_break = 0, False
        for k in range(0, len(ds), 20):
            for r in fetch(ds[k:k + 20]):
                if r.get("site") != site:
                    continue
                if _break_between(breaks, *((date, r["date"]) if forward else (r["date"], date))):
                    return
                if past_break:
                    if _passed(r):
                        return
                    continue
                passed += _passed(r)
                if r.get("break"):
                    if forward and not r.get("manual_break"):
                        if _passed(r):
                            return
                        past_break = True
                        continue
                    return
                if passed >= BRACKET_WINDOW:
                    return

    def with_bracket(cal):
        # The bracket judges the normal scatter from BRACKET_WINDOW passed
        # records on each side: load them, not just the batch the choice needed.
        if cal is not None and "bracket" in cal:
            load_side(before, False)
            load_side(after, True)
            cal["bracket"] = bracket([r for r in cache.values() if r], site, date, instrument)
        return cal

    n = 20
    while True:
        recs = fetch(before[:n]) + fetch(after[:n])
        cal = select(recs, site, date, search, instrument=instrument)
        exhausted = n >= len(before) and n >= len(after)
        # A same-segment choice cannot be beaten by records further out, except
        # that a later record could be nearer than the earlier one found so far.
        if cal is not None and (not cal["across_break"] or exhausted):
            if (search != "nearest" or exhausted or not after       # nothing later can be nearer
                    or cal["age_days"] <= _days(after[min(n, len(after)) - 1], date)):
                return with_bracket(cal)
        if exhausted:
            return with_bracket(cal)
        n *= 2
