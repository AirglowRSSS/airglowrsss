"""Derived fields: night laser status and night category.

Laser status is per (instrument, night) and shared across emission lines. Without
the raw laser-image check (tier 3), a zenith-reference night is UNKNOWN: the npz
shows that the laser reference failed, not why.

Categories are evaluated in a configurable order; the first rule that matches wins.
A night whose good-sample fraction is low is attributed to sky conditions (CLOUDY,
SLIGHT_CLOUD) or to other causes (DEGRADED) using the per-sample flag causes from
npz_metrics, so a slightly cloudy night isn't mistaken for an instrument problem.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

LASER_STATUSES = ["OK", "PARTIAL", "DRIFT", "NO_RINGS", "CCD_BAD", "NO_LASER_IMAGES",
                  "CENTER_FAIL", "UNKNOWN"]
LASER_WORKING = ("OK", "PARTIAL", "DRIFT")
LASER_FAIL_STATUSES = ("NO_RINGS", "NO_LASER_IMAGES", "CCD_BAD", "CENTER_FAIL", "UNKNOWN")

CATEGORIES = [
    # (name, description) in default evaluation order
    ("NOT_DEPLOYED", "instrument not deployed (excluded from denominators)"),
    ("NOT_EXPECTED", "line not expected that night (excluded from denominators)"),
    ("NO_DATA", "no raw sky images and no npz: instrument down or data not uploaded"),
    ("NO_DATA_OR_GAP", "no npz, and the raw archive doesn't cover this night"),
    ("PROCESSING_GAP", "raw sky images exist but no (readable) npz: pipeline problem"),
    ("UNCLASSIFIED", "npz exists but its metrics weren't computed"),
    ("LASER_FAIL", "npz exists but the laser reference failed"),
    ("CLOUDY", "most samples cloudy (sensor above the 'cloudy' threshold)"),
    ("SLIGHT_CLOUD", "few good samples, mostly due to slight cloud / sky conditions only"),
    ("DEGRADED", "few good samples for other reasons (instrument, fit, manual flag)"),
    ("GOOD", "at least half the samples good (wq = 0)"),
]
DEFAULT_CATEGORY_ORDER = [c for c, _ in CATEGORIES]

# Rank used when combining several instruments into one site-night (higher = better).
CATEGORY_RANK = {"GOOD": 10, "SLIGHT_CLOUD": 9, "CLOUDY": 8, "DEGRADED": 7, "LASER_FAIL": 6,
                 "UNCLASSIFIED": 5, "PROCESSING_GAP": 4, "NO_DATA_OR_GAP": 3, "NO_DATA": 2,
                 "NOT_EXPECTED": 1, "NOT_DEPLOYED": 0}


def _num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


CAUSE_COLUMNS = ["frac_c_laser_drift", "frac_c_zenith_ref", "frac_c_no_cloud_data", "frac_c_ccd_warm",
                 "frac_c_sigma_wind", "frac_c_sigma_T", "frac_c_manual", "frac_c_skyB_high", "frac_c_skyI_low",
                 "frac_c_cloud_some", "frac_c_cloud_cloudy"]


def _main_causes(df: pd.DataFrame, min_frac: float = 0.2) -> pd.Series:
    """'causes: laser_drift 80%, no_cloud_data 31%' from the per-sample cause fractions."""
    cols = [c for c in CAUSE_COLUMNS if c in df.columns]
    if not cols:
        return pd.Series("", index=df.index)
    f = df[cols].apply(pd.to_numeric, errors="coerce")

    def one(row):
        top = sorted(((v, c[7:]) for c, v in row.items() if pd.notna(v) and v >= min_frac), reverse=True)
        return "causes: " + ", ".join(f"{name} {v * 100:.0f}%" for v, name in top) if top else "causes: mixed"
    return f.apply(one, axis=1)


def laser_status(df: pd.DataFrame) -> pd.DataFrame:
    """Per (instrument, night): laser_status and laser_reason.

    Uses the npz of every line that night: the laser reference counts as working
    if any line used it. Tier-3 columns (``n_laser_rings`` etc.), when present,
    refine zenith nights into NO_RINGS / CCD_BAD / CENTER_FAIL.
    """
    has_npz = df.npz_key.notna() & df.get("reference", pd.Series(index=df.index, dtype=object)).notna()
    g = df.assign(
        _laser_ref=has_npz & (df.get("reference") == "laser"),
        _zenith=has_npz & (df.get("reference") == "zenith"),
        _npz=has_npz,
        _drift=df.get("laser_drift_flag", pd.Series(False, index=df.index)).fillna(False).astype(bool),
        _used=_num(df.get("n_laser_used", pd.Series(np.nan, index=df.index))),
        _rawsky=_num(df.n_raw_sky),
        _rawlas=_num(df.n_raw_laser),
    ).groupby(["instrument", "night"], sort=False).agg(
        laser_ref=("_laser_ref", "any"), zenith=("_zenith", "any"), npz=("_npz", "any"),
        drift=("_drift", "any"), used=("_used", "max"), raw_sky=("_rawsky", "max"),
        raw_laser=("_rawlas", "max"), raw_available=("raw_available", "any"))
    tier3 = {c: df.groupby(["instrument", "night"], sort=False)[c].max()
             for c in ("n_laser_checked", "n_laser_rings", "n_laser_norings_ccd_ok", "n_laser_ccd_bad")
             if c in df.columns}

    status, reason = [], []
    for key, r in g.iterrows():
        t3 = {c: tier3[c].get(key) for c in tier3}
        checked = t3.get("n_laser_checked")
        if r.laser_ref:
            if r.drift:
                s, why = "DRIFT", "laser intensity and zenith wind both drift (pipeline laser_is_drifting)"
            elif r.raw_available and pd.notna(r.raw_laser) and pd.notna(r.used) and r.used < r.raw_laser:
                s, why = "PARTIAL", f"{int(r.used)} of {int(r.raw_laser)} raw laser images used"
            else:
                s, why = "OK", ""
        elif r.zenith:
            if r.raw_available and r.raw_laser == 0:
                s, why = "NO_LASER_IMAGES", "zenith reference; no laser images taken"
            elif checked and checked > 0:
                rings, norings, bad = (t3.get("n_laser_rings") or 0, t3.get("n_laser_norings_ccd_ok") or 0,
                                       t3.get("n_laser_ccd_bad") or 0)
                if rings > 0:
                    s, why = "CENTER_FAIL", f"zenith reference although {int(rings)}/{int(checked)} images show rings"
                elif norings >= bad:
                    s, why = "NO_RINGS", f"{int(norings)}/{int(checked)} laser images: CCD fine, no rings"
                else:
                    s, why = "CCD_BAD", f"{int(bad)}/{int(checked)} laser images fail CCD checks"
            else:
                s, why = "UNKNOWN", "zenith reference; laser images not checked"
        elif r.raw_available and r.raw_sky > 0 and r.raw_laser == 0:
            s, why = "NO_LASER_IMAGES", "sky images but no laser images (no npz)"
        else:
            s, why = None, ""
        status.append(s)
        reason.append(why)
    out = g.reset_index()[["instrument", "night"]]
    out["laser_status"] = status
    out["laser_reason"] = reason
    return out


def classify(df: pd.DataFrame, thresholds: dict[str, float], order: list[str] | None = None) -> pd.DataFrame:
    """Add laser_status, laser_reason, category, category_reason."""
    order = list(order or DEFAULT_CATEGORY_ORDER)
    unknown = set(order) - set(DEFAULT_CATEGORY_ORDER)
    if unknown:
        raise ValueError(f"Unknown categories in order: {sorted(unknown)}")
    out = df.drop(columns=[c for c in ("laser_status", "laser_reason", "category", "category_reason")
                           if c in df.columns])
    out = out.merge(laser_status(out), on=["instrument", "night"], how="left")

    n = len(out)
    npz = out.npz_key.notna()
    err = out.get("npz_error", pd.Series(None, index=out.index)).notna()
    have_metrics = npz & ~err & out.get("n_samples", pd.Series(np.nan, index=out.index)).notna()
    raw_sky = _num(out.n_raw_sky).fillna(0)
    raw_ok = out.raw_available.astype(bool)
    wq0 = _num(out.get("frac_wq0", pd.Series(np.nan, index=out.index)))
    cloudy = _num(out.get("cloud_frac_cloudy", pd.Series(np.nan, index=out.index))).fillna(0)
    sky_only = _num(out.get("frac_wbad_sky_only", pd.Series(np.nan, index=out.index))).fillna(0)
    bad = (1 - wq0).clip(lower=0)
    sky_share = np.where(bad > 0, sky_only / bad.where(bad > 0, 1), 0.0)
    low_good = wq0 < thresholds["degraded_wq0_frac"]
    laser_fail = out.laser_status.isin(LASER_FAIL_STATUSES)

    rules = {
        "NOT_DEPLOYED": (~out.deployed.astype(bool), "not deployed"),
        "NOT_EXPECTED": (~out.expected.astype(bool), "line not expected"),
        "NO_DATA": (~npz & raw_ok & (raw_sky == 0), "no raw sky images, no npz"),
        "NO_DATA_OR_GAP": (~npz & ~raw_ok, "no npz; raw archive doesn't cover this night"),
        "PROCESSING_GAP": ((~npz & (raw_sky > 0)) | (npz & err),
                           np.where(err, "npz unreadable", "raw sky images but no npz")),
        "UNCLASSIFIED": (npz & ~have_metrics, "npz metrics not computed"),
        "LASER_FAIL": (have_metrics & laser_fail, "laser: " + out.laser_status.fillna("").astype(str)),
        "CLOUDY": (have_metrics & low_good & (cloudy >= thresholds["cloudy_night_frac"]),
                   "cloudy samples " + (cloudy * 100).round().astype("Int64").astype(str) + "%"),
        "SLIGHT_CLOUD": (have_metrics & low_good & (sky_share >= thresholds["slight_cloud_share"]),
                         "bad samples due to sky only: " + pd.Series(np.round(sky_share * 100), index=out.index)
                         .astype("Int64").astype(str) + "%"),
        "DEGRADED": (have_metrics & low_good,
                     "good samples " + (wq0 * 100).round().astype("Int64").astype(str) + "%; " + _main_causes(out)),
        "GOOD": (have_metrics, ""),
    }
    cat = pd.Series([None] * n, index=out.index, dtype=object)
    why = pd.Series([""] * n, index=out.index, dtype=object)
    for name in order:
        mask, reason = rules[name]
        mask = pd.Series(mask, index=out.index).fillna(False).astype(bool) & cat.isna()
        cat[mask] = name
        why[mask] = reason if isinstance(reason, str) else pd.Series(reason, index=out.index)[mask]
    out["category"] = cat
    out["category_reason"] = why
    return out
