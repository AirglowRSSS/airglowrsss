"""
How bright are laser frames with and without laser light? A survey for
choosing the threshold that tells them apart (scripts/survey_laser_brightness.py).
Reads only.

FPI.ParameterFit ignores a laser frame only when p95 - p5 of the image is
below LAS_I_THRESH (13 counts). A frame without laser light can pass that: on
minime05 2024-09-01 (laser dead) faint sky rings leaking into the laser
frames gave 18-21 counts. The night was still handled as no-laser because
FindCenter failed on all but one frame; with brighter sky rings it could
succeed and the sky rings would be fitted as the laser.

For one or more frames from the middle of each night this measures:
- contrast: 99.9th percentile - median (rings present: ~200 counts on a good
  minime10 night, ~20 without laser light);
- fpi_I: p95 - p5, FPI's own measure, and fpi_uses (fpi_I >= 13);
- center_found: whether FPI.FindCenter returns a finite centre (as FPI does
  next, on the frames it keeps);
grouped by what the calibration history says about the night:
- 'ok': a laser record whose gate passed;
- 'flagged': a record that failed the gate on chi or a jump (laser kept);
- 'unusable': a record with an unusable verdict (few laser images, centre
  scatter, failed fit);
- 'no record': no laser record (the laser fit failed or there was no laser):
  outages, the nights a threshold must reject.
"""
import datetime
import os
import warnings

import numpy as np

from airglow import calibration_history as ch
from airglow import fpiinfo, refit

FPI_LAS_I_THRESH = 13.0
CATEGORIES = ("ok", "flagged", "unusable", "no record")


def night_category(rec):
    """'ok' / 'flagged' / 'unusable' / 'no record' from a calibration record (or None)."""
    if not rec:
        return "no record"
    gate = rec.get("gate") or {}
    if gate.get("passed"):
        return "ok"
    verdict, _ = ch.laser_verdict(gate)
    return "unusable" if verdict == "refit" else "flagged"


def plan(source, instrument, start, end, every=7, log=print):
    """[{'date', 'site', 'category', 'record'}] of the nights to survey: every
    night that has results and is not 'ok', and every `every`-th 'ok' night."""
    nights = refit.result_nights(source, instrument, start, end)
    years = range(int(start[:4]), int(end[:4]) + 1)
    keys = ch.list_dates(source.client, source.bucket, instrument, years)
    out, n_ok = [], 0
    for date in sorted(nights):
        rec = ch.get_record(source.client, source.bucket, keys[date]) if date in keys else None
        cat = night_category(rec)
        if cat == "ok":
            n_ok += 1
            if (n_ok - 1) % max(1, every):
                continue
        site = fpiinfo.get_site_of(instrument, datetime.datetime.strptime(date, "%Y%m%d"))
        if site is None:
            continue
        out.append({"date": date, "site": site, "category": cat, "record": rec})
    counts = ", ".join("%s %d" % (c, sum(n["category"] == c for n in out)) for c in CATEGORIES)
    log(f"{instrument}: {len(nights)} nights with results, {len(out)} to survey ({counts})")
    return out


def pick_frames(keys, n=1):
    """n keys spread over the night (n=1: the middle one)."""
    if not keys:
        return []
    if n == 1:
        return [keys[len(keys) // 2]]
    idx = sorted(set(np.linspace(0, len(keys) - 1, n).round().astype(int)))
    return [keys[i] for i in idx]


def measure(path):
    """{'contrast', 'fpi_I', 'fpi_uses', 'p999', 'median', 'center_found',
    'cx', 'cy', 'exposure', 'ccd_temp', 'time'} of one laser frame."""
    from airglow import FPI
    img = FPI.ReadIMG(path)
    a = np.asarray(img, float)
    p5, p50, p95, p999 = np.percentile(a, [5, 50, 95, 99.9])
    with warnings.catch_warnings(), np.errstate(all="ignore"):
        warnings.simplefilter("ignore")
        try:
            cx, cy = FPI.FindCenter(a)
        except Exception:
            cx, cy = np.nan, np.nan
    cx = np.nan if cx is None else float(cx)
    cy = np.nan if cy is None else float(cy)
    info = img.info
    return {"contrast": float(p999 - p50), "fpi_I": float(p95 - p5), "fpi_uses": bool(p95 - p5 >= FPI_LAS_I_THRESH),
            "p999": float(p999), "median": float(p50), "center_found": bool(np.isfinite(cx)),
            "cx": cx, "cy": cy, "exposure": info.get("ExposureTime"), "ccd_temp": info.get("CCDTemperature"),
            "time": info.get("LocalTime")}


def survey_night(source, instrument, night, cache_dir, frames=1, keep=False):
    """Rows (one per frame measured) of one night; one row with n_frames 0
    when the night has no laser frames at all."""
    from airglow import refit_review
    rec = night["record"] or {}
    base = {"instrument": instrument, "date": night["date"], "site": night["site"], "category": night["category"],
            "verdict_reasons": ",".join((rec.get("gate") or {}).get("reasons") or []),
            "record_center_x": (rec.get("center") or [np.nan, np.nan])[0],
            "record_center_y": (rec.get("center") or [np.nan, np.nan])[1]}
    keys = refit_review.raw_keys(source, instrument, night["date"], ("laser",))["laser"]
    if not keys:
        return [dict(base, n_frames=0)]
    rows = []
    for key in pick_frames(keys, frames):
        path = os.path.join(cache_dir, key)
        try:
            if not os.path.exists(path):
                source.download(key, path)
            m = measure(path)
        except Exception as err:
            rows.append(dict(base, n_frames=len(keys), file=os.path.basename(key), error=f"{type(err).__name__}: {err}"))
            continue
        finally:
            if not keep and os.path.exists(path):
                os.remove(path)
        rows.append(dict(base, n_frames=len(keys), file=os.path.basename(key), **m))
    return rows


def summary(df):
    """Per instrument and category: nights, frames, quantiles of contrast and
    fpi_I, and the fractions FPI would use and finds a centre on."""
    import pandas as pd
    rows = []
    d = df[df.get("contrast", pd.Series(dtype=float)).notna()] if "contrast" in df else df.iloc[:0]
    for (instr, cat), g in d.groupby(["instrument", "category"]):
        row = {"instrument": instr, "category": cat, "nights": g.date.nunique(), "frames": len(g)}
        for k in ("contrast", "fpi_I"):
            q = np.percentile(g[k], [1, 5, 50, 95, 99])
            row.update({f"{k}_p{p}": round(float(v), 1) for p, v in zip((1, 5, 50, 95, 99), q)})
        row["fpi_uses"] = round(float(g.fpi_uses.mean()), 3)
        row["center_found"] = round(float(g.center_found.mean()), 3)
        rows.append(row)
    out = pd.DataFrame(rows)
    if len(out):
        out["category"] = pd.Categorical(out.category, CATEGORIES, ordered=True)
        out = out.sort_values(["instrument", "category"]).reset_index(drop=True)
    return out


def suggest(df, measure_key="contrast"):
    """Per instrument: the 'ok' frames' 1st percentile and minimum, the 'no
    record' frames' 99th percentile and maximum, and a threshold between them
    (geometric mean of the two percentiles) when they separate. Frames in
    other categories are not used: they mix dim lasers and missing ones."""
    import pandas as pd
    rows = []
    if measure_key not in df:
        return pd.DataFrame(rows)
    d = df[df[measure_key].notna()]
    for instr, g in d.groupby("instrument"):
        ok, none = g[g.category == "ok"][measure_key], g[g.category == "no record"][measure_key]
        row = {"instrument": instr, "measure": measure_key, "ok_frames": len(ok), "no_record_frames": len(none)}
        if len(ok):
            row.update(ok_min=float(ok.min()), ok_p1=float(np.percentile(ok, 1)))
        if len(none):
            row.update(no_record_p99=float(np.percentile(none, 99)), no_record_max=float(none.max()))
        if len(ok) and len(none):
            lo, hi = row["no_record_p99"], row["ok_p1"]
            row["separates"] = bool(hi > lo)
            row["threshold"] = round(float(np.sqrt(max(lo, 1e-3) * hi)), 1) if hi > lo else None
            row["ok_below_threshold"] = int((ok < row["threshold"]).sum()) if row["threshold"] else None
            row["no_record_above_threshold"] = int((none >= row["threshold"]).sum()) if row["threshold"] else None
        rows.append(row)
    return pd.DataFrame(rows)


def plot(df, instrument, measure_key="contrast", thresholds=()):
    """Histogram (log x) of a measure by category for one instrument, with
    FPI's threshold (fpi_I) and any suggested thresholds."""
    import matplotlib.pyplot as plt
    d = df[(df.instrument == instrument) & df[measure_key].notna()] if measure_key in df else df.iloc[:0]
    fig, ax = plt.subplots(figsize=(11, 4))
    if not len(d):
        ax.text(0.5, 0.5, "no frames", ha="center", transform=ax.transAxes)
        return fig
    v = d[measure_key].clip(lower=1)
    bins = np.logspace(np.log10(v.min()) - 0.05, np.log10(v.max()) + 0.05, 60)
    colors = {"ok": "k", "flagged": "C0", "unusable": "C1", "no record": "C3"}
    for cat in CATEGORIES:
        x = v[d.category == cat]
        if len(x):
            ax.hist(x, bins=bins, histtype="step", lw=1.5, color=colors[cat], label=f"{cat} ({len(x)})")
    if measure_key == "fpi_I":
        ax.axvline(FPI_LAS_I_THRESH, color="0.4", ls="--", label=f"FPI LAS_I_THRESH {FPI_LAS_I_THRESH:g}")
    for t in thresholds:
        if t:
            ax.axvline(t, color="C2", ls="-", label=f"suggested {t:g}")
    ax.set_xscale("log")
    ax.set_xlabel(f"{measure_key} [counts]")
    ax.set_ylabel("frames")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    ax.set_title(f"{instrument}: laser-frame {measure_key} by calibration-history category")
    fig.tight_layout()
    return fig


# ---------------------------------------------------------------------------
# Which recorded nights were fitted mostly on frames without laser light
# ---------------------------------------------------------------------------

DEFAULT_I_PER_CONTRAST = 1.24     # fitted fringe intensity I / contrast on a good minime10 night (corr 0.99)


def i_per_contrast(survey, nights):
    """Median fitted I / contrast per instrument, from survey frames that a
    night's fit used: survey rows (instrument, date, file, contrast) and
    nights {(instrument, date): {file: I}}. {instrument: (ratio, n frames)}."""
    out = {}
    if survey is None or not len(survey):
        return out
    for instr, g in survey[survey.contrast.notna()].groupby("instrument"):
        r = [nights[(instr, d)][f] / c for d, f, c in zip(g.date, g.file, g.contrast)
             if (instr, d) in nights and f in nights[(instr, d)] and c >= 35]
        if r:
            out[instr] = (float(np.median(r)), len(r))
    return out


def night_light(res, i_thresh):
    """{'n_laser', 'n_no_light', 'I_median', 'I_min'} of one night's stored laser
    fit: frames whose fitted fringe intensity I is below i_thresh count as
    without laser light."""
    fns = res.get("laser_fns", []) or []
    I = np.asarray((res.get("laser_value") or {}).get("I", []), float)
    if not len(fns) or len(I) != len(fns):
        return {"n_laser": len(fns), "n_no_light": None, "I_median": None, "I_min": None}
    return {"n_laser": len(fns), "n_no_light": int((I < i_thresh).sum()),
            "I_median": round(float(np.median(I)), 1), "I_min": round(float(np.min(I)), 1)}


def night_bad_fits(res):
    """{'n_bad_fit', 'chi_median', 'chi_max'} of one night's stored laser fit:
    frames that FPI's chi^2 rule (FPI.laser_chi_outliers) would now ignore."""
    from airglow import FPI
    chi = res.get("laser_chisqr")
    chi = np.asarray([] if chi is None else chi, float)
    if not len(chi):
        return {"n_bad_fit": None, "chi_median": None, "chi_max": None}
    return {"n_bad_fit": len(FPI.laser_chi_outliers(chi)), "chi_median": round(float(np.nanmedian(chi)), 1),
            "chi_max": round(float(np.nanmax(chi)), 1)}


def check_night(source, instrument, date, keys, cache_dir):
    """{file: I} and the night's stored-fit summary from its red results file
    (another line if there is no red one); None without a laser fit."""
    from airglow import refit_review
    key = refit_review.key_for(keys, "red") or sorted(keys)[0]
    path = os.path.join(cache_dir, os.path.basename(key))
    try:
        source.download(key, path)
        res = refit.load_results(path)
    finally:
        if os.path.exists(path):
            os.remove(path)
    fns = [os.path.basename(f) for f in res.get("laser_fns", []) or []]
    I = list((res.get("laser_value") or {}).get("I", []))
    chi = res.get("laser_chisqr")
    chi = [] if chi is None else [float(x) for x in chi]
    return {"key": key, "reference": res.get("reference"),
            "res": {"laser_fns": fns, "laser_value": {"I": I}, "laser_chisqr": chi},
            "I_by_file": dict(zip(fns, map(float, I))) if len(I) == len(fns) else {}}
