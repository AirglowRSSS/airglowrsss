"""
Diagnostics for the refit comparison notebook (notebooks/refit_compare.ipynb).

Read-only helpers that answer three questions about a night:

- which code version ran (code_version, has_commit);
- what the laser gate says about the night's own laser, and what the
  re-flag does with it (gate_table, reflag_local);
- does a night's temperature continue from its laser-referenced neighbours
  (neighbour_series, nightly_T), and why a fit is poor (fit_health,
  flag_log_lines, history_table).

Nothing here writes to the bucket. The source is a refit.S3Source.
"""
import contextlib
import datetime
import io
import os
import re
import shutil
import subprocess

import numpy as np

from airglow import calibration_history, cloud_baseline, fpi_names, fpiinfo, refit


# ---------------------------------------------------------------------------
# Code version
# ---------------------------------------------------------------------------

def _git(repo, *args):
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)


def code_version(repo):
    """(short commit, has uncommitted changes to tracked files) of a checkout."""
    head = _git(repo, "rev-parse", "--short", "HEAD").stdout.strip() or "unknown"
    dirty = bool(_git(repo, "status", "--porcelain", "--untracked-files=no").stdout.strip())
    return head, dirty


def has_commit(repo, commit):
    """True when `commit` is an ancestor of (or equal to) the checkout's HEAD."""
    return _git(repo, "merge-base", "--is-ancestor", commit, "HEAD").returncode == 0


# ---------------------------------------------------------------------------
# Per-night numbers from FPI_Results
# ---------------------------------------------------------------------------

def _arr(res, key):
    v = (res or {}).get(key)
    if v is None:
        return np.array([])
    try:
        return np.asarray(v, float).reshape(-1)
    except (TypeError, ValueError):
        return np.array([])


def nightly_T(res, max_sigma=50.0):
    """Median temperature of the samples with sigma_T < max_sigma:
    {'median', 'n', 'n_total'} (median is NaN when no sample qualifies)."""
    T, s = _arr(res, "T"), _arr(res, "sigma_T")
    n = min(len(T), len(s))
    T, s = T[:n], s[:n]
    ok = np.isfinite(T) & np.isfinite(s) & (s < max_sigma)
    return {"median": float(np.median(T[ok])) if ok.any() else float("nan"), "n": int(ok.sum()), "n_total": int(n)}


def _flag_counts(res, which):
    f = _arr(res, f"{which}_quality_flag")
    f = f[np.isfinite(f)].astype(int)
    return [int((f == k).sum()) for k in (0, 1, 2)]


def _q(a, p):
    a = a[np.isfinite(a)]
    return float(np.percentile(a, p)) if len(a) else float("nan")


def fit_health(res, max_sigma=50.0):
    """Why a night's fit is poor: sample counts, error distributions, flag
    counts, and the calibration and centre provenance stored with the night."""
    T, sT = _arr(res, "T"), _arr(res, "sigma_T")
    w, sw = _arr(res, "LOSwind"), _arr(res, "sigma_fit_LOSwind")
    cm = (res or {}).get("Clouds")
    cloud = _arr(cm, "mean") if isinstance(cm, dict) else np.array([])
    out = {
        "n_samples": int(len(T)),
        "T_finite": int(np.isfinite(T).sum()),
        "sigma_T_median": _q(sT, 50),
        "sigma_T_p90": _q(sT, 90),
        "frac_sigma_T_lt_max": float(np.mean(sT[np.isfinite(sT)] < max_sigma)) if np.isfinite(sT).any() else float("nan"),
        "wind_finite": int(np.isfinite(w).sum()),
        "sigma_fit_wind_median": _q(sw, 50),
        "skyI_median": _q(_arr(res, "skyI"), 50),
        "ccd_temp_max": float(np.nanmax(_arr(res, "sky_ccd_temperature"))) if np.isfinite(_arr(res, "sky_ccd_temperature")).any() else float("nan"),
        "cloud_median": _q(cloud, 50),
        "T012": _flag_counts(res, "temp"),
        "W012": _flag_counts(res, "wind"),
    }
    for k in ("reference", "doppler_zero_status", "doppler_zero_reason", "calibration_source", "calibration_night",
              "calibration_age_days", "calibration_across_break", "center_source", "center_disagreement_px",
              "center_break", "sky_center_status", "sky_center_ratio", "center_used", "sky_center_offset",
              "sky_center_offset_measured", "sky_center_circle_agreement_px", "cloud_baseline", "cloud_thresh",
              "processing_version"):
        out[k] = (res or {}).get(k)
    trend = (res or {}).get("center_trend")
    out["center_trend_range_px"] = (None if not trend else
                                    [round(max(trend["x"]) - min(trend["x"]), 3), round(max(trend["y"]) - min(trend["y"]), 3)])
    return out


_LOG_PATTERN = re.compile(r"(?i)flag|calibration|doppler|cent(er|re)|sigma|zen ref|laser drift|cloud thresh|baseline")


_REFLAG_MARKER = "Rerunning processing to obtain new cloud"      # process_instr(use_npz=True)


def flag_log_lines(text, limit=60):
    """The lines of a processing log about flags, calibration, centre and
    Doppler reference (first `limit`). A re-flag appends to the night's log: then
    only the latest re-flag is read, or the original fit's lines fill the limit."""
    text = text or ""
    if _REFLAG_MARKER in text:
        text = text[text.rindex(_REFLAG_MARKER):]
    lines = [l.strip() for l in text.splitlines() if _LOG_PATTERN.search(l)]
    return lines[:limit]


# ---------------------------------------------------------------------------
# Calibration history
# ---------------------------------------------------------------------------

def _years(start, end):
    return range(int(start[:4]), int(end[:4]) + 1)


def _records(source, instrument, start, end, dates=None):
    keys = calibration_history.list_dates(source.client, source.bucket, instrument, _years(start, end))
    sel = sorted(d for d in keys if (dates is None and start <= d <= end) or (dates is not None and d in dates))
    out = []
    for d in sel:
        rec = calibration_history.get_record(source.client, source.bucket, keys[d])
        if rec:
            out.append(rec)
    return out


def _record_row(rec):
    gate = rec.get("gate") or {}
    verdict, reasons = calibration_history.laser_verdict(gate)
    params, centre = rec.get("params") or {}, rec.get("center") or [np.nan, np.nan]
    return {"date": rec.get("date"), "site": rec.get("site"), "passed": gate.get("passed"),
            "verdict": verdict, "reasons": ",".join(gate.get("reasons") or []),
            "break": bool(rec.get("break")), "manual_break": bool(rec.get("manual_break")),
            "n_laser": rec.get("n_laser"), "laser_chi": rec.get("laser_chi"), "center_std": rec.get("center_std"),
            "cx": centre[0], "cy": centre[1], "a1": params.get("a1"), "b0": params.get("b0")}


def history_table(source, instrument, start, end):
    """The calibration-history records of [start, end] (one row per laser night):
    gate result and verdict, break flags, laser quality, centre and a1, b0."""
    import pandas as pd
    return pd.DataFrame([_record_row(r) for r in _records(source, instrument, start, end)])


def expected_T_flag(verdict):
    """Temperature flag a laser night gets from its verdict: 0 when ok, 1 when a
    jump is flagged (the laser fit is kept), None when the night is refitted
    with the history calibration (the flag then comes from that calibration)."""
    return {"ok": 0, "flag": 1}.get(verdict)


def gate_table(source, instrument, dates):
    """For each night: its calibration record, gate verdict and the T flag a
    laser fit would get. A night without a record is a no-laser night."""
    import pandas as pd
    rows = []
    start, end = min(dates), max(dates)
    by_date = {r["date"]: r for r in _records(source, instrument, start, end, dates=set(dates))}
    for d in dates:
        rec = by_date.get(d)
        if rec is None:
            rows.append({"date": d, "in_history": False})
            continue
        row = _record_row(rec)
        row["in_history"] = True
        row["expected_T_flag"] = expected_T_flag(row["verdict"])
        rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Neighbouring nights
# ---------------------------------------------------------------------------

def _shift(date, days):
    return (datetime.datetime.strptime(date, "%Y%m%d") + datetime.timedelta(days=days)).strftime("%Y%m%d")


def archived_night(source, keys, line, cache_dir):
    """The archived FPI_Results of one line from a night's npz keys, or None."""
    for key in keys:
        if fpi_names.line_of_basename(os.path.basename(key)[:-4]) == line:
            path = os.path.join(cache_dir, os.path.basename(key))
            if not os.path.exists(path):
                source.download(key, path)
            return refit.load_results(path)
    return None


def neighbour_series(source, instrument, line, date, span, cache_dir, max_sigma=50.0):
    """Archived nightly median T of one line for the nights within `span` days
    of `date`: a list of {'date', 'median', 'n', 'reference', 'T012'} sorted by
    date. Nights without an archived npz for the line are left out."""
    start, end = _shift(date, -span), _shift(date, span)
    nights = refit.result_nights(source, instrument, start, end)
    out = []
    for d in sorted(nights):
        res = archived_night(source, nights[d], line, cache_dir)
        if res is None:
            continue
        t = nightly_T(res, max_sigma)
        out.append({"date": d, "median": t["median"], "n": t["n"], "reference": res.get("reference"),
                    "T012": _flag_counts(res, "temp")})
    return out


def offset_vs_neighbours(series, date, value, laser_only=True, exclude_target=True):
    """value minus the median of the neighbours' nightly medians (laser-referenced
    nights only by default; the night itself is excluded). NaN when none."""
    vals = [s["median"] for s in series
            if np.isfinite(s["median"]) and not (exclude_target and s["date"] == date)
            and (not laser_only or s["reference"] == "laser")]
    return float(value - np.median(vals)) if vals and np.isfinite(value) else float("nan"), len(vals)


# ---------------------------------------------------------------------------
# Local re-flag with the night's laser gate (reprocess_fpi_npz.py without writes)
# ---------------------------------------------------------------------------

def reflag_local(source, instrument, date, tag, workdir, gate="lookup", cloud_method="seasonal"):
    """Re-run process_instr(use_npz=True) on the archived npz of one line, as
    scripts/reprocess_fpi_npz.py does, but locally: nothing is written to the
    bucket, the website or Madrigal. gate: 'lookup' reads the night's record
    from the calibration history (as the script does), or a gate dict / None.
    Returns {'old', 'new', 'thresh', 'log', 'gate', 'verdict'}."""
    from airglow import FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import cloud_night_keys
    nominal = refit._d(date)
    site = fpiinfo.get_site_of(instrument, nominal)
    stubs = refit.stubs(workdir)
    name = f"{instrument}_{site}_{date}{fpi_names.line_suffix(tag)}"
    key = None
    for sfx in fpi_names.npz_suffix_candidates(tag):
        cand = f"{source.results_path}/{date[:4]}/{instrument}_{site}_{date}{sfx}.npz"
        if source.download(cand, stubs["results"] + name + ".npz", missing_ok=True):
            key = cand
            break
    if key is None:
        raise FileNotFoundError(f"no archived npz for {instrument} {date} {tag}")
    source.download(key[:-4] + ".log", stubs["results"] + name + ".log", missing_ok=True)
    for k in cloud_night_keys(site, date):
        source.download(k, os.path.join(workdir, k), missing_ok=True)
    if gate == "lookup":
        rec = calibration_history.get_record(
            source.client, source.bucket, calibration_history.record_key(instrument, site, date))
        gate = (rec or {}).get("gate")
    verdict, _ = calibration_history.laser_verdict(gate)
    base, thresh, src = cloud_baseline.site_baseline(source.client, source.bucket, site, date,
                                                     method=cloud_method, cache=True)
    old = refit.load_results(stubs["results"] + name + ".npz")
    with contextlib.redirect_stdout(io.StringIO()):     # the sensor readers print every file name
        FPIprocess.process_instr(
            instrument, nominal.year, nominal.timetuple().tm_yday, mysql=None, reference=None, use_npz=True,
            sky_line_tag=tag, bw_dir=stubs["cloudsensor"], cloud_thresh=thresh, cloud_baseline=base,
            cloud_baseline_source=src, laser_gate=gate, x300_dir=stubs["templogs/x300"],
            results_stub=stubs["results"], madrigal_stub=stubs["madrigal"], share_stub=stubs["share"],
            temp_plots_stub=stubs["temporary_plots"], send_to_website=False, send_to_madrigal=False)
    new = refit.load_results(stubs["results"] + name + ".npz")
    log = open(stubs["results"] + name + ".log").read() if os.path.exists(stubs["results"] + name + ".log") else ""
    shutil.rmtree(os.path.join(workdir, "cloudsensor"), ignore_errors=True)
    return {"old": old, "new": new, "thresh": thresh, "log": log, "gate": gate, "verdict": verdict}


def same_values(old, new, key):
    """True when an array of two FPI_Results is identical (NaNs compare equal).
    Flag counts cannot show this: a new cloud threshold changes the wind flags
    and leaves the winds alone."""
    a, b = _arr(old, key), _arr(new, key)
    return len(a) > 0 and np.array_equal(a, b, equal_nan=True)


def _n_changed(old, new, key):
    """Number of samples whose value differs, or None when the arrays do not match up."""
    a, b = _arr(old, key), _arr(new, key)
    return int(np.sum(a != b)) if len(a) == len(b) else None


def calibration_line(log):
    """The last 'Calibration: ... -> Tn' line of a processing log (what the
    calibration alone does to the T flag), or None."""
    lines = [l.strip() for l in (log or "").splitlines() if "Calibration:" in l]
    return lines[-1] if lines else None


def reflag_job(args):
    """Process-pool job: reflag_local for one line of one night with a read-only
    source, returning a small summary (the results themselves stay in the work
    folder, outdir/reflag/{instrument}/{date}/{tag}). args: (env, instrument,
    date, tag, outdir)."""
    import matplotlib
    matplotlib.use("Agg")
    env, instrument, date, tag, outdir = args
    out = {"instrument": instrument, "night": date, "tag": tag}
    try:
        r = reflag_local(refit.source_from_env(env), instrument, date, tag,
                         os.path.join(outdir, "reflag", instrument, date, tag))
        old, new = r["old"], r["new"]
        out.update({"verdict": r["verdict"], "reasons": ",".join((r["gate"] or {}).get("reasons") or []),
                    "reference": f"{old.get('reference')} -> {new.get('reference')}",
                    "T012 old": _flag_counts(old, "temp"), "T012 new": _flag_counts(new, "temp"),
                    "W012 old": _flag_counts(old, "wind"), "W012 new": _flag_counts(new, "wind"),
                    "median T old": nightly_T(old)["median"], "median T new": nightly_T(new)["median"],
                    "winds identical": same_values(old, new, "LOSwind"), "T identical": same_values(old, new, "T"),
                    "W flags changed": _n_changed(old, new, "wind_quality_flag"),
                    "cloud thresh old": old.get("cloud_thresh"), "cloud thresh new": new.get("cloud_thresh"),
                    "calibration": calibration_line(r["log"]),
                    "log": flag_log_lines(r["log"]), "full_log": r["log"]})
    except Exception as err:
        out["error"] = f"{type(err).__name__}: {err}"
    import matplotlib.pyplot as plt
    plt.close("all")                      # process_instr leaves its figures open
    return out
