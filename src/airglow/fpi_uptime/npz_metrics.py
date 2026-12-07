"""Tier 2: per-night metrics from a processed npz (FPI_Results).

Re-implements the pieces of the pipeline needed to explain a night's quality
(FPIprocess.process_instr: quality flags, laser_is_drifting) as separate
metrics, so that sky causes (clouds) and instrument causes (laser, CCD) can be
reported apart.
"""
from __future__ import annotations

import datetime as _dt
import io
from typing import Any

import numpy as np

UTC = _dt.timezone.utc

NPZ_METRIC_COLUMNS = [
    "npz_instrument", "npz_site", "npz_lam0_nm",
    "reference", "n_samples", "n_zenith_samples",
    "sky_first_utc", "sky_last_utc", "hours_span", "hours_obs",
    "frac_wq0", "frac_wq1", "frac_wq2", "frac_tq0", "frac_tq1", "frac_tq2",
    "hours_wq0", "hours_tq0", "hours_wq01", "hours_tq01",
    "cloud_sensor_ok", "cloud_frac_some", "cloud_frac_cloudy", "cloud_median",
    "median_skyI", "median_sky_ccd_temp", "frac_ccd_warm",
    "n_laser_used", "laser_I_median", "n_laser_I_dev", "laser_I_frac_dev", "laser_dev_flag",
    "laser_chisqr_median", "wind_drift_ms", "wind_drift_flag", "laser_drift_flag",
    # per-sample causes of the quality flags (fractions of samples where each condition trips)
    "frac_c_skyI_low", "frac_c_skyB_high", "frac_c_zenith_ref", "frac_c_laser_drift",
    "frac_c_no_cloud_data", "frac_c_cloud_some", "frac_c_cloud_cloudy", "frac_c_ccd_warm",
    "frac_c_sigma_wind", "frac_c_sigma_T", "frac_c_manual",
    # samples with wq > 0 whose causes are only sky (clouds, skyI, skyB) / include an instrument cause
    "frac_wbad_sky_only", "frac_wbad_instrument",
    "flag_recon_match",
    "npz_error",
]

SKY_CAUSES = ("skyI_low", "skyB_high", "cloud_some", "cloud_cloudy")
INSTRUMENT_CAUSES = ("zenith_ref", "laser_drift", "ccd_warm", "no_cloud_data")


def flag_causes(r: dict, th: dict[str, float], ctx: dict | None, laser_drift: bool
                ) -> tuple[dict[str, np.ndarray], np.ndarray, np.ndarray]:
    """Per-sample conditions and the flags they produce, re-implementing
    FPIprocess.process_instr (same order and precedence).

    ``ctx``: ``tag`` (the image tag), ``skyI_thresh`` [q1, q2], ``skyB_thresh``
    (from fpiinfo.get_instr_info) and ``manual`` = fpiinfo.get_bad_data_flags
    (returned as [wind, temp]). As in the pipeline, the skyI test is applied only
    when the tag is 'X', and the manual flags are unpacked as [temp, wind].
    """
    ctx = ctx or {}
    n = len(r.get("sky_times") if r.get("sky_times") is not None else [])
    full = lambda v: np.full(n, bool(v))  # noqa: E731
    skyI, skyB = _arr(r, "skyI"), _arr(r, "skyB")
    if skyI.size != n:
        skyI = np.full(n, np.nan)
    if skyB.size != n:
        skyB = np.full(n, np.nan)
    clouds = r.get("Clouds")
    c = np.asarray(clouds.get("mean"), dtype=float).ravel() if isinstance(clouds, dict) and clouds.get("mean") is not None \
        else np.full(n, np.nan)
    if c.size != n:
        c = np.full(n, np.nan)
    ccd = _arr(r, "sky_ccd_temperature")
    sw, st = _arr(r, "sigma_fit_LOSwind"), _arr(r, "sigma_T")
    q1, q2 = ctx.get("skyI_thresh", (-np.inf, -np.inf))
    is_x = ctx.get("tag") == "X"
    with np.errstate(invalid="ignore"):
        cond = {
            "skyI_low": (skyI < q1) & is_x,
            "skyI_low2": (skyI < q2) & is_x,
            "skyB_high": skyB > ctx.get("skyB_thresh", np.inf),
            "zenith_ref": full(r.get("reference") == "zenith"),
            "laser_drift": full(laser_drift),
            "no_cloud_data": np.isnan(c),
            "cloud_some": c > th["cloud_some"],
            "cloud_cloudy": c > th["cloud_cloudy"],
            "ccd_warm": (ccd > th["ccd_warm_c"]) if ccd.size == n else np.zeros(n, bool),
            "sigma_wind": (sw > th["sigma_wind_max"]) if sw.size == n else np.zeros(n, bool),
            "sigma_T": (st > th["sigma_T_max"]) if st.size == n else np.zeros(n, bool),
        }
    man_w, man_t = (ctx.get("manual") or (0, 0))
    t_man, w_man = man_w, man_t      # the pipeline's swapped unpacking
    cond["manual"] = full(max(t_man, w_man) > 0)
    w = np.zeros(n)
    t = np.zeros(n)
    for name, (wv, tv) in [("skyI_low", (1, 1)), ("skyB_high", (1, 1)), ("zenith_ref", (1, 1)),
                           ("laser_drift", (1, None)), ("no_cloud_data", (1, 1)), ("cloud_some", (1, 1)),
                           ("ccd_warm", (1, 1)), ("cloud_cloudy", (2, 1)), ("skyI_low2", (2, 2)),
                           ("sigma_wind", (2, 2)), ("sigma_T", (2, 2))]:
        m = cond[name]
        w[m] = wv
        if tv is not None:
            t[m] = tv
    w = np.maximum(w, w_man)
    t = np.maximum(t, t_man)
    return cond, w, t



def load_npz(src: str | bytes | io.IOBase) -> tuple[dict, Any, Any]:
    """Return (FPI_Results, site, instrument).

    Older files are Python 2 pickles and need ``encoding='latin1'``.
    """
    if isinstance(src, (bytes, bytearray)):
        src = io.BytesIO(src)
    last = None
    for enc in ("ASCII", "latin1"):
        try:
            if hasattr(src, "seek"):
                src.seek(0)
            with np.load(src, allow_pickle=True, encoding=enc) as z:
                r = z["FPI_Results"].reshape(-1)[0]
                site = z["site"].reshape(-1)[0] if "site" in z.files else None
                instr = z["instrument"].reshape(-1)[0] if "instrument" in z.files else None
            return r, site, instr
        except UnicodeError as e:
            last = e
    raise last  # pragma: no cover


def _arr(r: dict, key: str, dtype=float) -> np.ndarray:
    v = r.get(key)
    if v is None:
        return np.array([], dtype=dtype)
    try:
        return np.asarray(v, dtype=dtype).ravel()
    except (TypeError, ValueError):
        return np.array([], dtype=dtype)


def _utc(times) -> list[_dt.datetime]:
    out = []
    for t in (times if times is not None else []):
        if isinstance(t, _dt.datetime):
            out.append(t.astimezone(UTC) if t.tzinfo else t.replace(tzinfo=UTC))
    return out


def _nanmedian(a: np.ndarray) -> float:
    a = a[np.isfinite(a)]
    return float(np.median(a)) if a.size else float("nan")


def _sample_hours(times: list[_dt.datetime], gap_factor: float = 3.0) -> np.ndarray:
    """Hours represented by each sample: the gap to the next sample, capped at
    ``gap_factor`` x the median gap (so outages don't count), and the median gap
    for the last sample."""
    n = len(times)
    if n == 0:
        return np.array([])
    if n == 1:
        return np.array([0.0])
    ts = np.array([t.timestamp() for t in times])
    order = np.argsort(ts)
    d = np.diff(ts[order]) / 3600.0
    med = float(np.median(d)) if d.size else 0.0
    d = np.minimum(d, gap_factor * med)
    h = np.empty(n)
    h[order] = np.append(d, med)
    return h


def _section(flags: np.ndarray, hours: np.ndarray, prefix: str, hours_key: str) -> dict:
    n = flags.size
    out = {f"frac_{prefix}{k}": (float(np.mean(flags == k)) if n else float("nan")) for k in (0, 1, 2)}
    ok = bool(n and hours.size == n)
    out[hours_key] = float(hours[flags == 0].sum()) if ok else float("nan")
    out[hours_key + "1"] = float(hours[flags <= 1].sum()) if ok else float("nan")   # hours_wq01 / hours_tq01
    return out


def npz_metrics(r: dict, thresholds: dict[str, float], site: Any = None, instrument: Any = None,
                ctx: dict | None = None) -> dict:
    """Tier-2 metrics for one npz. ``thresholds`` as in config.DEFAULT_THRESHOLDS;
    ``ctx`` as in ``flag_causes`` (without it the skyI/skyB/manual causes read as 0)."""
    th = thresholds
    m: dict[str, Any] = {k: None for k in NPZ_METRIC_COLUMNS}
    m["npz_site"] = str(site) if site is not None else None
    m["npz_instrument"] = str(instrument) if instrument is not None else None
    lam0 = r.get("lam0")
    m["npz_lam0_nm"] = float(lam0) * 1e9 if isinstance(lam0, (int, float, np.floating)) else None
    m["reference"] = str(r.get("reference")) if r.get("reference") is not None else None

    times = _utc(r.get("sky_times"))
    n = len(times)
    m["n_samples"] = n
    direction = [str(d) for d in (r.get("direction") if r.get("direction") is not None else [])]
    m["n_zenith_samples"] = sum(d == "Zenith" for d in direction)
    hours = _sample_hours(times)
    if n:
        m["sky_first_utc"], m["sky_last_utc"] = min(times), max(times)
        m["hours_span"] = (max(times) - min(times)).total_seconds() / 3600.0
        m["hours_obs"] = float(hours.sum())

    wq, tq = _arr(r, "wind_quality_flag"), _arr(r, "temp_quality_flag")
    m.update(_section(wq, hours, "wq", "hours_wq0"))
    m.update(_section(tq, hours, "tq", "hours_tq0"))

    clouds = r.get("Clouds")
    c = np.asarray(clouds.get("mean"), dtype=float).ravel() if isinstance(clouds, dict) and clouds.get("mean") is not None \
        else np.full(n, np.nan)
    fin = np.isfinite(c)
    m["cloud_sensor_ok"] = bool(fin.any())
    if fin.any():
        m["cloud_frac_some"] = float(np.mean(c[fin] > th["cloud_some"]))
        m["cloud_frac_cloudy"] = float(np.mean(c[fin] > th["cloud_cloudy"]))
        m["cloud_median"] = float(np.median(c[fin]))

    m["median_skyI"] = _nanmedian(_arr(r, "skyI"))
    ccd = _arr(r, "sky_ccd_temperature")
    m["median_sky_ccd_temp"] = _nanmedian(ccd)
    m["frac_ccd_warm"] = float(np.mean(ccd > th["ccd_warm_c"])) if ccd.size else float("nan")

    # Laser, as FPIprocess.laser_is_drifting computes it.
    lv = r.get("laser_value") if isinstance(r.get("laser_value"), dict) else {}
    lasI = np.asarray(lv.get("I", []), dtype=float).ravel()
    lt = r.get("laser_times")
    m["n_laser_used"] = int(len(lt)) if lt is not None else int(lasI.size)
    if lasI.size:
        med = float(np.median(lasI))
        dev = np.abs(lasI - med) / med if med else np.full(lasI.shape, np.inf)
        m["laser_I_median"] = med
        m["n_laser_I_dev"] = int(np.sum(dev > th["laser_dev_frac"]))
        m["laser_I_frac_dev"] = float(np.mean(dev > th["laser_dev_frac"]))
        m["laser_dev_flag"] = bool(m["n_laser_I_dev"] > th["laser_dev_count"])
    else:
        m["laser_dev_flag"] = False
    m["laser_chisqr_median"] = _nanmedian(_arr(r, "laser_chisqr"))

    los = _arr(r, "LOSwind")
    w = np.array([v for v, d in zip(los, direction) if d == "Zenith"])
    if w.size:
        m["wind_drift_ms"] = float(abs(np.median(w[-5:]) - np.median(w[:5])))
        m["wind_drift_flag"] = bool(m["wind_drift_ms"] > th["wind_drift_ms"])
    else:
        m["wind_drift_flag"] = False
    # The pipeline returns False for a zenith-reference night.
    m["laser_drift_flag"] = bool(m["reference"] == "laser" and m["wind_drift_flag"] and m["laser_dev_flag"])

    if n:
        cond, w_rec, t_rec = flag_causes(r, th, ctx, m["laser_drift_flag"])
        for k in ("skyI_low", "skyB_high", "zenith_ref", "laser_drift", "no_cloud_data", "cloud_some",
                  "cloud_cloudy", "ccd_warm", "sigma_wind", "sigma_T", "manual"):
            m[f"frac_c_{k}"] = float(np.mean(cond[k]))
        if wq.size == n:
            bad = wq > 0
            sky = np.any([cond[k] for k in SKY_CAUSES], axis=0)
            inst = np.any([cond[k] for k in INSTRUMENT_CAUSES], axis=0)
            other = cond["sigma_wind"] | cond["sigma_T"] | cond["manual"]
            m["frac_wbad_sky_only"] = float(np.mean(bad & sky & ~inst & ~other))
            m["frac_wbad_instrument"] = float(np.mean(bad & inst))
            if tq.size == n:
                m["flag_recon_match"] = float(np.mean((w_rec == wq) & (t_rec == tq)))
    return m


# ---------------------------------------------------------------- runner

def flag_context(instrument: str, night, tag: str | None) -> dict:
    """Per-night inputs to the pipeline's flag logic, from fpiinfo (evaluated for that night)."""
    import datetime as dt

    from airglow import fpiinfo

    dn = dt.datetime(night.year, night.month, night.day)
    try:
        info = fpiinfo.get_instr_info(instrument, dn)
        manual = [int(x) for x in fpiinfo.get_bad_data_flags(instrument, dn)]
    except Exception:  # noqa: BLE001 - unknown instrument in a test or odd npz
        return {"tag": tag}
    q = info.get("skyI_quality_thresh", (-np.inf, -np.inf))
    return {"tag": tag, "skyI_thresh": [float(q[0]), float(q[1])],
            "skyB_thresh": float(info.get("skyB_quality_thresh", np.inf)), "manual": manual}

CACHE_VERSION = 3   # bump when npz_metrics() output changes


def add_npz_metrics(records, store, thresholds: dict[str, float], cache_dir=None,
                    workers: int = 8, progress=None):
    """Return ``records`` with the tier-2 columns filled in for rows that have an npz.

    Each npz is downloaded once (GET) and its metrics cached by key + ETag. A file
    that can't be read gets ``npz_error`` set instead of failing the run.
    """
    import pandas as pd
    from concurrent.futures import ThreadPoolExecutor

    from .cache import MetricCache

    import json

    cache = MetricCache(cache_dir, "npz", CACHE_VERSION)
    cols_needed = ["npz_key", "npz_etag", "instrument", "night", "tag"]
    todo = records.loc[records.npz_key.notna(), cols_needed].drop_duplicates("npz_key")
    results: dict[str, dict] = {}
    missing = []
    for key, etag, instr, night, tag in todo.itertuples(index=False):
        ctx = flag_context(instr, night, tag)
        # the cache key includes everything the metrics depend on besides the file
        ckey = etag + "|" + json.dumps({"ctx": ctx, "th": thresholds}, sort_keys=True, default=str)
        hit = cache.get(key, ckey)
        if hit is not None:
            results[key] = hit
        else:
            missing.append((key, ckey, ctx))

    def work(item):
        key, etag, ctx = item
        try:
            r, site, instr = load_npz(store.get_bytes(key))
            m = npz_metrics(r, thresholds, site, instr, ctx)
        except Exception as e:  # noqa: BLE001 - record and continue
            m = {k: None for k in NPZ_METRIC_COLUMNS}
            m["npz_error"] = f"{type(e).__name__}: {e}"[:300]
        cache.put(key, etag, m)
        return key, m

    if missing:
        if hasattr(store, "client"):
            store.client  # create the boto3 client before threads share it
        with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
            for i, (key, m) in enumerate(ex.map(work, missing), 1):
                results[key] = m
                if progress and (i % 100 == 0 or i == len(missing)):
                    progress(f"npz metrics: {i}/{len(missing)} downloaded ({len(results)} total)")

    cols = pd.DataFrame.from_dict(results, orient="index", columns=NPZ_METRIC_COLUMNS)
    cols.index.name = "npz_key"
    out = records.drop(columns=[c for c in NPZ_METRIC_COLUMNS if c in records.columns])
    out = out.merge(cols.reset_index(), on="npz_key", how="left")
    for c in ("sky_first_utc", "sky_last_utc"):
        out[c] = pd.to_datetime(out[c], utc=True)
    for c in ("n_samples", "n_zenith_samples", "n_laser_used", "n_laser_I_dev"):
        out[c] = out[c].astype("Int64")
    for c in ("cloud_sensor_ok", "laser_dev_flag", "wind_drift_flag", "laser_drift_flag"):
        out[c] = out[c].astype("boolean")
    return out
