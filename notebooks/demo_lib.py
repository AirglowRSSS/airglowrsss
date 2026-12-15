"""
Helpers for fpi_pipeline_fixes_demo.ipynb. Read-only on the bucket (CachedStore
refuses writes); everything is computed locally under the cache folder.
"""
import datetime
import glob
import json
import os
import pickle
import shutil
import tempfile
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

import numpy as np
import pandas as pd

from airglow import calibration_history as ch
from airglow import cloud_baseline as cb
from airglow import fpi_names, fpiinfo

WORKERS = int(os.environ.get("AIRGLOW_DEMO_WORKERS", "8"))


def _d(s):
    return datetime.datetime.strptime(s, "%Y%m%d")


def _dates(start, end):
    return [(_d(start) + datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range((_d(end) - _d(start)).days + 1)]


# ---------------------------------------------------------------------------
# P3: cloud baseline
# ---------------------------------------------------------------------------

def cloud_file_keys(site, date):
    d = _d(date)
    keys = [f"cloudsensor/{site}/{d:%Y}/Cloud_{site}_{date}.txt"]
    if d.month == 1 and d.day == 1:
        keys.append(f"cloudsensor/{site}/{d.year - 1}/Cloud_{site}_{date}.txt")
    return keys


def _summarize_job(args):
    path, site, date = args
    try:
        return date, cb.summarize_file(path, site, date, fpiinfo.get_site_info(site))
    except Exception:
        return date, None


def cloud_summaries(store, site, dates):
    """{date: summary or None}, computed from the raw cloud files (cached as JSON)."""
    folder = os.path.join(store.cache, "demo", "cloud_summaries", site)
    os.makedirs(folder, exist_ok=True)
    out, todo = {}, []
    for date in dates:
        f = os.path.join(folder, date + ".json")
        if os.path.exists(f):
            out[date] = json.load(open(f))
        else:
            todo.append(date)
    if todo:
        print(f"{site}: summarizing {len(todo)} cloud files not yet cached "
              f"(cached: {len(out)}; progress: ls {folder} | wc -l)", flush=True)

        def find(date):
            for k in cloud_file_keys(site, date):
                p = store.fetch(k, missing_ok=True)
                if p:
                    return p
            return None
        with ThreadPoolExecutor(16) as ex:
            paths = dict(zip(todo, ex.map(find, todo)))
        jobs = [(p, site, d) for d, p in paths.items() if p]
        with ProcessPoolExecutor(WORKERS) as ex:
            done = dict(ex.map(_summarize_job, jobs, chunksize=4))
        for date in todo:
            s = done.get(date)
            json.dump(s, open(os.path.join(folder, date + ".json"), "w"))
            out[date] = s
    return out


def _frac_above(summary, thresh):
    if not summary or not summary.get("n"):
        return np.nan
    c = np.asarray(summary["counts"], float)
    edges = cb.BIN_LO + cb.BIN_WIDTH * np.arange(len(c))     # lower bin edges
    return float(c[edges >= thresh].sum() / max(c.sum(), 1))


def _shift(date, days):
    return (_d(date) + datetime.timedelta(days=days)).strftime("%Y%m%d")


def cloud_table(store, site, start, end, method="seasonal"):
    """One row per night: own clear-sky peak, the three baseline estimates
    (raw30: plain 30-file baseline as first implemented; daily: guarded, as live
    runs now; seasonal: the reprocessing fit), the thresholds from *method*, and
    the fraction of night samples above the old and new thresholds.
    Reads cloud files from 182 days before start to 182 days after end."""
    dates = _dates(start, end)
    allsum = cloud_summaries(store, site, _dates(_shift(start, -cb.SEASONAL_HALF_DAYS),
                                                  _shift(end, cb.SEASONAL_HALF_DAYS)))
    allsum = {d: v for d, v in allsum.items() if v}
    print(f"{site}: {len(allsum)} cloud summaries; computing baselines for {len(dates)} nights", flush=True)
    rows = []
    for i, date in enumerate(dates):
        if i and i % 200 == 0:
            print(f"  {site}: {i}/{len(dates)} nights", flush=True)
        s = allsum.get(date)
        raw = cb.baseline([allsum.get(w) for w in cb.window_dates(date)])
        daily, daily_src = cb.choose_baseline(allsum, date, "daily")
        seas, seas_src = cb.choose_baseline(allsum, date, "seasonal")
        base, src = (seas, seas_src) if method == "seasonal" else (daily, daily_src)
        w1, w2 = cb.thresholds(base)
        nan = lambda v: np.nan if v is None else v
        rows.append({
            "date": pd.Timestamp(date), "n": (s or {}).get("n", 0),
            "format": (s or {}).get("sensor_format"), "fault": bool(s) and cb.is_fault(s),
            "own_peak": nan(cb.night_peak(s, formats=None)) if s else np.nan,
            "raw30": nan(raw), "daily": nan(daily), "daily_source": daily_src,
            "seasonal": nan(seas) if seas_src == "seasonal" else np.nan,
            "baseline": nan(base), "source": src, "W1": w1, "W2": w2,
            "old_frac_W1": _frac_above(s, cb.DEFAULT_THRESH[0]), "old_frac_W2": _frac_above(s, cb.DEFAULT_THRESH[1]),
            "new_frac_W1": _frac_above(s, w1), "new_frac_W2": _frac_above(s, w2),
        })
    return pd.DataFrame(rows)


def cloud_night(store, site, date):
    """(times, sky-minus-ambient, night mask) of one cloud file, for plotting."""
    from airglow import BoltwoodSensor
    site_info = fpiinfo.get_site_info(site)
    for k in cloud_file_keys(site, date):
        p = store.fetch(k, missing_ok=True)
        if p:
            dns, sky, _ = BoltwoodSensor.ReadTempLog(p, site_info["Timezone"])
            dns = np.asarray(dns)
            sky = np.asarray(sky, float)
            import ephem
            obs = ephem.Observer()
            obs.lat, obs.lon = str(site_info["Location"][0]), str(site_info["Location"][1])
            sun = ephem.Sun()
            night = []
            for t in dns:
                tu = t.astimezone(datetime.timezone.utc).replace(tzinfo=None) if t.tzinfo else t
                obs.date = tu
                sun.compute(obs)
                night.append(np.degrees(sun.alt) < cb.SUN_LIMIT_DEG)
            return dns, sky, np.array(night)
    return None


# ---------------------------------------------------------------------------
# Old vs new results: re-flag an archived npz locally
# ---------------------------------------------------------------------------

def results_key(store, instr, date, tag="XR"):
    site = fpiinfo.get_site_of(instr, _d(date))
    for sfx in fpi_names.npz_suffix_candidates(tag):
        k = f"{store.results_path}/{date[:4]}/{instr}_{site}_{date}{sfx}.npz"
        if store.fetch(k, missing_ok=True):
            return k
    return None


def load_results(path):
    with np.load(path, allow_pickle=True, encoding="latin1") as d:
        return d["FPI_Results"].reshape(-1)[0]


def reflag(store, instr, date, tag="XR", cloud_mode="seasonal"):
    """Re-run process_instr(use_npz=True) on the archived npz with this branch's
    code, locally (no website, no Madrigal, no bucket writes).

    cloud_mode: 'seasonal' (reprocessing estimate), 'daily' (as live runs; both
    +8/+14 above the site's clear-sky baseline, computed locally) or 'fixed' (-22/-10). Returns a dict with the archived
    ('old') and re-flagged ('new') FPI_Results, the thresholds and the log.
    """
    from airglow import FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import cloud_night_keys
    site = fpiinfo.get_site_of(instr, _d(date))
    key = results_key(store, instr, date, tag)
    if key is None:
        raise FileNotFoundError(f"no archived npz for {instr} {date} {tag}")
    work = tempfile.mkdtemp(prefix=f"reflag_{instr}_{date}_", dir=os.path.join(store.cache, "demo"))
    stubs = {n: os.path.join(work, n) + "/" for n in ("results", "madrigal", "plots", "x300", "share")}
    for p in stubs.values():
        os.makedirs(p, exist_ok=True)
    name = f"{instr}_{site}_{date}{fpi_names.line_suffix(tag)}"
    shutil.copy(store.fetch(key), stubs["results"] + name + ".npz")
    log = store.fetch(key[:-4] + ".log", missing_ok=True)
    if log:
        shutil.copy(log, stubs["results"] + name + ".log")
    for k in cloud_night_keys(site, date):
        p = store.fetch(k, missing_ok=True)
        if p:
            os.makedirs(os.path.dirname(os.path.join(work, k)), exist_ok=True)
            shutil.copy(p, os.path.join(work, k))
    if cloud_mode in cb.METHODS:
        span = cb.SEASONAL_HALF_DAYS if cloud_mode == "seasonal" else 0
        sums = cloud_summaries(store, site, _dates(_shift(date, -max(span, cb.REF_DAYS)), _shift(date, span)))
        base, _ = cb.choose_baseline({d: v for d, v in sums.items() if v}, date, cloud_mode)
    else:
        base = None
    thresh = cb.thresholds(base)
    nominal = _d(date)
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):     # the sensor readers print every file name
      FPIprocess.process_instr(
          instr, nominal.year, nominal.timetuple().tm_yday, mysql=None, reference=None, use_npz=True,
          sky_line_tag=tag, bw_dir=work + "/cloudsensor/", cloud_thresh=thresh, cloud_baseline=base,
          x300_dir=stubs["x300"], results_stub=stubs["results"], madrigal_stub=stubs["madrigal"],
          share_stub=stubs["share"], temp_plots_stub=stubs["plots"],
          send_to_website=False, send_to_madrigal=False)
    new = load_results(stubs["results"] + name + ".npz")
    return {"old": load_results(store.fetch(key)), "new": new, "thresh": thresh, "baseline": base,
            "log": open(stubs["results"] + name + ".log").read(), "plots": sorted(glob.glob(stubs["plots"] + "*.png")),
            "workdir": work}


def flag_table(res):
    """Counts of T and W flags 0/1/2, old vs new."""
    rows = {}
    for which in ("old", "new"):
        r = res[which]
        for q in ("temp", "wind"):
            f = np.asarray(r[f"{q}_quality_flag"]).astype(int)
            rows[(which, q)] = {k: int((f == k).sum()) for k in (0, 1, 2)}
    return pd.DataFrame(rows).T


def plot_reflag(res, title=""):
    """Temperatures and winds coloured by quality flag, archived vs re-flagged, with
    the cloud sensor and both sets of thresholds."""
    import matplotlib.pyplot as plt
    col = {0: "#2b8a3e", 1: "#f08c00", 2: "#c92a2a"}
    fig, axes = plt.subplots(3, 2, figsize=(14, 9), sharex=True)
    for j, which in enumerate(("old", "new")):
        r = res[which]
        t = [x.replace(tzinfo=None) for x in r["sky_times"]]
        for i, (q, var) in enumerate((("temp", "T"), ("wind", "LOSwind"))):
            f = np.asarray(r[f"{q}_quality_flag"]).astype(int)
            ax = axes[i, j]
            for k in (0, 1, 2):
                m = f == k
                ax.plot(np.array(t)[m], np.asarray(r[var])[m], "o", ms=3, color=col[k], label=f"flag {k}: {m.sum()}")
            ax.legend(fontsize=7)
            ax.set_ylabel(var)
            if q == "temp":
                lo, hi = np.nanpercentile(r["T"], [2, 98]) if np.isfinite(r["T"]).any() else (0, 1)
                ax.set_ylim(lo - 100, hi + 100)
            else:
                ax.set_ylim(-250, 250)
        ax = axes[2, j]
        c = np.asarray(r["Clouds"]["mean"], float)
        ax.plot(t, c, "k.", ms=3)
        if which == "old":
            th = r.get("cloud_thresh", cb.DEFAULT_THRESH)
            lab = "archived thresholds"
        else:
            th = res["thresh"]
            lab = "re-flag thresholds" + ("" if res["baseline"] is None else f" (baseline {res['baseline']:.1f} °C)")
        ax.axhline(th[0], color=col[1], ls="--", label=f"W1 {th[0]:.1f}")
        ax.axhline(th[1], color=col[2], ls="--", label=f"W2 {th[1]:.1f}")
        ax.set_ylabel("sky − ambient [°C]")
        ax.set_title(lab, fontsize=9)
        ax.legend(fontsize=7)
        axes[0, j].set_title(("archived (bucket)" if which == "old" else "re-flagged with this branch"))
    fig.suptitle(title)
    fig.autofmt_xdate()
    fig.tight_layout()
    return fig


# ---------------------------------------------------------------------------
# P10: fits of a laser night with and without its laser
# ---------------------------------------------------------------------------

def raw_night(store, instr, date, workers=16):
    """Local folder with the night's raw images (fpi/{instr}/{site}/{YYYY}/{date}/)."""
    site = fpiinfo.get_site_of(instr, _d(date))
    prefix = f"fpi/{instr}/{site}/{date[:4]}/{date}/"
    keys = [k for k in store.list(prefix) if k.endswith((".hdf5", ".img", ".tif"))]
    store.fetch_many(keys, workers=workers)
    return store.local(prefix)


def night_files(instr, date, tag, rawdir):
    """(instrument, site, laser files, sky files) of the night (solar noon to noon)."""
    import pytz
    from airglow import FPI, FPIprocess
    nominal = _d(date)
    site_name = fpiinfo.get_site_of(instr, nominal)
    site = fpiinfo.get_site_info(site_name, nominal)
    instrument = fpiinfo.get_instr_info(instr, nominal)
    lon = np.mod(site["Location"][1] + 180, 360) - 180
    start = pytz.utc.localize(nominal + datetime.timedelta(hours=12 - 24 * lon / 360.))
    stop = start + datetime.timedelta(hours=24)
    local = pytz.timezone(site["Timezone"])

    def sel(fns):
        out = []
        for fn in fns:
            t = local.localize(FPI.ReadIMG(fn).info["LocalTime"])
            if start < t < stop:
                out.append(fn)
        return sorted(out)
    rawdir = rawdir.rstrip("/") + "/"
    return (instrument, site, sel(FPIprocess.get_all_laser_images(rawdir)),
            sel(FPIprocess.get_all_sky_images(rawdir, sky_line_tag=tag)))


class _Log:
    def __init__(self):
        self.text = ""
        self.warnings = []

    def write(self, s):
        self.text += s

    def add(self, **kw):
        self.warnings.append(kw)

    def close(self):
        pass


def _fit_job(args):
    """One fit; runs in a worker process. variant: 'laser' (the night's own laser),
    'default' (default_params, as before P10), 'history' (calibration and centre
    from the chosen history night, no sky centre) or 'production' (what the
    pipeline now does without a laser: history + sky-centre rule)."""
    import matplotlib
    matplotlib.use("Agg")
    from airglow import FPI, FPIprocess
    instr, date, tag, variant, rawdir, cal, out = args
    if os.path.exists(out):
        return out
    inst, site, L, S = night_files(instr, date, tag, rawdir)
    log = _Log()
    info = {}
    if variant == "laser":
        ref, inst2 = "laser", inst
    else:
        ref = "zenith"
        use_cal = None if variant == "default" else cal
        inst2, info = FPIprocess._no_laser_calibration(
            inst, use_cal, S if variant == "production" else [], log, log, instr)
    res, _ = FPI.ParameterFit(inst2, site, L, S, sky_line_tag=tag, N=inst2["N"], N0=inst2["N0"], N1=inst2["N1"],
                              logfile=log, reference=ref, warning_log=log)
    keep = {k: res[k] for k in ("sky_times", "sky_fns", "T", "sigma_T", "LOSwind", "direction", "reference")}
    keep["info"] = info
    keep["t_flag"] = FPIprocess._calibration_t_flag(dict(res, **info), ref)[0]
    pickle.dump(keep, open(out, "wb"))
    return out


def p10_fits(store, cases, history, variants=("laser", "default", "history", "production"), workers=WORKERS):
    """Fit each (instr, date, tag) night with each variant, in parallel.
    history: {instr: records} (laser_review.review(...).attrs['history']).
    Returns {(instr, date, tag, variant): result dict}."""
    folder = os.path.join(store.cache, "demo", "p10_fits")
    os.makedirs(folder, exist_ok=True)
    jobs = []
    for instr, date, tag in cases:
        rawdir = raw_night(store, instr, date)
        site = fpiinfo.get_site_of(instr, _d(date))
        cal = ch.select(history.get(instr, []), site, date, "backward")
        for v in variants:
            jobs.append((instr, date, tag, v, rawdir, cal, os.path.join(folder, f"{instr}_{date}_{tag}_{v}.pkl")))
    with ProcessPoolExecutor(min(workers, len(jobs))) as ex:
        list(ex.map(_fit_job, jobs))
    return {(j[0], j[1], j[2], j[3]): pickle.load(open(j[6], "rb")) for j in jobs}


def p10_table(fits):
    """Median T difference from the night's own laser fit, per night and variant."""
    rows = []
    for (instr, date, tag, v), r in fits.items():
        if v == "laser":
            continue
        L = fits.get((instr, date, tag, "laser"))
        if L is None:
            continue
        idx = {os.path.basename(f): i for i, f in enumerate(L["sky_fns"])}
        pairs = [(i, idx[os.path.basename(f)]) for i, f in enumerate(r["sky_fns"]) if os.path.basename(f) in idx]
        if not pairs:
            continue
        a, b = np.array(pairs).T
        ok = np.isfinite(r["T"][a]) & np.isfinite(L["T"][b]) & (L["sigma_T"][b] < 50)
        info = r.get("info") or {}
        rows.append({"instrument": instr, "night": date, "tag": tag, "variant": v,
                     "calibration": info.get("calibration_night") or info.get("calibration_source"),
                     "age_days": info.get("calibration_age_days"),
                     "centre": info.get("center_source"),
                     "median_dT_K": float(np.median(r["T"][a][ok] - L["T"][b][ok])) if ok.any() else np.nan,
                     "T_flag": r["t_flag"]})
    return pd.DataFrame(rows)


def plot_p10(fits, instr, date, tag):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(12, 4.5))
    style = {"laser": ("k", "own laser"), "default": ("#c92a2a", "default_params (before P10)"),
             "history": ("#1971c2", "history calibration"), "production": ("#2b8a3e", "history + sky-centre rule (now)")}
    for v, (c, lab) in style.items():
        r = fits.get((instr, date, tag, v))
        if r is None:
            continue
        t = [x.replace(tzinfo=None) for x in r["sky_times"]]
        ax.plot(t, r["T"], ".-" if v == "laser" else ".", color=c, ms=4, lw=0.8, label=lab)
    L = fits[(instr, date, tag, "laser")]
    lo, hi = np.nanpercentile(L["T"], [2, 98])
    ax.set_ylim(lo - 300, hi + 300)
    ax.set_ylabel("T [K]")
    ax.legend(fontsize=8)
    ax.set_title(f"{instr} {date} {tag}: temperatures if the laser had been missing")
    fig.autofmt_xdate()
    fig.tight_layout()
    return fig


def _reflag_job(args):
    import matplotlib
    matplotlib.use("Agg")
    factory, instr, date, tag = args
    try:
        res = reflag(factory(), instr, date, tag)
    except Exception as e:
        return {"instrument": instr, "night": date, "tag": tag, "error": f"{type(e).__name__}: {e}"}
    out = {"instrument": instr, "night": date, "tag": tag, "n": len(res["new"]["T"]),
           "reference": res["new"].get("reference"), "baseline": res["baseline"]}
    for which in ("old", "new"):
        for q in ("temp", "wind"):
            f = np.asarray(res[which][f"{q}_quality_flag"]).astype(int)
            for k in (0, 1, 2):
                out[f"{which}_{q[0].upper()}{k}"] = float(np.mean(f == k)) if len(f) else np.nan
    out["reasons"] = flag_reasons(res["log"])
    shutil.rmtree(res["workdir"], ignore_errors=True)
    import matplotlib.pyplot as plt
    plt.close("all")                     # process_instr leaves its figures open
    return out


def flag_reasons(log):
    """{reason: number of samples} from a process_instr log's per-sample flag lines,
    e.g. '[cloud>-17: W2T1]' -> 'cloud>W2', '[skyI low W2T2]' -> 'skyI low',
    '[calib default_params: T2]' -> 'calib default_params'."""
    import re
    from collections import Counter
    c = Counter()
    # a re-flag appends to the night's log: count only the last flag calculation
    marker = "Quality Flag Calculation"
    if marker in log:
        log = log[log.rindex(marker):]
    for line in log.splitlines():
        if "[FINAL:" not in line:
            continue
        for tag in re.findall(r"\[([^\]]+)\]", line):
            if tag.startswith("FINAL"):
                continue
            name = re.sub(r"\s*:?\s*W?\d?T?\d?$", "", tag).strip()
            name = re.sub(r"^(cloud|ccdtemp)>-?\d+", r"\1>" + ("W2" if "W2T1" in tag and tag.startswith("cloud") else "W1"), name)
            name = re.sub(r"^calib \d{8}, (\d+)d.*", "calib history", name)
            c[name] += 1
    return dict(c)


def reason_table(batch):
    """Fraction of samples carrying each flag reason, per instrument (from reflag_batch)."""
    rows = []
    for _, r in batch.iterrows():
        if isinstance(r.get("reasons"), dict) and r.get("n"):
            for k, v in r["reasons"].items():
                rows.append({"instrument": r["instrument"], "reason": k, "samples": v})
    if not rows:
        return pd.DataFrame()
    t = pd.DataFrame(rows).groupby(["reason", "instrument"]).samples.sum().unstack().fillna(0)
    n = batch.dropna(subset=["n"]).groupby("instrument").n.sum()
    return (t / n).round(3).sort_values(t.columns[0], ascending=False)


def default_store():
    from airglow.s3_readonly import CachedStore
    return CachedStore.from_env(os.environ.get("AIRGLOW_ENV", ".env"))


def reflag_batch(cases, workers=WORKERS, factory=default_store):
    """Re-flag many (instr, date, tag) nights in parallel; fraction of samples
    with each flag, archived ('old_') vs re-flagged ('new_'). factory() must
    build a store in each worker process (a boto3 client cannot be pickled)."""
    with ProcessPoolExecutor(workers) as ex:
        rows = list(ex.map(_reflag_job, [(factory, i, d, t) for i, d, t in cases]))
    return pd.DataFrame(rows)


def tags_in_listing(keys):
    """{tag: number of images} from raw image keys (see analysis_asset._image_tag)."""
    from collections import Counter
    from airglow.dagster_airglow.assets.analysis_asset import _image_tag
    return dict(Counter(t for t in map(_image_tag, keys) if t))
