"""
Review rewritten FPI nights (v2.0) against the results they replaced (v1), and
look at a night's raw images: the code behind notebooks/v1_v2_review.ipynb.
Reads only.

After scripts/refit_fpi_nights.py --write, results/ and SummaryImages/ hold
the refit and the replaced files are in results_previous/v{version}/ and
SummaryImages_previous/v{version}/ (processing_version.py). A night that was
not rewritten has no backup: its current file is its only (v1) version.

- load_pair / summary_pngs / load_logs: one night and line, both versions.
- plot_night / plot_night_diff: temperatures, LOS winds and brightness by
  look direction (as in the summary images), v1 and v2 side by side; and the
  differences on the sky images both fits used.
- range_table / plot_range: nightly medians over a range of dates, with the
  neighbouring (not rewritten) nights for continuity.
- raw_night / image_table / draw_image / browse: the night's laser and sky
  images, one at a time, beside the time history of the night (laser centre,
  peak counts, fit chi-square, CCD temperature; sky T, wind, brightness).
- plot_history: the calibration history (a1, b0, t, centre) with gate
  results, breaks and overrides.
"""
import datetime
import os
import shutil
import warnings

import numpy as np

from airglow import calibration_history as ch
from airglow import fpi_names, fpiinfo, processing_version, refit

DIRECTION_COLORS = {"Zenith": "k", "North": "C0", "South": "C1", "East": "C2", "West": "C3"}
FLAG_LABEL = {0: "flag 0", 1: "flag 1", 2: "flag 2"}


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------

class _LocalClient:
    """The few S3 client calls calibration_history makes, on a local folder."""

    def __init__(self, root):
        self.root = root

    def list_objects_v2(self, Bucket=None, Prefix="", **_):
        return {"Contents": [{"Key": k} for k in LocalSource(self.root).list(Prefix)], "IsTruncated": False}

    def get_object(self, Bucket=None, Key=None):
        import io
        path = os.path.join(self.root, Key)
        if not os.path.exists(path):
            err = FileNotFoundError(path)
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        return {"Body": io.BytesIO(open(path, "rb").read())}


class LocalSource:
    """The bucket's layout on a local disk (keys are paths under root): for
    working offline or on copied data. Same interface as refit.S3Source for
    listing and downloading; client offers what calibration_history reads."""

    def __init__(self, root, results_path="results", summary_path="SummaryImages"):
        self.root = os.path.expanduser(root)
        self.results_path, self.summary_path = results_path, summary_path
        self.client, self.bucket = _LocalClient(self.root), "local"

    def list(self, prefix):
        base = os.path.join(self.root, os.path.dirname(prefix))
        out = []
        for dirpath, _, files in os.walk(base):
            for f in files:
                key = os.path.relpath(os.path.join(dirpath, f), self.root).replace(os.sep, "/")
                if key.startswith(prefix):
                    out.append(key)
        return sorted(out)

    def download(self, key, path, missing_ok=False):
        src = os.path.join(self.root, key)
        if not os.path.exists(src):
            if missing_ok:
                return None
            raise FileNotFoundError(src)
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        shutil.copy(src, path)
        return path


def _fetch(source, key, path, missing_ok=False, cache=True):
    if cache and os.path.exists(path):
        return path
    return source.download(key, path, missing_ok=missing_ok)


# ---------------------------------------------------------------------------
# One night
# ---------------------------------------------------------------------------

def night_keys(source, instrument, date):
    """The night's results npz keys (both lines)."""
    return refit.result_nights(source, instrument, date, date).get(date, [])


def key_for(keys, line):
    """The npz key of a line ('red' / 'green') among a night's keys, or None."""
    for k in sorted(keys):
        if fpi_names.line_of_basename(os.path.basename(k)[:-4]) == line:
            return k
    return None


def load_pair(source, instrument, date, line, cache_dir, version="1"):
    """{'key', 'old', 'new', 'rewritten'} of one night and line. 'new' is the
    current file (v2 if rewritten, else the only version); 'old' is the backup
    of that version, or None when the night was not rewritten. Current files
    are always downloaded afresh (they change when a night is rewritten);
    backups are cached."""
    key = key_for(night_keys(source, instrument, date), line)
    if key is None:
        return {"key": None, "old": None, "new": None, "rewritten": False, "instrument": instrument, "date": date}
    name = os.path.basename(key)
    new = refit.load_results(_fetch(source, key, os.path.join(cache_dir, "current", name), cache=False))
    back = processing_version.backup_key(key, source.results_path, version)
    p = _fetch(source, back, os.path.join(cache_dir, f"v{version}", name), missing_ok=True)
    old = refit.load_results(p) if p else None
    return {"key": key, "old": old, "new": new, "rewritten": old is not None, "instrument": instrument, "date": date}


def png_names(npz_key, line):
    """{kind: png basename} of a night's summary images."""
    import re
    name = os.path.basename(npz_key)[:-4]
    out = {}
    for kind in ("temperature", "winds", "diagnostics"):
        png = f"{name}_{kind}.png"
        if kind == "diagnostics" and line == "green":
            png = re.sub(r"_x?g$", "", name) + "_diagnostics.png"
        out[kind] = png
    return out


def summary_pngs(source, npz_key, line, cache_dir, version="1"):
    """{kind: (v1 png path or None, current png path or None)}."""
    year = npz_key.split("/")[-2]
    out = {}
    for kind, png in png_names(npz_key, line).items():
        key = f"{source.summary_path}/{year}/{png}"
        cur = _fetch(source, key, os.path.join(cache_dir, "current", png), missing_ok=True, cache=False)
        back = processing_version.backup_key(key, source.summary_path, version)
        old = _fetch(source, back, os.path.join(cache_dir, f"v{version}", png), missing_ok=True)
        out[kind] = (old, cur)
    return out


def load_logs(source, npz_key, cache_dir, version="1"):
    """(v1 log text or None, current log text or None) of a night and line."""
    log_key = npz_key[:-4] + ".log"
    name = os.path.basename(log_key)
    cur = _fetch(source, log_key, os.path.join(cache_dir, "current", name), missing_ok=True, cache=False)
    back = processing_version.backup_key(log_key, source.results_path, version)
    old = _fetch(source, back, os.path.join(cache_dir, f"v{version}", name), missing_ok=True)
    read = lambda p: open(p, errors="replace").read() if p else None
    return read(old), read(cur)


def _naive(times):
    """Local times without tzinfo (results store tz-aware local times)."""
    return [t.replace(tzinfo=None) if getattr(t, "tzinfo", None) else t for t in times]


def samples(res):
    """Per sky image: time, direction, T, sigma_T, LOS wind, its error, flags, brightness."""
    if res is None:
        return None
    n = len(res.get("T", []))
    get = lambda k, fill=np.nan: (np.asarray(res[k], float) if k in res and res[k] is not None and len(res[k]) == n
                                  else np.full(n, fill))
    return {"time": np.array(_naive(res.get("sky_times", [None] * n)), dtype=object),
            "direction": np.array(res.get("direction", ["?"] * n), dtype=object),
            "T": get("T"), "sigma_T": get("sigma_T"), "wind": get("LOSwind"), "sigma_wind": get("sigma_LOSwind"),
            "tflag": get("temp_quality_flag", 0), "wflag": get("wind_quality_flag", 0), "skyI": get("skyI"),
            "fns": [os.path.basename(f) for f in res.get("sky_fns", [])]}


def _robust_lim(values, pad=0.15, lo=1, hi=99, min_span=0.0):
    v = np.concatenate([np.asarray(x, float) for x in values if x is not None and len(x)]) if values else np.array([])
    v = v[np.isfinite(v)]
    if not len(v):
        return None
    a, b = np.percentile(v, [lo, hi])
    if b - a < min_span:
        a, b = (a + b - min_span) / 2, (a + b + min_span) / 2
    d = max(b - a, 1e-9)
    return a - pad * d, b + pad * d


def _mad_lim(values, k=30.0):
    """Limits that leave out only gross outliers (beyond median +/- k x MAD,
    scaled to a standard deviation; k = 30 keeps a night's real trends):
    the range of the values within that, padded. Robust however few values
    there are (a frame whose fit failed, I = -1e5). None without values."""
    v = np.concatenate([np.asarray(x, float).ravel() for x in values if x is not None and len(x)]) if values else []
    v = np.asarray(v, float)
    v = v[np.isfinite(v)]
    if not len(v):
        return None
    med = float(np.median(v))
    half = k * 1.4826 * float(np.median(np.abs(v - med)))
    if half <= 0:
        half = max(abs(med) * 0.01, 1e-9)
    inside = v[np.abs(v - med) <= half]
    lo, hi = min(inside.min(), med - 0.1 * half), max(inside.max(), med + 0.1 * half)
    pad = 0.15 * (hi - lo)
    return lo - pad, hi + pad


def _bulk_ylim(ax, values, lo=10, hi=90, pad=0.6, min_span=10.0, zero=True):
    """Set ax's y limits to the bulk of values (lo-hi percentiles, padded;
    zero included) so that a few outliers do not flatten the rest. Returns
    the limits or None."""
    lim = _robust_lim(values, pad=pad, lo=lo, hi=hi, min_span=min_span)
    if not lim:
        return None
    if zero:
        span = lim[1] - lim[0]
        lim = (min(lim[0], -0.1 * span), max(lim[1], 0.1 * span))
    ax.set_ylim(*lim)
    return lim


def _edge_marks(ax, times, values, lim, color="0.3"):
    """Triangles on the axis edge at the times of values beyond lim; their number."""
    if not lim:
        return 0
    v = np.asarray(values, float)
    t = np.array(list(times), dtype=object)
    n = 0
    for edge, beyond, marker in ((lim[1], v > lim[1], "^"), (lim[0], v < lim[0], "v")):
        if beyond.any():
            n += int(beyond.sum())
            ax.plot(list(t[beyond]), np.full(beyond.sum(), edge), marker, ms=6, color=color, clip_on=False, ls="none")
    return n


def _plot_samples(ax, s, value, sigma, flag, errorbars=True):
    for d in sorted(set(s["direction"]), key=lambda d: list(DIRECTION_COLORS).index(d) if d in DIRECTION_COLORS else 99):
        c = DIRECTION_COLORS.get(d, "C4")
        for f in (0, 1, 2):
            m = (s["direction"] == d) & (s[flag] == f) & np.isfinite(s[value])
            if not m.any():
                continue
            t = list(s["time"][m])
            if errorbars and f < 2:
                ax.errorbar(t, s[value][m], yerr=s[sigma][m], fmt="none", ecolor=c, alpha=0.25, lw=0.8)
            style = dict(marker="o", ms=4, ls="none", color=c)
            if f == 1:
                style.update(mfc="none")
            if f == 2:
                style.update(marker="x", ms=3, alpha=0.35)
            ax.plot(t, s[value][m], label=d if f == 0 or not ((s["direction"] == d) & (s[flag] == 0)).any() else None,
                    **style)


def _header(res, label):
    if res is None:
        return f"{label}: none"
    s = samples(res)
    t012 = [int((s["tflag"] == k).sum()) for k in (0, 1, 2)]
    w012 = [int((s["wflag"] == k).sum()) for k in (0, 1, 2)]
    cal = res.get("calibration_night")
    cal = f", calib {cal} ({res.get('calibration_age_days')} d)" if cal else ""
    return (f"{label}: v{res.get('processing_version') or '1'}, {res.get('reference')} reference{cal}\n"
            f"T0/1/2 {t012}, W0/1/2 {w012}")


def plot_night(old, new, title="", errorbars=True):
    """Temperature, LOS wind and brightness by look direction: v1 (left) and
    v2 (right), shared axes. Filled = flag 0, open = flag 1, x = flag 2."""
    import matplotlib.pyplot as plt
    pair = [("v1", old), ("v2" if old is not None else "current (not rewritten)", new)]
    so, sn = samples(old), samples(new)
    fig, axes = plt.subplots(3, 2, figsize=(15, 10), sharex=True, sharey="row")
    rows = (("T", "sigma_T", "tflag", "Temperature [K]"), ("wind", "sigma_wind", "wflag", "LOS wind [m/s]"),
            ("skyI", None, "tflag", "Brightness skyI"))
    for col, (label, res) in enumerate(pair):
        s = samples(res)
        axes[0, col].set_title(_header(res, label), fontsize=9, loc="left")
        for row, (value, sigma, flag, ylabel) in enumerate(rows):
            ax = axes[row, col]
            if s is not None:
                _plot_samples(ax, s, value, sigma or value, flag, errorbars and sigma is not None)
            if col == 0:
                ax.set_ylabel(ylabel)
            ax.grid(alpha=0.3)
    for row, (value, _, flag, _) in enumerate(rows):
        good = [x[value][x[flag] < 2] for x in (so, sn) if x is not None]
        if value == "wind":        # winds: the bulk, outliers as triangles at the edge
            lim = _bulk_ylim(axes[row, 0], good, lo=5, hi=95, pad=0.4, min_span=50.0)
            for col, x in enumerate((so, sn)):
                if x is not None:
                    n = _edge_marks(axes[row, col], x["time"], x[value], lim)
                    if n:
                        axes[row, col].text(0.01, 0.97, f"{n} beyond the axis (triangles)", transform=axes[row, col].transAxes,
                                            fontsize=8, va="top", color="0.3")
            continue
        lim = _robust_lim(good)
        if lim:
            axes[row, 0].set_ylim(*lim)
    axes[0, 1].legend(fontsize=8, loc="upper right", ncol=5)
    for ax in axes[-1]:
        ax.tick_params(axis="x", rotation=30)
    fig.suptitle(title, fontsize=12)
    fig.tight_layout()
    return fig


def matched(old, new):
    """Indices (i_old, i_new) of the sky images both fits used."""
    if old is None or new is None:
        return np.array([], int), np.array([], int)
    idx = {os.path.basename(f): i for i, f in enumerate(old.get("sky_fns", []))}
    pairs = [(idx[os.path.basename(f)], j) for j, f in enumerate(new.get("sky_fns", [])) if os.path.basename(f) in idx]
    if not pairs:
        return np.array([], int), np.array([], int)
    a, b = np.array(pairs).T
    return a, b


def plot_night_diff(old, new, title=""):
    """v2 - v1 of T and LOS wind on the sky images both fits used, by
    direction (marker: the v2 flag). None without both versions."""
    import matplotlib.pyplot as plt
    a, b = matched(old, new)
    if not len(a):
        return None
    so, sn = samples(old), samples(new)
    fig, axes = plt.subplots(2, 1, figsize=(15, 6), sharex=True)
    for ax, value, flag, ylabel in ((axes[0], "T", "tflag", "T v2 - v1 [K]"),
                                    (axes[1], "wind", "wflag", "LOS wind v2 - v1 [m/s]")):
        d = {"time": sn["time"][b], "direction": sn["direction"][b], "x": sn[value][b] - so[value][a],
             "s": np.zeros(len(b)), "f": sn[flag][b]}
        _plot_samples(ax, d, "x", "s", "f", errorbars=False)
        ax.axhline(0, color="0.5", lw=0.8)
        ax.set_ylabel(ylabel)
        ax.grid(alpha=0.3)
        # scale to the bulk (10-90%, flag < 2, zero included), not to outliers; points beyond: triangles at the edge
        lim = _bulk_ylim(ax, [d["x"][d["f"] < 2]] if (d["f"] < 2).any() else [d["x"]])
        n_out = _edge_marks(ax, d["time"], d["x"], lim)
        ax.ticklabel_format(axis="y", useOffset=False)
        good = d["x"][(d["f"] < 2) & np.isfinite(d["x"])]
        if len(good):
            ax.set_title(f"median {np.median(good):+.1f}, mean |.| {np.mean(np.abs(good)):.1f} "
                         f"(flag < 2 in v2, {len(good)} images)"
                         + (f"; {n_out} beyond the axis (triangles)" if n_out else ""), fontsize=9, loc="left")
    axes[0].legend(fontsize=8, ncol=5, loc="upper right")
    axes[1].tick_params(axis="x", rotation=30)
    fig.suptitle(title)
    fig.tight_layout()
    return fig


# ---------------------------------------------------------------------------
# A range of nights
# ---------------------------------------------------------------------------

def _shift(date, days):
    return (datetime.datetime.strptime(date, "%Y%m%d") + datetime.timedelta(days=days)).strftime("%Y%m%d")


def nightly(res, max_sigma=None):
    """Nightly summary: median T (flag < 2 and, if given, sigma_T < max_sigma),
    its quartiles, sample counts, flag counts and the median |LOS wind|."""
    s = samples(res)
    if s is None:
        return {}
    ok = np.isfinite(s["T"]) & (s["tflag"] < 2)
    if max_sigma is not None:
        ok &= s["sigma_T"] < max_sigma
    T = s["T"][ok]
    w = s["wind"][np.isfinite(s["wind"]) & (s["wflag"] < 2)]
    n = len(s["T"])
    return {"n": n, "n_used": int(ok.sum()),
            "T_median": float(np.median(T)) if len(T) else np.nan,
            "T_q25": float(np.percentile(T, 25)) if len(T) else np.nan,
            "T_q75": float(np.percentile(T, 75)) if len(T) else np.nan,
            "T2_frac": float(np.mean(s["tflag"] == 2)) if n else np.nan,
            "W2_frac": float(np.mean(s["wflag"] == 2)) if n else np.nan,
            "wind_abs_median": float(np.median(np.abs(w))) if len(w) else np.nan}


def range_table(source, instrument, line, start, end, cache_dir, version="1", pad_days=10, max_sigma=None):
    """One row per night with results from start - pad_days to end + pad_days:
    the current version's nightly summary and, for rewritten nights, the v1
    summary and the change; neighbouring nights show continuity."""
    import pandas as pd
    rows = []
    s, e = _shift(start, -pad_days), _shift(end, pad_days)
    for date, keys in sorted(refit.result_nights(source, instrument, s, e).items()):
        key = key_for(keys, line)
        if key is None:
            continue
        p = load_pair(source, instrument, date, line, cache_dir, version)
        cur, old = nightly(p["new"], max_sigma), nightly(p["old"], max_sigma)
        row = {"date": date, "in_range": start <= date <= end, "rewritten": p["rewritten"],
               "reference": p["new"].get("reference"), "version": p["new"].get("processing_version") or "1",
               "calibration_night": p["new"].get("calibration_night"),
               "calibration_age_days": p["new"].get("calibration_age_days"),
               "sky_center_status": p["new"].get("sky_center_status")}
        row.update({f"{k}": v for k, v in cur.items()})
        if p["rewritten"]:
            row.update({"v1_reference": p["old"].get("reference"), "v1_T_median": old.get("T_median"),
                        "v1_T2_frac": old.get("T2_frac"), "v1_n_used": old.get("n_used"),
                        "dT_median": cur.get("T_median", np.nan) - old.get("T_median", np.nan)})
        rows.append(row)
    return pd.DataFrame(rows)


def plot_range(table, title="", start=None, end=None):
    """Nightly median T (quartiles as bars): nights not rewritten (filled:
    laser reference, open: zenith), rewritten nights v1 (grey square) and v2
    (red), joined; the change v2 - v1; and the fraction of T2 samples."""
    import matplotlib.pyplot as plt
    t = table.copy()
    t["when"] = [datetime.datetime.strptime(d, "%Y%m%d") for d in t.date]
    fig, axes = plt.subplots(3, 1, figsize=(15, 10), sharex=True, gridspec_kw={"height_ratios": [3, 1.3, 1.3]})
    ax = axes[0]
    keep = t[~t.rewritten]
    for ref, mfc, lab in (("laser", "k", "not rewritten, laser reference"), ("zenith", "none", "not rewritten, zenith reference")):
        k = keep[keep.reference == ref]
        if len(k):
            ax.errorbar(k.when, k.T_median, yerr=[k.T_median - k.T_q25, k.T_q75 - k.T_median], fmt="o", color="k",
                        mfc=mfc, ms=5, elinewidth=0.6, alpha=0.8, label=lab)
    rw = t[t.rewritten]
    if len(rw):
        for _, r in rw.iterrows():
            ax.plot([r.when, r.when], [r.v1_T_median, r.T_median], color="0.7", lw=1, zorder=0)
        ax.plot(rw.when, rw.v1_T_median, "s", color="0.55", mfc="none", ms=6, label="rewritten: v1")
        ax.errorbar(rw.when, rw.T_median, yerr=[rw.T_median - rw.T_q25, rw.T_q75 - rw.T_median], fmt="o", color="C3",
                    ms=6, elinewidth=0.6, label="rewritten: v2")
        axes[1].bar(rw.when, rw.dT_median, width=0.8, color="C3")
        axes[2].plot(rw.when, rw.v1_T2_frac, "s", color="0.55", mfc="none", label="v1")
    axes[2].plot(t.when, t.T2_frac, "o", color="C3", ms=4, label="current (v2 where rewritten)")
    ax.set_ylabel("Nightly median T [K]")
    ax.legend(fontsize=8, ncol=2)
    axes[1].axhline(0, color="0.5", lw=0.8)
    axes[1].set_ylabel("v2 - v1 [K]")
    axes[2].set_ylabel("T2 fraction")
    axes[2].set_ylim(-0.05, 1.05)
    axes[2].legend(fontsize=8)
    for a in axes:
        a.grid(alpha=0.3)
        if start and end:
            a.axvspan(datetime.datetime.strptime(start, "%Y%m%d") - datetime.timedelta(hours=12),
                      datetime.datetime.strptime(end, "%Y%m%d") + datetime.timedelta(hours=12), color="C3", alpha=0.05)
    fig.suptitle(title)
    fig.tight_layout()
    return fig


# ---------------------------------------------------------------------------
# Raw images
# ---------------------------------------------------------------------------

SKY_TAGS = {"red": ("XR", "X"), "green": ("XG", "G")}
KIND_TAGS = {"laser": ("L",), **SKY_TAGS}
_RAW = __import__("re").compile(r"^[A-Za-z0-9]+_([A-Z]+)_(\d{8})_(\d{6})(?:_\d+)?\.(?:hdf5|img|tif)$")


def raw_keys(source, instrument, date, kinds=("laser", "red", "green")):
    """{kind: [raw image keys]} of a night (noon to noon, local time from the
    file name), from the folders of the day before, the night and the day
    after (as dagster_airglow's fpi_night_data_paths). Names without a time
    (pre-2012 formats) are kept when their folder is the night's."""
    day = datetime.datetime.strptime(date, "%Y%m%d")
    site = fpiinfo.get_site_of(instrument, day)
    noon = day + datetime.timedelta(hours=12)
    out = {k: [] for k in kinds}
    for d in (day - datetime.timedelta(days=1), day, day + datetime.timedelta(days=1)):
        for key in source.list(f"fpi/{instrument}/{site}/{d:%Y}/{d:%Y%m%d}/"):
            m = _RAW.match(os.path.basename(key))
            for kind in kinds:
                if m:
                    t = datetime.datetime.strptime(m.group(2) + m.group(3), "%Y%m%d%H%M%S")
                    if m.group(1) in KIND_TAGS[kind] and noon <= t < noon + datetime.timedelta(days=1):
                        out[kind].append(key)
                elif d == day and os.path.basename(key).upper().startswith(KIND_TAGS[kind]):
                    out[kind].append(key)
    return {k: sorted(set(v)) for k, v in out.items()}


def raw_night(source, instrument, date, cache_dir, kinds=("laser", "red", "green")):
    """Download (cached) a night's raw images of the given kinds and return
    {kind: [paths]} in time order. About 2 MB an image: ~80 MB for a night's
    laser images, ~150 MB for one line's sky images."""
    from airglow import FPI
    out = {}
    for kind, keys in raw_keys(source, instrument, date, kinds).items():
        paths = [_fetch(source, k, os.path.join(cache_dir, k)) for k in keys]
        out[kind] = sorted(paths, key=lambda f: FPI.ReadIMG(f).info["LocalTime"])
    return out


# laser light present: p99.9 - median at least FPI's LAS_CONTRAST_THRESH (35 counts), as FPI decides
RING_CONTRAST_MIN = 35.0
FPI_LAS_I_THRESH = 13.0      # FPI.ParameterFit's LAS_I_THRESH: laser images with p95 - p5 below it are ignored


def image_table(fns, laser=False):
    """One row per image: time, exposure, az/ze, CCD temperature, the 99.9th
    percentile and median counts, and for laser images the contrast (99.9th
    percentile - median), whether rings are present (contrast >=
    RING_CONTRAST_MIN) and the ring centre (FPI.FindCenter, as the laser fit
    uses; NaN without rings)."""
    import pandas as pd
    from airglow import FPI
    rows = []
    for f in fns:
        img = FPI.ReadIMG(f)
        a = np.asarray(img, float)
        info = img.info
        row = {"file": os.path.basename(f), "path": f, "time": info.get("LocalTime"),
               "exposure": info.get("ExposureTime"), "az": info.get("azAngle"), "ze": info.get("zeAngle"),
               "ccd_temp": info.get("CCDTemperature"), "p999": float(np.percentile(a, 99.9)),
               "median": float(np.median(a))}
        if laser:
            # a blank laser image (no laser light: laser off, failed or blocked) has a peak barely above its median;
            # good images are ~200 counts above. FindCenter on a blank image returns noise, so it is not run.
            row["contrast"] = row["p999"] - row["median"]          # FPI.laser_contrast
            # FPI.ParameterFit ignores a laser image with p95 - p5 below LAS_I_THRESH (13 counts)
            row["fpi_I"] = float(np.percentile(a, 95) - np.percentile(a, 5))
            row["fpi_uses"] = bool(row["fpi_I"] >= FPI_LAS_I_THRESH)
            row["rings"] = bool(row["contrast"] >= RING_CONTRAST_MIN)
            cx = cy = np.nan
            if row["rings"]:
                try:
                    with warnings.catch_warnings(), np.errstate(all="ignore"):
                        warnings.simplefilter("ignore")
                        cx, cy = FPI.FindCenter(a)
                except Exception:
                    pass
            row.update(cx=float(cx), cy=float(cy))
        rows.append(row)
    return pd.DataFrame(rows)


def _by_file(res, list_key, value_key):
    """{image basename: value} from a results field stored per laser or sky image."""
    if res is None or value_key not in res or list_key not in res:
        return {}
    vals, fns = res[value_key], res[list_key]
    if vals is None or len(vals) != len(fns):
        return {}
    return {os.path.basename(f): v for f, v in zip(fns, vals)}


def _stretch(a, lo=1, hi=99.5):
    v1, v2 = np.percentile(a, [lo, hi])
    return dict(vmin=v1, vmax=v2 if v2 > v1 else v1 + 1)


def _fmt(v, f="{:.0f}"):
    try:
        return f.format(float(v))
    except (TypeError, ValueError):
        return str(v)


def _laser_series(res, files):
    """{name: [value per image in files]} of a night's stored laser fit
    (NaN where an image was not fitted); {} without a laser fit."""
    if res is None or not len(res.get("laser_fns", []) or []):
        return {}
    idx = {os.path.basename(f): j for j, f in enumerate(res["laser_fns"])}
    pick = lambda v: np.array([v[idx[f]] if f in idx else np.nan for f in files], float)
    out = {}
    cp = np.asarray(res.get("center_pixel", []), float)
    if cp.ndim == 2 and len(cp) == len(idx):
        out["cx"], out["cy"] = pick(cp[:, 0]), pick(cp[:, 1])
    chi = res.get("laser_chisqr")
    if chi is not None and len(chi) == len(idx):
        out["chi2"] = pick(np.asarray(chi, float))
    for k, v in (res.get("laser_value") or {}).items():
        if np.ndim(v) == 1 and len(v) == len(idx):
            out[k] = pick(np.asarray(v, float))
    if "t" in out:
        out["dt_nm"] = (out["t"] - np.nanmedian(out["t"])) * 1e9
    return out


def center_function(res, instrument=None, date=None):
    """(f, source): f(local time) -> (cx, cy), the ring centre the fit used
    at that time, rebuilt as FPI.ParameterFit chooses it:
    - laser reference: the polynomial in time through the night's laser
      centres (degree len // 10, at most 10; laser_times, center_pixel);
    - zenith reference with a sky-fringe centre trend (v2): the trend
      interpolated at the time (held at its ends);
    - otherwise the single centre_used (v2), or for v1 without a laser the
      instrument's default centre in fpiinfo (as it is now; v1 used the
      fpiinfo of its day, which may have differed).
    (None, None) when it cannot be rebuilt."""
    if res is None:
        return None, None
    cp = res.get("center_pixel")
    cp = np.asarray([] if cp is None else cp, float)
    lt = res.get("laser_times")
    lt = _naive([] if lt is None else list(lt))
    if res.get("reference") == "laser" and cp.ndim == 2 and len(cp) and len(lt) == len(cp):
        dt = np.array([(t - lt[0]).total_seconds() % 86400 for t in lt])
        deg = int(min(10, len(dt) // 10))
        if len(dt) == 1:
            return (lambda t: (float(cp[0, 0]), float(cp[0, 1]))), "laser centre (one image)"
        fx, fy = np.poly1d(np.polyfit(dt, cp[:, 0], deg)), np.poly1d(np.polyfit(dt, cp[:, 1], deg))
        sec = lambda t: (_naive([t])[0] - lt[0]).total_seconds() % 86400
        return (lambda t: (float(fx(sec(t))), float(fy(sec(t))))), f"laser centres, polynomial degree {deg}"
    trend = res.get("center_trend")
    if trend and trend.get("t"):
        t0 = datetime.datetime.strptime(trend["t0"], "%Y-%m-%d %H:%M:%S")
        tt, xs, ys = (np.asarray(trend[k], float) for k in ("t", "x", "y"))
        sec = lambda t: (_naive([t])[0] - t0).total_seconds()
        return (lambda t: (float(np.interp(sec(t), tt, xs)), float(np.interp(sec(t), tt, ys)))), "sky-fringe centre trend"
    if res.get("center_used") is not None:
        c = tuple(float(v) for v in res["center_used"])
        return (lambda t: c), f"single centre ({res.get('center_source')})"
    if instrument and date:
        try:
            info = fpiinfo.get_instr_info(instrument, datetime.datetime.strptime(date, "%Y%m%d"))
            c = tuple(float(v) for v in info["default_params"]["center"])
            return (lambda t: c), "fpiinfo default centre (as now)"
        except Exception:
            pass
    return None, None


def fit_centers(res, instrument=None, date=None):
    """({sky image basename: (cx, cy)}, source): the centre each sky image
    was fitted with (center_function at its time); ({}, None) if unknown."""
    f, source = center_function(res, instrument, date)
    if f is None or not len(res.get("sky_fns", []) or []):
        return {}, None
    times = _naive(res.get("sky_times", []))
    names = [os.path.basename(x) for x in res["sky_fns"]]
    if len(times) != len(names):
        return {}, None
    return {n: f(t) for n, t in zip(names, times)}, source


LASER_PANELS = (("cx", "centre x [px]"), ("cy", "centre y [px]"), ("dt_nm", "gap t - median [nm]"),
                ("alpha", "alpha"), ("I", "fringe I / bkg B"), ("R", "reflectivity R"),
                ("chi2", "fit chi2"), ("p999", "peak counts / CCD T"))


def _image_title(r, i, n):
    return (f"{r.file}  [{i + 1}/{n}]\n{r.time:%Y-%m-%d %H:%M:%S}  exp {_fmt(r.exposure, '{:g}')} s  "
            f"az {_fmt(r.az, '{:.1f}')} ze {_fmt(r.ze, '{:.1f}')}  CCD {_fmt(r.ccd_temp)} C")


def _mark_centers(ax, pair, t, scale=1.0, legend=True, ms=16):
    """'+' at the ring centre each version's fit used at time t (v1 grey,
    current red); returns [(label, (cx, cy), source)]."""
    out = []
    pair = pair or {}
    for lab, res, color in (("v1", pair.get("old"), "0.6"), ("current", pair.get("new"), "C3")):
        f, source = center_function(res, pair.get("instrument"), pair.get("date"))
        if f is None:
            continue
        cx, cy = f(t)
        ax.plot(cx / scale, cy / scale, "+", color=color, ms=ms, mew=1.4,
                label=f"fit centre {lab}: ({cx:.1f}, {cy:.1f}), {source}")
        out.append((lab, (cx, cy), source))
    if legend and out:
        ax.legend(fontsize=7, loc="lower left", framealpha=0.8)
    return out


def draw_image(table, i, kind, pair=None):
    """Figure for image i of a night: the image (left) and the night's time
    history with this image marked (vertical orange line).

    kind 'laser': the ring centre found on each raw image (black, as
    FPI.FindCenter; '+' on the image) beside the stored laser fit of each
    version (v1, current): centre, change of the etalon gap t through the
    night, alpha, fringe intensity and background, reflectivity, chi2; and
    the peak counts with the CCD temperature. No stored fit: the night used a
    zenith reference (the laser was missing or unusable), or the image was
    rejected. kind 'red' / 'green': T, LOS wind and brightness of each version
    (this image starred) and the image's fringe profile as fitted.
    pair: load_pair output (for 'laser', of either line)."""
    import matplotlib.pyplot as plt
    from airglow import FPI
    r = table.iloc[i]
    a = np.asarray(FPI.ReadIMG(r.path), float)
    t = list(table.time)
    old = (pair or {}).get("old")
    new = (pair or {}).get("new")
    if kind == "laser":
        fig = plt.figure(figsize=(17, 8))
        gs = fig.add_gridspec(4, 3, width_ratios=[1.1, 1, 1], hspace=0.3, wspace=0.28)
        ax = fig.add_subplot(gs[:, 0])
        ax.imshow(a, origin="lower", cmap="gray", **_stretch(a))
        if np.isfinite(r.get("cx", np.nan)):
            ax.plot(r.cx, r.cy, "o", mfc="none", color="C1", ms=10, mew=1.2,
                    label=f"measured on this image: ({r.cx:.1f}, {r.cy:.1f})")
        _mark_centers(ax, pair, r.time)
        if not ax.get_legend() and ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=7, loc="lower left", framealpha=0.8)
        ax.set_title(_image_title(r, i, len(table)) + ("" if r.get("rings", True) else "\nNO LASER LIGHT (contrast "
                     f"{r.contrast:.0f} counts; faint rings, if any, are sky emission)"), fontsize=9,
                     color="k" if r.get("rings", True) else "C3")
        ax.set_xticks([])
        ax.set_yticks([])
        stored = {lab: _laser_series(res, list(table.file)) for lab, res in (("v1", old), ("current", new))}
        styles = {"v1": dict(marker="s", ms=4, mfc="none", color="0.45", ls="none"),
                  "current": dict(marker=".", ms=5, color="C3", ls="none")}
        for k, (key, ylabel) in enumerate(LASER_PANELS):
            pa = fig.add_subplot(gs[k % 4, 1 + k // 4])
            if key in ("cx", "cy"):
                pa.plot(t, table[key], "-", lw=0.8, color="k", label="raw image")
            if key == "p999":
                pa.plot(t, table.p999, "o-", ms=3, lw=0.8, color="k")
                tw = pa.twinx()
                tw.plot(t, table.ccd_temp, "-", lw=0.8, color="C0")
                tw.tick_params(labelsize=7, colors="C0")
            for lab, ser in stored.items():
                if key in ser and np.isfinite(ser[key]).any():
                    pa.plot(t, ser[key], label=f"stored {lab}", **styles[lab])
                if key == "I" and "B" in ser and np.isfinite(ser["B"]).any():
                    pa.plot(t, ser["B"], **dict(styles[lab], alpha=0.4, marker="x"))
            # stored fit values: scale to the night's bulk; a frame whose fit failed (e.g. I = -1e5) is a
            # triangle at the edge, labelled with its value, instead of flattening the panel
            vals = [ser[key] for ser in stored.values() if key in ser] + \
                   ([np.asarray(table[key], float)] if key in ("cx", "cy") else [])
            if key == "I":
                vals += [ser["B"] for ser in stored.values() if "B" in ser]
            if vals and key != "p999":
                lim = _mad_lim(vals)
                if lim:
                    pa.set_ylim(*lim)
                    for lab, ser in stored.items():
                        if key in ser:
                            if _edge_marks(pa, t, ser[key], lim, color="C3" if lab == "current" else "0.45"):
                                bad = ser[key][(ser[key] < lim[0]) | (ser[key] > lim[1])]
                                pa.text(0.01, 0.95, "off scale: " + ", ".join(f"{v:.3g}" for v in bad[:3]),
                                        transform=pa.transAxes, fontsize=7, va="top", color="C3")
            if key != "p999" and not any(key in s_ for s_ in stored.values()) and key not in ("cx", "cy"):
                pa.text(0.5, 0.5, "no stored laser fit", transform=pa.transAxes, ha="center", va="center",
                        fontsize=8, color="0.4")
            if pa.get_legend_handles_labels()[0] and k == 0:
                pa.legend(fontsize=7, loc="best")
            pa.axvline(r.time, color="C1", lw=1.5)
            pa.set_ylabel(ylabel, fontsize=8)
            pa.tick_params(labelsize=7)
            pa.grid(alpha=0.3)
            if k % 4 < 3:
                pa.set_xticklabels([])
            else:
                pa.tick_params(axis="x", rotation=30)
        fig.suptitle("Laser images (black: measured on the raw image; grey: stored fit v1; red: stored fit "
                     "current; blue, last panel: CCD temperature)", fontsize=10)
        return fig
    fig = plt.figure(figsize=(16, 7.5))
    gs = fig.add_gridspec(4, 2, width_ratios=[1.05, 1.4], hspace=0.35)
    ax = fig.add_subplot(gs[:3, 0])
    ax.imshow(a, origin="lower", cmap="gray", **_stretch(a))
    _mark_centers(ax, pair, r.time)
    ax.set_title(_image_title(r, i, len(table)), fontsize=9)
    ax.set_xticks([])
    ax.set_yticks([])
    # sky: fringe profile under the image; T, wind, brightness histories on the right
    pf = fig.add_subplot(gs[3, 0])
    for lab, res, c in (("v1", old, "0.5"), ("current", new, "C3")):
        if res is None or "sky_fns" not in res:
            continue
        fns = [os.path.basename(f) for f in res["sky_fns"]]
        if r.file in fns:
            j = fns.index(r.file)
            pf.plot(np.asarray(res["sky_annuli"][j], float), np.asarray(res["sky_fringes"][j], float), lw=0.8,
                    color=c, label=lab)
    if pf.lines:
        pf.legend(fontsize=7)
        pf.set_xlabel("annulus radius^2 (as fitted)", fontsize=8)
    else:
        pf.text(0.5, 0.5, "image not in the fit", transform=pf.transAxes, ha="center", va="center", fontsize=8)
    pf.set_yticks([])
    for k, (value, flag, ylabel) in enumerate((("T", "tflag", "T [K]"), ("wind", "wflag", "LOS wind [m/s]"),
                                              ("skyI", "tflag", "skyI"))):
        pa = fig.add_subplot(gs[k, 1])
        for lab, res, c, mk in (("v1", old, "0.55", "s"), ("current", new, "C3", "o")):
            s = samples(res)
            if s is None:
                continue
            ok = s[flag] < 2
            pa.plot(list(s["time"][ok]), s[value][ok], mk, ms=3, color=c, mfc="none" if lab == "v1" else c,
                    label=f"{lab} (flag < 2)")
            pa.plot(list(s["time"][~ok]), s[value][~ok], "x", ms=3, color=c, alpha=0.35)
            if r.file in s["fns"]:
                j = s["fns"].index(r.file)
                pa.plot([s["time"][j]], [s[value][j]], "*", ms=14, color=c, mec="k")
        good = [samples(x)[value][samples(x)[flag] < 2] for x in (old, new) if x is not None]
        if value == "wind":        # the bulk of the night; outliers as triangles at the edge
            lim = _bulk_ylim(pa, good, lo=5, hi=95, pad=0.4, min_span=50.0)
            for x, c in ((old, "0.55"), (new, "C3")):
                if x is not None:
                    sx = samples(x)
                    _edge_marks(pa, sx["time"], sx[value], lim, color=c)
        else:
            lim = _robust_lim(good)
            if lim:
                pa.set_ylim(*lim)
        pa.axvline(r.time, color="C1", lw=1.5)
        pa.set_ylabel(ylabel, fontsize=8)
        pa.grid(alpha=0.3)
        if pa.get_legend_handles_labels()[0]:
            pa.legend(fontsize=7, loc="upper right")
    pa = fig.add_subplot(gs[3, 1])
    pa.plot(t, table.p999, "o-", ms=3, lw=0.8, color="k")
    pa.axvline(r.time, color="C1", lw=1.5)
    pa.set_ylabel("peak counts", fontsize=8)
    pa.grid(alpha=0.3)
    fig.suptitle(f"Sky images ({kind})", fontsize=11)
    return fig


def contact_sheet(table, kind, pair=None, ncols=8, step=1):
    """All of a night's images (every `step`-th) as thumbnails: a static
    figure that shows in any notebook viewer (no ipywidgets). Each title:
    index, local time and peak counts; laser images also mark the measured
    ring centre and give its offset (px) from the night's median; sky
    images give the current fit's T and flags (x: not in the fit)."""
    import matplotlib.pyplot as plt
    from airglow import FPI
    idx = list(range(0, len(table), max(1, step)))
    if not idx:
        return None
    nrows = int(np.ceil(len(idx) / ncols))
    fig, axes = plt.subplots(nrows, ncols, figsize=(2.1 * ncols, 2.35 * nrows), squeeze=False)
    s = samples((pair or {}).get("new")) if kind != "laser" else None
    lookup = {f: j for j, f in enumerate(s["fns"])} if s else {}
    mx = np.nanmedian(table.cx) if kind == "laser" and "cx" in table else np.nan
    my = np.nanmedian(table.cy) if kind == "laser" and "cy" in table else np.nan
    for ax in axes.ravel():
        ax.axis("off")
    for ax, i in zip(axes.ravel(), idx):
        r = table.iloc[i]
        a = np.asarray(FPI.ReadIMG(r.path), float)
        ax.imshow(a[::2, ::2], origin="lower", cmap="gray", **_stretch(a))
        if kind != "laser" or not r.get("rings", True):
            _mark_centers(ax, {k: v for k, v in (pair or {}).items() if k != "old"}, r.time, scale=2.0,
                          legend=False, ms=8)
        text = f"{i} {r.time:%H:%M} pk {r.p999:.0f}"
        if kind == "laser" and not r.get("rings", True):
            text += "\nNO LASER LIGHT"
        elif kind == "laser" and np.isfinite(r.get("cx", np.nan)):
            ax.plot(r.cx / 2, r.cy / 2, "+", color="C1", ms=8)
            text += f"\nd {r.cx - mx:+.2f}, {r.cy - my:+.2f}"
        elif kind != "laser":
            j = lookup.get(r.file)
            text += ("\nnot in fit" if j is None else
                     f"\n{s['direction'][j][:1]} T {s['T'][j]:.0f} T{s['tflag'][j]:.0f}W{s['wflag'][j]:.0f}")
        ax.set_title(text, fontsize=7)
    fig.suptitle(f"{kind} images ({len(idx)} of {len(table)}; index, local time, peak counts"
                 + ("; centre offset from the night's median [px])" if kind == "laser" else
                    "; direction, T and flags of the current fit)"), fontsize=10)
    fig.tight_layout(rect=(0, 0, 1, 1 - 0.35 / (2.35 * nrows)))
    return fig


def show_images(table, kind, pair=None, indices=(0,)):
    """draw_image for the chosen image indices (static; any viewer)."""
    from IPython.display import display
    import matplotlib.pyplot as plt
    for i in indices:
        fig = draw_image(table, i, kind, pair)
        display(fig)
        plt.close(fig)


def render_png(fig, dpi=80, fmt="png"):
    """A figure as PNG (or fmt: 'jpeg') bytes (closes the figure)."""
    import io
    import matplotlib.pyplot as plt
    buf = io.BytesIO()
    fig.savefig(buf, format=fmt, dpi=dpi)
    plt.close(fig)
    return buf.getvalue()


def browse(table, kind, pair=None, dpi=80, mode="image", fmt="jpeg"):
    """Click through a night's images (ipywidgets): the number box's arrows
    (or typing a number) step one image; the slider (arrow keys once
    clicked) and play move through the night.

    mode 'image' (default): each step renders draw_image to a picture (fmt
    'jpeg' or 'png') shown in an Image widget. mode 'output': each step draws
    an ordinary inline figure in an Output widget (the classic ipywidgets
    pattern), for browsers where the Image widget does not update. A status
    line under the controls gives the image shown and the kernel's time, or
    the error if a step failed. Without ipywidgets: shows the first image."""
    import time
    import matplotlib.pyplot as plt
    from IPython.display import display
    if not len(table):
        print(f"No {kind} images.")
        return None
    try:
        import ipywidgets as w
    except ImportError:
        print("ipywidgets is not installed (pip install ipywidgets, then restart JupyterLab); "
              "showing the first image. draw_image(table, i, kind, pair) shows image i.")
        display(draw_image(table, 0, kind, pair))
        plt.close("all")
        return None
    # every control changes the image number in the browser (jslink), and the kernel follows the slider: kernel-side
    # button handlers that set the slider stalled the view in some browsers
    n = len(table)
    slider = w.IntSlider(1, 1, n, description=kind, continuous_update=False, layout=w.Layout(width="50%"))
    step = w.BoundedIntText(1, min=1, max=n, step=1, description="image", layout=w.Layout(width="160px"))
    play = w.Play(min=1, max=n, interval=2000)
    w.jslink((play, "value"), (slider, "value"))
    w.jslink((step, "value"), (slider, "value"))
    status = w.HTML()
    if mode == "output":
        view = w.Output()
    else:
        view = w.Image(format=fmt, layout=w.Layout(width="100%"))

    def show(change=None):
        i, t0 = slider.value - 1, time.time()
        try:
            fig = draw_image(table, i, kind, pair)
            if mode == "output":
                with view:
                    view.clear_output(wait=True)
                    display(fig)
                plt.close(fig)
                size = ""
            else:
                data = render_png(fig, dpi, fmt)
                view.value = data
                size = f", {len(data) // 1000} kB"
            status.value = (f"{i + 1}/{len(table)}: {table.file.iloc[i]} "
                            f"<span style='color:gray'>(kernel {time.time() - t0:.2f} s{size})</span>")
        except Exception as err:          # a bad file should not stop the browser
            plt.close("all")
            status.value = (f"<b style='color:#c00'>{i + 1}/{len(table)}: {table.file.iloc[i]}: "
                            f"{type(err).__name__}: {err}</b>")

    slider.observe(show, names="value")
    display(w.VBox([w.HBox([step, play, slider]), status, view]))
    show()
    return None


# ---------------------------------------------------------------------------
# Calibration history
# ---------------------------------------------------------------------------

def history_records(source, instrument, start, end):
    """Calibration-history records with dates in [start, end]."""
    years = range(int(start[:4]), int(end[:4]) + 1)
    keys = ch.list_dates(source.client, source.bucket, instrument, years)
    recs = [ch.get_record(source.client, source.bucket, keys[d]) for d in sorted(keys) if start <= d <= end]
    return [r for r in recs if r]


def plot_history(records, instrument, start, end, mark=()):
    """a1, b0, t, cx, cy of the laser nights: passed (filled), failed gate
    (red x); automatic breaks (dashed) and manual breaks (red); calibration
    overrides (shaded, with their choice); mark: dates to highlight."""
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(5, 1, figsize=(15, 11), sharex=True)
    when = lambda d: datetime.datetime.strptime(d, "%Y%m%d")
    def value(r, k):
        if k in ("cx", "cy"):
            c = r.get("center") or [np.nan, np.nan]
            return c[0 if k == "cx" else 1]
        return (r.get("params") or {}).get(k, np.nan)

    t_ref = np.nanmedian([value(r, "t") for r in records]) if records else np.nan
    labels = {"a1": "a1", "b0": "b0", "t": "gap t - median [nm]", "cx": "centre x [px]", "cy": "centre y [px]"}
    for ax, k in zip(axes, ("a1", "b0", "t", "cx", "cy")):
        get = (lambda r: (value(r, "t") - t_ref) * 1e9) if k == "t" else (lambda r, k=k: value(r, k))
        for passed, style in ((True, dict(marker="o", ms=3, ls="none", color="k")),
                              (False, dict(marker="x", ms=4, ls="none", color="C3"))):
            rs = [r for r in records if bool((r.get("gate") or {}).get("passed")) == passed]
            ax.plot([when(r["date"]) for r in rs], [get(r) for r in rs],
                    label="gate passed" if passed else "gate failed", **style)
        ax.set_ylabel(labels[k])
        ax.grid(alpha=0.3)
        v = np.array([get(r) for r in records if (r.get("gate") or {}).get("passed")], float)
        lim = _robust_lim([v], pad=0.3, lo=2, hi=98)
        if lim:
            ax.set_ylim(*lim)
    manual = {d for d in ch.manual_breaks(instrument) if start <= d <= end}
    for r in records:
        if r.get("break") and r["date"] not in manual and not r.get("manual_break"):
            for ax in axes:
                ax.axvline(when(r["date"]), color="0.4", ls="--", lw=1)
    for d in manual | {r["date"] for r in records if r.get("manual_break")}:
        for ax in axes:
            ax.axvline(when(d), color="C3", lw=1.2)
    for a, b, cal, note, flag in fpiinfo.get_calibration_overrides(instrument):
        if b < when(start) or a > when(end):
            continue
        for ax in axes:
            ax.axvspan(a, b + datetime.timedelta(days=1), color="C0", alpha=0.12)
        axes[0].text(a, 1.0, f" {cal}{' (T2)' if flag == 2 else ''}", transform=axes[0].get_xaxis_transform(),
                     fontsize=8, va="bottom", color="C0")
    for d in mark:
        for ax in axes:
            ax.axvline(when(d), color="C1", lw=2, alpha=0.5)
    axes[0].legend(fontsize=8, loc="upper left")
    axes[0].set_xlim(when(start), when(end) + datetime.timedelta(days=1))
    fig.suptitle(f"{instrument} calibration history {start} to {end} "
                 "(dashed: automatic break, red: manual break, blue: override, orange: marked)", fontsize=11)
    fig.tight_layout()
    return fig
