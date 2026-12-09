"""
Laser calibration review (P5/P10): one row per night of an instrument, saying
whether the night had a usable laser and whether its laser calibration looks
sound, with plots to inspect the questionable nights. Read-only on the bucket.

    from airglow.s3_readonly import CachedStore
    from airglow import laser_review as lr
    store = CachedStore.from_env(".env")
    df = lr.review(store, "minime12", "20250101", "20251231")
    lr.plot_overview(df, "minime12")
    lr.plot_night(store, df, "20251203")

Status of each night:
  laser_ok          laser calibration passed the calibration_history gates
  laser_suspect     laser night whose calibration fails a gate (n_laser, centre scatter,
                    laser chi2, or a jump in a1/b0/centre vs the previous 30 days).
                    The night was still processed with its own laser: if the laser fit
                    is bad, so are its temperatures (and the T flag says 0).
  laser_marginal    fails only the laser chi2 gate (worse than the segment's 75th
                    percentile, so ~25% of nights by construction): not used as history
                    for other nights, but not suspicious by itself
  laser_break       laser night where the centre moved > 3 px: a new calibration segment
  no_laser          processed with the zenith reference (no usable laser images)
  no_result         raw images exist but there is no npz (e.g. BadLaserError before the
                    zenith fallback, P5; or a crash, P7)
"""
import datetime
import os
from concurrent.futures import ProcessPoolExecutor

import numpy as np

from airglow import calibration_history as ch
from airglow import fpiinfo

PARAMS = ("a1", "b0", "cx", "cy")


# ---------------------------------------------------------------------------
# Per-night facts from an npz
# ---------------------------------------------------------------------------

def npz_facts(path, instrument, site, date):
    """Facts about one night's npz: laser calibration record (or None) and
    summary numbers. Runs in a worker process."""
    out = {"instrument": instrument, "site": site, "date": date, "npz": os.path.basename(path)}
    try:
        with np.load(path, allow_pickle=True, encoding="latin1") as d:   # some npz were pickled by Python 2
            r = d["FPI_Results"].reshape(-1)[0]
    except Exception as e:
        out["error"] = str(e)
        return out, None
    out["reference"] = r.get("reference")
    out["calibration_source"] = r.get("calibration_source", "laser" if r.get("reference") == "laser" else "default?")
    out["n_laser_files"] = len(r.get("laser_fns", []) or [])
    out["n_sky"] = len(r.get("sky_times", []))
    T = np.asarray(r.get("T", []), float)
    tf = np.asarray(r.get("temp_quality_flag", []), float)
    out["T_median"] = float(np.nanmedian(T)) if T.size and np.isfinite(T).any() else np.nan
    out["T_flag2_frac"] = float(np.mean(tf == 2)) if tf.size else np.nan
    lv = r.get("laser_value") or {}
    I = np.asarray(lv.get("I", []), float)
    if I.size:
        out["laser_I_median"] = float(np.nanmedian(I))
        med = np.nanmedian(I)
        # a near-zero median (laser off/blocked) would make the ratio meaningless
        out["laser_I_change"] = float(np.nanmax(np.abs(I - med)) / med) if med > 1 else np.nan
    rec = ch.summarize(r, instrument, site, date, source=os.path.basename(path))
    return out, rec


def _facts_job(args):
    return npz_facts(*args)


# ---------------------------------------------------------------------------
# Review
# ---------------------------------------------------------------------------

def _dates(start, end):
    d0 = datetime.datetime.strptime(start, "%Y%m%d")
    d1 = datetime.datetime.strptime(end, "%Y%m%d")
    return [(d0 + datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range((d1 - d0).days + 1)]


def raw_nights(store, instrument, start, end):
    """{date: site} of the raw image folders fpi/{instr}/{site}/{YYYY}/{date}/."""
    sites = set()
    for d in _dates(start, end)[::7] + [end]:
        try:
            sites.add(fpiinfo.get_site_of(instrument, datetime.datetime.strptime(d, "%Y%m%d")))
        except Exception:
            pass
    out = {}
    for site in sorted(s for s in sites if s):
        for y in range(int(start[:4]), int(end[:4]) + 1):
            for p in store.list(f"fpi/{instrument}/{site}/{y}/", delimiter="/"):
                d = p.rstrip("/").rsplit("/", 1)[-1]
                if d.isdigit() and start <= d <= end:
                    out[d] = site
    return out


def review(store, instrument, start, end, workers=None, seed_days=60):
    """DataFrame, one row per night with raw data or results (see module doc).

    The gates of the first nights use the records of the seed_days before start."""
    import pandas as pd
    workers = workers or int(os.environ.get("AIRGLOW_DEMO_WORKERS", "8"))
    s0 = (datetime.datetime.strptime(start, "%Y%m%d") - datetime.timedelta(days=seed_days)).strftime("%Y%m%d")
    keys = []
    for y in range(int(s0[:4]), int(end[:4]) + 1):
        keys += store.list(f"{store.results_path}/{y}/{instrument}_")
    nights = {sd: k for sd, k in ch.pick_night_npz(keys, instrument).items() if s0 <= sd[1] <= end}
    failed = {}
    for k in keys:
        if "/failed/" in k:
            failed.setdefault(os.path.basename(k).split("_")[2][:8], []).append(os.path.basename(k))

    paths = store.fetch_many(list(nights.values()), workers=min(32, workers * 2))
    jobs = [(paths[k], instrument, site, date) for (site, date), k in sorted(nights.items(), key=lambda kv: kv[0][1])
            if paths.get(k)]
    with ProcessPoolExecutor(workers) as ex:
        facts = list(ex.map(_facts_job, jobs, chunksize=8))

    history = []
    rows = {}
    for out, rec in sorted(facts, key=lambda fr: fr[0]["date"]):
        if rec is not None:
            rec, amended = ch.evaluate(rec, history)
            if amended is not None:
                history = [amended if h["date"] == amended["date"] else h for h in history]
                if amended["date"] in rows:
                    rows[amended["date"]].update(status="laser_suspect", gate_reasons="outlier", break_=False)
            history.append(rec)
            out.update(n_laser=rec["n_laser"], laser_chi=rec["laser_chi"], center_std=rec["center_std"],
                       a1=rec["params"]["a1"], b0=rec["params"]["b0"], cx=rec["center"][0], cy=rec["center"][1],
                       gate_reasons=",".join(rec["gate"]["reasons"]), break_=rec["break"])
            reasons = rec["gate"]["reasons"]
            out["status"] = ("laser_break" if rec["break"] else "laser_ok" if not reasons
                             else "laser_marginal" if reasons == ["laser_chi"] else "laser_suspect")
        else:
            out["status"] = "no_laser" if "error" not in out else "unreadable"
        rows[out["date"]] = out

    for date, site in raw_nights(store, instrument, start, end).items():
        if date not in rows:
            rows[date] = {"instrument": instrument, "site": site, "date": date, "status": "no_result"}
    for date, names in failed.items():
        if date in rows:
            rows[date]["failed_logs"] = ",".join(sorted(names))

    df = pd.DataFrame([r for d, r in sorted(rows.items()) if start <= d <= end])
    if df.empty:
        return df
    df = df.rename(columns={"break_": "break"})
    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d")

    # What a history calibration would have been for each suspect laser night
    passed = [h for h in history if h["gate"]["passed"]]
    def nearest(row):
        if row["status"] not in ("laser_suspect", "laser_marginal"):
            return None
        c = ch.select(history, row["site"], row["date"].strftime("%Y%m%d"), "nearest")
        return None if c is None else c["night"]
    df["history_alternative"] = df.apply(nearest, axis=1) if passed else None
    df.attrs["history"] = history          # calibration records, for calibration_history.select()
    return df


def summary(df):
    """Counts per status (and per gate reason for suspect nights)."""
    import pandas as pd
    counts = df["status"].value_counts().rename("nights").to_frame()
    if "gate_reasons" in df:
        reasons = (df.loc[df.status == "laser_suspect", "gate_reasons"].dropna().str.split(",").explode()
                   .value_counts().rename("suspect nights").to_frame())
    else:
        reasons = pd.DataFrame()
    return counts, reasons


# ---------------------------------------------------------------------------
# Plots
# ---------------------------------------------------------------------------

COLORS = {"laser_ok": "#4a7fb5", "laser_marginal": "#9fc5e8", "laser_suspect": "#d1495b", "laser_break": "#000000",
          "no_laser": "#edae49", "no_result": "#8a8a8a", "unreadable": "#8a8a8a"}


def plot_overview(df, instrument, path=None):
    """Time series of the laser calibration with every night coloured by status."""
    import matplotlib.pyplot as plt
    panels = [("a1", "a1"), ("b0", "b0"), ("cx", "centre x [px]"), ("cy", "centre y [px]"),
              ("laser_chi", "laser chi²"), ("n_laser", "laser images"), ("laser_I_change", "max |ΔI|/I")]
    fig, axes = plt.subplots(len(panels) + 1, 1, figsize=(13, 2.0 * (len(panels) + 1)), sharex=True)
    for ax, (col, label) in zip(axes, panels):
        if col not in df:
            continue
        for st, g in df.groupby("status"):
            if col in g and g[col].notna().any():
                ax.plot(g["date"], g[col], ".", ms=4 if st == "laser_ok" else 7, color=COLORS.get(st, "k"),
                        label=st, zorder=3 if st != "laser_ok" else 2)
        ax.set_ylabel(label)
        v = df[col].dropna()
        if col == "laser_I_change" and len(v):
            ax.set_ylim(0, max(1.0, float(np.percentile(v, 99.5))))
        for d in df.loc[df.status == "laser_break", "date"]:
            ax.axvline(d, color="k", lw=0.8, ls="--")
    ax = axes[-1]
    order = list(COLORS)
    for st, g in df.groupby("status"):
        ax.plot(g["date"], [order.index(st) if st in order else len(order)] * len(g), "|", ms=12, color=COLORS.get(st, "k"))
    ax.set_yticks(range(len(order)))
    ax.set_yticklabels(order)
    ax.set_ylim(-0.5, len(order) - 0.5)
    handles, labels = axes[0].get_legend_handles_labels()
    axes[0].legend(handles, labels, ncol=5, fontsize=8, loc="upper left")
    axes[0].set_title(f"{instrument}: laser calibration by night (dashed: calibration breaks)")
    fig.tight_layout()
    if path:
        fig.savefig(path, dpi=110)
    return fig


def plot_night(store, df, date, window_days=10, path=None):
    """One night in detail: laser parameters and centre vs time, against the
    neighbouring nights' medians, and its laser fringe annular profiles."""
    import matplotlib.pyplot as plt
    import pandas as pd
    date = pd.Timestamp(date)
    row = df.loc[df.date == date].iloc[0]
    key = f"{store.results_path}/{date:%Y}/{row['npz']}"
    with np.load(store.fetch(key), allow_pickle=True, encoding="latin1") as d:
        r = d["FPI_Results"].reshape(-1)[0]
    near = df[(abs((df.date - date).dt.days) <= window_days) & (df.date != date) & (df.status == "laser_ok")]
    lt = [t.replace(tzinfo=None) for t in r["laser_times"]]
    lv = r["laser_value"]
    cp = np.atleast_2d(r["center_pixel"])
    fig, axes = plt.subplots(2, 3, figsize=(14, 6.5))
    for ax, (name, y, ref) in zip(axes.flat, [
            ("a1", lv["a1"], near.get("a1")), ("b0", lv["b0"], near.get("b0")),
            ("centre x", cp[:, 0] if len(cp) == len(lt) else None, near.get("cx")),
            ("centre y", cp[:, 1] if len(cp) == len(lt) else None, near.get("cy")),
            ("laser I", lv["I"], None)]):
        if y is not None:
            ax.plot(lt, y, "o-", ms=3)
        if ref is not None and len(ref):
            ax.axhline(np.median(ref), color="g", ls="--", label=f"median of {len(ref)} good nights ±{window_days} d")
            ax.axhspan(np.percentile(ref, 10), np.percentile(ref, 90), color="g", alpha=0.1)
            ax.legend(fontsize=7)
        ax.set_title(name)
        ax.tick_params(axis="x", labelrotation=30, labelsize=7)
    ax = axes.flat[5]
    fr = r.get("laser_fringes")
    if fr is not None and len(fr):
        for i in np.linspace(0, len(fr) - 1, min(5, len(fr))).astype(int):
            ax.plot(np.asarray(fr[i]) / np.nanmax(fr[i]), lw=0.8, label=lt[i].strftime("%H:%M"))
        ax.legend(fontsize=7)
    ax.set_title("laser annular profiles (normalised)")
    fig.suptitle(f"{row['instrument']} {date:%Y-%m-%d}: {row['status']}"
                 f"{' (' + str(row.get('gate_reasons')) + ')' if row.get('gate_reasons') else ''}; "
                 f"n_laser {row.get('n_laser')}, chi² {row.get('laser_chi', np.nan):.2f}, "
                 f"centre scatter {row.get('center_std', np.nan):.3f} px")
    fig.tight_layout()
    if path:
        fig.savefig(path, dpi=110)
    return fig
