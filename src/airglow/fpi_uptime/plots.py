"""Availability timeline: time on x, sites (or instruments) on y, one bar per night with data.

Two colour schemes:
- ``two``: green = data with no instrument problem (clear or cloudy), yellow = data with
  an instrument/processing issue (laser failure, drift, degraded).
- ``three``: green = good data, yellow = data but most of the night cloudy,
  red = data with an instrument issue.
Nights without processed data are left blank (a light grey for raw data
that was never processed, shown by default). Colours are the status palette, checked for colour-blind
separation (the red is darkened so it differs from green in lightness, not just hue).
"""
from __future__ import annotations

import datetime as _dt
from pathlib import Path

import numpy as np
import pandas as pd

from .aggregate import collapse_sites, summarize

GOOD, WARN, BAD, GAP = "#0aac23", "#fbb315", "#b3202a", "#d9d9d9"
INK, INK_2, GRID = "#1f1f1f", "#6b6b6b", "#e6e6e6"
LINE_LABEL = {"red": "630.0 nm", "green": "557.7 nm"}

SCHEMES = {
    # category -> (status key)
    "two": {"GOOD": "good", "CLOUDY": "good", "SLIGHT_CLOUD": "good",
            "LASER_FAIL": "issue", "DEGRADED": "issue"},
    "three": {"GOOD": "good", "CLOUDY": "cloudy", "SLIGHT_CLOUD": "cloudy",
              "LASER_FAIL": "issue", "DEGRADED": "issue"},
}
STATUS_STYLE = {
    "two": {"good": (GOOD, "Data, no instrument problem"),
            "issue": (WARN, "Data, instrument issue (laser, drift, degraded)")},
    "three": {"good": (GOOD, "Good data"),
              "cloudy": (WARN, "Data, mostly cloudy"),
              "issue": (BAD, "Data, instrument issue (laser, drift, degraded)")},
}


def night_status(df: pd.DataFrame, scheme: str, laser_issue_overrides: bool = True) -> pd.Series:
    """Status key per row, or None (nothing drawn). A night whose laser drifted counts as
    an instrument issue even if the category is cloudy."""
    m = SCHEMES[scheme]
    s = df.category.map(m)
    if laser_issue_overrides and "laser_status" in df:
        s = s.where(~(s.notna() & df.laser_status.isin(["DRIFT"])), "issue")
    s = s.where(df.category != "PROCESSING_GAP", "gap")
    return s


def _runs(nights: pd.Series, status: pd.Series) -> list[tuple[_dt.date, int, str]]:
    """Merge consecutive nights with the same status: [(start, n_nights, status)]."""
    d = pd.DataFrame({"night": pd.to_datetime(nights), "s": status}).dropna().sort_values("night")
    out = []
    for night, s in d.itertuples(index=False):
        if out and out[-1][2] == s and (night - out[-1][0]).days == out[-1][1]:
            out[-1] = (out[-1][0], out[-1][1] + 1, s)
        else:
            out.append((night, 1, s))
    return out


def lanes(df: pd.DataFrame, by: str) -> tuple[pd.DataFrame, list[tuple[str, str, str]]]:
    """Return (rows to plot, ordered lanes as (group, line, label))."""
    if by == "site":
        d = collapse_sites(df)
        key = "site"
    else:
        d = df.copy()
        key = "instrument"
    dep = d[~d.category.isin(["NOT_DEPLOYED", "NOT_EXPECTED"])]
    order = []
    for g in sorted(dep[key].dropna().unique(), key=str):
        for line in ("red", "green"):
            if ((dep[key] == g) & (dep.line == line)).any():
                insts = ""
                if by == "site":
                    insts = ",".join(sorted(set(",".join(dep[(dep.site == g)].instruments).split(",")) - {""}))
                else:
                    insts = ",".join(sorted(set(dep[dep.instrument == g].site.dropna())))
                name = g.upper() if by == "site" else g
                order.append((g, line, f"{name} ({insts})  {LINE_LABEL.get(line, line)}"))
        for line in sorted(set(dep[dep[key] == g].line) - {"red", "green"}):
            order.append((g, line, f"{g} {line}"))
    return d.rename(columns={key: "_group"}), order


def plot_timeline(df: pd.DataFrame, out_base: str | Path, by: str = "site", scheme: str = "three",
                  start: _dt.date | None = None, end: _dt.date | None = None, title: str | None = None,
                  show_gaps: bool = True, show_deployment: bool = False, stats: bool = True,
                  formats=("png", "pdf")) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch

    start = start or pd.to_datetime(df.night).min().date()
    end = end or pd.to_datetime(df.night).max().date()
    nd = pd.to_datetime(df.night).dt.date
    df = df[(nd >= start) & (nd <= end)]
    d, order = lanes(df, by)
    if not order:
        raise ValueError("nothing deployed in the selected range")
    summ = summarize(df, by, "range", start, end)
    summ = summ[summ.period == "total"].set_index([by, "line"])

    # vertical layout: lanes grouped by site/instrument with a gap between groups
    ys, y, prev = {}, 0.0, None
    for g, line, _ in order:
        if prev is not None and g != prev:
            y += 0.6
        ys[(g, line)] = y
        y += 1.0
        prev = g
    height = 1.2 + 0.32 * y
    fig, ax = plt.subplots(figsize=(13, max(2.6, height)), dpi=150)
    fig.subplots_adjust(left=0.23, right=0.84 if stats else 0.97, top=1 - 0.75 / max(2.6, height),
                        bottom=0.55 / max(2.6, height))
    bar_h = 0.72
    colors = {k: v[0] for k, v in STATUS_STYLE[scheme].items()}
    colors["gap"] = GAP
    x0, x1 = mdates.date2num(pd.Timestamp(start)), mdates.date2num(pd.Timestamp(end) + pd.Timedelta(days=1))
    span = x1 - x0
    for (g, line, label) in order:
        rows = d[(d._group == g) & (d.line == line)]
        yc = ys[(g, line)]
        if show_deployment:
            dep = rows[~rows.category.isin(["NOT_DEPLOYED", "NOT_EXPECTED"])]
            for s0, n, _ in _runs(dep.night, pd.Series("d", index=dep.index)):
                ax.broken_barh([(mdates.date2num(s0), n)], (yc - 0.5, 1.0), facecolor="#f4f4f4", lw=0, zorder=0)
        st = night_status(rows, scheme)
        if not show_gaps:
            st = st.where(st != "gap")
        runs = _runs(rows.night, st)
        # thin surface gap between differently coloured neighbours, only if it won't swamp the bars
        edge_lw = 0.6 if span <= 400 else 0.0
        for status in colors:
            xr = [(mdates.date2num(s0), n) for s0, n, s in runs if s == status]
            if xr:
                ax.broken_barh(xr, (yc - bar_h / 2, bar_h), facecolor=colors[status],
                               edgecolor="white", linewidth=edge_lw, zorder=2)
        if stats and (g, line) in summ.index:
            r = summ.loc[(g, line)]
            vals = "".join(f"{v:6.0f}%" if pd.notna(v) else "     –" for v in
                           (r.uptime_pct, r.usable_pct, r.laser_uptime_pct))
            ax.text(1.0, yc, vals,
                    transform=ax.get_yaxis_transform(), va="center", ha="left", fontsize=9,
                    color=INK, family="monospace")
    if stats:
        ax.text(1.0, -0.9, f"{'uptime':>7}{'usable':>7}{'laser':>7}", transform=ax.get_yaxis_transform(), va="center",
                ha="left", fontsize=8, color=INK_2, family="monospace")
    ax.set_yticks([ys[(g, l)] for g, l, _ in order])
    ax.set_yticklabels([lab for _, _, lab in order], fontsize=9, color=INK)
    ax.set_ylim(y - 0.4, -1.4)
    ax.set_xlim(x0, x1)
    if span <= 45:
        ax.xaxis.set_major_locator(mdates.DayLocator(interval=max(1, int(span // 15))))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    elif span <= 800:
        ax.xaxis.set_major_locator(mdates.MonthLocator())
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b\n%Y" if span > 370 else "%b"))
    else:
        ax.xaxis.set_major_locator(mdates.YearLocator())
        ax.xaxis.set_minor_locator(mdates.MonthLocator(bymonth=[1, 4, 7, 10]))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.grid(axis="x", color=GRID, lw=0.8, zorder=0)
    ax.tick_params(axis="both", colors=INK_2, length=0)
    for sp in ax.spines.values():
        sp.set_visible(False)
    handles = [Patch(facecolor=c, label=lab) for c, lab in STATUS_STYLE[scheme].values()]
    if show_gaps:
        handles.append(Patch(facecolor=GAP, label="Raw data, not processed"))
    ax.legend(handles=handles, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=len(handles), frameon=False,
              fontsize=9, handlelength=1.4, borderaxespad=0.2)
    year_span = f"{start:%Y-%m-%d} to {end:%Y-%m-%d}"
    fig.suptitle(title or f"FPI data availability, {year_span}", x=0.23, ha="left", fontsize=12, color=INK,
                 y=1 - 0.18 / max(2.6, height))
    fig.text(0.23, 0.01, ("Grey: raw data, never processed. " if show_gaps else "") + "Blank: no data. Uptime = nights with data / deployed nights; usable = nights "
             "with at least half the samples good (wq 0); laser = laser reference worked.",
             fontsize=7.5, color=INK_2, ha="left", va="bottom")
    out = []
    for fmt in formats:
        p = Path(f"{out_base}.{fmt}")
        fig.savefig(p, facecolor="white")
        out.append(p)
    plt.close(fig)
    return out


# ------------------------------------------------------------------ interactive

HOVER_FIELDS = [
    # (column, label, format)
    ("instrument", "Instrument", "s"), ("category", "Category", "s"), ("category_reason", "Why", "s"),
    ("laser_status", "Laser", "s"), ("laser_reason", "Laser detail", "s"), ("reference", "Reference", "s"),
    ("frac_wq0", "Good samples (wq 0)", "pct"), ("hours_wq0", "Hours good", "h"),
    ("hours_obs", "Hours observed", "h"), ("cloud_frac_cloudy", "Cloudy samples", "pct"),
    ("n_samples", "Samples", "n"), ("n_raw_sky", "Raw sky images", "n"), ("n_raw_laser", "Raw laser images", "n"),
    ("n_laser_used", "Laser images used", "n"), ("npz_key", "npz", "s"),
]


def _fmt_cell(v, kind):
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NA:
        return "–"
    if kind == "pct":
        return f"{100 * float(v):.0f}%"
    if kind == "h":
        return f"{float(v):.1f}"
    if kind == "n":
        return f"{int(v)}"
    return str(v)


def plot_timeline_html(df: pd.DataFrame, out_path: str | Path, by: str = "site", scheme: str = "three",
                       start: _dt.date | None = None, end: _dt.date | None = None, title: str | None = None,
                       show_gaps: bool = True, stats: bool = True, embed_js: bool = True) -> Path:
    """Interactive version: one bar per night, hover shows the night record, legend toggles
    statuses, drag to zoom on time (double-click resets)."""
    import plotly.graph_objects as go

    start = start or pd.to_datetime(df.night).min().date()
    end = end or pd.to_datetime(df.night).max().date()
    nd = pd.to_datetime(df.night).dt.date
    df = df[(nd >= start) & (nd <= end)]
    d, order = lanes(df, by)
    if not order:
        raise ValueError("nothing deployed in the selected range")
    labels = [lab for _, _, lab in order]
    lab_of = {(g, l): lab for g, l, lab in order}
    d = d[[(g, l) in lab_of for g, l in zip(d._group, d.line)]].copy()
    d["_lane"] = [lab_of[(g, l)] for g, l in zip(d._group, d.line)]
    d["_status"] = night_status(d, scheme)
    if not show_gaps:
        d["_status"] = d._status.where(d._status != "gap")
    d = d[d._status.notna()]
    if "instruments" in d.columns:   # site view: name the instrument that supplied the night
        d["instrument"] = d["instrument"].astype(str) + np.where(
            d.instruments.str.contains(","), " (of " + d.instruments.astype(str) + ")", "")

    styles = dict(STATUS_STYLE[scheme])
    if show_gaps:
        styles["gap"] = (GAP, "Raw data, not processed")
    fields = [(c, lab, k) for c, lab, k in HOVER_FIELDS if c in d.columns]
    fig = go.Figure()
    day_ms = 86_400_000
    for status, (color, name) in styles.items():
        s = d[d._status == status]
        if s.empty:
            continue
        custom = np.column_stack([[_fmt_cell(v, k) for v in s[c]] for c, _, k in fields]) if fields else None
        tmpl = "<b>%{y}</b><br>Night %{base|%Y-%m-%d}<br>" + "<br>".join(
            f"{lab}: %{{customdata[{i}]}}" for i, (_, lab, _) in enumerate(fields)) + f"<extra>{name}</extra>"
        fig.add_trace(go.Bar(
            y=s._lane, base=pd.to_datetime(s.night).dt.strftime("%Y-%m-%d"), x=[day_ms] * len(s),
            orientation="h", name=name, marker=dict(color=color, line=dict(width=0)),
            customdata=custom, hovertemplate=tmpl, width=0.72))
    if stats:
        summ = summarize(df, by, "range", start, end)
        summ = summ[summ.period == "total"].set_index([by, "line"])
        fig.add_annotation(xref="paper", yref="paper", x=1.01, y=1.0, yanchor="bottom", xanchor="left",
                           showarrow=False, text="uptime · usable · laser",
                           font=dict(size=11, color=INK_2, family="monospace"))
        for g, l, lab in order:
            if (g, l) in summ.index:
                r = summ.loc[(g, l)]
                txt = " · ".join(f"{v:.0f}%" if pd.notna(v) else "–"
                                 for v in (r.uptime_pct, r.usable_pct, r.laser_uptime_pct))
                fig.add_annotation(xref="paper", yref="y", x=1.01, y=lab, xanchor="left", showarrow=False,
                                   text=txt, font=dict(size=12, color=INK, family="monospace"))
    x1 = pd.Timestamp(end) + pd.Timedelta(days=1)
    fig.update_layout(
        title=dict(text=title or f"FPI data availability, {start} to {end}", font=dict(color=INK, size=18)),
        barmode="overlay", bargap=0.2, plot_bgcolor="white", paper_bgcolor="white",
        height=max(320, 140 + 34 * len(labels)), margin=dict(l=10, r=230 if stats else 20, t=90, b=60),
        legend=dict(orientation="h", x=0, y=1.02, yanchor="bottom", font=dict(color=INK)),
        hoverlabel=dict(bgcolor="white", font=dict(color=INK, size=12), align="left"),
        font=dict(family="Helvetica, Arial, sans-serif", color=INK_2))
    fig.update_xaxes(type="date", range=[pd.Timestamp(start), x1], showgrid=True, gridcolor=GRID,
                     zeroline=False, rangeslider=dict(visible=False))
    fig.update_yaxes(categoryorder="array", categoryarray=labels[::-1], autorange=False,
                     range=[-0.6, len(labels) - 0.4], tickfont=dict(color=INK, size=12), fixedrange=True)
    out = Path(out_path)
    fig.write_html(out, include_plotlyjs=True if embed_js else "cdn", full_html=True,
                   config={"displaylogo": False, "scrollZoom": False,
                           "toImageButtonOptions": {"format": "png", "scale": 2}})
    return out
