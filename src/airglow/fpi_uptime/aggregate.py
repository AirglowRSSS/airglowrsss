"""Period summaries (per instrument or per site, per emission line) and summary.md."""
from __future__ import annotations

import datetime as _dt

import numpy as np
import pandas as pd

from .classify import CATEGORIES, CATEGORY_RANK, LASER_WORKING

EXCLUDED = ("NOT_DEPLOYED", "NOT_EXPECTED")

METRIC_DEFINITIONS = [
    ("deployed_nights", "Deployed nights",
     "nights the instrument was deployed (fpiinfo, clipped by the preset) and the line was expected"),
    ("uptime_pct", "Instrument uptime %",
     "deployed nights with raw sky images or an npz (the instrument ran; cloudy nights count as up)"),
    ("availability_pct", "Data availability %", "deployed nights with a processed npz"),
    ("usable_pct", "Usable nights %", "deployed nights categorized GOOD (at least half the samples wq = 0)"),
    ("hours_wq0", "Hours good", "observing hours with wind quality flag 0"),
    ("hours_wq01", "Hours good+caution", "observing hours with wind quality flag 0 or 1"),
    ("laser_uptime_pct", "Laser uptime %",
     "nights with data where the laser reference worked (OK, PARTIAL or DRIFT)"),
    ("clear_pct", "Clear-sky %",
     "nights with cloud data where under half the samples are cloudy (sensor > cloudy threshold)"),
    ("unknown_nights", "Unknown nights", "deployed nights with no npz that the raw archive doesn't cover"),
]


def period_label(night: pd.Series, period: str, start: _dt.date | None = None,
                 end: _dt.date | None = None) -> pd.Series:
    d = pd.to_datetime(night)
    if period == "month":
        return d.dt.strftime("%Y-%m")
    if period == "year":
        return d.dt.strftime("%Y")
    if period == "range":
        lo, hi = (start or d.min().date()), (end or d.max().date())
        return pd.Series(f"{lo}..{hi}", index=night.index)
    raise ValueError(f"period must be month, year or range, not {period!r}")


def collapse_sites(df: pd.DataFrame) -> pd.DataFrame:
    """One row per (site, line, night): the best-ranked instrument's record.

    Used for site statistics: a site-night counts as observed if any instrument
    there observed it. ``instruments`` lists the instruments deployed there that night.
    """
    d = df[df.site.notna()].copy()
    d["_rank"] = d.category.map(CATEGORY_RANK).fillna(-1)
    d = d.sort_values(["site", "line", "night", "_rank"], ascending=[True, True, True, False])
    dep = d[~d.category.isin(EXCLUDED)]   # e.g. a preset-excluded test period isn't listed
    inst = dep.groupby(["site", "line", "night"]).instrument.agg(lambda x: ",".join(sorted(set(x))))
    best = d.drop_duplicates(["site", "line", "night"]).drop(columns="_rank").set_index(["site", "line", "night"])
    best["instruments"] = inst.reindex(best.index).fillna("")
    return best.reset_index()


def _pct(num, den):
    return float(100.0 * num / den) if den else float("nan")


def _metrics(g: pd.DataFrame) -> dict:
    dep = g[~g.category.isin(EXCLUDED)]
    D = len(dep)
    has_npz = dep.npz_key.notna()
    up = has_npz | (pd.to_numeric(dep.n_raw_sky, errors="coerce").fillna(0) > 0)
    with_data = dep[up]
    ls = with_data.laser_status
    laser_known = ls.notna() & (ls != "UNKNOWN")
    cloud_ok = dep.get("cloud_sensor_ok", pd.Series(False, index=dep.index)).fillna(False).astype(bool)
    cloudy = pd.to_numeric(dep.get("cloud_frac_cloudy"), errors="coerce")
    m = {
        "nights": len(g),
        "deployed_nights": D,
        "up_nights": int(up.sum()),
        "npz_nights": int(has_npz.sum()),
        "good_nights": int((dep.category == "GOOD").sum()),
        "unknown_nights": int((dep.category == "NO_DATA_OR_GAP").sum()),
        "uptime_pct": _pct(up.sum(), D),
        "availability_pct": _pct(has_npz.sum(), D),
        "usable_pct": _pct((dep.category == "GOOD").sum(), D),
        "hours_obs": float(pd.to_numeric(dep.get("hours_obs"), errors="coerce")[has_npz].sum()),
        "hours_wq0": float(pd.to_numeric(dep.get("hours_wq0"), errors="coerce")[has_npz].sum()),
        "hours_wq01": float(pd.to_numeric(dep.get("hours_wq01"), errors="coerce")[has_npz].sum()),
        "laser_working_nights": int(ls.isin(LASER_WORKING).sum()),
        "laser_unknown_nights": int((ls == "UNKNOWN").sum()),
        "laser_uptime_pct": _pct(ls.isin(LASER_WORKING).sum(), len(with_data)),
        "laser_uptime_known_pct": _pct(ls.isin(LASER_WORKING).sum(), laser_known.sum()),
        "clear_pct": _pct((cloud_ok & (cloudy < 0.5)).sum(), cloud_ok.sum()),
    }
    for c, _ in CATEGORIES:
        m[f"n_{c}"] = int((g.category == c).sum())
    return m


def summarize(df: pd.DataFrame, by: str = "instrument", period: str = "month",
              start: _dt.date | None = None, end: _dt.date | None = None) -> pd.DataFrame:
    """Metrics per (group, line, period) plus a 'total' row per (group, line)."""
    if by == "site":
        d = collapse_sites(df)
        key = "site"
    elif by == "instrument":
        d = df.copy()
        key = "instrument"
    else:
        raise ValueError("by must be 'instrument' or 'site'")
    d["period"] = period_label(d.night, period, start, end)
    rows = []
    for (k, line), g in d.groupby([key, "line"], sort=True):
        sites = ",".join(sorted(set(g.site.dropna()))) if by == "instrument" else ",".join(
            sorted(set(",".join(g.instruments).split(",")) - {""}))
        for p, gp in g.groupby("period", sort=True):
            rows.append({key: k, "line": line, "period": p, **_metrics(gp)})
        rows.append({key: k, "line": line, "period": "total",
                     ("sites" if by == "instrument" else "instruments"): sites, **_metrics(g)})
    out = pd.DataFrame(rows)
    first = [key, "line", "period"] + [c for c in ("sites", "instruments") if c in out.columns]
    return out[first + [c for c in out.columns if c not in first]]


# ---------------------------------------------------------------- markdown

def _fmt(v, kind="pct"):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "–"
    if kind == "pct":
        return f"{v:.0f}%"
    if kind == "hours":
        return f"{v:,.0f}"
    return f"{v:,}" if isinstance(v, (int, np.integer)) else str(v)


def summary_markdown(df: pd.DataFrame, summaries: dict[str, pd.DataFrame], start: _dt.date, end: _dt.date,
                     title: str, period: str, notes: list[str] | None = None) -> str:
    """Report-ready Markdown: headline table, category counts, per-period table, definitions."""
    L = [f"# {title}", "", f"Nights {start} to {end} (nominal local-evening dates). "
         f"Generated {_dt.date.today()} by `airglow.fpi_uptime`.", ""]
    for by, s in summaries.items():
        key = by
        tot = s[(s.period == "total") & (s.deployed_nights > 0)]   # e.g. excluded by the preset
        L += [f"## Summary by {by}", "",
              f"| {key.capitalize()} | Line | Deployed nights | Instrument uptime | Data availability | "
              "Usable nights | Hours good | Hours good+caution | Laser uptime | Clear sky |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for r in tot.itertuples():
            L.append(f"| {getattr(r, key)} | {r.line} | {r.deployed_nights} | {_fmt(r.uptime_pct)} | "
                     f"{_fmt(r.availability_pct)} | {_fmt(r.usable_pct)} | {_fmt(r.hours_wq0, 'hours')} | "
                     f"{_fmt(r.hours_wq01, 'hours')} | {_fmt(r.laser_uptime_pct)} | {_fmt(r.clear_pct)} |")
        cats = [c for c, _ in CATEGORIES if c not in EXCLUDED and tot[f"n_{c}"].sum() > 0]
        L += ["", f"### Night categories by {by} (deployed nights)", "",
              f"| {key.capitalize()} | Line | " + " | ".join(cats) + " |",
              "|---|---|" + "---:|" * len(cats)]
        for r in tot.itertuples():
            L.append(f"| {getattr(r, key)} | {r.line} | " + " | ".join(str(getattr(r, f'n_{c}')) for c in cats) + " |")
        per = s[(s.period != "total") & s.set_index([key, "line"]).index.isin(tot.set_index([key, "line"]).index)]
        if per.period.nunique() > 1:
            L += ["", f"### Instrument uptime / usable nights by {period} ({by})", ""]
            piv_u = per.pivot_table(index=[key, "line"], columns="period", values="uptime_pct")
            piv_g = per.pivot_table(index=[key, "line"], columns="period", values="usable_pct")
            cols = list(piv_u.columns)
            L += [f"| {key.capitalize()} | Line | " + " | ".join(cols) + " |", "|---|---|" + "---:|" * len(cols)]
            for idx in piv_u.index:
                cells = [f"{_fmt(piv_u.loc[idx, c])} / {_fmt(piv_g.loc[idx, c])}" for c in cols]
                L.append(f"| {idx[0]} | {idx[1]} | " + " | ".join(cells) + " |")
        L.append("")
    L += ["## Definitions", ""]
    L += [f"- **{label}**: {text}." for _, label, text in METRIC_DEFINITIONS]
    L += ["", "Night categories (first match wins):", ""]
    L += [f"- `{c}`: {text}" for c, text in CATEGORIES]
    if notes:
        L += ["", "## Notes", ""] + [f"- {n}" for n in notes]
    return "\n".join(L) + "\n"


def report_notes(df: pd.DataFrame) -> list[str]:
    """Caveats worth printing with the numbers."""
    dep = df[~df.category.isin(EXCLUDED)]
    notes = []
    unk = (dep.laser_status == "UNKNOWN").sum()
    if unk:
        notes.append(f"{unk} instrument-line-nights used the zenith reference; the laser images weren't checked, "
                     "so the cause (laser off, CCD, centre finding) is unknown and they count as laser failures.")
    npz_no_raw = (dep.npz_key.notna() & dep.raw_available.astype(bool)
                  & (pd.to_numeric(dep.n_raw_sky, errors="coerce").fillna(0) == 0)).sum()
    if npz_no_raw:
        notes.append(f"{npz_no_raw} nights have an npz but no raw sky images in the archive; they count as up.")
    unknown = (dep.category == "NO_DATA_OR_GAP").sum()
    if unknown:
        notes.append(f"{unknown} deployed nights have no npz and fall outside the raw archive's coverage; "
                     "they count as down in uptime.")
    if "flag_recon_match" in dep and (pd.to_numeric(dep.flag_recon_match, errors="coerce") < 0.99).any():
        n = int((pd.to_numeric(dep.flag_recon_match, errors="coerce") < 0.99).sum())
        notes.append(f"{n} nights' stored quality flags differ from today's flag logic (likely processed with older "
                     "thresholds); their categories use the stored flags.")
    return notes
