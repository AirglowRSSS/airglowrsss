"""Incremental mode: keep one nights.parquet up to date with daily runs.

Each update rebuilds a *refresh region* of nights and merges it into the stored
table:

- the last N nights are always refreshed (late uploads, reprocessing);
- by default the refresh region extends back to 1 January of the window's first
  year. Listing is done per year prefix anyway, and npz metrics come from the
  key + ETag cache, so only new or overwritten npz files are downloaded. That is
  how a reprocessed night earlier in the year gets picked up;
- ``recheck='all'`` refreshes every night in the stored table (lists every year);
- ``recheck='window'`` refreshes only the last N nights.

Rows outside the refresh region, or for instruments not in this run, are kept
as stored. ``diff_tables`` reports what changed, so a daily job can log or
alert on it.
"""
from __future__ import annotations

import datetime as _dt
import json
import os
from pathlib import Path

import pandas as pd

KEY = ["instrument", "line", "night"]
# columns whose change makes a night count as 'updated'
WATCH = ["category", "laser_status", "npz_key", "npz_etag", "n_raw_sky", "n_raw_laser", "site", "deployed",
         "expected"]


def _nights(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s).dt.date


def refresh_region(window_start: _dt.date, window_end: _dt.date, recheck: str,
                   old: pd.DataFrame | None) -> tuple[_dt.date, _dt.date]:
    if recheck == "window":
        return window_start, window_end
    if recheck == "year":
        return _dt.date(window_start.year, 1, 1), window_end
    if recheck == "all":
        if old is not None and len(old):
            return min(_nights(old.night).min(), window_start), window_end
        return window_start, window_end
    raise ValueError(f"recheck must be window, year or all, not {recheck!r}")


def merge_tables(old: pd.DataFrame | None, new: pd.DataFrame, instruments: list[str],
                 start: _dt.date, end: _dt.date) -> pd.DataFrame:
    """Replace old rows for ``instruments`` in [start, end] by ``new``; keep the rest."""
    if old is None or old.empty:
        merged = new.copy()
    else:
        n = _nights(old.night)
        replaced = old.instrument.isin(instruments) & (n >= start) & (n <= end)
        keep = old[~replaced]
        merged = pd.concat([keep, new], ignore_index=True) if len(keep) else new.copy()
    merged["night"] = _nights(merged.night)
    return merged.sort_values(KEY, kind="stable").reset_index(drop=True)


def _same(a, b) -> bool:
    if pd.isna(a) and pd.isna(b):
        return True
    if pd.isna(a) or pd.isna(b):
        return False
    try:
        return float(a) == float(b)
    except (TypeError, ValueError):
        return str(a) == str(b)


def diff_tables(old: pd.DataFrame | None, new: pd.DataFrame, instruments: list[str],
                start: _dt.date, end: _dt.date) -> pd.DataFrame:
    """Nights in the refresh region that are new, updated or removed, with old/new values."""
    cols = KEY + ["change", "fields", "old_category", "new_category", "old_laser_status", "new_laser_status"]
    n_new = new.assign(night=_nights(new.night)).set_index(KEY)
    if old is None or old.empty:
        o = pd.DataFrame(columns=n_new.columns, index=n_new.index[:0])
    else:
        oo = old.assign(night=_nights(old.night))
        oo = oo[oo.instrument.isin(instruments) & (oo.night >= start) & (oo.night <= end)]
        o = oo.set_index(KEY)
    rows = []
    for k in n_new.index.union(o.index):
        a = o.loc[k] if k in o.index else None
        b = n_new.loc[k] if k in n_new.index else None
        if a is None:
            if b.get("deployed") is False or b.get("category") in ("NOT_DEPLOYED",):
                continue   # a new undeployed night isn't news
            change, fields = "new", ""
        elif b is None:
            change, fields = "removed", ""
        else:
            diff = [c for c in WATCH if (c in a.index or c in b.index) and not _same(a.get(c), b.get(c))]
            if not diff:
                continue
            change, fields = "updated", ",".join(diff)
        rows.append(dict(zip(KEY, k), change=change, fields=fields,
                         old_category=None if a is None else a.get("category"),
                         new_category=None if b is None else b.get("category"),
                         old_laser_status=None if a is None else a.get("laser_status"),
                         new_laser_status=None if b is None else b.get("laser_status")))
    return pd.DataFrame(rows, columns=cols)


def write_atomic_parquet(df: pd.DataFrame, path: Path) -> None:
    """Write next to the target and rename, so a reader never sees a half-written file."""
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def write_atomic_text(text: str, path: Path) -> None:
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    tmp.write_text(text)
    os.replace(tmp, path)


def write_state(path: Path, **info) -> None:
    def enc(v):
        if isinstance(v, (_dt.date, _dt.datetime)):
            return str(v)
        return v.item() if hasattr(v, "item") else str(v)
    write_atomic_text(json.dumps(info, indent=2, default=enc) + "\n", path)
