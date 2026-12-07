"""CLI: python -m airglow.fpi_uptime <command> ..."""
from __future__ import annotations

import argparse
import datetime as _dt
import sys
from pathlib import Path

import pandas as pd


def _date(s: str) -> _dt.date:
    return _dt.date.fromisoformat(s)


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--env", help=".env file with bucket settings (default: process environment)")
    p.add_argument("--presets", help="presets YAML (default: packaged presets.yaml)")
    p.add_argument("--results-prefix", help="override RESULTS_PATH (npz prefix in the bucket)")
    p.add_argument("--raw-prefix", help="override the raw FPI prefix (default fpi/)")
    sel = p.add_mutually_exclusive_group(required=True)
    sel.add_argument("--preset", help="named instrument list from the presets file")
    sel.add_argument("--instruments", help="comma-separated instrument names, e.g. minime05,minime12")
    sel.add_argument("--sites", help="comma-separated sites: every instrument fpiinfo places there, e.g. uao,car")
    p.add_argument("--start", type=_date, help="first night, YYYY-MM-DD (nominal local date)")
    p.add_argument("--end", type=_date, help="last night, YYYY-MM-DD (inclusive)")
    p.add_argument("--last-days", type=int, help="instead of --start/--end: the last N nights up to yesterday")


def _add_common_update(p: argparse.ArgumentParser) -> None:
    import os

    p.add_argument("--env", help=".env file with bucket settings (default: process environment)")
    p.add_argument("--presets", help="presets YAML (default: packaged presets.yaml)")
    p.add_argument("--results-prefix", help="override RESULTS_PATH (npz prefix in the bucket)")
    p.add_argument("--raw-prefix", help="override the raw FPI prefix (default fpi/)")
    sel = p.add_mutually_exclusive_group(required=True)
    sel.add_argument("--preset")
    sel.add_argument("--instruments")
    sel.add_argument("--sites")
    p.add_argument("--out", required=True, help="directory holding the maintained nights.parquet")
    p.add_argument("--last-days", type=int, default=14, help="nights always refreshed, ending at --end (default 14)")
    p.add_argument("--end", type=_date, help="last night (default yesterday)")
    p.add_argument("--recheck", choices=["window", "year", "all"], default="year",
                   help="also refresh earlier nights to catch reprocessed npz: 'year' (default) = back to 1 Jan "
                        "of the window's year, 'all' = whole stored table, 'window' = last N nights only")
    p.add_argument("--cache", default=os.path.expanduser("~/.cache/fpi_uptime"),
                   help="per-file metric cache (default ~/.cache/fpi_uptime)")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--no-raw", action="store_true", help="skip raw listing (npz only)")
    p.add_argument("--report-days", type=int, default=365,
                   help="summaries and uptime_latest.* cover this many nights ending at --end (default 365)")
    p.add_argument("--no-report", action="store_true", help="only update the table")
    p.add_argument("--period", choices=["month", "year", "range"], default="month")
    p.add_argument("--by", choices=["instrument", "site", "both"], default="both")
    p.add_argument("--scheme", choices=["two", "three"], default="three")
    p.add_argument("--title")


def _range(a) -> tuple[_dt.date, _dt.date]:
    if a.last_days:
        if a.start or a.end:
            raise SystemExit("--last-days cannot be combined with --start/--end")
        end = _dt.date.today() - _dt.timedelta(days=1)
        return end - _dt.timedelta(days=a.last_days - 1), end
    if not (a.start and a.end):
        raise SystemExit("give --start and --end, or --last-days")
    return a.start, a.end


def cmd_inventory(a) -> int:
    from .config import load_config
    from .inventory import build_inventory, raw_missing
    from .storage import ReadOnlyStore

    cfg = load_config(a.env, a.presets, results_prefix=a.results_prefix, raw_prefix=a.raw_prefix)
    start, end = _range(a)
    specs = cfg.instruments_for(a.preset, a.instruments.split(",") if a.instruments else None,
                                a.sites.split(",") if a.sites else None, start, end)
    print("instruments: " + ", ".join(
        s.name + (f"[{'/'.join(s.include_sites)}]" if s.include_sites else "")
        + (f"[-{'/'.join(s.exclude_sites)}]" if s.exclude_sites else "") for s in specs), file=sys.stderr)
    store = ReadOnlyStore(cfg.storage)
    s = cfg.storage
    print(f"bucket={s.bucket} endpoint={s.endpoint_url} results={s.results_prefix!r} raw={s.raw_prefix!r}",
          file=sys.stderr)
    inv = build_inventory(store, cfg.storage, specs, start, end, use_raw=not a.no_raw, tag_lines=cfg.tag_lines)
    df = inv.records
    print(f"{len(df)} records, {store.n_list_calls} LIST pages", file=sys.stderr)

    for (instr, site), cov in sorted(inv.raw_coverage.items()):
        print(f"raw coverage {instr}/{site}: from {cov or 'NONE'}")
    with pd.option_context("display.width", 250, "display.max_columns", 30, "display.max_rows", a.max_rows):
        show = df.copy()
        show["npz"] = show["npz_key"].notna()
        show["log"] = show["log_key"].notna()
        if a.max_rows:
            print(show[["instrument", "line", "night", "site", "deployed", "expected", "manual_wind_flag",
                        "raw_available", "n_raw_sky", "n_raw_sky_other_folder", "n_raw_laser", "raw_tags",
                        "raw_first_utc", "raw_last_utc", "npz_tags", "log"]].to_string(index=False, max_rows=a.max_rows))
        de = df[df.deployed & df.expected]
        rm = raw_missing(df)
        if len(de):
            g = de.groupby(["instrument", "site", "line"]).agg(
                nights=("night", "size"),
                raw=("n_raw_sky", lambda x: int((x.fillna(0) > 0).sum())),
                raw_unknown=("raw_available", lambda x: int((~x).sum())),
                npz=("npz_key", lambda x: int(x.notna().sum())),
                raw_no_npz=("npz_key", lambda x: int((x.isna() & (de.loc[x.index, "n_raw_sky"].fillna(0) > 0)).sum())),
                npz_no_raw=("npz_key", lambda x: int((x.notna() & (de.loc[x.index, "n_raw_sky"] == 0)).sum())),
                raw_other_folder=("n_raw_sky_other_folder", lambda x: int((x.fillna(0) > 0).sum())),
            )
            print("\nDeployed & expected nights:")
            print(g.to_string())
        print(f"\n{len(rm)} deployed instrument-line-nights with an npz but no raw sky images in the bucket")
        if len(inv.orphans):
            print(f"\n{len(inv.orphans)} instrument-nights with data at a site fpiinfo doesn't list for that night:")
            print(inv.orphans.groupby(["instrument", "site", "fpiinfo_site"], dropna=False)
                  .night.agg(["min", "max", "size"]).to_string())
    if a.out:
        out = Path(a.out)
        out.mkdir(parents=True, exist_ok=True)
        df.to_parquet(out / "inventory.parquet", index=False)
        df.to_csv(out / "inventory.csv", index=False)
        inv.orphans.to_csv(out / "orphans.csv", index=False)
        rm.to_csv(out / "raw_missing.csv", index=False)
        print(f"wrote {out}/inventory.parquet, inventory.csv, orphans.csv, raw_missing.csv", file=sys.stderr)
    return 0


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def build_table(a, cfg, start, end, log=_log, with_npz=True):
    """Inventory + npz metrics + classification for [start, end]. Returns (df, inventory, specs, store)."""
    from .classify import classify
    from .inventory import build_inventory
    from .npz_metrics import add_npz_metrics
    from .storage import ReadOnlyStore

    specs = cfg.instruments_for(a.preset, a.instruments.split(",") if a.instruments else None,
                                a.sites.split(",") if a.sites else None, start, end)
    store = ReadOnlyStore(cfg.storage)
    log(f"{len(specs)} instruments, {start} .. {end}")
    inv = build_inventory(store, cfg.storage, specs, start, end, use_raw=not a.no_raw, tag_lines=cfg.tag_lines)
    log(f"inventory: {len(inv.records)} records, {store.n_list_calls} LIST pages")
    df = inv.records
    if with_npz:
        df = add_npz_metrics(df, store, cfg.thresholds, cache_dir=a.cache, workers=a.workers, progress=log)
        log(f"npz metrics: {int(df.npz_key.notna().sum())} rows, {store.n_gets} downloads, "
            f"{int(df.npz_error.notna().sum())} unreadable")
        df = classify(df, cfg.thresholds, cfg.category_order)
    return df, inv, specs, store


def cmd_run(a) -> int:
    from .config import load_config
    from .inventory import raw_missing

    cfg = load_config(a.env, a.presets, results_prefix=a.results_prefix, raw_prefix=a.raw_prefix)
    start, end = _range(a)
    log = _log
    df, inv, _, _ = build_table(a, cfg, start, end, log, with_npz=not a.no_npz)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "nights.parquet", index=False)
    df.to_csv(out / "nights.csv", index=False)
    inv.orphans.to_csv(out / "orphans.csv", index=False)
    raw_missing(df).to_csv(out / "raw_missing.csv", index=False)
    log(f"wrote {out}/nights.parquet, nights.csv, orphans.csv, raw_missing.csv")
    if not a.no_npz:
        title = a.title or (f"FPI uptime: preset {a.preset}" if a.preset else "FPI uptime")
        write_summaries(df, out, a.period, a.by, start, end, title, log)
        write_plots(df, out, "site" if a.by in ("site", "both") else "instrument", a.scheme, start, end,
                    a.title, log)
    return 0


def write_plots(df, out: Path, by: str, scheme: str, start, end, title, log, show_gaps=True,
                show_deployment=False, html=True, name: str | None = None) -> None:
    from .plots import plot_timeline, plot_timeline_html

    base = out / (name or f"uptime_{start:%Y%m%d}_{end:%Y%m%d}")
    for p in plot_timeline(df, base, by=by, scheme=scheme, start=start, end=end,
                           title=title or f"FPI data availability, {start} to {end}",
                           show_gaps=show_gaps, show_deployment=show_deployment):
        log(f"wrote {p}")
    if html:
        try:
            p = plot_timeline_html(df, f"{base}.html", by=by, scheme=scheme, start=start, end=end,
                                   title=title or f"FPI data availability, {start} to {end}", show_gaps=show_gaps)
            log(f"wrote {p}")
        except ImportError:
            log("plotly not installed: skipped the interactive plot (pip install plotly)")


def cmd_update(a) -> int:
    """Incremental mode for a daily job: refresh recent nights and merge into OUT/nights.parquet."""
    import datetime as dt
    import os

    from .config import load_config
    from .incremental import diff_tables, merge_tables, refresh_region, write_atomic_parquet, write_state
    from .inventory import raw_missing

    t0 = dt.datetime.now(dt.timezone.utc)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    lock = out / ".update.lock"
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise SystemExit(f"{lock} exists: another update is running (delete it if a previous run crashed)")
    os.write(fd, f"{os.getpid()} {t0.isoformat()}\n".encode())
    os.close(fd)
    try:
        cfg = load_config(a.env, a.presets, results_prefix=a.results_prefix, raw_prefix=a.raw_prefix)
        end = a.end or (dt.date.today() - dt.timedelta(days=1))
        w_start = end - dt.timedelta(days=a.last_days - 1)
        table = out / "nights.parquet"
        old = pd.read_parquet(table) if table.exists() else None
        r_start, r_end = refresh_region(w_start, end, a.recheck, old)
        _log(f"window {w_start} .. {end}; refreshing {r_start} .. {r_end} (recheck={a.recheck}); "
             f"stored table: {'none' if old is None else f'{len(old)} rows'}")
        new, inv, specs, store = build_table(a, cfg, r_start, r_end)
        names = [s.name for s in specs]
        changes = diff_tables(old, new, names, r_start, r_end)
        merged = merge_tables(old, new, names, r_start, r_end)
        write_atomic_parquet(merged, table)
        merged.to_csv(out / "nights.csv", index=False)
        changes.to_csv(out / "changes.csv", index=False)
        raw_missing(merged).to_csv(out / "raw_missing.csv", index=False)
        counts = changes.change.value_counts().to_dict() if len(changes) else {}
        _log(f"wrote {table}: {len(merged)} rows; changes: {counts or 'none'}")
        if len(changes):
            with pd.option_context("display.width", 200, "display.max_rows", 40):
                _log(changes.to_string(index=False, max_rows=40))

        rep_end = end
        rep_start = end - dt.timedelta(days=a.report_days - 1)
        n = pd.to_datetime(merged.night).dt.date
        rep_start = max(rep_start, n[merged.instrument.isin(names)].min())   # don't plot nights never fetched
        rep = merged[(n >= rep_start) & (n <= rep_end) & merged.instrument.isin(names)]
        title = a.title or (f"FPI uptime: preset {a.preset}" if a.preset else "FPI uptime")
        title = f"{title}, last {a.report_days} nights to {rep_end}"
        if not a.no_report and len(rep):
            write_summaries(rep, out, a.period, a.by, rep_start, rep_end, title, _log)
            write_plots(rep, out, "site" if a.by in ("site", "both") else "instrument", a.scheme, rep_start,
                        rep_end, title, _log, name="uptime_latest")
        write_state(out / "state.json", updated_utc=t0.isoformat(timespec="seconds"),
                    seconds=round((dt.datetime.now(dt.timezone.utc) - t0).total_seconds(), 1),
                    instruments=names, window=[w_start, end], refreshed=[r_start, r_end], recheck=a.recheck,
                    rows=len(merged), changes=counts, list_pages=store.n_list_calls, downloads=store.n_gets,
                    report=[rep_start, rep_end])
        _log(f"wrote {out / 'state.json'}")
    finally:
        lock.unlink(missing_ok=True)
    return 0


def cmd_plot(a) -> int:
    from .classify import classify
    from .config import load_config

    cfg = load_config(None, a.presets)
    df = pd.read_parquet(a.nights)
    if a.reclassify or "category" not in df.columns:
        df = classify(df, cfg.thresholds, cfg.category_order)
    start = a.start or pd.to_datetime(df.night).min().date()
    end = a.end or pd.to_datetime(df.night).max().date()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    write_plots(df, out, a.by, a.scheme, start, end, a.title, lambda m: print(m, file=sys.stderr),
                not a.hide_gaps, a.show_deployment, not a.no_html)
    return 0


def write_summaries(df, out: Path, period: str, by: str, start, end, title: str, log) -> None:
    from .aggregate import report_notes, summarize, summary_markdown

    bys = ["instrument", "site"] if by == "both" else [by]
    sums = {}
    for b in bys:
        sums[b] = summarize(df, b, period, start, end)
        name = f"summary_{period}.csv" if len(bys) == 1 else f"summary_{period}_by_{b}.csv"
        sums[b].to_csv(out / name, index=False)
        log(f"wrote {out}/{name}")
    (out / "summary.md").write_text(summary_markdown(df, sums, start, end, title, period, report_notes(df)))
    log(f"wrote {out}/summary.md")


def cmd_summarize(a) -> int:
    from .classify import classify
    from .config import load_config

    cfg = load_config(None, a.presets)
    df = pd.read_parquet(a.nights)
    if a.reclassify or "category" not in df.columns:
        df = classify(df, cfg.thresholds, cfg.category_order)
    start = a.start or pd.to_datetime(df.night).min().date()
    end = a.end or pd.to_datetime(df.night).max().date()
    df = df[(pd.to_datetime(df.night).dt.date >= start) & (pd.to_datetime(df.night).dt.date <= end)]
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    write_summaries(df, out, a.period, a.by, start, end, a.title or "FPI uptime",
                    lambda m: print(m, file=sys.stderr))
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m airglow.fpi_uptime", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("inventory", help="tier 1 only: deployment calendar + bucket listing (no downloads)")
    _add_common(p)
    p.add_argument("--no-raw", action="store_true", help="skip raw listing (npz only)")
    p.add_argument("--out", help="write inventory.parquet/.csv and orphans.csv here")
    p.add_argument("--max-rows", type=int, default=80)
    p.set_defaults(func=cmd_inventory)

    p = sub.add_parser("run", help="build the per-night table (inventory + npz metrics)")
    _add_common(p)
    p.add_argument("--out", required=True, help="output directory")
    p.add_argument("--cache", help="cache directory for per-file metrics (keyed by key + ETag)")
    p.add_argument("--workers", type=int, default=8, help="parallel downloads")
    p.add_argument("--no-raw", action="store_true", help="skip raw listing (npz only)")
    p.add_argument("--no-npz", action="store_true", help="skip npz downloads (tier 1 only)")
    p.add_argument("--period", choices=["month", "year", "range"], default="month")
    p.add_argument("--by", choices=["instrument", "site", "both"], default="both")
    p.add_argument("--title", help="title for summary.md and the plot")
    p.add_argument("--scheme", choices=["two", "three"], default="three",
                   help="plot colours: two = green/yellow (instrument issue); "
                        "three = green/yellow (cloudy)/red (instrument issue)")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("update", help="incremental mode: refresh recent nights and merge into OUT/nights.parquet")
    _add_common_update(p)
    p.set_defaults(func=cmd_update)

    p = sub.add_parser("plot", help="availability timeline from an existing nights.parquet (no bucket access)")
    p.add_argument("--nights", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--presets", help="presets YAML (thresholds, category order)")
    p.add_argument("--by", choices=["site", "instrument"], default="site")
    p.add_argument("--scheme", choices=["two", "three"], default="three")
    p.add_argument("--start", type=_date)
    p.add_argument("--end", type=_date)
    p.add_argument("--title")
    p.add_argument("--hide-gaps", action="store_true", help="leave unprocessed raw nights blank instead of grey")
    p.add_argument("--no-html", action="store_true", help="skip the interactive Plotly HTML")
    p.add_argument("--show-deployment", action="store_true", help="light background over deployed periods")
    p.add_argument("--reclassify", action="store_true")
    p.set_defaults(func=cmd_plot)

    p = sub.add_parser("summarize", help="summaries from an existing nights.parquet (no bucket access)")
    p.add_argument("--nights", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--presets", help="presets YAML (thresholds, category order)")
    p.add_argument("--period", choices=["month", "year", "range"], default="month")
    p.add_argument("--by", choices=["instrument", "site", "both"], default="both")
    p.add_argument("--start", type=_date)
    p.add_argument("--end", type=_date)
    p.add_argument("--title")
    p.add_argument("--reclassify", action="store_true", help="recompute categories with current thresholds")
    p.set_defaults(func=cmd_summarize)
    a = ap.parse_args(argv)
    return a.func(a)


if __name__ == "__main__":
    sys.exit(main())
