"""Incremental-mode tests: refresh region, merge and change detection. No network."""
import datetime as dt
import json

import pandas as pd
import pytest

from airglow.fpi_uptime.incremental import (diff_tables, merge_tables, refresh_region, write_atomic_parquet,
                                            write_state)

D = dt.date


def t(*rows):
    return pd.DataFrame([dict(instrument=i, line=l, night=n, category=c, npz_etag=e, deployed=True)
                         for i, l, n, c, e in rows])


OLD = t(("m12", "red", D(2026, 1, 1), "GOOD", "a"), ("m12", "red", D(2026, 1, 2), "GOOD", "b"),
        ("m12", "red", D(2026, 1, 3), "CLOUDY", "c"), ("m05", "red", D(2026, 1, 2), "GOOD", "x"))


def test_refresh_region():
    assert refresh_region(D(2026, 11, 23), D(2026, 12, 6), "window", OLD) == (D(2026, 11, 23), D(2026, 12, 6))
    assert refresh_region(D(2026, 11, 23), D(2026, 12, 6), "year", OLD) == (D(2026, 1, 1), D(2026, 12, 6))
    assert refresh_region(D(2026, 11, 23), D(2026, 12, 6), "all", OLD) == (D(2026, 1, 1), D(2026, 12, 6))
    assert refresh_region(D(2026, 11, 23), D(2026, 12, 6), "all", None) == (D(2026, 11, 23), D(2026, 12, 6))
    with pytest.raises(ValueError):
        refresh_region(D(2026, 1, 1), D(2026, 1, 2), "bogus", None)


def test_merge_replaces_region_for_run_instruments_only():
    new = t(("m12", "red", D(2026, 1, 2), "LASER_FAIL", "b2"), ("m12", "red", D(2026, 1, 3), "CLOUDY", "c"),
            ("m12", "red", D(2026, 1, 4), "GOOD", "d"))
    m = merge_tables(OLD, new, ["m12"], D(2026, 1, 2), D(2026, 1, 4))
    got = {(r.instrument, r.night.day): (r.category, r.npz_etag) for r in m.itertuples()}
    assert got == {("m12", 1): ("GOOD", "a"),            # outside the region: kept
                   ("m12", 2): ("LASER_FAIL", "b2"), ("m12", 3): ("CLOUDY", "c"), ("m12", 4): ("GOOD", "d"),
                   ("m05", 2): ("GOOD", "x")}            # not in this run: kept
    assert merge_tables(None, new, ["m12"], D(2026, 1, 2), D(2026, 1, 4)).shape[0] == 3


def test_merge_handles_datetime_nights_from_parquet(tmp_path):
    p = tmp_path / "n.parquet"
    write_atomic_parquet(OLD, p)
    old = pd.read_parquet(p)
    m = merge_tables(old, t(("m12", "red", D(2026, 1, 3), "GOOD", "c2")), ["m12"], D(2026, 1, 3), D(2026, 1, 3))
    assert len(m) == 4 and m.night.map(type).eq(dt.date).all()
    assert not list(tmp_path.glob(".*tmp*"))


def test_diff_reports_new_updated_removed():
    new = t(("m12", "red", D(2026, 1, 2), "LASER_FAIL", "b2"), ("m12", "red", D(2026, 1, 3), "CLOUDY", "c"),
            ("m12", "red", D(2026, 1, 4), "GOOD", "d"))
    c = diff_tables(OLD.iloc[:3].drop(index=0).reset_index(drop=True).pipe(
        lambda o: pd.concat([o, t(("m12", "red", D(2026, 1, 5), "GOOD", "e"))])), new, ["m12"],
        D(2026, 1, 2), D(2026, 1, 5))
    got = {r.night.day: (r.change, r.fields) for r in c.itertuples()}
    assert got == {2: ("updated", "category,npz_etag"), 4: ("new", ""), 5: ("removed", "")}
    assert c.set_index(c.night.map(lambda d: d.day)).loc[2, "old_category"] == "GOOD"


def test_diff_ignores_new_undeployed_nights_and_unchanged():
    new = t(("m12", "red", D(2026, 1, 9), "NOT_DEPLOYED", None))
    new["deployed"] = False
    assert diff_tables(None, new, ["m12"], D(2026, 1, 1), D(2026, 1, 9)).empty
    assert diff_tables(OLD, OLD, ["m12", "m05"], D(2026, 1, 1), D(2026, 1, 3)).empty


def test_state(tmp_path):
    write_state(tmp_path / "s.json", window=[D(2026, 1, 1), D(2026, 1, 2)], rows=3)
    assert json.loads((tmp_path / "s.json").read_text()) == {"window": ["2026-01-01", "2026-01-02"], "rows": 3}
