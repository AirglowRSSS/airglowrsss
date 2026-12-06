"""Tier-1 tests: filename matching, result-name parsing, calendar, inventory. No network."""
import datetime as dt

import pandas as pd
import pytest

from airglow.fpi_uptime.config import (InstrumentSpec, StorageSettings, load_config, load_presets,
                                       specs_for_sites)
from airglow.fpi_uptime.inventory import (build_inventory, deployment_calendar, filename_time,
                                          image_time_utc, matches_tag, night_of, parse_result_name,
                                          raw_missing, site_clock)
from airglow.fpi_uptime.storage import MemoryStore, ObjectInfo

D = dt.date
TS = dt.datetime(2025, 7, 1, tzinfo=dt.timezone.utc)


@pytest.mark.parametrize("name,tag,ok", [
    ("UAO_XR_20221129_121336.hdf5", "XR", True),
    ("UAO_XR_20221129_121336.hdf5", "X", False),     # X must not match XR
    ("UAO_XG_20221129_121336.hdf5", "X", False),
    ("UAO_X_20091103_210000_001.img", "X", True),
    ("UAO_X_20091103_210000_001.img", "XR", False),
    ("X20091103001.img", "X", True),
    ("XR20091103001.img", "X", False),               # X[0-9]* needs a digit after X
    ("L20091103001.img", "L", True),
    ("UAO_L_20221129_074314.hdf5", "L", True),
    ("UAO_L_20221129_074314.hdf5", "XR", False),
    ("CVO_B_20220209_190000_001.img", "L", False),
    ("UAO_XR_20221129_121336.txt", "XR", False),
    (".UAO_L_20221129_074314.hdf5", "L", False),     # glob '*' skips dotfiles
    ("uao_l_20221129_074314.hdf5", "L", False),      # case-sensitive like glob on Linux
])
def test_matches_tag(name, tag, ok):
    assert matches_tag(name, tag) is ok


def test_filename_time():
    assert filename_time("UAO_XR_20221129_121336.hdf5") == dt.datetime(2022, 11, 29, 12, 13, 36)
    assert filename_time("CVO_X_20220209_190012_003.img") == dt.datetime(2022, 2, 9, 19, 0, 12)
    assert filename_time("X20091103001.img") is None


def test_image_time_utc_and_night():
    uao = site_clock("uao")       # US/Central, lon -88.159
    # .img names are UT (header LocalTime = name - 5 h at UAO in June)
    t = image_time_utc("UAO_X_20190602_015514_001.img", uao)
    assert t == dt.datetime(2019, 6, 2, 1, 55, 14, tzinfo=dt.timezone.utc)
    assert night_of(t, uao) == D(2019, 6, 1)
    # .hdf5 names are site-local
    t = image_time_utc("UAO_XR_20250106_063226.hdf5", uao)
    assert t == dt.datetime(2025, 1, 6, 12, 32, 26, tzinfo=dt.timezone.utc)
    assert night_of(t, uao) == D(2025, 1, 5)
    # boundary is solar noon: 11:00 local solar belongs to the previous night
    blo = site_clock("blo")
    assert night_of(dt.datetime(2025, 6, 2, 18, 0, tzinfo=dt.timezone.utc), blo) == D(2025, 6, 1)
    assert night_of(dt.datetime(2025, 6, 2, 20, 0, tzinfo=dt.timezone.utc), blo) == D(2025, 6, 2)
    assert image_time_utc("X20091103001.img", uao) is None


def test_folder_named_by_ut_date_is_reassigned():
    """DASI .img uploads named folders by UT date: folder 20220701 holds the night of 06-30."""
    settings = StorageSettings(endpoint_url="x", bucket="b")
    base = "fpi/minime12/blo/2022/"
    keys = [base + "20220701/BLO_L_20220701_040230_001.img",      # 06-30 22:02 MDT
            base + "20220701/BLO_X_20220701_104900_093.img",      # 07-01 04:49 MDT
            base + "20220701/BLO_XG_20220701_074812_069.img",
            "results/2022/minime12_blo_20220630.npz"]
    inv = build_inventory(MemoryStore(_obj(k) for k in keys), settings, [InstrumentSpec("minime12")],
                          D(2022, 6, 30), D(2022, 7, 1))
    df = inv.records.set_index(["line", "night"])
    r = df.loc[("red", D(2022, 6, 30))]
    assert r.n_raw_sky == 1 and r.n_raw_laser == 1 and r.npz_key is not None
    assert r.n_raw_sky_other_folder == 1 and not r.raw_folder
    r = df.loc[("red", D(2022, 7, 1))]
    assert r.n_raw_sky == 0 and r.raw_folder              # folder exists but holds the previous night
    assert raw_missing(inv.records).empty


def test_parse_result_name():
    r = parse_result_name("minime12_blo_20250601_xr.npz")
    assert (r.instrument, r.site, r.night, r.tag, r.ext) == ("minime12", "blo", D(2025, 6, 1), "XR", "npz")
    r = parse_result_name("minime05_uao_20190601.npz")
    assert r.tag == "X"                               # no suffix means tag X
    assert parse_result_name("minime12_blo_20250601_xg.log").ext == "log"
    assert parse_result_name(".nfs9567d7e38e955eee0000000e") is None
    assert parse_result_name("minime12_blo_20251399_xr.npz") is None


def test_calendar_uses_fpiinfo_and_exclude_sites():
    # minime12: uao 2021-04-05..07-07 (inclusive stop), blo from 2021-08-16
    cal = {c.night: c for c in deployment_calendar(InstrumentSpec("minime12"), D(2021, 7, 7), D(2021, 8, 16))}
    assert cal[D(2021, 7, 7)].fpiinfo_site == "uao" and cal[D(2021, 7, 7)].deployed
    assert cal[D(2021, 7, 8)].fpiinfo_site is None and not cal[D(2021, 7, 8)].deployed
    assert cal[D(2021, 8, 16)].fpiinfo_site == "blo"
    cal = {c.night: c for c in deployment_calendar(InstrumentSpec("minime12", exclude_sites=("uao",)),
                                                    D(2021, 6, 30), D(2021, 6, 30))}
    assert cal[D(2021, 6, 30)].fpiinfo_site == "uao" and not cal[D(2021, 6, 30)].deployed


def test_expected_tags_evaluated_per_night():
    # fpiinfo override: minime01 was ['X'] before 2025-10-01
    cal = {c.night: c for c in deployment_calendar(InstrumentSpec("minime01"), D(2025, 9, 30), D(2025, 10, 1))}
    assert cal[D(2025, 9, 30)].expected_tags == ("X",)
    assert cal[D(2025, 10, 1)].expected_tags != ("X",)


def test_instrument_window_clip():
    s = InstrumentSpec("x", start=D(2024, 1, 1), end=D(2024, 12, 31))
    assert not s.allows("abc", D(2023, 12, 31)) and s.allows("abc", D(2024, 6, 1))
    assert not s.allows(None, D(2024, 6, 1))
    assert not InstrumentSpec("x", include_sites=("blo",)).allows("uao", D(2024, 6, 1))


def _obj(key):
    return ObjectInfo(key, 100, "e-" + key[-12:], TS)


def _store():
    keys = []
    raw = "fpi/minime12/blo/2025/"
    keys += [raw + "20250601/" + n for n in (
        "BLO_L_20250601_215014.hdf5", "BLO_L_20250602_010000.hdf5",
        "BLO_XR_20250601_215232.hdf5", "BLO_XR_20250602_050332.hdf5",
        "BLO_XG_20250601_215350.hdf5", "BLO_B_20250601_214417.hdf5")]
    keys += [raw + "20250602/BLO_L_20250602_220000.hdf5"]           # laser only, no sky
    keys += ["fpi/minime12/blo/2021/20210817/BLO_L_20210817_220000.hdf5"]  # earliest raw night
    keys += ["fpi/minime12/uao/2025/20250603/UAO_XR_20250603_220000.hdf5"]  # site fpiinfo doesn't know
    res = "results/2025/"
    keys += [res + n for n in (
        "minime12_blo_20250601_xr.npz", "minime12_blo_20250601_xg.npz", "minime12_blo_20250601_xr.log",
        "minime12_blo_20250601.log", "minime12_blo_20250604_xr.npz", "minime10_cvo_20250601_xr.npz")]
    return MemoryStore(_obj(k) for k in keys)


def test_build_inventory_skeleton():
    settings = StorageSettings(endpoint_url="x", bucket="b")
    inv = build_inventory(_store(), settings, [InstrumentSpec("minime12")], D(2025, 6, 1), D(2025, 6, 4))
    df = inv.records.set_index(["line", "night"])
    assert set(inv.records.line) == {"green", "red"}
    r = df.loc[("red", D(2025, 6, 1))]
    assert r.site == "blo" and r.deployed and r.expected and r.raw_available and r.raw_folder
    assert r.n_raw_sky == 2 and r.n_raw_laser == 2 and r.n_raw_files == 6 and r.raw_tags == "XR"
    # hdf5 names are site-local (US/Mountain, MDT = UTC-6)
    assert r.raw_first_utc == dt.datetime(2025, 6, 2, 3, 52, 32, tzinfo=dt.timezone.utc)
    assert r.raw_last_utc == dt.datetime(2025, 6, 2, 11, 3, 32, tzinfo=dt.timezone.utc)
    assert r.n_raw_sky_other_folder == 0
    assert r.tag == "XR" and r.npz_key == "results/2025/minime12_blo_20250601_xr.npz"
    assert r.log_key.endswith("_xr.log")
    assert df.loc[("green", D(2025, 6, 1))].n_raw_sky == 1
    # laser count is shared across lines; no sky files that night
    g = df.loc[("green", D(2025, 6, 2))]
    assert g.n_raw_laser == 1 and g.n_raw_sky == 0
    # npz without a raw folder is kept, and listed by raw_missing (raw archive has gaps)
    r = df.loc[("red", D(2025, 6, 4))]
    assert r.npz_key is not None and r.n_raw_sky == 0 and not r.raw_folder
    rm = raw_missing(inv.records)
    assert list(zip(rm.line, rm.night)) == [("red", D(2025, 6, 4))]
    assert inv.raw_coverage[("minime12", "blo")] == D(2021, 8, 16)
    # the uao raw night is an orphan with its file counts; the minime10 npz does not leak in
    assert list(inv.orphans.site) == ["uao"]
    o = inv.orphans.iloc[0]
    assert o.night == D(2025, 6, 3) and o.fpiinfo_site == "blo" and o.raw_counts == "XR:1"
    assert not inv.records.npz_key.fillna("").str.contains("minime10").any()


def test_x_and_xr_are_both_red():
    """minime05 recorded 'X' before its filter wheel; fpiinfo now expects ['XR']."""
    settings = StorageSettings(endpoint_url="x", bucket="b")
    keys = ["fpi/minime05/uao/2019/20190601/UAO_X_20190601_220000_001.img",
            "fpi/minime05/uao/2019/20190601/UAO_X_20190601_230000_002.img",
            "fpi/minime05/uao/2019/20190601/UAO_L_20190601_215000_001.img",
            "results/2019/minime05_uao_20190601.npz",
            # a transition night with both an X and an XR npz
            "fpi/minime05/uao/2019/20190602/UAO_XR_20190602_220000.hdf5",
            "results/2019/minime05_uao_20190602.npz",
            "results/2019/minime05_uao_20190602_xr.npz"]
    inv = build_inventory(MemoryStore(_obj(k) for k in keys), settings, [InstrumentSpec("minime05")],
                          D(2019, 6, 1), D(2019, 6, 2))
    df = inv.records.set_index("night")
    assert list(inv.records.line.unique()) == ["red"]
    r = df.loc[D(2019, 6, 1)]
    assert r.expected and r.n_raw_sky == 2 and r.raw_tags == "X" and r.tag == "X"
    assert r.npz_key == "results/2019/minime05_uao_20190601.npz"
    r = df.loc[D(2019, 6, 2)]
    assert r.npz_tags == "X,XR" and r.tag == "XR"          # prefers the tag fpiinfo expects


def test_raw_before_coverage_is_unknown():
    settings = StorageSettings(endpoint_url="x", bucket="b")
    inv = build_inventory(_store(), settings, [InstrumentSpec("minime12")], D(2021, 8, 15), D(2021, 8, 17))
    df = inv.records.set_index(["line", "night"])
    assert not df.loc[("red", D(2021, 8, 15))].raw_available
    assert pd.isna(df.loc[("red", D(2021, 8, 15))].n_raw_sky)
    assert df.loc[("red", D(2021, 8, 16))].raw_available     # first folder may hold the evening before
    assert df.loc[("red", D(2021, 8, 17))].raw_available
    # a year with no raw year folder at all is unknown too (whole-year archive gaps)
    inv = build_inventory(_store(), settings, [InstrumentSpec("minime12")], D(2023, 3, 1), D(2023, 3, 1))
    assert not inv.records.raw_available.any()


def test_specs_for_sites():
    specs = {s.name: s for s in specs_for_sites(["uao"], D(2021, 5, 1), D(2021, 5, 31))}
    assert {"minime05", "minime10", "minime11", "minime12"} <= set(specs)
    assert specs["minime12"].include_sites == ("uao",)
    assert "minime13" not in specs                     # at uao only from 2026
    specs = {s.name for s in specs_for_sites(["uao"], D(2026, 5, 1), D(2026, 5, 31))}
    assert {"minime05", "minime13"} <= specs and "minime12" not in specs


def test_presets_and_env(tmp_path, monkeypatch):
    presets, _, _ = load_presets()
    names = [m["name"] for m in presets["mango-fpi"]["instruments"]]
    assert names == ["minime05", "minime10", "minime11", "minime12", "minime13"]
    for k in ("AWS_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL", "RESULTS_PATH", "AWS_RESULTS_PREFIX",
              "AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY", "DEST_BUCKET"):
        monkeypatch.delenv(k, raising=False)
    env = tmp_path / ".env"
    env.write_text('AWS_ACCESS_KEY="k1"\nAWS_S3_ENDPOINT_URL=https://e.example\nRESULTS_PATH="results"\n')
    cfg = load_config(env)
    assert cfg.storage.endpoint_url == "https://e.example" and cfg.storage.access_key == "k1"
    assert cfg.storage.results_prefix == "results/" and cfg.storage.raw_prefix == "fpi/"
    assert "k1" not in repr(cfg.storage)
    specs = cfg.instruments_for("mango-fpi")
    assert specs[-1].name == "minime13" and specs[-1].exclude_sites == ("uao",)
