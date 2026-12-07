"""Tier-2 tests on synthetic npz files. No network."""
import datetime as dt
import io
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from airglow.fpi_uptime.config import DEFAULT_THRESHOLDS as TH
from airglow.fpi_uptime.npz_metrics import add_npz_metrics, flag_context, load_npz, npz_metrics
from airglow.fpi_uptime.storage import MemoryStore, ObjectInfo

MT = ZoneInfo("US/Mountain")


def fake_results(n=20, reference="laser", clouds=None, wq=None, laser_I=None, zen_wind=None, ccd=-70):
    t0 = dt.datetime(2025, 6, 1, 22, 0, tzinfo=MT)
    times = np.array([t0 + dt.timedelta(minutes=15 * i) for i in range(n)], dtype=object)
    direction = ["Zenith" if i % 2 == 0 else "North" for i in range(n)]
    los = np.zeros(n)
    if zen_wind is not None:
        zi = [i for i, d in enumerate(direction) if d == "Zenith"]
        los[zi] = np.linspace(zen_wind[0], zen_wind[1], len(zi))
    lasI = np.full(10, 1000.0) if laser_I is None else np.asarray(laser_I, float)
    return {
        "sky_times": times, "direction": direction, "LOSwind": los,
        "skyI": np.full(n, 4.0), "skyB": np.zeros(n), "T": np.full(n, 900.0),
        "sigma_T": np.full(n, 10.0), "sigma_fit_LOSwind": np.full(n, 5.0),
        "sky_ccd_temperature": np.full(n, ccd),
        "wind_quality_flag": np.zeros(n) if wq is None else np.asarray(wq, float),
        "temp_quality_flag": np.zeros(n),
        "Clouds": {"mean": np.full(n, -40.0) if clouds is None else np.asarray(clouds, float),
                   "max": np.full(n, np.nan), "min": np.full(n, np.nan)},
        "reference": reference, "lam0": 6.3e-07,
        "laser_times": np.array([t0 + dt.timedelta(minutes=30 * i) for i in range(lasI.size)], dtype=object),
        "laser_value": {"I": lasI}, "laser_stderr": {"I": np.ones(lasI.size)},
        "laser_chisqr": np.full(lasI.size, 2.0),
    }


def to_npz_bytes(r, site="blo", instrument="minime12"):
    buf = io.BytesIO()
    np.savez(buf, FPI_Results=np.array([r], dtype=object), site=np.array([site], dtype=object),
             instrument=np.array([instrument], dtype=object))
    return buf.getvalue()


def test_load_roundtrip():
    r, site, instr = load_npz(to_npz_bytes(fake_results()))
    assert site == "blo" and instr == "minime12" and r["reference"] == "laser"


def test_good_night():
    m = npz_metrics(fake_results(), TH, "blo", "minime12")
    assert m["n_samples"] == 20 and m["n_zenith_samples"] == 10
    assert m["frac_wq0"] == 1.0 and m["frac_wq2"] == 0.0
    assert m["hours_span"] == pytest.approx(19 * 0.25)
    assert m["hours_obs"] == pytest.approx(20 * 0.25)          # last sample gets the median gap
    assert m["hours_wq0"] == pytest.approx(m["hours_obs"])
    assert m["sky_first_utc"] == dt.datetime(2025, 6, 2, 4, 0, tzinfo=dt.timezone.utc)
    assert m["cloud_sensor_ok"] and m["cloud_frac_cloudy"] == 0.0
    assert m["n_laser_used"] == 10 and m["laser_I_median"] == 1000.0
    assert not m["laser_dev_flag"] and not m["wind_drift_flag"] and not m["laser_drift_flag"]
    assert m["npz_lam0_nm"] == pytest.approx(630.0)


def test_quality_fractions_and_hours():
    wq = [0] * 10 + [1] * 5 + [2] * 5
    m = npz_metrics(fake_results(wq=wq), TH)
    assert (m["frac_wq0"], m["frac_wq1"], m["frac_wq2"]) == (0.5, 0.25, 0.25)
    assert m["hours_wq0"] == pytest.approx(10 * 0.25)
    assert m["hours_wq01"] == pytest.approx(15 * 0.25)


def test_gap_does_not_count_as_observing_time():
    r = fake_results(n=4)
    r["sky_times"][3] = r["sky_times"][2] + dt.timedelta(hours=5)   # long outage
    m = npz_metrics(r, TH)
    assert m["hours_span"] == pytest.approx(5.5)
    assert m["hours_obs"] == pytest.approx(0.25 + 0.25 + 0.75 + 0.25)  # 5 h gap capped at 3x median


def test_clouds():
    c = [-40.0] * 10 + [-15.0] * 5 + [-5.0] * 5
    m = npz_metrics(fake_results(clouds=c), TH)
    assert m["cloud_frac_some"] == 0.5 and m["cloud_frac_cloudy"] == 0.25
    m = npz_metrics(fake_results(clouds=[np.nan] * 20), TH)
    assert m["cloud_sensor_ok"] is False and m["cloud_frac_cloudy"] is None   # no sensor != clear


def test_laser_drift_needs_both_criteria():
    drifting_I = [1000.0] * 6 + [700.0] * 4            # 4 images > 20% off the median
    m = npz_metrics(fake_results(laser_I=drifting_I), TH)
    assert m["laser_dev_flag"] and m["n_laser_I_dev"] == 4 and not m["wind_drift_flag"]
    assert not m["laser_drift_flag"]
    m = npz_metrics(fake_results(laser_I=drifting_I, zen_wind=(0, 60)), TH)
    assert m["wind_drift_flag"] and m["wind_drift_ms"] > 30 and m["laser_drift_flag"]
    # exactly 2 deviating images is not enough (pipeline: count > 2)
    m = npz_metrics(fake_results(laser_I=[1000.0] * 8 + [700.0] * 2, zen_wind=(0, 60)), TH)
    assert not m["laser_dev_flag"] and not m["laser_drift_flag"]


def test_zenith_reference_never_drifts():
    m = npz_metrics(fake_results(reference="zenith", laser_I=[1000.0] * 6 + [700.0] * 4, zen_wind=(0, 60)), TH)
    assert m["reference"] == "zenith" and m["wind_drift_flag"] and not m["laser_drift_flag"]


def test_warm_ccd():
    m = npz_metrics(fake_results(ccd=-50), TH)
    assert m["frac_ccd_warm"] == 1.0 and m["median_sky_ccd_temp"] == -50


def test_add_npz_metrics_with_cache(tmp_path):
    ts = dt.datetime(2025, 7, 1, tzinfo=dt.timezone.utc)
    good, bad = "results/2025/a_blo_20250601_xr.npz", "results/2025/a_blo_20250602_xr.npz"
    store = MemoryStore([ObjectInfo(good, 1, "e1", ts), ObjectInfo(bad, 1, "e2", ts)],
                        {good: to_npz_bytes(fake_results()), bad: b"not an npz"})
    rec = pd.DataFrame({"night": [dt.date(2025, 6, d) for d in (1, 2, 3)], "instrument": "minime12", "tag": "XR",
                        "npz_key": [good, bad, None], "npz_etag": ["e1", "e2", None]})
    out = add_npz_metrics(rec, store, TH, cache_dir=tmp_path, workers=2)
    assert [d.day for d in out.night] == [1, 2, 3]
    assert out.loc[0, "n_samples"] == 20 and pd.isna(out.loc[0, "npz_error"])
    assert out.loc[1, "npz_error"] and pd.isna(out.loc[2, "reference"])
    assert store.n_gets == 2
    out2 = add_npz_metrics(rec, store, TH, cache_dir=tmp_path)
    assert store.n_gets == 2                                   # all from cache
    assert out2.loc[0, "sky_first_utc"] == out.loc[0, "sky_first_utc"]
    rec.loc[0, "npz_etag"] = "e1-reprocessed"                  # reprocessing changes the ETag
    add_npz_metrics(rec, store, TH, cache_dir=tmp_path)
    assert store.n_gets == 3


def test_flag_causes_and_reconstruction():
    """Slight cloud (-20 > -22) all night: every sample W1T1, explained by sky only."""
    r = fake_results(clouds=[-20.0] * 20, wq=[1] * 20)
    r["temp_quality_flag"] = np.ones(20)
    ctx = {"tag": "XR", "skyI_thresh": [0.5, 0.1], "skyB_thresh": np.inf, "manual": [0, 0]}
    m = npz_metrics(r, TH, ctx=ctx)
    assert m["frac_c_cloud_some"] == 1.0 and m["frac_c_cloud_cloudy"] == 0.0
    assert m["frac_wbad_sky_only"] == 1.0 and m["frac_wbad_instrument"] == 0.0
    assert m["flag_recon_match"] == 1.0
    # skyI is only tested for tag 'X' (pipeline behaviour), so low skyI on XR is not a cause
    r["skyI"] = np.full(20, 0.05)
    assert npz_metrics(r, TH, ctx=ctx)["frac_c_skyI_low"] == 0.0
    assert npz_metrics(r, TH, ctx={**ctx, "tag": "X"})["frac_c_skyI_low"] == 1.0


def test_zenith_reference_is_an_instrument_cause():
    r = fake_results(reference="zenith", wq=[1] * 20)
    r["temp_quality_flag"] = np.ones(20)
    m = npz_metrics(r, TH, ctx={"tag": "XG", "manual": [0, 0]})
    assert m["frac_c_zenith_ref"] == 1.0 and m["frac_wbad_instrument"] == 1.0 and m["frac_wbad_sky_only"] == 0.0
    assert m["flag_recon_match"] == 1.0


def test_recon_mismatch_is_reported():
    m = npz_metrics(fake_results(clouds=[-5.0] * 20), TH, ctx={"tag": "XR"})   # stored flags all 0
    assert m["flag_recon_match"] == 0.0


def test_flag_context_from_fpiinfo():
    ctx = flag_context("minime12", dt.date(2025, 6, 1), "XR")
    assert ctx["tag"] == "XR" and len(ctx["skyI_thresh"]) == 2 and ctx["manual"] == [0, 0]
