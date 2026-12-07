"""Classification and aggregation tests on hand-built night records. No network."""
import datetime as dt

import numpy as np
import pandas as pd
import pytest

from airglow.fpi_uptime.aggregate import report_notes, summarize, summary_markdown
from airglow.fpi_uptime.classify import classify, laser_status
from airglow.fpi_uptime.config import DEFAULT_THRESHOLDS as TH

D = dt.date


def rec(night=1, instrument="minime12", line="red", site="blo", **kw):
    base = dict(instrument=instrument, line=line, night=D(2025, 6, night), site=site, fpiinfo_site=site,
                deployed=True, expected=True, raw_available=True, n_raw_sky=100, n_raw_laser=25,
                npz_key=f"results/2025/{instrument}_{site}_202506{night:02d}_xr.npz", npz_error=None,
                reference="laser", n_samples=100, n_laser_used=25, laser_drift_flag=False,
                frac_wq0=0.9, cloud_frac_cloudy=0.0, cloud_sensor_ok=True, frac_wbad_sky_only=0.0,
                hours_obs=8.0, hours_wq0=7.2, hours_wq01=8.0, flag_recon_match=1.0)
    base.update(kw)
    return base


def run(*rows):
    return classify(pd.DataFrame(rows), TH)


def cat(**kw):
    return run(rec(**kw)).category.iloc[0]


def test_basic_categories():
    assert cat() == "GOOD"
    assert cat(deployed=False) == "NOT_DEPLOYED"
    assert cat(expected=False) == "NOT_EXPECTED"
    assert cat(npz_key=None, n_raw_sky=0, n_raw_laser=0) == "NO_DATA"
    assert cat(npz_key=None, n_raw_sky=np.nan, raw_available=False) == "NO_DATA_OR_GAP"
    assert cat(npz_key=None) == "PROCESSING_GAP"
    assert cat(npz_error="ValueError: bad") == "PROCESSING_GAP"
    assert cat(n_samples=np.nan) == "UNCLASSIFIED"


def test_npz_without_raw_is_still_classified():
    assert cat(n_raw_sky=0, n_raw_laser=0) == "GOOD"


def test_sky_vs_instrument_attribution():
    # all bad samples from slight cloud only -> SLIGHT_CLOUD, not DEGRADED
    assert cat(frac_wq0=0.05, frac_wbad_sky_only=0.95) == "SLIGHT_CLOUD"
    assert cat(frac_wq0=0.05, frac_wbad_sky_only=0.95, cloud_frac_cloudy=0.6) == "CLOUDY"
    assert cat(frac_wq0=0.2, frac_wbad_sky_only=0.1) == "DEGRADED"
    r = run(rec(frac_wq0=0.2, frac_wbad_sky_only=0.1, frac_c_laser_drift=0.8, frac_c_sigma_T=0.05))
    assert r.category_reason.iloc[0] == "good samples 20%; causes: laser_drift 80%"
    # threshold is on the share of *bad* samples: 0.3 of 0.6 bad = 50% -> slight cloud
    assert cat(frac_wq0=0.4, frac_wbad_sky_only=0.3) == "SLIGHT_CLOUD"


def test_zenith_reference_is_laser_fail_not_degraded():
    r = run(rec(reference="zenith", frac_wq0=0.0))
    assert r.category.iloc[0] == "LASER_FAIL" and r.laser_status.iloc[0] == "UNKNOWN"
    r = run(rec(reference="zenith", n_raw_laser=0, frac_wq0=0.0))
    assert r.laser_status.iloc[0] == "NO_LASER_IMAGES"


def test_laser_status_partial_and_drift():
    assert run(rec(n_laser_used=20)).laser_status.iloc[0] == "PARTIAL"
    assert run(rec(laser_drift_flag=True)).laser_status.iloc[0] == "DRIFT"
    assert run(rec()).laser_status.iloc[0] == "OK"
    # raw not available: can't call it partial
    assert run(rec(raw_available=False, n_raw_laser=np.nan, n_laser_used=3)).laser_status.iloc[0] == "OK"


def test_laser_status_shared_across_lines():
    # green used the laser, red fell back to zenith: the laser worked that night
    r = run(rec(line="green"), rec(line="red", reference="zenith", frac_wq0=0.0))
    assert set(r.laser_status) == {"OK"}
    assert r.set_index("line").category["red"] == "DEGRADED"   # not LASER_FAIL


def test_tier3_refines_zenith_nights():
    base = dict(reference="zenith", frac_wq0=0.0, n_laser_checked=10, n_laser_rings=0,
                n_laser_norings_ccd_ok=10, n_laser_ccd_bad=0)
    assert run(rec(**base)).laser_status.iloc[0] == "NO_RINGS"
    assert run(rec(**{**base, "n_laser_rings": 8, "n_laser_norings_ccd_ok": 2})).laser_status.iloc[0] == "CENTER_FAIL"
    assert run(rec(**{**base, "n_laser_norings_ccd_ok": 1, "n_laser_ccd_bad": 9})).laser_status.iloc[0] == "CCD_BAD"


def test_category_order_is_configurable():
    df = pd.DataFrame([rec(reference="zenith", frac_wq0=0.05, frac_wbad_sky_only=0.95)])
    assert classify(df, TH).category.iloc[0] == "LASER_FAIL"
    order = ["NOT_DEPLOYED", "NOT_EXPECTED", "NO_DATA", "NO_DATA_OR_GAP", "PROCESSING_GAP", "UNCLASSIFIED",
             "SLIGHT_CLOUD", "LASER_FAIL", "CLOUDY", "DEGRADED", "GOOD"]
    assert classify(df, TH, order).category.iloc[0] == "SLIGHT_CLOUD"
    with pytest.raises(ValueError):
        classify(df, TH, ["BOGUS"])


def _month():
    rows = [rec(night=1), rec(night=2, frac_wq0=0.05, frac_wbad_sky_only=0.95, hours_wq0=0.4),
            rec(night=3, npz_key=None, n_raw_sky=0, n_raw_laser=0),
            rec(night=4, reference="zenith", frac_wq0=0.0, hours_wq0=0.0),
            rec(night=5, deployed=False, npz_key=None, n_raw_sky=0)]
    # a second instrument at the same site, good on night 3 when minime12 had no data
    rows += [rec(night=3, instrument="minime99")]
    return classify(pd.DataFrame(rows), TH)


def test_summarize_by_instrument():
    s = summarize(_month(), "instrument", "month")
    t = s[(s.instrument == "minime12") & (s.period == "total")].iloc[0]
    assert t.deployed_nights == 4 and t.up_nights == 3 and t.npz_nights == 3
    assert t.uptime_pct == pytest.approx(75) and t.usable_pct == pytest.approx(25)
    assert t.n_GOOD == 1 and t.n_SLIGHT_CLOUD == 1 and t.n_NO_DATA == 1 and t.n_LASER_FAIL == 1
    assert t.n_NOT_DEPLOYED == 1
    assert t.laser_uptime_pct == pytest.approx(100 * 2 / 3) and t.laser_unknown_nights == 1
    assert t.hours_wq0 == pytest.approx(7.2 + 0.4)
    assert set(s.period) == {"2025-06", "total"}


def test_summarize_by_site_takes_best_instrument():
    s = summarize(_month(), "site", "range")
    t = s[s.period == "total"].iloc[0]
    assert t.site == "blo" and t.instruments == "minime12,minime99"
    assert t.deployed_nights == 4 and t.up_nights == 4 and t.n_GOOD == 2   # night 3 covered by minime99


def test_markdown_has_tables_and_notes():
    df = _month()
    sums = {"instrument": summarize(df, "instrument", "month"), "site": summarize(df, "site", "month")}
    md = summary_markdown(df, sums, D(2025, 6, 1), D(2025, 6, 30), "Test", "month", report_notes(df))
    assert "## Summary by instrument" in md and "## Summary by site" in md
    assert "| minime12 | red | 4 | 75% |" in md
    assert "zenith reference" in md and "## Definitions" in md


def test_site_instruments_exclude_undeployed():
    rows = [rec(night=1), rec(night=1, instrument="minime13", deployed=False, npz_key=None, n_raw_sky=0)]
    s = summarize(classify(pd.DataFrame(rows), TH), "site", "range")
    assert s[s.period == "total"].instruments.iloc[0] == "minime12"
