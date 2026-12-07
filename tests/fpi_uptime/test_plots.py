"""Plot tests: status mapping, run merging, and a render smoke test. No network."""
import datetime as dt

import pandas as pd

from airglow.fpi_uptime.classify import classify
from airglow.fpi_uptime.config import DEFAULT_THRESHOLDS as TH
from airglow.fpi_uptime.plots import _runs, night_status, plot_timeline

from .test_classify_aggregate import rec


def test_status_schemes():
    df = pd.DataFrame({"category": ["GOOD", "CLOUDY", "SLIGHT_CLOUD", "LASER_FAIL", "DEGRADED", "NO_DATA",
                                    "PROCESSING_GAP", "NOT_DEPLOYED"],
                       "laser_status": ["OK", "OK", "DRIFT", "UNKNOWN", "OK", None, None, None]})
    three = list(night_status(df, "three"))
    assert three[:5] == ["good", "cloudy", "issue", "issue", "issue"]   # drift on a cloudy night -> issue
    assert pd.isna(three[5]) and three[6] == "gap" and pd.isna(three[7])
    two = list(night_status(df, "two"))
    assert two[:5] == ["good", "good", "issue", "issue", "issue"]


def test_runs_merge_consecutive_nights():
    nights = pd.Series([dt.date(2025, 6, d) for d in (1, 2, 3, 5, 6)])
    status = pd.Series(["good", "good", "issue", "issue", None])
    r = _runs(nights, status)
    assert [(s.day, n, st) for s, n, st in r] == [(1, 2, "good"), (3, 1, "issue"), (5, 1, "issue")]


def test_render(tmp_path):
    rows = [rec(night=n) for n in range(1, 11)] + [rec(night=4, frac_wq0=0.0, reference="zenith")]
    rows = [r for i, r in enumerate(rows) if i != 3]
    rows += [rec(night=n, line="green") for n in range(1, 11)]
    df = classify(pd.DataFrame(rows), TH)
    for by in ("site", "instrument"):
        out = plot_timeline(df, tmp_path / f"u_{by}", by=by, scheme="three", formats=("png",))
        assert out[0].stat().st_size > 10_000


def test_render_html(tmp_path):
    import pytest
    pytest.importorskip("plotly")
    from airglow.fpi_uptime.plots import plot_timeline_html
    rows = [rec(night=n) for n in range(1, 8)] + [rec(night=8, npz_key=None)]   # night 8: processing gap
    df = classify(pd.DataFrame(rows), TH)
    p = plot_timeline_html(df, tmp_path / "u.html", embed_js=False)
    html = p.read_text()
    assert "Raw data, not processed" in html and "Good data" in html and "BLO (minime12)" in html
