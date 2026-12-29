"""Tests for the laser-frame brightness survey (airglow/laser_brightness.py)."""
import json
import os

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")

from airglow import calibration_history as ch  # noqa: E402
from airglow import laser_brightness as lb  # noqa: E402
from airglow.refit_review import LocalSource  # noqa: E402


def test_night_category():
    assert lb.night_category(None) == "no record"
    assert lb.night_category({"gate": {"passed": True, "reasons": []}}) == "ok"
    assert lb.night_category({"gate": {"passed": False, "reasons": ["laser_chi"]}}) == "flagged"
    assert lb.night_category({"gate": {"passed": False, "reasons": ["jump_b0"]}}) == "flagged"
    assert lb.night_category({"gate": {"passed": False, "reasons": ["few_laser_images"]}}) == "unusable"


def test_pick_frames():
    keys = [f"k{i}" for i in range(9)]
    assert lb.pick_frames(keys) == ["k4"]
    assert lb.pick_frames(keys, 3) == ["k0", "k4", "k8"]
    assert lb.pick_frames([], 3) == []


def bucket(tmp_path, passed_dates, failed=()):
    root = tmp_path / "b"
    for d in list(passed_dates) + list(failed) + ["20250110"]:
        p = root / "results" / "2025" / f"minime10_cvo_{d}_xr.npz"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"")
    for d, ok in [(d, True) for d in passed_dates] + [(d, False) for d in failed]:
        rec = {"date": d, "site": "cvo", "gate": {"passed": ok, "reasons": [] if ok else ["few_laser_images"]},
               "center": [250, 260]}
        k = root / ch.record_key("minime10", "cvo", d)
        k.parent.mkdir(parents=True, exist_ok=True)
        k.write_text(json.dumps(rec))
    return LocalSource(str(root))


def test_plan_takes_every_nth_ok_night_and_all_the_others(tmp_path):
    ok = [f"202501{d:02d}" for d in range(11, 26)]          # 15 ok nights
    src = bucket(tmp_path, ok, failed=["20250105"])
    nights = lb.plan(src, "minime10", "20250101", "20250131", every=7, log=lambda m: None)
    cats = {n["date"]: n["category"] for n in nights}
    assert cats["20250105"] == "unusable" and cats["20250110"] == "no record"
    assert [d for d, c in cats.items() if c == "ok"] == ["20250111", "20250118", "20250125"]


def test_survey_night_measures_and_deletes_frames(tmp_path, monkeypatch):
    root = tmp_path / "b"
    folder = root / "fpi" / "minime10" / "cvo" / "2025" / "20250110"
    folder.mkdir(parents=True)
    for t in ("190000", "220000", "230000"):
        (folder / f"CVO_L_20250110_{t}.hdf5").write_bytes(b"x")
    src = LocalSource(str(root))
    monkeypatch.setattr(lb, "measure", lambda path: {"contrast": 20.0, "fpi_I": 19.0, "fpi_uses": True,
                                                     "center_found": False})
    night = {"date": "20250110", "site": "cvo", "category": "no record", "record": None}
    cache = str(tmp_path / "cache")
    rows = lb.survey_night(src, "minime10", night, cache)
    assert len(rows) == 1 and rows[0]["file"] == "CVO_L_20250110_220000.hdf5" and rows[0]["n_frames"] == 3
    assert rows[0]["fpi_uses"] and not os.listdir(os.path.join(cache, "fpi/minime10/cvo/2025/20250110"))
    empty = lb.survey_night(src, "minime10", dict(night, date="20250111"), cache)
    assert empty == [dict(empty[0], n_frames=0)]


def frames():
    rng = np.random.default_rng(0)
    ok = rng.uniform(150, 1100, 200)
    none = rng.uniform(10, 25, 50)
    return pd.DataFrame({"instrument": "minime05", "date": [f"d{i}" for i in range(250)],
                         "category": ["ok"] * 200 + ["no record"] * 50,
                         "contrast": np.r_[ok, none], "fpi_I": np.r_[ok * 0.6, none],
                         "fpi_uses": np.r_[ok * 0.6, none] >= 13, "center_found": [True] * 200 + [False] * 50})


def test_suggest_puts_a_threshold_between_ok_and_no_record():
    s = lb.suggest(frames(), "contrast").iloc[0]
    assert s.separates and 25 < s.threshold < 150
    assert s.ok_below_threshold == 0 and s.no_record_above_threshold == 0
    overlap = frames()
    overlap.loc[overlap.category == "no record", "contrast"] = 500.0
    assert not lb.suggest(overlap, "contrast").iloc[0].separates


def test_summary_and_plot():
    s = lb.summary(frames())
    assert list(s.category) == ["ok", "no record"]
    assert s.set_index("category").fpi_uses["no record"] > 0.5
    lb.plot(frames(), "minime05", "fpi_I", [40.0])


def test_night_light_counts_frames_below_the_intensity_threshold():
    res = {"laser_fns": [f"f{i}" for i in range(12)],
           "laser_value": {"I": [25.0] * 8 + [400.0] * 4}}
    out = lb.night_light(res, 35 * 1.24)
    assert out["n_laser"] == 12 and out["n_no_light"] == 8 and out["I_min"] == 25.0
    assert lb.night_light({"laser_fns": []}, 40)["n_no_light"] is None


def test_i_per_contrast_from_survey_frames_with_laser_light():
    survey = pd.DataFrame({"instrument": ["minime12"] * 3, "date": ["d1", "d2", "d3"],
                           "file": ["a", "b", "c"], "contrast": [100.0, 200.0, 20.0]})
    nights = {("minime12", "d1"): {"a": 130.0}, ("minime12", "d2"): {"b": 250.0}, ("minime12", "d3"): {"c": 300.0}}
    ratio, n = lb.i_per_contrast(survey, nights)["minime12"]
    assert n == 2 and abs(ratio - 1.275) < 1e-9          # the frame without laser light (contrast 20) is not used


def test_night_bad_fits_counts_chi_outliers():
    out = lb.night_bad_fits({"laser_chisqr": [24.0] * 20 + [730.0]})
    assert out["n_bad_fit"] == 1 and out["chi_max"] == 730.0
    assert lb.night_bad_fits({})["n_bad_fit"] is None
    assert lb.night_bad_fits({"laser_chisqr": np.array([24.0] * 6 + [730.0])})["n_bad_fit"] == 1
