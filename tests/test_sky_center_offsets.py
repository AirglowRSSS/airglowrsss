"""Tests for measuring the sky-centre offsets (airglow/sky_center_offsets.py) and the refit write guard."""
import datetime

import numpy as np
import pandas as pd

from airglow import fpiinfo, refit, sky_center, sky_center_offsets as sco


def rec(date, passed=True, brk=False):
    return {"date": date, "site": "cvo", "center": [250.0, 251.0], "break": brk,
            "gate": {"passed": passed, "reasons": [] if passed else ["jump_a1"]}}


def test_segments_split_at_record_and_manual_breaks():
    recs = [rec("20240801"), rec("20240802", passed=False), rec("20240905", brk=True, passed=False),
            rec("20240906"), rec("20251020"), rec("20251101"), rec("20251102")]
    segs = sco.segments(recs, manual_breaks=["20251027"])
    assert [s for s, _ in segs] == ["20240801", "20240905", "20251027"]
    assert [[r["date"] for r in rs] for _, rs in segs] == [["20240801"], ["20240906", "20251020"],
                                                           ["20251101", "20251102"]]
    assert sco.segments([]) == []


def test_pick_spreads_over_the_list():
    assert sco.pick(list(range(5)), 10) == list(range(5))
    assert sco.pick(list(range(100)), 3) == [0, 50, 99]


def _rows(seg, kind, dxs, dys, instr="minime10", accepted=True):
    return [{"instrument": instr, "segment": seg, "night": f"n{k}", "kind": kind, "n": 50,
             "dx": dx, "dy": dy, "accepted": accepted} for k, (dx, dy) in enumerate(zip(dxs, dys))]


def test_summarize_and_entries():
    rng = np.random.default_rng(0)
    rows = (_rows("20240905", "laser", rng.normal(0, 0.02, 10), rng.normal(0, 0.02, 10))
            + _rows("20240905", "red", rng.normal(-0.15, 0.04, 10), rng.normal(0.0, 0.04, 10))
            + _rows("20240905", "green", rng.normal(0.0, 0.04, 10), rng.normal(0.2, 0.04, 10))
            + _rows("20240905", "green", [5.0], [5.0], accepted=False)              # rejected night: left out
            + _rows("20251027", "laser", [0.3] * 10, [0.0] * 10)                     # stacking shifts the centre
            + _rows("20251027", "red", [-0.1] * 10, [0.0] * 10))
    s = sco.summarize(rows).set_index(["segment", "line"])
    red, green = s.loc[("20240905", "red")], s.loc[("20240905", "green")]
    assert red.use and abs(red.dx + 0.15) < 0.04 and abs(red.dy) < 0.04 and red.nights == 10
    assert green.use and abs(green.dy - 0.2) < 0.04 and green.rejected == 1
    assert not s.loc[("20251027", "red")].use                 # laser control 0.3 px
    assert not s.loc[("20251027", "green")].use               # no green nights
    text = sco.fpiinfo_entries(sco.summarize(rows))
    assert "'minime10': [" in text and "datetime.datetime(2024, 9, 5)" in text and "2025, 10, 27" not in text
    # a few nights only: not enough for an entry
    few = sco.summarize(_rows("20240905", "laser", [0] * 3, [0] * 3) + _rows("20240905", "red", [0.1] * 3, [0] * 3))
    assert not few.set_index("line").loc["red", "use"]


def test_night_offsets(monkeypatch):
    monkeypatch.setattr(sky_center, "stack_images", lambda fns: (np.zeros((4, 4)), len(fns)))
    monkeypatch.setattr(sky_center, "circle_center", lambda img: (250.02, 250.99))
    monkeypatch.setattr(sky_center, "sky_center", lambda fns, ins, g: {
        "center": (249.85, 251.0), "accepted": len(fns) > 20, "reason": None if len(fns) > 20 else "too_few_images"})
    out = sco.night_offsets({"laser": ["l"] * 30, "red": ["r"] * 40, "green": ["g"] * 12}, (250.0, 251.0), {})
    assert out["laser"]["accepted"] and abs(out["laser"]["dx"] - 0.02) < 1e-9
    assert out["red"]["accepted"] and abs(out["red"]["dx"] + 0.15) < 1e-9
    assert not out["green"]["accepted"] and out["green"]["reason"] == "too_few_images"
    assert not sco.night_offsets({"laser": ["l"] * 3}, (250, 251), {})["laser"]["accepted"]


def test_refit_lists_lines_without_offsets(monkeypatch):
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == ["green"]
    assert refit.sky_offsets_missing("minime10", "20250901") == ["green", "red"]
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0), "green": (0.0, 0.1)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == []
