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


def _rows(seg, kind, dxs, dys, instr="minime10", accepted=True, cdxs=None, cdys=None):
    rows = []
    for k, (dx, dy) in enumerate(zip(dxs, dys)):
        r = {"instrument": instr, "segment": seg, "night": f"n{k}", "kind": kind, "n": 50,
             "dx": dx, "dy": dy, "accepted": accepted}
        if cdxs is not None:
            r.update(cdx=cdxs[k], cdy=cdys[k], c_accepted=accepted)
        rows.append(r)
    return rows


def test_summarize_and_entries():
    rng = np.random.default_rng(0)
    rows = (_rows("20240905", "laser", rng.normal(0, 0.02, 10), rng.normal(0, 0.02, 10))
            + _rows("20240905", "red", rng.normal(-0.15, 0.04, 10), rng.normal(0.0, 0.04, 10),
                    cdxs=rng.normal(-0.4, 0.06, 10), cdys=rng.normal(0.05, 0.06, 10))
            + _rows("20240905", "green", rng.normal(0.0, 0.04, 10), rng.normal(0.2, 0.04, 10))
            + _rows("20240905", "green", [5.0], [5.0], accepted=False)              # rejected night: left out
            + _rows("20251027", "laser", [0.3] * 10, [0.0] * 10)                     # stacking shifts the centre
            + _rows("20251027", "red", [-0.1] * 10, [0.0] * 10))
    s = sco.summarize(rows).set_index(["segment", "line"])
    red, green = s.loc[("20240905", "red")], s.loc[("20240905", "green")]
    assert red.use and abs(red.dx + 0.15) < 0.04 and abs(red.dy) < 0.04 and red.nights == 10
    assert red["use contrast"] and abs(red["contrast dx"] + 0.4) < 0.1 and red["agreement max [px]"] < 0.5
    assert not green["use contrast"] and green["contrast nights"] == 0        # contrast not recorded for green
    assert green.use and abs(green.dy - 0.2) < 0.04 and green.rejected == 1
    assert not s.loc[("20251027", "red")].use                 # laser control 0.3 px
    assert not s.loc[("20251027", "green")].use               # no green nights
    text = sco.fpiinfo_entries(sco.summarize(rows))
    assert "'minime10': [" in text and "datetime.datetime(2024, 9, 5)" in text and "2025, 10, 27" not in text
    assert "'red_contrast': (" in text and "'green_contrast'" not in text
    # a few nights only: not enough for an entry
    few = sco.summarize(_rows("20240905", "laser", [0] * 3, [0] * 3) + _rows("20240905", "red", [0.1] * 3, [0] * 3))
    assert not few.set_index("line").loc["red", "use"]


def test_night_offsets(monkeypatch):
    monkeypatch.setattr(sky_center, "stack_images", lambda fns: (np.zeros((4, 4)), len(fns)))
    monkeypatch.setattr(sky_center, "circle_center", lambda img: (250.02, 250.99))
    def fake(fns, ins, g, agree_px):
        assert agree_px == np.inf                 # judged against the known laser centre instead
        if len(fns) < 20:
            return {"center": None, "contrast_center": None, "accepted": False, "reason": "too_few_images"}
        far = len(fns) == 50
        return {"center": (251.0, 251.0) if far else (249.85, 251.0), "contrast_center": (249.6, 251.05),
                "accepted": True, "reason": None}
    monkeypatch.setattr(sky_center, "sky_center", fake)
    out = sco.night_offsets({"laser": ["l"] * 30, "red": ["r"] * 40, "green": ["g"] * 12}, (250.0, 251.0), {})
    assert out["laser"]["accepted"] and abs(out["laser"]["dx"] - 0.02) < 1e-9
    assert out["red"]["accepted"] and abs(out["red"]["dx"] + 0.15) < 1e-9
    assert out["red"]["c_accepted"] and abs(out["red"]["cdx"] + 0.4) < 1e-9
    assert not out["green"]["accepted"] and out["green"]["reason"] == "too_few_images"
    # FindCenter 1 px from the laser centre: a failed estimate, not an offset (contrast still counts)
    far = sco.night_offsets({"red": ["r"] * 50}, (250.0, 251.0), {})["red"]
    assert not far["accepted"] and far["reason"] == "far_from_laser" and far["c_accepted"]
    assert not sco.night_offsets({"laser": ["l"] * 3}, (250, 251), {})["laser"]["accepted"]


def test_refit_lists_lines_without_offsets(monkeypatch):
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == ["green"]
    assert refit.sky_offsets_missing("minime10", "20250901") == ["green", "red"]
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0), "green": (0.0, 0.1)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == []
