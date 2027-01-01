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


def _rows(seg, kind, cdxs, cdys, instr="minime10", accepted=True, dxs=None, dys=None):
    """Per-night rows: cdx, cdy the contrast offsets; dx, dy (FindCenter) default to them."""
    rows = []
    for k, (cdx, cdy) in enumerate(zip(cdxs, cdys)):
        dx = cdx if dxs is None else dxs[k]
        dy = cdy if dys is None else dys[k]
        r = {"instrument": instr, "segment": seg, "night": f"n{k}", "kind": kind, "n": 50,
             "dx": dx, "dy": dy, "accepted": accepted}
        if kind != "laser":
            r.update(cdx=cdx, cdy=cdy, c_accepted=accepted)
        rows.append(r)
    return rows


def test_summarize_and_entries():
    rng = np.random.default_rng(0)
    rows = (_rows("20240905", "laser", rng.normal(0, 0.02, 10), rng.normal(0, 0.02, 10))
            + _rows("20240905", "red", rng.normal(-0.4, 0.04, 10), rng.normal(0.05, 0.04, 10),
                    dxs=rng.normal(-0.15, 0.02, 10), dys=rng.normal(0.0, 0.02, 10))
            + _rows("20240905", "green", rng.normal(0.0, 0.04, 10), rng.normal(0.2, 0.04, 10),
                    dxs=rng.normal(0.0, 0.5, 10), dys=rng.normal(0.0, 0.5, 10))     # FindCenter scattered
            + _rows("20240905", "green", [5.0], [5.0], accepted=False)              # rejected night: left out
            + _rows("20251027", "laser", [0.3] * 10, [0.0] * 10)                     # stacking shifts the centre
            + _rows("20251027", "red", [-0.1] * 10, [0.0] * 10)
            + _rows("20251106", "laser", [0.0] * 3, [0.0] * 3)
            + _rows("20251106", "red", [-0.2] * 3, [0.0] * 3))                       # too few nights
    s = sco.summarize(rows).set_index(["segment", "line"])
    red, green = s.loc[("20240905", "red")], s.loc[("20240905", "green")]
    assert red.use and abs(red.dx + 0.4) < 0.05 and abs(red.dy - 0.05) < 0.05 and red.nights == 10
    assert red["use circle"] and abs(red["circle dx"] + 0.15) < 0.05 and red["agreement max [px]"] < 0.3
    assert green.use and abs(green.dy - 0.2) < 0.05 and green.rejected == 1
    assert not green["use circle"]                            # FindCenter too scattered: contrast only
    assert not s.loc[("20251027", "red")].use and "laser control 0.30 px" in s.loc[("20251027", "red")]["why not"]
    assert s.loc[("20251106", "red")]["why not"] == "3 nights"
    text = sco.fpiinfo_entries(sco.summarize(rows))
    assert "'minime10': [" in text and "datetime.datetime(2024, 9, 5), {'red': (-0.4" in text
    assert "'red_circle': (" in text and "'green_circle'" not in text
    # unmeasured segments get an empty entry, so they do not inherit the previous segment's offsets
    assert "datetime.datetime(2025, 10, 27), {}," in text and "datetime.datetime(2025, 11, 6), {}," in text
    assert "no red (3 nights)" in text


def test_night_offsets(monkeypatch):
    monkeypatch.setattr(sky_center, "stack_images", lambda fns: (np.zeros((4, 4)), len(fns)))
    monkeypatch.setattr(sky_center, "circle_center", lambda img: (250.02, 250.99))

    def fake(fns, ins, g, trend):
        assert trend is False
        if len(fns) < 20:
            return {"center": None, "contrast_center": None, "circle_center": None,
                    "accepted": False, "reason": "too_few_images"}
        far = len(fns) == 50
        c = (251.5, 251.0) if far else (249.6, 251.05)
        return {"center": c, "contrast_center": c, "circle_center": (249.85, 251.0), "accepted": True, "reason": None}
    monkeypatch.setattr(sky_center, "sky_center", fake)
    out = sco.night_offsets({"laser": ["l"] * 30, "red": ["r"] * 40, "green": ["g"] * 12}, (250.0, 251.0), {})
    assert out["laser"]["accepted"] and abs(out["laser"]["dx"] - 0.02) < 1e-9
    assert out["red"]["c_accepted"] and abs(out["red"]["cdx"] + 0.4) < 1e-9
    assert out["red"]["accepted"] and abs(out["red"]["dx"] + 0.15) < 1e-9
    assert not out["green"]["c_accepted"] and out["green"]["reason"] == "too_few_images"
    # contrast centre 1.5 px from the laser centre: a failed estimate, not an offset
    far = sco.night_offsets({"red": ["r"] * 50}, (250.0, 251.0), {})["red"]
    assert not far["c_accepted"] and far["reason"] == "far_from_laser" and far["accepted"]
    assert not sco.night_offsets({"laser": ["l"] * 3}, (250, 251), {})["laser"]["accepted"]


def test_measured_offsets_cover_the_rollout_nights():
    """The table in fpiinfo: the December 2025 minime10 nights are measured, and so
    are the no-laser nights of the short 2025 minime10 segments (June; 2025-10-27,
    with its own red offset, not 2025-08-04's, and green borrowed from 2025-11-06)."""
    get = fpiinfo.get_sky_center_offset
    for line in ("red", "green"):
        assert get("minime10", line, datetime.datetime(2025, 12, 8))[1]
        assert get("minime12", line, datetime.datetime(2025, 12, 28))[1]
        for d in (19, 25):
            assert get("minime10", line, datetime.datetime(2025, 6, d))[1]
        assert get("minime10", line, datetime.datetime(2025, 10, 30))[1]
    assert get("minime10", "red", datetime.datetime(2025, 10, 30))[0] == (-0.30, -0.12)
    assert get("minime10", "green", datetime.datetime(2025, 10, 30))[0] == \
        get("minime10", "green", datetime.datetime(2025, 11, 10))[0]
    assert get("minime05", "red", datetime.datetime(2025, 12, 31))[1]


def test_refit_lists_lines_without_offsets(monkeypatch):
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == ["green"]
    assert refit.sky_offsets_missing("minime10", "20250901") == ["green", "red"]
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10",
                        [(datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.0), "green": (0.0, 0.1)}, "test")])
    assert refit.sky_offsets_missing("minime10", "20251208") == []


def test_bracket_stretches_group_nights(monkeypatch):
    """check_calibration_brackets.py: consecutive no-laser nights with the same brackets form one stretch."""
    import sys
    sys.path.insert(0, "scripts")
    import check_calibration_brackets as cb
    from airglow import calibration_history as ch
    calls = []

    def fake_bracket(recs, site, date, instrument, use_manual_breaks=True):
        calls.append(date)
        before, after = ("20250120", "20250205") if date < "20250210" else ("20250209", "20250215")
        return {"before": before, "after": after, "gap_days": 16, "scores": {"b0": 9.0, "a1": 1.0},
                "center_shift_px": 0.1,
                "verdict": "differ" if use_manual_breaks else "differ", "reasons": ["b0"]}
    monkeypatch.setattr(ch, "bracket", fake_bracket)
    monkeypatch.setattr(fpiinfo, "get_site_of", lambda i, d: "uao")
    rows = cb.stretches("minime05", [("20250121", "no record"), ("20250122", "no record"),
                                     ("20250212", "laser unusable")], {})
    assert [(r["first"], r["last"], r["nights"]) for r in rows] == [("20250121", "20250122", 2),
                                                                    ("20250212", "20250212", 1)]
    assert rows[0]["b0"] == 9.0 and rows[0]["reasons"] == "b0" and rows[1]["why"] == "laser unusable"
    assert [r["action"] for r in rows] == ["review", "review"] and rows[0]["override"] == ""
    monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05", [("20250121", "20250122", "after", "ok")])
    rows = cb.stretches("minime05", [(f"202501{d}", "no record") for d in range(21, 27)], {})
    assert rows[0]["nights"] == 6 and rows[0]["action"] == "decide" and rows[0]["override"] == "after (ok)"
    lines = cb.review_lines(pd.DataFrame(rows))
    assert lines[0] == "    'minime05': [" and "('20250121', '20250126', 'nearest'," in lines[1]
    assert "decide: 6 night(s), before 20250120 / after 20250205: b0" in lines[1]


def test_stretch_nights_counts_results_between_the_laser_nights(monkeypatch):
    """Nights without a usable laser: no record, or a record whose laser was unusable;
    a night that kept its own (flagged) laser does not count."""
    from airglow import calibration_history as ch
    class Src:
        results_path, client, bucket = "results", None, "b"
        calls = 0
        def list(self, prefix):
            Src.calls += 1
            return [f"results/2025/minime05_uao_{d}_xr.npz"
                    for d in ("20250120", "20250122", "20250123", "20250124", "20250125", "20250205")]
    recs = {"20250123": {"gate": {"passed": False, "reasons": ["few_laser_images"]}},   # unusable: counts
            "20250124": {"gate": {"passed": False, "reasons": ["chi2"]}}}                # flagged, kept: not
    monkeypatch.setattr(ch, "list_dates", lambda c, b, i, years: {d: d for d in recs})
    monkeypatch.setattr(ch, "get_record", lambda c, b, key: recs[key])
    assert ch.laser_verdict(recs["20250123"]["gate"])[0] == "refit"
    assert ch.laser_verdict(recs["20250124"]["gate"])[0] == "flag"
    src, cache = Src(), {}
    br = {"before": "20250120", "after": "20250205", "verdict": "differ"}
    assert refit.stretch_nights(src, "minime05", br, cache) == 3            # 22, 23, 25
    assert refit.stretch_nights(src, "minime05", br, cache) == 3 and Src.calls == 1
    assert refit.stretch_nights(src, "minime05", {"before": "20250120", "after": None}) is None



def test_side_of():
    assert sky_center.side_of((100.2, 50.1), (100.0, 50.0), (110.0, 52.0))[0] == "before"
    assert sky_center.side_of((109.6, 51.9), (100.0, 50.0), (110.0, 52.0))[0] == "after"
    assert sky_center.side_of((101.0, 50.0), (100.0, 50.0), (102.5, 50.0))[0] == "unclear"   # 1.0 vs 1.5 px
    assert sky_center.side_of(None, (100.0, 50.0), (110.0, 52.0)) == ("unclear", None, None)


def test_refit_script_overrides_ranges(monkeypatch):
    """refit_fpi_nights.py --overrides reads every range of fpiinfo._calibration_overrides,
    including entries with a T flag (5 fields)."""
    import sys
    sys.path.insert(0, "scripts")
    import refit_fpi_nights as rf
    asked = []
    monkeypatch.setattr(refit, "source_from_env", lambda env, **k: object())
    monkeypatch.setattr(refit, "candidate_nights",
                        lambda src, instr, a, b, which, log=print: asked.append((a, b)) or [])
    monkeypatch.setattr(refit, "plan", lambda *a, **k: [])
    monkeypatch.setattr(sys, "argv", ["refit_fpi_nights.py", "-i", "minime10", "--overrides"])
    assert rf.main() == 0
    want = [(a.strftime("%Y%m%d"), b.strftime("%Y%m%d")) for a, b, *_ in fpiinfo.get_calibration_overrides("minime10")]
    assert asked == want and ("20251104", "20251105") in asked        # a T2 entry


def test_compare_results_matches_images():
    old = {"sky_fns": ["/a/s1.img", "/a/s2.img", "/a/s3.img"], "sky_times": [1, 2, 3],
           "T": [800.0, 900.0, 1000.0], "sigma_T": [10, 10, 10], "LOSwind": [5.0, 0.0, -5.0],
           "temp_quality_flag": [0, 1, 1], "wind_quality_flag": [0, 0, 2]}
    new = {"sky_fns": ["/b/s2.img", "/b/s3.img", "/b/s4.img"], "sky_times": [2, 3, 4],
           "T": [910.0, 980.0, 700.0], "sigma_T": [9, 9, 9], "LOSwind": [2.0, -9.0, 0.0],
           "temp_quality_flag": [1, 1, 2], "wind_quality_flag": [0, 1, 1]}
    out = refit.compare_results(old, new)
    assert out["n"] == 2 and out["dT median"] == -5.0 and out["mean |dT|"] == 15.0
    assert out["median |dLOS| m/s"] == 3.0
    assert out["old T012"] == [1, 2, 0] and out["new T012"] == [0, 2, 1] and out["new W012"] == [1, 2, 0]


def test_compare_written_nights_skips_nights_without_backup(tmp_path):
    import sys
    sys.path.insert(0, "scripts")
    import compare_written_nights as cw
    r = {"sky_fns": ["s1.img"], "sky_times": [1], "T": [800.0], "sigma_T": [5.0], "reference": "zenith",
         "temp_quality_flag": [0], "wind_quality_flag": [0]}
    np.savez(tmp_path / "r.npz", FPI_Results=np.array(r, dtype=object))
    class Src:
        results_path = "results"
        def list(self, prefix):
            return ["results/2025/minime12_blo_20250801_xr.npz", "results/2025/minime12_blo_20250802_xr.npz"]
        def download(self, key, path, missing_ok=False):
            if key.startswith("results_previous/v1/") and "20250802" in key:
                return None                                    # never rewritten
            import shutil
            shutil.copy(tmp_path / "r.npz", path)
            return path
    rows = cw.compare(Src(), "minime12", "20250801", "20250831", "1", str(tmp_path))
    assert [r["date"] for r in rows] == ["20250801"] and rows[0]["dT median"] == 0.0


def _night(date, site="blo", missing=()):
    return {"date": date, "site": site, "offset_missing": list(missing), "calibration": None, "t_flag": 2,
            "cloud": (None, None, None), "reason": "no-laser", "detail": ""}


def _run_script(monkeypatch, argv, found, plan=None):
    import sys
    sys.path.insert(0, "scripts")
    import refit_fpi_nights as rf
    fitted = []
    monkeypatch.setattr(refit, "source_from_env", lambda env, **k: object())
    monkeypatch.setattr(refit, "candidate_nights", lambda src, instr, a, b, which, log=print: [dict(n) for n in found])
    def fake_plan(src, instr, nights, **k):
        for n in nights:
            n.update({k_: v for k_, v in _night(n["date"], n["site"]).items() if k_ not in n})
            if plan:
                plan(n)
        return nights
    monkeypatch.setattr(refit, "plan", fake_plan)
    monkeypatch.setattr(rf, "_job", lambda args: fitted.append(args[2]) or {"date": args[2], "tags": {"XR": "ok"}})
    class Pool:
        def __init__(self, n): pass
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def submit(self, f, a):
            import concurrent.futures as cf
            fut = cf.Future(); fut.set_result(f(a)); return fut
    monkeypatch.setattr(rf, "ProcessPoolExecutor", Pool)
    monkeypatch.setattr(sys, "argv", ["refit_fpi_nights.py"] + argv)
    return rf.main(), fitted


def test_refit_script_also_adds_nights(monkeypatch, tmp_path):
    rc, fitted = _run_script(monkeypatch, ["-i", "minime12", "--start", "20220501", "--end", "20220531",
                                           "--also", "20220528,20220510", "--local", str(tmp_path)],
                             [_night("20220510"), _night("20220520")])
    assert rc == 0 and fitted == ["20220510", "20220520", "20220528"]      # 20220510 found already: once


def test_refit_script_skip_unready(monkeypatch, tmp_path):
    found = [_night("20210105", site=None), _night("20210110"), _night("20210120")]
    def plan(n):
        n["offset_missing"] = ["red"] if n["date"] == "20210110" else []
    argv = ["-i", "minime10", "--start", "20210101", "--end", "20210131", "--local", str(tmp_path)]
    rc, fitted = _run_script(monkeypatch, argv + ["--skip-unready"], found, plan)
    assert rc == 0 and fitted == ["20210120"]
    rc, fitted = _run_script(monkeypatch, ["-i", "minime10", "--start", "20210101", "--end", "20210131", "--write"],
                             [n for n in found if n["site"]], plan)
    assert rc == 1 and fitted == []                                        # without it, --write refuses


def test_refit_script_skip_unready_reported_in_list_only(monkeypatch, caplog):
    import logging
    found = [_night("20210110"), _night("20210120")]
    def plan(n):
        n["offset_missing"] = ["red"] if n["date"] == "20210110" else []
    with caplog.at_level(logging.INFO):
        rc, fitted = _run_script(monkeypatch, ["-i", "minime10", "--start", "20210101", "--end", "20210131",
                                               "--skip-unready"], found, plan)
    assert rc == 0 and fitted == []
    assert "sky-centre offset left out: 20210110" in caplog.text and "1 nights for minime10" in caplog.text


def test_implausible_red_temperature_is_t2():
    import inspect
    from airglow import FPIprocess as fp
    assert fp.implausible_temperature(27.0, "XR") and fp.implausible_temperature(3000.0, "X")
    assert fp.implausible_temperature(float("nan"), "XR")
    assert not fp.implausible_temperature(950.0, "XR") and not fp.implausible_temperature(27.0, "XG")
    src = inspect.getsource(fp.process_instr)
    i = src.index("implausible_temperature(FPI_Results['T'][ii], sky_line_tag)")
    assert "t_flag = 2" in src[i:i + 200]
