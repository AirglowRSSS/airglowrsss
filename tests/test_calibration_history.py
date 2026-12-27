"""Tests for the laser calibration history and the sky-fringe centre (P10)."""
import io
import json
from types import SimpleNamespace

import numpy as np
import pytest

from airglow import calibration_history as ch
from airglow import sky_center as sc


PARAMS = {"R": 0.78, "alpha": 0.0001, "a1": -0.1, "a2": 0.0, "b0": 2.25, "b1": 0.0, "b2": 0.0, "t": 0.01}


def make_rec(date, cx=255.0, cy=260.0, site="uao", n_laser=30, chi=1.0, center_std=0.05, **params):
    p = dict(PARAMS, **params)
    return {"version": 1, "instrument": "minime05", "site": site, "date": date, "n_laser": n_laser,
            "laser_chi": chi, "params": p, "spread": {k: 0.0 for k in p}, "center": [cx, cy],
            "center_std": center_std, "source": None, "gate": None, "break": False}


def build(recs):
    """Evaluate records in date order, as live runs and the backfill do."""
    history = []
    for r in recs:
        r, amended = ch.evaluate(r, history)
        if amended is not None:
            history = [amended if h["date"] == amended["date"] else h for h in history]
        history.append(r)
    return {h["date"]: h for h in history}


def dates(n, start="20250101"):
    import datetime
    d0 = datetime.datetime.strptime(start, "%Y%m%d")
    return [(d0 + datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range(n)]


def jitter(i, scale):
    return scale * ((i * 7919) % 11 - 5) / 5.0


def stable(n=20, start="20250101", **kw):
    return [make_rec(d, cx=255 + jitter(i, 0.05), cy=260 - jitter(i, 0.05),
                     b0=2.25 + jitter(i, 0.002), a1=-0.1 + jitter(i, 0.001), **kw)
            for i, d in enumerate(dates(n, start))]


# ---------------------------------------------------------------------------
# summarize
# ---------------------------------------------------------------------------

def test_summarize_takes_nightly_medians():
    res = {"reference": "laser",
           "laser_value": {p: np.array([v, v, v * 1.1 if v else 1.0]) for p, v in PARAMS.items()},
           "center_pixel": np.array([[255.0, 260.0], [255.2, 260.1], [255.1, 260.0]]),
           "laser_chisqr": np.array([1.0, 2.0, 3.0]),
           "laser_times": [1, 2, 3]}
    rec = ch.summarize(res, "minime05", "uao", "20250102", source="x.npz")
    assert rec["params"]["b0"] == pytest.approx(2.25)
    assert rec["center"] == [pytest.approx(255.1), pytest.approx(260.0)]
    assert rec["n_laser"] == 3 and rec["laser_chi"] == 2.0
    assert rec["date"] == "20250102" and rec["source"] == "x.npz"


def test_summarize_skips_zenith_nights():
    assert ch.summarize({"reference": "zenith", "laser_value": {}}, "minime05", "uao", "20250102") is None


# ---------------------------------------------------------------------------
# gates and breaks
# ---------------------------------------------------------------------------

def test_stable_history_passes():
    h = build(stable())
    assert all(r["gate"]["passed"] for r in h.values())
    assert not any(r["break"] for r in h.values())


def test_slow_drift_does_not_lock_the_gate():
    recs = [make_rec(d, b0=2.25 + 0.004 * i + jitter(i, 0.002), a1=-0.1 + 0.001 * i + jitter(i, 0.001))
            for i, d in enumerate(dates(90))]
    h = build(recs)
    assert sum(r["gate"]["passed"] for r in h.values()) >= 85


def test_bad_laser_night_fails_gate():
    recs = stable(20)
    recs.append(make_rec("20250121", b0=2.40))           # like minime12 2025-12-03
    recs.append(make_rec("20250122", n_laser=3))
    recs.append(make_rec("20250123", center_std=0.8))
    h = build(recs)
    assert h["20250121"]["gate"]["reasons"] == ["jump_b0"]
    assert "few_laser_images" in h["20250122"]["gate"]["reasons"]
    assert "center_scatter" in h["20250123"]["gate"]["reasons"]


def test_high_laser_chi_fails_gate():
    recs = stable(20)
    recs.append(make_rec("20250121", chi=50.0))
    assert "laser_chi" in build(recs)["20250121"]["gate"]["reasons"]


def test_centre_move_is_a_break_and_starts_a_segment():
    recs = stable(20) + [make_rec(d, cx=267.0, cy=278.0, b0=2.99) for d in dates(5, "20250121")]
    h = build(recs)
    assert h["20250121"]["break"] and h["20250121"]["gate"]["passed"]
    assert not any(h[d]["break"] for d in dates(4, "20250122"))
    assert all(h[d]["gate"]["passed"] for d in dates(5, "20250121"))


def test_one_night_centre_jump_is_re_marked_as_outlier():
    recs = stable(20) + [make_rec("20250121", cx=270.0), make_rec("20250122")]
    h = build(recs)
    assert not h["20250121"]["break"]
    assert h["20250121"]["gate"] == {"passed": False, "reasons": ["outlier"]}
    assert h["20250122"]["gate"]["passed"] and not h["20250122"]["break"]


def test_site_change_is_a_break():
    recs = stable(10) + [make_rec("20250111", site="cvo")]
    assert build(recs)["20250111"]["break"]


# ---------------------------------------------------------------------------
# selection
# ---------------------------------------------------------------------------

def test_select_backward_uses_latest_passed_night():
    recs = list(build(stable(20)).values())
    recs[-1]["gate"] = {"passed": False, "reasons": ["laser_chi"]}
    cal = ch.select(recs, "uao", "20250125")
    assert cal["night"] == "20250119" and cal["age_days"] == 6 and not cal["across_break"]


def test_select_ignores_other_sites_and_the_night_itself():
    recs = list(build(stable(5)).values()) + [make_rec("20250110", site="cvo")]
    recs[-1]["gate"] = {"passed": True, "reasons": []}
    assert ch.select(recs, "uao", "20250103")["night"] == "20250102"
    assert ch.select(recs, "low", "20250110") is None


def test_select_nearest_may_look_forward_but_not_past_a_break():
    early = stable(5)                                        # Jan 1-5
    late = [make_rec(d) for d in dates(3, "20250120")]       # Jan 20-22
    h = build(early + late)
    recs = list(h.values())
    assert ch.select(recs, "uao", "20250118", "nearest")["night"] == "20250120"
    assert ch.select(recs, "uao", "20250118", "backward")["night"] == "20250105"
    moved = [make_rec(d, cx=270.0) for d in dates(3, "20250120")]
    recs = list(build(early + moved).values())
    cal = ch.select(recs, "uao", "20250118", "nearest")
    assert cal["night"] == "20250105" and not cal["across_break"]


def test_select_marks_a_calibration_across_a_break():
    recs = stable(10) + [make_rec("20250111", cx=270.0, n_laser=3)]   # break night itself fails
    h = build(recs)
    assert h["20250111"]["break"] and not h["20250111"]["gate"]["passed"]
    cal = ch.select(list(h.values()), "uao", "20250115")
    assert cal["night"] == "20250110" and cal["across_break"]


# ---------------------------------------------------------------------------
# flags, centre choice, instrument copy
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("source,age,across,sky_break,sky_centre,flag", [
    ("laser", None, False, False, True, 0),
    ("history", 1, False, False, True, 1),           # no-laser nights are T1 at best, whatever the age
    ("history", 30, False, False, True, 1),
    ("history", 60, False, False, True, 1),
    ("history", 61, False, False, True, 2),
    ("history", 141, False, False, True, 2),
    ("history", 366, False, False, True, 2),
    ("history", 5, True, False, True, 2),
    ("history", 5, False, True, True, 2),
    ("history", 5, False, False, False, 2),          # no sky centre: the calibration's centre was used
    ("default", None, False, False, True, 2),
])
def test_t_flag(source, age, across, sky_break, sky_centre, flag):
    assert ch.t_flag(source, age, across, sky_break, sky_centre) == flag


def test_choose_center():
    acc = lambda c: {"center": c, "accepted": True}
    # an accepted sky centre is always used, however close to the calibration's
    c, src, d, brk = ch.choose_center((100, 100), acc((100.3, 100.2)))
    assert src == "sky" and c == (100.3, 100.2) and d == pytest.approx(np.hypot(0.3, 0.2)) and not brk
    # less the instrument's sky-minus-laser offset
    c, src, d, brk = ch.choose_center((100, 100), acc((100.6, 100.0)), offset=(0.2, -0.1))
    assert c == pytest.approx((100.4, 100.1)) and d == pytest.approx(np.hypot(0.4, 0.1))
    assert ch.choose_center((100, 100), acc((104.0, 100.0)))[3]
    assert ch.choose_center((100, 100), {"center": (110, 100), "accepted": False})[1] == "calibration"
    assert ch.choose_center((100, 100), None)[1] == "calibration"


def test_apply_calibration_copies():
    inst = {"default_params": dict(PARAMS, center=(1.0, 2.0), I=1, B=1), "nominal_t": 0.5}
    out = ch.apply_calibration(inst, {"params": dict(PARAMS, b0=3.0, t=0.02)}, center=(5.0, 6.0))
    assert out["default_params"]["b0"] == 3.0 and out["nominal_t"] == 0.02
    assert out["default_params"]["center"] == (5.0, 6.0)
    assert inst["default_params"]["b0"] == 2.25 and inst["nominal_t"] == 0.5


# ---------------------------------------------------------------------------
# S3 round trip
# ---------------------------------------------------------------------------

class FakeS3:
    def __init__(self):
        self.store = {}
        self.gets = 0

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body

    def get_object(self, Bucket, Key):
        self.gets += 1
        if Key not in self.store:
            err = Exception("missing")
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        return {"Body": io.BytesIO(self.store[Key])}

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.store) if k.startswith(Prefix)],
                "IsTruncated": False}


def test_record_and_find_round_trip():
    s3 = FakeS3()
    for r in build(stable(40, "20241201")).values():
        ch.put_record(s3, "b", r)
    res = {"reference": "laser",
           "laser_value": {p: np.array([v] * 3) for p, v in PARAMS.items()},
           "center_pixel": np.array([[255.0, 260.0]] * 3), "laser_chisqr": np.ones(3), "laser_times": list(range(30))}
    rec = ch.record_laser_night(s3, "b", res, "minime05", "uao", "20250115")
    assert rec["gate"]["passed"]
    assert "calibration/minime05/2025/minime05_uao_20250115.json" in s3.store
    s3.gets = 0
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250120")
    assert cal["night"] == "20250115" and cal["age_days"] == 5
    assert s3.gets <= 20                      # only the nearest records are downloaded
    assert ch.find_calibration(s3, "b", "minime05", "cvo", "20250120") is None


# ---------------------------------------------------------------------------
# sky-fringe centre
# ---------------------------------------------------------------------------

def rings(shape=(200, 200), center=(97.3, 104.6), period=900.0):
    y, x = np.indices(shape, dtype=float)
    r2 = (x - center[0]) ** 2 + (y - center[1]) ** 2
    return 100 + 50 * np.cos(2 * np.pi * r2 / period)        # equally spaced in r^2, like FP fringes


def test_find_center_recovers_ring_centre():
    inst = {"N": 60, "N0": 0, "N1": 60}
    (cx, cy), peak, ratio = sc.find_center(rings(), inst, guess=(100.0, 100.0), half=8, step=2)
    assert abs(cx - 97.3) < 0.3 and abs(cy - 104.6) < 0.3
    assert ratio > 3


def test_circle_center_recovers_ring_centre():
    cx, cy = sc.circle_center(rings(shape=(300, 300), center=(151.3, 148.6), period=1500.0) - 100)
    assert abs(cx - 151.3) < 0.1 and abs(cy - 148.6) < 0.1


def test_sky_center_uses_contrast_centre(monkeypatch):
    img = rings(shape=(300, 300), center=(151.3, 148.6), period=1500.0)
    inst = {"N": 80, "N0": 0, "N1": 80}
    monkeypatch.setattr(sc, "stack_images", lambda fns: (img, 20))
    out = sc.sky_center(["a"] * 20, inst, (150, 150), trend=False)
    assert out["accepted"] and out["reason"] is None
    assert out["center"] == out["contrast_center"]
    assert np.hypot(out["center"][0] - 151.3, out["center"][1] - 148.6) < 0.3
    assert np.hypot(out["circle_center"][0] - 151.3, out["circle_center"][1] - 148.6) < 0.1
    # a failed circle fit is only logged: the contrast centre is still used
    monkeypatch.setattr(sc, "circle_center", lambda im: (158.0, 148.6))
    out2 = sc.sky_center(["a"] * 20, inst, (150, 150), trend=False)
    assert out2["accepted"] and out2["center"] == out["center"] and out2["circle_agreement_px"] > 6


def test_sky_center_circle_agreement_uses_both_offsets(monkeypatch):
    monkeypatch.setattr(sc, "stack_images", lambda fns: (np.zeros((4, 4)), 20))
    monkeypatch.setattr(sc, "find_center", lambda img, ins, g, **k: ((99.6, 100.1), 1.0, 3.5))
    monkeypatch.setattr(sc, "circle_center", lambda img: (100.1, 100.3))
    out = sc.sky_center(["a"] * 20, {}, (100, 100), trend=False)
    assert out["circle_agreement_px"] == pytest.approx(np.hypot(0.5, 0.2))
    out = sc.sky_center(["a"] * 20, {}, (100, 100), offset=(-0.4, 0.0), circle_offset=(0.1, 0.2), trend=False)
    assert out["circle_agreement_px"] == pytest.approx(0.0, abs=1e-9)
    assert out["center"] == (99.6, 100.1)                  # returned uncorrected; choose_center corrects it


def _windows(monkeypatch, centres, peaks=None):
    """Fake per-window stacks: window k's contrast centre is centres[k]."""
    import datetime
    t0 = datetime.datetime(2025, 12, 8, 19, 0)
    fns = [f"w{k // 12}_{k % 12}" for k in range(12 * len(centres))]
    times = [t0 + datetime.timedelta(minutes=5 * k) for k in range(len(fns))]
    monkeypatch.setattr(sc, "stack_images", lambda f: (int(f[0][1:].split("_")[0]), len(f)))
    peaks = peaks or [1.0] * len(centres)
    monkeypatch.setattr(sc, "find_center", lambda img, ins, g, half, step: (centres[img], peaks[img], 1.0))
    return fns, times, t0


def test_center_trend_follows_the_windows(monkeypatch):
    centres = [(100.0 + 0.05 * k, 200.0 - 0.04 * k) for k in range(8)]      # steady drift
    fns, times, t0 = _windows(monkeypatch, centres)
    tr = sc.center_trend(fns, {}, (100.2, 199.8), 1.0, times=times)
    assert tr["t0"] == "2025-12-08 19:00:00" and tr["degree"] == 2 and len(tr["windows"]) == 8
    assert all(w["used"] for w in tr["windows"])
    assert tr["x"][0] == pytest.approx(100.0, abs=1e-6) and tr["x"][-1] == pytest.approx(100.35, abs=1e-6)
    assert tr["y"][-1] == pytest.approx(200.0 - 0.28, abs=1e-6)
    assert tr["t"][0] == pytest.approx(27.5 * 60) and tr["t"][-1] == pytest.approx((7 * 60 + 27.5) * 60)


def test_center_trend_skips_bad_windows_and_needs_enough(monkeypatch):
    centres = [(100.0, 200.0), (100.1, 200.0), (103.0, 200.0), (100.2, 200.0), (100.3, 200.0)]
    peaks = [1.0, 1.0, 1.0, 0.2, 1.0]                  # window 2 jumps, window 3 is faint
    fns, times, t0 = _windows(monkeypatch, centres, peaks)
    tr = sc.center_trend(fns, {}, (100.1, 200.0), 1.0, times=times)
    assert [w["used"] for w in tr["windows"]] == [True, True, False, False, True]
    assert tr["degree"] == 1
    # only two usable windows: no trend
    fns, times, t0 = _windows(monkeypatch, centres[:3], [1.0, 0.1, 1.0])
    assert sc.center_trend(fns, {}, (100.1, 200.0), 1.0, times=times) is None
    # a short last window joins the one before
    steady = [(100.0, 200.0), (100.1, 200.0), (100.2, 200.0), (100.3, 200.0)]
    fns, times, t0 = _windows(monkeypatch, steady)
    tr = sc.center_trend(fns[:12 * 3 + 4], {}, (100.1, 200.0), 1.0, times=times[:12 * 3 + 4])
    assert [w["n"] for w in tr["windows"]] == [12, 12, 16]


def test_zenith_center_functions():
    """ParameterFit's zenith-mode centre: each image's own time, held at the ends."""
    import datetime
    import pytz
    from airglow import FPI
    local = pytz.timezone("America/Lima")
    trend = {"t0": "2025-12-08 19:00:00", "t": [600.0, 3600.0, 7200.0], "x": [100.0, 100.3, 100.9], "y": [200, 199.7, 199.1]}
    lt0, cx, cy = FPI.zenith_center_functions(trend, local)

    def at(h, m):       # as ParameterFit: (localize(LocalTime) - lt0).seconds
        return (local.localize(datetime.datetime(2025, 12, 8, h, m)) - lt0).seconds
    assert cx(at(19, 10)) == pytest.approx(100.0) and cx(at(20, 0)) == pytest.approx(100.3)
    assert cx(at(20, 30)) == pytest.approx(100.6) and cy(at(20, 30)) == pytest.approx(199.4)
    assert cx(at(18, 0)) == pytest.approx(100.0)                         # before the trend: first value
    t = (local.localize(datetime.datetime(2025, 12, 9, 6, 0)) - lt0).seconds  # next morning, after midnight
    assert cx(t) == pytest.approx(100.9)


def test_sky_center_offset_lookup(monkeypatch):
    import datetime
    from airglow import fpiinfo
    monkeypatch.setitem(fpiinfo._sky_center_offsets, "minime10", [
        (datetime.datetime(2024, 9, 5), {"red": (-0.15, 0.0), "green": (0.0, 0.2)}, "a"),
        (datetime.datetime(2025, 10, 27), {"red": (-0.1, 0.05)}, "b")])
    get = fpiinfo.get_sky_center_offset
    assert get("minime10", "red", datetime.datetime(2025, 1, 1)) == ((-0.15, 0.0), True)
    assert get("minime10", "green", datetime.datetime(2025, 1, 1)) == ((0.0, 0.2), True)
    assert get("minime10", "red", datetime.datetime(2025, 12, 1)) == ((-0.1, 0.05), True)
    # green not measured in the newer segment, nothing before the first entry, unknown instrument
    assert get("minime10", "green", datetime.datetime(2025, 12, 1)) == ((0.0, 0.0), False)
    assert get("minime10", "red", datetime.datetime(2024, 1, 1)) == ((0.0, 0.0), False)
    assert get("minime99", "red", datetime.datetime(2025, 1, 1)) == ((0.0, 0.0), False)


def test_sky_center_needs_enough_images(monkeypatch):
    out = sc.sky_center(["a"] * 3, {"N": 60, "N0": 0, "N1": 60}, (100, 100))
    assert not out["accepted"] and out["reason"] == "too_few_images"


def test_sky_center_rejects_low_contrast(monkeypatch):
    monkeypatch.setattr(sc, "stack_images", lambda fns: (np.random.default_rng(0).normal(100, 1, (200, 200)), 20))
    out = sc.sky_center(["a"] * 20, {"N": 60, "N0": 0, "N1": 60}, (100, 100))
    assert not out["accepted"] and out["reason"] == "low_contrast"


# ---------------------------------------------------------------------------
# process_instr helpers
# ---------------------------------------------------------------------------

class Log:
    def __init__(self):
        self.text, self.warnings = "", []

    def write(self, s):
        self.text += s

    def add(self, **kw):
        self.warnings.append(kw)


def test_calibration_t_flag_from_results():
    from airglow.FPIprocess import _calibration_t_flag
    assert _calibration_t_flag({"reference": "laser"}, "zenith")[0] == 0
    assert _calibration_t_flag({"reference": "zenith"}, "zenith")[0] == 2          # pre-P10 npz: default_params
    fresh = {"reference": "zenith", "calibration_source": "history", "calibration_age_days": 12,
             "calibration_night": "20250101", "sky_center_status": "accepted"}
    assert _calibration_t_flag(fresh, "zenith")[0] == 1
    assert _calibration_t_flag(dict(fresh, calibration_age_days=400), "zenith")[0] == 2
    assert _calibration_t_flag(dict(fresh, center_break=True), "zenith")[0] == 2
    flag, note = _calibration_t_flag(dict(fresh, sky_center_status="low_contrast"), "zenith")
    assert flag == 2 and "no sky centre" in note


def test_no_laser_calibration_uses_history_and_sky_centre(monkeypatch):
    from airglow import FPIprocess
    inst = {"default_params": dict(PARAMS, center=(255.0, 260.0), I=1, B=1), "nominal_t": 0.5}
    cal = {"params": dict(PARAMS, b0=2.3), "center": [256.0, 261.0], "night": "20250101",
           "age_days": 4, "across_break": False}
    calls = []
    trend = {"t0": "2025-06-01 19:00:00", "t": [0.0, 3600.0], "x": [256.7, 256.9], "y": [261.1, 260.9],
             "windows": [{"t": 0.0, "n": 12, "x": 256.7, "y": 261.1, "peak": 1.0, "used": True}], "degree": 1}

    def fake_sky_center(fns, i, g, **k):
        calls.append(k)
        return {"center": (256.8, 261.0), "contrast_center": (256.8, 261.0), "contrast_ratio": 3.6,
                "circle_center": (257.0, 261.0), "circle_agreement_px": 0.1, "trend": trend,
                "n_images": 50, "accepted": True, "reason": None}
    monkeypatch.setattr(FPIprocess.sky_center, "sky_center", fake_sky_center)
    log = Log()
    import datetime
    monkeypatch.setitem(FPIprocess.fpiinfo._sky_center_offsets, "minime05",
                        [(datetime.datetime(2025, 1, 1), {"red": (0.3, -0.1), "red_circle": (0.5, -0.1),
                                                          "green": (0.0, 0.2)}, "test")])
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime05",
                                                 sky_line_tag="XR", dn=datetime.datetime(2025, 6, 1))
    assert out["default_params"]["b0"] == 2.3
    assert out["default_params"]["center"] == pytest.approx((256.5, 261.1))     # sky centre less the red offset
    assert "calibration centre (256.00, 261.00)" in log.text
    assert info["calibration_source"] == "history" and info["center_source"] == "sky"
    assert info["sky_center_offset"] == [0.3, -0.1] and info["sky_center_offset_measured"]
    assert calls[-1] == {"offset": (0.3, -0.1), "circle_offset": (0.5, -0.1)}
    # the time trend, corrected by the same offset, goes to ParameterFit
    assert out["center_trend"]["x"] == pytest.approx([256.4, 256.6]) and out["center_trend"]["y"] == pytest.approx([261.2, 261.0])
    assert info["center_trend"] == out["center_trend"] and info["center_trend_windows"][0]["used"]
    assert "Centre trend from 1 of 1 windows" in log.text
    assert info["center_disagreement_px"] == pytest.approx(np.hypot(0.5, 0.1)) and not info["center_break"]
    assert not log.warnings

    # green: its own offset; no circle offset measured, so that one is zero
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime05",
                                                 sky_line_tag="XG", dn=datetime.datetime(2025, 6, 1))
    assert out["default_params"]["center"] == pytest.approx((256.8, 260.8))
    assert calls[-1] == {"offset": (0.0, 0.2), "circle_offset": (0.0, 0.0)}
    assert not log.warnings

    # nothing measured (another instrument): sky centre used uncorrected, with a warning
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime99",
                                                 sky_line_tag="XG", dn=datetime.datetime(2025, 6, 1))
    assert out["default_params"]["center"] == (256.8, 261.0) and not info["sky_center_offset_measured"]
    assert log.warnings[0]["label"] == "warning:sky_center_offset"


def test_no_laser_calibration_without_history_warns(monkeypatch):
    from airglow import FPIprocess
    inst = {"default_params": dict(PARAMS, center=(255.0, 260.0), I=1, B=1), "nominal_t": 0.5}
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, None, [], log, log, "minime05")
    assert info["calibration_source"] == "default" and info["center_source"] == "default"
    assert log.warnings[0]["label"] == "warning:calibration_default"
    assert out["default_params"]["center"] == (255.0, 260.0)


# ---------------------------------------------------------------------------
# suspect laser nights and manual breaks
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("reasons, verdict", [
    ([], "ok"), (["laser_chi"], "ok"), (["jump_b0"], "flag"),
    (["laser_chi", "jump_cy"], "flag"), (["jump_a1", "jump_b0"], "flag"),
    (["jump_a1", "jump_b0", "jump_cx", "jump_cy"], "flag"),
    (["few_laser_images"], "refit"), (["center_scatter", "jump_a1"], "refit"),
    (["nonfinite_params"], "refit"), (["few_laser_images", "center_scatter"], "refit")])
def test_laser_verdict(reasons, verdict):
    assert ch.laser_verdict({"passed": not reasons, "reasons": reasons})[0] == verdict
    assert ch.laser_verdict(None)[0] == "ok"


@pytest.fixture
def manual_break(monkeypatch):
    monkeypatch.setattr(ch, "manual_breaks", lambda instrument: ["20250201"] if instrument == "minime05" else [])


def test_manual_break_starts_a_segment(manual_break):
    recs = build(stable(20, "20250101") + stable(10, "20250210"))   # gap 20-Jan .. 9-Feb, no centre move
    assert recs["20250210"]["break"] and recs["20250210"]["manual_break"]
    assert not any(r["break"] for d, r in recs.items() if d != "20250210")


def test_select_respects_a_manual_break_inside_a_gap(manual_break):
    recs = list(build(stable(20, "20250101") + stable(10, "20250210")).values())
    before = ch.select(recs, "uao", "20250125", search="nearest")      # before the break
    assert before["night"] == "20250120" and not before["across_break"]
    after = ch.select(recs, "uao", "20250205", search="nearest")       # after the break, no laser yet
    assert after["night"] == "20250210" and not after["across_break"]
    back = ch.select(recs, "uao", "20250205", search="backward")
    assert back["night"] == "20250120" and back["across_break"]
    assert ch.t_flag("history", back["age_days"], back["across_break"]) == 2


def test_fpiinfo_breaks_are_dates():
    import datetime
    from airglow import fpiinfo
    for instr in ("minime10", "minime12"):
        for d, note in fpiinfo.get_calibration_breaks(instr):
            assert isinstance(d, datetime.datetime) and note
    assert ch.manual_breaks("minime12") == ["20251120"]


# ---------------------------------------------------------------------------
# bracket check: the laser nights before and after an outage
# ---------------------------------------------------------------------------

def _outage(shift=None, gap_start="20250121", n_after=10, after_start="20250205"):
    """20 stable laser nights, an outage, then n_after more; shift: params changed after the outage."""
    after = stable(n_after, after_start)
    for r in after:
        for k, v in (shift or {}).items():
            if k in ("cx", "cy"):
                r["center"][0 if k == "cx" else 1] += v
            else:
                r["params"][k] += v
    return list(build(stable(20, "20250101") + after).values())


def test_bracket_consistent_when_nothing_changed():
    br = ch.bracket(_outage(), "uao", "20250128")
    assert br["before"] == "20250120" and br["after"] == "20250205" and br["gap_days"] == 16
    assert br["verdict"] == "consistent" and not br["reasons"]
    assert set(br["scores"]) == set(ch.BRACKET_PARAMS) and max(br["scores"].values()) < ch.BRACKET_MAX_MAD


def test_bracket_differs_when_the_instrument_changed():
    br = ch.bracket(_outage({"b0": 0.05, "cx": 1.5}), "uao", "20250128")
    assert br["verdict"] == "differ" and set(br["reasons"]) == {"b0", "cx"}
    assert br["scores"]["b0"] > ch.BRACKET_MAX_MAD and br["scores"]["a1"] < ch.BRACKET_MAX_MAD
    assert br["center_shift_px"] == pytest.approx(1.5, abs=0.1)


def test_bracket_small_centre_move_does_not_count():
    """A centre move of a few tenths of a px scores high (small scatter) but is not a change."""
    br = ch.bracket(_outage({"cy": 0.8}), "uao", "20250128")
    assert br["scores"]["cy"] > ch.BRACKET_MAX_MAD and br["center_shift_px"] < ch.BRACKET_CENTER_MIN_PX
    assert br["verdict"] == "consistent" and not br["reasons"]


def test_bracket_new_segment_after_an_automatic_break():
    """The next laser night lies past a centre jump (> BREAK_PX): needs a decision."""
    recs = _outage({"cx": 5.0})
    assert recs[20]["break"] and not recs[20]["manual_break"]       # 20250205 starts a new segment
    br = ch.bracket(recs, "uao", "20250128")
    assert br["verdict"] == "new_segment" and br["before"] == "20250120" and br["after"] == "20250205"
    assert br["center_shift_px"] == pytest.approx(5.0, abs=0.1) and "new_segment" in ch.NEEDS_DECISION
    cal = ch.select(recs, "uao", "20250128", search="nearest")      # still the night's own segment
    assert cal["night"] == "20250120" and cal["bracket"]["verdict"] == "new_segment"


def test_bracket_one_sided_and_unchecked():
    recs = _outage()
    assert ch.bracket(recs, "uao", "20250301")["verdict"] == "one_sided"           # nothing after
    assert ch.bracket(recs, "uao", "20241215")["verdict"] == "one_sided"           # nothing before
    few = list(build(stable(2, "20250101") + stable(2, "20250110")).values())
    assert ch.bracket(few, "uao", "20250105")["verdict"] == "unchecked"


def test_bracket_stops_at_a_manual_break(manual_break):
    recs = _outage({"b0": 0.05}, after_start="20250210")
    br = ch.bracket(recs, "uao", "20250125")                    # before the 2025-02-01 break: decided by hand
    assert br["verdict"] == "one_sided" and br["before"] == "20250120" and br["after"] is None
    raw = ch.bracket(recs, "uao", "20250125", use_manual_breaks=False)
    assert raw["verdict"] == "differ" and raw["after"] == "20250210"


def test_select_nearest_carries_the_bracket():
    recs = _outage({"b0": 0.05})
    cal = ch.select(recs, "uao", "20250123", search="nearest")
    assert cal["night"] == "20250120" and cal["bracket"]["verdict"] == "differ"
    assert "bracket" not in ch.select(recs, "uao", "20250123", search="backward")


def test_t_flag_bracket_differ():
    assert ch.t_flag("history", 5, False, False, True, bracket_differ=False) == 1
    assert ch.t_flag("history", 5, False, False, True, bracket_differ=True) == 2
    from airglow.FPIprocess import _calibration_t_flag
    res = {"reference": "zenith", "calibration_source": "history", "calibration_age_days": 3,
           "calibration_night": "20250120", "sky_center_status": "accepted",
           "calibration_bracket": {"verdict": "differ", "reasons": ["b0"]}}
    flag, note = _calibration_t_flag(res, "zenith")
    assert flag == 2 and "lasers before/after differ" in note
    assert _calibration_t_flag(dict(res, calibration_bracket={"verdict": "consistent"}), "zenith")[0] == 1
    assert _calibration_t_flag(dict(res, calibration_bracket={"verdict": "new_segment"}), "zenith")[0] == 2
    assert _calibration_t_flag(dict(res, calibration_bracket={"verdict": "one_sided"}), "zenith")[0] == 1


def test_no_laser_calibration_warns_when_the_bracket_differs():
    from airglow import FPIprocess
    inst = {"default_params": dict(PARAMS, center=(255.0, 260.0), I=1, B=1), "nominal_t": 0.5}
    cal = {"params": dict(PARAMS), "center": [255.0, 260.0], "night": "20250120", "age_days": 3,
           "across_break": False,
           "bracket": {"before": "20250120", "after": "20250205", "gap_days": 16, "verdict": "differ",
                       "reasons": ["b0"], "scores": {"b0": 12.0}}}
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, cal, [], log, log, "minime05")
    assert info["calibration_bracket"]["verdict"] == "differ"
    assert "before 20250120, after 20250205 (16 days apart): differ (scores b0 12.0)" in log.text
    assert [w["label"] for w in log.warnings] == ["warning:calibration_bracket"]


def test_calibration_override(monkeypatch):
    import datetime
    from airglow import fpiinfo
    monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05",
                        [(datetime.datetime(2025, 1, 21), datetime.datetime(2025, 2, 4), "20250205", "test")])
    assert fpiinfo.get_calibration_override("minime05", "20250125") == ("20250205", "test")
    assert fpiinfo.get_calibration_override("minime05", "20250205") is None
    assert fpiinfo.get_calibration_override("minime99", "20250125") is None
    s3 = FakeS3()
    for r in _outage({"b0": 0.05}):
        ch.put_record(s3, "b", r)
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250123", search="nearest")
    assert cal["night"] == "20250205" and cal["age_days"] == 13
    assert cal["bracket"]["verdict"] == "override" and cal["bracket"]["note"] == "test"
    # without the override, the nearest night, and the bracket says they differ
    monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05", [])
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250123", search="nearest")
    assert cal["night"] == "20250120" and cal["bracket"]["verdict"] == "differ"



@pytest.mark.parametrize("br, nights, action", [
    (None, None, None),
    ({"verdict": "consistent"}, 2, None),
    ({"verdict": "one_sided"}, 30, None),
    ({"verdict": "override"}, 30, None),
    ({"verdict": "new_segment", "center_shift_px": 4.0}, 1, "decide"),
    ({"verdict": "differ", "center_shift_px": 0.4}, 1, "review"),
    ({"verdict": "differ", "center_shift_px": 0.4}, 4, "review"),
    ({"verdict": "differ", "center_shift_px": 0.4}, 5, "decide"),
    ({"verdict": "differ", "center_shift_px": 0.4}, None, "decide"),       # length unknown
    ({"verdict": "differ", "center_shift_px": 9.9}, 1, "decide"),          # centre jumped
])
def test_bracket_action(br, nights, action):
    assert ch.bracket_action(br, nights) == action


def test_calibration_override_keywords_and_string_dates(monkeypatch):
    from airglow import fpiinfo
    s3 = FakeS3()
    for r in _outage({"b0": 0.05}):
        ch.put_record(s3, "b", r)
    after = ch.bracket(_outage({"b0": 0.05}), "uao", "20250123")["after"]   # first passed night after the jump gate
    assert after > "20250205"
    for word, night in (("before", "20250120"), ("after", after), ("nearest", "20250120")):
        monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05", [("20250121", "20250204", word, "checked")])
        assert fpiinfo.get_calibration_override("minime05", "20250123") == (word, "checked")
        cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250123", search="nearest")
        br = cal["bracket"]
        assert cal["night"] == night and br["verdict"] == "override" and br["automatic"] == "differ"
        assert (br["before"], br["after"], br["note"]) == ("20250120", after, "checked")
        assert ch.bracket_action(br, 2) is None
    from airglow.FPIprocess import _calibration_t_flag
    res = {"reference": "zenith", "calibration_source": "history", "calibration_age_days": 3,
           "calibration_night": "20250120", "sky_center_status": "accepted", "calibration_bracket": br}
    assert _calibration_t_flag(res, "zenith")[0] == 1                       # decided: no longer T2
    monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05", [("20250301", "20250310", "after", "x")])
    with pytest.raises(ValueError, match="no such laser night"):            # nothing after
        ch.find_calibration(s3, "b", "minime05", "uao", "20250305", search="nearest")


def test_find_calibration_nearest_with_no_later_records():
    """The live edge: more than 20 laser nights before, none after (was an IndexError)."""
    s3 = FakeS3()
    for r in build(stable(30, "20250101")).values():
        ch.put_record(s3, "b", r)
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250205", search="nearest")
    assert cal["night"] == "20250130" and cal["bracket"]["verdict"] == "one_sided"



def test_override_marked_t2(monkeypatch):
    from airglow import fpiinfo
    from airglow.FPIprocess import _calibration_t_flag
    s3 = FakeS3()
    for r in _outage({"b0": 0.05}):
        ch.put_record(s3, "b", r)
    monkeypatch.setitem(fpiinfo._calibration_overrides, "minime05",
                        [("20250121", "20250204", "nearest", "cause unknown", 2)])
    assert fpiinfo.get_calibration_override("minime05", "20250123") == ("nearest", "cause unknown")
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250123", search="nearest")
    assert cal["bracket"]["t_flag"] == 2 and ch.bracket_t2(cal["bracket"])
    res = {"reference": "zenith", "calibration_source": "history", "calibration_age_days": 3,
           "calibration_night": cal["night"], "sky_center_status": "accepted", "calibration_bracket": cal["bracket"]}
    flag, note = _calibration_t_flag(res, "zenith")
    assert flag == 2 and "chosen by hand, cause unknown" in note


def test_real_overrides_are_well_formed():
    """fpiinfo._calibration_overrides: dates in order, a known calibration choice, a note, T flag 2 or absent."""
    from airglow import fpiinfo
    for instr in fpiinfo._calibration_overrides:
        entries = fpiinfo.get_calibration_overrides(instr)
        for first, last, cal, note, flag in entries:
            assert first <= last and note and flag in (None, 2)
            assert cal in ("before", "after", "nearest") or (len(cal) == 8 and cal.isdigit())
        spans = sorted((a, b) for a, b, *_ in entries)
        assert all(b1 < a2 for (_, b1), (a2, _) in zip(spans, spans[1:])), f"{instr}: overlapping overrides"


def test_minime10_ccd_failure_flagged_bad():
    """No fringes 2024-08-02 to 08-15 (CCD failing before the September replacement): winds and temperatures bad."""
    import datetime
    from airglow import fpiinfo
    for d, flags in ((datetime.datetime(2024, 8, 1), [0, 0]), (datetime.datetime(2024, 8, 2), [2, 2]),
                     (datetime.datetime(2024, 8, 15), [2, 2]), (datetime.datetime(2024, 8, 16), [0, 0])):
        assert fpiinfo.get_bad_data_flags("minime10", d) == flags


def test_find_calibration_bracket_sees_past_failed_laser_nights():
    """The bracket's scatter comes from BRACKET_WINDOW passed nights on each side,
    even when the nearest 20 records failed the gate (it was 'one_sided' before)."""
    failing = [make_rec(d, n_laser=2) for d in dates(22, "20250210")]
    recs = list(build(stable(40, "20250101") + failing + stable(30, "20250304")).values())
    assert all(ch.laser_verdict(r["gate"])[0] == "refit" for r in recs if r["date"] in dates(22, "20250210"))
    s3 = FakeS3()
    for r in recs:
        ch.put_record(s3, "b", r)
    cal = ch.find_calibration(s3, "b", "minime05", "uao", "20250301", search="nearest")
    full = ch.bracket(recs, "uao", "20250301", "minime05")
    assert cal["bracket"]["before"] == "20250209" and cal["bracket"]["verdict"] == full["verdict"] == "consistent"
    assert cal["bracket"]["scores"] == full["scores"]
