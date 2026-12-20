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
    ("history", 365, False, False, True, 1),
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


def test_sky_center_uses_circles_checked_by_contrast(monkeypatch):
    img = rings(shape=(300, 300), center=(151.3, 148.6), period=1500.0)
    inst = {"N": 80, "N0": 0, "N1": 80}
    monkeypatch.setattr(sc, "stack_images", lambda fns: (img, 20))
    out = sc.sky_center(["a"] * 20, inst, (150, 150))
    assert out["accepted"] and out["reason"] is None
    assert np.hypot(out["center"][0] - 151.3, out["center"][1] - 148.6) < 0.1
    assert out["contrast_center"] is not None
    # FindCenter far from the contrast estimate (a failed circle fit): not accepted
    monkeypatch.setattr(sc, "circle_center", lambda im: (158.0, 148.6))
    out = sc.sky_center(["a"] * 20, inst, (150, 150))
    assert not out["accepted"] and out["reason"] == "methods_disagree" and out["center"] == (158.0, 148.6)
    assert out["agreement_px"] == pytest.approx(6.7, abs=0.15)


def test_sky_center_compares_corrected_estimates(monkeypatch):
    """Each estimate less its own offset from the laser centre must agree within agree_px."""
    monkeypatch.setattr(sc, "stack_images", lambda fns: (np.zeros((4, 4)), 20))
    monkeypatch.setattr(sc, "find_center", lambda img, ins, g: ((99.6, 100.1), 1.0, 3.5))   # contrast: -0.4 px bias
    monkeypatch.setattr(sc, "circle_center", lambda img: (100.1, 100.3))                    # FindCenter: +0.1, +0.2
    out = sc.sky_center(["a"] * 20, {}, (100, 100))                                         # 0.54 px apart raw
    assert not out["accepted"] and out["agreement_px"] == pytest.approx(np.hypot(0.5, 0.2))
    out = sc.sky_center(["a"] * 20, {}, (100, 100), offset=(0.1, 0.2), contrast_offset=(-0.4, 0.0))
    assert out["accepted"] and out["agreement_px"] == pytest.approx(0.0, abs=1e-9)
    assert out["center"] == (100.1, 100.3)                       # returned uncorrected; choose_center corrects it
    # a failed FindCenter is still caught after the correction
    monkeypatch.setattr(sc, "circle_center", lambda img: (100.9, 100.6))
    out = sc.sky_center(["a"] * 20, {}, (100, 100), offset=(0.1, 0.2), contrast_offset=(-0.4, 0.0))
    assert not out["accepted"] and out["reason"] == "methods_disagree"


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

    def fake_sky_center(fns, i, g, **k):
        calls.append(k)
        return {"center": (256.8, 261.0), "contrast_center": (256.5, 261.0), "contrast_ratio": 3.6,
                "n_images": 50, "agreement_px": 0.1, "accepted": True, "reason": None}
    monkeypatch.setattr(FPIprocess.sky_center, "sky_center", fake_sky_center)
    log = Log()
    import datetime
    monkeypatch.setitem(FPIprocess.fpiinfo._sky_center_offsets, "minime05",
                        [(datetime.datetime(2025, 1, 1), {"red": (0.3, -0.1), "red_contrast": (-0.2, 0.0),
                                                          "green": (0.0, 0.2)}, "test")])
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime05",
                                                 sky_line_tag="XR", dn=datetime.datetime(2025, 6, 1))
    assert out["default_params"]["b0"] == 2.3
    assert out["default_params"]["center"] == pytest.approx((256.5, 261.1))     # sky centre less the red offset
    assert "calibration centre (256.00, 261.00)" in log.text
    assert info["calibration_source"] == "history" and info["center_source"] == "sky"
    assert info["sky_center_offset"] == [0.3, -0.1] and info["sky_center_offset_measured"]
    # both offsets measured: the check compares corrected estimates, with the tight limit
    assert calls[-1] == {"agree_px": 0.5, "offset": (0.3, -0.1), "contrast_offset": (-0.2, 0.0)}
    assert info["sky_center_contrast_offset"] == [-0.2, 0.0] and info["sky_center_agree_limit_px"] == 0.5
    assert info["center_disagreement_px"] == pytest.approx(np.hypot(0.5, 0.1)) and not info["center_break"]
    assert not log.warnings

    # green: the sky offset is applied, but without a contrast offset the check is uncorrected and wider
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime05",
                                                 sky_line_tag="XG", dn=datetime.datetime(2025, 6, 1))
    assert out["default_params"]["center"] == pytest.approx((256.8, 260.8))
    assert calls[-1] == {"agree_px": 0.75, "offset": (0.0, 0.0), "contrast_offset": (0.0, 0.0)}
    assert not log.warnings

    # nothing measured (another instrument): sky centre used uncorrected, with a warning
    log = Log()
    out, info = FPIprocess._no_laser_calibration(inst, cal, ["f"] * 50, log, log, "minime10",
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
