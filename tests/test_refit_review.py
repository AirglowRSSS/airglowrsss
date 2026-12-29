"""Tests for the v1 / v2 review helpers (airglow/refit_review.py)."""
import datetime
import json
import os

import matplotlib
import numpy as np

matplotlib.use("Agg")

from airglow import calibration_history as ch  # noqa: E402
from airglow import refit_review as rr  # noqa: E402


def results(n=10, T0=900.0, start=datetime.datetime(2025, 11, 13, 19), laser=True, prefix="CVO_XR"):
    times = [start + datetime.timedelta(minutes=20 * i) for i in range(n)]
    out = {"T": np.full(n, T0) + np.arange(n), "sigma_T": np.full(n, 10.0), "LOSwind": np.arange(n, dtype=float),
           "sigma_LOSwind": np.full(n, 2.0), "temp_quality_flag": np.zeros(n), "wind_quality_flag": np.zeros(n),
           "skyI": np.ones(n), "direction": ["Zenith", "North"] * (n // 2), "sky_times": times,
           "sky_fns": [f"/x/{prefix}_{t:%Y%m%d_%H%M%S}.hdf5" for t in times], "reference": "laser"}
    if laser:
        lt = [start + datetime.timedelta(minutes=30 * i) for i in range(4)]
        out.update(laser_fns=[f"/x/CVO_L_{t:%Y%m%d_%H%M%S}.hdf5" for t in lt], laser_times=lt,
                   center_pixel=np.array([[250.0 + i, 260.0] for i in range(4)]), laser_chisqr=np.ones(4),
                   laser_value={"t": np.array([0.0128, 0.0128 + 1e-9, 0.0128, 0.0128]), "alpha": np.ones(4),
                                "I": np.ones(4), "B": np.ones(4), "R": np.ones(4)})
    return out


def save(root, key, res):
    path = os.path.join(root, key)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    np.savez(path, FPI_Results=np.array([res], dtype=object))


def bucket(tmp_path):
    """A rewritten night (20251113, v1 backup), a night not rewritten
    (20251110) and a green file for the rewritten night."""
    root = str(tmp_path / "bucket")
    old = results()
    new = dict(results(T0=850.0), processing_version="2.0", reference="zenith", calibration_night="20251110")
    save(root, "results_previous/v1/2025/minime10_cvo_20251113_xr.npz", old)
    save(root, "results/2025/minime10_cvo_20251113_xr.npz", new)
    save(root, "results/2025/minime10_cvo_20251113_xg.npz", results(prefix="CVO_XG"))
    save(root, "results/2025/minime10_cvo_20251110_xr.npz", results(T0=870.0))
    return rr.LocalSource(root)


def test_load_pair_finds_the_backup_of_a_rewritten_night(tmp_path):
    src = bucket(tmp_path)
    p = rr.load_pair(src, "minime10", "20251113", "red", str(tmp_path / "c"))
    assert p["rewritten"] and p["key"].endswith("_xr.npz")
    assert p["old"]["reference"] == "laser" and p["new"]["reference"] == "zenith"
    q = rr.load_pair(src, "minime10", "20251110", "red", str(tmp_path / "c"))
    assert not q["rewritten"] and q["old"] is None and q["new"] is not None
    assert rr.load_pair(src, "minime10", "20251110", "green", str(tmp_path / "c"))["key"] is None


def test_current_file_is_not_served_from_the_cache(tmp_path):
    """A night rewritten after a first look must show the new file."""
    src = bucket(tmp_path)
    cache = str(tmp_path / "c")
    rr.load_pair(src, "minime10", "20251110", "red", cache)
    save(src.root, "results/2025/minime10_cvo_20251110_xr.npz", dict(results(T0=700.0), processing_version="2.0"))
    p = rr.load_pair(src, "minime10", "20251110", "red", cache)
    assert p["new"]["processing_version"] == "2.0" and p["new"]["T"][0] == 700.0


def test_matched_pairs_images_by_file_name():
    old, new = results(), results()
    for k in ("T", "sigma_T", "LOSwind", "sigma_LOSwind", "temp_quality_flag", "wind_quality_flag", "skyI"):
        new[k] = new[k][3:]
    new["sky_fns"], new["sky_times"], new["direction"] = new["sky_fns"][3:], new["sky_times"][3:], new["direction"][3:]
    a, b = rr.matched(old, new)
    assert list(a) == list(range(3, 10)) and list(b) == list(range(7))
    assert rr.matched(old, None)[0].size == 0


def test_nightly_uses_flag_below_2_and_max_sigma():
    r = results(n=6)
    r["temp_quality_flag"] = np.array([0, 1, 2, 2, 0, 0])
    r["sigma_T"] = np.array([10, 10, 10, 10, 80, 10.0])
    s = rr.nightly(r)
    assert s["n_used"] == 4 and np.isclose(s["T2_frac"], 2 / 6)
    assert rr.nightly(r, max_sigma=50)["n_used"] == 3


def test_range_table_marks_rewritten_nights_and_the_change(tmp_path):
    src = bucket(tmp_path)
    t = rr.range_table(src, "minime10", "red", "20251113", "20251113", str(tmp_path / "c"), pad_days=5)
    assert list(t.date) == ["20251110", "20251113"]
    assert list(t.rewritten) == [False, True] and list(t.in_range) == [False, True]
    assert np.isclose(t.set_index("date").dT_median["20251113"], -50.0)
    rr.plot_range(t, "x", "20251113", "20251113")


def test_plots_run_with_and_without_a_backup(tmp_path):
    src = bucket(tmp_path)
    p = rr.load_pair(src, "minime10", "20251113", "red", str(tmp_path / "c"))
    rr.plot_night(p["old"], p["new"])
    assert rr.plot_night_diff(p["old"], p["new"]) is not None
    q = rr.load_pair(src, "minime10", "20251110", "red", str(tmp_path / "c"))
    rr.plot_night(q["old"], q["new"])
    assert rr.plot_night_diff(q["old"], q["new"]) is None


def test_laser_series_lines_up_with_the_raw_images():
    r = results()
    files = [os.path.basename(f) for f in r["laser_fns"]]
    s = rr._laser_series(r, ["CVO_L_19990101_000000.hdf5"] + files)
    assert np.isnan(s["cx"][0]) and list(s["cx"][1:]) == [250.0, 251.0, 252.0, 253.0]
    assert np.isclose(s["dt_nm"][2], 1.0)
    assert rr._laser_series(results(laser=False), files) == {}


def test_raw_keys_keep_the_night_from_noon_to_noon_by_kind(tmp_path):
    root = tmp_path / "bucket"
    names = {"20251112": ["CVO_L_20251112_230000.hdf5"],
             "20251113": ["CVO_L_20251113_110000.hdf5", "CVO_L_20251113_180000.hdf5", "CVO_XR_20251113_190000.hdf5",
                          "CVO_XG_20251113_190100.hdf5", "CVO_B_20251113_170000.hdf5"],
             "20251114": ["CVO_L_20251114_050000.hdf5", "CVO_L_20251114_130000.hdf5"]}
    for d, fs in names.items():
        folder = root / "fpi" / "minime10" / "cvo" / "2025" / d
        folder.mkdir(parents=True)
        for f in fs:
            (folder / f).write_bytes(b"")
    k = rr.raw_keys(rr.LocalSource(str(root)), "minime10", "20251113")
    assert [os.path.basename(x) for x in k["laser"]] == ["CVO_L_20251113_180000.hdf5", "CVO_L_20251114_050000.hdf5"]
    assert [os.path.basename(x) for x in k["red"]] == ["CVO_XR_20251113_190000.hdf5"]
    assert [os.path.basename(x) for x in k["green"]] == ["CVO_XG_20251113_190100.hdf5"]


def test_local_source_serves_the_calibration_history(tmp_path):
    root = tmp_path / "bucket"
    rec = {"instrument": "minime10", "site": "cvo", "date": "20251110", "center": [250, 260],
           "params": {"a1": 0.1, "b0": 2.0, "t": 0.0128}, "gate": {"passed": True}, "break": False}
    key = ch.record_key("minime10", "cvo", "20251110")
    (root / os.path.dirname(key)).mkdir(parents=True)
    (root / key).write_text(json.dumps(rec))
    src = rr.LocalSource(str(root))
    recs = rr.history_records(src, "minime10", "20251101", "20251130")
    assert [r["date"] for r in recs] == ["20251110"]
    assert ch.get_record(src.client, src.bucket, "calibration/minime10/2025/none.json") is None
    rr.plot_history(recs, "minime10", "20251101", "20251130", ["20251110"])


def test_browse_renders_each_step_and_survives_a_bad_image(monkeypatch):
    import IPython.display
    import matplotlib.pyplot as plt
    import pandas as pd
    import pytest
    w = pytest.importorskip("ipywidgets")
    shown = []
    monkeypatch.setattr(IPython.display, "display", lambda *a, **k: shown.extend(a))

    def fake_draw(table, i, kind, pair=None):
        if i == 2:
            raise OSError("truncated file")
        fig = plt.figure(figsize=(1 + i, 1))
        return fig

    monkeypatch.setattr(rr, "draw_image", fake_draw)
    table = pd.DataFrame({"file": ["a", "b", "c"]})
    rr.browse(table, "laser")
    box = shown[-1]
    controls, status, image = box.children
    slider = controls.children[-1]
    first = image.value
    assert first[:2] == b"\xff\xd8" and "1/3: a" in status.value
    slider.value = 2
    assert image.value != first and "2/3: b" in status.value
    slider.value = 3
    assert "truncated file" in status.value and "3/3: c" in status.value


def test_browse_output_mode(monkeypatch):
    import IPython.display
    import matplotlib.pyplot as plt
    import pandas as pd
    import pytest
    pytest.importorskip("ipywidgets")
    shown = []
    monkeypatch.setattr(IPython.display, "display", lambda *a, **k: shown.extend(a))
    monkeypatch.setattr(rr, "draw_image", lambda table, i, kind, pair=None: plt.figure(figsize=(1, 1)))
    rr.browse(pd.DataFrame({"file": ["a", "b"]}), "red", mode="output")
    box = next(x for x in shown if hasattr(x, "children"))
    controls, status, view = box.children
    controls.children[-1].value = 2
    assert "2/2: b" in status.value and type(view).__name__ == "Output"


def test_difference_axes_follow_the_bulk_not_the_outliers():
    old, new = results(n=40), results(n=40)
    new["LOSwind"] = old["LOSwind"] + np.r_[np.full(38, 3.0), 400.0, -350.0]
    fig = rr.plot_night_diff(old, new)
    lo, hi = fig.axes[1].get_ylim()
    assert lo <= 0 < 3 < hi < 50
    assert "2 beyond the axis" in fig.axes[1].get_title(loc="left")


def test_contact_sheet_runs_without_widgets(tmp_path, monkeypatch):
    import pandas as pd
    from airglow import FPI

    class Img(np.ndarray):
        pass
    img = np.random.default_rng(0).normal(100, 5, (64, 64)).view(Img)
    img.info = {}
    monkeypatch.setattr(FPI, "ReadIMG", lambda path: img)
    r = results(n=4)
    t = pd.DataFrame({"file": [os.path.basename(f) for f in r["sky_fns"]] + ["CVO_XR_x.hdf5"], "path": "x",
                      "time": list(r["sky_times"]) + [r["sky_times"][-1]], "p999": 120.0})
    fig = rr.contact_sheet(t, "red", {"new": r}, ncols=3)
    titles = [a.get_title() for a in fig.axes if a.get_title()]
    assert len(titles) == 5 and "not in fit" in titles[-1] and "T 900" in titles[0]
    assert rr.render_png(fig, dpi=30, fmt="jpeg")[:2] == b"\xff\xd8"


def test_blank_laser_images_have_no_rings_and_no_centre(monkeypatch):
    from airglow import FPI

    class Img(np.ndarray):
        pass

    def read(path):
        rng = np.random.default_rng(1)
        a = rng.normal(300, 3, (80, 80))
        if path == "rings":
            y, x = np.mgrid[:80, :80]
            a += 250 * (np.cos(np.hypot(x - 40, y - 40) / 3) > 0.9)
        a = a.view(Img)
        a.info = {"LocalTime": datetime.datetime(2024, 9, 1, 21)}
        return a

    monkeypatch.setattr(FPI, "ReadIMG", read)
    monkeypatch.setattr(FPI, "FindCenter", lambda a: (40.0, 40.0))
    t = rr.image_table(["rings", "blank"], laser=True)
    assert list(t.rings) == [True, False]
    assert t.cx[0] == 40.0 and np.isnan(t.cx[1])


def test_center_function_follows_each_fit_choice():
    r = results()
    r["laser_times"] = [datetime.datetime(2025, 11, 13, 19) + datetime.timedelta(minutes=30 * i) for i in range(4)]
    r["center_pixel"] = np.array([[250.0 + i, 260.0 - i] for i in range(4)])
    f, source = rr.center_function(r)               # laser reference, 4 images: degree 0 = mean
    assert "degree 0" in source and np.allclose(f(r["laser_times"][0]), (251.5, 258.5))
    z = dict(results(laser=False), reference="zenith",
             center_trend={"t0": "2025-11-13 19:00:00", "t": [0, 3600], "x": [250, 252], "y": [260, 260]})
    f, source = rr.center_function(z)
    assert source == "sky-fringe centre trend"
    assert np.allclose(f(datetime.datetime(2025, 11, 13, 19, 30)), (251, 260))
    assert np.allclose(f(datetime.datetime(2025, 11, 14, 3)), (252, 260))     # held at the end
    c = dict(results(laser=False), reference="zenith", center_used=[255.0, 248.0], center_source="history")
    names, source = rr.fit_centers(c)
    assert set(names.values()) == {(255.0, 248.0)} and "history" in source
    assert rr.center_function(dict(results(laser=False), reference="zenith"))[0] is None


def test_wind_panels_ignore_outliers():
    old, new = results(n=40), results(n=40)
    new["LOSwind"] = np.r_[np.linspace(-60, 60, 38), 1100.0, -900.0]
    fig = rr.plot_night(old, new)
    lo, hi = fig.axes[3].get_ylim()           # row 2 (wind), first column; shared with the second
    assert -200 < lo < -50 and 50 < hi < 200
    assert any("2 beyond the axis" in t.get_text() for t in fig.axes[3].texts)


def test_rings_threshold_matches_fpi():
    from airglow import FPI
    assert rr.RING_CONTRAST_MIN == FPI.LAS_CONTRAST_THRESH


def test_laser_panels_ignore_a_failed_frame_fit(monkeypatch):
    import pandas as pd
    from airglow import FPI

    class Img(np.ndarray):
        pass
    img = np.random.default_rng(0).normal(300, 3, (64, 64)).view(Img)
    img.info = {}
    monkeypatch.setattr(FPI, "ReadIMG", lambda path: img)
    r = results()
    r["laser_value"]["I"] = np.array([300.0, 310.0, -1.1e6, 305.0])
    files = [os.path.basename(f) for f in r["laser_fns"]]
    t = pd.DataFrame({"file": files, "path": "x", "time": r["laser_times"], "p999": 600.0, "median": 300.0,
                      "contrast": 300.0, "rings": True, "cx": 250.0, "cy": 260.0, "exposure": 30, "az": 0, "ze": 0,
                      "ccd_temp": -60})
    fig = rr.draw_image(t, 0, "laser", {"new": r})
    ax = next(a for a in fig.axes if a.get_ylabel().startswith("fringe I"))
    lo, hi = ax.get_ylim()
    assert lo > -1000 and any("off scale" in x.get_text() for x in ax.texts)
