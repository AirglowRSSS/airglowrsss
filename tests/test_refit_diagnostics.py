"""Tests for the refit notebook's diagnostics (airglow/refit_diagnostics.py)."""
import io
import json
import os
import subprocess

import numpy as np

from airglow import calibration_history as ch
from airglow import refit, refit_diagnostics as rd


def _res(T, sT, reference="laser", tq=None, **extra):
    T = np.asarray(T, float)
    out = {"T": T, "sigma_T": np.asarray(sT, float), "reference": reference,
           "temp_quality_flag": np.asarray(tq if tq is not None else np.zeros(len(T)), float)}
    out.update(extra)
    return out


def _npz_bytes(res):
    buf = io.BytesIO()
    np.savez(buf, FPI_Results=np.array(res, dtype=object))
    return buf.getvalue()


class FakeSource:
    """Just enough of refit.S3Source: list() and download() over a dict of bytes."""
    results_path = "results"

    def __init__(self, objects):
        self.objects = objects
        self.downloads = 0

    def list(self, prefix):
        return sorted(k for k in self.objects if k.startswith(prefix))

    def download(self, key, path, missing_ok=False):
        if key not in self.objects:
            if missing_ok:
                return None
            raise KeyError(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(self.objects[key])
        self.downloads += 1
        return path


def test_nightly_T_uses_only_precise_finite_samples():
    r = _res([900, 1000, np.nan, 5000], [10, 20, 10, 400])
    t = rd.nightly_T(r)
    assert t == {"median": 950.0, "n": 2, "n_total": 4}
    assert np.isnan(rd.nightly_T(_res([1000], [400]))["median"])
    assert np.isnan(rd.nightly_T({})["median"])


def test_fit_health_counts_and_provenance():
    r = _res([900, 1000, np.nan], [10, 80, np.nan], tq=[0, 1, 2], reference="zenith",
             LOSwind=[1, np.nan, 3], sigma_fit_LOSwind=[5, 6, 7], skyI=[1, 2, 3],
             sky_ccd_temperature=[-70, -69, -71], Clouds={"mean": [-30, -20, np.nan]},
             calibration_source="history", calibration_night="20250719", calibration_age_days=100,
             center_source="sky", center_disagreement_px=4.0, doppler_zero_status="ok")
    h = rd.fit_health(r)
    assert h["n_samples"] == 3 and h["T_finite"] == 2 and h["wind_finite"] == 2
    assert h["T012"] == [1, 1, 1]
    assert h["frac_sigma_T_lt_max"] == 0.5
    assert h["ccd_temp_max"] == -69 and h["cloud_median"] == -25
    assert h["calibration_night"] == "20250719" and h["center_disagreement_px"] == 4.0
    # a result missing most keys still summarises
    assert rd.fit_health({})["n_samples"] == 0


def test_flag_log_lines_filters_and_limits():
    text = "\n".join(["Opened image", "\t\tManual Wind Flag: 0", "Calibration: history -> T1",
                      "<BADDOPPLERREF> no trustworthy zenith", "Created plots"])
    assert rd.flag_log_lines(text) == ["Manual Wind Flag: 0", "Calibration: history -> T1",
                                       "<BADDOPPLERREF> no trustworthy zenith"]
    assert len(rd.flag_log_lines("flag\n" * 100, limit=5)) == 5
    assert rd.flag_log_lines(None) == []


def test_flag_log_lines_reads_the_latest_reflag():
    fit = "".join(f"L{i}.hdf5 center: 250.00, 251.00\n" for i in range(80)) + "Calibration: laser -> T0\n"
    reflag = ("Rerunning processing to obtain new cloud and temperature data, and updating plots.\n"
              "Calibration: laser suspect (jump_a1) -> T1\n")
    assert rd.flag_log_lines(fit + reflag) == ["Calibration: laser suspect (jump_a1) -> T1"]
    assert rd.calibration_line(fit + reflag) == "Calibration: laser suspect (jump_a1) -> T1"
    assert rd.calibration_line("") is None


def test_same_values_compares_winds_not_flags():
    old = {"LOSwind": [1.0, np.nan, 3.0], "wind_quality_flag": [0, 0, 0]}
    assert rd.same_values(old, dict(old, wind_quality_flag=[1, 1, 1]), "LOSwind")
    # same flags, different winds
    assert not rd.same_values(old, dict(old, LOSwind=[1.0, np.nan, 4.0]), "LOSwind")
    assert not rd.same_values({}, {}, "LOSwind")


def test_expected_T_flag():
    assert rd.expected_T_flag("ok") == 0
    assert rd.expected_T_flag("flag") == 1
    assert rd.expected_T_flag("refit") is None


def test_neighbour_series_and_offset(tmp_path):
    objs = {}
    for date, ref, T in [("20251225", "laser", 1000), ("20251226", "laser", 1010),
                         ("20251227", "zenith", 1200), ("20251228", "laser", 900),
                         ("20251230", "laser", 1020)]:
        objs[f"results/2025/minime12_blo_{date}_xr.npz"] = _npz_bytes(_res([T, T], [10, 10], reference=ref))
        objs[f"results/2025/minime12_blo_{date}_xg.npz"] = _npz_bytes(_res([T - 100, T - 100], [10, 10], reference=ref))
    objs["results/2025/minime12_blo_20251201_xr.npz"] = _npz_bytes(_res([1], [1]))      # outside the span
    objs["results/2025/minime05_uao_20251226_xr.npz"] = _npz_bytes(_res([1], [1]))      # other instrument
    src = FakeSource(objs)
    red = rd.neighbour_series(src, "minime12", "red", "20251228", 3, str(tmp_path))
    assert [s["date"] for s in red] == ["20251225", "20251226", "20251227", "20251228", "20251230"]
    assert [s["median"] for s in red] == [1000, 1010, 1200, 900, 1020]
    assert red[2]["reference"] == "zenith"
    green = rd.neighbour_series(src, "minime12", "green", "20251228", 3, str(tmp_path))
    assert [s["median"] for s in green][0] == 900
    # target night excluded, zenith neighbour excluded: median(1000, 1010, 1020) = 1010
    off, n = rd.offset_vs_neighbours(red, "20251228", 900)
    assert (off, n) == (-110.0, 3)
    off_all, n_all = rd.offset_vs_neighbours(red, "20251228", 900, laser_only=False)
    assert n_all == 4 and off_all == 900 - np.median([1000, 1010, 1200, 1020])
    assert np.isnan(rd.offset_vs_neighbours([], "20251228", 900)[0])


def test_gate_and_history_tables():
    def rec(date, reasons, passed, centre=(250.0, 251.0)):
        return {"instrument": "minime12", "site": "blo", "date": date, "params": {"a1": 0.02, "b0": 2.0},
                "center": list(centre), "n_laser": 40, "laser_chi": 50.0, "center_std": 0.03,
                "gate": {"passed": passed, "reasons": reasons}, "break": False}

    class Client:
        def __init__(self, recs):
            self.recs = {f"calibration/minime12/{r['date'][:4]}/minime12_blo_{r['date']}.json": json.dumps(r).encode()
                         for r in recs}

        def list_objects_v2(self, Bucket, Prefix, **kw):
            return {"Contents": [{"Key": k} for k in sorted(self.recs) if k.startswith(Prefix)], "IsTruncated": False}

        def get_object(self, Bucket, Key):
            return {"Body": io.BytesIO(self.recs[Key])}

    recs = [rec("20251226", [], True), rec("20251227", ["jump_a1", "jump_b0"], False),
            rec("20251228", ["few_laser_images"], False), rec("20251229", ["laser_chi"], False)]
    src = FakeSource({})
    src.client, src.bucket = Client(recs), "b"
    g = rd.gate_table(src, "minime12", ["20251226", "20251227", "20251228", "20251229", "20251230"])
    by = g.set_index("date")
    assert by.loc["20251226", "verdict"] == "ok" and by.loc["20251226", "expected_T_flag"] == 0
    assert by.loc["20251227", "verdict"] == "flag" and by.loc["20251227", "expected_T_flag"] == 1
    assert by.loc["20251227", "reasons"] == "jump_a1,jump_b0"
    assert by.loc["20251228", "verdict"] == "refit" and np.isnan(by.loc["20251228", "expected_T_flag"])
    assert by.loc["20251229", "verdict"] == "ok"           # laser_chi alone is soft
    assert not by.loc["20251230", "in_history"]
    h = rd.history_table(src, "minime12", "20251227", "20251229")
    assert list(h.date) == ["20251227", "20251228", "20251229"]


def test_code_version_in_a_git_checkout(tmp_path):
    def git(*a):
        subprocess.run(["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@t", *a],
                       check=True, capture_output=True)
    git("init", "-q")
    (tmp_path / "f").write_text("1")
    git("add", "f")
    git("commit", "-qm", "one")
    first = rd.code_version(str(tmp_path))[0]
    (tmp_path / "f").write_text("2")
    git("commit", "-qam", "two")
    head, dirty = rd.code_version(str(tmp_path))
    assert head != first and not dirty
    assert rd.has_commit(str(tmp_path), first) and not rd.has_commit(str(tmp_path), "deadbeef")
    (tmp_path / "f").write_text("3")
    assert rd.code_version(str(tmp_path))[1]
