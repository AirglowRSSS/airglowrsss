import importlib.util
import os
import pathlib
from unittest.mock import MagicMock

import numpy as np
import pytest

from airglow import fpi_names, FPIprocess


@pytest.mark.parametrize("tag, suffix", [
    ("X", ""), ("XR", "_xr"), ("XG", "_xg"), ("G", "_xg"),
])
def test_line_suffix_while_legacy_red_x(tag, suffix):
    assert fpi_names.line_suffix(tag) == suffix


def test_line_suffix_after_rename(monkeypatch):
    monkeypatch.setattr(fpi_names, "LEGACY_UNSUFFIXED_RED_X", False)
    assert fpi_names.line_suffix("X") == "_xr"
    assert fpi_names.npz_suffix_candidates("X") == ["_xr", ""]


@pytest.mark.parametrize("tag, candidates", [
    ("X", ["", "_xr"]),
    ("XR", ["_xr", ""]),
    ("XG", ["_xg", "_g"]),
    ("G", ["_xg", "_g"]),
])
def test_npz_suffix_candidates(tag, candidates):
    assert fpi_names.npz_suffix_candidates(tag) == candidates


def test_instrsitedate():
    assert fpi_names.instrsitedate("minime12", "uao", "20210625", "G") == "minime12_uao_20210625_xg"
    assert fpi_names.instrsitedate("minime05", "uao", "20200101", "X") == "minime05_uao_20200101"


@pytest.mark.parametrize("name, line", [
    ("minime05_uao_20200101.npz", "red"),
    ("minime05_uao_20230101_xr.npz", "red"),
    ("minime05_uao_20230101_xg.npz", "green"),
    ("minime12_uao_20210625_g.npz", "green"),
    ("results/2023/minime05_uao_20230101_xr.log", "red"),
])
def test_line_of_basename(name, line):
    assert fpi_names.line_of_basename(name) == line


def _save_npz(path, marker):
    np.savez(path, FPI_Results={"marker": marker}, site={}, instrument={})


def test_load_level0_finds_legacy_unsuffixed_red(tmp_path):
    # minime05 at uao on 2020-01-01 (doy 1); old red file has no suffix
    _save_npz(tmp_path / "minime05_uao_20200101.npz", "legacy")
    out = FPIprocess.load_level0("minime05", 2020, 1, sky_line_tag="XR",
                                 fpi_results_dir=str(tmp_path) + "/")
    assert out["FPI_Results"]["marker"] == "legacy"


def test_load_level0_prefers_current_name(tmp_path):
    _save_npz(tmp_path / "minime05_uao_20200101.npz", "legacy")
    _save_npz(tmp_path / "minime05_uao_20200101_xr.npz", "current")
    out = FPIprocess.load_level0("minime05", 2020, 1, sky_line_tag="XR",
                                 fpi_results_dir=str(tmp_path) + "/")
    assert out["FPI_Results"]["marker"] == "current"


# ---------------------------------------------------------------------------
# reprocess_fpi_npz.download_existing_npz_and_log
# ---------------------------------------------------------------------------

def _load_reprocess_script():
    for k, v in {"GITHUB_TOKEN": "token", "GITHUB_REPO": "my/repo"}.items():
        os.environ.setdefault(k, v)
    path = pathlib.Path(__file__).parents[1] / "scripts" / "reprocess_fpi_npz.py"
    spec = importlib.util.spec_from_file_location("reprocess_fpi_npz", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("base, bucket_keys, tag, want", [
    # old red file without suffix, re-flagged as XR: saved under the current _xr name
    ("minime05_uao_20200101", ["minime05_uao_20200101.npz", "minime05_uao_20200101.log",
                               "minime05_uao_20200101_xg.npz"], "XR",
     {"minime05_uao_20200101.npz": "minime05_uao_20200101_xr.npz",
      "minime05_uao_20200101.log": "minime05_uao_20200101_xr.log"}),
    # X stays unsuffixed while LEGACY_UNSUFFIXED_RED_X; _xg is not picked up
    ("minime05_uao_20200101", ["minime05_uao_20200101.npz", "minime05_uao_20200101_xg.npz"], "X",
     {"minime05_uao_20200101.npz": "minime05_uao_20200101.npz"}),
    ("minime12_uao_20210625", ["minime12_uao_20210625_g.npz"], "G",
     {"minime12_uao_20210625_g.npz": "minime12_uao_20210625_xg.npz"}),
])
def test_reprocess_downloads_current_or_legacy_name(tmp_path, base, bucket_keys, tag, want):
    mod = _load_reprocess_script()
    prefix = "results/2020/"
    s3 = MagicMock()
    mod._list_s3_prefix = lambda client, bucket, p: [prefix + k for k in bucket_keys if (prefix + k).startswith(p)]
    got = mod.download_existing_npz_and_log(s3, "b", "results", 2020, base, tag, str(tmp_path), MagicMock())
    calls = {c.kwargs["Key"]: os.path.basename(c.kwargs["Filename"])
             for c in s3.get_client.return_value.download_file.call_args_list}
    assert calls == {prefix + k: v for k, v in want.items()}
    assert sorted(os.path.basename(g) for g in got) == sorted(want.values())


def test_reprocess_missing_npz_raises(tmp_path):
    mod = _load_reprocess_script()
    mod._list_s3_prefix = lambda *a: []
    with pytest.raises(FileNotFoundError):
        mod.download_existing_npz_and_log(MagicMock(), "b", "results", 2020,
                                          "minime05_uao_20200101", "XR", str(tmp_path), MagicMock())
