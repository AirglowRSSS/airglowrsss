import os
os.environ.setdefault('GITHUB_TOKEN', 'token')
os.environ.setdefault('GITHUB_REPO', 'my/repo')
os.environ.setdefault('DEST_BUCKET', 'test-bucket')
os.environ.setdefault('RESULTS_PATH', 'results')
os.environ.setdefault('SUMMARY_IMAGES_PATH', 'summary-images')
os.environ.setdefault('MADRIGAL_PATH', 'madrigal')

import pytest

from airglow.dagster_airglow.assets import analysis_asset as aa


@pytest.mark.parametrize("name, tag", [
    ("UAO_XR_20221129_121336.hdf5", "XR"),
    ("DASI03_X_20210620_020133_001.img", "X"),
    ("DASI03_G_20210625_020133_001.img", "G"),
    ("X20091103001.img", "X"),
    ("UAO_L_20221129_121336.hdf5", "L"),
    ("Cloud_uao_20221129.txt", None),
])
def test_image_tag(name, tag):
    assert aa._image_tag(name) == tag


def test_find_sky_tags_walks_all_night_folders(tmp_path):
    for rel in ["fpi/minime10/uao/2021/20210619/DASI03_L_20210619_235900_001.img",
                "fpi/minime10/uao/2021/20210620/DASI03_X_20210620_020133_001.img",
                "fpi/minime10/uao/2021/20210620/DASI03_B_20210620_020133_001.img",
                "fpi/minime10/uao/2021/20210621/DASI03_G_20210621_010000_001.img"]:
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.touch()
    assert aa.find_sky_tags(str(tmp_path / "fpi")) == ["X", "G"]


@pytest.mark.parametrize("present, expected, missing", [
    (["X", "XG"], ["XG", "XR"], []),            # DASI before mid-2023: red tagged X
    (["X"], ["XG", "XR"], ["green"]),           # minime10 uao 2021
    (["G"], ["XG", "XR"], ["red"]),             # minime12 uao late June 2021
    (["XR", "XG"], ["XR", "XG"], []),
    ([], ["XR", "XG"], ["green", "red"]),
    (["X"], ["X"], []),
])
def test_plan_sky_tags_processes_present_and_reports_missing_lines(present, expected, missing):
    tags, missing_lines = aa.plan_sky_tags(present, expected)
    assert tags == present
    assert missing_lines == missing
