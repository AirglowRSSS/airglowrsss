from unittest.mock import MagicMock
import os
os.environ['GITHUB_TOKEN'] = 'token'
os.environ['GITHUB_REPO'] = 'my/repo'
os.environ.setdefault('DEST_BUCKET', 'test-bucket')

import dagster as dg
from botocore.exceptions import ClientError

from airglow.dagster_airglow.assets.analysis_asset import (
    AnalysisConfig,
    cloud_night_keys,
    download_fpi_data,
    fpi_night_data_paths,
)


def _mock_context():
    ctx = MagicMock(spec=dg.AssetExecutionContext)
    ctx.log = MagicMock()
    return ctx


# ---------------------------------------------------------------------------
# fpi_night_data_paths
# ---------------------------------------------------------------------------

def test_night_paths_include_adjacent_folders():
    assert fpi_night_data_paths("minime12", "blo", "20220630") == [
        "fpi/minime12/blo/2022/20220629",
        "fpi/minime12/blo/2022/20220630",
        "fpi/minime12/blo/2022/20220701",
    ]


def test_night_paths_year_rollover_forward():
    assert fpi_night_data_paths("minime05", "uao", "20221231") == [
        "fpi/minime05/uao/2022/20221230",
        "fpi/minime05/uao/2022/20221231",
        "fpi/minime05/uao/2023/20230101",
    ]


def test_night_paths_year_rollover_backward():
    assert fpi_night_data_paths("minime05", "uao", "20230101") == [
        "fpi/minime05/uao/2022/20221231",
        "fpi/minime05/uao/2023/20230101",
        "fpi/minime05/uao/2023/20230102",
    ]


def test_night_paths_leap_day():
    assert fpi_night_data_paths("minime05", "uao", "20240229")[2] == \
        "fpi/minime05/uao/2024/20240301"


def test_night_paths_without_adjacent():
    assert fpi_night_data_paths(
        "minime05", "uao", "20260407", include_adjacent=False
    ) == ["fpi/minime05/uao/2026/20260407"]


def test_config_defaults_to_adjacent_folders():
    assert AnalysisConfig().include_adjacent_folders is True


# ---------------------------------------------------------------------------
# download_fpi_data
# ---------------------------------------------------------------------------

def test_download_lists_every_prefix_and_downloads_all_files(tmp_path):
    listing = {
        "fpi/minime12/blo/2022/20220629": [],  # missing neighbour folder
        "fpi/minime12/blo/2022/20220630": [
            "fpi/minime12/blo/2022/20220630/BLO_L_20220630_235000.img",
        ],
        "fpi/minime12/blo/2022/20220701": [
            "fpi/minime12/blo/2022/20220701/BLO_XR_20220701_030000.img",
            "fpi/minime12/blo/2022/20220701/BLO_L_20220701_030500.img",
        ],
    }
    s3 = MagicMock()
    s3.list_files.side_effect = lambda bucket, prefix, ext: listing[prefix]
    client = s3.get_client.return_value

    paths = fpi_night_data_paths("minime12", "blo", "20220630")
    created = download_fpi_data(
        context=_mock_context(),
        s3=s3,
        site="blo",
        year=2022,
        datestr="20220630",
        instr_name="minime12",
        target_dir=str(tmp_path),
        fpi_data_paths=paths,
        cloud_cover_keys=[],
    )

    listed = [c.args[1] for c in s3.list_files.call_args_list]
    assert listed == paths

    downloaded_keys = [c.kwargs["Key"] for c in client.download_file.call_args_list]
    assert downloaded_keys == (
        listing["fpi/minime12/blo/2022/20220630"]
        + listing["fpi/minime12/blo/2022/20220701"]
    )
    # Local layout mirrors the bucket, so process_instr finds each folder
    assert os.path.join(
        str(tmp_path), "fpi/minime12/blo/2022/20220701/BLO_XR_20220701_030000.img"
    ) in created
    assert os.path.isdir(os.path.join(str(tmp_path), "fpi/minime12/blo/2022/20220701"))


# ---------------------------------------------------------------------------
# cloud_night_keys / cloud download (P8, P9)
# ---------------------------------------------------------------------------

def test_cloud_keys_normal_night():
    assert cloud_night_keys("uao", "20260407") == [
        "cloudsensor/uao/2026/Cloud_uao_20260407.txt",
        "cloudsensor/uao/2026/Cloud_uao_20260408.txt",
    ]


def test_cloud_keys_dec31_tries_both_year_folders_for_jan1():
    assert cloud_night_keys("uao", "20251231") == [
        "cloudsensor/uao/2025/Cloud_uao_20251231.txt",
        "cloudsensor/uao/2026/Cloud_uao_20260101.txt",
        "cloudsensor/uao/2025/Cloud_uao_20260101.txt",
    ]


def _not_found():
    return ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")


def test_cloud_download_skips_missing_keys(tmp_path):
    keys = cloud_night_keys("uao", "20251231")
    present = {keys[0], keys[2]}  # Jan 1 log only in the 2025 folder

    s3 = MagicMock()
    client = s3.get_client.return_value

    def fake_download(Bucket, Key, Filename):
        if Key not in present:
            raise _not_found()
        open(Filename, "w").close()

    client.download_file.side_effect = fake_download

    created = download_fpi_data(
        context=_mock_context(),
        s3=s3,
        site="uao",
        year=2025,
        datestr="20251231",
        instr_name="minime05",
        target_dir=str(tmp_path),
        fpi_data_paths=[],
        cloud_cover_keys=keys,
    )

    s3.list_files.assert_not_called()  # no year-wide listing any more
    assert created == [os.path.join(str(tmp_path), k) for k in keys if k in present]


def test_cloud_download_reraises_other_errors(tmp_path):
    s3 = MagicMock()
    s3.get_client.return_value.download_file.side_effect = ClientError(
        {"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadObject"
    )
    import pytest
    with pytest.raises(ClientError):
        download_fpi_data(
            context=_mock_context(), s3=s3, site="uao", year=2026,
            datestr="20260407", instr_name="minime05", target_dir=str(tmp_path),
            fpi_data_paths=[], cloud_cover_keys=["cloudsensor/uao/2026/Cloud_uao_20260407.txt"],
        )


# ---------------------------------------------------------------------------
# FPIprocess.get_bw_log_path (P9)
# ---------------------------------------------------------------------------

def _touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w").close()


def test_bw_log_path_prefers_own_year(tmp_path):
    import datetime
    from airglow.FPIprocess import get_bw_log_path
    bw_dir = str(tmp_path) + "/"
    own = bw_dir + "uao/2026/Cloud_uao_20260101.txt"
    _touch(own)
    _touch(bw_dir + "uao/2025/Cloud_uao_20260101.txt")
    assert get_bw_log_path(bw_dir, "uao", datetime.datetime(2026, 1, 1, 3), 2025) == own


def test_bw_log_path_falls_back_to_nominal_year(tmp_path):
    import datetime
    from airglow.FPIprocess import get_bw_log_path
    bw_dir = str(tmp_path) + "/"
    fallback = bw_dir + "uao/2025/Cloud_uao_20260101.txt"
    _touch(fallback)
    assert get_bw_log_path(bw_dir, "uao", datetime.datetime(2026, 1, 1, 3), 2025) == fallback


def test_bw_log_path_missing_returns_own_year(tmp_path):
    import datetime
    from airglow.FPIprocess import get_bw_log_path
    bw_dir = str(tmp_path) + "/"
    assert get_bw_log_path(bw_dir, "uao", datetime.datetime(2026, 1, 1, 3), 2025) == \
        bw_dir + "uao/2026/Cloud_uao_20260101.txt"
