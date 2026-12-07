from unittest.mock import MagicMock
import os
os.environ['GITHUB_TOKEN'] = 'token'
os.environ['GITHUB_REPO'] = 'my/repo'
os.environ.setdefault('DEST_BUCKET', 'test-bucket')

import dagster as dg

from airglow.dagster_airglow.assets.analysis_asset import (
    AnalysisConfig,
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
        "cloudsensor/blo/2022": [],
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
        cloud_cover_path="cloudsensor/blo/2022",
    )

    listed = [c.args[1] for c in s3.list_files.call_args_list]
    assert listed == paths + ["cloudsensor/blo/2022"]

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
