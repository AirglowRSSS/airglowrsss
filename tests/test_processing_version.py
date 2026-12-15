"""Tests for processing-version stamps and backups before overwrite."""
import pytest

from airglow import processing_version as pv


class FakeS3:
    """Objects as {key: (body, metadata)}; head/copy/upload like boto3."""

    def __init__(self, objects=None):
        self.objects = dict(objects or {})
        self.copies = []

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            err = Exception("missing")
            err.response = {"Error": {"Code": "404"}}
            raise err
        return {"Metadata": dict(self.objects[Key][1])}

    def copy_object(self, Bucket, Key, CopySource, MetadataDirective=None):
        self.copies.append((CopySource["Key"], Key))
        self.objects[Key] = self.objects[CopySource["Key"]]


NPZ = "results/2025/minime05_uao_20250303_xr.npz"
LOG = "results/2025/minime05_uao_20250303_xr.log"


def test_backup_key():
    assert pv.backup_key(NPZ, "results", "1") == "results_previous/v1/2025/minime05_uao_20250303_xr.npz"
    with pytest.raises(ValueError):
        pv.backup_key("summary_images/2025/x.png", "results", "1")


def test_legacy_results_go_to_v1_and_new_nights_need_no_backup():
    s3 = FakeS3({NPZ: ("old", {}), LOG: ("old log", {})})
    keys = [NPZ, LOG, "results/2025/minime05_uao_20250304_xr.npz", "results/2025/notes.txt"]
    done = pv.backup_before_upload(s3, "b", keys, "results")
    assert sorted(d for _, d in done) == [
        "results_previous/v1/2025/minime05_uao_20250303_xr.log",
        "results_previous/v1/2025/minime05_uao_20250303_xr.npz"]


def test_log_follows_its_npz_version():
    s3 = FakeS3({NPZ: ("v2", {pv.METADATA_KEY: "2.0"}), LOG: ("log", {})})
    done = dict(pv.backup_before_upload(s3, "b", [LOG], "results"))
    assert done[LOG] == "results_previous/v2.0/2025/minime05_uao_20250303_xr.log"


def test_existing_backup_is_never_overwritten():
    first = "results_previous/v1/2025/minime05_uao_20250303_xr.npz"
    s3 = FakeS3({NPZ: ("reprocessed but unversioned", {}), first: ("original", {})})
    assert pv.backup_before_upload(s3, "b", [NPZ], "results") == []
    assert s3.objects[first][0] == "original"


def test_backup_errors_stop_the_upload():
    class Broken(FakeS3):
        def head_object(self, Bucket, Key):
            raise RuntimeError("network down")
    with pytest.raises(RuntimeError):
        pv.backup_before_upload(Broken(), "b", [NPZ], "results")


def test_stamp_appends_history():
    r = {}
    pv.stamp(r, "fit")
    pv.stamp(r, "reflag")
    assert r["processing_version"] == pv.PROCESSING_VERSION
    assert [h["mode"] for h in r["processing_history"]] == ["fit", "reflag"]
    assert pv.version_of({}) == pv.LEGACY_VERSION


def test_upload_extra_args():
    assert pv.upload_extra_args(NPZ) == {"Metadata": {pv.METADATA_KEY: pv.PROCESSING_VERSION}}
    assert pv.upload_extra_args("SummaryImages/2025/x.png") == {"Metadata": {pv.METADATA_KEY: pv.PROCESSING_VERSION}}
    assert pv.upload_extra_args("madrigal/2025/x.txt") is None


def test_mark_figure_writes_the_version():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig = plt.figure()
    pv.mark_figure(fig, "reflag")
    texts = [t.get_text() for t in fig.texts]
    plt.close(fig)
    assert any(f"v{pv.PROCESSING_VERSION}" in t and "(reflag)" in t for t in texts)


def test_skyI_thresholds_follow_the_line():
    from airglow import fpi_names as fn
    inst = {"skyI_quality_thresh": [0.45, 0.14], "skyI_quality_thresh_XR": [0.15, 0.05]}
    assert fn.skyI_thresholds(inst, "X") == [0.45, 0.14]
    assert fn.skyI_thresholds(inst, "XR") == [0.15, 0.05]
    assert fn.skyI_thresholds(inst, "XG") is None
    assert fn.skyI_thresholds({"skyI_quality_thresh": [0.45, 0.14]}, "XR") is None
    import math
    assert all(math.isnan(v) for v in fn.skyI_plot_thresholds(inst, "XG"))


def test_images_are_backed_up_under_their_own_version():
    png = "SummaryImages/2025/minime05_uao_20250303_xr_temperature.png"
    png2 = "SummaryImages/2025/minime05_uao_20250304_xr_winds.png"
    s3 = FakeS3({png: ("old", {}), png2: ("v2", {pv.METADATA_KEY: "2.0"})})
    done = dict(pv.backup_before_upload(s3, "b", [png, png2], "SummaryImages"))
    assert done[png] == "SummaryImages_previous/v1/2025/minime05_uao_20250303_xr_temperature.png"
    assert done[png2] == "SummaryImages_previous/v2.0/2025/minime05_uao_20250304_xr_winds.png"
