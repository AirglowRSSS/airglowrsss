from unittest.mock import MagicMock, patch
import os
os.environ['GITHUB_TOKEN'] = 'token'
os.environ['GITHUB_REPO'] = 'my/repo'
os.environ.setdefault('DEST_BUCKET', 'test-bucket')
os.environ.setdefault('RESULTS_PATH', 'results')
os.environ.setdefault('SUMMARY_IMAGES_PATH', 'summary-images')
os.environ.setdefault('MADRIGAL_PATH', 'madrigal')

import dagster as dg
import pytest

from airglow.dagster_airglow.assets import analysis_asset as aa
from airglow.exceptions import BadLaserError, BadDopplerReferenceError


def _mock_context():
    ctx = MagicMock(spec=dg.AssetExecutionContext)
    ctx.log = MagicMock()
    return ctx


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def test_tagged_instrsitedate():
    assert aa.tagged_instrsitedate("minime05_uao_20260407", "X") == "minime05_uao_20260407"
    assert aa.tagged_instrsitedate("minime05_uao_20260407", "XR") == "minime05_uao_20260407_xr"


def test_failed_logs_prefix():
    assert aa.failed_logs_prefix("results", 2026) == "results/2026/failed"


def test_quarantine_uploads_and_removes_local(tmp_path):
    log = tmp_path / "minime05_uao_20260407_xr.log"
    log.write_text("failed")
    s3 = MagicMock()
    keys = aa.quarantine_failed_logs(
        _mock_context(), s3, [str(log), str(tmp_path / "missing.log")], "results/2026/failed"
    )
    assert keys == ["results/2026/failed/minime05_uao_20260407_xr.log"]
    s3.get_client.return_value.upload_file.assert_called_once_with(
        str(log), "test-bucket", "results/2026/failed/minime05_uao_20260407_xr.log"
    )
    assert not log.exists()


def test_quarantine_upload_error_is_not_raised(tmp_path):
    log = tmp_path / "a.log"
    log.write_text("x")
    s3 = MagicMock()
    s3.get_client.return_value.upload_file.side_effect = RuntimeError("boom")
    ctx = _mock_context()
    assert aa.quarantine_failed_logs(ctx, s3, [str(log)], "results/2026/failed") == []
    ctx.log.warning.assert_called_once()
    assert not log.exists()


def test_clear_failed_logs_deletes_both_names():
    s3 = MagicMock()
    aa.clear_failed_logs(_mock_context(), s3, "minime05_uao_20260407_xr", "results/2026/failed")
    deleted = [c.kwargs["Key"] for c in s3.get_client.return_value.delete_object.call_args_list]
    assert deleted == [
        "results/2026/failed/minime05_uao_20260407_xr.log",
        "results/2026/failed/minime05_uao_20260407_xr_laser.log",
    ]


# ---------------------------------------------------------------------------
# analyze_data flow (process_instr and S3 mocked)
# ---------------------------------------------------------------------------

def _fake_process_instr(outcomes):
    """outcomes: {(tag, reference): exception or None}. Writes a log (and an npz
    on success) like process_instr does, then raises or returns."""
    def run(instr_name, year, doy, reference="laser", sky_line_tag="X",
            results_stub=None, **kwargs):
        name = aa.tagged_instrsitedate(f"{instr_name}_uao_20260407", sky_line_tag)
        with open(os.path.join(results_stub, name + ".log"), "w") as f:
            f.write(f"{reference} attempt\n")
        exc = outcomes[(sky_line_tag, reference)]
        if exc is not None:
            raise exc
        open(os.path.join(results_stub, name + ".npz"), "w").close()
        return None
    return run


def _run(outcomes):
    s3 = MagicMock()
    uploads = {}

    def upload_file(local, bucket, key, **kwargs):
        with open(local) as f:
            uploads[key] = f.read()

    s3.get_client.return_value.upload_file.side_effect = upload_file
    config = aa.AnalysisConfig(site="uao", observation_date="20260407",
                               instrument_name="minime05")
    with patch.object(aa, "download_fpi_data"), \
         patch.object(aa, "get_instrument_info",
                      return_value=("minime05", "uao", "20260407",
                                    "minime05_uao_20260407", ["XR", "XG"])), \
         patch.object(aa.FPIprocess, "process_instr",
                      side_effect=_fake_process_instr(outcomes)), \
         patch.object(aa, "find_sky_tags", return_value=["XR", "XG"]), \
         patch.object(aa, "record_calibration", return_value=None), \
         patch.object(aa, "lookup_calibration", return_value=None), \
         patch.object(aa, "DagsterErrorHandler"):
        result = aa.analyze_data(_mock_context(), config, s3, MagicMock())
    deleted = [c.kwargs["Key"] for c in s3.get_client.return_value.delete_object.call_args_list]
    return result, uploads, deleted


def test_zenith_failure_logs_go_to_failed_not_results():
    result, uploads, deleted = _run({
        ("XR", "laser"): BadLaserError("No usable laser images found."),
        ("XR", "zenith"): BadDopplerReferenceError("No zenith samples"),
        ("XG", "laser"): None,  # later tag succeeds and uploads results_stub
    })
    assert result == "ok"
    assert uploads["results/2026/failed/minime05_uao_20260407_xr.log"] == "zenith attempt\n"
    assert uploads["results/2026/failed/minime05_uao_20260407_xr_laser.log"] == "laser attempt\n"
    # nothing from the failed XR tag reaches results/
    assert not any(k.startswith("results/2026/minime05_uao_20260407_xr") for k in uploads)
    assert "results/2026/minime05_uao_20260407_xg.npz" in uploads
    # the successful XG tag clears any stale failure logs
    assert "results/2026/failed/minime05_uao_20260407_xg.log" in deleted


def test_zenith_success_uploads_to_results_and_clears_failed():
    result, uploads, deleted = _run({
        ("XR", "laser"): BadLaserError("Centerfinding failed"),
        ("XR", "zenith"): None,
        ("XG", "laser"): None,
    })
    assert uploads["results/2026/minime05_uao_20260407_xr.log"] == "zenith attempt\n"
    assert "results/2026/minime05_uao_20260407_xr.npz" in uploads
    assert not any("/failed/" in k for k in uploads)
    assert "results/2026/failed/minime05_uao_20260407_xr.log" in deleted
    assert "results/2026/failed/minime05_uao_20260407_xr_laser.log" in deleted


def test_generic_failure_log_goes_to_failed():
    result, uploads, deleted = _run({
        ("XR", "laser"): ValueError("cannot reshape array"),
        ("XG", "laser"): None,
    })
    assert uploads["results/2026/failed/minime05_uao_20260407_xr.log"] == "laser attempt\n"
    assert "results/2026/minime05_uao_20260407_xr.log" not in uploads


def test_calibration_history_wiring():
    """A laser night is recorded once; a zenith retry gets the looked-up calibration."""
    cal = {"night": "20260401", "age_days": 6, "across_break": False}
    calls = []
    fake = _fake_process_instr({("XR", "laser"): BadLaserError("bad"), ("XR", "zenith"): None,
                                ("XG", "laser"): None})

    def spy(*a, **kw):
        calls.append(kw)
        return fake(*a, **kw)

    s3 = MagicMock()
    config = aa.AnalysisConfig(site="uao", observation_date="20260407", instrument_name="minime05")
    with patch.object(aa, "download_fpi_data"), \
         patch.object(aa, "get_instrument_info",
                      return_value=("minime05", "uao", "20260407", "minime05_uao_20260407", ["XR", "XG"])), \
         patch.object(aa.FPIprocess, "process_instr", side_effect=spy), \
         patch.object(aa, "find_sky_tags", return_value=["XR", "XG"]), \
         patch.object(aa, "record_calibration", return_value={"gate": {}}) as rec, \
         patch.object(aa, "lookup_calibration", return_value=cal) as look, \
         patch.object(aa, "DagsterErrorHandler"):
        aa.analyze_data(_mock_context(), config, s3, MagicMock())
    zen = [c for c in calls if c.get("reference") == "zenith"]
    assert zen and zen[0]["calibration"] is cal and zen[0]["use_sky_center"] is True
    assert look.call_count == 1
    assert rec.call_count == 1 and rec.call_args.args[3].endswith("minime05_uao_20260407_xg.npz")


def _suspect_run(gate, cal):
    calls = []
    fake = _fake_process_instr({("XR", "laser"): None, ("XR", "zenith"): None,
                                ("XG", "laser"): None, ("XG", "zenith"): None})

    def spy(*a, **kw):
        calls.append(kw)
        return fake(*a, **kw)

    config = aa.AnalysisConfig(site="uao", observation_date="20260407", instrument_name="minime05")
    with patch.object(aa, "download_fpi_data"), \
         patch.object(aa, "get_instrument_info",
                      return_value=("minime05", "uao", "20260407", "minime05_uao_20260407", ["XR", "XG"])), \
         patch.object(aa.FPIprocess, "process_instr", side_effect=spy), \
         patch.object(aa, "find_sky_tags", return_value=["XR", "XG"]), \
         patch.object(aa, "record_calibration", return_value={"gate": gate, "break": False}), \
         patch.object(aa, "lookup_calibration", return_value=cal), \
         patch.object(aa, "DagsterErrorHandler"):
        aa.analyze_data(_mock_context(), config, MagicMock(), MagicMock())
    return calls


def test_suspect_laser_unusable_fringes_refit_with_history():
    cal = {"night": "20260401", "age_days": 6, "across_break": False}
    calls = _suspect_run({"passed": False, "reasons": ["few_laser_images", "center_scatter"]}, cal)
    refs = [(c.get("sky_line_tag"), c.get("reference", "laser"), c.get("use_npz", False)) for c in calls]
    # first tag: laser fit, then the zenith refit; second tag goes straight to the refit
    assert refs[0][1] == "laser" and all(r[1] == "zenith" for r in refs[1:])
    assert {r[0] for r in refs[1:]} == {"XR", "XG"}
    assert all(c["calibration"] is cal for c in calls[1:])


def test_suspect_laser_without_history_keeps_the_laser_fit_flagged():
    calls = _suspect_run({"passed": False, "reasons": ["center_scatter"]}, None)
    assert all(c.get("reference", "laser") == "laser" for c in calls)
    assert any(c.get("use_npz") for c in calls)


def test_suspect_laser_jumps_reflag_t1():
    gate = {"passed": False, "reasons": ["jump_a1", "jump_b0", "jump_cy"]}
    calls = _suspect_run(gate, None)
    assert all(c.get("reference", "laser") == "laser" for c in calls)
    reflag = [c for c in calls if c.get("use_npz")]
    assert len(reflag) == 1 and reflag[0]["laser_gate"] is gate
    assert calls[-1]["laser_gate"] is gate and not calls[-1].get("use_npz")
