import datetime
import io
import json
import os
from unittest.mock import MagicMock, patch

os.environ.setdefault('GITHUB_TOKEN', 'token')
os.environ.setdefault('GITHUB_REPO', 'my/repo')
os.environ.setdefault('DEST_BUCKET', 'test-bucket')
os.environ.setdefault('RESULTS_PATH', 'results')
os.environ.setdefault('SUMMARY_IMAGES_PATH', 'summary-images')
os.environ.setdefault('MADRIGAL_PATH', 'madrigal')

import numpy as np
import pytest
import pytz

from airglow import cloud_baseline as cb, fpiinfo


def _samples(clear=-30.0, n_clear=2000, cloudy=-2.0, n_cloudy=4000, seed=0):
    rng = np.random.default_rng(seed)
    return np.r_[rng.normal(clear, 1.5, n_clear), rng.normal(cloudy, 2.0, n_cloudy)]


def test_clear_peak_is_the_coldest_prominent_peak():
    # overcast is the taller peak; the baseline must still be the clear one
    peak = cb.clear_peak(cb.histogram(_samples()))
    assert abs(peak - (-30.0)) < 0.75


def test_clear_peak_ignores_a_small_cold_tail():
    x = np.r_[_samples(), np.full(50, -60.0)]
    assert abs(cb.clear_peak(cb.histogram(x)) - (-30.0)) < 0.75


def _sa(summary):
    return dict(summary, sensor_format='SA Ethernet format')


def test_baseline_only_for_validated_sensor_formats():
    s = cb.make_summary('car', '20250101', _samples(), sensor_format='new BoltWood format')
    assert cb.baseline([s]) is None
    assert abs(cb.baseline([s], formats=None) - (-30.0)) < 0.75
    assert abs(cb.baseline([_sa(s)]) - (-30.0)) < 0.75


def test_baseline_needs_enough_samples():
    small = _sa(cb.make_summary('uao', '20250101', _samples(n_clear=500, n_cloudy=500)))
    assert cb.baseline([small]) is None
    assert abs(cb.baseline([small, small]) - (-30.0)) < 0.75


def test_baseline_skips_other_versions():
    s = _sa(cb.make_summary('uao', '20250101', _samples()))
    assert cb.baseline([dict(s, version=999)]) is None


def test_thresholds():
    assert cb.thresholds(None) == [-22.0, -10.0]
    assert cb.thresholds(-30.0) == [-22.0, -16.0]


def test_window_dates_excludes_the_night_itself():
    w = cb.window_dates('20250301')
    assert len(w) == 30 and w[0] == '20250228' and w[-1] == '20250130'
    assert '20250301' not in w


def test_summary_key():
    assert cb.summary_key('uao', '20250301') == 'cloudsensor_baseline/uao/2025/Cloud_uao_20250301.json'


def test_night_samples_keeps_dark_minutes_once():
    info = fpiinfo.get_site_info('uao')
    tz = pytz.timezone(info['Timezone'])
    # 01:00 local in January is dark; 12:00 is daytime; 01:00:30 is the same minute as 01:00
    t = [tz.localize(datetime.datetime(2025, 1, 15, 1, 0, 0)),
         tz.localize(datetime.datetime(2025, 1, 15, 1, 0, 30)),
         tz.localize(datetime.datetime(2025, 1, 15, 1, 5, 0)),
         tz.localize(datetime.datetime(2025, 1, 15, 12, 0, 0))]
    out = cb.night_samples(t, [-30.0, -29.0, np.nan, -5.0], info)
    np.testing.assert_allclose(out, [-30.0])


class FakeS3:
    def __init__(self):
        self.store = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            err = Exception('missing')
            err.response = {'Error': {'Code': 'NoSuchKey'}}
            raise err
        return {'Body': io.BytesIO(self.store[Key])}


def test_load_summaries_and_site_baseline():
    s3 = FakeS3()
    for d in cb.window_dates('20250301')[::3]:      # 10 of 30 dates present
        cb.upload_summary(s3, 'b', _sa(cb.make_summary('uao', d, _samples(n_clear=300, n_cloudy=300))))
    cb.upload_summary(s3, 'b', cb.make_summary('uao', '20250301', _samples(clear=0.0)))  # own night: not used
    base, thresh, n = cb.site_baseline(s3, 'b', 'uao', '20250301')
    assert n == 10
    assert abs(base - (-30.0)) < 0.75
    assert thresh == [base + 8, base + 14]


# ---------------------------------------------------------------------------
# analysis_asset.prepare_cloud_thresholds
# ---------------------------------------------------------------------------

def _write_skyalert(path, date, sky_minus_amb):
    """SkyAlert ethernet log with one reading per minute around local midnight."""
    lines = []
    d = datetime.datetime.strptime(date, '%Y%m%d')
    for i, v in enumerate(sky_minus_amb):
        t = d + datetime.timedelta(minutes=i)
        lines.append(f"{t:%Y-%m-%d %H:%M:%S} Data-2.8mEp 5.00 {5.0 + v:.2f} 1013 126 50.0 421.00 1 99174.94")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(lines) + '\n')


def test_prepare_cloud_thresholds_uploads_own_summary_and_uses_window(tmp_path):
    from airglow.dagster_airglow.assets import analysis_asset as aa
    s3 = FakeS3()
    for d in cb.window_dates('20250115'):
        cb.upload_summary(s3, 'b', _sa(cb.make_summary('uao', d, _samples(clear=-32.0, n_clear=100, n_cloudy=50))))
    _write_skyalert(tmp_path / 'cloudsensor/uao/2025/Cloud_uao_20250115.txt', '20250115', [-31.0] * 240)
    ctx = MagicMock()
    base, thresh = aa.prepare_cloud_thresholds(ctx, s3, 'b', 'uao', '20250115', str(tmp_path))
    assert abs(base - (-32.0)) < 0.75
    assert thresh == [base + 8, base + 14]
    own = json.loads(s3.store['cloudsensor_baseline/uao/2025/Cloud_uao_20250115.json'])
    assert own['n'] == 240 and own['sensor_format'] == 'SA Ethernet format'


def test_prepare_cloud_thresholds_falls_back_without_history(tmp_path):
    from airglow.dagster_airglow.assets import analysis_asset as aa
    ctx = MagicMock()
    base, thresh = aa.prepare_cloud_thresholds(ctx, FakeS3(), 'b', 'uao', '20250115', str(tmp_path))
    assert base is None and thresh == [-22.0, -10.0]
    ctx.log.warning.assert_called_once()


def test_prepare_cloud_thresholds_never_raises(tmp_path):
    from airglow.dagster_airglow.assets import analysis_asset as aa
    s3 = MagicMock()
    s3.get_object.side_effect = RuntimeError('network down')
    s3.put_object.side_effect = RuntimeError('network down')
    _write_skyalert(tmp_path / 'cloudsensor/uao/2025/Cloud_uao_20250115.txt', '20250115', [-31.0] * 240)
    base, thresh = aa.prepare_cloud_thresholds(MagicMock(), s3, 'b', 'uao', '20250115', str(tmp_path))
    assert base is None and thresh == [-22.0, -10.0]


def test_analyze_data_passes_thresholds_to_process_instr():
    from airglow.dagster_airglow.assets import analysis_asset as aa
    seen = []

    def fake_process_instr(instr_name, year, doy, results_stub=None, sky_line_tag='X', **kw):
        seen.append((kw.get('cloud_thresh'), kw.get('cloud_baseline')))
        open(os.path.join(results_stub, aa.tagged_instrsitedate(f"{instr_name}_uao_20250115", sky_line_tag) + '.npz'), 'w').close()

    config = aa.AnalysisConfig(site='uao', observation_date='20250115', instrument_name='minime05')
    with patch.object(aa, 'download_fpi_data'), \
         patch.object(aa, 'get_instrument_info',
                      return_value=('minime05', 'uao', '20250115', 'minime05_uao_20250115', ['XR'])), \
         patch.object(aa, 'find_sky_tags', return_value=['XR']), \
         patch.object(aa, 'prepare_cloud_thresholds', return_value=(-32.0, [-24.0, -18.0])), \
         patch.object(aa.FPIprocess, 'process_instr', side_effect=fake_process_instr), \
         patch.object(aa, 'DagsterErrorHandler'):
        aa.analyze_data(MagicMock(), config, MagicMock(), MagicMock())
    assert seen == [([-24.0, -18.0], -32.0)]
