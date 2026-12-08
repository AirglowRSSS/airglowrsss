import datetime

import numpy as np
import pytest

from airglow import FPI
from airglow.exceptions import BadDopplerReferenceError


def _results(directions, winds, sigmas):
    t0 = datetime.datetime(2025, 3, 21, 20, 0)
    return {
        'direction': list(directions),
        'sky_times': np.array([t0 + datetime.timedelta(minutes=10 * i) for i in range(len(winds))]),
        'LOSwind': np.array(winds, float),
        'sigma_LOSwind': np.array(sigmas, float),
    }


@pytest.mark.parametrize("directions, sigmas, reason", [
    (['North', 'East', 'South'], [5, 5, 5], 'no_zenith'),
    (['Zenith', 'North', 'Zenith'], [500, 5, 500], 'no_trustworthy_zenith'),
    (['Zenith', 'North', 'Zenith'], [5, 5, 500], 'single_zenith'),
])
def test_laser_reference_failure_reasons(directions, sigmas, reason):
    with pytest.raises(BadDopplerReferenceError) as exc:
        FPI.DopplerReference(_results(directions, [10, 20, 30], sigmas), reference='laser')
    assert exc.value.reason == reason


def test_reason_defaults_to_none():
    assert BadDopplerReferenceError('msg').reason is None


@pytest.mark.parametrize("reference", ['laser', 'zenith'])
def test_failed_night_returns_zero_reference(reference):
    # A night whose Doppler zero failed at processing time has NaN winds and no
    # zenith samples; re-referencing (plots, wind fields) must not raise again.
    r = _results(['North', 'East', 'South'], [np.nan] * 3, [5, 5, 5])
    r['doppler_zero_status'] = 'failed'
    ref, e_ref = FPI.DopplerReference(r, reference=reference)
    assert np.all(ref == 0) and np.all(e_ref == 0)
    assert np.all(np.isnan(r['LOSwind'] - ref))


def test_ok_night_is_unchanged_by_status_key():
    r = _results(['Zenith', 'North', 'Zenith', 'East'], [10, 20, 12, 30], [5, 5, 5, 5])
    expected, _ = FPI.DopplerReference(dict(r), reference='zenith')
    r['doppler_zero_status'] = 'ok'
    got, _ = FPI.DopplerReference(r, reference='zenith')
    np.testing.assert_allclose(got, expected)
