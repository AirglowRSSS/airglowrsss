import datetime

import h5py
import numpy as np

from airglow import FPI, BoltwoodSensor


# ---------------------------------------------------------------------------
# DopplerReference: identical zenith samples used to give an empty argmin
# ---------------------------------------------------------------------------

def test_laser_reference_mode_with_identical_zenith_values():
    t0 = datetime.datetime(2024, 9, 4, 20, 0)
    r = {
        'direction': ['Zenith', 'North', 'Zenith', 'East'],
        'sky_times': np.array([t0 + datetime.timedelta(minutes=10 * i) for i in range(4)]),
        'LOSwind': np.array([12.0, 40.0, 12.0, -5.0]),
        'sigma_LOSwind': np.array([5.0, 5.0, 5.0, 5.0]),
    }
    ref, _ = FPI.DopplerReference(r, reference='laser')
    np.testing.assert_allclose(ref, 12.0)


# ---------------------------------------------------------------------------
# SkyAlert ethernet log: one corrupted line used to discard the whole file
# ---------------------------------------------------------------------------

def test_skyalert_formatE_skips_malformed_lines(tmp_path):
    f = tmp_path / "Cloud_uao_20250311.txt"
    f.write_text(
        "2025-03-11 01:59:09 Data-2.8mEp 11.70 -15.20 1007 155 50.16 574.00\n"
        "20252025-03-11 02:00:09 Data-2.8mEp 11.68 -15.25 1007 155 50.16 574.00\n"
        "2025-03-11 02:01:09 Data-2.8mEp 11.66 -15.30 1007 155 50.16 574.00\n"
        "truncated\n"
    )
    dns, sky, amb = BoltwoodSensor.SkyAlertLog_formatE(str(f), 'US/Central')
    good = ~np.isnan(sky.astype(float))
    assert good.sum() == 2
    np.testing.assert_allclose(sky[good].astype(float), [-15.20 - 11.70, -15.30 - 11.66])


# ---------------------------------------------------------------------------
# ReadIMG: early HDF5 files use attribute names without units
# ---------------------------------------------------------------------------

def _write_hdf5(path, attrs, data=np.zeros((4, 4), dtype=np.int64)):
    with h5py.File(path, 'w') as h:
        d = h.create_dataset('image', data=data)
        base = {'ExposureTime': 60.0, 'zeAngle': 0.0, 'azAngle': 0.0,
                'CCDTemperature': -60.0, 'LocalTime': '2022-12-05 00:36:13.000000'}
        for k, v in {**base, **attrs}.items():
            d.attrs[k] = v


def test_readimg_accepts_old_and_new_attribute_names(tmp_path):
    old = tmp_path / "UAO_XR_20221205_003613.hdf5"
    new = tmp_path / "UAO_XR_20230105_003613.hdf5"
    _write_hdf5(old, {'Pressure': 20.0, 'OutsideTemperature': -3.0})
    _write_hdf5(new, {'Pressure (Pa)': 21.0, 'OutsideTemperature (C)': -4.0})
    d_old, d_new = FPI.ReadIMG(str(old)), FPI.ReadIMG(str(new))
    assert (d_old.info['Pressure'], d_old.info['OutsideTemperature']) == (20.0, -3.0)
    assert (d_new.info['Pressure'], d_new.info['OutsideTemperature']) == (21.0, -4.0)


def test_corrupt_hdf5_has_no_2d_data(tmp_path):
    # The check ParameterFit uses to skip corrupt images
    f = tmp_path / "UAO_XR_20221205_004533.hdf5"
    _write_hdf5(f, {'Pressure': 20.0, 'OutsideTemperature': -3.0}, data=np.int64(0))
    assert np.ndim(FPI.ReadIMG(str(f))) == 0
