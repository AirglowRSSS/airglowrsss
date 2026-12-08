import datetime

import h5py
import numpy as np

from airglow import BoltwoodSensor, FPI


# ---------------------------------------------------------------------------
# Cloud-sensor log: one malformed line must not discard the file
# ---------------------------------------------------------------------------

def test_skyalert_formatE_skips_malformed_line(tmp_path):
    f = tmp_path / "Cloud_uao_20250311.txt"
    f.write_text(
        "2025-03-11 02:00:00 Data-2.8mEp 11.70 -15.20 1007 155 50.16 574.00\n"
        "20252025-03-11 02:00:09 Data-2.8mEp 11.68 -15.25 1007 155 50.16 574.00\n"
        "2025-03-11 02:00:18 Data-2.8mEp 11.66 -15.30 1007 155 50.16 574.00\n"
        "truncated\n"
    )
    dns, sky, amb = BoltwoodSensor.SkyAlertLog_formatE(str(f), "US/Central")
    good = ~np.isnan(sky.astype(float))
    assert good.sum() == 2
    np.testing.assert_allclose(sky[good].astype(float), [-15.20 - 11.70, -15.30 - 11.66])


# ---------------------------------------------------------------------------
# ReadIMG: early HDF5 attribute names, and corrupt (0-d) image data
# ---------------------------------------------------------------------------

def _write_hdf5(path, data, unit_names=True):
    with h5py.File(path, "w") as h:
        ds = h.create_dataset("image", data=data)
        ds.attrs["ExposureTime"] = 30.0
        ds.attrs["zeAngle"] = 0.0
        ds.attrs["azAngle"] = 0.0
        ds.attrs["CCDTemperature"] = -60.0
        ds.attrs["LocalTime"] = "2022-12-04 23:00:00.000000"
        if unit_names:
            ds.attrs["Pressure (Pa)"] = 20.0
            ds.attrs["OutsideTemperature (C)"] = 5.0
        else:
            ds.attrs["Pressure"] = 20.0
            ds.attrs["OutsideTemperature"] = 5.0


def test_readimg_accepts_early_hdf5_attribute_names(tmp_path):
    for unit_names in (True, False):
        p = str(tmp_path / f"UAO_XR_20221205_000000_{unit_names}.hdf5")
        _write_hdf5(p, np.zeros((8, 8), dtype=np.int64), unit_names)
        d = FPI.ReadIMG(p)
        assert d.info["Pressure"] == 20.0 and d.info["OutsideTemperature"] == 5.0
        assert d.info["LocalTime"] == datetime.datetime(2022, 12, 4, 23)
        assert np.ndim(d) == 2


def test_readimg_corrupt_image_has_no_2d_data(tmp_path):
    p = str(tmp_path / "UAO_XR_20221205_004533.hdf5")
    _write_hdf5(p, np.int64(1669600418), unit_names=False)
    assert np.ndim(FPI.ReadIMG(p)) == 0   # ParameterFit skips these


# ---------------------------------------------------------------------------
# DopplerReference: identical zenith samples (empty "mode" grid)
# ---------------------------------------------------------------------------

def test_laser_reference_identical_zenith_samples_uses_median():
    t0 = datetime.datetime(2024, 9, 4, 20, 0)
    r = {
        'direction': ['Zenith', 'North', 'Zenith', 'East', 'Zenith'],
        'sky_times': np.array([t0 + datetime.timedelta(minutes=10 * i) for i in range(5)]),
        'LOSwind': np.array([12.0, 50.0, 12.0, -30.0, 12.0]),
        'sigma_LOSwind': np.array([5.0, 5.0, 5.0, 5.0, 5.0]),
    }
    ref, _ = FPI.DopplerReference(r, reference='laser')
    np.testing.assert_allclose(ref, 12.0)
