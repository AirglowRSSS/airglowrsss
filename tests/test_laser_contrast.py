"""The laser-frame contrast test in FPI.ParameterFit (FPI.LAS_CONTRAST_THRESH)."""
import inspect

import numpy as np

from airglow import FPI


def frame(rings_amplitude, n=200, seed=0):
    rng = np.random.default_rng(seed)
    y, x = np.mgrid[:n, :n]
    r2 = (x - n / 2) ** 2 + (y - n / 2) ** 2
    return 300 + rng.normal(0, 3, (n, n)) + rings_amplitude * (np.cos(r2 / 400.0) > 0.95)


def test_contrast_separates_sky_leak_from_laser():
    blank = frame(0)
    faint_sky_rings = frame(12)
    dim_laser = frame(60)
    laser = frame(400)
    c = [FPI.laser_contrast(a) for a in (blank, faint_sky_rings, dim_laser, laser)]
    assert c[0] < c[1] < FPI.LAS_CONTRAST_THRESH < c[2] < c[3]
    # the old test alone (p95 - p5 >= 13) passes the faint sky rings
    assert np.percentile(faint_sky_rings, 95) - np.percentile(faint_sky_rings, 5) >= 13


def test_parameter_fit_applies_the_contrast_test():
    src = inspect.getsource(FPI.ParameterFit)
    assert "laser_contrast(img)" in src and "contrast < LAS_CONTRAST_THRESH" in src
    assert "no laser light (contrast" in src


def test_too_few_frames_left_is_a_bad_laser():
    """Frames dropped by the contrast test and fewer than the gate's minimum left: BadLaserError (zenith fallback)."""
    from airglow import calibration_history as ch
    assert FPI.LAS_MIN_FRAMES_AFTER_CONTRAST == ch.MIN_LASER_IMAGES
    src = inspect.getsource(FPI.ParameterFit)
    i = src.index("n_no_laser_light and len(lasers) < LAS_MIN_FRAMES_AFTER_CONTRAST")
    assert "raise BadLaserError" in src[i:i + 600]


def test_chi_outliers_relative_to_the_nights_median():
    chi = [24.0] * 20 + [730.0]                      # minime05 2024-08-12 01:21 against the night
    assert FPI.laser_chi_outliers(chi) == [20]
    assert FPI.laser_chi_outliers([20, 25, 30, 36, 28, 22]) == []        # good night: max/median ~1.5
    assert FPI.laser_chi_outliers([20, 25, 900]) == []                    # too few fits for a median
    assert FPI.laser_chi_outliers([24.0] * 6 + [np.nan]) == [6]           # a fit without chi^2 is a failed fit


def test_parameterfit_drops_failed_fits_before_interpolation():
    src = inspect.getsource(FPI.ParameterFit)
    i, j = src.index("laser_chi_outliers(laser_redchi)"), src.index("Spline fit to the parameters")
    assert i < j and "raise BadLaserError" in src[i:j]
