"""
Fringe centre from the night's sky images, for nights without a usable laser (P10).

Each sky image is normalised by its own median level and the night is
median-stacked, so a few bright images (twilight, moon, cloud) cannot dominate.
The centre is the point that maximises the ring contrast of the stack's
equal-area annular profile: a coarse grid around a guess, then Nelder-Mead.

Validated on 2025 data from minime05/10/11/12, red and green (PIPELINE_ISSUES.md,
P10): median 0.18 px from the laser centre, at most 0.64 px. It is therefore used only when it disagrees with the calibration
history's centre by more than SWITCH_PX (see calibration_history).
"""
import numpy as np
from scipy import optimize

COARSE_HALF_PX = 24
COARSE_STEP_PX = 2
# Peak / median contrast over the coarse grid. On the 55 validation nights (2025,
# minime05/10/11/12, red and green) it was 1.9-4.0, median 3.6; green is lower.
# Every one of them was within 0.64 px of the laser centre, so this only guards
# against nights without visible fringes (cloud, no airglow).
MIN_CONTRAST_RATIO = 2.5
MIN_IMAGES = 10


def stack_images(sky_fns):
    """Median of the sky images, each normalised by its own median level."""
    from airglow import FPI

    arrs = []
    for fn in sky_fns:
        a = np.asarray(FPI.ReadIMG(fn), np.float32)
        if a.ndim != 2:
            continue                     # corrupt image (see P7)
        a = a - np.percentile(a, 1)
        m = np.median(a)
        if m > 0:
            arrs.append(a / m)
    if not arrs:
        return None
    shapes = {a.shape for a in arrs}
    if len(shapes) > 1:                  # mixed binning: keep the most common shape
        common = max(shapes, key=lambda s: sum(a.shape == s for a in arrs))
        arrs = [a for a in arrs if a.shape == common]
    return np.median(np.stack(arrs), 0), len(arrs)


def ring_contrast(img, cx, cy, N, N0, N1):
    """Std of the equal-area annular profile after removing a cubic radial falloff."""
    from airglow import FPI

    ann = FPI.FindEqualAreas(img, cx, cy, N)
    s, _ = FPI.AnnularSum(img, ann, 0)
    s = np.asarray(s[N0:N1], float)
    x = np.arange(len(s))
    return float(np.std(s - np.polyval(np.polyfit(x, s, 3), x)))


def find_center(img, instrument, guess, half=COARSE_HALF_PX, step=COARSE_STEP_PX):
    """(cx, cy), peak contrast, contrast ratio (peak / median over the coarse grid)."""
    N, N0, N1 = instrument['N'], instrument['N0'], instrument['N1']
    gx, gy = float(guess[0]), float(guess[1])
    r = np.arange(-half, half + 1e-9, step)
    grid = [(ring_contrast(img, gx + dx, gy + dy, N, N0, N1), gx + dx, gy + dy) for dx in r for dy in r]
    best = max(grid)
    res = optimize.minimize(
        lambda p: -ring_contrast(img, p[0], p[1], N, N0, N1), [best[1], best[2]],
        method='Nelder-Mead',
        options={'xatol': 0.05, 'fatol': 1e-9,
                 'initial_simplex': [[best[1], best[2]], [best[1] + 0.7, best[2]], [best[1], best[2] + 0.7]]})
    peak = float(-res.fun)
    med = float(np.median([g[0] for g in grid]))
    return (float(res.x[0]), float(res.x[1])), peak, (peak / med if med > 0 else np.nan)


def sky_center(sky_fns, instrument, guess, min_ratio=MIN_CONTRAST_RATIO):
    """Fringe centre of the night's sky images.

    Returns a dict: center (or None), contrast_ratio, n_images, accepted, reason.
    The centre is accepted only with enough images and a clear contrast peak.
    """
    out = {'center': None, 'contrast_ratio': None, 'n_images': 0, 'accepted': False, 'reason': None}
    if len(sky_fns) < MIN_IMAGES:
        out['reason'] = 'too_few_images'
        return out
    stacked = stack_images(sky_fns)
    if stacked is None:
        out['reason'] = 'no_usable_images'
        return out
    img, n = stacked
    out['n_images'] = n
    if n < MIN_IMAGES:
        out['reason'] = 'too_few_images'
        return out
    center, _, ratio = find_center(img, instrument, guess)
    out['center'], out['contrast_ratio'] = center, ratio
    if not np.isfinite(ratio) or ratio < min_ratio:
        out['reason'] = 'low_contrast'
        return out
    out['accepted'] = True
    return out
