"""
Fringe centre from the night's sky images, for nights without a usable laser (P10).

Each sky image is normalised by its own median level and the night is
median-stacked, so a few bright images (twilight, moon, cloud) cannot dominate.
The centre comes from the stack by the laser's own method (FPI.FindCenter:
circles fitted to the bright fringes), so laser and sky centres are measured
the same way. A second, independent estimate (the point of greatest ring
contrast) only checks it: FindCenter can fail on faint fringes. Each estimate
is first corrected by its own offset from the laser centre (measured per
instrument and line on laser nights, fpiinfo.get_sky_center_offset), and the
two corrected centres must agree within AGREE_PX (AGREE_PX_UNCORRECTED when
the offsets are not measured).

On 16 laser nights of 2025 (minime05/10/11/12) FindCenter on the stacked laser
images was within 0.03 px of the stored laser centre; on the stacked sky
images it was 0.08-0.24 px from it, an offset that differs by instrument and
line (calibration_history.choose_center removes it, from
fpiinfo.get_sky_center_offset). The contrast method was biased by up to
0.4 px even on laser images (minime10), so it is not used for the centre.
FindCenter failed on 3 of 28 sky stacks (0.8 to 59 px off); the contrast
estimate was then 0.95 px or more away. Uncorrected, good nights differed by up
to 0.62 px (minime10 green), mostly from the contrast method's own bias (it puts
the minime10 laser centre 0.38 px off in x); with each method's bias removed,
by at most 0.35 px.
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
AGREE_PX = 0.5               # the two corrected estimates must agree within this
AGREE_PX_UNCORRECTED = 0.75  # ... or this, when the offsets are not measured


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


def circle_center(img):
    """FPI.FindCenter (the laser method) on a stacked image."""
    from airglow import FPI

    cx, cy = FPI.FindCenter(np.asarray(img, float) - np.min(img) + 1.0)   # FindCenter needs no zero pixels
    return float(cx), float(cy)


def sky_center(sky_fns, instrument, guess, min_ratio=MIN_CONTRAST_RATIO, agree_px=AGREE_PX,
               offset=(0.0, 0.0), contrast_offset=(0.0, 0.0)):
    """Fringe centre of the night's sky images (FindCenter on the stack).

    Returns a dict: center (or None; FindCenter's, uncorrected), contrast_center,
    contrast_ratio, n_images, agreement_px, accepted, reason. The centre is
    accepted only with enough images, a clear contrast peak, and FindCenter less
    offset within agree_px of the contrast estimate less contrast_offset (each
    method's offset from the laser centre).
    """
    out = {'center': None, 'contrast_center': None, 'contrast_ratio': None, 'n_images': 0,
           'agreement_px': None, 'accepted': False, 'reason': None}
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
    contrast, _, ratio = find_center(img, instrument, guess)
    out['contrast_center'], out['contrast_ratio'] = contrast, ratio
    if not np.isfinite(ratio) or ratio < min_ratio:
        out['reason'] = 'low_contrast'
        return out
    try:
        center = circle_center(img)
    except Exception:
        out['reason'] = 'circle_fit_failed'
        return out
    out['center'] = center
    d = float(np.hypot((center[0] - offset[0]) - (contrast[0] - contrast_offset[0]),
                       (center[1] - offset[1]) - (contrast[1] - contrast_offset[1])))
    out['agreement_px'] = d if np.isfinite(d) else None
    if not np.isfinite(d) or d > agree_px:
        out['reason'] = 'methods_disagree'
        return out
    out['accepted'] = True
    return out
