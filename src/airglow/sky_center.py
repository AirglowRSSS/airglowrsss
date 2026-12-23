"""
Fringe centre from the night's sky images, for nights without a usable laser (P10).

Each sky image is normalised by its own median level and the night is
median-stacked, so a few bright images (twilight, moon, cloud) cannot dominate.
The centre is the point of greatest ring contrast (find_center): the stack is
collapsed into the equal-area annular profile the fit uses, a cubic radial
falloff removed, and the spread of what remains maximised (a wrong centre
smears the rings). It is less the instrument's measured offset of this
estimate from the laser centre, per line and calibration segment
(fpiinfo.get_sky_center_offset; removed by calibration_history.choose_center).

The rings are not quite concentric (minime10: the circle fitted to each laser
ring moves ~0.6 px from the inner to the outer rings, as from a slight tilt),
so each centre finder lands on its own point; the offset is that difference,
steady per instrument and line. On 357 sky stacks of good laser nights
(2021-2026, minime05/10/11/12) the corrected contrast centre was within
0.20 px of the laser centre for 95% (0.35 px for 99%, worst 0.76 px). The
laser's own method (FPI.FindCenter, circles fitted to the bright fringes) did
as well when it worked, but failed by 2-92 px on ~10% of sky stacks; it is
only logged for comparison (circle_center).

The laser centre drifts during the night (minime10: up to 0.4 px), and the
fit of a laser night follows it. center_trend follows it on the sky: the
contrast centre of consecutive windows of WINDOW_IMAGES images, smoothed in
time. On two minime10 nights the windows followed the laser drift with
correlation 0.87-0.99 and ~0.05 px rms scatter.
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

# Time trend of the centre (center_trend)
WINDOW_IMAGES = 12           # images per window
MIN_WINDOW_IMAGES = 6        # a shorter last window joins the one before
WINDOW_HALF_PX = 2           # search box around the night centre, px (drift seen: <= 0.5 px)
WINDOW_STEP_PX = 1
MIN_WINDOW_PEAK = 0.5        # a window counts if its peak contrast is >= this fraction of the night's
MAX_WINDOW_SHIFT_PX = 1.0    # ... and its centre within this of the night centre
MIN_WINDOWS = 3              # fewer good windows: no trend, the night centre for every image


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


def image_times(fns):
    """LocalTime (naive datetime) of each image, None where unreadable."""
    from airglow import FPI

    out = []
    for fn in fns:
        try:
            out.append(FPI.ReadIMG(fn).info['LocalTime'])
        except Exception:
            out.append(None)
    return out


def center_trend(sky_fns, instrument, night_center, night_peak, times=None):
    """Time trend of the contrast centre over the night (uncorrected).

    The images, in time order, are split into windows of WINDOW_IMAGES; each
    window's contrast centre is searched near night_center. A window counts if
    its peak contrast is at least MIN_WINDOW_PEAK of night_peak and its centre
    within MAX_WINDOW_SHIFT_PX of night_center. With MIN_WINDOWS or more, a
    polynomial in time (degree 1 up to 5 windows, else 2) is fitted to them.
    Returns {'t0': naive LocalTime string, 't': seconds after t0, 'x', 'y':
    the smoothed centre (held at its end values outside the windows), 'windows':
    [{'t', 'n', 'x', 'y', 'peak', 'used'}], 'degree'}, or None without a trend.
    """
    if times is None:
        times = image_times(sky_fns)
    pairs = sorted((t, f) for t, f in zip(times, sky_fns) if t is not None)
    if len(pairs) < MIN_WINDOWS * MIN_WINDOW_IMAGES:
        return None
    groups = [pairs[k:k + WINDOW_IMAGES] for k in range(0, len(pairs), WINDOW_IMAGES)]
    if len(groups) > 1 and len(groups[-1]) < MIN_WINDOW_IMAGES:
        last = groups.pop()
        groups[-1] = groups[-1] + last
    t0 = pairs[0][0]
    windows = []
    for g in groups:
        tmid = float(np.mean([(t - t0).total_seconds() for t, _ in g]))
        w = {'t': tmid, 'n': len(g), 'x': None, 'y': None, 'peak': None, 'used': False}
        stacked = stack_images([f for _, f in g])
        if stacked is not None and stacked[1] >= MIN_WINDOW_IMAGES:
            (cx, cy), peak, _ = find_center(stacked[0], instrument, night_center,
                                            half=WINDOW_HALF_PX, step=WINDOW_STEP_PX)
            w.update(x=cx, y=cy, peak=peak)
            w['used'] = bool(np.isfinite(peak) and peak >= MIN_WINDOW_PEAK * night_peak
                             and np.hypot(cx - night_center[0], cy - night_center[1]) <= MAX_WINDOW_SHIFT_PX)
        windows.append(w)
    good = [w for w in windows if w['used']]
    if len(good) < MIN_WINDOWS:
        return None
    tw = np.array([w['t'] for w in good])
    deg = 1 if len(good) <= 5 else 2
    px = np.polyfit(tw, [w['x'] for w in good], deg)
    py = np.polyfit(tw, [w['y'] for w in good], deg)
    tt = np.linspace(tw.min(), tw.max(), 100)
    return {'t0': t0.strftime('%Y-%m-%d %H:%M:%S'), 't': tt.tolist(),
            'x': np.polyval(px, tt).tolist(), 'y': np.polyval(py, tt).tolist(),
            'windows': windows, 'degree': deg}


def sky_center(sky_fns, instrument, guess, min_ratio=MIN_CONTRAST_RATIO, offset=(0.0, 0.0),
               circle_offset=(0.0, 0.0), trend=True):
    """Fringe centre of the night's sky images: the contrast centre of the stack,
    and its time trend (center_trend), both uncorrected (choose_center removes
    the offset).

    Returns a dict: center (or None), contrast_center (the same), contrast_ratio,
    n_images, circle_center (FPI.FindCenter on the stack, for comparison only),
    circle_agreement_px (the two after removing offset and circle_offset; None if
    either is unknown), trend (or None), accepted, reason. Accepted with enough
    images and a clear contrast peak (contrast ratio >= min_ratio).
    """
    out = {'center': None, 'contrast_center': None, 'contrast_ratio': None, 'n_images': 0,
           'circle_center': None, 'circle_agreement_px': None, 'trend': None,
           'accepted': False, 'reason': None}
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
    contrast, peak, ratio = find_center(img, instrument, guess)
    out['contrast_center'], out['contrast_ratio'] = contrast, ratio
    if not np.isfinite(ratio) or ratio < min_ratio:
        out['reason'] = 'low_contrast'
        return out
    out['center'] = contrast
    out['accepted'] = True
    try:
        c = circle_center(img)
        if np.all(np.isfinite(c)):
            out['circle_center'] = c
            out['circle_agreement_px'] = float(np.hypot((c[0] - circle_offset[0]) - (contrast[0] - offset[0]),
                                                        (c[1] - circle_offset[1]) - (contrast[1] - offset[1])))
    except Exception:
        pass
    if trend:
        try:
            out['trend'] = center_trend(sky_fns, instrument, contrast, peak)
        except Exception:
            out['trend'] = None
    return out


SIDE_MARGIN_PX = 1.0


def side_of(sky, before, after, margin=SIDE_MARGIN_PX):
    """Which laser night's centre a night's sky centre (offset removed) is
    nearer: ('before' | 'after' | 'unclear', distance to before, to after).
    'unclear' unless one is nearer by more than margin px, or sky is None."""
    if sky is None:
        return "unclear", None, None
    db = float(np.hypot(sky[0] - before[0], sky[1] - before[1]))
    da = float(np.hypot(sky[0] - after[0], sky[1] - after[1]))
    if abs(db - da) <= margin:
        return "unclear", round(db, 2), round(da, 2)
    return ("before" if db < da else "after"), round(db, 2), round(da, 2)
