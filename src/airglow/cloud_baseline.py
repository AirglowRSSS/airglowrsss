"""
Baseline-relative cloud flags (P3).

The cloud sensor reports sky minus ambient temperature (deg C). Its clear-sky
level depends on the sensor type (SkyAlert vs Boltwood), the season and the
sensor's condition, which drifted by up to ~15 C at some sites in 2022-2026, so
fixed thresholds misflag clear sky. Instead each sample is compared with the
site's recent clear-sky level:

    cloudy a little  : reading > baseline + 8 C   (W1T1)
    cloudy           : reading > baseline + 14 C  (W2T1)

where baseline is the site's clear-sky level, found one of two ways:

- daily ('daily', live runs): the clear-sky peak of the night-time readings in
  the site's previous 30 cloud-sensor files, checked against a reference (the
  25th percentile of the nightly clear-sky peaks of the previous 90 files).
  A 30-file baseline more than MAX_JUMP_C above the reference, or above
  MAX_BASELINE_C, is replaced by the reference; with neither, the fixed
  thresholds apply. This stops a run of cloudy nights or a failing sensor
  from dragging the baseline up to the cloud level.
- seasonal ('seasonal', reprocessing): a lower-envelope fit of a constant, a
  linear drift and an annual harmonic to the nightly clear-sky peaks within
  +-SEASONAL_HALF_DAYS of the night (cloudy nights clipped). It needs nights
  on both sides, so live runs cannot use it; where it cannot be fitted the
  daily method is used.

Nights where the sky reads near the ambient temperature all night (a failed,
iced or snow-covered sensor) are left out of both. SkyAlert sites only for
now; see VALIDATED_FORMATS. FPI precision (sigma_T, skyI) is unaffected
up to +8 and degrades strongly above +13 (validation in PIPELINE_ISSUES.md P3).

Storage: one small JSON summary per cloud-sensor file (a histogram of its
night-time readings, one sample per minute, Sun below -12 deg), at
    {SUMMARY_PREFIX}/{site}/{YYYY}/Cloud_{site}_{YYYYMMDD}.json
A file per date, rather than one table per site, lets two instruments at one
site write at the same time without overwriting each other; their summaries
of the same file are identical. Summing the histograms of 30 files gives the
same pooled distribution as the raw readings.
"""
import datetime
import json

import numpy as np

SUMMARY_PREFIX = "cloudsensor_baseline"
SUMMARY_VERSION = 1

BIN_LO, BIN_HI, BIN_WIDTH = -80.0, 20.0, 0.5
N_BINS = int(round((BIN_HI - BIN_LO) / BIN_WIDTH))

WINDOW_DAYS = 30
MIN_SAMPLES = 1500         # one-minute samples, ~3-4 nights
SUN_LIMIT_DEG = -12.0
OFFSETS = (8.0, 14.0)      # W1, W2 above the baseline
DEFAULT_THRESH = [-22.0, -10.0]
SMOOTH_SIGMA_BINS = 1.5    # 0.75 C
# Sensor formats (BoltwoodSensor.DetermineFormat) the +8/+14 margins were
# validated for. Boltwood sites (car, mor, sao, leo) keep the fixed thresholds
# until checked; their summaries are still written so they can be enabled.
VALIDATED_FORMATS = ('SA Ethernet format', 'Sky Alert format')
PEAK_MIN_FRACTION = 0.3    # coldest local maximum holding >= 30% of the highest


# A summary is a sensor fault (sky ~ ambient) when most readings are this warm.
FAULT_ABOVE_C = -3.0
FAULT_FRACTION = 0.8
MIN_NIGHT_SAMPLES = 200    # for a night's own clear-sky peak
MAX_BASELINE_C = -10.0     # a clear-sky baseline is never warmer than this
# daily method: reference check
REF_DAYS = 90
REF_PERCENTILE = 25
REF_MIN_NIGHTS = 10
MAX_JUMP_C = 6.0
# seasonal method
SEASONAL_HALF_DAYS = 182
SEASONAL_MIN_NIGHTS = 30
SEASONAL_MIN_SIDE_DAYS = 60   # nights at least this far before and after
SEASONAL_CLIP_C = 3.0         # nights more than this above the fit are cloudy
SEASONAL_LOW_CLIP_SD = 3.0    # nights more than this many robust sd below the fit are dropped
# Stiffer fits where the cold-side scatter of the nightly peaks pulls the fit
# below the clear-sky level (low: winters 2022/23 and 2025/26 dipped ~3 C below
# the 30-file baseline with 3 sd).
SEASONAL_LOW_CLIP_SD_SITE = {"low": 2.0}
METHODS = ("daily", "seasonal")


def summary_key(site, date, prefix=SUMMARY_PREFIX):
    """S3 key of the summary of Cloud_{site}_{date}.txt (date: datetime.date or YYYYMMDD)."""
    if not isinstance(date, str):
        date = date.strftime("%Y%m%d")
    return f"{prefix}/{site}/{date[:4]}/Cloud_{site}_{date}.json"


def night_samples(dns, sky, site_info, sun_limit_deg=SUN_LIMIT_DEG):
    """Night-time readings, at most one per minute.

    dns: timezone-aware datetimes; sky: sky-minus-ambient (deg C), as returned
    by BoltwoodSensor.ReadTempLog. site_info: fpiinfo.get_site_info(site).
    """
    import ephem

    if len(dns) == 0:
        return np.array([])
    sky = np.asarray(sky, float)
    utc = [d.astimezone(datetime.timezone.utc).replace(tzinfo=None) for d in dns]
    minute = np.array([int(u.timestamp() // 60) for u in utc])
    order = np.argsort(minute, kind="stable")
    keep = order[np.r_[True, np.diff(minute[order]) > 0]]

    lat, lon, alt = site_info["Location"]
    obs = ephem.Observer()
    obs.lat, obs.lon, obs.elevation = str(lat), str(lon), alt
    sun = ephem.Sun()
    out = []
    for i in keep:
        if not np.isfinite(sky[i]):
            continue
        obs.date = utc[i]
        sun.compute(obs)
        if np.degrees(float(sun.alt)) < sun_limit_deg:
            out.append(sky[i])
    return np.array(out)


def histogram(samples):
    """Counts of samples in the fixed bins (values outside the range are dropped)."""
    counts, _ = np.histogram(np.asarray(samples, float), bins=N_BINS, range=(BIN_LO, BIN_HI))
    return counts.astype(int)


def make_summary(site, date, samples, sensor_format=None):
    if not isinstance(date, str):
        date = date.strftime("%Y%m%d")
    return {
        "version": SUMMARY_VERSION,
        "site": site,
        "date": date,
        "bin_lo": BIN_LO,
        "bin_width": BIN_WIDTH,
        "n": int(len(samples)),
        "counts": histogram(samples).tolist(),
        "sensor_format": sensor_format,
    }


def summarize_file(path, site, date, site_info):
    """Summary of one cloud-sensor file, or None if it holds no readings."""
    from airglow import BoltwoodSensor

    dns, sky, _ = BoltwoodSensor.ReadTempLog(path, site_info["Timezone"])
    if len(dns) == 0:
        return None
    samples = night_samples(dns, sky, site_info)
    return make_summary(site, date, samples, BoltwoodSensor.DetermineFormat(path))


def clear_peak(counts):
    """Centre (deg C) of the coldest prominent peak of a histogram, or None."""
    counts = np.asarray(counts, float)
    if counts.sum() <= 0:
        return None
    half = int(np.ceil(4 * SMOOTH_SIGMA_BINS))
    k = np.exp(-0.5 * (np.arange(-half, half + 1) / SMOOTH_SIGMA_BINS) ** 2)
    smooth = np.convolve(counts, k / k.sum(), mode="same")
    top = smooth.max()
    for i in range(1, len(smooth) - 1):
        if smooth[i] >= PEAK_MIN_FRACTION * top and smooth[i] >= smooth[i - 1] and smooth[i] >= smooth[i + 1]:
            return BIN_LO + (i + 0.5) * BIN_WIDTH
    return None


def _usable(s, formats):
    if not s or s.get("version") != SUMMARY_VERSION or len(s.get("counts", [])) != N_BINS:
        return False
    return formats is None or s.get("sensor_format") in formats


def is_fault(summary):
    """True if the sky read near the ambient temperature nearly all night."""
    c = np.asarray(summary.get("counts", []), float)
    if c.sum() <= 0:
        return False
    lower_edges = BIN_LO + BIN_WIDTH * np.arange(len(c))
    return c[lower_edges >= FAULT_ABOVE_C].sum() / c.sum() > FAULT_FRACTION


def night_peak(summary, formats=VALIDATED_FORMATS):
    """The clear-sky peak of one night's own readings, or None."""
    if not _usable(summary, formats) or summary.get("n", 0) < MIN_NIGHT_SAMPLES or is_fault(summary):
        return None
    return clear_peak(summary["counts"])


def baseline(summaries, min_samples=MIN_SAMPLES, formats=VALIDATED_FORMATS):
    """Clear-sky baseline from summaries (already restricted to the window), or None.

    Only summaries from a sensor format in *formats* count (None: any format);
    sensor-fault nights do not count.
    """
    total = np.zeros(N_BINS)
    n = 0
    for s in summaries:
        if not _usable(s, formats) or is_fault(s):
            continue
        total += np.asarray(s["counts"], float)
        n += s.get("n", 0)
    if n < min_samples:
        return None
    return clear_peak(total)


def window_dates(observation_date, window_days=WINDOW_DAYS):
    """The previous window_days calendar dates (YYYYMMDD), most recent first.
    The night's own file is not included, as in the validation."""
    d0 = datetime.datetime.strptime(observation_date, "%Y%m%d").date()
    return [(d0 - datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range(1, window_days + 1)]


def guarded_baseline(window, recent, formats=VALIDATED_FORMATS):
    """Daily method. window: summaries of the previous WINDOW_DAYS files;
    recent: those of the previous REF_DAYS (a superset). Returns
    (baseline or None, source): source is 'window', 'reference' or 'fixed'."""
    base = baseline(window, formats=formats)
    peaks = [p for p in (night_peak(s, formats) for s in recent) if p is not None]
    ref = float(np.percentile(peaks, REF_PERCENTILE)) if len(peaks) >= REF_MIN_NIGHTS else None
    if base is not None and base <= MAX_BASELINE_C and (ref is None or base <= ref + MAX_JUMP_C):
        return base, "window"
    if ref is not None and ref <= MAX_BASELINE_C:
        return ref, "reference"
    return None, "fixed"


def seasonal_fit(peaks, date, half_days=SEASONAL_HALF_DAYS, low_clip_sd=SEASONAL_LOW_CLIP_SD):
    """Seasonal method. peaks: {YYYYMMDD: nightly clear-sky peak}. The
    lower-envelope fit of a + b*t + c*cos + d*sin (annual) to the peaks within
    +-half_days of date, evaluated at date; None if the nights do not cover
    both sides or the fit is implausible."""
    d0 = datetime.datetime.strptime(date, "%Y%m%d")
    t, y = [], []
    for d, p in peaks.items():
        if p is None:
            continue
        dt = (datetime.datetime.strptime(d, "%Y%m%d") - d0).days
        if abs(dt) <= half_days:
            t.append(dt)
            y.append(p)
    t, y = np.asarray(t, float), np.asarray(y, float)
    if len(t) < SEASONAL_MIN_NIGHTS or t.min() > -SEASONAL_MIN_SIDE_DAYS or t.max() < SEASONAL_MIN_SIDE_DAYS:
        return None
    w = 2 * np.pi / 365.25
    doy0 = d0.timetuple().tm_yday
    X = np.c_[np.ones_like(t), t / 365.25, np.cos(w * (t + doy0)), np.sin(w * (t + doy0))]
    keep = np.ones(len(t), bool)
    beta = None
    for _ in range(10):
        if keep.sum() < SEASONAL_MIN_NIGHTS // 2:
            return None
        beta = np.linalg.lstsq(X[keep], y[keep], rcond=None)[0]
        r = y - X @ beta
        sd = 1.4826 * np.median(np.abs(r[keep]))
        new = (r < SEASONAL_CLIP_C) & (r > -max(low_clip_sd * sd, 3.0))
        if (new == keep).all():
            break
        keep = new
    value = float(beta[0] + beta[2] * np.cos(w * doy0) + beta[3] * np.sin(w * doy0))   # the fit at t = 0
    if not np.isfinite(value) or value > MAX_BASELINE_C or value < y[keep].min() - 5:
        return None
    return value


def thresholds(base):
    """[W1, W2] thresholds for process_instr's cloud_thresh."""
    if base is None:
        return list(DEFAULT_THRESH)
    return [base + OFFSETS[0], base + OFFSETS[1]]


# ---------------------------------------------------------------------------
# S3 helpers (boto3-style client)
# ---------------------------------------------------------------------------

def _is_missing(err):
    code = getattr(err, "response", {}).get("Error", {}).get("Code")
    return code in ("404", "NoSuchKey")


def load_summaries(s3_client, bucket, site, observation_date, prefix=SUMMARY_PREFIX,
                   window_days=WINDOW_DAYS):
    """Summaries for the window before observation_date; missing dates are skipped."""
    out = []
    for date in window_dates(observation_date, window_days):
        try:
            obj = s3_client.get_object(Bucket=bucket, Key=summary_key(site, date, prefix))
        except Exception as err:
            if _is_missing(err):
                continue
            raise
        out.append(json.loads(obj["Body"].read()))
    return out


def upload_summary(s3_client, bucket, summary, prefix=SUMMARY_PREFIX):
    key = summary_key(summary["site"], summary["date"], prefix)
    s3_client.put_object(Bucket=bucket, Key=key, Body=json.dumps(summary).encode(),
                         ContentType="application/json")
    return key


_cache = {}


def _get_summary(s3_client, bucket, site, date, prefix, cache=False):
    """One stored summary or None. With cache, kept for the life of the process:
    reprocessing reads the same dates for many nights. Live runs do not cache,
    since summaries appear as nights are processed."""
    k = (bucket, prefix, site, date)
    if cache and k in _cache:
        return _cache[k]
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=summary_key(site, date, prefix))
        value = json.loads(obj["Body"].read())
    except Exception as err:
        if not _is_missing(err):
            raise
        value = None
    if cache:
        _cache[k] = value
    return value


def _shift_date(date, days):
    return (datetime.datetime.strptime(date, "%Y%m%d") + datetime.timedelta(days=days)).strftime("%Y%m%d")


def _dates_around(observation_date, before, after):
    d0 = datetime.datetime.strptime(observation_date, "%Y%m%d").date()
    return [(d0 + datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range(-before, after + 1) if i]


def choose_baseline(summaries, observation_date, method="daily", site=None):
    """(baseline or None, source) from {YYYYMMDD: summary or None} around the
    night. source: 'seasonal', 'window', 'reference' or 'fixed'."""
    if method not in METHODS:
        raise ValueError(f"unknown cloud baseline method {method!r}; use one of {METHODS}")
    if method == "seasonal":
        lo, hi = (_shift_date(observation_date, k * SEASONAL_HALF_DAYS) for k in (-1, 1))
        peaks = {d: night_peak(s) for d, s in summaries.items() if s and lo <= d <= hi}
        if site is None:
            site = next((v.get("site") for v in summaries.values() if v), None)
        value = seasonal_fit(peaks, observation_date,
                             low_clip_sd=SEASONAL_LOW_CLIP_SD_SITE.get(site, SEASONAL_LOW_CLIP_SD))
        if value is not None:
            return value, "seasonal"
    window = [summaries.get(d) for d in window_dates(observation_date)]
    recent = [summaries.get(d) for d in window_dates(observation_date, REF_DAYS)]
    return guarded_baseline([s for s in window if s], [s for s in recent if s])


def site_baseline(s3_client, bucket, site, observation_date, prefix=SUMMARY_PREFIX, method="daily",
                  cache=False):
    """(baseline or None, [W1, W2], source) for one night; see choose_baseline."""
    if method == "seasonal":
        dates = _dates_around(observation_date, SEASONAL_HALF_DAYS, SEASONAL_HALF_DAYS)
    else:
        dates = window_dates(observation_date, REF_DAYS)
    summaries = {d: _get_summary(s3_client, bucket, site, d, prefix, cache) for d in dates}
    base, source = choose_baseline(summaries, observation_date, method, site=site)
    return base, thresholds(base), source
