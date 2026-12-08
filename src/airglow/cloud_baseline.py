"""
Baseline-relative cloud flags (P3).

The cloud sensor reports sky minus ambient temperature (deg C). Its clear-sky
level depends on the sensor type (SkyAlert vs Boltwood), the season and the
sensor's condition, which drifted by up to ~15 C at some sites in 2022-2026, so
fixed thresholds misflag clear sky. Instead each sample is compared with the
site's recent clear-sky level:

    cloudy a little  : reading > baseline + 8 C   (W1T1)
    cloudy           : reading > baseline + 14 C  (W2T1)

where baseline is the clear-sky peak of the night-time readings in the site's
previous 30 cloud-sensor files (SkyAlert sites only for now; see
VALIDATED_FORMATS). FPI precision (sigma_T, skyI) is unaffected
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


def baseline(summaries, min_samples=MIN_SAMPLES, formats=VALIDATED_FORMATS):
    """Clear-sky baseline from summaries (already restricted to the window), or None.

    Only summaries from a sensor format in *formats* count (None: any format).
    """
    total = np.zeros(N_BINS)
    n = 0
    for s in summaries:
        if not s or s.get("version") != SUMMARY_VERSION or len(s.get("counts", [])) != N_BINS:
            continue
        if formats is not None and s.get("sensor_format") not in formats:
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


def site_baseline(s3_client, bucket, site, observation_date, prefix=SUMMARY_PREFIX):
    """(baseline or None, [W1, W2], number of summaries used) for one night."""
    summaries = load_summaries(s3_client, bucket, site, observation_date, prefix)
    base = baseline(summaries)
    return base, thresholds(base), len(summaries)
