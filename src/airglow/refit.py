"""
Refit FPI nights from their raw images (v2.0 rollout).

Nights whose archived results used no usable laser calibration are refitted the
way the pipeline now fits a night without a laser (P10): zenith Doppler
reference, the instrument calibration from the laser calibration history
(calibration_history.find_calibration, 'nearest' search for the backlog) and
the sky-fringe centre rule. Which nights:

- 'no-laser': nights with results whose npz has reference 'zenith' (fitted
  with default_params before P10, or with an older history choice);
- 'suspect':  laser nights whose fringes were unusable (too few laser images,
  centre scatter, failed fit: calibration_history.laser_verdict == 'refit'), as the
  daily runs now do.

Cloud thresholds come from the stored cloud summaries ('seasonal' by default).
Fitting reads from the bucket only; outputs go to a local folder. upload_night
then backs up what it replaces (processing_version.backup_before_upload) and
uploads results and summary images. Nothing is sent to the website or Madrigal.

Used by scripts/refit_fpi_nights.py and notebooks/refit_compare.ipynb.
"""
import contextlib
import datetime
import io
import os
import re
import shutil

import numpy as np

from airglow import calibration_history, cloud_baseline, fpiinfo, fpi_names, processing_version

STUBS = ("fpi", "cloudsensor", "templogs/x300", "results", "madrigal", "share", "temporary_plots")


class S3Source:
    """Bucket reads for a refit: listing and downloading (missing keys allowed).
    client: a boto3 client, or s3_readonly.ReadOnlyS3 for read-only use."""

    def __init__(self, client, bucket, results_path="results", summary_path="SummaryImages"):
        self.client, self.bucket = client, bucket
        self.results_path, self.summary_path = results_path.rstrip("/"), summary_path.rstrip("/")

    def list(self, prefix):
        keys = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
        return keys

    def download(self, key, path, missing_ok=False):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        try:
            self.client.download_file(Bucket=self.bucket, Key=key, Filename=path)
            return path
        except Exception as err:
            code = getattr(err, "response", {}).get("Error", {}).get("Code")
            if missing_ok and code in ("404", "NoSuchKey", "NotFound"):
                return None
            raise


def _d(date):
    return datetime.datetime.strptime(date, "%Y%m%d")


def load_results(path):
    with np.load(path, allow_pickle=True, encoding="latin1") as d:   # some npz were pickled by Python 2
        return d["FPI_Results"].reshape(-1)[0]


# ---------------------------------------------------------------------------
# Which nights
# ---------------------------------------------------------------------------

_NPZ = re.compile(r"^(minime\d+|[a-z]+\d+)_([a-z]+)_(\d{8})(_[a-z]+)?\.npz$")


def result_nights(source, instrument, start, end):
    """{date: [npz keys]} of the instrument's archived results in [start, end]."""
    out = {}
    for year in range(int(start[:4]), int(end[:4]) + 1):
        for key in source.list(f"{source.results_path}/{year}/{instrument}_"):
            m = _NPZ.match(os.path.basename(key))
            if m and m.group(1) == instrument and start <= m.group(3) <= end:
                out.setdefault(m.group(3), []).append(key)
    return out


def candidate_nights(source, instrument, start, end, which=("no-laser", "suspect"), workdir=None, log=print):
    """Nights to refit, oldest first: [{'date', 'site', 'reason', 'detail', 'keys'}].

    Laser nights are known from the calibration history; a night with results
    but no record is read (one npz) to see whether it used a zenith reference."""
    nights = result_nights(source, instrument, start, end)
    years = range(int(start[:4]), int(end[:4]) + 1)
    rec_keys = calibration_history.list_dates(source.client, source.bucket, instrument, years)
    out = []
    unknown = []
    for date, keys in sorted(nights.items()):
        site = fpiinfo.get_site_of(instrument, _d(date))
        if date in rec_keys:
            if "suspect" in which:
                rec = calibration_history.get_record(source.client, source.bucket, rec_keys[date])
                verdict, reasons = calibration_history.laser_verdict((rec or {}).get("gate"))
                if verdict == "refit":
                    out.append({"date": date, "site": site, "reason": "suspect", "detail": ",".join(reasons),
                                "keys": keys})
        elif "no-laser" in which:
            unknown.append((date, site, keys))
    if unknown:
        log(f"{instrument}: reading {len(unknown)} npz without a calibration record to find zenith-reference nights")
        tmp = workdir or os.path.join(os.path.expanduser("~"), ".cache", "airglow_refit")
        for date, site, keys in unknown:
            key = next(iter(calibration_history.pick_night_npz(keys, instrument).values()), keys[0])
            path = source.download(key, os.path.join(tmp, os.path.basename(key)))
            try:
                ref = load_results(path).get("reference")
            except Exception as err:
                log(f"{date}: could not read {key} ({err}); skipped")
                continue
            finally:
                os.remove(path)
            if ref == "zenith":
                out.append({"date": date, "site": site, "reason": "no-laser", "detail": "", "keys": keys})
    return sorted(out, key=lambda n: n["date"])


def sky_offsets_missing(instrument, date):
    """Lines of the night's expected sky tags with no measured sky-centre offset
    (fpiinfo.get_sky_center_offset); such a night's centre would be uncorrected."""
    day = _d(date)
    tags = fpiinfo.get_instr_info(instrument, day).get("expected_tags") or ["XR"]
    lines = sorted({fpi_names.line_of(t) for t in tags if fpi_names.line_of(t)})
    return [l for l in lines if not fpiinfo.get_sky_center_offset(instrument, l, day)[1]]


def stretch_nights(source, instrument, br, cache=None):
    """Nights without a usable laser strictly between a bracket's laser nights
    (the outage's length; as check_calibration_brackets.py counts them: archived
    results and no calibration record, or one whose laser was unusable), or
    None without both. Nights that kept their own (flagged) laser do not count."""
    if not br or not br.get("before") or not br.get("after"):
        return None
    key = (br["before"], br["after"])
    if cache is not None and key in cache:
        return cache[key]
    between = [d for d in result_nights(source, instrument, br["before"], br["after"])
               if br["before"] < d < br["after"]]
    keys = calibration_history.list_dates(source.client, source.bucket, instrument,
                                          range(int(br["before"][:4]), int(br["after"][:4]) + 1)) if between else {}
    n = 0
    for d in between:
        rec = calibration_history.get_record(source.client, source.bucket, keys[d]) if d in keys else None
        if rec is None or calibration_history.laser_verdict(rec.get("gate"))[0] == "refit":
            n += 1
    if cache is not None:
        cache[key] = n
    return n


def plan(source, instrument, nights, search="nearest", cloud_method="seasonal"):
    """Add each night's calibration choice, cloud thresholds, the lines
    without a measured sky-centre offset, and what its bracket needs
    (calibration_history.bracket_action: 'decide', 'review' or None). Reads only."""
    lengths = {}
    for n in nights:
        n["offset_missing"] = sky_offsets_missing(instrument, n["date"])
        cal = calibration_history.find_calibration(source.client, source.bucket, instrument, n["site"],
                                                   n["date"], search=search)
        n["calibration"] = cal
        base, thresh, src = cloud_baseline.site_baseline(source.client, source.bucket, n["site"], n["date"],
                                                         method=cloud_method, cache=True)
        n["cloud"] = (base, thresh, src)
        n["bracket"] = (cal or {}).get("bracket")
        n["bracket_action"] = calibration_history.bracket_action(
            n["bracket"], stretch_nights(source, instrument, n["bracket"], lengths)
            if (n["bracket"] or {}).get("verdict") == "differ" else None)
        # assumes the night's sky fringes give a centre; T2 otherwise
        n["t_flag"] = (calibration_history.t_flag("history", cal["age_days"], cal["across_break"],
                                                  bracket_differ=calibration_history.bracket_t2(n["bracket"]))
                       if cal else 2)
    return nights


# ---------------------------------------------------------------------------
# Fitting
# ---------------------------------------------------------------------------

def stubs(workdir):
    paths = {s: os.path.join(workdir, s) + "/" for s in STUBS}
    for p in paths.values():
        os.makedirs(p, exist_ok=True)
    return paths


def download_night(source, instrument, site, date, workdir, log=print):
    """Raw images of the night and its neighbours, and the cloud logs, under workdir."""
    from airglow.dagster_airglow.assets.analysis_asset import cloud_night_keys, fpi_night_data_paths
    n = 0
    for prefix in fpi_night_data_paths(instrument, site, date):
        for key in source.list(prefix + "/"):
            source.download(key, os.path.join(workdir, key))
            n += 1
    for key in cloud_night_keys(site, date):
        source.download(key, os.path.join(workdir, key), missing_ok=True)
    log(f"{instrument} {date}: {n} raw files downloaded")
    return n


def refit_night(source, instrument, date, workdir, search="nearest", cloud_method="seasonal",
                calibration="lookup", log=print):
    """Refit every sky tag of one night into workdir. Returns
    {'date', 'tags': {tag: 'ok' | error text}, 'calibration', 'cloud', 'stubs'}.
    calibration: 'lookup' (find_calibration), or a calibration dict / None."""
    from airglow import FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import find_sky_tags, plan_sky_tags
    nominal = _d(date)
    site = fpiinfo.get_site_of(instrument, nominal)
    paths = stubs(workdir)
    download_night(source, instrument, site, date, workdir, log)
    if calibration == "lookup":
        calibration = calibration_history.find_calibration(source.client, source.bucket, instrument, site,
                                                           date, search=search)
    base, thresh, src = cloud_baseline.site_baseline(source.client, source.bucket, site, date,
                                                     method=cloud_method, cache=True)
    expected = fpiinfo.get_instr_info(instrument, nominal).get("expected_tags") or []
    tags, missing = plan_sky_tags(find_sky_tags(paths["fpi"]), expected)
    if missing:
        log(f"{instrument} {date}: no images for expected line(s) {missing}")
    status = {}
    for tag in tags:
        try:
            with contextlib.redirect_stdout(io.StringIO()):     # the sensor readers print every file name
                FPIprocess.process_instr(
                    instrument, nominal.year, nominal.timetuple().tm_yday, mysql=None,
                    reference="zenith", calibration=calibration, use_sky_center=True,
                    sky_line_tag=tag, fpi_dir=paths["fpi"], bw_dir=paths["cloudsensor"],
                    x300_dir=paths["templogs/x300"], cloud_thresh=thresh, cloud_baseline=base,
                    cloud_baseline_source=src, results_stub=paths["results"],
                    madrigal_stub=paths["madrigal"], share_stub=paths["share"],
                    temp_plots_stub=paths["temporary_plots"],
                    send_to_website=False, send_to_madrigal=False)
            status[tag] = "ok"
        except Exception as err:
            status[tag] = f"{type(err).__name__}: {err}"
        log(f"{instrument} {date} {tag}: {status[tag]}")
    # raw images are no longer needed; keep outputs only
    shutil.rmtree(paths["fpi"], ignore_errors=True)
    return {"date": date, "site": site, "tags": status, "calibration": calibration,
            "cloud": (base, thresh, src), "stubs": paths}


def _gate_locally(source, instrument, site, date, npz, log=print):
    """The night's laser gate as live processing would record it (summarize +
    evaluate against the records before the night), without writing it."""
    res = load_results(npz)
    rec = calibration_history.summarize(res, instrument, site, date)
    y = int(date[:4])
    keys = calibration_history.list_dates(source.client, source.bucket, instrument, [y - 1, y])
    before = [d for d in sorted(keys) if d < date][-(calibration_history.CHI_WINDOW + 20):]
    previous = [calibration_history.get_record(source.client, source.bucket, keys[d]) for d in before]
    rec, _ = calibration_history.evaluate(rec, [p for p in previous if p])
    verdict, reasons = calibration_history.laser_verdict(rec["gate"])
    return {"n_laser": rec["n_laser"], "passed": bool(rec["gate"].get("passed")),
            "reasons": list(rec["gate"].get("reasons") or []), "verdict": verdict}


def live_refit_night(source, instrument, date, workdir, contrast_thresholds=(0.0, None), search="nearest",
                     cloud_method="seasonal", log=print):
    """Process a night locally as live processing does, once per laser
    contrast threshold (FPI.LAS_CONTRAST_THRESH; 0 = the test off, None = the
    code's value): the night's own laser first (reference 'laser'); on
    BadLaserError, zenith with the history calibration. For the first tag
    fitted with the laser, the laser gate is evaluated against the history
    (not written). Outputs go to workdir/c{threshold}/; raw images are
    downloaded once into workdir and removed at the end. Nothing is uploaded.
    Note: live processing would then refit a night whose verdict is 'refit'
    with the history calibration, and re-flag a 'flag' night T1; here the
    verdict is only reported.

    Returns {threshold: {'tags': {tag: 'laser' | 'zenith (...)' | error}, 'gate', 'stubs'}}."""
    from airglow import FPI, FPIprocess
    from airglow.dagster_airglow.assets.analysis_asset import find_sky_tags, plan_sky_tags
    from airglow.exceptions import BadLaserError
    nominal = _d(date)
    site = fpiinfo.get_site_of(instrument, nominal)
    raw = stubs(workdir)
    download_night(source, instrument, site, date, workdir, log)
    base, thresh, src = cloud_baseline.site_baseline(source.client, source.bucket, site, date,
                                                     method=cloud_method, cache=True)
    expected = fpiinfo.get_instr_info(instrument, nominal).get("expected_tags") or []
    tags, _ = plan_sky_tags(find_sky_tags(raw["fpi"]), expected)
    default = FPI.LAS_CONTRAST_THRESH
    out = {}
    calibration = "unset"
    try:
        for c in contrast_thresholds:
            value = default if c is None else float(c)
            FPI.LAS_CONTRAST_THRESH = value
            paths = stubs(os.path.join(workdir, f"c{value:g}"))
            status, gate = {}, None
            common = dict(mysql=None, use_sky_center=True, fpi_dir=raw["fpi"], bw_dir=raw["cloudsensor"],
                          x300_dir=raw["templogs/x300"], cloud_thresh=thresh, cloud_baseline=base,
                          cloud_baseline_source=src, results_stub=paths["results"], madrigal_stub=paths["madrigal"],
                          share_stub=paths["share"], temp_plots_stub=paths["temporary_plots"],
                          send_to_website=False, send_to_madrigal=False)
            for tag in tags:
                try:
                    with contextlib.redirect_stdout(io.StringIO()):
                        FPIprocess.process_instr(instrument, nominal.year, nominal.timetuple().tm_yday,
                                                 reference="laser", sky_line_tag=tag, **common)
                    status[tag] = "laser"
                    if gate is None:
                        name = fpi_names.instrsitedate(instrument, site, date, tag)
                        npz = [f for f in os.listdir(paths["results"]) if f.startswith(name) and f.endswith(".npz")]
                        if npz:
                            gate = _gate_locally(source, instrument, site, date,
                                                 os.path.join(paths["results"], npz[0]), log)
                except BadLaserError as err:
                    # the zenith attempt rewrites the log: keep the laser attempt's (as live processing does)
                    name = fpi_names.instrsitedate(instrument, site, date, tag)
                    log_path = os.path.join(paths["results"], name + ".log")
                    if os.path.exists(log_path):
                        os.replace(log_path, os.path.join(paths["results"], name + "_laser.log"))
                    if calibration == "unset":
                        calibration = calibration_history.find_calibration(source.client, source.bucket, instrument,
                                                                           site, date, search=search)
                    try:
                        with contextlib.redirect_stdout(io.StringIO()):
                            FPIprocess.process_instr(instrument, nominal.year, nominal.timetuple().tm_yday,
                                                     reference="zenith", calibration=calibration,
                                                     sky_line_tag=tag, **common)
                        status[tag] = f"zenith (bad laser: {err}; calibration {(calibration or {}).get('night')})"
                    except Exception as err2:
                        status[tag] = f"bad laser, zenith failed: {type(err2).__name__}: {err2}"
                except Exception as err:
                    status[tag] = f"{type(err).__name__}: {err}"
                log(f"{instrument} {date} {tag} contrast >= {value:g}: {status[tag]}")
            out[value] = {"tags": status, "gate": gate, "stubs": paths}
    finally:
        FPI.LAS_CONTRAST_THRESH = default
        shutil.rmtree(raw["fpi"], ignore_errors=True)
    return out


def live_summary(instrument, date, runs):
    """Rows of the live_refit_night comparison, one per threshold and tag: how
    the night was fitted, laser frames used and dropped (by reason, from the
    log), the gate, the median T (flag < 2) and flag counts, and the change
    against the first threshold on the same sky images."""
    site = fpiinfo.get_site_of(instrument, _d(date))
    rows, first = [], {}
    for k, (value, run) in enumerate(runs.items()):
        for tag, st in run["tags"].items():
            res_dir = run["stubs"]["results"]
            name = fpi_names.instrsitedate(instrument, site, date, tag)
            npz = os.path.join(res_dir, name + ".npz")
            text = "".join(open(p, errors="replace").read() for p in
                           (os.path.join(res_dir, name + "_laser.log"), os.path.join(res_dir, name + ".log"))
                           if os.path.exists(p))
            gate = run["gate"] or {}
            row = {"date": date, "tag": tag, "contrast_min": value, "fitted": st.split(" (")[0], "status": st,
                   "dropped_dim": text.count("laser fringes too dim"),
                   "dropped_no_laser_light": text.count("no laser light (contrast"),
                   "dropped_bad_fit": text.count("laser fit failed (reduced chisqr"),
                   "gate": None if not gate else ("passed" if gate["passed"] else ",".join(gate["reasons"])),
                   "verdict": gate.get("verdict"), "n_laser_gate": gate.get("n_laser")}
            if os.path.exists(npz):
                r = load_results(npz)
                T = np.asarray(r["T"], float)
                f = np.asarray(r.get("temp_quality_flag", np.zeros(len(T))), float)
                ok = np.isfinite(T) & (f < 2)
                row.update(laser_frames_used=len(r.get("laser_fns", []) or []), reference=r.get("reference"),
                           T_median=round(float(np.median(T[ok])), 1) if ok.any() else None,
                           T012=_flag_counts(r, "temp"))
                if k == 0:
                    first[tag] = r
                elif tag in first:
                    cmp = compare_results(first[tag], r)
                    row.update({"dT vs first": cmp["dT median"], "mean |dT| vs first": cmp["mean |dT|"],
                                "median |dLOS| vs first": cmp.get("median |dLOS| m/s")})
            rows.append(row)
    return rows


def live_refit_job(args):
    """live_refit_night in a worker process: (env, instrument, date, outdir,
    thresholds) -> {'date', 'rows' (live_summary), 'log'[, 'error']}. Skips
    nights already done in outdir."""
    import json
    import logging
    import matplotlib
    matplotlib.use("Agg")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    env, instrument, date, outdir, thresholds = args
    workdir = os.path.join(outdir, instrument, date)
    done = os.path.join(workdir, "live_status.json")
    if os.path.exists(done):
        return json.load(open(done))
    msgs = []
    try:
        runs = live_refit_night(source_from_env(env), instrument, date, workdir, thresholds, log=msgs.append)
        out = {"date": date, "rows": live_summary(instrument, date, runs), "log": msgs}
    except Exception as err:
        out = {"date": date, "rows": [], "error": f"{type(err).__name__}: {err}", "log": msgs}
    os.makedirs(workdir, exist_ok=True)
    json.dump(out, open(done, "w"), default=str)
    return out


def upload_night(client, bucket, result, year, results_path="results", summary_path="SummaryImages", log=print):
    """Upload a refit night's results and summary images, backing up what they
    replace. Logs of tags that failed (no npz) are not uploaded."""
    if not any(s == "ok" for s in result["tags"].values()):
        return []

    def wanted(local_dir, fn):
        # a log without its npz is from a tag that failed: not uploaded
        return not (fn.endswith(".log") and not os.path.exists(os.path.join(local_dir, fn[:-4] + ".npz")))

    uploaded = []
    for local_dir, root in ((result["stubs"]["results"], results_path),
                            (result["stubs"]["temporary_plots"], summary_path)):
        files = [f for f in sorted(os.listdir(local_dir)) if wanted(local_dir, f)]
        keys = [f"{root}/{year}/{f}" for f in files]
        processing_version.backup_before_upload(client, bucket, keys, root, log=log)
        for f, key in zip(files, keys):
            client.upload_file(os.path.join(local_dir, f), bucket, key,
                               ExtraArgs=processing_version.upload_extra_args(key))
            log(f"Uploaded {key}")
            uploaded.append(key)
    return uploaded


# ---------------------------------------------------------------------------
# Comparing a local refit with the archive (notebooks/refit_compare.ipynb)
# ---------------------------------------------------------------------------

def source_from_env(env=".env", readonly=True, workers=8):
    """S3Source from a .env file; read-only (s3_readonly.ReadOnlyS3) unless readonly=False."""
    import boto3
    from botocore.config import Config
    from dotenv import dotenv_values
    e = {**os.environ, **dotenv_values(os.path.expanduser(env))}
    client = boto3.client("s3", endpoint_url=e["AWS_S3_ENDPOINT_URL"], aws_access_key_id=e["AWS_ACCESS_KEY_ID"],
                          aws_secret_access_key=e["AWS_SECRET_ACCESS_KEY"],
                          config=Config(max_pool_connections=workers + 4))
    if readonly:
        from airglow.s3_readonly import ReadOnlyS3
        client = ReadOnlyS3(client)
    return S3Source(client, e["DEST_BUCKET"], e.get("RESULTS_PATH", "results"),
                    e.get("SUMMARY_IMAGES_PATH", "SummaryImages"))


def local_refit_job(args):
    """Refit one night into outdir/{instrument}/{date} with a read-only source
    (for a process pool). args: (env, instrument, date, outdir). Skips nights
    already refitted there."""
    import logging
    import matplotlib
    matplotlib.use("Agg")
    logging.getLogger("alembic").setLevel(logging.WARNING)
    env, instrument, date, outdir = args
    workdir = os.path.join(outdir, instrument, date)
    done = os.path.join(workdir, "refit_status.json")
    import json
    if os.path.exists(done):
        return json.load(open(done))
    msgs = []
    try:
        r = refit_night(source_from_env(env), instrument, date, workdir, log=msgs.append)
        out = {"date": date, "tags": r["tags"],
               "calibration_night": (r["calibration"] or {}).get("night"),
               "age_days": (r["calibration"] or {}).get("age_days"),
               "cloud_baseline": r["cloud"][0], "cloud_source": r["cloud"][2], "log": msgs}
    except Exception as err:
        out = {"date": date, "tags": {}, "error": f"{type(err).__name__}: {err}", "log": msgs}
    json.dump(out, open(done, "w"))
    return out


def _flag_counts(r, which):
    f = np.asarray(r.get(f"{which}_quality_flag", []), float)
    f = f[np.isfinite(f)].astype(int)
    return [int((f == k).sum()) for k in (0, 1, 2)]


def compare_night(source, instrument, date, outdir):
    """Archived vs refitted results of one locally refitted night, per tag:
    a list of dicts with both FPI_Results, flag counts, the calibration used
    and the paths of the archived and new summary images (archived ones are
    downloaded to outdir/{instrument}/{date}/archived/)."""
    workdir = os.path.join(outdir, instrument, date)
    new_dir = os.path.join(workdir, "results")
    plots_new = os.path.join(workdir, "temporary_plots")
    arch = os.path.join(workdir, "archived")
    year = date[:4]
    rows = []
    for fn in sorted(f for f in os.listdir(new_dir) if f.endswith(".npz")):
        name = fn[:-4]
        new = load_results(os.path.join(new_dir, fn))
        # the archived file: same name, or a legacy name of the same line
        old, old_key = None, None
        base = re.sub(r"(_xr|_xg|_g)$", "", name)
        stems = [name] + [base + sfx for sfx in ("", "_xr", "_xg", "_g") if base + sfx != name]
        for stem in stems:
            if fpi_names.line_of_basename(stem) != fpi_names.line_of_basename(name):
                continue
            key = f"{source.results_path}/{year}/{stem}.npz"
            path = source.download(key, os.path.join(arch, stem + ".npz"), missing_ok=True)
            if path:
                old, old_key = load_results(path), key
                break
        plots = {}
        for kind in ("temperature", "winds", "diagnostics"):
            png = f"{name}_{kind}.png"
            if kind == "diagnostics" and fpi_names.line_of_basename(name) == "green":
                png = re.sub(r"_x?g$", "", name) + "_diagnostics.png"
            new_png = os.path.join(plots_new, png)
            old_png = source.download(f"{source.summary_path}/{year}/{png}", os.path.join(arch, png), missing_ok=True)
            plots[kind] = (old_png, new_png if os.path.exists(new_png) else None)
        rows.append({"name": name, "old": old, "old_key": old_key, "new": new, "plots": plots,
                     "line": fpi_names.line_of_basename(name),
                     "old_reference": (old or {}).get("reference"), "new_reference": new.get("reference"),
                     "calibration_night": new.get("calibration_night"),
                     "calibration_age_days": new.get("calibration_age_days"),
                     "center_source": new.get("center_source"),
                     "old_T012": _flag_counts(old or {}, "temp"), "new_T012": _flag_counts(new, "temp"),
                     "old_W012": _flag_counts(old or {}, "wind"), "new_W012": _flag_counts(new, "wind")})
    return rows


def matched_T(old, new):
    """(times, old T, new T, old sigma, new sigma) on the sky images both fits used."""
    idx = {os.path.basename(f): i for i, f in enumerate(old["sky_fns"])}
    pairs = [(idx[os.path.basename(f)], j) for j, f in enumerate(new["sky_fns"]) if os.path.basename(f) in idx]
    if not pairs:
        return (np.array([]),) * 5
    a, b = np.array(pairs).T
    return (np.asarray(new["sky_times"])[b], np.asarray(old["T"], float)[a], np.asarray(new["T"], float)[b],
            np.asarray(old["sigma_T"], float)[a], np.asarray(new["sigma_T"], float)[b])


def compare_results(old, new):
    """Summary of a rewritten night, one tag: the T and LOS-wind differences
    (new - old) on the sky images both fits used, and the flag counts."""
    t, To, Tn, so, sn = matched_T(old, new)
    dT = Tn - To
    dT = dT[np.isfinite(dT)]
    out = {"n": int(len(dT)),
           "dT median": round(float(np.median(dT)), 1) if len(dT) else None,
           "mean |dT|": round(float(np.mean(np.abs(dT))), 1) if len(dT) else None,
           "p90 |dT|": round(float(np.percentile(np.abs(dT), 90)), 1) if len(dT) else None,
           "old T012": _flag_counts(old, "temp"), "new T012": _flag_counts(new, "temp"),
           "old W012": _flag_counts(old, "wind"), "new W012": _flag_counts(new, "wind")}
    if "LOSwind" in old and "LOSwind" in new:
        idx = {os.path.basename(f): i for i, f in enumerate(old["sky_fns"])}
        pairs = [(idx[os.path.basename(f)], j) for j, f in enumerate(new["sky_fns"]) if os.path.basename(f) in idx]
        if pairs:
            a, b = np.array(pairs).T
            dw = np.asarray(new["LOSwind"], float)[b] - np.asarray(old["LOSwind"], float)[a]
            dw = dw[np.isfinite(dw)]
            out["median |dLOS| m/s"] = round(float(np.median(np.abs(dw))), 1) if len(dw) else None
    return out
