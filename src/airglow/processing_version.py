"""
Processing version of FPI results, and backups of results before they are
overwritten.

Every npz written by process_instr carries
    FPI_Results['processing_version']  e.g. '2.0'
    FPI_Results['processing_history']  [{'version', 'mode', 'date', 'commit'}, ...]
where mode is 'fit' (images fitted) or 'reflag' (flags recomputed from a saved
npz). Results written before versioning are version LEGACY_VERSION ('1').

Uploaded results also carry the version as object metadata
(x-amz-meta-processing-version), so it can be read with a HEAD request.

Before a results file (.npz or .log) is overwritten in the bucket, the
existing object is copied (server side) to
    {results_prefix}_previous/v{old version}/{rest of the key}
e.g. results/2025/minime05_uao_20250303_xr.npz ->
     results_previous/v1/2025/minime05_uao_20250303_xr.npz
An existing backup is never overwritten, so the first copy of each version is
kept however often a night is reprocessed. If a backup fails, the upload must
not go ahead.
"""
import datetime
import os
import subprocess

PROCESSING_VERSION = "2.0"
LEGACY_VERSION = "1"
METADATA_KEY = "processing-version"
BACKUP_SUFFIXES = (".npz", ".log")

_commit = "unset"


def git_commit():
    """Short commit of the airglow package checkout, or None if not a git checkout."""
    global _commit
    if _commit == "unset":
        try:
            _commit = subprocess.run(
                ["git", "rev-parse", "--short", "HEAD"], cwd=os.path.dirname(__file__),
                capture_output=True, text=True, timeout=10).stdout.strip() or None
        except Exception:
            _commit = None
    return _commit


def stamp(fpi_results, mode):
    """Record this processing run in FPI_Results (in place)."""
    history = list(fpi_results.get("processing_history") or [])
    history.append({
        "version": PROCESSING_VERSION,
        "mode": mode,
        "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "commit": git_commit(),
    })
    fpi_results["processing_version"] = PROCESSING_VERSION
    fpi_results["processing_history"] = history
    return fpi_results


def version_of(fpi_results):
    return fpi_results.get("processing_version") or LEGACY_VERSION


def upload_extra_args(key):
    """ExtraArgs for upload_file: the version as metadata on results files."""
    if key.endswith(BACKUP_SUFFIXES):
        return {"Metadata": {METADATA_KEY: PROCESSING_VERSION}}
    return None


def backup_key(key, results_prefix, version):
    """results/2025/x.npz -> results_previous/v1/2025/x.npz"""
    results_prefix = results_prefix.rstrip("/")
    if not key.startswith(results_prefix + "/"):
        raise ValueError(f"{key} is not under {results_prefix}/")
    return f"{results_prefix}_previous/v{version}/{key[len(results_prefix) + 1:]}"


def _missing(err):
    code = getattr(err, "response", {}).get("Error", {}).get("Code")
    return code in ("404", "NoSuchKey", "NotFound")


def _head(s3_client, bucket, key):
    try:
        return s3_client.head_object(Bucket=bucket, Key=key)
    except Exception as err:
        if _missing(err):
            return None
        raise


def _stem(key):
    return os.path.splitext(key)[0]


def backup_before_upload(s3_client, bucket, keys, results_prefix, log=None):
    """Copy the existing objects among *keys* (.npz/.log only) to their backup
    location before they are overwritten. A log is filed under the version of
    the npz it belongs to. Returns [(key, backup key)] of the copies made.
    Raises on any error other than a missing object."""
    keys = [k for k in keys if k.endswith(BACKUP_SUFFIXES)]
    heads = {k: _head(s3_client, bucket, k) for k in keys}
    # the version of each night: from its npz (in this upload or already stored)
    versions = {}
    for k in sorted(keys, key=lambda k: not k.endswith(".npz")):     # npz first
        h = heads[k]
        if h is None:
            continue
        own = (h.get("Metadata") or {}).get(METADATA_KEY)
        if k.endswith(".npz"):
            versions[_stem(k)] = own or LEGACY_VERSION
        elif _stem(k) not in versions:
            npz = _head(s3_client, bucket, _stem(k) + ".npz")
            versions[_stem(k)] = own or ((npz or {}).get("Metadata") or {}).get(METADATA_KEY) or LEGACY_VERSION
    done = []
    for k in keys:
        if heads[k] is None:
            continue
        dest = backup_key(k, results_prefix, versions[_stem(k)])
        if _head(s3_client, bucket, dest) is not None:
            if log:
                log(f"Backup {dest} already exists; kept")
            continue
        s3_client.copy_object(Bucket=bucket, Key=dest, CopySource={"Bucket": bucket, "Key": k},
                              MetadataDirective="COPY")
        if log:
            log(f"Backed up {k} -> {dest}")
        done.append((k, dest))
    return done


def label(mode=None):
    """Text marking a plot, e.g. 'airglow processing v2.0 (reflag) 2026-12-15 cecc540'."""
    parts = [f"airglow processing v{PROCESSING_VERSION}"]
    if mode:
        parts.append(f"({mode})")
    parts.append(datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"))
    if git_commit():
        parts.append(git_commit())
    return " ".join(parts)


def mark_figure(fig, mode=None):
    """Write the processing version in the figure's lower right corner."""
    fig.text(0.995, 0.002, label(mode), ha="right", va="bottom", fontsize=7, color="0.35")
    return fig
