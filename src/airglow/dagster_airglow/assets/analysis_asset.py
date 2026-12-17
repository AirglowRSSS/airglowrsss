# Standard library imports
import os
import re
import tempfile
import traceback
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List

# Third-party imports
import dagster as dg
from botocore.exceptions import ClientError
from dagster import EnvVar, MetadataValue
from dagster_mysql import MySQLResource
from dagster_ncsa import S3ResourceNCSA

# Local imports
from airglow import FPIprocess, fpiinfo, fpi_names, cloud_baseline, calibration_history, processing_version
from airglow.exceptions import NoSkyImagesError, BadLaserError
from airglow.GitHubIssueHandler import SiteIssueManager, IssueType
from airglow.github_config import github_config


class AnalysisConfig(dg.Config):
    """Model representing the output from the unzip_chunked_archive asset."""

    site: str = "uao"
    observation_date: str = "20250429"
    instrument_name: Optional[str] = None
    fail_asset_on_all_errors: bool = False  # Set to True if you want the asset to fail when all processing fails
    # Also download the raw folders for the day before and after observation_date.
    # FPIprocess.process_instr defines a night as solar noon to solar noon and
    # searches all three folders, since images are not always filed under the
    # night's own date. False downloads only the night's own folder.
    include_adjacent_folders: bool = True
    # Cloud flags relative to the site's clear-sky baseline (cloud_baseline.py):
    # W1 above baseline + 8 C, W2 above baseline + 14 C, baseline from the
    # summaries of the previous 30 cloud-sensor files. The night's own file is
    # summarized and uploaded under cloud_baseline_prefix. False uses the fixed
    # [-22, -10] thresholds and writes no summary.
    use_cloud_baseline: bool = True
    cloud_baseline_prefix: str = cloud_baseline.SUMMARY_PREFIX
    # 'daily' (live runs: previous 30 files, guarded) or 'seasonal' (reprocessing:
    # seasonal fit to the nights on both sides; falls back to 'daily').
    cloud_baseline_method: str = "daily"
    # Laser calibration history (calibration_history.py): each laser night's
    # calibration is recorded under calibration_prefix, and a night without a
    # usable laser is fitted with the closest good earlier record instead of
    # default_params ("backward"; "nearest" also looks at later nights, for
    # backlog reprocessing). use_sky_center takes the fringe centre from the
    # night's sky images when it disagrees with that calibration by > 0.5 px.
    # False for use_calibration_history reads and writes no records.
    use_calibration_history: bool = True
    calibration_prefix: str = calibration_history.PREFIX
    calibration_search: str = "backward"
    use_sky_center: bool = True
    # Laser nights whose own calibration fails the history gate: unusable fringes
    # (too few laser images, centre scatter, failed fit) -> refit with the history
    # calibration; jumps from recent nights -> keep the fit, T1
    # (calibration_history.laser_verdict).
    handle_suspect_laser: bool = True

    @property
    def year(self) -> str:
        """Extract year from observation_date (format: YYYYMMDD)."""
        return self.observation_date[:4]

    @property
    def fpi_data_path(self) -> str:
        """Returns the S3 path for a single instrument.
        Only valid when instrument_name is set; raises if it is None."""
        if not self.instrument_name:
            raise ValueError(
                "fpi_data_path requires instrument_name to be set. "
                "Use fpi_data_paths() when iterating over all instruments."
            )
        return f"fpi/{self.instrument_name}/{self.site}/{self.year}/{self.observation_date}"

    def fpi_data_paths(self) -> list[str]:
        """Return S3 data paths for all relevant instruments.
        If instrument_name is set, returns a one-element list.
        Otherwise queries fpiinfo for every instrument at the site."""
        if self.instrument_name:
            return [self.fpi_data_path]
        nominal_dt = datetime.strptime(self.observation_date, "%Y%m%d")
        instruments = fpiinfo.get_instr_at(self.site, nominal_dt)
        return [
            f"fpi/{name}/{self.site}/{self.year}/{self.observation_date}"
            for name in instruments
        ]


class DagsterErrorHandler:
    """
    Enhanced error handler that integrates GitHubIssueHandler with Dagster logging.
    Mirrors the functionality from Sorter_OSN.py's _handle_processing_error and _handle_warning.
    """
    
    # Extended error type mapping
    EXTENDED_ERROR_LABELS = {
        "NoLaserImagesError": "error:no_laser_images",
        "NoSkyImagesError": "error:no_sky_images", 
        "BadLaserError": "error:laser_centerfinding",
        "LaserProcessingError": "error:laser_general",
        "InstrumentProcessingError": "error:instrument", 
        "BadDopplerReferenceError": "error:bad_doppler_reference",
        "ProcessingError": "error:processing_general",
        "FileNotFoundError": "error:file_not_found",
        "PermissionError": "error:permission_denied",
        "ValueError": "error:invalid_value",
        "KeyError": "error:missing_key",
        "IndexError": "error:index_out_of_range",
        "TypeError": "error:type_mismatch",
        "RuntimeError": "error:runtime"
    }
    
    def __init__(self, context: dg.AssetExecutionContext, site: str):
        self.context = context
        self.site = site
        self.logger = context.log
        
        # Initialize GitHub issue handler
        try:
            self.issue_manager = SiteIssueManager(
                token=github_config.github_token,
                repo_name=github_config.github_repo
            )
        except Exception as e:
            self.logger.error(f"Failed to initialize GitHub issue manager: {e}")
            self.issue_manager = None
    
    def _get_site_assignees(self) -> List[str]:
        """
        Get the list of GitHub usernames to assign issues for this site.
        Returns a list of GitHub usernames based on site configuration.
        """
        try:
            # Get site information from fpiinfo
            site_info = fpiinfo.get_site_info(self.site)
            
            # Check if assignees are defined in the site info
            if isinstance(site_info, dict) and 'github_assignees' in site_info:
                assignees = site_info['github_assignees']
                if isinstance(assignees, list):
                    return assignees
                elif isinstance(assignees, str):
                    return [assignees]  # Single assignee as string
            
            # Fallback: try to get from email addresses and convert to GitHub usernames
            # This assumes you have a mapping of email -> GitHub username
            if isinstance(site_info, dict) and 'email' in site_info:
                emails = site_info['email']
                if isinstance(emails, list):
                    # You could maintain a mapping of email -> GitHub username
                    # For now, we'll extract the username part before @ and hope it matches
                    github_usernames = []
                    for email in emails:
                        if '@' in email:
                            username = email.split('@')[0]
                            # You might want to validate these usernames exist on GitHub
                            github_usernames.append(username)
                    return github_usernames
                elif isinstance(emails, str) and '@' in emails:
                    return [emails.split('@')[0]]
            
        except Exception as e:
            self.logger.warning(f"Could not get assignees for site {self.site}: {e}")
        
        # Return empty list if no assignees found
        return []
    
    def _handle_processing_error(self, error: Exception, metadata: Dict[str, Any]) -> None:
        """
        Handle processing errors with enhanced logging and GitHub issue creation.
        Mirrors the _handle_processing_error function from Sorter_OSN.py
        """
        error_info = {
            "error_type": type(error).__name__,
            "error_message": str(error),
            "traceback": traceback.format_exc(),
            "timestamp": datetime.utcnow().isoformat(),
            "asset_name": self.context.asset_key.to_user_string(),
            "run_id": self.context.run_id,
            "site": self.site,
            **metadata
        }
        
        # Log the error with Dagster
        self.logger.error(
            f"Processing error in {error_info['asset_name']} for site {self.site}: {error_info['error_message']}",
            extra={
                "dagster_metadata": {
                    "error_details": MetadataValue.json(error_info),
                    "error_traceback": MetadataValue.text(error_info["traceback"]),
                    "site": MetadataValue.text(self.site),
                    "error_type": MetadataValue.text(error_info["error_type"])
                }
            }
        )
        
        # Create GitHub issue if manager is available
        if self.issue_manager:
            try:
                # Determine error type for proper labeling
                error_type = type(error).__name__
                
                # Get assignees for this site
                assignees = self._get_site_assignees()
                if assignees:
                    self.logger.info(f"Assigning GitHub issue to: {', '.join(assignees)}")
                
                # Use our extended error labels if the original doesn't have it
                if hasattr(self.issue_manager, 'ERROR_LABELS') and error_type not in self.issue_manager.ERROR_LABELS:
                    if error_type in self.EXTENDED_ERROR_LABELS:
                        # Temporarily add the error type to the issue manager's labels
                        self.issue_manager.ERROR_LABELS[error_type] = self.EXTENDED_ERROR_LABELS[error_type]
                        self.logger.info(f"Added missing error type '{error_type}' to issue manager")
                
                # Create the issue with assignees
                issue = self.issue_manager.handle_processing_issue(
                    site_id=self.site,
                    message=str(error),
                    category=IssueType.ERROR,
                    error_type=error_type,
                    additional_context={
                        "Asset": error_info["asset_name"],
                        "Run ID": error_info["run_id"],
                        "Timestamp": error_info["timestamp"],
                        "Traceback": error_info["traceback"],
                        "Error Type": error_type,
                        **metadata
                    }
                )
                
                # Assign the issue to the appropriate users
                if issue and assignees:
                    try:
                        issue.edit(assignees=assignees)
                        self.logger.info(f"Successfully assigned issue to: {', '.join(assignees)}")
                    except Exception as assign_error:
                        self.logger.warning(f"Failed to assign issue to {assignees}: {assign_error}")
                
                self.logger.info(f"Created GitHub issue for error: {error_type} at site {self.site}")
                    
            except Exception as github_error:
                self.logger.error(f"Failed to create GitHub issue: {github_error}")
                # Log the original error details since GitHub issue creation failed
                self.logger.error(f"Original error was: {type(error).__name__}: {str(error)}")
                self.logger.error(f"Error context: {metadata}")
    
    def _handle_warning(self, warning_message: str, metadata: Dict[str, Any]) -> None:
        """
        Handle warnings with enhanced logging and optional GitHub issue creation.
        Mirrors the _handle_warning function from Sorter_OSN.py
        """
        warning_info = {
            "warning_message": warning_message,
            "timestamp": datetime.utcnow().isoformat(),
            "asset_name": self.context.asset_key.to_user_string(),
            "run_id": self.context.run_id,
            "site": self.site,
            **metadata
        }
        
        # Log the warning with Dagster
        self.logger.warning(
            f"Processing warning in {warning_info['asset_name']} for site {self.site}: {warning_message}",
            extra={
                "dagster_metadata": {
                    "warning_details": MetadataValue.json(warning_info),
                    "site": MetadataValue.text(self.site)
                }
            }
        )
        
        # Create GitHub issue if manager is available
        if self.issue_manager:
            try:
                # Get assignees for this site
                assignees = self._get_site_assignees()
                if assignees:
                    self.logger.info(f"Assigning GitHub warning issue to: {', '.join(assignees)}")
                
                # Create the warning issue
                issue = self.issue_manager.handle_processing_issue(
                    site_id=self.site,
                    message=warning_message,
                    category=IssueType.WARNING,
                    additional_context={
                        "Asset": warning_info["asset_name"],
                        "Run ID": warning_info["run_id"],
                        "Timestamp": warning_info["timestamp"],
                        **metadata
                    }
                )
                
                # Assign the issue to the appropriate users
                if issue and assignees:
                    try:
                        issue.edit(assignees=assignees)
                        self.logger.info(f"Successfully assigned warning issue to: {', '.join(assignees)}")
                    except Exception as assign_error:
                        self.logger.warning(f"Failed to assign warning issue to {assignees}: {assign_error}")
                
                self.logger.info(f"Created GitHub issue for warning at site {self.site}")
                
            except Exception as github_error:
                self.logger.error(f"Failed to create GitHub issue for warning: {github_error}")


def get_instrument_info(site, year, doy, instr_name: Optional[str] = None):
    """Return instrument metadata for a single instrument.

    If instr_name is provided it is used directly.
    If it is None, the first instrument returned by fpiinfo.get_instr_at is used.
    """
    nominal_dt = datetime(year, 1, 1) + timedelta(days=doy - 1)
    if instr_name is None:
        instr_name = fpiinfo.get_instr_at(site, nominal_dt)[0]

    site_name = fpiinfo.get_site_of(instr_name, nominal_dt)
    datestr = nominal_dt.strftime("%Y%m%d")
    instrsitedate = instr_name + "_" + site_name + "_" + datestr

    # Read expected_tags from the instrument, not the site
    instr_info = fpiinfo.get_instr_info(instr_name, nominal_dt)
    expected_tags = instr_info.get('expected_tags', ['XR'])

    return instr_name, site_name, datestr, instrsitedate, expected_tags


def get_all_instruments(site, year, doy) -> list[str]:
    """Return every instrument name active at *site* on the given date."""
    nominal_dt = datetime(year, 1, 1) + timedelta(days=doy - 1)
    return list(fpiinfo.get_instr_at(site, nominal_dt))


def fpi_night_data_paths(
    instr_name: str,
    site: str,
    observation_date: str,
    include_adjacent: bool = True,
) -> list[str]:
    """Return the S3 raw-data prefixes needed to process one night.

    With *include_adjacent*, returns the folders for observation_date - 1,
    observation_date and observation_date + 1 (in that order), each under its
    own year, matching the folders FPIprocess.process_instr searches.
    """
    nominal_dt = datetime.strptime(observation_date, "%Y%m%d")
    offsets = (-1, 0, 1) if include_adjacent else (0,)
    paths = []
    for offset in offsets:
        dir_dt = nominal_dt + timedelta(days=offset)
        paths.append(
            f"fpi/{instr_name}/{site}/{dir_dt:%Y}/{dir_dt:%Y%m%d}"
        )
    return paths


def cloud_night_keys(site: str, observation_date: str) -> list[str]:
    """Return the S3 keys to try for the cloud-sensor logs one night needs.

    FPIprocess.process_instr reads Cloud_{site}_{YYYYMMDD}.txt for the local
    dates of the first and last sky image: observation_date and the day after.
    A log is normally stored under its own year, but unzip_chunked_archive
    stores it under the year of the night it was uploaded with, so when the
    two differ (Dec 31 -> Jan 1) both year folders are tried.
    """
    nominal_dt = datetime.strptime(observation_date, "%Y%m%d")
    keys = []
    for offset in (0, 1):
        log_dt = nominal_dt + timedelta(days=offset)
        fname = f"Cloud_{site}_{log_dt:%Y%m%d}.txt"
        for year_folder in (f"{log_dt:%Y}", f"{nominal_dt:%Y}"):
            key = f"cloudsensor/{site}/{year_folder}/{fname}"
            if key not in keys:
                keys.append(key)
    return keys


def prepare_cloud_thresholds(
    context,
    s3_client,
    bucket: str,
    site: str,
    observation_date: str,
    local_root: str,
    prefix: str = cloud_baseline.SUMMARY_PREFIX,
    method: str = "daily",
) -> tuple[Optional[float], list[float], str]:
    """Summarize and upload the night's own cloud-sensor file, then return
    (baseline, [W1, W2], source) from the stored summaries
    (cloud_baseline.site_baseline; source says which estimate was used).

    Never raises: any problem falls back to the fixed thresholds with a warning,
    so cloud flags can never stop a night from being processed.
    """
    try:
        site_info = fpiinfo.get_site_info(site)
        own = [k for k in cloud_night_keys(site, observation_date)
               if k.endswith(f"_{observation_date}.txt")]
        local = next((os.path.join(local_root, k) for k in own
                      if os.path.exists(os.path.join(local_root, k))), None)
        if local is None:
            context.log.info(f"No cloud file for {site} {observation_date}; no baseline summary written")
        else:
            summary = cloud_baseline.summarize_file(local, site, observation_date, site_info)
            if summary is not None:
                key = cloud_baseline.upload_summary(s3_client, bucket, summary, prefix)
                context.log.info(f"Cloud baseline summary ({summary['n']} night samples) -> {key}")
    except Exception as err:
        context.log.warning(f"Could not write the cloud baseline summary: {err}")

    try:
        base, thresh, source = cloud_baseline.site_baseline(
            s3_client, bucket, site, observation_date, prefix, method=method)
    except Exception as err:
        context.log.warning(f"Could not read cloud baseline summaries: {err}")
        base, thresh, source = None, list(cloud_baseline.DEFAULT_THRESH), "fixed"
    if base is None:
        context.log.warning(
            f"No cloud baseline for {site} {observation_date} (too few clear-sky "
            f"summaries); using fixed thresholds {thresh}"
        )
    else:
        context.log.info(
            f"Cloud baseline for {site} {observation_date}: {base:.1f} C ({source}); thresholds {thresh}"
        )
    return base, thresh, source


def download_fpi_data(
    context: dg.AssetExecutionContext,
    s3: S3ResourceNCSA,
    site,
    year,
    datestr,
    instr_name,
    target_dir,
    fpi_data_paths: list[str],
    cloud_cover_keys: list[str],
    bucket_prefix_dir: str = "",
):
    """Download FPI data files from cloud storage.

    *instr_name* must be supplied by the caller; this function no longer
    derives it internally. Every prefix in *fpi_data_paths* is downloaded;
    a prefix with no objects (e.g. a missing neighbouring folder) is skipped.
    Each key in *cloud_cover_keys* is downloaded if it exists and skipped if
    not (a missing log gives the "no cloud data" flag in process_instr).
    """

    created_files = []

    # Download FPI data
    for fpi_data_path in fpi_data_paths:
        context.log.info(f"Downloading FPI data for {fpi_data_path}")

        files = s3.list_files(EnvVar("DEST_BUCKET").get_value(), fpi_data_path, "")
        context.log.info(f"Found {len(files)} file(s) under {fpi_data_path}")

        for f in files:
            relative_path = os.path.dirname(f[len(bucket_prefix_dir):])
            relative_file = f[len(bucket_prefix_dir):]

            local_path = os.path.join(target_dir, relative_path)
            os.makedirs(local_path, exist_ok=True)

            local_file = os.path.join(target_dir, relative_file)
            s3.get_client().download_file(
                Bucket=EnvVar("DEST_BUCKET").get_value(), Key=f, Filename=local_file
            )

            created_files.append(local_file)

    # Download cloud sensor data
    context.log.info(f"Downloading cloud sensor data for {site} on {datestr}")

    for f in cloud_cover_keys:
        relative_path = os.path.dirname(f[len(bucket_prefix_dir):])
        relative_file = f[len(bucket_prefix_dir):]

        local_path = os.path.join(target_dir, relative_path)
        os.makedirs(local_path, exist_ok=True)

        local_file = os.path.join(target_dir, relative_file)

        try:
            s3.get_client().download_file(
                Bucket=EnvVar("DEST_BUCKET").get_value(), Key=f, Filename=local_file
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
                context.log.info(f"Cloud cover file not found, skipping: {f}")
                continue
            raise

        context.log.info(f"Downloaded cloud cover file: {f}")
        created_files.append(local_file)

    return created_files


def upload_results(
    context: dg.AssetExecutionContext,
    s3: S3ResourceNCSA,
    local_dir: str,
    object_prefix: str,
    backup_prefix: Optional[str] = None,
):
    """Upload the results to cloud storage. With backup_prefix (the root the
    files go under, e.g. 'results'), existing .npz/.log/.png objects are first backed up
    (processing_version.backup_before_upload); if that fails nothing is uploaded."""
    if not os.path.exists(local_dir):
        context.log.info(f"Local directory {local_dir} does not exist.")
        return

    # Upload the results to the cloud storage
    bucket_name = EnvVar("DEST_BUCKET").get_value()
    s3_client = s3.get_client()
    context.log.info(f"Uploading results to /{object_prefix}")

    # Ensure the prefix ends with a slash if it's not empty
    if object_prefix and not object_prefix.endswith("/"):
        object_prefix += "/"

    uploaded_files = []

    if backup_prefix:
        keys = [object_prefix + os.path.relpath(os.path.join(r, f), local_dir)
                for r, _, fs in os.walk(local_dir) for f in fs]
        processing_version.backup_before_upload(
            s3_client, bucket_name, keys, backup_prefix, log=context.log.info)

    # Walk through the directory
    for root, dirs, files in os.walk(local_dir):
        for file in files:
            # Get the full local path
            local_path = os.path.join(root, file)

            # Calculate the relative path from the base directory
            relative_path = os.path.relpath(local_path, local_dir)

            # Create the S3 object key with the prefix
            s3_key = object_prefix + relative_path

            try:
                # Upload the file
                s3_client.upload_file(local_path, bucket_name, s3_key,
                                      ExtraArgs=processing_version.upload_extra_args(s3_key))
                uploaded_files.append(local_path)
                context.log.info(
                    f"Uploaded {local_path} to s3://{bucket_name}/{s3_key}"
                )
            except Exception as e:
                print(f"Error uploading {local_path}: {str(e)}")

    return uploaded_files


def _image_tag(filename: str) -> Optional[str]:
    """Tag of an FPI image filename: 'UAO_XR_20221129_121336.hdf5' -> 'XR',
    'UAO_X_20091103_210000_001.img' -> 'X', legacy 'X20091103001.img' -> 'X'."""
    name = os.path.basename(filename)
    if not name.endswith((".img", ".hdf5")):
        return None
    if "_" in name:
        return name.split("_")[1]
    match = re.match(r"([A-Z]+)\d", name)
    return match.group(1) if match else None


def find_sky_tags(fpi_dir: str) -> list[str]:
    """Sky-line tags of the images downloaded under *fpi_dir*, in
    fpi_names.SKY_LINE_TAGS order."""
    found = set()
    for _, _, files in os.walk(fpi_dir):
        for f in files:
            tag = _image_tag(f)
            if tag in fpi_names.SKY_LINE_TAGS:
                found.add(tag)
    return [t for t in fpi_names.SKY_LINE_TAGS if t in found]


def plan_sky_tags(present_tags: list[str], expected_tags: list[str]) -> tuple[list[str], list[str]]:
    """Return (tags to process, expected lines with no images).

    Every sky tag present in the data is processed, whatever fpiinfo expects:
    tags changed over time (DASI red was 'X' until mid-2023, then 'XR'; 'G' was
    used at uao in 2021). expected_tags is used only to report a line (red or
    green) that was expected but has no images.
    """
    present_lines = {fpi_names.line_of(t) for t in present_tags}
    expected_lines = {fpi_names.line_of(t) for t in expected_tags} - {None}
    missing = sorted(expected_lines - present_lines)
    return list(present_tags), missing


def record_calibration(context, s3_client, bucket, npz_path, instr_name, site,
                       observation_date, prefix=calibration_history.PREFIX):
    """Store the laser calibration of a just-processed night. Never raises:
    the history is an aid for later nights and must not fail this one."""
    import numpy as np
    try:
        with np.load(npz_path, allow_pickle=True) as data:
            results = data["FPI_Results"].reshape(-1)[0]
        rec = calibration_history.record_laser_night(
            s3_client, bucket, results, instr_name, site, observation_date,
            source=os.path.basename(npz_path), prefix=prefix)
        if rec is None:
            context.log.info(f"No laser calibration to record from {os.path.basename(npz_path)}")
        else:
            gate = rec["gate"]
            context.log.info(
                f"Recorded laser calibration of {instr_name} {observation_date}: "
                f"gate {'passed' if gate['passed'] else 'failed ' + str(gate['reasons'])}"
                f"{', calibration break' if rec['break'] else ''}")
        return rec
    except Exception as err:
        context.log.warning(f"Could not record the laser calibration of {instr_name} {observation_date}: {err}")
        return None


def lookup_calibration(context, s3_client, bucket, instr_name, site, observation_date,
                       search="backward", prefix=calibration_history.PREFIX):
    """The calibration for a night without a usable laser, or None (default_params).
    Never raises."""
    try:
        cal = calibration_history.find_calibration(
            s3_client, bucket, instr_name, site, observation_date, search=search, prefix=prefix)
    except Exception as err:
        context.log.warning(f"Could not read the calibration history of {instr_name}: {err}")
        return None
    if cal is None:
        context.log.warning(f"No laser calibration history for {instr_name} at {site}; using default_params")
    else:
        context.log.info(
            f"Using the laser calibration of {cal['night']} ({cal['age_days']} days"
            f"{', across a calibration break' if cal['across_break'] else ''}) for {instr_name} {observation_date}")
    return cal


def tagged_instrsitedate(instrsitedate: str, sky_line_tag: str) -> str:
    """Base name process_instr uses for a tag's npz/log (see fpi_names.line_suffix)."""
    return instrsitedate + fpi_names.line_suffix(sky_line_tag)


def failed_logs_prefix(results_path: str, year) -> str:
    """S3 prefix for logs of line-nights that ended without an npz."""
    return f"{results_path}/{year}/failed"


def quarantine_failed_logs(
    context: dg.AssetExecutionContext,
    s3: S3ResourceNCSA,
    local_paths: list[str],
    failed_prefix: str,
) -> list[str]:
    """Upload logs of a failed line-night to *failed_prefix* and delete them locally.

    Deleting them keeps a later successful tag's upload_results (which uploads
    the whole results directory) from pushing them into results/, where they
    could overwrite the log of an earlier good run. Upload problems are logged
    but never raised, so they cannot mask the processing error.
    """
    bucket_name = EnvVar("DEST_BUCKET").get_value()
    uploaded = []
    for local_path in local_paths:
        if not os.path.exists(local_path):
            continue
        s3_key = f"{failed_prefix}/{os.path.basename(local_path)}"
        try:
            s3.get_client().upload_file(local_path, bucket_name, s3_key)
            uploaded.append(s3_key)
            context.log.info(f"Uploaded failure log to s3://{bucket_name}/{s3_key}")
        except Exception as e:
            context.log.warning(f"Could not upload failure log {local_path}: {e}")
        os.remove(local_path)
    return uploaded


def clear_failed_logs(
    context: dg.AssetExecutionContext,
    s3: S3ResourceNCSA,
    name: str,
    failed_prefix: str,
) -> None:
    """Remove failure logs of an earlier attempt once *name* has succeeded,
    so failed/ only lists line-nights that currently have no npz."""
    bucket_name = EnvVar("DEST_BUCKET").get_value()
    for suffix in (".log", "_laser.log"):
        s3_key = f"{failed_prefix}/{name}{suffix}"
        try:
            s3.get_client().delete_object(Bucket=bucket_name, Key=s3_key)
        except Exception as e:
            context.log.warning(f"Could not remove old failure log {s3_key}: {e}")


def analyze_data(
    context: dg.AssetExecutionContext,
    config: AnalysisConfig,
    s3: S3ResourceNCSA,
    mysql: MySQLResource,
) -> str:
    """
    Analyze the data and return the analysis result.
    Enhanced with comprehensive error handling and GitHub issue creation.
    """
    # Initialize error handler
    error_handler = DagsterErrorHandler(context, config.site)
    
    # Track processing statistics
    processing_stats = {
        "total_processed": 0,
        "successful": 0,
        "errors": 0,
        "warnings": 0,
        "sky_line_tags_processed": []
    }
    
    observation_date = config.observation_date
    date_obj = datetime.strptime(observation_date, "%Y%m%d")
    doy = date_obj.timetuple().tm_yday
    year = int(config.year)

    # -----------------------------------------------------------------------
    # Resolve which instruments to process
    # -----------------------------------------------------------------------
    if config.instrument_name:
        instruments_to_process = [config.instrument_name]
        context.log.info(f"Using pinned instrument from config: {config.instrument_name}")
    else:
        instruments_to_process = get_all_instruments(config.site, year, doy)
        context.log.info(
            f"No instrument_name specified; found {len(instruments_to_process)} "
            f"instrument(s) at site '{config.site}': {instruments_to_process}"
        )

    # -----------------------------------------------------------------------
    # Process each instrument
    # -----------------------------------------------------------------------
    with tempfile.TemporaryDirectory() as temp_dir:
        try:
            for instr_name in instruments_to_process:
                context.log.info(f"--- Starting processing for instrument: {instr_name} ---")

                _, site_name, datestr, instrsitedate, expected_tags = get_instrument_info(
                    config.site, year, doy, instr_name=instr_name
                )

                context.log.info("Instrument name: %s", instr_name)
                context.log.info("Site name: %s", site_name)
                context.log.info("Date string: %s", datestr)
                context.log.info("Instrument site date: %s", instrsitedate)
                context.log.info(f"Expected sky tags: {expected_tags}")

                # Each instrument gets its own subdirectory so outputs don't collide
                instr_temp = os.path.join(temp_dir, instr_name)
                fpi_dir = os.path.join(instr_temp, "fpi/")
                bw_dir = os.path.join(instr_temp, "cloudsensor/")
                x300_dir = os.path.join(instr_temp, "templogs/x300/")
                results_stub = os.path.join(instr_temp, "test/results/")
                madrigal_stub = os.path.join(instr_temp, "test/madrigal/")
                share_stub = os.path.join(instr_temp, "share/")
                temp_plots_stub = os.path.join(instr_temp, "temporary_plots/")

                for directory in [fpi_dir, bw_dir, x300_dir, results_stub,
                                  madrigal_stub, share_stub, temp_plots_stub]:
                    os.makedirs(directory, exist_ok=True)

                instr_fpi_data_paths = fpi_night_data_paths(
                    instr_name,
                    config.site,
                    observation_date,
                    include_adjacent=config.include_adjacent_folders,
                )

                instr_cloud_cover_keys = cloud_night_keys(config.site, observation_date)

                try:
                    download_fpi_data(
                        context=context,
                        s3=s3,
                        site=config.site,
                        year=year,
                        datestr=observation_date,
                        instr_name=instr_name,
                        target_dir=instr_temp,
                        fpi_data_paths=instr_fpi_data_paths,
                        cloud_cover_keys=instr_cloud_cover_keys,
                    )
                except Exception as download_error:
                    error_handler._handle_processing_error(
                        download_error,
                        {
                            "step": "data_download",
                            "instrument": instr_name,
                            "fpi_data_paths": instr_fpi_data_paths,
                            "cloud_cover_keys": instr_cloud_cover_keys,
                        }
                    )
                    raise

                if config.use_cloud_baseline:
                    cloud_base, cloud_thresh, cloud_source = prepare_cloud_thresholds(
                        context, s3.get_client(), EnvVar("DEST_BUCKET").get_value(),
                        config.site, observation_date, instr_temp,
                        prefix=config.cloud_baseline_prefix,
                        method=config.cloud_baseline_method,
                    )
                else:
                    cloud_base, cloud_thresh, cloud_source = None, list(cloud_baseline.DEFAULT_THRESH), "fixed"

                calibration_recorded = not config.use_calibration_history
                no_laser_calibration = "unset"   # looked up once, on the first night without a usable laser
                laser_gate = None                # the night's laser gate, once recorded
                suspect_refit = False            # laser calibration rejected: fit with the history instead

                present_tags = find_sky_tags(fpi_dir)
                tags_to_process, missing_lines = plan_sky_tags(present_tags, expected_tags)
                context.log.info(
                    f"Sky tags in data: {present_tags}; processing {tags_to_process}"
                )
                for line in missing_lines:
                    processing_stats["warnings"] += 1
                    warning_message = (
                        f"No {line}-line sky images found for {instr_name} on {datestr} "
                        f"(expected tags {expected_tags}, found {present_tags})"
                    )
                    context.log.warning(warning_message)
                    error_handler._handle_warning(
                        warning_message=warning_message,
                        metadata={"instrument": instr_name, "datestr": datestr,
                                  "expected_tags": expected_tags, "present_tags": present_tags},
                    )

                for sky_line_tag in tags_to_process:
                    processing_stats["total_processed"] += 1
                    processing_stats["sky_line_tags_processed"].append(sky_line_tag)

                    tag_name = tagged_instrsitedate(instrsitedate, sky_line_tag)
                    tag_log = os.path.join(results_stub, f"{tag_name}.log")
                    failed_prefix = failed_logs_prefix(EnvVar("RESULTS_PATH").get_value(), year)

                    context.log.info(f"Processing sky line tag: {sky_line_tag}")
                    context.log.info(f"Cloud directory: {bw_dir}")

                    step_context = {
                        "sky_line_tag": sky_line_tag,
                        "instrument": instr_name,
                        "year": year,
                        "doy": doy,
                        "datestr": datestr,
                        "processing_step": "FPIprocess.process_instr"
                    }

                    try:
                        if suspect_refit:
                            raise BadLaserError(f"Laser calibration of {instr_name} {datestr} rejected by the history gate")
                        warning = FPIprocess.process_instr(
                            instr_name,
                            year,
                            doy,
                            laser_gate=laser_gate,
                            mysql=mysql,
                            sky_line_tag=sky_line_tag,
                            fpi_dir=fpi_dir,
                            bw_dir=bw_dir,
                            cloud_thresh=cloud_thresh,
                            cloud_baseline=cloud_base, cloud_baseline_source=cloud_source,
                            send_to_madrigal=True,
                            send_to_website=True,
                            x300_dir=x300_dir,
                            results_stub=results_stub,
                            madrigal_stub=madrigal_stub,
                            share_stub=share_stub,
                            temp_plots_stub=temp_plots_stub,
                        )

                        if warning:
                            processing_stats["warnings"] += 1
                            error_handler._handle_warning(
                                warning_message=str(warning),
                                metadata=step_context
                            )

                        if not calibration_recorded:
                            # The laser fit does not depend on the sky line: record it once.
                            rec = record_calibration(
                                context, s3.get_client(), EnvVar("DEST_BUCKET").get_value(),
                                os.path.join(results_stub, f"{tag_name}.npz"),
                                instr_name, config.site, observation_date,
                                prefix=config.calibration_prefix,
                            )
                            calibration_recorded = rec is not None
                            verdict, reasons = calibration_history.laser_verdict(rec["gate"] if rec else None)
                            if config.handle_suspect_laser and verdict == "refit":
                                if no_laser_calibration == "unset":
                                    no_laser_calibration = lookup_calibration(
                                        context, s3.get_client(), EnvVar("DEST_BUCKET").get_value(),
                                        instr_name, config.site, observation_date,
                                        search=config.calibration_search,
                                        prefix=config.calibration_prefix,
                                    )
                                if no_laser_calibration is not None:
                                    context.log.warning(
                                        f"Laser calibration of {instr_name} {datestr} failed {reasons}: "
                                        f"refitting with the calibration history")
                                    suspect_refit = True
                                    raise BadLaserError(f"Laser calibration rejected: {reasons}")
                                # No history to fall back on: a suspect laser beats default_params.
                                verdict = "flag"
                            if config.handle_suspect_laser and verdict == "flag":
                                # Re-flag this tag from its npz; later tags get the gate directly.
                                context.log.warning(
                                    f"Laser calibration of {instr_name} {datestr} failed {reasons}: temperatures T1")
                                laser_gate = rec["gate"]
                                warning = FPIprocess.process_instr(
                                    instr_name, year, doy, use_npz=True, laser_gate=laser_gate,
                                    mysql=mysql, sky_line_tag=sky_line_tag, fpi_dir=fpi_dir, bw_dir=bw_dir,
                                    cloud_thresh=cloud_thresh, cloud_baseline=cloud_base, cloud_baseline_source=cloud_source,
                                    send_to_madrigal=True, send_to_website=True, x300_dir=x300_dir,
                                    results_stub=results_stub, madrigal_stub=madrigal_stub,
                                    share_stub=share_stub, temp_plots_stub=temp_plots_stub,
                                )

                        try:
                            results_path = EnvVar("RESULTS_PATH").get_value()
                            upload_results(
                                context, s3, results_stub, f"{results_path}/{year}",
                                backup_prefix=results_path,
                            )

                            summary_path = EnvVar("SUMMARY_IMAGES_PATH").get_value()
                            upload_results(
                                context, s3, temp_plots_stub, f"{summary_path}/{year}",
                                backup_prefix=summary_path,
                            )

                            madrigal_path = EnvVar("MADRIGAL_PATH").get_value()
                            upload_results(
                                context, s3, madrigal_stub, f"{madrigal_path}/{year}"
                            )

                            processing_stats["successful"] += 1
                            context.log.info(f"Successfully processed and uploaded results for {sky_line_tag}")
                            clear_failed_logs(context, s3, tag_name, failed_prefix)

                        except Exception as upload_error:
                            error_handler._handle_processing_error(
                                upload_error,
                                {**step_context, "error_location": "results_upload"}
                            )
                            processing_stats["warnings"] += 1

                    except NoSkyImagesError as no_sky_error:
                        processing_stats["warnings"] += 1
                        warning_message = f"No {sky_line_tag} sky images found for {instr_name} on {datestr}"
                        context.log.warning(warning_message)

                        error_handler._handle_warning(
                            warning_message=warning_message,
                            metadata=step_context
                        )
                        quarantine_failed_logs(context, s3, [tag_log], failed_prefix)

                    except BadLaserError as base_laser_error:
                        warning_message = f"Bad laser images for {instr_name} on {datestr}. Attempting zenith reference."
                        context.log.warning(warning_message)

                        # The zenith attempt rewrites the log; keep the laser attempt's
                        # log outside results_stub in case the zenith attempt fails too.
                        laser_log = os.path.join(instr_temp, "failed_logs", f"{tag_name}_laser.log")
                        if os.path.exists(tag_log):
                            os.makedirs(os.path.dirname(laser_log), exist_ok=True)
                            os.replace(tag_log, laser_log)

                        if no_laser_calibration == "unset":
                            no_laser_calibration = None
                            if config.use_calibration_history:
                                no_laser_calibration = lookup_calibration(
                                    context, s3.get_client(), EnvVar("DEST_BUCKET").get_value(),
                                    instr_name, config.site, observation_date,
                                    search=config.calibration_search,
                                    prefix=config.calibration_prefix,
                                )

                        try:
                            warning = FPIprocess.process_instr(
                                instr_name,
                                year,
                                doy,
                                reference='zenith',
                                calibration=no_laser_calibration,
                                use_sky_center=config.use_sky_center,
                                mysql=mysql,
                                sky_line_tag=sky_line_tag,
                                fpi_dir=fpi_dir,
                                bw_dir=bw_dir,
                                cloud_thresh=cloud_thresh,
                                cloud_baseline=cloud_base, cloud_baseline_source=cloud_source,
                                send_to_madrigal=True,
                                send_to_website=True,
                                x300_dir=x300_dir,
                                results_stub=results_stub,
                                madrigal_stub=madrigal_stub,
                                share_stub=share_stub,
                                temp_plots_stub=temp_plots_stub,
                            )

                            if warning:
                                processing_stats["warnings"] += 1
                                error_handler._handle_warning(
                                    warning_message=str(warning),
                                    metadata=step_context
                                )

                            try:
                                results_path = EnvVar("RESULTS_PATH").get_value()
                                upload_results(
                                    context, s3, results_stub, f"{results_path}/{year}",
                                    backup_prefix=results_path,
                                )

                                summary_path = EnvVar("SUMMARY_IMAGES_PATH").get_value()
                                upload_results(
                                    context, s3, temp_plots_stub, f"{summary_path}/{year}",
                                    backup_prefix=summary_path,
                                )

                                madrigal_path = EnvVar("MADRIGAL_PATH").get_value()
                                upload_results(
                                    context, s3, madrigal_stub, f"{madrigal_path}/{year}"
                                )

                                processing_stats["successful"] += 1
                                context.log.info(f"Successfully processed and uploaded results for {sky_line_tag}")
                                clear_failed_logs(context, s3, tag_name, failed_prefix)

                            except Exception as upload_error:
                                error_handler._handle_processing_error(
                                    upload_error,
                                    {**step_context, "error_location": "results_upload"}
                                )
                                processing_stats["warnings"] += 1

                            processing_stats["warnings"] += 1
                            error_handler._handle_warning(
                                warning_message=str(f"Bad laser images - analyzed with zenith reference for {instr_name} on {datestr}"),
                                metadata=step_context
                            )

                        except Exception as processing_error:
                            processing_stats["errors"] += 1
                            error_type = type(processing_error).__name__
                            context.log.error(f"Processing error with zenith reference in {sky_line_tag}: {error_type} - {str(processing_error)}")
                            error_handler._handle_processing_error(
                                processing_error,
                                step_context
                            )
                            quarantine_failed_logs(context, s3, [tag_log, laser_log], failed_prefix)
                            context.log.warning(f"Continuing processing despite error in {sky_line_tag}: {error_type}")
                            continue

                    except Exception as processing_error:
                        processing_stats["errors"] += 1
                        error_type = type(processing_error).__name__
                        context.log.error(f"Processing error in {sky_line_tag}: {error_type} - {str(processing_error)}")
                        error_handler._handle_processing_error(
                            processing_error,
                            step_context
                        )
                        quarantine_failed_logs(context, s3, [tag_log], failed_prefix)
                        context.log.warning(f"Continuing processing despite error in {sky_line_tag}: {error_type}")
                        continue

            # Log final processing statistics
            context.log.info(f"Processing completed. Stats: {processing_stats}")

            if processing_stats["errors"] > 0:
                if processing_stats["successful"] == 0:
                    warning_message = f"All processing failed: {processing_stats['errors']} errors occurred across all sky line tags"
                    if config.fail_asset_on_all_errors:
                        raise RuntimeError(f"All processing failed. {processing_stats['errors']} errors occurred.")
                    else:
                        context.log.error(warning_message)
                        return f"failed_all_processing_{processing_stats['errors']}_errors"

        except Exception as main_error:
            error_handler._handle_processing_error(
                main_error,
                {
                    "error_location": "main_processing_loop",
                    "processing_stats": processing_stats,
                    "year": year,
                    "doy": doy,
                }
            )
            raise

    return "ok"


@dg.asset(
    name="analyze_data_pipeline",
    deps=["unzip_chunked_archive"],
)
def analyze_data_pipeline(
    context: dg.AssetExecutionContext,
    s3: S3ResourceNCSA,
    mysql: MySQLResource,
) -> str:
    """
    Pipeline asset that analyzes the data and returns the analysis result.
    Enhanced with comprehensive error handling and GitHub integration.
    """
    # Convert the metadata produced by the unzip_chunked_archive asset to an
    # AnalysisConfig object. Only use records from this run to avoid
    # cross-contamination
    materialization_records = context.instance.get_records_for_run(
        run_id=context.run_id,
        of_type=dg.DagsterEventType.ASSET_MATERIALIZATION
    ).records

    # Index by asset key so we can find the one we want in multi-step DAG
    materialization_dict = {
        record.asset_key.to_python_identifier(): record.asset_materialization.metadata
        for record in materialization_records
    }

    upstream_metadata = materialization_dict['unzip_chunked_archive']['analysis_config'].data

    analysis_config = AnalysisConfig(**upstream_metadata)
    context.log.info(f"Analysis config: {analysis_config}")
    return analyze_data(context, analysis_config, s3, mysql)


@dg.asset(
    name="reanalyze_data",
)
def reanalyze_data(
    context: dg.AssetExecutionContext,
    config: AnalysisConfig,
    s3: S3ResourceNCSA,
    mysql: MySQLResource,
) -> str:
    """
    Run the analysis again without needing to extract the data again.
    Enhanced with comprehensive error handling and GitHub integration.
    """
    return analyze_data(context, config, s3, mysql)