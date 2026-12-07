"""Configuration: storage settings (.env), thresholds, and instrument presets (YAML).

Credentials are read from the environment / a .env file only. Both the Dagster
variable names (as used in the deployment's .env) and the names used by
``airglow.cloud_storage.Configuration`` are accepted; the first one set wins.
"""
from __future__ import annotations

import datetime as _dt
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULT_PRESETS = PACKAGE_DIR / "presets.yaml"

# (setting, env var names in priority order, default)
_ENV_KEYS: dict[str, tuple[tuple[str, ...], str | None]] = {
    "endpoint_url": (("AWS_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL"), "https://ncsa.osn.xsede.org"),
    "access_key": (("AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY"), None),
    "secret_key": (("AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY"), None),
    "bucket": (("DEST_BUCKET",), "airglow"),
    # Dagster uploads npz to f"{RESULTS_PATH}/{year}" (analysis_asset.py).
    "results_prefix": (("RESULTS_PATH", "AWS_RESULTS_PREFIX"), "results"),
    "raw_prefix": (("FPI_UPTIME_RAW_PREFIX", "AWS_FPI_PREFIX"), "fpi"),
    "cloud_prefix": (("FPI_UPTIME_CLOUD_PREFIX", "AWS_CLOUDSENSOR_PREFIX"), "cloudsensor"),
}

# Defaults mirror the pipeline (FPI.py / FPIprocess.py); override in YAML.
DEFAULT_THRESHOLDS: dict[str, float] = {
    "las_i_thresh": 13.0,          # FPI.LAS_I_THRESH: appx_I = p95 - p5 below this -> dropped
    "laser_dev_frac": 0.20,        # laser_is_drifting: |I - median| / median > this
    "laser_dev_count": 2,          # ... in more than this many images
    "wind_drift_ms": 30.0,         # ... and zenith wind drift > this (m/s)
    "cloud_some": -22.0,           # Clouds.mean > this -> W1T1
    "cloud_cloudy": -10.0,         # Clouds.mean > this -> W2
    "ccd_warm_c": -60.0,           # CCD temperature above this -> flagged
    "sigma_wind_max": 100.0,       # sigma_fit_LOSwind above this -> W2T2
    "sigma_T_max": 100.0,          # sigma_T above this -> W2T2
    "cloudy_night_frac": 0.5,      # category CLOUDY if cloud_frac_cloudy >= this
    "degraded_wq0_frac": 0.5,      # night is GOOD if frac_wq0 >= this; otherwise a cause is assigned
    "slight_cloud_share": 0.5,     # ... SLIGHT_CLOUD if this share of the bad samples has sky-only causes
}


# Image tag -> emission line. 'X' predates filter wheels and is the red line.
DEFAULT_TAG_LINES: dict[str, str] = {"X": "red", "XR": "red", "XG": "green"}


def _norm_prefix(p: str) -> str:
    """'results' / 'results/' / '/results/' -> 'results/' ('' stays '')."""
    p = p.strip().strip("/")
    return f"{p}/" if p else ""


@dataclass(frozen=True)
class StorageSettings:
    endpoint_url: str
    bucket: str
    access_key: str | None = field(repr=False, default=None)
    secret_key: str | None = field(repr=False, default=None)
    results_prefix: str = "results/"
    raw_prefix: str = "fpi/"
    cloud_prefix: str = "cloudsensor/"

    @classmethod
    def from_env(cls, env_file: str | os.PathLike | None = None, **overrides: str | None) -> "StorageSettings":
        """Read settings from the environment, after loading ``env_file`` if given.

        Variables already set in the process environment take precedence over the
        file (python-dotenv's default). ``overrides`` (e.g. from CLI flags) win over both.
        """
        if env_file is not None:
            from dotenv import load_dotenv

            if not Path(env_file).is_file():
                raise FileNotFoundError(f".env file not found: {env_file}")
            load_dotenv(env_file, override=False)
        vals: dict[str, Any] = {}
        for name, (keys, default) in _ENV_KEYS.items():
            v = next((os.environ[k] for k in keys if os.environ.get(k)), default)
            if overrides.get(name) is not None:
                v = overrides[name]
            vals[name] = v
        for name in ("results_prefix", "raw_prefix", "cloud_prefix"):
            vals[name] = _norm_prefix(vals[name])
        return cls(**vals)


@dataclass(frozen=True)
class InstrumentSpec:
    """One instrument in a report, with optional clipping of its fpiinfo deployment."""

    name: str
    exclude_sites: tuple[str, ...] = ()
    include_sites: tuple[str, ...] | None = None   # None = all sites
    start: _dt.date | None = None                  # clip deployment to >= start
    end: _dt.date | None = None                    # clip deployment to <= end

    def allows(self, site: str | None, night: _dt.date) -> bool:
        if site is None:
            return False
        if site in self.exclude_sites:
            return False
        if self.include_sites is not None and site not in self.include_sites:
            return False
        if self.start is not None and night < self.start:
            return False
        if self.end is not None and night > self.end:
            return False
        return True


def _as_date(v: Any) -> _dt.date | None:
    if v is None or isinstance(v, _dt.date) and not isinstance(v, _dt.datetime):
        return v
    if isinstance(v, _dt.datetime):
        return v.date()
    return _dt.date.fromisoformat(str(v))


def _spec_from_mapping(m: dict[str, Any]) -> InstrumentSpec:
    unknown = set(m) - {"name", "exclude_sites", "include_sites", "start", "end", "note"}
    if unknown:
        raise ValueError(f"Unknown keys for instrument {m.get('name')!r}: {sorted(unknown)}")
    inc = m.get("include_sites")
    return InstrumentSpec(
        name=str(m["name"]),
        exclude_sites=tuple(m.get("exclude_sites") or ()),
        include_sites=tuple(inc) if inc is not None else None,
        start=_as_date(m.get("start")),
        end=_as_date(m.get("end")),
    )


@dataclass
class Config:
    storage: StorageSettings
    thresholds: dict[str, float]
    presets: dict[str, dict[str, Any]]
    tag_lines: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_TAG_LINES))
    category_order: list[str] | None = None     # None = classify.DEFAULT_CATEGORY_ORDER

    def instruments_for(self, preset: str | None = None, names: list[str] | None = None,
                        sites: list[str] | None = None, start: _dt.date | None = None,
                        end: _dt.date | None = None) -> list[InstrumentSpec]:
        """Instruments for a preset, an explicit list of names, or a list of sites.

        A preset may itself give ``instruments:`` and/or ``sites:``. Site selection
        includes every instrument fpiinfo places at the site during [start, end],
        restricted to its time at that site.
        """
        if sum(x is not None and x != [] for x in (preset, names, sites)) != 1:
            raise ValueError("Give exactly one of a preset, instrument names, or sites")
        specs: list[InstrumentSpec] = []
        if preset is not None:
            if preset not in self.presets:
                raise KeyError(f"Unknown preset {preset!r}; available: {sorted(self.presets)}")
            p = self.presets[preset]
            specs = [_spec_from_mapping(m) for m in p.get("instruments", [])]
            sites = p.get("sites")
        elif names:
            specs = [InstrumentSpec(name=n.strip()) for n in names if n.strip()]
        if sites:
            if start is None or end is None:
                raise ValueError("site selection needs start and end dates")
            have = {s.name for s in specs}
            specs += [s for s in specs_for_sites(sites, start, end) if s.name not in have]
        return specs


def specs_for_sites(sites: list[str], start: _dt.date, end: _dt.date) -> list[InstrumentSpec]:
    """Every fpiinfo instrument at any of ``sites`` on some night in [start, end],
    with deployment limited to those sites."""
    from airglow import fpiinfo

    sites = [s.strip() for s in sites if s.strip()]
    out = []
    for name in fpiinfo.get_all_instr_names():
        at = set()
        for site, w in fpiinfo._dates.get(name, {}).items():
            if site not in sites:
                continue
            s0 = w["start"].date()
            s1 = w["stop"].date() if w["stop"] is not None else end
            if s0 <= end and s1 >= start:
                at.add(site)
        if at:
            out.append(InstrumentSpec(name=name, include_sites=tuple(sorted(at))))
    return out


def load_presets(path: str | os.PathLike | None = None
                 ) -> tuple[dict[str, dict[str, Any]], dict[str, float], dict[str, str]]:
    """Return (presets, threshold overrides, tag->line overrides) from a presets YAML file."""
    path = Path(path) if path else DEFAULT_PRESETS
    with open(path) as fh:
        doc = yaml.safe_load(fh) or {}
    presets = doc.get("presets") or {}
    for pname, p in presets.items():
        for m in p.get("instruments", []):
            _spec_from_mapping(m)  # validate early
        unknown = set(p) - {"instruments", "sites", "note"}
        if unknown:
            raise ValueError(f"Unknown keys in preset {pname!r}: {sorted(unknown)}")
    return presets, dict(doc.get("thresholds") or {}), {str(k): str(v) for k, v in (doc.get("tag_lines") or {}).items()}


def load_config(env_file: str | os.PathLike | None = None,
                presets_file: str | os.PathLike | None = None,
                **storage_overrides: str | None) -> Config:
    presets, th_over, tag_lines = load_presets(presets_file)
    unknown = set(th_over) - set(DEFAULT_THRESHOLDS)
    if unknown:
        raise ValueError(f"Unknown threshold names: {sorted(unknown)}")
    thresholds = {**DEFAULT_THRESHOLDS, **th_over}
    with open(Path(presets_file) if presets_file else DEFAULT_PRESETS) as fh:
        order = (yaml.safe_load(fh) or {}).get("category_order")
    return Config(StorageSettings.from_env(env_file, **storage_overrides), thresholds, presets,
                  {**DEFAULT_TAG_LINES, **tag_lines}, list(order) if order else None)
