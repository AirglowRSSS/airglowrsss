"""Tier 1: deployment calendar from fpiinfo + raw/npz listing -> skeleton night records.

One record per (instrument, tag, night). ``night`` is the nominal (local evening)
date used in both raw and npz paths; it is never re-derived from UT.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import re
from collections import defaultdict
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from typing import Iterable

import pandas as pd

from airglow import fpiinfo

from .config import InstrumentSpec, StorageSettings
from .storage import Lister, ObjectInfo

LASER_TAG = "L"

# ---------------------------------------------------------------- filenames

def matches_tag(name: str, tag: str) -> bool:
    """True if ``name`` is an image of ``tag``, using the pipeline's glob patterns.

    Mirrors FPIprocess.get_all_laser_images / get_all_sky_images:
    ``{TAG}[0-9]*.img``, ``*_{TAG}_*.img``, ``*_{TAG}_*.hdf5`` (case-sensitive;
    glob's ``*`` does not match a leading dot). ``X`` does not match ``XR``/``XG``.
    """
    if name.startswith("."):
        return False
    return (fnmatchcase(name, f"{tag}[0-9]*.img")
            or fnmatchcase(name, f"*_{tag}_*.img")
            or fnmatchcase(name, f"*_{tag}_*.hdf5"))


_TS_RE = re.compile(r"_(\d{8})_(\d{6})(?:_\d+)?\.(?:img|hdf5)$")


def filename_time(name: str) -> _dt.datetime | None:
    """Naive timestamp embedded in a new-style name (``UAO_XR_20221129_121336.hdf5``).

    The clock differs by format (see ``image_time_utc``). Old-style names
    (``X20091103001.img``) carry no time and return None.
    """
    m = _TS_RE.search(name)
    if not m:
        return None
    try:
        return _dt.datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S")
    except ValueError:
        return None


@dataclass(frozen=True)
class SiteClock:
    """What is needed to place an image in a night, from ``fpiinfo._sites``."""

    lon: float           # degrees east, -180..180
    tz: _dt.tzinfo       # the site's 'Timezone' (the acquisition computer's local clock)


def site_clock(site: str) -> SiteClock | None:
    info = fpiinfo._sites.get(site)
    if not info or "Location" not in info or "Timezone" not in info:
        return None
    from zoneinfo import ZoneInfo

    lon = ((float(info["Location"][1]) + 180.0) % 360.0) - 180.0
    return SiteClock(lon, ZoneInfo(info["Timezone"]))


def image_time_utc(name: str, clock: SiteClock | None) -> _dt.datetime | None:
    """UTC time of an image from its filename.

    Verified against image headers (2026-12) at uao, blo, low, cvo, mor and sao:
    ``.img`` filenames are stamped in UT, while ``.hdf5`` filenames are stamped in
    the site's local time (fpiinfo 'Timezone'), matching the ``LocalTime`` attribute
    to within one exposure.
    """
    t = filename_time(name)
    if t is None:
        return None
    if name.endswith(".img"):
        return t.replace(tzinfo=_dt.timezone.utc)
    if clock is None:
        return None
    return t.replace(tzinfo=clock.tz).astimezone(_dt.timezone.utc)


def night_of(t_utc: _dt.datetime, clock: SiteClock) -> _dt.date:
    """Nominal night containing ``t_utc``, as FPIprocess.process_instr defines it:
    from solar noon on the nominal date (12h - lon/15 UT) to solar noon the next day."""
    solar = t_utc.astimezone(_dt.timezone.utc).replace(tzinfo=None) + _dt.timedelta(hours=clock.lon / 15.0)
    return (solar - _dt.timedelta(hours=12)).date()


_NPZ_RE = re.compile(
    r"^(?P<instr>[A-Za-z0-9]+)_(?P<site>[A-Za-z0-9]+)_(?P<date>\d{8})(?:_(?P<tag>[A-Za-z0-9]+))?\.(?P<ext>npz|log)$")


@dataclass(frozen=True)
class ResultName:
    instrument: str
    site: str
    night: _dt.date
    tag: str        # 'X' when the filename has no suffix
    ext: str        # 'npz' | 'log'


def parse_result_name(name: str) -> ResultName | None:
    """Parse ``{instr}_{site}_{YYYYMMDD}[_{tag}].npz|.log``; the tag suffix is omitted for X."""
    m = _NPZ_RE.match(name)
    if not m:
        return None
    try:
        night = _dt.datetime.strptime(m["date"], "%Y%m%d").date()
    except ValueError:
        return None
    tag = (m["tag"] or "X").upper()
    return ResultName(m["instr"], m["site"], night, tag, m["ext"])


# ---------------------------------------------------------------- calendar

def night_dn(night: _dt.date) -> _dt.datetime:
    """The datetime fpiinfo is queried with: local midnight starting the nominal date,
    as in analysis_asset (``datetime.strptime(observation_date, '%Y%m%d')``)."""
    return _dt.datetime(night.year, night.month, night.day)


def iter_nights(start: _dt.date, end: _dt.date) -> Iterable[_dt.date]:
    d = start
    while d <= end:
        yield d
        d += _dt.timedelta(days=1)


@dataclass
class CalendarNight:
    night: _dt.date
    fpiinfo_site: str | None
    deployed: bool
    expected_tags: tuple[str, ...]
    manual_wind_flag: int
    manual_temp_flag: int


def deployment_calendar(spec: InstrumentSpec, start: _dt.date, end: _dt.date) -> list[CalendarNight]:
    """Per-night deployment from fpiinfo, clipped by the preset's per-instrument rules.

    ``expected_tags`` and the manual flags are evaluated per night (they change over time),
    always with an explicit ``dn`` (fpiinfo's defaults are frozen at import time).
    """
    out = []
    for night in iter_nights(start, end):
        dn = night_dn(night)
        site = fpiinfo.get_site_of(spec.name, dn)
        info = fpiinfo.get_instr_info(spec.name, dn)
        wflag, tflag = fpiinfo.get_bad_data_flags(spec.name, dn)
        out.append(CalendarNight(
            night=night,
            fpiinfo_site=site,
            deployed=spec.allows(site, night),
            expected_tags=tuple(info.get("expected_tags") or ()),
            manual_wind_flag=int(wflag),
            manual_temp_flag=int(tflag),
        ))
    return out


# ---------------------------------------------------------------- listing indexes

@dataclass
class RawNight:
    files: list[ObjectInfo] = field(default_factory=list)
    # keys of files stored in a folder other than this night's date; the Dagster
    # analysis asset downloads only the night's own folder, so it never sees them
    other_folder: set[str] = field(default_factory=set)
    in_own_folder: bool = False      # a folder named for this night exists

    def of_tag(self, tag: str) -> list[ObjectInfo]:
        return [o for o in self.files if matches_tag(o.name, tag)]

    def digest(self) -> str:
        h = hashlib.sha1()
        for o in sorted(self.files, key=lambda o: o.key):
            h.update(f"{o.key}\0{o.etag}\n".encode())
        return h.hexdigest()[:16]


@dataclass
class RawIndex:
    """Raw files for one (instrument, site), keyed by nominal night.

    Images are assigned to nights by their time (as process_instr does), not by
    the folder they are stored in: some uploads (e.g. DASI .img data 2021-2023)
    named folders by UT date, one day after the local evening.
    """

    instrument: str
    site: str
    nights: dict[_dt.date, RawNight]
    years_present: list[int]
    coverage_start: _dt.date | None      # day before the earliest night folder in the bucket

    def available(self, night: _dt.date) -> bool:
        """Whether raw listing can tell us anything about this night.

        Raw archives in the bucket do not go back as far as the npz results, and
        some instruments have whole years missing (e.g. minime01 2012-2018), so
        "no raw files" before the earliest raw night, or in a year with no raw
        year folder at all, means "unknown", not "down".
        """
        return (self.coverage_start is not None and night >= self.coverage_start
                and (night.year in self.years_present
                     or (night + _dt.timedelta(days=1)).year in self.years_present))


def build_raw_index(store: Lister, settings: StorageSettings, instrument: str, site: str,
                    years: Iterable[int]) -> RawIndex:
    base = f"{settings.raw_prefix}{instrument}/{site}/"
    years_present = sorted(int(y) for y in store.list_prefixes(base) if y.isdigit())
    coverage_start = None
    if years_present:
        first = years_present[0]
        dirs = sorted(d for d in store.list_prefixes(f"{base}{first}/") if re.fullmatch(r"\d{8}", d))
        if dirs:
            # a folder may hold the previous local evening (UT-dated uploads)
            coverage_start = _dt.datetime.strptime(dirs[0], "%Y%m%d").date() - _dt.timedelta(days=1)
    clock = site_clock(site)
    nights: dict[_dt.date, RawNight] = defaultdict(RawNight)
    for y in sorted(set(years)):
        if y not in years_present:
            continue
        for o in store.list_objects(f"{base}{y}/"):
            parts = o.key[len(base):].split("/")
            if len(parts) != 3 or not re.fullmatch(r"\d{8}", parts[1]):
                continue
            try:
                folder = _dt.datetime.strptime(parts[1], "%Y%m%d").date()
            except ValueError:
                continue
            nights[folder].in_own_folder = True
            t = image_time_utc(o.name, clock)
            night = night_of(t, clock) if (t is not None and clock is not None) else folder
            rn = nights[night]
            rn.files.append(o)
            if night != folder:
                rn.other_folder.add(o.key)
    nights = {n: rn for n, rn in nights.items() if rn.files or rn.in_own_folder}
    return RawIndex(instrument, site, nights, years_present, coverage_start)


@dataclass
class ResultIndex:
    """npz (and log) objects for one instrument, keyed by (site, night, tag)."""

    npz: dict[tuple[str, _dt.date, str], ObjectInfo]
    log: dict[tuple[str, _dt.date, str], ObjectInfo]


def build_result_index(store: Lister, settings: StorageSettings, instrument: str,
                       years: Iterable[int]) -> ResultIndex:
    npz, log = {}, {}
    for y in sorted(set(years)):
        # Results for all instruments share one year prefix; narrow by name.
        for o in store.list_objects(f"{settings.results_prefix}{y}/{instrument}_"):
            r = parse_result_name(o.name)
            if r is None or r.instrument != instrument:
                continue
            (npz if r.ext == "npz" else log)[(r.site, r.night, r.tag)] = o
    return ResultIndex(npz, log)


# ---------------------------------------------------------------- skeleton

SKELETON_COLUMNS = [
    "instrument", "line", "night", "fpiinfo_site", "site", "deployed", "expected", "expected_tags",
    "manual_wind_flag", "manual_temp_flag",
    "raw_available", "raw_folder", "n_raw_files", "n_raw_sky", "n_raw_sky_other_folder", "n_raw_laser",
    "raw_tags", "raw_first_utc", "raw_last_utc", "raw_digest",
    "tag", "npz_tags", "npz_key", "npz_etag", "npz_last_modified", "npz_size", "log_key",
]

ORPHAN_COLUMNS = ["instrument", "site", "night", "fpiinfo_site", "fpiinfo_deployed",
                  "n_raw_files", "raw_counts", "raw_first_utc", "raw_last_utc", "npz_tags", "raw_prefix"]


def line_of(tag: str, tag_lines: dict[str, str]) -> str:
    return tag_lines.get(tag, tag.lower())


def _raw_counts(rn: RawNight | None, tags: Iterable[str]) -> dict[str, int]:
    if rn is None:
        return {}
    return {t: n for t in tags if (n := len(rn.of_tag(t)))}


def _times(objs: Iterable[ObjectInfo], clock: SiteClock | None) -> list[_dt.datetime]:
    return [t for t in (image_time_utc(o.name, clock) for o in objs) if t is not None]


@dataclass
class Inventory:
    records: pd.DataFrame
    orphans: pd.DataFrame        # data at a (site, night) where fpiinfo doesn't place the instrument
    raw_coverage: dict[tuple[str, str], _dt.date | None]


def build_inventory(store: Lister, settings: StorageSettings, specs: list[InstrumentSpec],
                    start: _dt.date, end: _dt.date, use_raw: bool = True,
                    tag_lines: dict[str, str] | None = None) -> Inventory:
    """One record per (instrument, emission line, night).

    Several image tags can map to one line (``X`` and ``XR`` are both red). Raw
    counts are summed over the line's tags; if more than one npz exists for a
    night and line, the one whose tag fpiinfo expects is chosen (else the tag
    with the most raw files) and ``npz_tags`` lists all of them.
    """
    from .config import DEFAULT_TAG_LINES

    tag_lines = dict(tag_lines or DEFAULT_TAG_LINES)
    if end < start:
        raise ValueError("end is before start")
    # one day either side: a night's images may sit in the neighbouring folder/year
    years = list(range((start - _dt.timedelta(days=1)).year, (end + _dt.timedelta(days=1)).year + 1))
    rows, orphan_rows, coverage = [], [], {}
    for spec in specs:
        cal = deployment_calendar(spec, start, end)
        results = build_result_index(store, settings, spec.name, years)
        sites = sorted({c.fpiinfo_site for c in cal if c.fpiinfo_site})
        raw: dict[str, RawIndex] = {}
        clocks: dict[str, SiteClock | None] = {}
        if use_raw:
            for s in store.list_prefixes(f"{settings.raw_prefix}{spec.name}/"):
                raw[s] = build_raw_index(store, settings, spec.name, s, years)
                clocks[s] = site_clock(s)
            for s in sites:
                if s not in raw:   # instrument has no raw folder at this site at all
                    raw[s] = RawIndex(spec.name, s, {}, [], None)
                    clocks[s] = site_clock(s)
                coverage[(spec.name, s)] = raw[s].coverage_start

        npz_tags_in_range = {k[2] for k in results.npz if start <= k[1] <= end}
        all_tags = sorted(set(tag_lines) | {t for c in cal for t in c.expected_tags} | npz_tags_in_range)
        tags_by_line: dict[str, list[str]] = defaultdict(list)
        for t in all_tags:
            tags_by_line[line_of(t, tag_lines)].append(t)
        lines = sorted({line_of(t, tag_lines) for c in cal for t in c.expected_tags}
                       | {line_of(t, tag_lines) for t in npz_tags_in_range})

        for c in cal:
            site = c.fpiinfo_site
            ri = raw.get(site) if site else None
            rn = ri.nights.get(c.night) if ri else None
            raw_ok = bool(ri is not None and ri.available(c.night))
            laser = rn.of_tag(LASER_TAG) if rn else []
            exp_lines = {line_of(t, tag_lines) for t in c.expected_tags}
            for line in lines:
                ltags = tags_by_line[line]
                counts = _raw_counts(rn, ltags)
                sky = [o for t in counts for o in rn.of_tag(t)]
                times = _times(sky, clocks.get(site))
                found = {t: results.npz[(site, c.night, t)] for t in ltags if (site, c.night, t) in results.npz}
                if found:
                    tag = sorted(found, key=lambda t: (t not in c.expected_tags, -counts.get(t, 0), t))[0]
                elif counts:
                    tag = max(counts, key=counts.get)
                else:
                    tag = None
                npz = found.get(tag) if tag else None
                log = results.log.get((site, c.night, tag)) if tag else None
                rows.append({
                    "instrument": spec.name, "line": line, "night": c.night,
                    "fpiinfo_site": site, "site": site,
                    "deployed": c.deployed, "expected": line in exp_lines,
                    "expected_tags": ",".join(c.expected_tags),
                    "manual_wind_flag": c.manual_wind_flag, "manual_temp_flag": c.manual_temp_flag,
                    "raw_available": raw_ok,
                    "raw_folder": bool(rn and rn.in_own_folder),
                    "n_raw_files": len(rn.files) if rn else (0 if raw_ok else None),
                    "n_raw_sky": sum(counts.values()) if raw_ok else None,
                    "n_raw_sky_other_folder": sum(o.key in rn.other_folder for o in sky) if raw_ok else None,
                    "n_raw_laser": len(laser) if raw_ok else None,
                    "raw_tags": ",".join(sorted(counts)) or None,
                    "raw_first_utc": min(times) if times else None,
                    "raw_last_utc": max(times) if times else None,
                    "raw_digest": rn.digest() if rn else None,
                    "tag": tag,
                    "npz_tags": ",".join(sorted(found)) or None,
                    "npz_key": npz.key if npz else None,
                    "npz_etag": npz.etag if npz else None,
                    "npz_last_modified": npz.last_modified if npz else None,
                    "npz_size": npz.size if npz else None,
                    "log_key": log.key if log else None,
                })

        # Data at a (site, night) the fpiinfo calendar doesn't account for.
        cal_by_night = {c.night: c for c in cal}
        orph: dict[tuple[str, _dt.date], dict] = {}
        for (s, night, tag), o in results.npz.items():
            if start <= night <= end and cal_by_night[night].fpiinfo_site != s:
                orph.setdefault((s, night), {"npz": []})["npz"].append(tag)
        for s, ri in raw.items():
            for night, rnight in ri.nights.items():
                if rnight.files and start <= night <= end and cal_by_night[night].fpiinfo_site != s:
                    orph.setdefault((s, night), {"npz": []})
        for (s, night), d in orph.items():
            c = cal_by_night[night]
            rn = raw[s].nights.get(night) if s in raw else None
            kinds = sorted({k for o in (rn.files if rn else []) for k in
                            [m.group(1) for m in [re.match(r"^[A-Za-z0-9]+_([A-Za-z]+)_", o.name)] if m]})
            times = _times(rn.files, clocks.get(s)) if rn else []
            orphan_rows.append({
                "instrument": spec.name, "site": s, "night": night,
                "fpiinfo_site": c.fpiinfo_site, "fpiinfo_deployed": c.deployed,
                "n_raw_files": len(rn.files) if rn else 0,
                "raw_counts": " ".join(f"{k}:{n}" for k in kinds if (n := len(rn.of_tag(k)))) if rn else "",
                "raw_first_utc": min(times) if times else None,
                "raw_last_utc": max(times) if times else None,
                "npz_tags": ",".join(sorted(d["npz"])) or None,
                "raw_prefix": " ".join(sorted({o.key.rsplit("/", 1)[0] + "/" for o in rn.files})) if rn else None,
            })

    df = pd.DataFrame(rows, columns=SKELETON_COLUMNS)
    for col in ("n_raw_files", "n_raw_sky", "n_raw_sky_other_folder", "n_raw_laser", "npz_size"):
        df[col] = df[col].astype("Int64")
    orphans = pd.DataFrame(orphan_rows, columns=ORPHAN_COLUMNS)
    return Inventory(df, orphans.sort_values(["instrument", "site", "night"]).reset_index(drop=True), coverage)


def raw_missing(records: pd.DataFrame) -> pd.DataFrame:
    """Deployed nights with an npz but no raw sky images for that line in the bucket,
    within the period the bucket's raw archive covers."""
    m = (records.deployed & records.raw_available & records.npz_key.notna()
         & (records.n_raw_sky.fillna(0) == 0))
    cols = ["instrument", "site", "line", "night", "tag", "raw_folder", "n_raw_files", "n_raw_laser",
            "raw_tags", "npz_key", "npz_size", "npz_last_modified"]
    return records.loc[m, cols].sort_values(["instrument", "night", "line"]).reset_index(drop=True)
