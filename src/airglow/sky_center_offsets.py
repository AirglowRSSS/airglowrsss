"""
Measure each instrument's sky-centre offset from the laser centre, per line
(fpiinfo._sky_center_offsets), on good laser nights. Used by
scripts/measure_sky_center_offsets.py; reads the bucket only.

On a laser night the stored laser centre (FPI.FindCenter on each laser image,
nightly median) is the reference. The night's laser, red and green images are
each stacked (sky_center.stack_images) and centred with FindCenter, the method
no-laser nights use; offset = stacked-sky centre minus stored laser centre.
The stacked-laser centre is a control: it should be within ~0.05 px of the
stored one, or the stacking itself shifts the centre and the offsets mean
nothing. A night's sky centre counts only when sky_center.sky_center would
accept it (enough images, clear fringes, FindCenter agreeing with the
contrast estimate).

The offset may change at a calibration break, so it is measured per segment:
records between breaks (a record's own 'break' flag, or a manual break in
fpiinfo.get_calibration_breaks).
"""
import datetime

import numpy as np

LINES = ("red", "green")
MIN_NIGHTS = 8               # per segment and line, for an entry
MAX_CONTROL_PX = 0.1         # stacked-laser centre vs stored laser centre
MAX_SPREAD_PX = 0.15         # night-to-night spread (1.4826 MAD, per axis, combined)


def _d(s):
    return datetime.datetime.strptime(s, "%Y%m%d")


def segments(records, manual_breaks=()):
    """[(start YYYYMMDD, [records]), ...] of the passed records, split at a
    record's 'break' and at manual break dates (YYYYMMDD). A segment starts at
    its manual break date, else at its first record."""
    passed = {id(r) for r in records if r and (r.get("gate") or {}).get("passed")}
    allrecs = sorted((r for r in records if r), key=lambda r: r["date"])
    breaks = sorted(manual_breaks)
    out, prev = [], None
    for r in allrecs:
        manual = [b for b in breaks if prev is not None and prev < b <= r["date"]]
        if not out or r.get("break") or manual:
            out.append((manual[-1] if manual else r["date"], []))
        if id(r) in passed:
            out[-1][1].append(r)
        prev = r["date"]
    return [(s, rs) for s, rs in out if rs]


def pick(records, n):
    """Up to n records spread evenly over the list (first and last included)."""
    if len(records) <= n:
        return list(records)
    return [records[k] for k in sorted(set(np.linspace(0, len(records) - 1, n).round().astype(int)))]


def night_offsets(images, stored, instrument):
    """Offsets of one laser night. images: {'laser'|'red'|'green': [file names]};
    stored: the stored laser centre (x, y). Returns {kind: {'n', 'dx', 'dy',
    'accepted', 'reason'}} with dx, dy = FindCenter on the stack minus stored."""
    from airglow import sky_center
    out = {}
    for kind, fns in images.items():
        row = {"n": len(fns), "dx": None, "dy": None, "accepted": False, "reason": None}
        if kind == "laser":
            stacked = sky_center.stack_images(fns) if len(fns) >= sky_center.MIN_IMAGES else None
            if stacked is None:
                row["reason"] = "too_few_images"
            else:
                c = sky_center.circle_center(stacked[0])
                row.update(dx=c[0] - stored[0], dy=c[1] - stored[1], accepted=True)
        else:
            s = sky_center.sky_center(fns, instrument, stored)
            row["reason"] = s["reason"]
            if s["center"] is not None:
                row.update(dx=s["center"][0] - stored[0], dy=s["center"][1] - stored[1])
            row["accepted"] = bool(s["accepted"])
        out[kind] = row
    return out


def _robust(v):
    v = np.asarray(v, float)
    return float(np.median(v)), float(1.4826 * np.median(np.abs(v - np.median(v))))


def summarize(rows, min_nights=MIN_NIGHTS, max_control=MAX_CONTROL_PX, max_spread=MAX_SPREAD_PX):
    """Per (instrument, segment, line): the median offset of the accepted nights,
    its spread, the laser control, and whether it is good enough for an entry.
    rows: dicts with 'instrument', 'segment', 'night', 'kind', 'dx', 'dy', 'accepted'."""
    import pandas as pd
    df = pd.DataFrame(rows)
    out = []
    if df.empty:
        return pd.DataFrame(out)
    for (instr, seg), g in df.groupby(["instrument", "segment"]):
        lz = g[(g.kind == "laser") & g.accepted]
        cdx = _robust(lz.dx)[0] if len(lz) else np.nan
        cdy = _robust(lz.dy)[0] if len(lz) else np.nan
        control = float(np.hypot(cdx, cdy))
        for line in LINES:
            s = g[(g.kind == line) & g.accepted]
            row = {"instrument": instr, "segment": seg, "line": line, "nights": int(len(s)),
                   "rejected": int(((g.kind == line) & ~g.accepted & (g.n > 0)).sum()),
                   "laser control [px]": control}
            if len(s):
                (mx, sx), (my, sy) = _robust(s.dx), _robust(s.dy)
                row.update({"dx": mx, "dy": my, "spread [px]": float(np.hypot(sx, sy))})
            ok = (len(s) >= min_nights and np.isfinite(control) and control <= max_control
                  and row.get("spread [px]", np.inf) <= max_spread)
            row["use"] = bool(ok)
            out.append(row)
    return pd.DataFrame(out)


def fpiinfo_entries(summary):
    """Text for fpiinfo._sky_center_offsets from the rows of summarize() with use=True."""
    lines = []
    for instr, g in summary[summary.use].groupby("instrument"):
        lines.append(f"    '{instr}': [")
        for seg, h in g.groupby("segment"):
            vals = ", ".join(f"'{r.line}': ({r.dx:+.2f}, {r.dy:+.2f})" for r in h.itertuples())
            n = ", ".join(f"{r.line} {r.nights}" for r in h.itertuples())
            lines.append(f"        (datetime.datetime({int(seg[:4])}, {int(seg[4:6])}, {int(seg[6:])}), {{{vals}}},")
            lines.append(f"         'measured on good laser nights: {n}'),")
        lines.append("    ],")
    return "\n".join(lines)
