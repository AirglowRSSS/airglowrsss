"""
Measure each instrument's sky-centre offset from the laser centre, per line
(fpiinfo._sky_center_offsets), on good laser nights. Used by
scripts/measure_sky_center_offsets.py; reads the bucket only.

On a laser night the stored laser centre (FPI.FindCenter on each laser image,
nightly median) is the reference. The night's red and green images are each
stacked (sky_center.stack_images) and centred with the ring-contrast method
no-laser nights use (sky_center.find_center); offset = that centre minus the
stored laser centre ('<line>'). The same for FPI.FindCenter on the sky stack
('<line>_circle', logged only on no-laser nights). The stacked-laser centre
(FindCenter) is a control: it should be within ~0.05 px of the stored one, or
stacking itself shifts the centre and the offsets mean nothing.

A night counts when its stack has enough images and clear fringes, and the
estimate lies within MAX_CONTRAST_FROM_LASER_PX (contrast) or
MAX_FROM_LASER_PX (FindCenter) of the laser centre: here the laser centre is
known, so a failed estimate is recognised directly.

The offset may change at a calibration break, so it is measured per segment:
records between breaks (a record's own 'break' flag, or a manual break in
fpiinfo.get_calibration_breaks).

Per-night rows (and the CSV) keep 'dx', 'dy', 'accepted' for FindCenter and
'cdx', 'cdy', 'c_accepted' for the contrast estimate.
"""
import datetime

import numpy as np

LINES = ("red", "green")
MIN_NIGHTS = 4               # per segment and line, for an entry (8 until Dec 2026: short minime10 2025 segments with 4-6 consistent nights)
MAX_CONTROL_PX = 0.1         # stacked-laser centre vs stored laser centre
MAX_SPREAD_PX = 0.25         # contrast offset: night-to-night spread (1.4826 MAD, per axis, combined)
MAX_CIRCLE_SPREAD_PX = 0.15  # the same for the FindCenter offset (logged only)
MAX_CONTRAST_FROM_LASER_PX = 1.0   # contrast estimate from the laser centre (offsets seen: <= 0.65)
MAX_FROM_LASER_PX = 0.6      # FindCenter on the sky stack (offsets seen: <= 0.35)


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
    'accepted', 'cdx', 'cdy', 'c_accepted', 'reason'}}: dx, dy = FindCenter on
    the stack minus stored; cdx, cdy = the contrast estimate minus stored (sky only)."""
    from airglow import sky_center
    out = {}
    for kind, fns in images.items():
        row = {"n": len(fns), "dx": None, "dy": None, "accepted": False,
               "cdx": None, "cdy": None, "c_accepted": False, "reason": None}
        if kind == "laser":
            stacked = sky_center.stack_images(fns) if len(fns) >= sky_center.MIN_IMAGES else None
            if stacked is None:
                row["reason"] = "too_few_images"
            else:
                c = sky_center.circle_center(stacked[0])
                row.update(dx=c[0] - stored[0], dy=c[1] - stored[1], accepted=True)
        else:
            s = sky_center.sky_center(fns, instrument, stored, trend=False)      # judged against the laser below
            row["reason"] = s["reason"]
            usable = s["reason"] is None
            if s.get("circle_center") is not None:
                row.update(dx=s["circle_center"][0] - stored[0], dy=s["circle_center"][1] - stored[1])
                row["accepted"] = usable and bool(np.hypot(row["dx"], row["dy"]) <= MAX_FROM_LASER_PX)
            if s.get("contrast_center") is not None:
                row.update(cdx=s["contrast_center"][0] - stored[0], cdy=s["contrast_center"][1] - stored[1])
                row["c_accepted"] = usable and bool(np.hypot(row["cdx"], row["cdy"]) <= MAX_CONTRAST_FROM_LASER_PX)
            if usable and not row["c_accepted"]:
                row["reason"] = "far_from_laser"
        out[kind] = row
    return out


def _robust(v):
    v = np.asarray(v, float)
    return float(np.median(v)), float(1.4826 * np.median(np.abs(v - np.median(v))))


def summarize(rows, min_nights=MIN_NIGHTS, max_control=MAX_CONTROL_PX, max_spread=MAX_SPREAD_PX,
              max_circle_spread=MAX_CIRCLE_SPREAD_PX):
    """Per (instrument, segment, line): the median contrast offset of the nights
    that count ('dx', 'dy'), its spread, the laser control, and whether it is
    good enough for an entry ('use'); the same for FindCenter ('circle ...',
    'use circle', only with 'use'), and the largest distance between the two
    corrected estimates on the nights where both counted ('agreement max').
    rows: dicts with 'instrument', 'segment', 'night', 'kind', 'n', 'dx', 'dy',
    'accepted', and for sky lines 'cdx', 'cdy', 'c_accepted'."""
    import pandas as pd
    df = pd.DataFrame(rows)
    out = []
    if df.empty:
        return pd.DataFrame(out)
    for col in ("cdx", "cdy"):
        if col not in df:
            df[col] = np.nan
    if "c_accepted" not in df:
        df["c_accepted"] = False
    df["accepted"] = df["accepted"].fillna(False).astype(bool)
    df["c_accepted"] = df["c_accepted"].fillna(False).astype(bool)
    for (instr, seg), g in df.groupby(["instrument", "segment"]):
        lz = g[(g.kind == "laser") & g.accepted]
        control = float(np.hypot(_robust(lz.dx)[0], _robust(lz.dy)[0])) if len(lz) else np.nan
        for line in LINES:
            sky = g[(g.kind == line) & (g.n > 0)]
            c, b = sky[sky.c_accepted], sky[sky.accepted]
            row = {"instrument": instr, "segment": seg, "line": line, "nights": int(len(c)),
                   "rejected": int(len(sky) - len(c)), "laser control [px]": control}
            if len(c):
                (mx, sx), (my, sy) = _robust(c.cdx), _robust(c.cdy)
                row.update({"dx": mx, "dy": my, "spread [px]": float(np.hypot(sx, sy))})
            reasons = []
            if len(c) < min_nights:
                reasons.append(f"{len(c)} night{'' if len(c) == 1 else 's'}")
            if not (np.isfinite(control) and control <= max_control):
                reasons.append("laser control %s" % ("missing" if not np.isfinite(control) else f"{control:.2f} px"))
            if row.get("spread [px]", 0.0) > max_spread:
                reasons.append(f"spread {row['spread [px]']:.2f} px")
            row["use"] = not reasons
            row["why not"] = ", ".join(reasons)
            row["circle nights"] = int(len(b))
            if len(b):
                (bx, bsx), (by, bsy) = _robust(b.dx), _robust(b.dy)
                row.update({"circle dx": bx, "circle dy": by, "circle spread [px]": float(np.hypot(bsx, bsy))})
                both = sky[sky.accepted & sky.c_accepted]
                if len(both) and len(c):
                    d = np.hypot((both.dx - bx) - (both.cdx - row["dx"]), (both.dy - by) - (both.cdy - row["dy"]))
                    row["agreement max [px]"] = float(d.max())
            row["use circle"] = bool(row["use"] and len(b) >= min_nights
                                     and row.get("circle spread [px]", np.inf) <= max_circle_spread)
            out.append(row)
    return pd.DataFrame(out)


def fpiinfo_entries(summary):
    """Text for fpiinfo._sky_center_offsets: one entry per measured segment, with
    the lines that have use=True; a segment with none gets an empty entry, so its
    nights read as unmeasured instead of taking the previous segment's offsets."""
    lines = []
    for instr, g in summary.groupby("instrument"):
        lines.append(f"    '{instr}': [")
        for seg, h in g.groupby("segment"):
            u = h[h.use]
            vals = ", ".join(f"'{r['line']}': ({r['dx']:+.2f}, {r['dy']:+.2f})"
                             + (f", '{r['line']}_circle': ({r['circle dx']:+.2f}, {r['circle dy']:+.2f})"
                                if r["use circle"] else "")
                             for _, r in u.iterrows())
            if len(u):
                note = "measured on good laser nights: " + ", ".join(f"{r['line']} {r['nights']}" for _, r in u.iterrows())
            else:
                note = "not measured"
            missing = h[~h.use & (h.nights + h.rejected > 0)]
            if len(missing):
                note += "; no " + "; no ".join(f"{r['line']} ({r['why not']})" for _, r in missing.iterrows())
            lines.append(f"        (datetime.datetime({int(seg[:4])}, {int(seg[4:6])}, {int(seg[6:])}), {{{vals}}},")
            lines.append(f"         {note!r}),")
        lines.append("    ],")
    return "\n".join(lines)
