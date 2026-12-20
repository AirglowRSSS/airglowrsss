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
nothing. The contrast estimate that checks the sky centre on no-laser nights
(sky_center.find_center) is measured the same way ('<line>_contrast'): it has
a bias of its own (minime10: 0.38 px in x, even on laser images).

A night counts when its stack has enough images and clear fringes, and the
estimate lies within MAX_FROM_LASER_PX (FindCenter) or
MAX_CONTRAST_FROM_LASER_PX (contrast) of the laser centre: here the laser
centre is known, so a failed estimate is recognised directly.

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
MAX_CONTRAST_SPREAD_PX = 0.3 # the same for the contrast estimate
MAX_FROM_LASER_PX = 0.6      # FindCenter on the sky stack, from the laser centre (offsets seen: <= 0.35)
MAX_CONTRAST_FROM_LASER_PX = 1.0   # contrast estimate (biases seen: <= 0.65)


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
            s = sky_center.sky_center(fns, instrument, stored, agree_px=np.inf)    # judged against the laser below
            row["reason"] = s["reason"]
            usable = s["reason"] is None
            if s["center"] is not None:
                row.update(dx=s["center"][0] - stored[0], dy=s["center"][1] - stored[1])
                row["accepted"] = usable and bool(np.hypot(row["dx"], row["dy"]) <= MAX_FROM_LASER_PX)
            if s.get("contrast_center") is not None:
                row.update(cdx=s["contrast_center"][0] - stored[0], cdy=s["contrast_center"][1] - stored[1])
                row["c_accepted"] = usable and bool(np.hypot(row["cdx"], row["cdy"]) <= MAX_CONTRAST_FROM_LASER_PX)
            if usable and not row["accepted"]:
                row["reason"] = "far_from_laser"
        out[kind] = row
    return out


def _robust(v):
    v = np.asarray(v, float)
    return float(np.median(v)), float(1.4826 * np.median(np.abs(v - np.median(v))))


def summarize(rows, min_nights=MIN_NIGHTS, max_control=MAX_CONTROL_PX, max_spread=MAX_SPREAD_PX,
              max_contrast_spread=MAX_CONTRAST_SPREAD_PX):
    """Per (instrument, segment, line): the median offset of the accepted nights,
    its spread, the laser control, and whether it is good enough for an entry
    (use); the same for the contrast estimate (use contrast), and how far apart
    the two corrected estimates came on the nights where both counted
    (agreement max, against sky_center.AGREE_PX).
    rows: dicts with 'instrument', 'segment', 'night', 'kind', 'n', 'dx', 'dy',
    'accepted', and for sky lines 'cdx', 'cdy', 'c_accepted'."""
    import pandas as pd
    df = pd.DataFrame(rows)
    for col in ("cdx", "cdy"):
        if col not in df:
            df[col] = np.nan
    if "c_accepted" not in df:
        df["c_accepted"] = False
    df["c_accepted"] = df["c_accepted"].fillna(False).astype(bool)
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
            c = g[(g.kind == line) & g.c_accepted]
            row["contrast nights"] = int(len(c))
            if len(c):
                (cx, csx), (cy, csy) = _robust(c.cdx), _robust(c.cdy)
                row.update({"contrast dx": cx, "contrast dy": cy, "contrast spread [px]": float(np.hypot(csx, csy))})
                both = g[(g.kind == line) & g.accepted & g.c_accepted]
                if len(both) and len(s):
                    d = np.hypot((both.dx - row["dx"]) - (both.cdx - cx), (both.dy - row["dy"]) - (both.cdy - cy))
                    row["agreement max [px]"] = float(d.max())
            row["use contrast"] = bool(ok and len(c) >= min_nights
                                       and row.get("contrast spread [px]", np.inf) <= max_contrast_spread)
            out.append(row)
    return pd.DataFrame(out)


def fpiinfo_entries(summary):
    """Text for fpiinfo._sky_center_offsets from the rows of summarize() with use=True."""
    lines = []
    for instr, g in summary[summary.use].groupby("instrument"):
        lines.append(f"    '{instr}': [")
        for seg, h in g.groupby("segment"):
            vals = ", ".join(f"'{r['line']}': ({r['dx']:+.2f}, {r['dy']:+.2f})"
                             + (f", '{r['line']}_contrast': ({r['contrast dx']:+.2f}, {r['contrast dy']:+.2f})"
                                if r["use contrast"] else "")
                             for _, r in h.iterrows())
            n = ", ".join(f"{r['line']} {r['nights']}" for _, r in h.iterrows())
            lines.append(f"        (datetime.datetime({int(seg[:4])}, {int(seg[4:6])}, {int(seg[6:])}), {{{vals}}},")
            lines.append(f"         'measured on good laser nights: {n}'),")
        lines.append("    ],")
    return "\n".join(lines)
