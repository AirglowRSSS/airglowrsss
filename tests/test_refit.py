"""Tests for the refit tool's night selection and upload (airglow/refit.py)."""
import io
import json
import os

import numpy as np

from airglow import calibration_history as ch
from airglow import refit


class Fake:
    def __init__(self):
        self.objects, self.meta, self.writes = {}, {}, []

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)], "IsTruncated": False}

    def get_paginator(self, name):
        fake = self

        class P:
            def paginate(self, Bucket, Prefix):
                yield fake.list_objects_v2(Bucket, Prefix)
        return P()

    def _missing(self):
        e = Exception("missing")
        e.response = {"Error": {"Code": "404"}}
        return e

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self._missing()
        return {"Body": io.BytesIO(self.objects[Key])}

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self._missing()
        return {"Metadata": dict(self.meta.get(Key, {}))}

    def download_file(self, Bucket, Key, Filename):
        if Key not in self.objects:
            raise self._missing()
        with open(Filename, "wb") as f:
            f.write(self.objects[Key])

    def copy_object(self, Bucket, Key, CopySource, MetadataDirective=None):
        self.objects[Key] = self.objects[CopySource["Key"]]
        self.writes.append(("copy", Key))

    def upload_file(self, Filename, Bucket, Key, ExtraArgs=None):
        self.objects[Key] = open(Filename, "rb").read()
        self.writes.append(("upload", Key))


def _npz(reference):
    buf = io.BytesIO()
    np.savez(buf, FPI_Results=np.array({"reference": reference}, dtype=object))
    return buf.getvalue()


def _record(date, reasons):
    return {"version": 1, "instrument": "minime12", "site": "blo", "date": date, "params": {}, "center": [250, 251],
            "gate": {"passed": not reasons, "reasons": reasons}, "break": False}


def test_candidate_nights(tmp_path):
    fake = Fake()
    for date, ref in (("20251001", "zenith"), ("20251002", "laser"), ("20251201", "laser"),
                      ("20251202", "laser"), ("20251203", "laser")):
        fake.objects[f"results/2025/minime12_blo_{date}_xr.npz"] = _npz(ref)
    fake.objects["results/2025/minime12_blo_20251001_xg.npz"] = _npz("zenith")
    for date, reasons in (("20251201", []), ("20251202", ["jump_a1", "jump_b0"]), ("20251203", ["few_laser_images"])):
        fake.objects[ch.record_key("minime12", "blo", date)] = json.dumps(_record(date, reasons)).encode()
    # 20251002 has no record (unreadable when backfilled) but a laser reference: not a candidate
    src = refit.S3Source(fake, "b")
    nights = refit.candidate_nights(src, "minime12", "20250901", "20251231", workdir=str(tmp_path), log=lambda m: None)
    assert [(n["date"], n["reason"]) for n in nights] == [("20251001", "no-laser"), ("20251203", "suspect")]
    assert nights[1]["detail"] == "few_laser_images"
    only = refit.candidate_nights(src, "minime12", "20250901", "20251231", which=("suspect",),
                                  workdir=str(tmp_path), log=lambda m: None)
    assert [n["date"] for n in only] == ["20251203"]


def test_upload_night_backs_up_and_skips_failed_tags(tmp_path):
    fake = Fake()
    fake.objects["results/2025/minime12_blo_20251203_xr.npz"] = b"old"
    paths = refit.stubs(str(tmp_path))
    for f in ("minime12_blo_20251203_xr.npz", "minime12_blo_20251203_xr.log", "minime12_blo_20251203_xg.log"):
        open(os.path.join(paths["results"], f), "w").write("new")
    open(os.path.join(paths["temporary_plots"], "minime12_blo_20251203_xr_temperature.png"), "w").write("png")
    result = {"tags": {"XR": "ok", "XG": "RuntimeError: fit failed"}, "stubs": paths}
    up = refit.upload_night(fake, "b", result, "2025", log=lambda m: None)
    assert "results/2025/minime12_blo_20251203_xg.log" not in up          # failed tag: log kept local
    assert set(up) == {"results/2025/minime12_blo_20251203_xr.npz", "results/2025/minime12_blo_20251203_xr.log",
                       "SummaryImages/2025/minime12_blo_20251203_xr_temperature.png"}
    assert fake.writes[0] == ("copy", "results_previous/v1/2025/minime12_blo_20251203_xr.npz")
    assert fake.objects["results_previous/v1/2025/minime12_blo_20251203_xr.npz"] == b"old"


def test_upload_night_nothing_when_all_failed(tmp_path):
    fake = Fake()
    result = {"tags": {"XR": "error"}, "stubs": refit.stubs(str(tmp_path))}
    assert refit.upload_night(fake, "b", result, "2025", log=lambda m: None) == []
    assert fake.writes == []
