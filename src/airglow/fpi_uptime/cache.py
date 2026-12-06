"""Small on-disk cache of derived metrics, keyed by object key + ETag.

Reprocessing overwrites npz files in place, which changes their ETag, so a
changed object is recomputed and an unchanged one is never downloaded twice.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import os
from pathlib import Path
from typing import Any


def _enc(v: Any) -> Any:
    if isinstance(v, _dt.datetime):
        return {"__dt__": v.isoformat()}
    if isinstance(v, float) and math.isnan(v):
        return None
    if hasattr(v, "item"):          # numpy scalar
        return _enc(v.item())
    return v


def _dec(v: Any) -> Any:
    if isinstance(v, dict) and "__dt__" in v:
        return _dt.datetime.fromisoformat(v["__dt__"])
    return v


class MetricCache:
    """One JSON file per (namespace, key, etag). ``root=None`` disables caching."""

    def __init__(self, root: str | os.PathLike | None, namespace: str, version: int = 1):
        self.dir = Path(root) / f"{namespace}-v{version}" if root else None
        if self.dir:
            self.dir.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str, etag: str) -> Path:
        h = hashlib.sha1(f"{key}\0{etag}".encode()).hexdigest()
        return self.dir / h[:2] / f"{h}.json"

    def get(self, key: str, etag: str) -> dict | None:
        if not self.dir:
            return None
        p = self._path(key, etag)
        if not p.is_file():
            return None
        try:
            d = json.loads(p.read_text())
        except (OSError, ValueError):
            return None
        if d.get("_key") != key or d.get("_etag") != etag:
            return None
        return {k: _dec(v) for k, v in d.items() if not k.startswith("_")}

    def put(self, key: str, etag: str, metrics: dict) -> None:
        if not self.dir:
            return
        p = self._path(key, etag)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp%d" % os.getpid())
        tmp.write_text(json.dumps({"_key": key, "_etag": etag, **{k: _enc(v) for k, v in metrics.items()}}))
        os.replace(tmp, p)
