"""Read-only access to the S3-compatible bucket (OSN).

This module only lists and reads objects. It does not expose any call that
writes, copies or deletes. OSN/Ceph rejects SigV2, so the client always signs
with SigV4. (``airglow.cloud_storage.CloudStorage.client_s3`` is V2: don't use it.)
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Iterable, Iterator, Protocol

from .config import StorageSettings


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int
    etag: str
    last_modified: _dt.datetime

    @property
    def name(self) -> str:
        return self.key.rsplit("/", 1)[-1]


class Lister(Protocol):
    """What inventory needs from storage; tests supply an in-memory fake."""

    def list_objects(self, prefix: str) -> list[ObjectInfo]: ...

    def list_prefixes(self, prefix: str) -> list[str]: ...


class Reader(Lister, Protocol):
    def get_bytes(self, key: str) -> bytes: ...


class ReadOnlyStore:
    """Paginated listing (memoised per prefix for the life of the object)."""

    def __init__(self, settings: StorageSettings, client=None):
        self.settings = settings
        self.bucket = settings.bucket
        self._client = client
        self._obj_cache: dict[str, list[ObjectInfo]] = {}
        self._pfx_cache: dict[str, list[str]] = {}
        self.n_list_calls = 0
        self.n_gets = 0

    @property
    def client(self):
        if self._client is None:
            import boto3
            from botocore.config import Config as BotoConfig

            if not (self.settings.access_key and self.settings.secret_key):
                raise RuntimeError(
                    "No bucket credentials: set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY "
                    "(or AWS_ACCESS_KEY/AWS_SECRET_KEY) in the environment or pass --env FILE")
            self._client = boto3.client(
                "s3",
                endpoint_url=self.settings.endpoint_url,
                aws_access_key_id=self.settings.access_key,
                aws_secret_access_key=self.settings.secret_key,
                config=BotoConfig(signature_version="s3v4",
                                  retries={"max_attempts": 8, "mode": "adaptive"}),
            )
        return self._client

    def _pages(self, prefix: str, delimiter: str | None) -> Iterator[dict]:
        kw = {"Bucket": self.bucket, "Prefix": prefix}
        if delimiter:
            kw["Delimiter"] = delimiter
        for page in self.client.get_paginator("list_objects_v2").paginate(**kw):
            self.n_list_calls += 1
            yield page

    def list_objects(self, prefix: str) -> list[ObjectInfo]:
        """All objects under ``prefix`` (recursive)."""
        if prefix not in self._obj_cache:
            out = []
            for page in self._pages(prefix, None):
                for o in page.get("Contents", []):
                    out.append(ObjectInfo(o["Key"], int(o["Size"]), o["ETag"].strip('"'), o["LastModified"]))
            self._obj_cache[prefix] = out
        return self._obj_cache[prefix]

    def list_prefixes(self, prefix: str) -> list[str]:
        """Immediate sub-'directories' of ``prefix`` (names only, no trailing slash)."""
        if not prefix.endswith("/"):
            prefix += "/"
        if prefix not in self._pfx_cache:
            out = []
            for page in self._pages(prefix, "/"):
                out += [c["Prefix"][len(prefix):].rstrip("/") for c in page.get("CommonPrefixes", [])]
            self._pfx_cache[prefix] = out
        return self._pfx_cache[prefix]


    def get_bytes(self, key: str) -> bytes:
        """Read one object (GET only)."""
        resp = self.client.get_object(Bucket=self.bucket, Key=key)
        self.n_gets += 1
        return resp["Body"].read()


class MemoryStore:
    """In-memory Lister/Reader for tests and offline use."""

    def __init__(self, objects: Iterable[ObjectInfo], data: dict[str, bytes] | None = None):
        self.objects = sorted(objects, key=lambda o: o.key)
        self.data = data or {}
        self.n_gets = 0

    def get_bytes(self, key: str) -> bytes:
        self.n_gets += 1
        return self.data[key]

    def list_objects(self, prefix: str) -> list[ObjectInfo]:
        return [o for o in self.objects if o.key.startswith(prefix)]

    def list_prefixes(self, prefix: str) -> list[str]:
        if not prefix.endswith("/"):
            prefix += "/"
        seen = []
        for o in self.objects:
            if o.key.startswith(prefix) and "/" in o.key[len(prefix):]:
                d = o.key[len(prefix):].split("/", 1)[0]
                if d not in seen:
                    seen.append(d)
        return seen
