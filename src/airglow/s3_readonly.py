"""
Read-only, locally cached access to the airglow S3 bucket, for review tools
and notebooks (not used by the pipeline).

ReadOnlyS3 wraps a boto3 client and refuses every method that could change the
bucket. CachedStore mirrors downloaded objects under a local folder (by key),
so re-running a notebook does not download again.

    store = CachedStore.from_env(".env")          # cache: $AIRGLOW_DEMO_CACHE or ~/airglow-test/cache
    path = store.fetch("cloudsensor/uao/2025/Cloud_uao_20250101.txt")
"""
import os

READ_METHODS = {"get_object", "head_object", "list_objects_v2", "get_paginator",
                "download_file", "download_fileobj", "head_bucket", "can_paginate"}


class ReadOnlyS3:
    """boto3 S3 client proxy that only allows reads."""

    def __init__(self, client):
        self._client = client

    def __getattr__(self, name):
        if name not in READ_METHODS:
            raise PermissionError(f"ReadOnlyS3: '{name}' is not allowed (read-only bucket access)")
        return getattr(self._client, name)


def _missing(err):
    return getattr(err, "response", {}).get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound")


class CachedStore:
    def __init__(self, client, bucket, cache_dir, env=None):
        self.s3 = client if isinstance(client, ReadOnlyS3) else ReadOnlyS3(client)
        self.bucket = bucket
        self.cache = os.path.expanduser(cache_dir)
        self.env = env or {}
        os.makedirs(self.cache, exist_ok=True)

    @classmethod
    def from_env(cls, env_path=".env", cache_dir=None):
        import boto3
        from dotenv import dotenv_values
        env = {**dotenv_values(env_path)} if os.path.exists(env_path) else {}
        get = lambda k: os.environ.get(k) or env.get(k)
        client = boto3.client("s3", endpoint_url=get("AWS_S3_ENDPOINT_URL"),
                              aws_access_key_id=get("AWS_ACCESS_KEY_ID"),
                              aws_secret_access_key=get("AWS_SECRET_ACCESS_KEY"))
        cache_dir = cache_dir or os.environ.get("AIRGLOW_DEMO_CACHE") or "~/airglow-test/cache"
        return cls(client, get("DEST_BUCKET"), cache_dir,
                   env={k: get(k) for k in ("RESULTS_PATH", "SUMMARY_IMAGES_PATH", "MADRIGAL_PATH")})

    @property
    def results_path(self):
        return self.env.get("RESULTS_PATH") or "results"

    def local(self, key):
        return os.path.join(self.cache, key)

    def list(self, prefix, delimiter=None):
        """Keys under prefix (or, with delimiter='/', the sub-prefixes)."""
        out = []
        kw = {"Bucket": self.bucket, "Prefix": prefix}
        if delimiter:
            kw["Delimiter"] = delimiter
        for page in self.s3.get_paginator("list_objects_v2").paginate(**kw):
            if delimiter:
                out += [p["Prefix"] for p in page.get("CommonPrefixes", [])]
            else:
                out += [o["Key"] for o in page.get("Contents", [])]
        return out

    def fetch(self, key, missing_ok=False):
        """Local path of key, downloading it if it is not cached yet."""
        path = self.local(key)
        if os.path.exists(path):
            return path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".part"
        try:
            self.s3.download_file(Bucket=self.bucket, Key=key, Filename=tmp)
        except Exception as err:
            if os.path.exists(tmp):
                os.remove(tmp)
            if missing_ok and _missing(err):
                return None
            raise
        os.replace(tmp, path)
        return path

    def fetch_many(self, keys, workers=16, missing_ok=True):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(workers) as ex:
            return dict(zip(keys, ex.map(lambda k: self.fetch(k, missing_ok=missing_ok), keys)))
