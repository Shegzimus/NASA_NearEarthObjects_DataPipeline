"""Object-store access through fsspec: the same code path serves file:// and gs://."""

from __future__ import annotations

import fsspec
from fsspec.core import url_to_fs


def _resolve(lake_uri: str, key: str) -> tuple[fsspec.AbstractFileSystem, str]:
    fs, root = url_to_fs(lake_uri)
    return fs, f"{root.rstrip('/')}/{key.lstrip('/')}"


def write_bytes(lake_uri: str, key: str, data: bytes) -> str:
    """Write (overwriting) an object and return its full URI. Idempotent by construction."""
    fs, path = _resolve(lake_uri, key)
    fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
    with fs.open(path, "wb") as fh:
        fh.write(data)
    return f"{lake_uri.rstrip('/')}/{key.lstrip('/')}"


def read_bytes(lake_uri: str, key: str) -> bytes:
    fs, path = _resolve(lake_uri, key)
    with fs.open(path, "rb") as fh:
        return fh.read()


def exists(lake_uri: str, key: str) -> bool:
    fs, path = _resolve(lake_uri, key)
    return fs.exists(path)


def feed_key(interval_start) -> str:
    return f"raw/feed/start_date={interval_start.isoformat()}/feed.json"


def sbdb_key(snapshot_date) -> str:
    return f"raw/sbdb/snapshot_date={snapshot_date.isoformat()}/neos.json"


def list_keys(lake_uri: str, prefix: str) -> list[str]:
    """Keys (relative to the lake root) of every object under `prefix`."""
    fs, root = url_to_fs(lake_uri)
    base = f"{root.rstrip('/')}/"
    try:
        found = fs.find(f"{base}{prefix.strip('/')}")
    except FileNotFoundError:
        return []
    return sorted(path.split(base, 1)[1] for path in found)
