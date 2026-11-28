"""Runtime settings, read from environment variables on demand (never at import time)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    nasa_api_key: str
    backend: str  # "local" | "gcp"
    lake_uri: str  # file:///... or gs://bucket/prefix
    warehouse_url: str  # SQLAlchemy URL (local backend)
    raw_schema: str
    staging_schema: str
    marts_schema: str
    gcp_project: str | None
    gcp_location: str
    export_path: Path

    @property
    def is_gcp(self) -> bool:
        return self.backend == "gcp"


def load_settings(env: dict[str, str] | None = None) -> Settings:
    e = os.environ if env is None else env
    backend = e.get("BACKEND", "local").lower()
    if backend not in {"local", "gcp"}:
        raise ValueError(f"BACKEND must be 'local' or 'gcp', got {backend!r}")

    gcp_project = e.get("GCP_PROJECT_ID") or None
    if backend == "gcp":
        missing = [k for k in ("GCP_PROJECT_ID", "LAKE_URI") if not e.get(k)]
        if missing:
            raise ValueError(f"BACKEND=gcp requires {', '.join(missing)} to be set")
        if not e.get("GOOGLE_APPLICATION_CREDENTIALS"):
            raise ValueError(
                "BACKEND=gcp requires GOOGLE_APPLICATION_CREDENTIALS (path to a service-account key)"
            )

    return Settings(
        nasa_api_key=e.get("NASA_API_KEY", "DEMO_KEY"),
        backend=backend,
        lake_uri=e.get("LAKE_URI", "file:///opt/airflow/data/lake"),
        warehouse_url=e.get(
            "WAREHOUSE_URL", "postgresql+psycopg2://neows:neows@postgres:5432/neows_dw"
        ),
        raw_schema=e.get("RAW_SCHEMA", "raw"),
        staging_schema=e.get("STAGING_SCHEMA", "staging"),
        marts_schema=e.get("MARTS_SCHEMA", "marts"),
        gcp_project=gcp_project,
        gcp_location=e.get("GCP_LOCATION", "europe-west3"),
        export_path=Path(e.get("EXPORT_PATH", "/opt/airflow/viz/data/approaches.json")),
    )
