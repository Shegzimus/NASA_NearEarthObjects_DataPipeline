"""Warehouse access. One interface, two backends: SQLAlchemy (Postgres locally) and BigQuery.

Every load is idempotent: `replace_interval` deletes the interval's rows and inserts the new
ones inside one transaction (Postgres) or delete-then-append (BigQuery), so re-running a DAG
run never duplicates data.
"""

from __future__ import annotations

from datetime import date
from typing import Protocol

import pandas as pd
import sqlalchemy as sa

from neows.config import Settings

# Raw tables are owned by Python; dbt reads them as sources. `marts.fct_approach_geo` is also
# written by Python (orbit maths is not SQL) and read back by the export step.
_T = sa.types
TABLE_COLUMNS: dict[str, list[tuple[str, object]]] = {
    "neo_observation": [
        ("asteroid_id", _T.String),
        ("interval_start", _T.Date),
        ("neo_reference_id", _T.String),
        ("name", _T.String),
        ("designation", _T.String),
        ("nasa_jpl_url", _T.String),
        ("absolute_magnitude_h", _T.Float),
        ("is_potentially_hazardous", _T.Boolean),
        ("is_sentry_object", _T.Boolean),
        ("diameter_km_min", _T.Float),
        ("diameter_km_max", _T.Float),
    ],
    "close_approach": [
        ("asteroid_id", _T.String),
        ("interval_start", _T.Date),
        ("approach_ts_utc", _T.DateTime(timezone=True)),
        ("approach_date", _T.Date),
        ("orbiting_body", _T.String),
        ("velocity_km_s", _T.Float),
        ("miss_distance_km", _T.Float),
        ("miss_distance_au", _T.Float),
        ("miss_distance_ld", _T.Float),
    ],
    "sbdb_orbit": [
        ("spkid", _T.String),
        ("full_name", _T.String),
        ("designation", _T.String),
        ("epoch_jd", _T.Float),
        ("e", _T.Float),
        ("a_au", _T.Float),
        ("i_deg", _T.Float),
        ("om_deg", _T.Float),
        ("w_deg", _T.Float),
        ("ma_deg", _T.Float),
        ("orbit_class", _T.String),
        ("is_pha", _T.Boolean),
        ("diameter_km", _T.Float),
        ("snapshot_date", _T.Date),
    ],
    "fct_approach_geo": [
        ("asteroid_id", _T.String),
        ("approach_ts_utc", _T.DateTime(timezone=True)),
        ("lat", _T.Float),
        ("lon", _T.Float),
        ("geo_distance_km", _T.Float),
        ("distance_error_pct", _T.Float),
        ("position_quality", _T.String),
    ],
}
TABLE_LAYER = {
    "neo_observation": "raw",
    "close_approach": "raw",
    "sbdb_orbit": "raw",
    "fct_approach_geo": "marts",
}


class Warehouse(Protocol):
    def ref(self, layer: str, table: str) -> str: ...
    def replace_interval(self, table: str, interval_start: date, df: pd.DataFrame) -> int: ...
    def replace_table(self, table: str, df: pd.DataFrame) -> int: ...
    def read_sql(self, sql: str) -> pd.DataFrame: ...


def _records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> list of dicts with NaN/NaT/NA turned into None."""
    return df.astype(object).where(df.notna(), None).to_dict("records")


class SqlWarehouse:
    """SQLAlchemy backend (Postgres in docker-compose; SQLite in unit tests)."""

    def __init__(self, url: str, settings: Settings | None = None):
        self.engine = sa.create_engine(url)
        self._has_schemas = self.engine.dialect.name != "sqlite"
        raw, marts = (settings.raw_schema, settings.marts_schema) if settings else ("raw", "marts")
        self._schemas = {
            "raw": raw,
            "marts": marts,
            "staging": settings.staging_schema if settings else "staging",
        }
        self.metadata = sa.MetaData()
        self.tables: dict[str, sa.Table] = {}
        for name, cols in TABLE_COLUMNS.items():
            self.tables[name] = sa.Table(
                name,
                self.metadata,
                *[sa.Column(c, t) for c, t in cols],
                schema=self._schema(TABLE_LAYER[name]),
            )

    def _schema(self, layer: str) -> str | None:
        return self._schemas[layer] if self._has_schemas else None

    def ref(self, layer: str, table: str) -> str:
        schema = self._schema(layer)
        return f'"{schema}"."{table}"' if schema else f'"{table}"'

    def ensure_tables(self) -> None:
        with self.engine.begin() as conn:
            if self._has_schemas:
                for layer in ("raw", "staging", "marts"):
                    conn.execute(sa.text(f'CREATE SCHEMA IF NOT EXISTS "{self._schemas[layer]}"'))
        self.metadata.create_all(self.engine)

    def replace_interval(self, table: str, interval_start: date, df: pd.DataFrame) -> int:
        self.ensure_tables()
        t = self.tables[table]
        with self.engine.begin() as conn:
            conn.execute(sa.delete(t).where(t.c.interval_start == interval_start))
            if len(df):
                conn.execute(sa.insert(t), _records(df))
        return len(df)

    def replace_table(self, table: str, df: pd.DataFrame) -> int:
        self.ensure_tables()
        t = self.tables[table]
        with self.engine.begin() as conn:
            conn.execute(sa.delete(t))
            for start in range(0, len(df), 5000):
                conn.execute(sa.insert(t), _records(df.iloc[start : start + 5000]))
        return len(df)

    def read_sql(self, sql: str) -> pd.DataFrame:
        with self.engine.connect() as conn:
            return pd.read_sql(sa.text(sql), conn)


class BigQueryWarehouse:
    """BigQuery backend. Used when BACKEND=gcp; needs GOOGLE_APPLICATION_CREDENTIALS."""

    def __init__(self, settings: Settings):
        from google.cloud import bigquery

        self._bq = bigquery
        self.settings = settings
        self.client = bigquery.Client(project=settings.gcp_project)
        self._datasets = {
            "raw": settings.raw_schema,
            "staging": settings.staging_schema,
            "marts": settings.marts_schema,
        }

    def ref(self, layer: str, table: str) -> str:
        return f"`{self.settings.gcp_project}.{self._datasets[layer]}.{table}`"

    def _ensure_dataset(self, layer: str) -> None:
        ds = self._bq.Dataset(f"{self.settings.gcp_project}.{self._datasets[layer]}")
        ds.location = self.settings.gcp_location
        self.client.create_dataset(ds, exists_ok=True)

    def _load(self, table: str, df: pd.DataFrame, disposition: str) -> None:
        layer = TABLE_LAYER[table]
        self._ensure_dataset(layer)
        table_id = self.ref(layer, table).strip("`")
        cfg = self._bq.LoadJobConfig(write_disposition=disposition)
        self.client.load_table_from_dataframe(df, table_id, job_config=cfg).result()

    def replace_interval(self, table: str, interval_start: date, df: pd.DataFrame) -> int:
        from google.api_core.exceptions import NotFound

        try:
            self.client.query(
                f"DELETE FROM {self.ref('raw', table)} WHERE interval_start = @d",
                job_config=self._bq.QueryJobConfig(
                    query_parameters=[self._bq.ScalarQueryParameter("d", "DATE", interval_start)]
                ),
            ).result()
        except NotFound:
            pass
        if len(df):
            self._load(table, df, "WRITE_APPEND")
        return len(df)

    def replace_table(self, table: str, df: pd.DataFrame) -> int:
        self._load(table, df, "WRITE_TRUNCATE")
        return len(df)

    def read_sql(self, sql: str) -> pd.DataFrame:
        return self.client.query(sql).to_dataframe()


def get_warehouse(settings: Settings) -> Warehouse:
    if settings.is_gcp:
        return BigQueryWarehouse(settings)
    return SqlWarehouse(settings.warehouse_url, settings)
