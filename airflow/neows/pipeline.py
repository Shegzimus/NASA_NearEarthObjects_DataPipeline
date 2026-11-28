"""Task-level entry points. The DAGs only call these; each one is idempotent and raises on failure."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from neows import client, geo, lake, parse, sbdb
from neows.config import Settings, load_settings
from neows.warehouse import Warehouse, get_warehouse

log = logging.getLogger(__name__)

EXPORT_FIELDS = [
    "ts",
    "lat",
    "lon",
    "name",
    "diameter_m",
    "hazardous",
    "miss_ld",
    "velocity_kms",
    "quality",
    "error_pct",
    "jpl_url",
    "path",  # flat [lat, lon, dist_ld, ...] samples at geo.PATH_OFFSETS_HOURS around closest approach
]


def extract_week(interval_start: date, settings: Settings | None = None) -> str:
    """Fetch one weekly window from NeoWs and store the scrubbed JSON in the lake."""
    s = settings or load_settings()
    payload = client.fetch_feed(interval_start, interval_start + timedelta(days=6), s.nasa_api_key)
    uri = lake.write_bytes(
        s.lake_uri, lake.feed_key(interval_start), json.dumps(parse.scrub(payload)).encode()
    )
    log.info("Stored %s (%s objects)", uri, payload.get("element_count"))
    return uri


def load_week(
    interval_start: date, settings: Settings | None = None, wh: Warehouse | None = None
) -> dict[str, int]:
    """Read the raw JSON for a week back from the lake, parse it and load the raw tables."""
    s = settings or load_settings()
    wh = wh or get_warehouse(s)
    payload = json.loads(lake.read_bytes(s.lake_uri, lake.feed_key(interval_start)))
    observations, approaches = parse.parse_feed(payload, interval_start)
    return {
        "neo_observation": wh.replace_interval("neo_observation", interval_start, observations),
        "close_approach": wh.replace_interval("close_approach", interval_start, approaches),
    }


def refresh_orbits(
    snapshot_date: date | None = None, settings: Settings | None = None, wh: Warehouse | None = None
) -> int:
    """Snapshot every NEO's orbital elements from JPL SBDB and replace the orbit table."""
    s = settings or load_settings()
    wh = wh or get_warehouse(s)
    snapshot_date = snapshot_date or datetime.now(timezone.utc).date()
    payload = sbdb.fetch_neo_elements()
    lake.write_bytes(s.lake_uri, lake.sbdb_key(snapshot_date), json.dumps(payload).encode())
    df = sbdb.parse_elements(payload, snapshot_date)
    if df.empty:
        raise RuntimeError("SBDB returned no rows; refusing to truncate the orbit table")
    return wh.replace_table("sbdb_orbit", df)


def compute_geo_points(settings: Settings | None = None, wh: Warehouse | None = None) -> int:
    """Compute overhead lat/lon for every close approach that has orbital elements."""
    s = settings or load_settings()
    wh = wh or get_warehouse(s)
    fct = wh.ref("marts", "fct_close_approach")
    dim = wh.ref("marts", "dim_asteroid")
    df = wh.read_sql(
        f"""
        SELECT f.asteroid_id, f.approach_ts_utc, f.miss_distance_km,
               d.epoch_jd, d.e, d.a_au, d.i_deg, d.om_deg, d.w_deg, d.ma_deg
        FROM {fct} f JOIN {dim} d ON d.asteroid_id = f.asteroid_id
        WHERE d.epoch_jd IS NOT NULL AND f.orbiting_body = 'Earth'
        """
    )
    points = geo.compute_subpoints(df)
    log.info(
        "Computed %d sub-points; quality: %s",
        len(points),
        points["position_quality"].value_counts().to_dict(),
    )
    return wh.replace_table("fct_approach_geo", points)


def export_viz(settings: Settings | None = None, wh: Warehouse | None = None) -> int:
    """Write the compact JSON the globe page loads."""
    s = settings or load_settings()
    wh = wh or get_warehouse(s)
    sql = f"""
        SELECT f.approach_ts_utc, g.lat, g.lon, d.name, d.diameter_m_mean, d.is_hazardous,
               f.miss_distance_ld, f.velocity_km_s, g.position_quality, g.distance_error_pct, d.jpl_url,
               d.epoch_jd, d.e, d.a_au, d.i_deg, d.om_deg, d.w_deg, d.ma_deg
        FROM {wh.ref("marts", "fct_approach_geo")} g
        JOIN {wh.ref("marts", "fct_close_approach")} f
          ON f.asteroid_id = g.asteroid_id AND f.approach_ts_utc = g.approach_ts_utc
        JOIN {wh.ref("marts", "dim_asteroid")} d ON d.asteroid_id = f.asteroid_id
        ORDER BY f.approach_ts_utc
    """
    df = wh.read_sql(sql)
    paths = geo.compute_flyby_paths(df)
    return write_export(df, s.export_path, paths)


def _flat_path(samples) -> list[float]:
    out = []
    for lat, lon, ld in samples:
        out += [round(float(lat), 2), round(float(lon), 2), round(float(ld), 3)]
    return out


def write_export(df: pd.DataFrame, path, paths=None) -> int:
    """Write the globe data. `paths` is the (N, K, 3) output of geo.compute_flyby_paths, or None."""
    rows = []
    for i, r in enumerate(df.itertuples(index=False)):
        ts = pd.Timestamp(r.approach_ts_utc)
        rows.append(
            [
                int(ts.timestamp()),
                round(float(r.lat), 3),
                round(float(r.lon), 3),
                r.name,
                None if pd.isna(r.diameter_m_mean) else round(float(r.diameter_m_mean), 1),
                int(bool(r.is_hazardous)),
                None if pd.isna(r.miss_distance_ld) else round(float(r.miss_distance_ld), 3),
                None if pd.isna(r.velocity_km_s) else round(float(r.velocity_km_s), 2),
                r.position_quality,
                None if pd.isna(r.distance_error_pct) else round(float(r.distance_error_pct), 1),
                r.jpl_url,
                None if paths is None else _flat_path(paths[i]),
            ]
        )
    doc = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path_offsets_hours": [int(h) for h in geo.PATH_OFFSETS_HOURS],
        "fields": EXPORT_FIELDS,
        "rows": rows,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(doc, separators=(",", ":"))
    path.write_text(payload)
    # Browsers block fetch() of local JSON from file:// pages, so also emit a script-tag friendly copy.
    path.with_suffix(".js").write_text(f"window.NEOWS_DATA={payload};\n")
    return len(rows)


def expected_weeks(start: date, end: date) -> list[date]:
    """Every complete Monday-aligned weekly window that starts on/after `start` and ends before `end`."""
    week = start + timedelta(days=(7 - start.weekday()) % 7)
    weeks = []
    while week + timedelta(days=6) < end:
        weeks.append(week)
        week += timedelta(days=7)
    return weeks


def _count(wh: Warehouse, layer: str, table: str) -> int | None:
    try:
        return int(wh.read_sql(f"SELECT COUNT(*) AS n FROM {wh.ref(layer, table)}")["n"][0])
    except Exception:  # table not created yet
        return None


def status(
    start: date,
    end: date | None = None,
    settings: Settings | None = None,
    wh: Warehouse | None = None,
) -> dict:
    """Snapshot of backfill progress: lake files vs warehouse rows vs the weeks that should exist."""
    s = settings or load_settings()
    wh = wh or get_warehouse(s)
    expected = expected_weeks(start, end or datetime.now(timezone.utc).date())

    in_lake = set()
    for key in lake.list_keys(s.lake_uri, "raw/feed"):
        marker = "start_date="
        if marker in key and key.endswith("feed.json"):
            in_lake.add(date.fromisoformat(key.split(marker, 1)[1].split("/", 1)[0]))

    try:
        df = wh.read_sql(f"SELECT DISTINCT interval_start FROM {wh.ref('raw', 'neo_observation')}")
        loaded = set(pd.to_datetime(df["interval_start"]).dt.date)
    except Exception:  # table not created yet
        loaded = set()

    exp = set(expected)
    return {
        "expected": len(expected),
        "first": expected[0] if expected else None,
        "last": expected[-1] if expected else None,
        "in_lake": len(in_lake & exp),
        "loaded": len(loaded & exp),
        "missing_from_lake": sorted(exp - in_lake),
        "missing_from_warehouse": sorted(exp - loaded),
        "orbit_rows": _count(wh, "raw", "sbdb_orbit"),
        "approaches": _count(wh, "marts", "fct_close_approach"),
        "geo_points": _count(wh, "marts", "fct_approach_geo"),
    }


def format_status(st: dict) -> str:
    def bar(done: int, total: int, width: int = 30) -> str:
        filled = round(width * done / total) if total else 0
        return f"[{'#' * filled}{'.' * (width - filled)}] {done}/{total}"

    def head(dates: list[date]) -> str:
        shown = ", ".join(d.isoformat() for d in dates[:5])
        return shown + (f" (+{len(dates) - 5} more)" if len(dates) > 5 else "")

    n = lambda v: "not built yet" if v is None else f"{v:,}"  # noqa: E731
    lines = [f"Weekly windows {st['first']} .. {st['last']}"]
    lines.append(f"  downloaded to lake   {bar(st['in_lake'], st['expected'])}")
    lines.append(f"  loaded to warehouse  {bar(st['loaded'], st['expected'])}")
    if st["missing_from_lake"]:
        lines.append(f"  not downloaded: {head(st['missing_from_lake'])}")
    if st["missing_from_warehouse"]:
        lines.append(f"  not loaded:     {head(st['missing_from_warehouse'])}")
    lines.append(f"  orbit rows (SBDB)    {n(st['orbit_rows'])}")
    lines.append(f"  approaches (dbt)     {n(st['approaches'])}")
    lines.append(f"  globe points (geo)   {n(st['geo_points'])}")
    return "\n".join(lines)
