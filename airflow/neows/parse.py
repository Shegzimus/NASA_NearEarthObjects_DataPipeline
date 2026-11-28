"""Pure functions: NeoWs feed JSON -> typed DataFrames. No I/O, no swallowed errors."""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from neows.client import redact

OBSERVATION_COLUMNS = [
    "asteroid_id",
    "interval_start",
    "neo_reference_id",
    "name",
    "designation",
    "nasa_jpl_url",
    "absolute_magnitude_h",
    "is_potentially_hazardous",
    "is_sentry_object",
    "diameter_km_min",
    "diameter_km_max",
]

APPROACH_COLUMNS = [
    "asteroid_id",
    "interval_start",
    "approach_ts_utc",
    "approach_date",
    "orbiting_body",
    "velocity_km_s",
    "miss_distance_km",
    "miss_distance_au",
    "miss_distance_ld",
]


def scrub(payload: dict) -> dict:
    """Drop every `links` block and redact any api_key still embedded in a string.

    NeoWs puts the caller's API key in `links.self` on the response and on every object.
    """
    cleaned = {k: v for k, v in payload.items() if k != "links"}
    for objs in cleaned.get("near_earth_objects", {}).values():
        for obj in objs:
            obj.pop("links", None)
    return json.loads(redact(json.dumps(cleaned)))


def _float(value) -> float | None:
    if value is None or value == "":
        return None
    return float(value)


def _approach_ts(entry: dict) -> datetime:
    epoch_ms = entry.get("epoch_date_close_approach")
    if epoch_ms is not None:
        return datetime.fromtimestamp(int(epoch_ms) / 1000, tz=timezone.utc)
    full = entry["close_approach_date_full"]  # e.g. "2024-Jan-02 13:14"
    return datetime.strptime(full, "%Y-%b-%d %H:%M").replace(tzinfo=timezone.utc)


def parse_feed(payload: dict, interval_start: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (observations, approaches) for one weekly interval.

    Approaches outside [interval_start, interval_start + 6d] are discarded so that reloading an
    interval is exactly idempotent. Missing numeric values stay null (never coerced to 0).
    """
    interval_end = interval_start + timedelta(days=6)
    observations: dict[str, dict] = {}
    approaches: dict[tuple[str, datetime], dict] = {}

    for objs in payload.get("near_earth_objects", {}).values():
        for obj in objs:
            asteroid_id = str(obj["id"])
            name = (obj.get("name") or "").strip()
            diam = obj.get("estimated_diameter", {}).get("kilometers", {})
            observations.setdefault(
                asteroid_id,
                {
                    "asteroid_id": asteroid_id,
                    "interval_start": interval_start,
                    "neo_reference_id": str(obj.get("neo_reference_id") or asteroid_id),
                    "name": name,
                    "designation": designation_key(name),
                    "nasa_jpl_url": obj.get("nasa_jpl_url"),
                    "absolute_magnitude_h": _float(obj.get("absolute_magnitude_h")),
                    "is_potentially_hazardous": bool(
                        obj.get("is_potentially_hazardous_asteroid", False)
                    ),
                    "is_sentry_object": bool(obj.get("is_sentry_object", False)),
                    "diameter_km_min": _float(diam.get("estimated_diameter_min")),
                    "diameter_km_max": _float(diam.get("estimated_diameter_max")),
                },
            )
            for entry in obj.get("close_approach_data", []):
                approach_date = date.fromisoformat(entry["close_approach_date"])
                if not interval_start <= approach_date <= interval_end:
                    continue
                ts = _approach_ts(entry)
                miss = entry.get("miss_distance", {})
                vel = entry.get("relative_velocity", {})
                approaches[(asteroid_id, ts)] = {
                    "asteroid_id": asteroid_id,
                    "interval_start": interval_start,
                    "approach_ts_utc": ts,
                    "approach_date": approach_date,
                    "orbiting_body": entry.get("orbiting_body"),
                    "velocity_km_s": _float(vel.get("kilometers_per_second")),
                    "miss_distance_km": _float(miss.get("kilometers")),
                    "miss_distance_au": _float(miss.get("astronomical")),
                    "miss_distance_ld": _float(miss.get("lunar")),
                }

    obs_df = pd.DataFrame(list(observations.values()), columns=OBSERVATION_COLUMNS)
    app_df = pd.DataFrame(list(approaches.values()), columns=APPROACH_COLUMNS)
    return obs_df, app_df


_DESIGNATION_RE = re.compile(r"\(([^()]*)\)\s*$")


def designation_key(name: str) -> str:
    """Normalise an asteroid name to its trailing parenthesised designation.

    NeoWs "415949 (2001 XY10)" and SBDB "415949 (2001 XY10)" -> "2001 XY10";
    unnumbered "(2015 XB128)" -> "2015 XB128". This survives renumbering/renaming, which a
    plain id or name join does not (NeoWs ids are not a constant offset from JPL SPK-IDs).
    """
    name = name.strip()
    m = _DESIGNATION_RE.search(name)
    return m.group(1).strip() if m else name
