import json
from datetime import date
from pathlib import Path

import pandas as pd

from neows.parse import designation_key, parse_feed, scrub

FIXTURE = Path(__file__).parent / "fixtures" / "feed_sample.json"
START = date(2024, 1, 1)


def load():
    return json.loads(FIXTURE.read_text())


def test_parse_fixture_shapes_and_types():
    obs, app = parse_feed(load(), START)
    assert len(obs) == 6 and obs["asteroid_id"].is_unique
    assert len(app) >= 6
    assert str(app["approach_ts_utc"].dt.tz) == "UTC"
    assert app["miss_distance_km"].dtype == "float64"
    assert (app["interval_start"] == START).all()
    assert (obs["diameter_km_max"] >= obs["diameter_km_min"]).all()


def test_missing_values_stay_null_not_zero():
    payload = {
        "near_earth_objects": {
            "2024-01-02": [
                {
                    "id": "1",
                    "name": "(2024 AA)",
                    "close_approach_data": [
                        {
                            "close_approach_date": "2024-01-02",
                            "close_approach_date_full": "2024-Jan-02 13:14",
                            "epoch_date_close_approach": None,
                            "orbiting_body": "Earth",
                            "relative_velocity": {},
                            "miss_distance": {"kilometers": ""},
                        }
                    ],
                }
            ]
        }
    }
    _, app = parse_feed(payload, START)
    assert pd.isna(app.loc[0, "miss_distance_km"]) and pd.isna(app.loc[0, "velocity_km_s"])
    assert app.loc[0, "approach_ts_utc"] == pd.Timestamp("2024-01-02 13:14", tz="UTC")


def test_approaches_outside_interval_are_dropped_and_duplicates_collapsed():
    entry = {
        "close_approach_date": "2024-01-02",
        "epoch_date_close_approach": 1704201240000,
        "orbiting_body": "Earth",
    }
    other = {
        **entry,
        "close_approach_date": "2024-02-15",
        "epoch_date_close_approach": 1707995000000,
    }
    obj = {"id": "7", "name": "x", "close_approach_data": [entry, entry, other]}
    _, app = parse_feed({"near_earth_objects": {"2024-01-02": [obj]}}, START)
    assert len(app) == 1


def test_scrub_removes_links_and_api_keys():
    payload = {
        "links": {"next": "https://x/feed?api_key=SECRET123"},
        "near_earth_objects": {
            "2024-01-02": [
                {
                    "id": "1",
                    "links": {"self": "https://x?api_key=SECRET123"},
                    "note": "u?api_key=SECRET123&a=1",
                }
            ]
        },
    }
    out = json.dumps(scrub(payload))
    assert "SECRET123" not in out and "links" not in out


def test_designation_key():
    assert designation_key("415949 (2001 XY10)") == "2001 XY10"
    assert designation_key("(2015 XB128)") == "2015 XB128"
    assert designation_key("  433 Eros (A898 PA)") == "A898 PA"
    assert designation_key("Apophis") == "Apophis"
