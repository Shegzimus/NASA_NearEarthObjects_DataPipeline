import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from neows import lake
from neows.config import load_settings
from neows.parse import parse_feed
from neows.pipeline import load_week, write_export
from neows.warehouse import SqlWarehouse

FIXTURE = Path(__file__).parent / "fixtures" / "feed_sample.json"
START = date(2024, 1, 1)


def test_lake_roundtrip_and_overwrite(tmp_path):
    uri = f"file://{tmp_path}"
    key = lake.feed_key(START)
    assert key == "raw/feed/start_date=2024-01-01/feed.json"
    lake.write_bytes(uri, key, b"one")
    lake.write_bytes(uri, key, b"two")
    assert lake.read_bytes(uri, key) == b"two" and lake.exists(uri, key)


def test_load_week_is_idempotent(tmp_path):
    uri = f"file://{tmp_path}/lake"
    lake.write_bytes(uri, lake.feed_key(START), FIXTURE.read_bytes())
    settings = load_settings({"LAKE_URI": uri})
    wh = SqlWarehouse(f"sqlite:///{tmp_path}/w.db")

    first = load_week(START, settings, wh)
    second = load_week(START, settings, wh)  # re-run of the same interval
    assert first == second
    n = wh.read_sql('SELECT COUNT(*) AS n FROM "close_approach"').n[0]
    assert n == first["close_approach"]
    obs, _ = parse_feed(json.loads(FIXTURE.read_text()), START)
    assert wh.read_sql('SELECT COUNT(*) AS n FROM "neo_observation"').n[0] == len(obs)


def test_other_intervals_untouched(tmp_path):
    wh = SqlWarehouse(f"sqlite:///{tmp_path}/w.db")
    obs, app = parse_feed(json.loads(FIXTURE.read_text()), START)
    wh.replace_interval("close_approach", START, app)
    wh.replace_interval(
        "close_approach", date(2024, 1, 8), app.assign(interval_start=date(2024, 1, 8))
    )
    wh.replace_interval("close_approach", START, app.iloc[:1])
    assert wh.read_sql('SELECT COUNT(*) AS n FROM "close_approach"').n[0] == 1 + len(app)


def test_write_export(tmp_path):
    df = pd.DataFrame(
        {
            "approach_ts_utc": [pd.Timestamp("2024-01-02 13:14", tz="UTC")],
            "lat": [12.3456],
            "lon": [-45.6789],
            "name": ["(2024 AA)"],
            "diameter_m_mean": [123.456],
            "is_hazardous": [True],
            "miss_distance_ld": [5.5],
            "velocity_km_s": [12.34],
            "position_quality": ["good"],
            "distance_error_pct": [1.2],
            "jpl_url": ["https://x"],
        }
    )
    out = tmp_path / "d" / "approaches.json"
    assert write_export(df, out) == 1
    doc = json.loads(out.read_text())
    assert out.with_suffix(".js").read_text().startswith("window.NEOWS_DATA={")
    assert doc["rows"][0][:3] == [1704201240, 12.346, -45.679]
    assert len(doc["fields"]) == len(doc["rows"][0]) and doc["rows"][0][-1] is None
    assert doc["path_offsets_hours"][0] == -72

    paths = np.array([[[1.234, 5.678, 9.87654], [2.0, 3.0, 4.0]]])
    write_export(df, out, paths)
    assert json.loads(out.read_text())["rows"][0][-1] == [1.23, 5.68, 9.877, 2.0, 3.0, 4.0]


def test_expected_weeks_are_complete_mondays():
    from neows.pipeline import expected_weeks

    weeks = expected_weeks(date(2024, 1, 3), date(2024, 1, 30))
    # first Monday on/after Jan 3 is Jan 8; the 29th's window ends Feb 4, so it is incomplete
    assert weeks == [date(2024, 1, 8), date(2024, 1, 15), date(2024, 1, 22)]


def test_status_reports_progress_and_gaps(tmp_path):
    from neows.pipeline import expected_weeks, format_status, status

    uri = f"file://{tmp_path}/lake"
    lake.write_bytes(uri, lake.feed_key(START), FIXTURE.read_bytes())
    lake.write_bytes(uri, lake.feed_key(date(2024, 1, 8)), FIXTURE.read_bytes())
    settings = load_settings({"LAKE_URI": uri})
    wh = SqlWarehouse(f"sqlite:///{tmp_path}/w.db")
    load_week(START, settings, wh)  # only the first week is loaded

    end = date(2024, 1, 30)
    assert len(expected_weeks(START, end)) == 4
    st = status(START, end, settings, wh)
    assert (st["expected"], st["in_lake"], st["loaded"]) == (4, 2, 1)
    assert st["missing_from_warehouse"][0] == date(2024, 1, 8)
    assert st["approaches"] is None  # dbt marts not built yet
    text = format_status(st)
    assert "downloaded to lake" in text and "2/4" in text and "1/4" in text
