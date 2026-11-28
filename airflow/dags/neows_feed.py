"""Weekly NeoWs feed: API -> lake (raw JSON) -> warehouse (raw tables).

One DAG covers both history and ongoing batches: `catchup=True` from 2024-01-01 backfills every
past week, then each new week arrives on schedule. Each run owns exactly one Monday-aligned
window (data_interval_start .. +6 days), so reruns overwrite the same lake file and the same
warehouse rows.
"""

from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from neows.assets import CLOSE_APPROACH_ASSET


@dag(
    dag_id="neows_feed",
    schedule=CronDataIntervalTimetable("0 0 * * 1", timezone="UTC"),
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=2,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["neows", "extract", "load"],
    doc_md=__doc__,
)
def neows_feed():
    @task
    def extract(data_interval_start=None) -> str:
        from neows.pipeline import extract_week

        return extract_week(data_interval_start.date())

    @task(outlets=[CLOSE_APPROACH_ASSET])
    def load(raw_uri: str, data_interval_start=None) -> dict:
        from neows.pipeline import load_week

        return load_week(data_interval_start.date())

    load(extract())


neows_feed()
