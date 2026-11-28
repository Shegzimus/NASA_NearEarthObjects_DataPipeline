"""Weekly snapshot of every NEO's orbital elements from JPL SBDB (one request, no API key)."""

from datetime import datetime, timedelta

from airflow.sdk import dag, task

from neows.assets import ORBITS_ASSET


@dag(
    dag_id="neows_orbits",
    schedule="@weekly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["neows", "enrich"],
    doc_md=__doc__,
)
def neows_orbits():
    @task(outlets=[ORBITS_ASSET])
    def refresh() -> int:
        from neows.pipeline import refresh_orbits

        return refresh_orbits()

    refresh()


neows_orbits()
