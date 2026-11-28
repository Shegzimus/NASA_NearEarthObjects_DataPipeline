"""Build the marts with dbt, compute where each approach was overhead, export the globe JSON.

Runs whenever both upstream assets (weekly feed + orbit snapshot) have been refreshed, or on
manual trigger.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

from neows.assets import CLOSE_APPROACH_ASSET, ORBITS_ASSET

DBT = "/opt/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt/neows"


@dag(
    dag_id="neows_publish",
    schedule=(CLOSE_APPROACH_ASSET & ORBITS_ASSET),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["neows", "transform", "publish"],
    doc_md=__doc__,
)
def neows_publish():
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT} build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
            f"--target {os.environ.get('DBT_TARGET', 'local')}"
        ),
        append_env=True,  # DBT_PG_* and GCP_* come from the container environment
    )

    @task
    def geo() -> int:
        from neows.pipeline import compute_geo_points

        return compute_geo_points()

    @task
    def export() -> int:
        from neows.pipeline import export_viz

        return export_viz()

    dbt_build >> geo() >> export()


neows_publish()
