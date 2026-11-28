"""Parse every DAG file with the real Airflow. Skipped when Airflow isn't installed locally."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    try:  # Airflow 3.1+
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # pragma: no cover
        from airflow.models.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS), bundle_path=DAGS)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"neows_feed", "neows_orbits", "neows_publish"}


def test_feed_dag_is_weekly_backfillable(dagbag):
    dag = dagbag.dags["neows_feed"]
    assert dag.catchup is True
    assert dag.task_dict["load"].upstream_task_ids == {"extract"}


def test_publish_runs_dbt_then_geo_then_export(dagbag):
    dag = dagbag.dags["neows_publish"]
    assert dag.task_dict["geo"].upstream_task_ids == {"dbt_build"}
    assert dag.task_dict["export"].upstream_task_ids == {"geo"}
