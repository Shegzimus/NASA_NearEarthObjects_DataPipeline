"""Airflow Assets shared by the DAGs (kept out of the DAG files so importing them is side-effect free)."""

from airflow.sdk import Asset

CLOSE_APPROACH_ASSET = Asset("neows://raw/close_approach")
ORBITS_ASSET = Asset("neows://raw/sbdb_orbit")
