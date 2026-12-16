"""Synthetic manual DAG for the three-environment release rehearsal."""
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.empty import EmptyOperator


with DAG(
    dag_id="native.project-06.smoke",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
) as dag:
    EmptyOperator(task_id="confirm_environment_ready")

# This manual smoke check has no scheduled business runs.
# Exercise the Studio approval queue without scheduling customer work.
