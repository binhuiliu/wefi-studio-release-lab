"""Exercise Studio's published-DAG retry against a synthetic Airflow failure."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


def fail_on_first_attempt(ti):
    if ti.try_number == 1:
        raise AirflowFailException("Expected first-attempt failure in the Studio retry rehearsal")
    return "synthetic-retry-completed"


with DAG(
    dag_id="native.lab_native_retry_once",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["release-lab", "simulation"],
):
    original_success = EmptyOperator(task_id="original_success")
    retry = PythonOperator(task_id="fail_once", python_callable=fail_on_first_attempt, retries=0)
    downstream = EmptyOperator(task_id="runs_after_retry")
    original_success >> retry >> downstream
