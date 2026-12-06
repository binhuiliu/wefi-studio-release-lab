"""One bounded daily Airflow interval for the old release in the UAT rehearsal."""

import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator


with DAG(
    dag_id="native.lab_scheduled_business_boundary",
    start_date=pendulum.datetime(2026, 12, 2, 1, tz="Asia/Singapore"),
    end_date=pendulum.datetime(2026, 12, 2, 1, tz="Asia/Singapore"),
    schedule="0 1 * * *",
    catchup=True,
    is_paused_upon_creation=True,
):
    EmptyOperator(task_id="old_release_batch")
