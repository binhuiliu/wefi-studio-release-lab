"""Synthetic upstream for a bounded Studio-to-Airflow schedule rehearsal."""

from airflow import DAG
from airflow.operators.empty import EmptyOperator
import pendulum


with DAG(
    dag_id='native.release_schedule_source',
    start_date=pendulum.parse('2026-12-04T00:00:00+00:00'),
    end_date=pendulum.parse('2026-12-04T08:15:00+00:00'),
    schedule='*/4 * * * *',
    catchup=False,
    is_paused_upon_creation=True,
):
    EmptyOperator(task_id="publish_synthetic_interval")
