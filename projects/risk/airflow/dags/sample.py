from datetime import datetime, timezone
from airflow import DAG
from airflow.operators.empty import EmptyOperator

with DAG(dag_id="native.directory_risk", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False):
    EmptyOperator(task_id="verify_directory")
# Studio directory acceptance
