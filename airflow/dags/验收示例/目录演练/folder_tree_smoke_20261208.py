from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator

with DAG(dag_id="native.folder_tree_smoke_20261208", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    EmptyOperator(task_id="start")
