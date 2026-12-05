from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator

with DAG(dag_id="native.lab_project_git_review", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    EmptyOperator(task_id="review_fixture")

# Reviewed together with the release lab model, pipeline and migration.
