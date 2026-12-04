from datetime import datetime, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator

STUDIO_TRIAL_INPUTS = {"postgres": {"ods.restricted_input": {"columns": ["synthetic_marker"], "limit": 2}}}

def verify_dev_sample():
    from studio_trial_inputs import read_postgres_rows

    sample = read_postgres_rows("ods.restricted_input")
    assert sample["rows"] == [{"synthetic_marker": "fixture-dev"}]
    print("DEV_SAMPLE_OK", sample["configuration"]["revision"], sample["rows"][0]["synthetic_marker"])

with DAG(dag_id="native.lab_dev_unbound_postgres", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False):
    PythonOperator(task_id="verify_dev_sample", python_callable=verify_dev_sample)
