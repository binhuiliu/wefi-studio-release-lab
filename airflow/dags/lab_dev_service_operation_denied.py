from datetime import datetime, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator

STUDIO_TRIAL_INPUTS = {
    "services": {"fineract_status_fixture": "unapproved_operation"},
    "postgres": {"ods.release_input": {"columns": ["synthetic_marker"], "limit": 2}},
}

def verify_dev_snapshot():
    from studio_trial_inputs import read_service_response, read_postgres_rows

    service = read_service_response("fineract_status_fixture")
    source = read_postgres_rows("ods.release_input")
    assert service["response"] == {
        "status": "success", "step": "dev_trial_fixture", "business_date": "2026-12-05",
    }
    assert source["rows"] == [{"synthetic_marker": "fixture-dev"}]
    assert service["configuration"] == source["configuration"]
    print("DEV_SERVICE_OK", service["configuration"]["revision"], service["response"]["step"], source["rows"][0]["synthetic_marker"])

with DAG(dag_id="native.lab_dev_service_operation_denied", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False):
    PythonOperator(task_id="verify_dev_snapshot", python_callable=verify_dev_snapshot)
