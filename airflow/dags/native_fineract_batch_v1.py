"""Synthetic Fineract-inspired workflow for the GKE release rehearsal."""

from datetime import date, datetime
from os import environ
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

JOB_STEPS = ("bdt_inc1", "dfbm_fbs_biz_date", "la_ecob", "la_unpa", "acc_rbal", "jrnl_agg")


class Runner:
    """Client for the lab service contract. It never retries an uncertain POST."""

    def __init__(self, step):
        service = "DFBM" if step == "dfbm_fbs_biz_date" else "FINERACT"
        self.url = environ[f"LAB_{service}_URL"].rstrip("/")
        self.token = environ[f"LAB_{service}_TOKEN"]
        endpoint = urlsplit(self.url)
        if (
            endpoint.scheme not in {"http", "https"}
            or not endpoint.hostname
            or endpoint.username
            or endpoint.password
            or endpoint.path
            or endpoint.query
            or endpoint.fragment
            or not self.token
        ):
            raise AirflowFailException("Invalid lab service configuration")

    def request(self, method, operation, payload=None):
        try:
            return requests.request(
                method, f"{self.url}/operations/{operation}",
                json=payload, timeout=(3, 10), allow_redirects=False,
                headers={"Authorization": f"Bearer {self.token}"},
            )
        except requests.RequestException:
            raise AirflowFailException(f"Lab service {method} outcome unavailable") from None

    def status(self, operation):
        response = self.request("GET", operation)
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise AirflowFailException(f"Lab service lookup returned HTTP {response.status_code}")
        try:
            body = response.json()
        except ValueError:
            raise AirflowFailException("Lab service returned an invalid receipt") from None
        if not isinstance(body, dict) or body.get("id") != operation:
            raise AirflowFailException("Lab service returned a receipt for another operation")
        return body

    def start(self, operation, payload):
        receipt = self.status(operation)
        if receipt is None:
            try:
                response = self.request("POST", operation, payload)
            except AirflowFailException:
                response = None
            if response is not None and response.status_code not in {200, 201, 202, 409}:
                if response.status_code < 500:
                    raise AirflowFailException(f"Lab service rejected operation: HTTP {response.status_code}")
            receipt = self.status(operation)
            if receipt is None:
                raise AirflowFailException("Start outcome unknown. Reconcile before retrying.")
        if any(receipt.get(field) != value for field, value in payload.items()):
            raise AirflowFailException("Operation receipt does not match the requested step and business date")


@task(retries=0)
def get_business_date():
    value = get_current_context()["dag_run"].conf.get("business_date")
    try:
        if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError:
        raise AirflowFailException("Pass business_date as YYYY-MM-DD in DagRun conf") from None
    return value


@task(retries=1)
def read_release_input():
    from recurvedata.orchestration.release_runtime import read_postgres_release_rows

    result = read_postgres_release_rows("ods.release_input", ["synthetic_marker"], limit=2)
    rows = result["rows"]
    if len(rows) != 1 or rows[0]["synthetic_marker"] not in {"fixture-dev", "fixture-sit", "fixture-uat", "fixture-prod"}:
        raise AirflowFailException("The synthetic release source returned unexpected input")
    return {"marker": rows[0]["synthetic_marker"], "configuration_revision": result["configuration"]["revision"]}


@task(retries=0)
def start_step(step, business_date):
    run = get_current_context()["dag_run"]
    operation = str(uuid5(NAMESPACE_URL, f"{run.dag_id}/{run.run_id}/{step}"))
    Runner(step).start(operation, {"step": step, "business_date": business_date})
    return operation


def step_finished(step, upstream_task, ti):
    operation = ti.xcom_pull(task_ids=upstream_task)
    if not operation:
        raise AirflowFailException("Start task did not provide an operation ID")
    receipt = Runner(step).status(operation)
    if receipt is None or receipt.get("status") in {"queued", "running"}:
        return False
    if receipt.get("status") == "success":
        return True
    raise AirflowFailException(f"Operation {operation} did not succeed")


with DAG(
    dag_id="native.fineract_batch",
    description="Fineract and dfbm-fbs release rehearsal using environment-local mock services.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"business_date": Param(None, type=["null", "string"], format="date")},
    tags=["release-lab", "fineract", "simulation"],
):
    business_date = get_business_date()
    source_read = read_release_input()
    business_date >> source_read
    previous_group = source_read
    for step in JOB_STEPS:
        with TaskGroup(group_id=step) as group:
            trigger = start_step.override(task_id="trigger")(step, business_date)
            wait = PythonSensor(
                task_id="wait",
                python_callable=step_finished,
                op_kwargs={"step": step, "upstream_task": f"{step}.trigger"},
                mode="reschedule",
                poke_interval=10,
                timeout=600,
                retries=0,
            )
            trigger >> wait
        if previous_group is not None:
            previous_group >> group
        previous_group = group
