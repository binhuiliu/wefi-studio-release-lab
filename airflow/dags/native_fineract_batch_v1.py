"""Synthetic Fineract-inspired workflow for the GKE release rehearsal."""

from datetime import date, datetime, timedelta, timezone
from os import environ
import re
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
DFBM_STEP = "dfbm_fbs_biz_date"


def service_url(variable):
    url = environ.get(variable, "").rstrip("/")
    endpoint = urlsplit(url)
    if (
        endpoint.scheme not in {"http", "https"}
        or not endpoint.hostname
        or endpoint.username
        or endpoint.password
        or endpoint.path
        or endpoint.query
        or endpoint.fragment
    ):
        raise AirflowFailException(f"Invalid base URL in {variable}")
    return url


class Runner:
    """Client for the lab service contract. It never retries an uncertain POST."""

    def __init__(self, step):
        service = "DFBM" if step == DFBM_STEP else "FINERACT"
        self.url = service_url(f"LAB_{service}_URL")
        self.token = environ.get(f"LAB_{service}_TOKEN")
        if not self.token:
            raise AirflowFailException("Invalid lab service configuration")

    def request_path(self, method, path, payload=None):
        try:
            return requests.request(
                method, f"{self.url}{path}",
                json=payload, timeout=(3, 10), allow_redirects=False,
                headers={"Authorization": f"Bearer {self.token}"},
            )
        except requests.RequestException:
            raise AirflowFailException(f"Lab service {method} outcome unavailable") from None

    def request(self, method, operation, payload=None):
        return self.request_path(method, f"/operations/{operation}", payload)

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


def snapshot_path(variable):
    path = environ.get(variable, "")
    if not re.fullmatch(r"(?:/[A-Za-z0-9_-]+)+", path):
        raise AirflowFailException(f"{variable} must be an absolute service path")
    return path


def date_snapshot(runner):
    response = runner.request_path("GET", snapshot_path("LAB_DFBM_SNAPSHOT_PATH"))
    if response.status_code != 200:
        raise AirflowFailException(f"Business-date lookup returned HTTP {response.status_code}")
    try:
        body = response.json()
        version = body["version"]
        value = body["bizDate"]
        if type(version) is not int or version < 1 or date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise AirflowFailException("Business-date service returned an invalid snapshot") from None
    return version, value


def start_date_change(runner, operation, business_date):
    path = snapshot_path("LAB_DFBM_CHANGE_PATH")
    baseline_version, baseline_date = date_snapshot(runner)
    if business_date <= baseline_date:
        raise AirflowFailException("The requested business date is already effective or is in the past")
    planned = {"version": baseline_version + 1, "bizDate": business_date}
    payload = {"eventId": operation, "snapshot": {**planned, "changedAt": datetime.now(timezone.utc).isoformat()}}
    try:
        response = runner.request_path("POST", path, payload)
    except AirflowFailException:
        raise AirflowFailException(
            f"Business-date submission {operation} is unconfirmed. Reconcile version {planned['version']} before retrying."
        ) from None
    if response.status_code != 204:
        raise AirflowFailException(
            f"Business-date submission {operation} returned HTTP {response.status_code}. Reconcile before retrying."
        )
    return planned


class FineractJobs:
    """Use the standard Fineract batch job API with a target-local test identity."""

    def __init__(self, step):
        self.url = service_url("LAB_FINERACT_URL") + "/fineract-provider/api/v1"
        self.path = "/jobs/short-name/" + step.upper()
        self.advances_date = step == "bdt_inc1"
        tenant = environ.get("LAB_FINERACT_TENANT", "")
        username = environ.get("LAB_FINERACT_USERNAME")
        password = environ.get("LAB_FINERACT_PASSWORD")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", tenant) or not username or not password:
            raise AirflowFailException("Configure the Fineract tenant and test credentials")
        self.headers = {"Fineract-Platform-TenantId": tenant}
        auth = self.request("POST", "/authentication", payload={"username": username, "password": password})
        key = auth.get("base64EncodedAuthenticationKey")
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9+/=]+", key):
            raise AirflowFailException("Fineract did not return a usable authentication key")
        self.headers["Authorization"] = f"Basic {key}"

    def request(self, method, path, *, payload=None, params=None, expected=(200,), read_json=True):
        try:
            response = requests.request(
                method, self.url + path, headers=self.headers, json=payload, params=params,
                allow_redirects=False, timeout=(3, 15),
            )
        except requests.RequestException:
            raise AirflowFailException("Fineract request outcome unavailable") from None
        if response.status_code not in expected:
            raise AirflowFailException(f"Fineract returned HTTP {response.status_code}")
        if not read_json:
            return None
        try:
            result = response.json()
            if isinstance(result, dict):
                return result
        except ValueError:
            pass
        raise AirflowFailException("Fineract returned an invalid receipt")

    @staticmethod
    def version(history):
        value = history.get("version") if isinstance(history, dict) else None
        if type(value) is int and value >= 1:
            return value
        if isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,17}", value):
            return int(value)
        raise AirflowFailException("Fineract returned an invalid history version")

    def effective_date(self):
        value = self.request("GET", "/businessdate/BUSINESS_DATE").get("date")
        try:
            return date(*value) if isinstance(value, list) else date.fromisoformat(value)
        except (TypeError, ValueError):
            raise AirflowFailException("Fineract returned an invalid business date") from None

    def start(self, business_date):
        if self.advances_date and self.effective_date() + timedelta(days=1) != date.fromisoformat(business_date):
            raise AirflowFailException("Fineract business date is outside the requested increment")
        listing = self.request("GET", self.path + "/runhistory",
                               params={"orderBy": "version", "sortOrder": "DESC", "limit": 1})
        rows = listing.get("pageItems")
        if not isinstance(rows, list) or len(rows) > 1:
            raise AirflowFailException("Fineract returned an invalid history listing")
        current = self.request("GET", self.path)
        if current.get("currentlyRunning") is not False:
            raise AirflowFailException("The Fineract job is already running or its state is unknown")
        before = self.version(rows[0]) if rows else 0
        last = current.get("lastRunHistory")
        if (self.version(last) if last else 0) != before:
            raise AirflowFailException("Fineract history changed before submission")
        try:
            self.request("POST", self.path, params={"command": "executeJob"}, payload={"jobParameters": []},
                         expected=(200, 202), read_json=False)
        except AirflowFailException:
            raise AirflowFailException(
                f"Fineract submission is unconfirmed. Reconcile history after version {before} before retrying."
            ) from None
        return {"version": before + 1, "bizDate": business_date}

    def finished(self, submitted):
        current = self.request("GET", self.path)
        running = current.get("currentlyRunning")
        history = current.get("lastRunHistory")
        if type(running) is not bool:
            raise AirflowFailException("Fineract returned an unknown job state")
        if not history:
            return False
        version = self.version(history)
        if version > submitted["version"]:
            raise AirflowFailException("Fineract history contains a newer or concurrent run")
        if running or version < submitted["version"] or not history.get("jobRunEndTime"):
            return False
        if str(history.get("status", "")).lower() not in {"success", "completed"}:
            raise AirflowFailException("The Fineract job did not succeed")
        if self.advances_date and self.effective_date().isoformat() != submitted["bizDate"]:
            raise AirflowFailException("The Fineract day-end job did not reach the requested business date")
        return True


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
    protocol = environ.get("LAB_DFBM_PROTOCOL" if step == DFBM_STEP else "LAB_FINERACT_PROTOCOL", "operations")
    if step == DFBM_STEP and protocol == "snapshot":
        return start_date_change(Runner(step), operation, business_date)
    if step != DFBM_STEP and protocol == "jobs":
        return FineractJobs(step).start(business_date)
    if protocol != "operations":
        raise AirflowFailException("The selected service protocol is unknown")
    runner = Runner(step)
    runner.start(operation, {"step": step, "business_date": business_date})
    return operation


def step_finished(step, upstream_task, ti):
    operation = ti.xcom_pull(task_ids=upstream_task)
    if not operation:
        raise AirflowFailException("Start task did not provide an operation ID")
    if step != DFBM_STEP and isinstance(operation, dict):
        return FineractJobs(step).finished(operation)
    runner = Runner(step)
    if step == DFBM_STEP and isinstance(operation, dict):
        version, biz_date = date_snapshot(runner)
        if version < operation["version"]:
            return False
        if version == operation["version"] and biz_date == operation["bizDate"]:
            return True
        raise AirflowFailException("Effective business-date snapshot does not match the submitted version and date")
    receipt = runner.status(operation)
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
