"""Single-job Apache Fineract contract probe using an isolated Airflow connection."""

from datetime import date, datetime, timedelta, timezone
import json
from time import monotonic, sleep
from urllib.request import HTTPRedirectHandler, Request, build_opener

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator

DAG_ID = "native.fineract_job_proof"
CONNECTION_ID = "fineract_upstream_day_end_proof"
HOST = "fineract-proof.studio-wefi-fineract-proof.svc.cluster.local"
JOB = "/jobs/short-name/BDT_INC1"


class RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def run_day_end(**context):
    dag_run = context["dag_run"]
    expected = date.fromisoformat(dag_run.conf["business_date"])
    connection = BaseHook.get_connection(CONNECTION_ID)
    if (connection.host, connection.port) != (HOST, 8080):
        raise ValueError("Fineract connection is outside the isolated proof service")
    base = f"http://{HOST}:8080/fineract-provider/api/v1"
    headers = {"Fineract-Platform-TenantId": "default", "Content-Type": "application/json"}
    opener = build_opener(RejectRedirects())

    def call(method, route, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        request = Request(base + route, method=method, data=data, headers=headers)
        with opener.open(request, timeout=12) as response:
            body = response.read()
            return response.status, json.loads(body) if body else None

    _, authenticated = call("POST", "/authentication", {"username": connection.login, "password": connection.password})
    headers["Authorization"] = "Basic " + authenticated["base64EncodedAuthenticationKey"]

    def business_date():
        _, value = call("GET", "/businessdate/BUSINESS_DATE")
        raw = value["date"]
        return date(*raw) if isinstance(raw, list) else date.fromisoformat(raw)

    def job_history():
        _, job = call("GET", JOB)
        _, history = call("GET", JOB + "/runhistory?orderBy=version&sortOrder=DESC&limit=1")
        return job, history

    before = business_date()
    baseline, history = job_history()
    if expected != before + timedelta(days=1) or baseline["currentlyRunning"] or baseline["active"]:
        raise ValueError("The Fineract business date or scheduling state is outside the pinned proof window")
    old_count = history["totalFilteredRecords"]
    old_version = history["pageItems"][0]["version"] if old_count else 0
    try:
        status, _ = call("POST", JOB + "?command=executeJob", {})
    except OSError:
        raise RuntimeError("Fineract response unavailable. Reconcile history before any replay.") from None
    if status not in (200, 202):
        raise RuntimeError("Fineract did not accept the single manual trigger")
    deadline = monotonic() + 90
    while monotonic() < deadline:
        details, history = job_history()
        if history["totalFilteredRecords"] > old_count + 1:
            raise RuntimeError("Fineract history contains a concurrent or duplicate run")
        if history["totalFilteredRecords"] == old_count + 1 and not details["currentlyRunning"]:
            latest = history["pageItems"][0]
            if latest.get("jobRunEndTime"):
                result = business_date()
                if latest["version"] != old_version + 1 or str(latest["status"]).lower() != "success" or result != expected:
                    raise RuntimeError("Fineract terminal receipt did not match the requested business date")
                proof = {
                    "dag_run_id": dag_run.run_id, "batch_key": dag_run.conf["batch_key"],
                    "before": before.isoformat(), "after": result.isoformat(),
                    "before_version": old_version, "after_version": latest["version"],
                    "status": latest["status"],
                }
                print(json.dumps(proof, sort_keys=True))
                return proof
        sleep(2)
    raise TimeoutError("Fineract did not reach a terminal state. Reconcile without retrying the POST.")


with DAG(
    DAG_ID,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["release-lab", "fineract", "isolated-proof"],
):
    PythonOperator(task_id="advance_business_date", python_callable=run_day_end, pool="native_release_lab", retries=0)
