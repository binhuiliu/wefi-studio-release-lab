"""Exercise the real Airflow DAG and HTTP mock in a disposable Airflow home."""

from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys
from threading import Thread
from types import ModuleType
from unittest.mock import Mock, patch

from airflow import settings
from airflow.models import DagBag, DagRun
from airflow.utils import db
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

ROOT = Path(__file__).resolve().parents[1]
spec = spec_from_file_location("mock_service", ROOT / "lab/mock_service.py")
mock = module_from_spec(spec)
spec.loader.exec_module(mock)

STEPS = ("bdt_inc1", "dfbm_fbs_biz_date", "la_ecob", "la_unpa", "acc_rbal", "jrnl_agg")
CASES = ("success", "failed", "reconciled", "retry", "snapshot")


def run(case, stack):
    if case not in CASES:
        raise ValueError(f"Expected one of {CASES}")
    token = "local-fixture"
    hosts = {}
    fineract = None
    snapshot = None
    if case == "snapshot":
        from test_business_date_snapshot import fixture as snapshot_service
        from test_fineract_jobs import fixture as fineract_service

        fineract = stack.enter_context(fineract_service())
        snapshot = stack.enter_context(snapshot_service(apply_on_post=True))
    else:
        hosts["FINERACT"] = stack.enter_context(mock.server(
            ("127.0.0.1", 0), token, fail_step="la_ecob" if case == "failed" else None,
        ))
        hosts["DFBM"] = stack.enter_context(mock.server(
            ("127.0.0.1", 0), token,
            delayed_reply_step="dfbm_fbs_biz_date" if case == "reconciled" else None,
            drop_receipt_step="dfbm_fbs_biz_date" if case == "retry" else None,
            hide_first_lookup_step="dfbm_fbs_biz_date" if case == "retry" else None,
        ))
    for name, http in hosts.items():
        Thread(target=http.serve_forever, daemon=True).start()
        stack.callback(http.shutdown)
        os.environ[f"LAB_{name}_URL"] = f"http://127.0.0.1:{http.server_port}"
        os.environ[f"LAB_{name}_TOKEN"] = token

    source = ROOT / "airflow/dags/native_fineract_batch_v1.py"
    actual_digest = sha256(source.read_bytes()).hexdigest()
    assert os.environ.get("LAB_DAG_SHA256", actual_digest) == actual_digest
    dagbag = DagBag(dag_folder=str(source), include_examples=False)
    assert not dagbag.import_errors, dagbag.import_errors
    dag = dagbag.dags["native.fineract_batch"]
    runtime = ModuleType("recurvedata.orchestration.release_runtime")
    runtime.read_postgres_release_rows = Mock(return_value={
        "rows": [{"synthetic_marker": "fixture-uat"}], "configuration": {"revision": "fixture-revision"},
    })
    with patch.dict(sys.modules, {runtime.__name__: runtime}):
        result = dag.test(
            execution_date=datetime(2026, 1, 2, tzinfo=timezone.utc),
            run_conf={"business_date": "2026-01-02"},
        )
    runtime.read_postgres_release_rows.assert_called_once_with("ods.release_input", ["synthetic_marker"], limit=2)
    with create_session() as session:
        saved = session.get(DagRun, result.id)
        input_task = saved.get_task_instance("read_release_input", session=session)
        assert input_task.xcom_pull(task_ids="read_release_input", session=session) == {
            "marker": "fixture-uat", "configuration_revision": "fixture-revision",
        }
    expected = DagRunState.FAILED if case in {"failed", "retry"} else DagRunState.SUCCESS
    assert result.state == expected, result.state
    receipt = {"case": case, "dag_id": dag.dag_id, "run_id": result.run_id,
               "initial_state": result.state, "dag_sha256": actual_digest}

    if case == "retry":
        with create_session() as session:
            saved = session.get(DagRun, result.id)
            task = saved.get_task_instance("dfbm_fbs_biz_date.trigger", session=session)
            assert task.state == TaskInstanceState.FAILED
            task.task = dag.get_task(task.task_id)
            task.run(ignore_ti_state=True, session=session)
            assert task.state == TaskInstanceState.SUCCESS
            assert task.run_id == result.run_id
            receipt["manual_retry_task_state"] = task.state
        assert hosts["DFBM"].reads_hidden == 1

    if case == "reconciled":
        assert hosts["DFBM"].delayed_replies == 1

    steps = STEPS[:3] if case == "failed" else STEPS[:2] if case == "retry" else STEPS
    attempts = Counter()
    for host in hosts.values():
        attempts.update(host.post_attempts)
    if snapshot is not None:
        assert fineract is not None
        assert fineract.business_date == [2026, 1, 2]
        assert all(row["version"] == 1 for row in fineract.history.values())
        attempts.update(fineract.posted)
        assert len(snapshot.posted) == 1
        assert snapshot.snapshot["version"] == 9 and snapshot.snapshot["bizDate"] == "2026-01-02"
        attempts["dfbm_fbs_biz_date"] = len(snapshot.posted)
        receipt["effective_date_snapshot"] = {
            key: snapshot.snapshot[key] for key in ("version", "bizDate")
        }
        receipt["fineract_day_end"] = {"date": "2026-01-02", "version": fineract.history["BDT_INC1"]["version"]}
    assert attempts == Counter(steps), attempts
    if snapshot is None:
        assert sum(len(host.operations) for host in hosts.values()) == len(steps)
    dfbm = hosts.get("DFBM")
    receipt.update(post_attempts=dict(attempts), delayed_post_replies=dfbm.delayed_replies if dfbm else 0,
                   hidden_receipt_lookups=dfbm.reads_hidden if dfbm else 0,
                   candidate_commit=os.environ.get("LAB_COMMIT"), target=os.environ.get("LAB_TARGET"))
    print(json.dumps(receipt, sort_keys=True), flush=True)


if __name__ == "__main__":
    db.initdb(load_connections=False)
    try:
        with ExitStack() as stack:
            run(sys.argv[1], stack)
    finally:
        settings.dispose_orm()
