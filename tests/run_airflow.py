"""Exercise the real Airflow DAG and HTTP mock in a disposable Airflow home."""

from contextlib import ExitStack
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import sys
from threading import Thread

from airflow import settings
from airflow.models import DagBag
from airflow.utils import db
from airflow.utils.state import DagRunState

ROOT = Path(__file__).resolve().parents[1]
spec = spec_from_file_location("mock_service", ROOT / "lab/mock_service.py")
mock = module_from_spec(spec)
spec.loader.exec_module(mock)

STEPS = ["bdt_inc1", "dfbm_fbs_biz_date", "la_ecob", "la_unpa", "acc_rbal", "jrnl_agg"]


def run(case, stack):
    # The tokens are local test fixtures and are never sent to a real service.
    token = "local-fixture"
    hosts = {
        "FINERACT": stack.enter_context(mock.server(
            ("127.0.0.1", 0), token,
            fail_step="la_ecob" if case == "failed" else None,
        )),
        "DFBM": stack.enter_context(mock.server(
            ("127.0.0.1", 0), token,
            drop_receipt_step="dfbm_fbs_biz_date" if case == "reconciled" else None,
        )),
    }
    completed = []
    for http in hosts.values():
        Thread(target=http.serve_forever, daemon=True).start()
        stack.callback(http.shutdown)
        previous_post = http.RequestHandlerClass

        class TrackedHandler(previous_post):
            def do_POST(self):
                before = len(self.server.started)
                super().do_POST()
                if len(self.server.started) > before:
                    completed.append(self.server.started[-1])

        http.RequestHandlerClass = TrackedHandler
    for name, http in hosts.items():
        os.environ[f"LAB_{name}_URL"] = f"http://127.0.0.1:{http.server_port}"
        os.environ[f"LAB_{name}_TOKEN"] = token
    dagbag = DagBag(
        dag_folder=str(ROOT / "airflow/dags/native_fineract_batch_v1.py"),
        include_examples=False,
    )
    assert not dagbag.import_errors, dagbag.import_errors
    dag = dagbag.dags["native.fineract_batch"]
    result = dag.test(
        execution_date=datetime(2026, 1, 2, tzinfo=timezone.utc),
        run_conf={"business_date": "2026-01-02"},
    )
    expected = DagRunState.FAILED if case == "failed" else DagRunState.SUCCESS
    assert result.state == expected, result.state
    assert completed == (STEPS[:3] if case == "failed" else STEPS), completed
    print(f"PASS {case} {result.run_id} {result.state} {completed}")


if __name__ == "__main__":
    db.initdb()
    try:
        with ExitStack() as stack:
            run(sys.argv[1], stack)
    finally:
        settings.dispose_orm()
