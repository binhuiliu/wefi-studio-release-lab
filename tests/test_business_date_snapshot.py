from contextlib import contextmanager
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from os import environ
from pathlib import Path
from runpy import run_path
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from airflow.exceptions import AirflowFailException

ROOT = Path(__file__).resolve().parents[1]
DAG = run_path(str(ROOT / "airflow/dags/native_fineract_batch_v1.py"))
STEP = "dfbm_fbs_biz_date"
DATE = "2026-01-02"


class DateHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def authorize(self):
        if self.headers.get("Authorization") == "Bearer test-credential":
            return True
        self.send_error(401)
        return False

    def do_GET(self):
        if self.path != "/dates/current":
            self.send_error(404)
        elif self.authorize():
            body = json.dumps(self.server.snapshot).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def do_POST(self):
        if self.path != "/dates/changes":
            self.send_error(404)
        elif self.authorize():
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.server.posted.append(body)
            if self.server.drop_response:
                self.close_connection = True
                return
            if self.server.apply_on_post:
                self.server.snapshot = body["snapshot"]
            self.send_response(204)
            self.end_headers()


@contextmanager
def fixture(*, apply_on_post=False):
    with ThreadingHTTPServer(("127.0.0.1", 0), DateHandler) as server:
        server.snapshot = {"version": 8, "bizDate": "2026-01-01"}
        server.posted = []
        server.drop_response = False
        server.apply_on_post = apply_on_post
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with patch.dict(environ, {
                "LAB_DFBM_PROTOCOL": "snapshot",
                "LAB_DFBM_URL": f"http://127.0.0.1:{server.server_port}",
                "LAB_DFBM_TOKEN": "test-credential",
                "LAB_DFBM_SNAPSHOT_PATH": "/dates/current",
                "LAB_DFBM_CHANGE_PATH": "/dates/changes",
            }):
                yield server
        finally:
            server.shutdown()
            worker.join()


def start():
    task = DAG["start_step"].function
    run = SimpleNamespace(dag_id="native.fineract_batch", run_id="manual__snapshot-fixture")
    with patch.dict(task.__globals__, {"get_current_context": lambda: {"dag_run": run}}):
        return task(STEP, DATE)


def wait(receipt):
    ti = SimpleNamespace(xcom_pull=lambda **_: receipt)
    return DAG["step_finished"](STEP, f"{STEP}.trigger", ti)


class BusinessDateSnapshotTests(unittest.TestCase):
    def test_submitted_version_must_become_effective(self):
        with fixture() as server:
            receipt = start()
            self.assertEqual(receipt, {"version": 9, "bizDate": DATE})
            self.assertEqual(len(server.posted), 1)
            sent = server.posted[0]
            self.assertEqual(set(sent), {"eventId", "snapshot"})
            changed = sent["snapshot"].pop("changedAt")
            self.assertIsNotNone(datetime.fromisoformat(changed).utcoffset())
            self.assertEqual(sent["snapshot"], receipt)
            self.assertFalse(wait(receipt))
            server.snapshot = receipt
            self.assertTrue(wait(receipt))
            with self.assertRaisesRegex(AirflowFailException, "already effective"):
                start()
            self.assertEqual(len(server.posted), 1)

    def test_lost_response_does_not_repeat_post(self):
        with fixture() as server:
            server.drop_response = True
            with self.assertRaisesRegex(AirflowFailException, "Reconcile version 9"):
                start()
            self.assertEqual(len(server.posted), 1)

    def test_different_effective_version_cannot_satisfy_sensor(self):
        with fixture() as server:
            receipt = start()
            server.snapshot = {"version": 10, "bizDate": DATE}
            with self.assertRaisesRegex(AirflowFailException, "does not match"):
                wait(receipt)

    def test_missing_change_path_prevents_post(self):
        with fixture() as server:
            with patch.dict(environ, {"LAB_DFBM_CHANGE_PATH": "//external.invalid/change"}):
                with self.assertRaisesRegex(AirflowFailException, "absolute service path"):
                    start()
            self.assertEqual(len(server.posted), 0)
