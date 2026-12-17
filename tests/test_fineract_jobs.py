from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from os import environ
from threading import Thread
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from airflow.exceptions import AirflowFailException

from test_business_date_snapshot import DAG, DATE

API = "/fineract-provider/api/v1"
JOBS = {"BDT_INC1", "LA_ECOB", "LA_UNPA", "ACC_RBAL", "JRNL_AGG"}


class FineractHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, data):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authorized(self):
        return (self.headers.get("Fineract-Platform-TenantId") == "fixture"
                and self.headers.get("Authorization") == "Basic Zml4dHVyZQ==")

    def route(self):
        parsed = urlsplit(self.path)
        return parsed.path.removeprefix(API), parse_qs(parsed.query)

    def do_GET(self):
        if not self.authorized():
            return self.reply(401, {})
        path, query = self.route()
        if path == "/businessdate/BUSINESS_DATE":
            return self.reply(200, {"date": self.server.business_date})
        parts = path.split("/")
        if len(parts) not in (4, 5) or parts[:3] != ["", "jobs", "short-name"] or parts[3] not in JOBS:
            return self.reply(404, {})
        history = self.server.history.get(parts[3])
        if parts[4:] == ["runhistory"]:
            if query != {"orderBy": ["version"], "sortOrder": ["DESC"], "limit": ["1"]}:
                return self.reply(400, {})
            return self.reply(200, {"pageItems": [history] if history else []})
        if parts[4:]:
            return self.reply(404, {})
        return self.reply(200, {"currentlyRunning": self.server.running, "lastRunHistory": history})

    def do_POST(self):
        path, query = self.route()
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if path == "/authentication":
            if (self.headers.get("Fineract-Platform-TenantId") == "fixture"
                    and payload == {"username": "fixture", "password": "test-password"}):
                return self.reply(200, {"base64EncodedAuthenticationKey": "Zml4dHVyZQ=="})
            return self.reply(401, {})
        if not self.authorized():
            return self.reply(401, {})
        job = path.removeprefix("/jobs/short-name/")
        if job not in JOBS or query != {"command": ["executeJob"]} or payload != {"jobParameters": []}:
            return self.reply(400, {})
        self.server.posted[job.lower()] += 1
        version = self.server.history.get(job, {}).get("version", 0)
        self.server.history[job] = {"version": version + 1, "status": "success", "jobRunEndTime": "finished"}
        if job == "BDT_INC1":
            self.server.business_date = [2026, 1, 2]
        if self.server.drop_response:
            self.close_connection = True
            return
        return self.reply(202, {})


@contextmanager
def fixture():
    with ThreadingHTTPServer(("127.0.0.1", 0), FineractHandler) as server:
        server.business_date = [2026, 1, 1]
        server.history = {}
        server.posted = Counter()
        server.running = False
        server.drop_response = False
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with patch.dict(environ, {
                "LAB_FINERACT_PROTOCOL": "jobs",
                "LAB_FINERACT_URL": f"http://127.0.0.1:{server.server_port}",
                "LAB_FINERACT_TENANT": "fixture",
                "LAB_FINERACT_USERNAME": "fixture",
                "LAB_FINERACT_PASSWORD": "test-password",
            }):
                yield server
        finally:
            server.shutdown()
            worker.join()


class FineractJobTests(unittest.TestCase):
    def test_day_end_waits_for_exact_version_and_date(self):
        with fixture() as server:
            client = DAG["FineractJobs"]("bdt_inc1")
            submitted = client.start(DATE)
            self.assertEqual(submitted, {"version": 1, "bizDate": DATE})
            self.assertTrue(client.finished(submitted))
            server.business_date = [2026, 1, 1]
            with self.assertRaisesRegex(AirflowFailException, "requested business date"):
                client.finished(submitted)
            server.history["BDT_INC1"]["version"] = 2
            with self.assertRaisesRegex(AirflowFailException, "concurrent run"):
                client.finished(submitted)
            self.assertEqual(server.posted["bdt_inc1"], 1)

    def test_running_job_is_not_submitted(self):
        with fixture() as server:
            server.running = True
            with self.assertRaisesRegex(AirflowFailException, "already running"):
                DAG["FineractJobs"]("la_unpa").start(DATE)
            self.assertFalse(server.posted)

    def test_lost_response_does_not_repeat_actual_day_end(self):
        with fixture() as server:
            server.drop_response = True
            client = DAG["FineractJobs"]("bdt_inc1")
            with self.assertRaisesRegex(AirflowFailException, "Reconcile history"):
                client.start(DATE)
            with self.assertRaisesRegex(AirflowFailException, "outside the requested increment"):
                client.start(DATE)
            self.assertEqual(server.posted["bdt_inc1"], 1)
