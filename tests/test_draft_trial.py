import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from preview_broker import trial_result, trial_spec, validate_trial_inputs
from studio_trial_inputs import read_postgres_rows, read_service_response


class DraftTrialTests(unittest.TestCase):
    def test_trial_reads_service_and_postgres_samples(self):
        revision = "00000000-0000-4000-8000-000000000001"
        inputs = {"revision": revision, "postgres": {"source": [{"marker": "fixture-dev"}]},
                  "services": {"fineract_api": {"status": "success"}}}
        validate_trial_inputs(inputs)
        job = trial_spec("dag-trial-" + "c" * 32, "1", "2", "native.fixture",
                         "fixture", "2026-12-04", inputs, "3")
        metadata = job["metadata"]["annotations"]
        self.assertEqual(json.loads(metadata["studio-trial-inputs"]), ["fineract_api", "source"])
        container, = job["spec"]["template"]["spec"]["containers"]
        snapshot, = (item["value"] for item in container["env"] if item["name"] == "STUDIO_TRIAL_INPUT_VALUES")
        with patch.dict("os.environ", {"STUDIO_TRIAL_INPUT_VALUES": snapshot}):
            self.assertEqual(read_service_response("fineract_api"),
                             {"configuration": {"revision": revision}, "response": {"status": "success"}})
            self.assertEqual(read_postgres_rows("source")["rows"], [{"marker": "fixture-dev"}])
            with self.assertRaises(ValueError):
                read_service_response("unapproved")

    def test_broker_validates_both_snapshot_formats(self):
        revision = "00000000-0000-4000-8000-000000000001"
        validate_trial_inputs({"revision": revision, "postgres": {"source": []}})
        validate_trial_inputs({"revision": revision, "postgres": {}, "services": {"svc": {"ready": True}}})
        for invalid in ({}, {"bad/name": {}}, {"svc": []}, {"svc": {"text": "x" * 33000}}):
            with self.subTest(invalid=str(invalid)[:50]), self.assertRaises(ValueError):
                validate_trial_inputs({"revision": revision, "postgres": {}, "services": invalid})

    def test_trial_has_a_separate_database_and_no_service_credentials(self):
        job = trial_spec("dag-trial-" + "a" * 32, "1", "2", "native.fixture", "fixture", "2026-12-04")
        pod = job["spec"]["template"]["spec"]
        container, = pod["containers"]
        env = {entry["name"]: entry["value"] for entry in container["env"]}
        self.assertEqual(job["metadata"]["labels"]["studio-trial-environment"], "2")
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertFalse(pod["enableServiceLinks"])
        self.assertEqual(env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"], "sqlite:////tmp/airflow.db")
        self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
        self.assertEqual({volume["name"] for volume in pod["volumes"]}, {"parser-code", "tmp"})

    def test_result_requires_matching_source_and_receipt(self):
        job = trial_spec("dag-trial-" + "b" * 32, "1", "2", "native.fixture", "fixture", "2026-12-04")
        metadata = job["metadata"]
        receipt = {
            "dag_id": "native.fixture",
            "source_sha256": metadata["annotations"]["studio-parser-sha256"],
            "business_date": "2026-12-04",
            "state": "succeeded",
            "run_id": "manual__trial",
            "tasks": [],
            "tasks_truncated": False,
        }
        log = json.dumps(receipt).encode()
        self.assertEqual(trial_result(log, metadata, False)["state"], "succeeded")
        self.assertEqual(trial_result(log, metadata, True)["state"], "failed")
        receipt["business_date"] = "2026-12-03"
        self.assertEqual(trial_result(json.dumps(receipt).encode(), metadata, False)["state"], "failed")
