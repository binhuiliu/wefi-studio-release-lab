import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from preview_broker import trial_result, trial_spec


class DraftTrialTests(unittest.TestCase):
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
