"""Render local-fixture Airflow scenarios in the isolated GKE UAT namespace."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

from render_job import AIRFLOW_IMAGE

NAMESPACE = "studio-release-lab-uat"
SCENARIOS = ("success", "failed", "reconciled", "retry")
LABELS = {"studio-release-lab-scenario": "isolated"}


def resources(receipt):
    if receipt["stage"] != "uat" or receipt["studio_run_status"] != "completed":
        raise ValueError("Use a completed UAT runtime receipt")
    pinned = receipt["expected_release"]
    commit = pinned["commit"]
    if not re.fullmatch(r"[a-f0-9]{40}", commit):
        raise ValueError("Expected a full candidate commit")
    source = subprocess.check_output(["git", "show", f"{commit}:airflow/dags/native_fineract_batch_v1.py"])
    source_digest = sha256(source).hexdigest()
    if source_digest != pinned["source_sha256"]:
        raise ValueError("DAG differs from the UAT runtime receipt")

    root = Path(__file__).resolve().parents[1]
    files = {
        "dag.py": source.decode(),
        "run_airflow.py": (root / "tests/run_airflow.py").read_text(),
        "mock_service.py": (root / "lab/mock_service.py").read_text(),
    }
    harness = sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()[:10]
    bundle = f"uat-airflow-cases-{commit[:8]}-{harness}"

    def resource(api, kind, name, **fields):
        return {"apiVersion": api, "kind": kind, "metadata": {"name": name, "namespace": NAMESPACE}, **fields}

    yield resource("networking.k8s.io/v1", "NetworkPolicy", "uat-airflow-cases-isolated", spec={
        "podSelector": {"matchLabels": LABELS}, "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": [],
    })
    yield resource("v1", "ConfigMap", bundle, immutable=True, data=files)
    for case in SCENARIOS:
        yield resource("batch/v1", "Job", f"{bundle}-{case}", spec={
            "activeDeadlineSeconds": 240,
            "backoffLimit": 0,
            "ttlSecondsAfterFinished": 86400,
            "template": {"metadata": {"labels": LABELS}, "spec": {
                "automountServiceAccountToken": False,
                "enableServiceLinks": False,
                "restartPolicy": "Never",
                "securityContext": {"runAsNonRoot": True, "runAsUser": 50000,
                                    "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [{
                    "name": "airflow", "image": AIRFLOW_IMAGE,
                    "command": ["python", "-B", "/fixture/tests/run_airflow.py", case],
                    "env": [
                        {"name": "AIRFLOW_HOME", "value": "/tmp/airflow"},
                        {"name": "AIRFLOW__CORE__LOAD_EXAMPLES", "value": "False"},
                        {"name": "LAB_COMMIT", "value": commit},
                        {"name": "LAB_TARGET", "value": "uat"},
                        {"name": "LAB_DAG_SHA256", "value": source_digest},
                    ],
                    "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                        "capabilities": {"drop": ["ALL"]}},
                    "resources": {"requests": {"cpu": "500m", "memory": "1Gi"},
                                  "limits": {"cpu": "500m", "memory": "1Gi"}},
                    "volumeMounts": [
                        {"name": "fixture", "mountPath": "/fixture", "readOnly": True},
                        {"name": "tmp", "mountPath": "/tmp"},
                    ],
                }],
                "volumes": [
                    {"name": "fixture", "configMap": {"name": bundle, "items": [
                        {"key": "dag.py", "path": "airflow/dags/native_fineract_batch_v1.py"},
                        {"key": "run_airflow.py", "path": "tests/run_airflow.py"},
                        {"key": "mock_service.py", "path": "lab/mock_service.py"},
                    ]}},
                    {"name": "tmp", "emptyDir": {"sizeLimit": "256Mi"}},
                ],
            }},
        })


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("uat_runtime_receipt", type=Path)
    args = cli.parse_args()
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": list(resources(
        json.loads(args.uat_runtime_receipt.read_text())
    ))}))
