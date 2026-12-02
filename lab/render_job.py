"""Render a one-shot GKE DAG smoke job with no shared Airflow state."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re

AIRFLOW_IMAGE = "apache/airflow@sha256:b16e19f925ae0dcabaa2271b37212891ed68bf74e26c2db61f46dddd7d502937"


def render(preflight, business_date):
    env = preflight["environment"]
    commit = preflight["commit"]
    digest = preflight["manifest_sha256"]
    if env not in {"dev", "uat", "prod"} or not re.fullmatch("[a-f0-9]{40}", commit):
        raise ValueError("Invalid target or commit")
    if not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("Invalid manifest digest")

    namespace = f"studio-release-lab-{env}"
    name = f"airflow-lab-{commit[:8]}"
    environment = [
        {"name": "AIRFLOW_HOME", "value": "/tmp/airflow"},
        {"name": "AIRFLOW__CORE__LOAD_EXAMPLES", "value": "False"},
        {"name": "LAB_TARGET", "value": env},
        {"name": "LAB_EXECUTION_DATE", "value": datetime.now(timezone.utc).isoformat()},
        {"name": "LAB_BUSINESS_DATE", "value": business_date},
        {"name": "LAB_COMMIT", "value": commit},
        {"name": "LAB_MANIFEST_SHA256", "value": digest},
    ]
    for service in ("fineract", "dfbm"):
        service_name = f"release-lab-{service}"
        environment.extend([
            {"name": f"LAB_{service.upper()}_URL", "value": f"http://{service_name}:8080"},
            {"name": f"LAB_{service.upper()}_TOKEN", "valueFrom": {
                "secretKeyRef": {"name": service_name, "key": "token"},
            }},
        ])
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "activeDeadlineSeconds": 720,
            "backoffLimit": 0,
            "ttlSecondsAfterFinished": 86400,
            "template": {
                "metadata": {"labels": {"studio-release-lab-worker": env}},
                "spec": {
                    "automountServiceAccountToken": False,
                    "restartPolicy": "Never",
                    "securityContext": {"runAsNonRoot": True, "runAsUser": 50000, "seccompProfile": {"type": "RuntimeDefault"}},
                    "containers": [{
                        "name": "airflow",
                        "image": AIRFLOW_IMAGE,
                        "command": ["python", "/lab/run_target.py"],
                        "env": environment,
                        "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
                        "resources": {
                            "requests": {"cpu": "500m", "memory": "1Gi"},
                            "limits": {"cpu": "1", "memory": "2Gi"},
                        },
                        "volumeMounts": [{"name": "source", "mountPath": "/lab", "readOnly": True}],
                    }],
                    "volumes": [{"name": "source", "configMap": {
                        "name": name,
                        "items": [
                            {"key": "dag.py", "path": "airflow/dags/native_fineract_batch.py"},
                            {"key": "run_target.py", "path": "run_target.py"},
                        ],
                    }}],
                },
            },
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("preflight", type=Path)
    parser.add_argument("business_date")
    args = parser.parse_args()
    print(json.dumps(render(json.loads(args.preflight.read_bytes()), args.business_date)))
