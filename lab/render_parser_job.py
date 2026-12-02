"""Render a network-isolated job for parsing a pinned native Airflow DAG."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

from render_job import AIRFLOW_IMAGE


def render(commit, path):
    if not re.fullmatch(r"[a-f0-9]{40}", commit):
        raise ValueError("Expected a full Git commit")
    if not re.fullmatch(r"airflow/dags/[A-Za-z0-9_-]+\.py", path):
        raise ValueError("Expected a native Airflow DAG path under airflow/dags")
    source = subprocess.check_output(["git", "show", f"{commit}:{path}"])
    checksum = hashlib.sha256(source).hexdigest()
    parser = Path(__file__).with_name("parse_dag.py").read_text()
    parser_sha256 = hashlib.sha256(parser.encode()).hexdigest()
    name = f"release-dag-parse-{commit[:10]}-{checksum[:8]}-{parser_sha256[:8]}"
    ns = "studio-release-lab-dev"
    labels = {"studio-release-lab-parser": "isolated"}
    metadata = {"name": name, "namespace": ns}
    return {
        "apiVersion": "v1",
        "kind": "List",
        "items": [
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": "release-dag-parser-deny-network", "namespace": ns},
                "spec": {
                    "podSelector": {"matchLabels": labels},
                    "policyTypes": ["Ingress", "Egress"],
                    "ingress": [],
                    "egress": [],
                },
            },
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": metadata,
                "immutable": True,
                "data": {"dag.py": source.decode("utf-8"), "parse_dag.py": parser},
            },
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": metadata,
                "spec": {
                    "activeDeadlineSeconds": 240,
                    "backoffLimit": 0,
                    "ttlSecondsAfterFinished": 86400,
                    "template": {
                        "metadata": {"labels": labels},
                        "spec": {
                            "automountServiceAccountToken": False,
                            "enableServiceLinks": False,
                            "restartPolicy": "Never",
                            "securityContext": {
                                "runAsNonRoot": True, "runAsUser": 50000,
                                "seccompProfile": {"type": "RuntimeDefault"},
                            },
                            "containers": [{
                                "name": "airflow",
                                "image": AIRFLOW_IMAGE,
                                "command": ["python", "-B", "/input/parse_dag.py", "/input/dag.py",
                                            "--commit", commit, "--source-sha256", checksum],
                                "env": [
                                    {"name": "AIRFLOW_HOME", "value": "/tmp/airflow"},
                                    {"name": "AIRFLOW__CORE__LOAD_EXAMPLES", "value": "False"},
                                ],
                                "securityContext": {
                                    "allowPrivilegeEscalation": False,
                                    "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"]},
                                },
                                "resources": {
                                    "requests": {"cpu": "500m", "memory": "1Gi"},
                                    "limits": {"cpu": "500m", "memory": "1Gi"},
                                },
                                "volumeMounts": [
                                    {"name": "input", "mountPath": "/input", "readOnly": True},
                                    {"name": "tmp", "mountPath": "/tmp"},
                                ],
                            }],
                            "volumes": [
                                {"name": "input", "configMap": {"name": name}},
                                {"name": "tmp", "emptyDir": {"sizeLimit": "128Mi"}},
                            ],
                        },
                    },
                },
            },
        ],
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("commit")
    cli.add_argument("path")
    args = cli.parse_args()
    print(json.dumps(render(args.commit, args.path)))
