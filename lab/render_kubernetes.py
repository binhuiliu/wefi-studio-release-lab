"""Render one environment's in-cluster mock service fixtures."""

import argparse
import json
from pathlib import Path
import re

PYTHON_IMAGE = "python@sha256:b1b81d67b8df73bf6067191790c233ef9e598b863fc1ccf447956138ca466d99"


def resources(environment):
    namespace = f"studio-release-lab-{environment}"
    if len(namespace) > 63 or not re.fullmatch(r"[a-z][a-z0-9-]*[a-z0-9]|[a-z]", environment):
        raise ValueError("Invalid lab environment name")
    source = Path(__file__).with_name("mock_service.py").read_text()
    yield {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "mock-service", "namespace": namespace},
        "data": {"mock_service.py": source},
    }
    for service in ("fineract", "dfbm"):
        name = f"release-lab-{service}"
        meta = {"name": name, "namespace": namespace}
        labels = {"app": name}
        yield {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": meta,
            "spec": {
                "replicas": 1,
                "strategy": {"type": "Recreate"},
                "selector": {"matchLabels": labels},
                "template": {
                    "metadata": {"labels": labels},
                    "spec": {
                        "automountServiceAccountToken": False,
                        "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "seccompProfile": {"type": "RuntimeDefault"}},
                        "containers": [{
                            "name": "mock",
                            "image": PYTHON_IMAGE,
                            "command": ["python", "-B", "/app/mock_service.py"],
                            "ports": [{"name": "http", "containerPort": 8080}],
                            "env": [{"name": "LAB_TOKEN", "valueFrom": {"secretKeyRef": {"name": name, "key": "token"}}}],
                            "readinessProbe": {"tcpSocket": {"port": "http"}},
                            "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                            "resources": {
                                "requests": {"cpu": "100m", "memory": "128Mi"},
                                "limits": {"cpu": "250m", "memory": "256Mi"},
                            },
                            "volumeMounts": [{"name": "code", "mountPath": "/app", "readOnly": True}],
                        }],
                        "volumes": [{"name": "code", "configMap": {"name": "mock-service"}}],
                    },
                },
            },
        }
        yield {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": meta,
            "spec": {"selector": labels, "ports": [{"port": 8080, "targetPort": "http"}]},
        }
        yield {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": meta,
            "spec": {
                "podSelector": {"matchLabels": labels},
                "policyTypes": ["Ingress", "Egress"],
                "ingress": [{
                    "from": [{"podSelector": {"matchLabels": {"studio-release-lab-worker": environment}}}],
                    "ports": [{"protocol": "TCP", "port": 8080}],
                }],
                "egress": [],
            },
        }
    if environment in {"dev", "sit", "uat", "prod"}:
        probe_labels = {"app.kubernetes.io/name": "studio-execution", "app.kubernetes.io/instance": namespace}
        policy_name = "dev-trial-fineract-read"
        if environment != "dev":
            policy_name = "release-lab-fineract-preflight"
            probe_labels["statefulset.kubernetes.io/pod-name"] = "studio-execution-0"
        yield {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": policy_name, "namespace": namespace},
            "spec": {
                "podSelector": {"matchLabels": {"app": "release-lab-fineract"}},
                "policyTypes": ["Ingress"],
                "ingress": [{
                    "from": [{"podSelector": {"matchLabels": probe_labels}}],
                    "ports": [{"protocol": "TCP", "port": 8080}],
                }],
            },
        }


if __name__ == "__main__":
    arguments = argparse.ArgumentParser()
    arguments.add_argument("environment", help="Lab environment name such as dev, sit, uat, or prod")
    args = arguments.parse_args()
    try:
        items = list(resources(args.environment))
    except ValueError as error:
        arguments.error(str(error))
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}, indent=2))
