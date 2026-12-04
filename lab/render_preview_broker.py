"""Render the scoped Kubernetes broker for Studio DAG graph previews."""

import argparse
import hashlib
from ipaddress import ip_address
import json
from pathlib import Path

from render_kubernetes import PYTHON_IMAGE

NAMESPACE = "studio-native-dag-preview"
BROKER = "dag-preview-broker"
LABELS = {"studio-parser": "broker"}


def resource(api, kind, name, namespaced=True, **fields):
    metadata = {"name": name}
    if namespaced:
        metadata["namespace"] = NAMESPACE
    return dict(apiVersion=api, kind=kind, metadata=metadata, **fields)


def objects(api_ips, control_namespace):
    yield resource("v1", "Namespace", NAMESPACE, False)
    yield resource("v1", "ServiceAccount", BROKER)
    yield resource("v1", "ServiceAccount", "dag-preview-worker", automountServiceAccountToken=False)
    rules = [
        {"apiGroups": ["batch"], "resources": ["jobs"], "verbs": ["create", "get"]},
        {"apiGroups": [""], "resources": ["pods"], "verbs": ["list"]},
        {"apiGroups": [""], "resources": ["pods/log"], "verbs": ["get"]},
    ]
    yield resource("rbac.authorization.k8s.io/v1", "Role", BROKER, rules=rules)
    yield resource("rbac.authorization.k8s.io/v1", "RoleBinding", BROKER,
                   subjects=[{"kind": "ServiceAccount", "name": BROKER}],
                   roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": BROKER})
    yield resource("v1", "ResourceQuota", "preview-job-limit", spec={"hard": {"count/jobs.batch": "6"}})
    yield resource("v1", "ConfigMap", "dag-preview-code",
                   data={name: Path(__file__).with_name(name).read_text() for name in ("parse_dag.py", "run_draft.py", "studio_trial_inputs.py")})
    yield resource("v1", "ConfigMap", BROKER, data={
        name: Path(__file__).with_name(name).read_text() for name in ("preview_broker.py", "render_job.py")
    })
    yield resource("networking.k8s.io/v1", "NetworkPolicy", "deny-network-by-default", spec={
        "podSelector": {}, "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": [],
    })
    yield resource("networking.k8s.io/v1", "NetworkPolicy", "allow-only-studio-and-kube-api", spec={
        "podSelector": {"matchLabels": LABELS}, "policyTypes": ["Ingress", "Egress"],
        "ingress": [{
            "from": [{
                "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": control_namespace}},
                "podSelector": {"matchLabels": {"app.kubernetes.io/name": "studio-api"}},
            }],
            "ports": [{"protocol": "TCP", "port": 8080}],
        }],
        "egress": [
            {"to": [{"ipBlock": {"cidr": f"{address}/32"}} for address in api_ips],
             "ports": [{"protocol": "TCP", "port": 443}]},
        ],
    })
    yield resource("apps/v1", "Deployment", BROKER, spec={
        "replicas": 1,
        "selector": {"matchLabels": LABELS},
        "template": {"metadata": {"labels": LABELS, "annotations": {
            "studio-parser-broker-code": hashlib.sha256(Path(__file__).with_name("preview_broker.py").read_bytes()).hexdigest(),
        }}, "spec": {
            "serviceAccountName": BROKER,
            "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [{
                "name": "broker", "image": PYTHON_IMAGE, "command": ["python", "-B", "/broker/preview_broker.py"],
                "ports": [{"containerPort": 8080}],
                "env": [{"name": "BROKER_TOKEN", "valueFrom": {"secretKeyRef": {"name": "dag-preview-auth", "key": "token"}}}],
                "readinessProbe": {"httpGet": {"path": "/health", "port": 8080}},
                "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "250m", "memory": "256Mi"}},
                "volumeMounts": [{"name": "broker-code", "mountPath": "/broker", "readOnly": True}],
            }],
            "volumes": [{"name": "broker-code", "configMap": {"name": BROKER}}],
        }},
    })
    yield resource("v1", "Service", BROKER, spec={"selector": LABELS, "ports": [{"port": 8080}]})


def admission():
    fields = "object.spec.template.spec"
    policy = "limit-studio-dag-preview-jobs"
    yield resource("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicy", policy, False, spec={
        "failurePolicy": "Fail",
        "matchConstraints": {"resourceRules": [
            {"apiGroups": ["batch"], "apiVersions": ["v1"], "operations": ["CREATE", "UPDATE"], "resources": ["jobs"]},
        ]},
        "validations": [
            {"expression": f"{fields}.serviceAccountName == 'dag-preview-worker' && {fields}.automountServiceAccountToken == false",
             "message": "DAG parser jobs cannot use a Kubernetes credential"},
            {"expression": "object.spec.template.metadata.labels['studio-parser'] == 'job'",
             "message": "DAG parser jobs must use the isolated labels"},
            {"expression": f"{fields}.volumes.all(v, (v.name == 'tmp' && has(v.emptyDir)) || (v.name == 'parser-code' && has(v.configMap) && v.configMap.name == 'dag-preview-code'))",
             "message": "Only the parser code and temporary workspace may be mounted"},
            {"expression": f"{fields}.containers.size() == 1 && {fields}.containers.all(c, !has(c.envFrom) && c.env.all(e, !has(e.valueFrom))) && !has({fields}.initContainers)",
             "message": "Parser jobs cannot load Secret-backed environment variables or use init containers"},
        ],
    })
    yield resource("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicyBinding", policy, False, spec={
        "policyName": policy, "validationActions": ["Deny"], "matchResources": {
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": NAMESPACE}},
        },
    })


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--api-ip", action="append", type=ip_address, required=True)
    cli.add_argument("--control-namespace", required=True)
    args = cli.parse_args()
    items = list(objects(args.api_ip, args.control_namespace))
    items[0]["metadata"]["labels"] = {"pod-security.kubernetes.io/enforce": "restricted"}
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items[:1] + list(admission()) + items[1:]}))
