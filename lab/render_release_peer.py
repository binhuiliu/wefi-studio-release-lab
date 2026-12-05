"""Render the two internal HTTPS endpoints used for signed Git delivery."""

import argparse
import json

SERVICE = "studio-release-peer"
PORT = 8443
PEERS = {
    "studio-qa-control": ("studio-release-lab-target", "automatic-acceptance-receipt"),
    "studio-release-lab-target": ("studio-qa-control", "incoming-git"),
}


def resources(namespace, image):
    peer, endpoint = PEERS[namespace]
    meta = {"name": SERVICE, "namespace": namespace}
    selector = {"app": SERVICE}
    config = f"""
pid /tmp/nginx.pid;
error_log stderr warn;
events {{}}
http {{
    access_log off;
    client_body_temp_path /tmp/client;
    proxy_temp_path /tmp/proxy;
    fastcgi_temp_path /tmp/fastcgi;
    uwsgi_temp_path /tmp/uwsgi;
    scgi_temp_path /tmp/scgi;
    server {{
        listen {PORT} ssl;
        ssl_certificate /tls/tls.crt;
        ssl_certificate_key /tls/tls.key;
        ssl_protocols TLSv1.2 TLSv1.3;
        client_max_body_size 1m;
        location = /api/orchestration/release-flow/{endpoint} {{
            limit_except POST {{ deny all; }}
            proxy_pass http://studio-api.{namespace}.svc.cluster.local:23123;
            proxy_connect_timeout 3s;
            proxy_read_timeout 10s;
        }}
        location / {{ return 404; }}
    }}
}}
""".strip()
    yield {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": {"nginx.conf": config}}
    yield {
        "apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta,
        "spec": {
            "replicas": 1, "selector": {"matchLabels": selector},
            "template": {
                "metadata": {"labels": selector},
                "spec": {
                    "automountServiceAccountToken": False,
                    "securityContext": {"runAsNonRoot": True, "runAsUser": 101, "seccompProfile": {"type": "RuntimeDefault"}},
                    "containers": [{
                        "name": "nginx", "image": image,
                        "command": ["nginx", "-c", "/etc/release-peer/nginx.conf", "-g", "daemon off;"],
                        "ports": [{"name": "https", "containerPort": PORT}],
                        "readinessProbe": {"tcpSocket": {"port": "https"}},
                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                        "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "150m", "memory": "128Mi"}},
                        "volumeMounts": [
                            {"name": "config", "mountPath": "/etc/release-peer", "readOnly": True},
                            {"name": "tls", "mountPath": "/tls", "readOnly": True},
                            {"name": "temp", "mountPath": "/tmp"},
                        ],
                    }],
                    "volumes": [
                        {"name": "config", "configMap": {"name": SERVICE}},
                        {"name": "tls", "secret": {"secretName": SERVICE}},
                        {"name": "temp", "emptyDir": {"sizeLimit": "8Mi"}},
                    ],
                },
            },
        },
    }
    yield {
        "apiVersion": "v1", "kind": "Service", "metadata": meta,
        "spec": {"selector": selector, "ports": [{"port": PORT, "targetPort": "https"}]},
    }
    yield {
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": meta,
        "spec": {
            "podSelector": {"matchLabels": selector}, "policyTypes": ["Ingress"],
            "ingress": [{
                "from": [{
                    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": peer}},
                    "podSelector": {"matchLabels": {"app.kubernetes.io/name": "studio-api", "app.kubernetes.io/instance": peer}},
                }],
                "ports": [{"port": PORT, "protocol": "TCP"}],
            }],
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("namespace", choices=PEERS)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": list(resources(args.namespace, args.image))}))
