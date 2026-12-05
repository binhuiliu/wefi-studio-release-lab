"""Submit bounded, credential-free Airflow graph jobs for Studio."""

from datetime import date
import hashlib
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID

from render_job import AIRFLOW_IMAGE

NAME = re.compile(r"dag-preview-[0-9a-f]{32}")
TRIAL = re.compile(r"dag-trial-[0-9a-f]{32}")
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
PROJECT = re.compile(r"[1-9][0-9]{0,18}")
DAG_ID = re.compile(r"native\.[A-Za-z0-9_.-]{1,200}")
INPUT_ALIAS = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,127}")
TOKEN_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")
MAX_SOURCE = 64 * 1024
MAX_REPLY = 1024 * 1024
TRIAL_LOG_BYTES = 64 * 1024

# The untrusted source is data passed to this fixed launcher. The source never
# executes in the broker, which is the only process that holds a K8s token.
LAUNCH = """
import os
from pathlib import Path
import runpy
import sys

source = Path("/tmp/preview.py")
source.write_text(os.environ.pop("DAG_PREVIEW_SOURCE"), encoding="utf-8")
digest = os.environ.pop("DAG_PREVIEW_SHA256")
sys.argv = ["/input/parse_dag.py", str(source), "--commit", "draft", "--source-sha256", digest]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


class KubernetesError(Exception):
    def __init__(self, status):
        self.status = status


def kube(path, payload=None):
    base = "https://" + os.environ["KUBERNETES_SERVICE_HOST"]
    token = (TOKEN_DIR / "token").read_text().strip()
    context = ssl.create_default_context(cafile=str(TOKEN_DIR / "ca.crt"))
    request = Request(base + path, data=json.dumps(payload).encode() if payload is not None else None,
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    try:
        with urlopen(request, context=context, timeout=7) as response:
            data = response.read(MAX_REPLY + 1)
            if len(data) > MAX_REPLY:
                raise KubernetesError(502)
            return data
    except HTTPError as error:
        raise KubernetesError(error.code) from None
    except (URLError, TimeoutError):
        raise KubernetesError(503) from None


def job_spec(name, project, dag, source):
    digest = hashlib.sha256(source.encode()).hexdigest()
    owner = {"studio-parser": "job", "studio-parser-project": project, "studio-parser-id": name}
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "labels": owner,
                     "annotations": {"studio-parser-dag": dag, "studio-parser-sha256": digest}},
        "spec": {
            "activeDeadlineSeconds": 120, "backoffLimit": 0, "ttlSecondsAfterFinished": 300,
            "template": {"metadata": {"labels": owner}, "spec": {
                "automountServiceAccountToken": False, "enableServiceLinks": False,
                "serviceAccountName": "dag-preview-worker", "restartPolicy": "Never",
                "securityContext": {"runAsNonRoot": True, "runAsUser": 50000,
                                    "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [{
                    "name": "parser", "image": AIRFLOW_IMAGE, "command": ["python", "-B", "-c", LAUNCH],
                    "env": [
                        {"name": "AIRFLOW_HOME", "value": "/tmp/airflow"},
                        {"name": "AIRFLOW__CORE__LOAD_EXAMPLES", "value": "False"},
                        {"name": "DAG_PREVIEW_SOURCE", "value": source},
                        {"name": "DAG_PREVIEW_SHA256", "value": digest},
                    ],
                    "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                        "capabilities": {"drop": ["ALL"]}},
                    "resources": {"requests": {"cpu": "500m", "memory": "1Gi"},
                                  "limits": {"cpu": "500m", "memory": "1Gi"}},
                    "volumeMounts": [{"name": "parser-code", "mountPath": "/input", "readOnly": True},
                                     {"name": "tmp", "mountPath": "/tmp"}],
                }],
                "volumes": [{"name": "parser-code", "configMap": {"name": "dag-preview-code"}},
                            {"name": "tmp", "emptyDir": {"sizeLimit": "128Mi"}}],
            }},
        },
    }


def validate_trial_inputs(inputs):
    if not isinstance(inputs, dict) or set(inputs) - {"revision", "postgres", "services"}:
        raise ValueError
    UUID(inputs["revision"])
    postgres = inputs["postgres"]
    services = inputs.get("services", {})
    if (not isinstance(postgres, dict) or not isinstance(services, dict)
            or not 1 <= len(postgres) + len(services) <= 4
            or not all(INPUT_ALIAS.fullmatch(alias) for alias in (*postgres, *services))
            or not all(isinstance(rows, list) for rows in postgres.values())
            or not all(isinstance(sample, dict) for sample in services.values())
            or len(json.dumps(inputs, ensure_ascii=False, allow_nan=False).encode()) > 32768):
        raise ValueError


def trial_spec(name, project, environment, dag, source, business_date, inputs=None, actor=None):
    job = job_spec(name, project, dag, source)
    job["metadata"]["labels"]["studio-trial-environment"] = environment
    job["metadata"]["annotations"]["studio-trial-date"] = business_date
    job["spec"].update(activeDeadlineSeconds=300, ttlSecondsAfterFinished=900)
    container, = job["spec"]["template"]["spec"]["containers"]
    container["command"] = ["python", "-B", "/input/run_draft.py"]
    container["env"].extend([
        {"name": "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "value": "sqlite:////tmp/airflow.db"},
        {"name": "AIRFLOW__CORE__EXECUTOR", "value": "SequentialExecutor"},
        {"name": "DAG_TRIAL_DAG", "value": dag},
        {"name": "DAG_TRIAL_DATE", "value": business_date},
    ])
    if actor is not None:
        job["metadata"]["annotations"]["studio-trial-actor"] = actor
    if inputs is not None:
        encoded = json.dumps(inputs, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        aliases = json.dumps(sorted(set(inputs["postgres"]) | set(inputs.get("services", {}))))
        job["metadata"]["annotations"].update({
            "studio-trial-configuration": inputs["revision"],
            "studio-trial-inputs": aliases,
        })
        container["env"].append({"name": "STUDIO_TRIAL_INPUT_VALUES", "value": encoded})
    return job


def trial_result(log, metadata, job_failed):
    annotations = metadata["annotations"]
    result = {
        "state": "failed",
        "dag_id": annotations["studio-parser-dag"],
        "source_sha256": annotations["studio-parser-sha256"],
        "business_date": annotations["studio-trial-date"],
        "configuration_revision": annotations.get("studio-trial-configuration"),
        "input_aliases": json.loads(annotations.get("studio-trial-inputs", "[]")),
        "tasks": [],
        "log": log.decode("utf-8", errors="replace"),
    }
    if job_failed:
        return result
    try:
        summary = json.loads(log.rstrip().rsplit(b"\n", 1)[-1])
        if (summary["state"] not in {"succeeded", "failed"} or any(
            summary[key] != result[key] for key in ("dag_id", "source_sha256", "business_date")
        )):
            raise ValueError
        result.update({key: summary[key] for key in ("state", "run_id", "tasks", "tasks_truncated")})
    except (KeyError, TypeError, ValueError, UnicodeDecodeError):
        pass
    return result


def result_from_log(log, dag, digest):
    try:
        values = json.loads(log.rstrip().rsplit(b"\n", 1)[-1])
        if values["source_sha256"] != digest or set(values["graphs"]) != {dag}:
            raise ValueError
        graph = values["graphs"][dag]
        if len(graph["tasks"]) > 2000 or len(graph["edges"]) > 10000:
            raise ValueError
        return {"state": "succeeded", "dag_id": dag, "source_sha256": digest, "graph": graph}
    except (KeyError, TypeError, ValueError, UnicodeDecodeError):
        return {"state": "failed", "detail": "Airflow did not produce a graph for the selected DAG"}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def role(self):
        if not secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + os.environ["BROKER_TOKEN"]):
            self.reply(HTTPStatus.UNAUTHORIZED, {"detail": "Preview identity denied"})
            return None
        project = self.headers.get("X-Studio-Project", "")
        if not PROJECT.fullmatch(project):
            self.reply(HTTPStatus.BAD_REQUEST, {"detail": "Invalid project"})
            return None
        return project

    def do_POST(self):
        project = self.role()
        if project is None:
            return
        trial = self.path == "/trials"
        if self.path != "/jobs" and not trial:
            self.reply(404, {"detail": "Preview endpoint not found"})
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8 * MAX_SOURCE:
                raise ValueError
            body = json.loads(self.rfile.read(size))
            dag, source = body["dag_id"], body["source"]
            if not DAG_ID.fullmatch(dag) or not 0 < len(source.encode()) <= MAX_SOURCE:
                raise ValueError
            if trial:
                environment = self.headers.get("X-Studio-Trial-Environment", "")
                business_date, identity = body["business_date"], body["identity"]
                inputs = body.get("inputs")
                actor = self.headers.get("X-Studio-Trial-Actor")
                if (actor is not None and not PROJECT.fullmatch(actor)) or (inputs is not None and actor is None):
                    raise ValueError
                if inputs is not None:
                    validate_trial_inputs(inputs)

                if (not PROJECT.fullmatch(environment) or not REQUEST_ID.fullmatch(identity)
                        or date.fromisoformat(business_date).isoformat() != business_date):
                    raise ValueError
        except (ValueError, KeyError, TypeError, AttributeError):
            self.reply(400, {"detail": "Invalid native DAG source"})
            return
        if trial:
            scope = hashlib.sha256(f"{project}/{environment}/{identity}".encode()).hexdigest()
            name = "dag-trial-" + scope[:32]
            job = trial_spec(name, project, environment, dag, source, business_date, inputs, actor)
        else:
            name = "dag-preview-" + secrets.token_hex(16)
            job = job_spec(name, project, dag, source)
        try:
            kube(self.server.jobs_path, job)
        except KubernetesError as error:
            if not trial or error.status != 409:
                self.reply(503, {"detail": "Airflow draft worker unavailable"})
                return
            try:
                existing = json.loads(kube(f"{self.server.jobs_path}/{name}"))["metadata"]
                expected = job["metadata"]
                if (any(existing["labels"].get(k) != v for k, v in expected["labels"].items()) or
                        any(existing["annotations"].get(k) != v for k, v in expected["annotations"].items())):
                    self.reply(409, {"detail": "Trial identity belongs to a different draft"})
                    return
            except KubernetesError:
                self.reply(503, {"detail": "Airflow draft worker unavailable"})
                return
        self.reply(202, {"job_id": name, "state": "pending"})

    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"status": "ok"})
            return
        project = self.role()
        if project is None:
            return
        trial = self.path.startswith("/trials/")
        name = self.path.removeprefix("/trials/" if trial else "/jobs/")
        if not (TRIAL if trial else NAME).fullmatch(name):
            self.reply(404, {"detail": "Preview job not found"})
            return
        try:
            document = json.loads(kube(f"{self.server.jobs_path}/{name}"))
            metadata = document["metadata"]
            expected_actor = metadata.get("annotations", {}).get("studio-trial-actor")
            if metadata["labels"].get("studio-parser-project") != project or (
                trial and (
                    metadata["labels"].get("studio-trial-environment") != self.headers.get("X-Studio-Trial-Environment", "")
                    or expected_actor is not None and expected_actor != self.headers.get("X-Studio-Trial-Actor")
                )
            ):
                self.reply(404, {"detail": "Preview job not found"})
                return
            state = document.get("status", {})
            failed = any(c["type"] == "Failed" and c["status"] == "True" for c in state.get("conditions", []))
            if failed and not trial:
                self.reply(200, {"state": "failed", "detail": "Airflow could not parse the DAG"})
                return
            if not state.get("succeeded") and not failed:
                self.reply(200, {"state": "pending"})
                return
            selector = urlencode({"labelSelector": f"job-name={name}"})
            pods = json.loads(kube(f"{self.server.core_path}/pods?{selector}"))["items"]
            phase = "Failed" if failed else "Succeeded"
            pod = next((p["metadata"]["name"] for p in pods if p.get("status", {}).get("phase") == phase), None)
            if not pod and failed:
                self.reply(200, trial_result(b"", metadata, True))
                return
            if pod is None:
                self.reply(200, {"state": "pending"})
                return
            limit = TRIAL_LOG_BYTES if trial else MAX_REPLY
            log = kube(f"{self.server.core_path}/pods/{pod}/log?container=parser&limitBytes={limit}")
            if trial:
                self.reply(200, trial_result(log, metadata, failed))
                return
            annotations = metadata["annotations"]
            self.reply(200, result_from_log(log, annotations["studio-parser-dag"], annotations["studio-parser-sha256"]))
        except KubernetesError as error:
            self.reply(404 if error.status == 404 else 503, {"detail": "Graph preview unavailable"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    namespace = (TOKEN_DIR / "namespace").read_text().strip()
    server.jobs_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"
    server.core_path = f"/api/v1/namespaces/{namespace}"
    os.environ["BROKER_TOKEN"]  # Check deployment configuration before opening the listener.
    server.serve_forever()
