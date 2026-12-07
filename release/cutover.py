"""Publish an approved Tag to the isolated GKE UAT or PROD execution target."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

import yaml

from manifest import canonical, digest
from native_cutover import NATIVE_DAG_CONTROL, READ_CATALOG, candidate_provenance, publication_paths
from studio_target import Studio, prepare
from target_bundle import execution_namespace, receipt_id

CONTEXT = "gke_crested-mercury-472306-u9_us-central1_wefi-autopilot-20261020"
CLUSTER_UID = "dad6c471-ee5f-45ea-93df-4ba90c1dd99f"
PROJECT = 572532503192236032
# Managed resume reads back each incoming workflow's activation before opening admission.
MANAGED_RESUME_TIMEOUT = 200
STAGES = {"uat": "572537019553366016", "prod": "572537034736746496"}
WORKLOADS = ("statefulset/studio-execution", "statefulset/studio-execution-native-worker",
             "deployment/studio-execution-native-webserver")

AIRFLOW_STATE = """
import json, os
from datetime import datetime, timedelta, timezone
from pathlib import Path
for filename in ("STUDIO_AIRFLOW_ENV_FILE", "STUDIO_AIRFLOW_SETTINGS_FILE"):
    values = json.loads(Path(os.environ[filename]).read_text())
    os.environ.update({key: value for key, value in values.items() if key.startswith("AIRFLOW__")})
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import create_session
with create_session() as db:
    active = db.query(DagRun).filter(DagRun.state.in_(("queued", "running"))).count()
    tasks = db.query(TaskInstance).filter(TaskInstance.state.in_(
        ("scheduled", "queued", "running", "up_for_retry", "up_for_reschedule", "deferred",
         "restarting"))).count()
    scheduled = db.query(DagModel.dag_id, DagModel.next_dagrun_create_after).filter(
        DagModel.is_active, ~DagModel.is_paused, DagModel.next_dagrun_create_after.is_not(None)
    ).order_by(DagModel.dag_id).all()
cutoff = datetime.now(timezone.utc) + timedelta(minutes=35)
print(json.dumps({"active_runs": active, "active_tasks": tasks,
                  "scheduled_dags": {name: date.isoformat() for name, date in scheduled},
                  "scheduled_soon": [name for name, date in scheduled if date <= cutoff]}))
"""

AIRFLOW_POOLS = """
import json, os
from pathlib import Path
for filename in ("STUDIO_AIRFLOW_ENV_FILE", "STUDIO_AIRFLOW_SETTINGS_FILE"):
    values = json.loads(Path(os.environ[filename]).read_text())
    os.environ.update({key: value for key, value in values.items() if key.startswith("AIRFLOW__")})
from airflow.models.pool import Pool
from airflow.utils.session import create_session
with create_session() as db:
    rows = db.query(Pool.pool, Pool.slots).filter(Pool.pool.in_(required_pools)).all()
print(json.dumps(dict(rows)))
"""

ALIGN_STUDIO_DAGS = """
import json, os
from pathlib import Path
for filename in ("STUDIO_AIRFLOW_ENV_FILE", "STUDIO_AIRFLOW_SETTINGS_FILE"):
    values = json.loads(Path(os.environ[filename]).read_text())
    os.environ.update({key: value for key, value in values.items() if key.startswith("AIRFLOW__")})
from airflow.models import DagModel, DagRun
from airflow.models.serialized_dag import SerializedDagModel
from airflow.utils.session import create_session
with create_session() as db:
    target = set(incoming) | set(outgoing)
    models = db.query(DagModel).filter(DagModel.dag_id.in_(target)).order_by(DagModel.dag_id).with_for_update().all()
    pending = db.query(DagRun).filter(DagRun.dag_id.in_(target), DagRun.state.in_(("queued", "running"))).count()
    if pending:
        raise RuntimeError("Studio workflow DAGs still have queued or running Airflow runs")
    parsed = {row.dag_id for row in db.query(SerializedDagModel.dag_id).filter(
        SerializedDagModel.dag_id.in_(incoming)
    )}
    if set(incoming) - parsed or target != {row.dag_id for row in models}:
        print(json.dumps({"ready": False}))
    else:
        for row in models:
            if row.dag_id in incoming and (not row.is_active or row.next_dagrun_create_after is not None):
                raise RuntimeError("An incoming Studio DAG is inactive or has an unexpected timed schedule")
            row.is_paused = incoming_pauses.get(row.dag_id, row.dag_id in outgoing)
        db.flush()
        print(json.dumps({"ready": True, "pauses": {
            row.dag_id: row.is_paused for row in models if row.dag_id in incoming
        }}))
"""


STUDIO_DAG_PAUSES = """
import json, os
from pathlib import Path
for filename in ("STUDIO_AIRFLOW_ENV_FILE", "STUDIO_AIRFLOW_SETTINGS_FILE"):
    values = json.loads(Path(os.environ[filename]).read_text())
    os.environ.update({key: value for key, value in values.items() if key.startswith("AIRFLOW__")})
from airflow.models import DagModel, DagRun
from airflow.utils.session import create_session
with create_session() as db:
    rows = db.query(DagModel).filter(DagModel.dag_id.in_(jobs)).order_by(DagModel.dag_id).with_for_update().all()
    if set(jobs) != {row.dag_id for row in rows}:
        raise RuntimeError("A retiring Studio DAG is missing")
    # Scheduler locks these same DagModel rows before creating scheduled runs.
    pending = require_idle and db.query(DagRun.id).filter(
        DagRun.dag_id.in_(jobs), DagRun.state.in_(("queued", "running")),
    ).first() is not None
    if pending:
        result = None
    else:
        if desired is not None:
            for row in rows:
                row.is_paused = desired[row.dag_id]
        result = {row.dag_id: row.is_paused for row in rows}
print(json.dumps(result))
"""


def drain_pending(held):
    return held["pending_dispatches"] or held.get("pending_workflow_runs", 0)


MOUNTED_DIGESTS = """
from hashlib import sha256
import json, sys
from pathlib import Path
catalog = Path('/execution-native-catalog/catalog.json')
dags = Path('/runtime/airflow/dags/native')
files = {path.name: sha256(path.read_bytes()).hexdigest() for path in dags.glob('*.py')}
print(json.dumps({"catalog": sha256(catalog.read_bytes()).hexdigest(), "dags": files}))
"""

MOCK_BINDINGS = """
import json, os
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None

opener = build_opener(NoRedirect())
bindings = {}
for service in ("fineract", "dfbm"):
    endpoint = os.environ.get(f"LAB_{service.upper()}_URL")
    token = os.environ.get(f"LAB_{service.upper()}_TOKEN")
    authorized = False
    expanded = f"http://release-lab-{service}." + os.environ["STUDIO_MOCK_BINDING_NAMESPACE"] + ".svc.cluster.local:8080"
    if endpoint and endpoint.rstrip("/") in {f"http://release-lab-{service}:8080", expanded} and token:
        request = Request(endpoint.rstrip("/") + f"/operations/{uuid4()}", headers={"Authorization": f"Bearer {token}"})
        try:
            with opener.open(request, timeout=5):
                pass
        except HTTPError as error:
            authorized = error.code == 404
        except (URLError, TimeoutError):
            pass
    bindings[service] = authorized
print(json.dumps(bindings))
"""


def objects(manifest):
    result = {}
    for doc in yaml.safe_load_all(manifest):
        if doc:
            key = doc["kind"], doc["metadata"]["name"]
            if key in result:
                raise ValueError(f"Duplicate manifest object {key}")
            result[key] = doc
    return result


RESOURCE_ENVIRONMENT = "LAB_FINERACT_URL"
RESOURCE_CREDENTIAL = "LAB_FINERACT_TOKEN"
RESOURCE_BINDING_ENV = {RESOURCE_ENVIRONMENT, RESOURCE_CREDENTIAL}


def resource_env(binding):
    environment = [{"name": RESOURCE_ENVIRONMENT, "valueFrom": {
        "configMapKeyRef": {"name": binding["configmap"], "key": RESOURCE_ENVIRONMENT},
    }}]
    if secret := binding.get("credential"):
        environment.append({"name": RESOURCE_CREDENTIAL, "valueFrom": {
            "secretKeyRef": {"name": secret["name"], "key": secret["key"]},
        }})
    return environment


def native_worker(manifest):
    spec = manifest[("StatefulSet", "studio-execution-native-worker")]["spec"]["template"]["spec"]
    return next(container for container in spec["containers"] if container["name"] == "worker")


def retain_overlays(active_manifest, rendered_manifest, resource_overlay=None):
    active = objects(active_manifest)
    rendered = objects(rendered_manifest)

    def get_container(manifest, workload, name, kind="StatefulSet"):
        workload_spec = manifest[(kind, workload)]["spec"]["template"]["spec"]
        return next(container for container in workload_spec["containers"] if container["name"] == name)

    for workload, name, field in (("studio-execution", "dp-server", "image"),
                                  ("studio-execution", "scheduler", "image"),
                                  ("studio-execution", "worker", "image"),
                                  ("studio-execution-native-worker", "worker", "envFrom"),
                                  ("studio-execution-native-worker", "worker", "image")):
        before = get_container(active, workload, name)
        after = get_container(rendered, workload, name)
        if field in before:
            after[field] = before[field]
    webserver = "studio-execution-native-webserver"
    if ("Deployment", webserver) in active and ("Deployment", webserver) in rendered:
        before = get_container(active, webserver, "webserver", kind="Deployment")
        after = get_container(rendered, webserver, "webserver", kind="Deployment")
        after["image"] = before["image"]
    worker_key = ("StatefulSet", "studio-execution-native-worker")
    worker_label = "studio-release-lab-worker"
    old_labels = active[worker_key]["spec"]["template"].get("metadata", {}).get("labels", {})
    if worker_label in old_labels:
        template = rendered[worker_key]["spec"]["template"]
        template.setdefault("metadata", {}).setdefault("labels", {})[worker_label] = old_labels[worker_label]
    profile_mounts = {
        "STUDIO_DEV_TRIAL_SERVICE_PROFILES_FILE": {"dev-trial-profile", "dev-trial-fineract-key"},
        "STUDIO_RELEASE_SERVICE_PROFILES_FILE": {"release-service-profiles", "release-service-credentials"},
    }
    configured_dp_env = {"STUDIO_NATIVE_WORKSPACE_LOG_HOST", "STUDIO_NATIVE_WORKSPACE_LOG_PORT",
                         "RECURVE_HOME", "RECURVE__ENVIRONMENT_ID", *profile_mounts}
    active_dp = get_container(active, "studio-execution", "dp-server")
    approved = [env for env in active_dp.get("env", []) if env["name"] in configured_dp_env]
    if approved:
        dp = get_container(rendered, "studio-execution", "dp-server")
        names = {env["name"] for env in approved}
        dp["env"] = [env for env in dp.get("env", []) if env["name"] not in names] + approved
        profile_volumes = {volume for name in names & profile_mounts.keys() for volume in profile_mounts[name]}
        if profile_volumes:
            active_spec = active["StatefulSet", "studio-execution"]["spec"]["template"]["spec"]
            rendered_spec = rendered["StatefulSet", "studio-execution"]["spec"]["template"]["spec"]
            for before, after, field in ((active_dp, dp, "volumeMounts"), (active_spec, rendered_spec, "volumes")):
                after[field] = [item for item in after.get(field, []) if item["name"] not in profile_volumes] + [
                    item for item in before.get(field, []) if item["name"] in profile_volumes
                ]
    worker = native_worker(rendered)
    active_worker = native_worker(active)
    if resource_overlay is None:
        retained = [env for env in active_worker.get("env", []) if env["name"] in RESOURCE_BINDING_ENV]
    else:
        retained = resource_env(resource_overlay["binding"]) if resource_overlay["binding"] else []
    worker["env"] = [env for env in worker.get("env", []) if env["name"] not in RESOURCE_BINDING_ENV] + retained
    return yaml.safe_dump_all(rendered.values())


def busy(state):
    return state["active_runs"] or state["active_tasks"] or state["scheduled_soon"]


def mounted_matches(actual, expected):
    if actual["catalog"] != expected["catalog"]:
        return False
    # A removed ConfigMap subPath mount can leave its empty placeholder on the PVC.
    active_dags = {name: sha for name, sha in actual["dags"].items()
                   if name in expected["dags"] or sha != digest(b"")}
    return active_dags == expected["dags"]


def expected_changes(previous, candidate, current_values, plan):
    old = objects(previous)
    new = objects(candidate)
    generation = current_values["generation"]
    old_job = ("Job", f"studio-execution-migrate-{generation}")
    new_job = ("Job", f"studio-execution-migrate-{generation + 1}")
    if old.keys() - new.keys() != {old_job} or new.keys() - old.keys() != {new_job}:
        raise ValueError("Unexpected objects added or removed by the Helm chart")
    new[old_job] = new.pop(new_job)
    new[old_job]["metadata"]["name"] = old_job[1]
    hash_key = "studio.datastrato.com/runtime-hash"
    previous_hash = old[old_job]["metadata"]["annotations"][hash_key]
    runtime_hash = new[old_job]["metadata"]["annotations"][hash_key]
    if not re.fullmatch(r"[0-9a-f]{64}", runtime_hash):
        raise ValueError("Unexpected migration runtime hash")
    new[old_job]["metadata"]["annotations"][hash_key] = previous_hash
    role = new[("Role", "studio-execution-observe")]
    for rule in role["rules"]:
        if rule.get("apiGroups") == ["batch"] and rule.get("resourceNames") == [new_job[1]]:
            rule["resourceNames"] = [old_job[1]]
    current = current_values["orchestration"]
    desired = plan["values_overrides"]["orchestration"]
    # Revert only known publication fields, then compare every object.
    for key in old:
        kind, name = key
        if kind not in {"Job", "StatefulSet", "Deployment"}:
            continue
        before = old[key]["spec"]["template"]
        after = new[key]["spec"]["template"]
        if name not in {"studio-execution", "studio-execution-native-webserver",
                        "studio-execution-native-worker", old_job[1]}:
            continue
        before_metadata = before.get("metadata", {})
        after_metadata = after.get("metadata", {})
        if name == "studio-execution":
            if after_metadata["annotations"][hash_key] != runtime_hash:
                raise ValueError("Scheduler and migration use different runtime configuration")
            after_metadata["annotations"][hash_key] = previous_hash
        for field in ("studio.datastrato.com/generation", "studio.datastrato.com/orchestration-hash"):
            if field in before_metadata.get("annotations", {}):
                expected = str(generation + 1) if field.endswith("/generation") else None
                current_annotation = after_metadata["annotations"][field]
                if expected is not None and current_annotation != expected:
                    raise ValueError("Unexpected rollout generation annotation")
                after_metadata["annotations"][field] = before_metadata["annotations"][field]
        if kind != "Job":
            volume_prefix = "native-" if name == "studio-execution" else ""
            volumes = {volume["name"]: volume for volume in after["spec"]["volumes"]}
            for volume, field in (("catalog", "catalogConfigMap"), ("dags", "dagsConfigMap")):
                cm = volumes[volume_prefix + volume]["configMap"]
                if cm["name"] != desired[field]:
                    raise ValueError("Target chart omitted an approved ConfigMap")
                cm["name"] = current[field]
        for container_type in ("containers", "initContainers"):
            old_containers = {c["name"]: c for c in before["spec"].get(container_type, [])}
            for container in after["spec"].get(container_type, []):
                original = old_containers.get(container["name"])
                if original is None:
                    continue
                for env in container.get("env", []):
                    if env["name"] == "STUDIO_MIGRATION_REVISION":
                        if env["value"] != str(generation + 1):
                            raise ValueError("Unexpected migration generation")
                        env["value"] = str(generation)
                    if env["name"] == "STUDIO_MIGRATION_JOB":
                        if env["value"] != new_job[1]:
                            raise ValueError("Unexpected migration readiness Job")
                        env["value"] = old_job[1]
                mounts = container.get("volumeMounts", [])
                old_mounts = original.get("volumeMounts", [])
                if mounts == old_mounts:
                    continue
                source_root = "/runtime/airflow/dags/native/"
                def source_mount(mount):
                    return mount["mountPath"].startswith(source_root)
                actual_files = [m["subPath"] for m in mounts if source_mount(m)]
                if sorted(actual_files) != desired["dagFiles"] or any(
                    m["mountPath"] != source_root + m["subPath"] or not m.get("readOnly")
                    or m["name"] not in {"native-dags", "dags"} for m in mounts if source_mount(m)
                ):
                    raise ValueError("Unexpected source mounts in target chart")
                if [m for m in old_mounts if not source_mount(m)] != [m for m in mounts if not source_mount(m)]:
                    raise ValueError("Chart changes unrelated mounts")
                container["volumeMounts"] = old_mounts
    previous_worker = native_worker(old)
    candidate_worker = native_worker(new)
    expected_resource_env = resource_env(plan["resource_binding"]) if plan.get("resource_binding") else []
    candidate_resource_env = [env for env in candidate_worker["env"] if env["name"] in RESOURCE_BINDING_ENV]
    if candidate_resource_env != expected_resource_env:
        raise ValueError("Target chart did not apply the approved resource binding")
    candidate_worker["env"] = [env for env in candidate_worker["env"] if env["name"] not in RESOURCE_BINDING_ENV]
    previous_worker["env"] = [env for env in previous_worker["env"] if env["name"] not in RESOURCE_BINDING_ENV]
    if old != new:
        raise ValueError(f"Chart changes fields outside this publication: {[key for key in old if old[key] != new[key]]}")


class GkeTarget:
    def __init__(self, stage, kubeconfig, helm, chart, post_renderer=None, *, project_id=PROJECT, environment_id=None, namespace=None):
        self.stage = stage
        self.project_id = project_id
        self.environment_id = environment_id or STAGES.get(stage)
        if not self.environment_id or not re.fullmatch(r"[1-9][0-9]{0,18}", self.environment_id):
            raise ValueError("Supply an explicit Studio environment ID for this deployment target")
        self.namespace = execution_namespace(stage, namespace)
        self.custom_binding = (self.project_id, self.environment_id, self.namespace) != (
            PROJECT, STAGES.get(stage), execution_namespace(stage),
        )
        self.kube = ["kubectl", "--kubeconfig", str(kubeconfig), "--context", CONTEXT]
        self.helm = [str(helm), "--kubeconfig", str(kubeconfig), "--kube-context", CONTEXT, "-n", self.namespace]
        self.chart = str(chart)
        self.custom_renderer = bool(post_renderer)
        self.renderer = ["--post-renderer", str(post_renderer)] if post_renderer else []
        self.resource_overlay = None

    def retain_current_overlays(self, manifest, directory):
        if self.custom_renderer:
            return
        source = directory / "active.yaml"
        source.write_text(manifest)
        self.resource_overlay = directory / "resource-overlay.json"
        self.resource_overlay.write_text("null")
        script = directory / "keep-overlays"
        command = shlex.join((
            sys.executable, str(Path(__file__).resolve()), "--retain-overlays", str(source), str(self.resource_overlay),
        ))
        script.write_text(f"#!/bin/sh\nexec {command}\n")
        script.chmod(0o700)
        self.renderer = ["--post-renderer", str(script)]

    def run(self, command, *args, timeout=45, data=None):
        try:
            result = subprocess.run(command + list(args), check=True, capture_output=True, text=True,
                                    timeout=timeout, input=data)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            # Values and chart diagnostics can carry operator secrets.
            raise ValueError(f"Target command failed: {Path(command[0]).name} {args[0]}") from error
        return result.stdout

    def guard(self):
        cluster = self.run(self.kube, "get", "ns", "kube-system", "-o", "jsonpath={.metadata.uid}")
        doc = json.loads(self.run(self.kube, "get", "ns", self.namespace, "-o", "json"))
        labels = doc["metadata"].get("labels", {})
        if cluster != CLUSTER_UID or labels.get("studio-release-lab") != self.stage:
            raise ValueError("Unexpected GKE cluster or lab namespace")
        binding = (labels.get("studio-release-lab-project"), labels.get("studio-release-lab-environment"))
        if (self.custom_binding or any(binding)) and binding != (str(self.project_id), self.environment_id):
            raise ValueError("The GKE lab namespace is bound to another Studio project or environment")

    def manifest(self):
        return self.run(self.helm, "get", "manifest", self.namespace)

    def values(self):
        return json.loads(self.run(self.helm, "get", "values", self.namespace, "-o", "json"))

    def worker_python(self, code, scheduler=False):
        pod, container = ("studio-execution-0", "scheduler") if scheduler else (
            "studio-execution-native-worker-0", "worker")
        output = self.run(self.kube, "-n", self.namespace, "exec", pod, "-c", container, "--",
                          "/opt/airflow-env/bin/python", "-c", code)
        return json.loads(output.splitlines()[-1])

    def airflow_state(self):
        return self.worker_python(AIRFLOW_STATE)

    def native_catalog(self):
        scheduler = self.worker_python(READ_CATALOG, scheduler=True)
        if scheduler != self.worker_python(READ_CATALOG):
            raise ValueError("Scheduler and Worker disagree on the installed native catalog")
        return scheduler

    def native_dag_control(self, action, boundary, *, states=None, provenance=None):
        code = (f"action = {action!r}\nold_paths = {boundary['old_paths']!r}\n"
                f"new_paths = {boundary['new_paths']!r}\nstates = {states!r}\n"
                f"provenance = {provenance!r}\n") + NATIVE_DAG_CONTROL
        result = self.worker_python(code)
        if action == "restore" and result != states:
            raise ValueError("Airflow did not read back the requested native DAG pause states")
        return result

    def studio_dag_pauses(self, jobs, desired=None, *, require_idle=False):
        if not jobs or not all(isinstance(key, str) and re.fullmatch(r"[1-9][0-9]{0,19}", key) for key in jobs):
            raise ValueError("Invalid retiring Studio scheduler jobs")
        if desired is not None and (set(desired) != set(jobs) or not all(type(v) is bool for v in desired.values())):
            raise ValueError("Invalid Studio DAG pause snapshot")
        code = f"jobs = {sorted(jobs)!r}\ndesired = {desired!r}\nrequire_idle = {require_idle!r}\n" + STUDIO_DAG_PAUSES
        actual = self.worker_python(code)
        if require_idle and actual is None:
            return None
        if set(actual) != set(jobs) or (desired is not None and actual != desired):
            raise ValueError("Airflow did not read back the requested Studio DAG pauses")
        return actual

    def align_studio_dags(self, incoming, outgoing, timeout, incoming_pauses=None):
        if not all(isinstance(key, str) and re.fullmatch(r"[1-9][0-9]{0,19}", key)
                   for key in [*incoming, *outgoing]) or set(incoming) & set(outgoing):
            raise ValueError("Invalid Studio-managed scheduler jobs")
        if not incoming and not outgoing:
            return
        pauses = incoming_pauses if incoming_pauses is not None else dict.fromkeys(incoming, False)
        if set(pauses) != set(incoming) or not all(type(value) is bool for value in pauses.values()):
            raise ValueError("Invalid incoming Studio DAG pause states")
        code = (f"incoming = {sorted(incoming)!r}\noutgoing = {sorted(outgoing)!r}\n"
                f"incoming_pauses = {pauses!r}\n" + ALIGN_STUDIO_DAGS)
        deadline = time.monotonic() + timeout
        while True:
            observed = self.worker_python(code)
            if observed["ready"]:
                if observed["pauses"] != pauses:
                    raise ValueError("Airflow did not read back the expected incoming pause states")
                return
            if time.monotonic() >= deadline:
                raise ValueError("Airflow has not serialized the registered Studio workflow DAGs")
            time.sleep(5)

    def verify_native_pools(self, plan):
        catalog = json.loads(plan["configmaps"]["items"][0]["data"]["catalog.json"])
        required_pools = sorted({policy["pool"] for policy in catalog.values()})
        if not required_pools:
            return
        slots = self.worker_python(f"required_pools = {required_pools!r}\n" + AIRFLOW_POOLS)
        unavailable = [name for name in required_pools if slots.get(name, 0) == 0]
        if unavailable:
            raise ValueError("Native DAG pools missing or disabled on target: " + ", ".join(unavailable))

    def verify_bindings(self):
        check = "import os\nos.environ['STUDIO_MOCK_BINDING_NAMESPACE'] = " + repr(self.namespace) + "\n" + MOCK_BINDINGS
        if self.worker_python(check) != {"fineract": True, "dfbm": True}:
            raise ValueError("Native Worker cannot read both environment-local mock services")

    def verify_resource_secret(self, plan):
        binding = plan.get("resource_binding") or {}
        if not (credential := binding.get("credential")):
            return
        # kubectl prints metadata and a boolean only. The token is projected by Kubernetes.
        key = json.dumps(credential["key"])
        query = (
            '{{.metadata.uid}}|{{.immutable}}|{{index .metadata.labels "studio-release-lab-project"}}|'
            '{{index .metadata.labels "studio-release-lab-environment"}}|'
            '{{index .metadata.labels "studio-release-lab-credential"}}|'
            f'{{{{if index .data {key}}}}}true{{{{else}}}}false{{{{end}}}}'
        )
        observed = self.run(self.kube, "get", "secret", credential["name"], "-n", self.namespace,
                            "-o", f"go-template={query}").strip()
        expected = f"{credential['uid']}|true|{self.project_id}|{self.environment_id}|fineract|true"
        if observed != expected:
            raise ValueError("The approved Secret version is unavailable or is not owned by this target")

    def render(self, values_file):
        return self.run(self.helm, "template", self.namespace, self.chart, "--is-upgrade", "-f", str(values_file),
                        *self.renderer)

    def apply_maps(self, plan, dry_run):
        self.run(self.kube, "apply", "-n", self.namespace, "--server-side", "--field-manager=studio-release-lab",
                 *(["--dry-run=server"] if dry_run else []), "-f", "-", data=canonical(plan["configmaps"]).decode())

    def deployed_revision(self):
        release = json.loads(self.run(self.helm, "status", self.namespace, "-o", "json"))
        if release["info"]["status"] != "deployed":
            raise ValueError("Helm has not settled on a deployed revision")
        return release["version"]

    def upgrade(self, values_file):
        self.run(self.helm, "upgrade", self.namespace, self.chart, "-f", str(values_file), *self.renderer,
                 "--atomic", "--wait", "--wait-for-jobs", "--timeout", "10m", timeout=1230)

    def verify(self, plan):
        for workload in WORKLOADS:
            self.run(self.kube, "rollout", "status", workload, "-n", self.namespace, "--timeout=120s", timeout=125)
        catalog, dags = (item["data"] for item in plan["configmaps"]["items"][:2])
        expected = {"catalog": digest(catalog["catalog.json"].encode()),
                    "dags": {name: digest(source.encode()) for name, source in dags.items()}}
        if not mounted_matches(self.worker_python(MOUNTED_DIGESTS, scheduler=True), expected):
            raise ValueError("Scheduler files do not match the approved Tag")
        if not mounted_matches(self.worker_python(MOUNTED_DIGESTS), expected):
            raise ValueError("Worker files do not match the approved Tag")
        self.verify_bindings()
        self.verify_resource_secret(plan)
        binding = plan.get("resource_binding")
        if binding:
            actual = self.worker_python("import json, os; print(json.dumps(os.environ.get('LAB_FINERACT_URL')))")
            if actual != binding["url"]:
                raise ValueError("Native Worker does not use the verified Studio service binding")


def resume_verified(target, studio, plan, active_manifest, candidate, previous, journal):
    binding = plan.get("resource_binding") or {}
    verified_manifest = previous.get("execution_manifest_sha256")
    if (previous["release"] != plan["release"] or previous.get("resource_plan_id") != binding.get("id")
            or previous.get("resource_config_revision") != binding.get("revision")
            or (verified_manifest is not None and verified_manifest != digest(active_manifest.encode()))
            or objects(active_manifest) != objects(candidate)):
        raise ValueError("The verified target no longer matches the recorded release")
    target.verify(plan)
    request_id = previous.get("release_request_id")
    operation = previous["operation"]
    activation = {"operation": operation}
    if workflow_activation := previous.get("workflow_activation_sha256"):
        activation["workflow_activation_sha256"] = workflow_activation
    if states := previous.get("workflow_pause_states"):
        if target.studio_dag_pauses(states) != states:
            raise ValueError("The verified incoming pause states changed before activation could be reconciled")
        activation["workflow_pause_states"] = states
    if (native := previous.get("native_boundary")) and not previous.get("native_restored"):
        target.native_dag_control("restore", native, states=native["restore"])
        previous = {**previous, "native_restored": True}
        append_checkpoint(journal, previous)
    if request_id:
        path = f"requests/{request_id}/targets/{target.environment_id}/resume"
        response = studio.call(path, activation, release_flow=True, timeout=MANAGED_RESUME_TIMEOUT)
    else:
        response = studio.call(f"cutover/{target.stage}/resume", activation)
    if response["operation"] != operation or response["state"] != "open":
        raise ValueError("Unexpected Studio cutover operation state")
    result = {**previous, "state": "open"}
    append_checkpoint(journal, result)
    return result


def append_checkpoint(journal, receipt):
    with journal.open("a") as output:
        output.write(json.dumps(receipt) + "\n")
        output.flush()
        os.fsync(output.fileno())


def publish(target, studio, inputs, journal, *, apply, timeout, release_request_id=None, deployment_mode="manual",
            queued_deployment=None):
    if deployment_mode != "manual" and (deployment_mode not in {"api", "automatic"} or not release_request_id):
        raise ValueError("Deployment requires a managed release request")
    if (deployment_mode == "automatic") != (queued_deployment is not None):
        raise ValueError("Automatic deployment must use a target-issued queue entry")
    if target.stage not in STAGES and not release_request_id:
        raise ValueError("An intermediate target requires a managed release request")
    target.guard()
    active_manifest = target.manifest()
    values = target.values()
    with TemporaryDirectory() as directory:
        base = Path(directory)
        target.retain_current_overlays(active_manifest, base)
        baseline = base / "baseline.json"
        proposed = base / "proposed.json"
        baseline.write_bytes(canonical(values))
        if objects(target.render(baseline)) != objects(active_manifest):
            raise ValueError("Chart and post-renderer do not reproduce the live release")
        previous = None
        if apply and journal.exists():
            previous = json.loads(journal.read_text().splitlines()[-1])
            recoverable = previous.get("state") in {"acquiring", "held", "migrating", "migration-verified", "upgrading"}
            if previous.get("state") == "verified":
                recoverable = previous.get("release_request_id") == release_request_id and bool(
                    previous.get("workflow_activation_sha256") or previous.get("native_boundary")
                )
            direct_resume = previous.get("state") == "verified" and bool(previous.get("native_boundary"))
            if (not recoverable or previous.get("stage") != target.stage
                    or (not release_request_id and not direct_resume)
                    or previous.get("release_request_id") != release_request_id
                    or previous.get("deployment_mode", "manual") != deployment_mode):
                raise ValueError("Reconcile the existing release journal before retrying")
        operation = queued_deployment["operation"] if queued_deployment else (
            previous["operation"] if previous else str(uuid4())
        )
        if previous and previous["operation"] != operation:
            raise ValueError("The automatic operation differs from the local deployment journal")
        workflow = {"workflow": (release_request_id, operation)} if release_request_id else {}
        plan = prepare(studio, target.stage, *inputs, values, namespace=target.namespace,
                       environment_id=target.environment_id, **workflow)
        if plan.get("deployment_mode", "manual") != deployment_mode:
            raise ValueError("The release request requires a different deployment handler")
        if queued_deployment and (plan.get("resource_binding") or {}).get("id") != queued_deployment["resource_plan_id"]:
            raise ValueError("The automatic deployment queue no longer matches the approved preflight")
        if {item["metadata"]["labels"]["studio.datastrato.com/environment-id"] for item in plan["configmaps"]["items"]} != {
            target.environment_id
        }:
            raise ValueError("Studio returned a different environment binding")
        updated_values = {**values, **plan["values_overrides"]}
        recovering_upgrade = bool(previous and previous["state"] == "upgrading")
        if previous and previous["state"] in {"upgrading", "verified"}:
            # A lost resume response must reuse the generation already installed.
            updated_values["generation"] = previous.get("execution_generation", values["generation"])
        proposed.write_bytes(canonical(updated_values))
        resource_binding = plan.get("resource_binding")
        if resource_binding and not target.resource_overlay:
            raise ValueError("Resource binding requires the managed rehearsal post-renderer")
        if target.resource_overlay:
            target.resource_overlay.write_bytes(canonical({"binding": resource_binding}))
        candidate = target.render(proposed)
        if previous and previous["state"] == "verified":
            return resume_verified(target, studio, plan, active_manifest, candidate, previous, journal)
        candidate_objects = objects(candidate)
        candidate_sha256 = digest(canonical([obj for _, obj in sorted(candidate_objects.items())]))
        recovering_installed = recovering_upgrade and objects(active_manifest) == candidate_objects
        upgrade_baseline = None
        observed_revision = None
        if recovering_upgrade:
            upgrade_baseline = previous.get("helm_upgrade_baseline")
            if upgrade_baseline:
                observed_revision = target.deployed_revision()
                if (observed_revision < upgrade_baseline["revision"]
                        or candidate_sha256 != upgrade_baseline["candidate_sha256"]):
                    raise ValueError("The Helm revision or candidate differs from the recorded upgrade")
            if not recovering_installed and (
                    not upgrade_baseline
                    or upgrade_baseline["manifest_sha256"] != digest(active_manifest.encode())
                    or upgrade_baseline["values_sha256"] != digest(canonical(values))):
                raise ValueError("The target has not installed the planned release or returned to its original Helm baseline")
        if not recovering_installed:
            expected_changes(active_manifest, candidate, values, plan)
            target.apply_maps(plan, dry_run=True)
        target.verify_bindings()
        target.verify_resource_secret(plan)
        target.verify_native_pools(plan)
        if not apply:
            return {"state": "validated", "release": plan["release"]}

        receipt = {"stage": target.stage, "operation": operation, "release": plan["release"],
                   "state": "acquiring"}
        if release_request_id:
            receipt["release_request_id"] = release_request_id
        if deployment_mode != "manual":
            receipt["deployment_mode"] = deployment_mode
        if resource_binding:
            receipt["resource_plan_id"] = resource_binding["id"]
            receipt["resource_config_revision"] = resource_binding["revision"]
        if recovering_upgrade:
            receipt["execution_generation"] = updated_values["generation"]
            receipt["migrations"] = previous.get("migrations", [])
            if upgrade_baseline:
                receipt["helm_upgrade_baseline"] = upgrade_baseline
        migrations = resource_binding.get("migrations", []) if resource_binding else []
        if previous:
            for name in ("native_boundary", "workflow_pauses"):
                if name in previous:
                    receipt[name] = previous[name]
            if ((not migrations and not recovering_upgrade and previous["state"] != "acquiring"
                    and deployment_mode != "automatic" and "native_boundary" not in previous)
                    or previous["release"] != receipt["release"]
                    or previous.get("resource_plan_id") != receipt.get("resource_plan_id")):
                raise ValueError("The migration journal belongs to a different approved release")
        else:
            if deployment_mode != "manual" and plan.get("managed_workflows"):
                path = f"requests/{release_request_id}/targets/{target.environment_id}"
                body = {"resource_plan_id": resource_binding["id"]}
                for action in ("stage-workflows", "register-workflows"):
                    studio.call(f"{path}/{action}", body, release_flow=True, mode=deployment_mode)
            journal.touch(mode=0o600, exist_ok=False)
        def checkpoint(state):
            receipt["state"] = state
            append_checkpoint(journal, receipt)

        def gate(action, **parameters):
            body = {"operation": operation, **parameters}
            if action == "hold" and resource_binding:
                body["resource_plan_id"] = resource_binding["id"]
            if release_request_id:
                path = f"requests/{release_request_id}/targets/{target.environment_id}/{action}"
                mode = {"mode": deployment_mode} if action == "hold" and deployment_mode != "manual" else {}
                if action == "resume":
                    mode["timeout"] = MANAGED_RESUME_TIMEOUT
                response = studio.call(path, body, release_flow=True, **mode)
            else:
                response = studio.call(f"cutover/{target.stage}/{action}", body)
            if response["operation"] != operation or response["state"] != ("held" if action == "hold" else "open"):
                raise ValueError("Unexpected Studio cutover operation state")
            return response

        if not previous:
            checkpoint("acquiring")
        held = gate("hold")
        resumed_state = previous["state"] if previous and previous["state"] != "acquiring" else "held"
        if resumed_state == "held":
            checkpoint("held")
        pause_attempted = bool(previous and "workflow_pauses" in previous)
        native_pause_attempted = bool(previous and "native_boundary" in previous)
        try:
            catalog_json = plan["configmaps"]["items"][0].get("data", {}).get("catalog.json")
            incoming_catalog = json.loads(catalog_json) if catalog_json is not None else None
            native = previous.get("native_boundary") if previous else None
            if incoming_catalog is not None:
                new_paths = publication_paths(incoming_catalog)
                if native is None:
                    old_paths = publication_paths(target.native_catalog())
                    if old_paths or new_paths:
                        native = {"old_paths": old_paths, "new_paths": new_paths}
                        native["snapshot"] = target.native_dag_control("snapshot", native)
                if native:
                    if native["new_paths"] != new_paths:
                        raise ValueError("The approved native publication no longer matches the pause journal")
                    receipt["native_boundary"] = native
                    checkpoint(resumed_state)
            retiring = held.get("retiring_workflow_jobs") or {}
            if retiring:
                pauses = previous.get("workflow_pauses") if previous else None
                if pauses is None:
                    pauses = target.studio_dag_pauses(retiring)
                receipt["workflow_pauses"] = pauses
                checkpoint(resumed_state)
            deadline = time.monotonic() + timeout
            while True:
                activity = target.airflow_state()
                controlled = retiring.keys() | (native["old_paths"].keys() if native else set())
                if set(activity["scheduled_soon"]) - controlled:
                    raise ValueError("An Airflow schedule is due within the cutover window")
                if not (activity["active_runs"] or activity["active_tasks"] or drain_pending(held)):
                    # Pausing before this point prevents the scheduler from advancing old DagRuns.
                    if native:
                        native_pause_attempted = True
                    if not native or target.native_dag_control("pause", native) is not None:
                        if retiring:
                            pause_attempted = True
                        if not retiring or target.studio_dag_pauses(
                            retiring, dict.fromkeys(retiring, True), require_idle=True
                        ) is not None:
                            break
                if time.monotonic() >= deadline:
                    raise ValueError("Airflow or Studio still has in-flight work")
                if release_request_id and held.get("automatic_workflow_stop") and held.get("pending_workflow_runs"):
                    path = f"requests/{release_request_id}/targets/{target.environment_id}/stop-next-workflow"
                    studio.call(path, {"operation": operation}, release_flow=True,
                                timeout=min(250, max(1, deadline - time.monotonic())))
                time.sleep(5)
                held = gate("hold")
            if (target.manifest() != active_manifest or target.values() != values
                    or busy(target.airflow_state()) or drain_pending(gate("hold"))):
                raise ValueError("Target changed during cutover preflight")
            if migrations and recovering_upgrade:
                recorded = previous.get("migrations", [])
                held = gate("hold")
                if ([{field: item[field] for field in ("id", "definition_sha256")} for item in recorded] != migrations
                        or any(item.get("state") not in {"applied", "already_applied"} for item in recorded)
                        or not held.get("migrations_verified")):
                    raise ValueError("The interrupted release no longer matches its verified migrations")
                receipt["migrations"] = recorded
            elif migrations:
                path = f"requests/{release_request_id}/targets/{target.environment_id}/migrate"
                checkpoint("migrating")
                # The target may compile several reviewed workflows after persisting the DDL receipts.
                response = studio.call(path, {"operation": operation}, release_flow=True, timeout=600)
                returned = response["migrations"]
                if (response["operation"] != operation
                        or [{field: item[field] for field in ("id", "definition_sha256")} for item in returned] != migrations
                        or any(item.get("state") not in {"applied", "already_applied"} for item in returned)):
                    raise ValueError("The target returned a different SQL migration receipt")
                receipt["migrations"] = returned
                checkpoint("migration-verified")
                if not gate("hold").get("migrations_verified"):
                    raise ValueError("Studio has not verified the target migrations")
            if not recovering_installed:
                target.apply_maps(plan, dry_run=False)
            target.verify_resource_secret(plan)
            if busy(target.airflow_state()) or drain_pending(gate("hold")):
                raise ValueError("New work appeared before Helm activation")
        except Exception:
            if not migrations and not recovering_upgrade and deployment_mode != "automatic":
                parameters = {"abort": True} if held.get("workflow_activation_sha256") else {}
                if pause_attempted and "workflow_pauses" in receipt:
                    target.studio_dag_pauses(receipt["workflow_pauses"], receipt["workflow_pauses"])
                if native_pause_attempted and receipt.get("native_boundary"):
                    boundary = receipt["native_boundary"]
                    target.native_dag_control("restore", boundary, states=boundary["snapshot"])
                gate("resume", **parameters)
                checkpoint("aborted-before-upgrade")
            raise

        # Unknown or failed cutover leaves the gate held for specific recovery.
        if not recovering_installed:
            revision = target.deployed_revision()
            if ((recovering_upgrade and revision != observed_revision)
                    or target.manifest() != active_manifest or target.values() != values):
                raise ValueError("Helm changed before activating the planned release")
            receipt["execution_generation"] = updated_values["generation"]
            receipt["helm_upgrade_baseline"] = upgrade_baseline or {
                "revision": revision,
                "manifest_sha256": digest(active_manifest.encode()),
                "values_sha256": digest(canonical(values)),
                "candidate_sha256": candidate_sha256,
            }
            checkpoint("upgrading")
            target.upgrade(proposed)
        live_manifest = target.manifest()
        if objects(live_manifest) != candidate_objects:
            raise ValueError("Live Helm release differs from its verified render")
        target.verify(plan)
        if native:
            provenance = candidate_provenance(incoming_catalog)
            deadline = time.monotonic() + timeout
            while not target.native_dag_control("verify", native, provenance=provenance):
                if time.monotonic() >= deadline:
                    raise ValueError("Airflow has not serialized the approved paused native DAGs")
                time.sleep(5)
            native["restore"] = {dag_id: native["snapshot"].get(dag_id, True)
                                 for dag_id in native["new_paths"]}
        activation = held.get("workflow_activation_sha256")
        resume = {}
        if activation:
            incoming, outgoing = held["workflow_jobs"], held["retiring_workflow_jobs"]
            resume["workflow_activation_sha256"] = activation
            sources = held.get("workflow_pause_sources", {})
            overrides = held.get("workflow_pause_overrides", {})
            if sources or overrides:
                previous_pauses = receipt.get("workflow_pauses", {})
                if ((sources.keys() | overrides.keys()) - incoming.keys()
                        or set(sources.values()) - previous_pauses.keys()):
                    raise ValueError("The Studio release does not match the retiring DAG pause snapshot")
                states = {job: previous_pauses[sources[job]] if job in sources else False for job in incoming}
                states.update(overrides)
                target.align_studio_dags(incoming, outgoing, timeout, incoming_pauses=states)
                receipt["workflow_pause_states"] = states
                resume["workflow_pause_states"] = states
            else:
                target.align_studio_dags(incoming, outgoing, timeout)
            receipt["workflow_activation_sha256"] = activation
            receipt["workflow_jobs"] = held["workflow_jobs"]
        receipt["execution_generation"] = updated_values["generation"]
        receipt["execution_manifest_sha256"] = digest(live_manifest.encode())
        checkpoint("verified")
        if native:
            target.native_dag_control("restore", native, states=native["restore"])
            receipt["native_restored"] = True
            checkpoint("verified")
        gate("resume", **resume)
        checkpoint("open")
        return receipt


RECOVERABLE_CHECKPOINTS = {"held", "migrating", "migration-verified", "upgrading", "verified"}


def submit_failure_report(studio, target, work, pending):
    payload = json.loads(pending.read_text())
    if payload.get("operation") != work["operation"]:
        raise ValueError("The recovery report does not identify the original deployment")
    path = f"requests/{work['request_id']}/targets/{target.environment_id}/deployment-failure"
    result = studio.call(path, payload, release_flow=True)
    if result.get("failure_id") != payload["failure_id"]:
        raise ValueError("Studio did not acknowledge the original recovery report")
    pending.unlink()
    return {"state": "recovery_required", "operation": work["operation"], "failure_id": payload["failure_id"]}


def deploy_next(target, studio, inputs, state_directory, timeout):
    target.guard()
    state_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (state_directory / ".runner.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"state": "runner_busy"}
        work = studio.call(f"automatic-deployment/{target.environment_id}", {}, release_flow=True)["deployment"]
        if not work:
            return {"state": "waiting_for_approved_deployment"}
        if not all(receipt_id(work.get(field)) for field in ("request_id", "operation", "resource_plan_id")):
            raise ValueError("Studio did not return a valid automatic deployment identity")
        journal = state_directory / f"{work['operation']}.jsonl"
        pending = state_directory / f"{work['operation']}.failure.json"
        if work.get("recovery_reporting") and pending.exists():
            return submit_failure_report(studio, target, work, pending)
        try:
            return publish(
                target, studio, (work["tag"], *inputs), journal,
                apply=True, timeout=timeout, release_request_id=work["request_id"], deployment_mode="automatic",
                queued_deployment=work,
            )
        except (ValueError, OSError, KeyError):
            if not work.get("recovery_reporting") or not journal.exists() or not journal.stat().st_size:
                raise
            checkpoint = json.loads(journal.read_text().splitlines()[-1])
            if (checkpoint.get("state") not in RECOVERABLE_CHECKPOINTS
                    or checkpoint.get("operation") != work["operation"]
                    or checkpoint.get("release_request_id") != work["request_id"]):
                raise
            # Keep the report ID across transport failures, just as publication
            # keeps the original operation and verification journal.
            with TemporaryDirectory(dir=state_directory) as directory:
                intent = Path(directory) / "failure.json"
                append_checkpoint(intent, {"operation": work["operation"], "failure_id": str(uuid4()),
                                           "checkpoint": checkpoint["state"]})
                intent.replace(pending)
            return submit_failure_report(studio, target, work, pending)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", help="Target environment name such as uat, sit, or prod")
    parser.add_argument("--kubeconfig", required=True, type=Path)
    parser.add_argument("--helm", default="helm")
    parser.add_argument("--inspect", action="store_true")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--chart", type=Path)
    parser.add_argument("--post-renderer", type=Path)
    parser.add_argument("--tag")
    parser.add_argument("--release-request-id")
    parser.add_argument("--deployment-mode", choices=("manual", "api", "automatic"), default="manual")
    parser.add_argument("--automatic-state-directory", type=Path)
    parser.add_argument("--poll-interval", type=int, help="Repeat automatic target polling at this interval in seconds")
    parser.add_argument("--project-id", type=int, default=PROJECT)
    parser.add_argument("--environment-id")
    parser.add_argument("--namespace")
    parser.add_argument("--studio-api")
    parser.add_argument("--studio-token-file", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--configuration", type=Path)
    parser.add_argument("--policies", type=Path)
    parser.add_argument("--journal", type=Path)
    parser.add_argument("--drain-timeout", type=int, default=600)
    args = parser.parse_args()

    if args.project_id <= 0 or (args.environment_id is not None and not re.fullmatch("[1-9][0-9]{0,18}", args.environment_id)):
        parser.error("Use positive Studio project and environment IDs")
    if (args.project_id != PROJECT or args.stage not in STAGES) and not args.environment_id:
        parser.error("An independent or intermediate target requires an explicit environment ID")
    try:
        target = GkeTarget(args.stage, args.kubeconfig, args.helm, args.chart, args.post_renderer,
                           project_id=args.project_id, environment_id=args.environment_id, namespace=args.namespace)
    except ValueError as error:
        parser.error(str(error))
    automatic = args.deployment_mode == "automatic"
    if args.poll_interval is not None and (not automatic or args.poll_interval < 10 or args.inspect):
        parser.error("--poll-interval requires automatic deployment and an interval of at least 10 seconds")
    if target.custom_binding and not args.inspect and not args.release_request_id and not automatic:
        parser.error("An independent target requires a received release request")
    try:
        if args.inspect:
            if args.apply:
                parser.error("--inspect cannot apply a release")
            target.guard()
            state = target.airflow_state()
            values = target.values()
            result = {"target": target.namespace, "generation": values["generation"], "airflow": state}
        else:
            if not all((args.chart, args.studio_api, args.studio_token_file, args.configuration, args.policies)):
                parser.error("Publication requires Studio and Helm inputs; --apply also requires --journal")
            if automatic:
                if (not args.apply or not args.automatic_state_directory or args.journal
                        or args.release_request_id or args.tag):
                    parser.error("Automatic deployment requires --apply and --automatic-state-directory")
            elif not args.tag or args.apply and not args.journal:
                parser.error("Publication requires --tag; --apply also requires --journal")
            policies = json.loads(args.policies.read_bytes())
            if not policies or any(p["project_id"] != target.project_id for p in policies.values()):
                raise ValueError("A native DAG policy belongs to another Studio project")
            studio = Studio(args.studio_api, args.studio_token_file, target.project_id)
            inputs = args.manifest, args.configuration, policies
            if automatic:
                if args.poll_interval is not None:
                    while True:
                        try:
                            result = deploy_next(target, studio, inputs, args.automatic_state_directory, args.drain_timeout)
                            print(canonical(result).decode(), end="", flush=True)
                        except (ValueError, OSError, KeyError) as error:
                            print(str(error), file=sys.stderr, flush=True)
                        time.sleep(args.poll_interval)
                result = deploy_next(target, studio, inputs, args.automatic_state_directory, args.drain_timeout)
            else:
                result = publish(target, studio, (args.tag, *inputs), args.journal, apply=args.apply,
                                 timeout=args.drain_timeout, release_request_id=args.release_request_id,
                                 deployment_mode=args.deployment_mode)
        print(canonical(result).decode(), end="")
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--retain-overlays":
        sys.stdout.write(retain_overlays(
            Path(sys.argv[2]).read_text(), sys.stdin.read(), json.loads(Path(sys.argv[3]).read_bytes()),
        ))
    else:
        main()
