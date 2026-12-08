"""Prepare an immutable Airflow target publication from verified release receipts."""

import argparse
import ast
import json
from pathlib import Path
import re
import subprocess
from uuid import UUID

from manifest import ENVIRONMENT_NAME, canonical, digest, git, preflight, snapshot_configuration

DIGEST = re.compile(r"[a-f0-9]{64}")
DAG_ID = re.compile(r"native\.[A-Za-z0-9_.-]{1,200}")
SOURCE_PATH = re.compile(r"airflow/dags/((?:[A-Za-z0-9_一-鿿-]{1,40}/){0,8}[A-Za-z0-9_-]{1,125}\.py)")
ROLE = re.compile(r"Native_[A-Za-z0-9_-]+")
POOL = re.compile(r"native_[A-Za-z0-9_-]+")


def receipt_id(value):
    try:
        return str(UUID(value)) == value
    except (TypeError, ValueError, AttributeError):
        return False


def read_snapshot(stage, tag, manifest_path, config_path, verified, promotion=None, studio_release=None, package=None, *, namespace=None):
    identity = execution_namespace(stage, namespace).removeprefix("studio-")
    if package is None:
        if manifest_path is None:
            raise ValueError("A Git release requires its expected manifest")
        snapshot = preflight(tag, manifest_path, config_path, expected_identity=identity)
        by_tag = json.loads(manifest_path.read_bytes())
    else:
        if studio_release is None:
            raise ValueError("A local release package requires a managed release approval")
        by_tag, _ = package
        if by_tag["tag"] != tag:
            raise ValueError("The received package belongs to a different Tag")
        if manifest_path is not None and manifest_path.read_bytes() != canonical(by_tag):
            raise ValueError("The expected manifest differs from the received package")
        snapshot = snapshot_configuration(by_tag, config_path, expected_identity=identity)
    if snapshot["environment"] != stage or (stage not in {"uat", "prod"} and studio_release is None):
        raise ValueError("Target configuration does not match the requested stage")
    if not receipt_id(verified.get("id")) or verified.get("stage") != stage:
        raise ValueError("A Studio preflight receipt for this stage is required")
    for field in ("tag", "commit", "manifest_sha256"):
        if snapshot[field] != verified.get(field):
            raise ValueError("Studio preflight did not verify this exact release")
    dependency = by_tag["files"].get("requirements.lock")
    if not DIGEST.fullmatch(dependency or "") or dependency != verified.get("dependency_sha256"):
        raise ValueError("Studio preflight did not verify the dependency lock")
    if not re.fullmatch(r"[1-9][0-9]{0,18}", verified.get("env_id") or ""):
        raise ValueError("A positive Studio environment ID is required")
    if package is None and subprocess.run(["git", "merge-base", "--is-ancestor", snapshot["commit"], "refs/remotes/origin/main"],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False).returncode:
        raise ValueError("Release commit is outside the fetched integration branch")
    if stage == "prod" and studio_release is None:
        if not promotion or not receipt_id(promotion.get("approval_id")):
            raise ValueError("A Studio PROD promotion check is required")
        expected = {"prod_source_id": verified["id"], "env_id": verified["env_id"],
                    "dependency_sha256": dependency,
                    **{key: snapshot[key] for key in ("tag", "commit", "manifest_sha256")}}
        if any(promotion.get(key) != value for key, value in expected.items()):
            raise ValueError("PROD promotion approval does not match this target snapshot")
    return snapshot, by_tag["files"]


def read_dag(source, path, expected_id):
    if len(source) > 65536 or not DAG_ID.fullmatch(expected_id):
        raise ValueError(f"Invalid native DAG metadata for {path}")
    tree = ast.parse(source, filename=path)
    declared = [node.value.value for node in ast.walk(tree)
                if isinstance(node, ast.keyword) and node.arg == "dag_id" and isinstance(node.value, ast.Constant)]
    if declared != [expected_id]:
        raise ValueError(f"Source does not declare the verified DAG ID for {path}")
    return source.decode("utf-8")


def execution_namespace(stage, namespace=None):
    if stage == "dev" or not ENVIRONMENT_NAME.fullmatch(stage):
        raise ValueError("Invalid deployment environment name")
    selected = namespace or f"studio-release-lab-{stage}"
    if not re.fullmatch(r"studio-release-lab-(?:[a-z0-9]+-)*" + stage, selected) or len(selected) > 63:
        raise ValueError("Expected an isolated GKE rehearsal namespace for this stage")
    return selected


def fineract_secret_binding(service, secrets, target_resources):
    credential = service.get("credential")
    if not credential and not secrets:
        return None
    if (not credential or set(secrets) != {credential}
            or secrets[credential] != {"provider": "kubernetes", "configured": True}
            or not target_resources or service != target_resources["services"].get("fineract_api")):
        raise ValueError("The release requires one approved Fineract Kubernetes Secret")
    ref = target_resources["secrets"].get(credential, {})
    if (set(ref) != {"provider", "name", "key", "version"} or ref["provider"] != "kubernetes"
            or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", ref.get("name") or "")
            or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", ref.get("key") or "")
            or not receipt_id(ref.get("version"))):
        raise ValueError("The Secret reference must specify its name, data key and immutable Kubernetes UID")
    return {"name": ref["name"], "key": ref["key"], "uid": ref["version"]}


def prepare_resource_binding(stage, snapshot, verified, files, plan, *, managed=False, namespace=None,
                             target_resources=None):
    if "studio/release-resources.json" not in files:
        if plan is not None:
            raise ValueError("An undeclared release cannot use a resource plan")
        return None
    if not plan or not all(receipt_id(plan.get(key)) for key in ("id", "config_revision")):
        raise ValueError("A verified Studio resource plan is required")
    expected = {"stage": stage, "env_id": verified["env_id"],
                **{key: snapshot[key] for key in ("tag", "commit", "manifest_sha256")}}
    if any(plan.get(key) != value for key, value in expected.items()) or not DIGEST.fullmatch(plan.get("config_sha256", "")):
        raise ValueError("Resource plan does not match this target and immutable Tag")
    resources = plan["resources"]
    service = resources["services"].get("fineract_api")
    if not service or set(resources["services"]) != {"fineract_api"} or resources.get("execution_identity"):
        raise ValueError("The rehearsal target only supports the Fineract mock binding")
    secret = fineract_secret_binding(service, resources.get("secrets", {}), target_resources)
    migrations = resources.get("sql_migrations", [])
    tables = resources.get("write_tables", {})
    connections = resources.get("connections", {})
    read_tables = resources.get("read_tables", {})
    read_checks = resources.get("read_checks", {})
    profiles = resources.get("dbt_profiles", {})
    reviewed_dbt = [workflow["dbt_project"] for workflow in resources.get("studio_workflows", []) if workflow.get("dbt_project")]
    if profiles or resources.get("variables"):
        if (not managed or not reviewed_dbt or {item["profile"] for item in reviewed_dbt} != profiles.keys()
                or any(profiles[item["profile"]] != {"target": item["target"], "connection": item["connection"]}
                       for item in reviewed_dbt)):
            raise ValueError("Rehearsal dbt profiles must match the managed model workflow")
    migration_sources = [tables[row["logical_target"]] for row in migrations
                         if row.get("action") == "create_table" and row["logical_target"] in tables]
    if read_tables and (not managed or set(read_checks) != set(read_tables)
                        or any(status != "readable" and not (
                              status == "after_migration" and read_tables[name] in migration_sources
                        ) for name, status in read_checks.items())):
        raise ValueError("Rehearsal source tables require a verified read check in the approved target")
    migration_targets = {row["logical_target"] for row in migrations}
    if migrations and (not managed or any(row.get("dialect") not in {"postgres", "spark"} for row in migrations)
                       or not migration_targets <= tables.keys()):
        raise ValueError("Rehearsal migrations require an approved managed PostgreSQL or Spark/Iceberg target")
    model_outputs = {
        name for workflow in resources.get("studio_workflows", []) if (project := workflow.get("dbt_project"))
        for name, table in project.get("write_tables", {}).items()
        if table == tables.get(name) and table["connection"] == project["connection"]
        and table["table"] in workflow["models"]
    }
    if tables.keys() - migration_targets and (not managed or tables.keys() - migration_targets - model_outputs):
        raise ValueError("Rehearsal write tables require an approved migration or managed dbt model output")
    if {row["connection"] for row in [*tables.values(), *read_tables.values(), *profiles.values()]} != set(connections):
        raise ValueError("The rehearsal connections must match the verified source and target tables")
    endpoint = f"http://release-lab-fineract.{execution_namespace(stage, namespace)}.svc.cluster.local:8080"
    if service["url"].rstrip("/") != endpoint:
        raise ValueError("The rehearsal credential may only be sent to this environment's mock service")
    return {"id": plan["id"], "revision": plan["config_revision"], "sha256": plan["config_sha256"],
            "url": service["url"], "read_checks": read_checks,
            **({"credential": secret} if secret else {}),
            "migrations": [{"id": row["id"], "definition_sha256": row["definition_sha256"]} for row in migrations]}


def build_bundle(stage, tag, manifest_path, config_path, verified, policies, current_values,
                 promotion=None, resource_plan=None, studio_release=None, package=None, *, namespace=None,
                 target_resources=None):
    namespace = execution_namespace(stage, namespace)
    snapshot, files = read_snapshot(stage, tag, manifest_path, config_path, verified, promotion, studio_release,
                                    package, namespace=namespace)
    binding = prepare_resource_binding(stage, snapshot, verified, files, resource_plan,
                                       managed=studio_release is not None, namespace=namespace, target_resources=target_resources)
    existing = current_values.get("orchestration") or {}
    if not existing.get("enabled") or not existing.get("settingsSecret") or not existing.get("nativeClientSecret"):
        raise ValueError("Prepare the isolated target's native execution runtime first")
    generation = current_values.get("generation")
    if type(generation) is not int or not 1 <= generation < 999999999:
        raise ValueError("Expected the active execution generation")

    dags = verified.get("dags")
    dag_digests = verified.get("dag_source_sha256")
    if (not isinstance(dags, dict) or not dags or not isinstance(dag_digests, dict)
            or set(dags.values()) != set(dag_digests) or set(dags.values()) != set(policies)):
        raise ValueError("Target execution policy must cover exactly the verified DAGs")

    release = {
        "tag": snapshot["tag"], "commit": snapshot["commit"],
        "manifest_sha256": snapshot["manifest_sha256"], "configuration_sha256": snapshot["configuration_sha256"],
        "dependency_sha256": verified["dependency_sha256"],
    }
    if binding:
        release["configuration_sha256"] = digest(canonical({
            "local_configuration": release["configuration_sha256"],
            "studio_revision": binding["revision"], "studio_configuration": binding["sha256"],
        }))
    if studio_release is not None:
        if (set(studio_release) != {"request_id", "resource_plan_id", "operation"}
                or not all(receipt_id(value) for value in studio_release.values())
                or binding is None or binding["id"] != studio_release["resource_plan_id"]):
            raise ValueError("Managed publishing requires the approved Studio resource plan and operation")
        release["studio_release"] = studio_release
    sources, catalog = {}, {}
    for path, dag_id in sorted(dags.items()):
        match = SOURCE_PATH.fullmatch(path)
        if not match:
            raise ValueError("Each native DAG must use a valid Python path under airflow/dags")
        source_path = match[1]
        # Keep root DAG keys stable and use a path-derived ConfigMap key for nested DAGs.
        filename = f"studio_nested_{digest(source_path.encode())}.py" if "/" in source_path else source_path
        if filename in sources:
            raise ValueError("Two native DAGs would use the same published filename")
        source = git("show", f"{snapshot['commit']}:{path}") if package is None else package[1].get(path, b"")
        if digest(source) != files.get(path) or digest(source) != dag_digests.get(dag_id):
            raise ValueError(f"Source digest changed for {path}")
        sources[filename] = read_dag(source, path, dag_id)
        policy = policies[dag_id]
        if (set(policy) != {"project_id", "role", "pool"}
                or type(policy["project_id"]) is not int or policy["project_id"] <= 0
                or not isinstance(policy["role"], str) or not ROLE.fullmatch(policy["role"])
                or not isinstance(policy["pool"], str) or not POOL.fullmatch(policy["pool"])):
            raise ValueError(f"Invalid environment-local execution policy for {dag_id}")
        catalog[dag_id] = {**policy, "filename": filename, "sha256": digest(source), "release": release}

    catalog_data = canonical(catalog).decode()
    if len(catalog_data.encode()) + sum(len(value.encode()) for value in sources.values()) > 900000:
        raise ValueError("Candidate exceeds the immutable ConfigMap bundle size")
    prefix = "release-" + digest(catalog_data.encode())[:24]

    def config(suffix, data):
        return {"apiVersion": "v1", "kind": "ConfigMap", "immutable": True,
                "metadata": {"name": f"{prefix}-{suffix}", "namespace": namespace,
                             "labels": {"studio.datastrato.com/environment-id": verified["env_id"]}},
                "data": data}

    values = {"generation": generation + 1,
              "orchestration": {**existing, "catalogConfigMap": f"{prefix}-catalog",
                                "dagsConfigMap": f"{prefix}-dags", "dagFiles": sorted(sources)}}
    configmaps = [config("catalog", {"catalog.json": catalog_data}), config("dags", sources)]
    if binding:
        configmaps.append(config("resources", {"LAB_FINERACT_URL": binding["url"]}))
        binding["configmap"] = configmaps[-1]["metadata"]["name"]
    return {
        "namespace": namespace, "release": release,
        "resource_binding": binding, "previous_catalog": existing.get("catalogConfigMap"),
        "configmaps": {"apiVersion": "v1", "kind": "List",
                       "items": configmaps},
        "values_overrides": values,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("stage", choices=("uat", "prod"))
    cli.add_argument("tag")
    cli.add_argument("--manifest", required=True, type=Path)
    cli.add_argument("--configuration", required=True, type=Path)
    cli.add_argument("--studio-preflight", required=True, type=Path)
    cli.add_argument("--policies", required=True, type=Path)
    cli.add_argument("--current-values", required=True, type=Path)
    cli.add_argument("--promotion", type=Path)
    cli.add_argument("--resource-plan", type=Path)
    args = cli.parse_args()
    def data(path):
        return json.loads(path.read_bytes())
    print(canonical(build_bundle(args.stage, args.tag, args.manifest, args.configuration,
                                 data(args.studio_preflight), data(args.policies), data(args.current_values),
                                 data(args.promotion) if args.promotion else None,
                                 data(args.resource_plan) if args.resource_plan else None)).decode(), end="")
