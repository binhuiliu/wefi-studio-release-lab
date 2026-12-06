"""Obtain stage approval from Studio and write a verified Airflow publication plan."""

import argparse
import io
import json
import re
import zipfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from manifest import canonical, digest, preflight
from target_bundle import build_bundle, execution_namespace, receipt_id


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Studio:
    def __init__(self, base, token_file, project):
        url = urlsplit(base)
        if (url.scheme not in {"http", "https"} or url.username or url.password or url.query or url.fragment
                or not url.hostname or (url.scheme == "http" and url.hostname not in {"localhost", "127.0.0.1", "::1"})):
            raise ValueError("Use HTTPS or a local authenticated Studio port-forward")
        self.base = base.rstrip("/")
        self.opener = build_opener(NoRedirect())
        self.token = token_file.read_text().strip()
        if not self.token:
            raise ValueError("Studio token file is empty")
        self.query = "?" + urlencode({"project_id": project})

    def call(self, path, data=None, *, release_flow=False, mode=None, timeout=60):
        section = "release-flow" if release_flow else "native-release"
        return self._call(f"{section}/{path}", data, mode=mode, timeout=timeout)

    def environment_resources(self):
        return self._call("environment-resources")

    def _call(self, path, data=None, *, mode=None, timeout=60):
        query = self.query + ("&" + urlencode({"mode": mode}) if mode is not None else "")
        req = Request(self.base + "/orchestration/" + path + query,
                      data=json.dumps(data).encode() if data is not None else None,
                      headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        try:
            with self.opener.open(req, timeout=timeout) as response:
                doc = json.loads(response.read())
        except HTTPError as error:
            raise ValueError(f"Studio rejected {path} (HTTP {error.code})") from None
        except (URLError, TimeoutError):
            raise ValueError(f"Studio is unavailable for {path}") from None
        if str(doc.get("code")) != "0":
            raise ValueError(f"Studio rejected {path} (code {doc.get('code')})")
        return doc["data"]

    def target_package(self, request_id, env_id, *, git_snapshot=False):
        artifact = "git-snapshot" if git_snapshot else "package"
        route = f"requests/{request_id}/targets/{env_id}/{artifact}"
        req = Request(self.base + "/orchestration/release-flow/" + route + self.query,
                      headers={"Authorization": f"Bearer {self.token}", "Accept": "application/zip"})
        try:
            with self.opener.open(req, timeout=60) as response:
                data = response.read(36 * 1024 * 1024 + 1)
                return data, response.headers["X-Release-Package-SHA256"]
        except HTTPError as error:
            raise ValueError(f"Studio rejected the target package (HTTP {error.code})") from None
        except (URLError, TimeoutError):
            raise ValueError("The target package is unavailable") from None


def read_target_package(payload, sha256, release, *, git_snapshot=False):
    if not re.fullmatch(r"[0-9a-f]{64}", sha256 or "") or len(payload) > 36 * 1024 * 1024 or digest(payload) != sha256:
        raise ValueError("Target package checksum does not match")
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            entries = archive.infolist()
            sizes = {entry.filename: entry.file_size for entry in entries}
            if len(sizes) != len(entries) or len(entries) > 4098 or sum(sizes.values()) > 34 * 1024 * 1024:
                raise ValueError("Invalid target package inventory")
            raw = archive.read("manifest.json")
            manifest = json.loads(raw)
            if (raw != canonical(manifest) or digest(raw) != release["manifest_sha256"]
                    or manifest["tag"] != release["tag"] or manifest["commit"] != release["commit"]):
                raise ValueError("The target package does not match the approved release")
            files = manifest["files"]
            metadata = {"manifest.json"} if git_snapshot else {"manifest.json", "manifest.ed25519"}
            if set(sizes) != metadata | {f"project/{name}" for name in files}:
                raise ValueError("The target package is missing an approved file or contains extra files")
            sources = {name: archive.read(f"project/{name}") for name in files}
            if any(digest(content) != files[name] for name, content in sources.items()):
                raise ValueError("A target package file does not match its approved digest")
    except (zipfile.BadZipFile, KeyError, UnicodeError, NotImplementedError, RuntimeError):
        raise ValueError("Cannot read the approved target package") from None
    return manifest, sources


def verified_dag_paths(manifest, dag_sources):
    paths = {
        checksum: path for path, checksum in manifest["files"].items()
        if re.fullmatch(r"airflow/dags/[^/]+\.py", path)
    }
    if set(paths) != set(dag_sources.values()) or len(paths) != len(dag_sources):
        raise ValueError("Stored DAG sources differ from the approved release plan")
    return {paths[checksum]: dag for dag, checksum in dag_sources.items()}


def approved_resources(client, plan):
    if not plan or not plan["resources"].get("secrets"):
        return None
    rows = [row for row in client.environment_resources()["items"] if row["env_id"] == plan["env_id"]]
    if len(rows) != 1:
        raise ValueError("The approved environment configuration is unavailable")
    row = rows[0]
    raw = json.dumps(row["resources"], sort_keys=True, separators=(",", ":")).encode()
    if (row["revision"] != plan["config_revision"]
            or row["sha256"] != plan["config_sha256"] or digest(raw) != row["sha256"]):
        raise ValueError("The approved environment configuration has changed")
    return row["resources"]


def prepare(client, stage, tag, manifest_path, configuration, policies, current_values, *, workflow=None,
            namespace=None, environment_id=None):
    target_env = environment_id if workflow and environment_id else client.call("targets").get(stage)
    if not target_env:
        raise ValueError("Studio project is not bound to this environment")
    if workflow:
        request_id, operation = workflow
        if not receipt_id(request_id) or not receipt_id(operation):
            raise ValueError("A managed release requires a request and an operation UUID")
        path = f"requests/{request_id}/targets/{target_env}/preflight"
        result = client.call(path, release_flow=True)
        legacy = "request" not in result
        if legacy:
            result = client.call(path, {}, release_flow=True)
        request = result["request"]
        resource_plan = result["resource_plan"]
        stage_key = resource_plan["stage"]
        proof = request["stages"].get(stage_key, {})
        if (request["id"] != request_id or resource_plan.get("env_id") != target_env
                or proof.get("resource_plan_id") != resource_plan["id"]
                or not proof.get("approved_by")):
            raise ValueError("Approve the exact managed release resource plan in Studio before publication")
        verified = {"id": resource_plan["id"], "stage": stage, "env_id": target_env,
                    **request["release"], "dag_source_sha256": proof["dag_source_sha256"]}
        provenance = {"request_id": request_id, "resource_plan_id": resource_plan["id"], "operation": operation}
        if resource_plan["stage"] != stage:
            # The destination binding was verified by ID. The local adapter uses its configured environment name.
            resource_plan = {**resource_plan, "stage": stage}
        policy = next(row for row in request["flow"]["transitions"] if row["target"] == stage_key)
        channel = policy["channel"]
        package = None
        if channel in {"offline", "object_storage"}:
            package = read_target_package(*client.target_package(request_id, target_env), request["release"])
        elif not legacy:
            package = read_target_package(
                *client.target_package(request_id, target_env, git_snapshot=True),
                request["release"], git_snapshot=True,
            )
        verified["dags"] = result["dags"] if legacy else verified_dag_paths(package[0], proof["dag_source_sha256"])
        plan = build_bundle(stage, tag, manifest_path, configuration, verified, policies, current_values,
                            resource_plan=resource_plan, studio_release=provenance, package=package, namespace=namespace,
                            target_resources=approved_resources(client, resource_plan))
        plan["deployment_mode"] = policy.get("deploy", "manual")
        plan["managed_workflows"] = bool(resource_plan["resources"].get("studio_workflows"))
        return plan
    if manifest_path is None:
        raise ValueError("A Git release requires its expected manifest")
    snapshot = preflight(tag, manifest_path, configuration,
                         expected_identity=execution_namespace(stage, namespace).removeprefix("studio-"))
    if snapshot["environment"] != stage:
        raise ValueError("Target configuration does not match the approved stage")
    reference = {field: snapshot[field] for field in ("tag", "commit", "manifest_sha256")}
    verified = client.call(f"preflight/{stage}", reference)
    if verified.get("env_id") != target_env:
        raise ValueError("Studio target changed while checking the release")
    approved = client.call("promotion-check/prod", reference) if stage == "prod" else None
    files = json.loads(manifest_path.read_bytes())["files"]
    resource_plan = (
        client.call(f"resource-plan/{stage}", reference) if "studio/release-resources.json" in files else None
    )
    return build_bundle(stage, tag, manifest_path, configuration, verified, policies, current_values, approved,
                        resource_plan, namespace=namespace, target_resources=approved_resources(client, resource_plan))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("stage", choices=("uat", "prod"))
    cli.add_argument("tag")
    cli.add_argument("--studio-api", required=True)
    cli.add_argument("--studio-token-file", required=True, type=Path)
    cli.add_argument("--project", required=True, type=int)
    cli.add_argument("--manifest", required=True, type=Path)
    cli.add_argument("--configuration", required=True, type=Path)
    cli.add_argument("--policies", required=True, type=Path)
    cli.add_argument("--current-values", required=True, type=Path)
    cli.add_argument("--output-directory", required=True, type=Path)
    args = cli.parse_args()
    try:
        policies = json.loads(args.policies.read_bytes())
        if any(policy.get("project_id") != args.project for policy in policies.values()):
            raise ValueError("All target policies must belong to the selected Studio project")
        plan = prepare(Studio(args.studio_api, args.studio_token_file, args.project), args.stage, args.tag,
                       args.manifest, args.configuration, policies, json.loads(args.current_values.read_bytes()))
        args.output_directory.mkdir(mode=0o700)
        for name, value in (("release-plan.json", plan), ("publication.json", plan["configmaps"]),
                            ("helm-overrides.json", plan["values_overrides"])):
            (args.output_directory / name).write_bytes(canonical(value))
    except (ValueError, OSError) as error:
        cli.exit(1, f"{error}\n")
