"""Exercise release rendering against real Git commits and immutable tags."""

from contextlib import chdir
import io
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, call, patch
from uuid import uuid4
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from manifest import canonical, digest, manifest
from target_bundle import build_bundle, prepare_resource_binding
from studio_target import approved_resources, prepare, verified_dag_paths


class TargetBundleTests(TestCase):
    def setUp(self):
        self.repo = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(chdir(self.repo))
        self.git("init", "-b", "main")
        self.dag_file = Path("airflow/dags/a.py")
        self.dag_file.parent.mkdir(parents=True)
        self.dag_file.write_text('DAG(dag_id="native.a")\n')
        Path("requirements.lock").write_text("fixtures==1.0.0\n")
        self.checkpoint("release-first")
        self.dag_file.write_text('DAG(dag_id="native.a")\n# second release\n')
        self.checkpoint("release-second")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.values = {"generation": 2, "orchestration": {
            "enabled": True, "catalogConfigMap": "standby", "settingsSecret": "environment-settings",
            "nativeClientSecret": "environment-client",
        }}
        self.policies = {"native.a": {"project_id": 99, "role": "Native_Fixture", "pool": "native_fixture"}}

    def test_resource_binding_rejects_cross_environment_urls_and_pins_configuration(self):
        source = {"tag": "release-first", "commit": "a" * 40, "manifest_sha256": "b" * 64}
        files = {"studio/release-resources.json": "c" * 64}
        verified = {"env_id": "842"}
        plan = {
            **source, "stage": "uat", "env_id": "842",
            "id": str(uuid4()), "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            "resources": {"services": {"fineract_api": {"url": "https://unrelated.example", "credential": None}}},
        }
        with self.assertRaisesRegex(ValueError, "only be sent"):
            prepare_resource_binding("uat", source, verified, files, plan)
        endpoint = "http://release-lab-fineract.studio-release-lab-uat.svc.cluster.local:8080"
        plan["resources"]["services"]["fineract_api"]["url"] = endpoint
        binding = prepare_resource_binding("uat", source, verified, files, plan)
        self.assertEqual(binding["url"], endpoint)
        self.assertEqual(binding["revision"], plan["config_revision"])

    def test_fineract_secret_comes_from_the_exact_approved_target_configuration(self):
        source = {"tag": "release-first", "commit": "a" * 40, "manifest_sha256": "b" * 64}
        service = {"url": "http://release-lab-fineract.studio-release-lab-uat.svc.cluster.local:8080",
                   "credential": "fineract_auth"}
        uid = str(uuid4())
        resources = {"services": {"fineract_api": service}, "secrets": {"fineract_auth": {
            "provider": "kubernetes", "name": "fineract-credential", "key": "token", "version": uid}}}
        checksum = digest(json.dumps(resources, sort_keys=True, separators=(",", ":")).encode())
        plan = {**source, "stage": "uat", "env_id": "842", "id": str(uuid4()),
                "config_revision": str(uuid4()), "config_sha256": checksum, "resources": {
                    "services": resources["services"],
                    "secrets": {"fineract_auth": {"provider": "kubernetes", "configured": True}}}}
        row = {"env_id": "842", "revision": plan["config_revision"], "sha256": checksum, "resources": resources}
        studio = Mock()
        studio.environment_resources.return_value = {"items": [{**row, "env_id": "843"}, row]}
        resolved = approved_resources(studio, plan)
        files = {"studio/release-resources.json": "c" * 64}
        binding = prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, target_resources=resolved)
        self.assertEqual(binding["credential"], {"name": "fineract-credential", "key": "token", "uid": uid})

        row["revision"] = str(uuid4())
        with self.assertRaisesRegex(ValueError, "configuration has changed"):
            approved_resources(studio, plan)
        resources["secrets"]["fineract_auth"]["version"] = "latest"
        with self.assertRaisesRegex(ValueError, "immutable Kubernetes UID"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, target_resources=resources)

    def test_managed_source_binding_requires_the_target_read_receipt(self):
        source = {"tag": "release-first", "commit": "a" * 40, "manifest_sha256": "b" * 64}
        plan = {
            **source, "stage": "uat", "env_id": "842",
            "id": str(uuid4()), "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            "resources": {
                "services": {"fineract_api": {
                    "url": "http://release-lab-fineract.studio-release-lab-uat.svc.cluster.local:8080",
                }},
                "read_tables": {"ods.release_input": {"connection": "read_db"}},
                "connections": {"read_db": {"connection_id": "55"}},
                "read_checks": {"ods.release_input": "unchecked"},
            },
        }
        files = {"studio/release-resources.json": "c" * 64}
        with self.assertRaisesRegex(ValueError, "verified read check"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        plan["resources"]["read_checks"]["ods.release_input"] = "readable"
        binding = prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        self.assertEqual(binding["read_checks"], {"ods.release_input": "readable"})

    def test_dbt_profile_and_deferred_read_must_match_the_reviewed_target(self):
        source = {"tag": "release-first", "commit": "a" * 40, "manifest_sha256": "b" * 64}
        target = {"connection": "model_db", "table": "customer", "schema": "uat"}
        plan = {
            **source, "stage": "uat", "env_id": "842",
            "id": str(uuid4()), "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            "resources": {
                "services": {"fineract_api": {
                    "url": "http://release-lab-fineract.studio-release-lab-uat.svc.cluster.local:8080",
                }},
                "connections": {"model_db": {"connection_id": "44"}},
                "dbt_profiles": {"models": {"target": "uat", "connection": "model_db"}},
                "studio_workflows": [{"dbt_project": {"profile": "models", "target": "uat", "connection": "model_db"}}],
                "variables": {"region": "uat"}, "read_tables": {"ods.customer": target},
                "write_tables": {"ods.customer": target}, "read_checks": {"ods.customer": "after_migration"},
                "sql_migrations": [{"id": "create", "definition_sha256": "a" * 64, "action": "create_table",
                                   "dialect": "postgres", "logical_target": "ods.customer"}],
            },
        }
        files = {"studio/release-resources.json": "c" * 64}
        binding = prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        self.assertEqual(binding["read_checks"], {"ods.customer": "after_migration"})
        resources = plan["resources"]
        spark_output = {"connection": "spark_db", "table": "spark_result", "schema": "spark_uat"}
        resources["connections"]["spark_db"] = {"connection_id": "45"}
        resources["dbt_profiles"]["spark_models"] = {"target": "uat", "connection": "spark_db"}
        resources["write_tables"]["ads.spark_result"] = spark_output
        spark_project = {"profile": "spark_models", "target": "uat", "connection": "spark_db",
                         "write_tables": {"ads.spark_result": spark_output}}
        resources["studio_workflows"].append({"models": ["spark_result"], "dbt_project": spark_project})
        binding = prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        self.assertEqual([item["id"] for item in binding["migrations"]], ["create"])
        spark_migration = {"id": "create_iceberg", "definition_sha256": "e" * 64, "action": "create_table",
                           "dialect": "spark", "logical_target": "ods.customer_iceberg"}
        resources["write_tables"]["ods.customer_iceberg"] = {
            "connection": "spark_db", "catalog": "iceberg", "schema": "spark_uat", "table": "customer_iceberg",
        }
        resources["sql_migrations"].append(spark_migration)
        binding = prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        self.assertEqual([item["id"] for item in binding["migrations"]], ["create", "create_iceberg"])
        spark_migration["dialect"] = "mysql"
        with self.assertRaisesRegex(ValueError, "approved managed PostgreSQL or Spark/Iceberg target"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        resources["sql_migrations"].pop()
        del resources["write_tables"]["ods.customer_iceberg"]
        spark_project["write_tables"] = {}
        with self.assertRaisesRegex(ValueError, "approved migration or managed dbt model output"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        spark_project["write_tables"] = {"ads.spark_result": spark_output}
        plan["resources"]["read_tables"]["ods.customer"] = {**target, "schema": "other"}
        with self.assertRaisesRegex(ValueError, "verified read check"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)
        plan["resources"]["dbt_profiles"]["models"]["target"] = "prod"
        with self.assertRaisesRegex(ValueError, "match the managed model"):
            prepare_resource_binding("uat", source, {"env_id": "842"}, files, plan, managed=True)

    def test_separate_namespace_accepts_only_its_own_mock_endpoint(self):
        namespace = "studio-release-lab-independent-prod"
        source = {"tag": "release-first", "commit": "a" * 40, "manifest_sha256": "b" * 64}
        verified = {"env_id": "842"}
        endpoint = f"http://release-lab-fineract.{namespace}.svc.cluster.local:8080"
        plan = {
            **source, "stage": "prod", "env_id": "842", "id": str(uuid4()),
            "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            "resources": {"services": {"fineract_api": {"url": endpoint, "credential": None}}},
        }
        files = {"studio/release-resources.json": "c" * 64}
        self.assertEqual(prepare_resource_binding("prod", source, verified, files, plan, namespace=namespace)["url"], endpoint)
        with self.assertRaisesRegex(ValueError, "only be sent"):
            prepare_resource_binding("prod", source, verified, files, plan)

    def test_publication_configuration_identity_matches_independent_namespace(self):
        namespace = "studio-release-lab-independent-uat"
        manifest, config, verified, _ = self.fixture("uat", "release-first")
        profile = json.loads(config.read_bytes())
        profile["identity"] = "release-lab-independent-uat"
        config.write_bytes(canonical(profile))
        bundle = build_bundle("uat", "release-first", manifest, config, verified, self.policies, self.values,
                              namespace=namespace)
        self.assertEqual(bundle["namespace"], namespace)
        self.assertTrue(all(x["metadata"]["namespace"] == namespace for x in bundle["configmaps"]["items"]))
        with self.assertRaisesRegex(ValueError, "Invalid environment identity"):
            build_bundle("uat", "release-first", manifest, config, verified, self.policies, self.values)

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "user.name=Release Fixture", "-c", "user.email=fixture@example.invalid", *args],
            stderr=subprocess.DEVNULL, text=True,
        ).strip()

    def checkpoint(self, tag):
        self.git("add", ".")
        self.git("commit", "-m", tag)
        self.git("tag", "-a", tag, "-m", tag)

    def fixture(self, stage, tag):
        data = manifest(tag)
        expected = Path(f"{stage}-{tag}.json")
        expected.write_bytes(canonical(data))
        configuration = Path(f"{stage}.json")
        configuration.write_bytes(canonical({"environment": stage, "identity": f"release-lab-{stage}",
                                             "fineract_secret_ref": f"{stage}-fineract",
                                             "dfbm_secret_ref": f"{stage}-dfbm"}))
        verified = {key: data[key] for key in ("tag", "commit")}
        verified.update(id=str(uuid4()), stage=stage, env_id="20" if stage == "uat" else "21",
                        manifest_sha256=digest(canonical(data)), dependency_sha256=data["files"]["requirements.lock"],
                        dags={str(self.dag_file): "native.a"}, dag_source_sha256={"native.a": data["files"][str(self.dag_file)]})
        promotion = {key: verified[key] for key in ("tag", "commit", "manifest_sha256", "dependency_sha256", "env_id")}
        promotion.update(approval_id=str(uuid4()), prod_source_id=verified["id"])
        return expected, configuration, verified, promotion

    def test_nested_dags_preserve_git_paths_and_get_distinct_mount_keys(self):
        original = self.dag_file
        self.dag_file = original.parent / "风控" / original.name
        self.dag_file.parent.mkdir()
        original.rename(self.dag_file)
        sibling = original.parent / "产品" / original.name
        sibling.parent.mkdir()
        sibling.write_text('DAG(dag_id="native.b")\n')
        self.checkpoint("release-nested")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        expected, config, verified, _ = self.fixture("uat", "release-nested")
        manifest_data = json.loads(expected.read_bytes())
        verified["dag_source_sha256"]["native.b"] = manifest_data["files"][str(sibling)]
        verified["dags"] = verified_dag_paths(manifest_data, verified["dag_source_sha256"])
        self.assertEqual(verified["dags"], {str(self.dag_file): "native.a", str(sibling): "native.b"})
        policies = {**self.policies, "native.b": self.policies["native.a"]}
        bundle = build_bundle("uat", "release-nested", expected, config, verified, policies, self.values)
        names = bundle["values_overrides"]["orchestration"]["dagFiles"]
        self.assertEqual(len(set(names)), 2)
        self.assertTrue(all(name.startswith("studio_nested_") and "/" not in name for name in names))
        catalog = json.loads(bundle["configmaps"]["items"][0]["data"]["catalog.json"])
        self.assertEqual(catalog["native.a"]["filename"], f"studio_nested_{digest('风控/a.py'.encode())}.py")
        self.assertEqual(catalog["native.b"]["filename"], f"studio_nested_{digest('产品/a.py'.encode())}.py")

    def test_rollback_to_prior_tag_reuses_the_same_immutable_bundle(self):
        inputs = self.fixture("uat", "release-first")
        first = build_bundle("uat", "release-first", *inputs[:3], self.policies, self.values)
        second = build_bundle("uat", "release-second", *self.fixture("uat", "release-second")[:3],
                              self.policies, first["values_overrides"])
        rollback = build_bundle("uat", "release-first", *inputs[:3], self.policies, second["values_overrides"])
        self.assertEqual(first["configmaps"], rollback["configmaps"])
        self.assertNotEqual(first["release"]["commit"], second["release"]["commit"])
        self.assertEqual(rollback["values_overrides"]["generation"], 5)
        self.assertEqual(rollback["values_overrides"]["orchestration"]["settingsSecret"], "environment-settings")
        self.assertTrue(all(item["immutable"] for item in rollback["configmaps"]["items"]))

    def test_prod_approval_matches_exact_target_and_snapshot(self):
        expected, config, verified, approved = self.fixture("prod", "release-second")
        with self.assertRaisesRegex(ValueError, "PROD promotion check"):
            build_bundle("prod", "release-second", expected, config, verified, self.policies, self.values)
        with self.assertRaisesRegex(ValueError, "does not match"):
            build_bundle("prod", "release-second", expected, config, verified, self.policies, self.values,
                         {**approved, "env_id": "20"})
        prod = build_bundle("prod", "release-second", expected, config, verified, self.policies, self.values, approved)
        uat = build_bundle("uat", "release-second", *self.fixture("uat", "release-second")[:3],
                           self.policies, self.values)
        for key in ("tag", "commit", "manifest_sha256", "dependency_sha256"):
            self.assertEqual(uat["release"][key], prod["release"][key])
        self.assertNotEqual(uat["release"]["configuration_sha256"], prod["release"]["configuration_sha256"])
        self.assertEqual(prod["namespace"], "studio-release-lab-prod")

    def test_studio_client_reads_live_prod_approval_before_emitting_a_plan(self):
        expected, config, verified, approved = self.fixture("prod", "release-second")
        client = Mock()
        client.call.side_effect = [{"uat": "20", "prod": "21"}, verified, approved]
        result = prepare(client, "prod", "release-second", expected, config, self.policies, self.values)
        reference = {key: verified[key] for key in ("tag", "commit", "manifest_sha256")}
        self.assertEqual(client.call.call_args_list, [
            call("targets"), call("preflight/prod", reference), call("promotion-check/prod", reference),
        ])
        self.assertEqual(result["release"]["tag"], "release-second")

        client.call.side_effect = [{"uat": "20", "prod": "21"}, verified, ValueError("Approval unavailable")]
        with self.assertRaisesRegex(ValueError, "Approval unavailable"):
            prepare(client, "prod", "release-second", expected, config, self.policies, self.values)

    def test_moved_tag_and_unmerged_git_commit_are_rejected(self):
        expected, config, verified, _ = self.fixture("uat", "release-first")
        self.git("tag", "-f", "release-first", "HEAD")
        with self.assertRaisesRegex(ValueError, "differs from the Git tag"):
            build_bundle("uat", "release-first", expected, config, verified, self.policies, self.values)
        self.git("switch", "-c", "feature/unreviewed")
        self.dag_file.write_text('DAG(dag_id="native.a")\n# unreviewed\n')
        self.checkpoint("release-unreviewed")
        with self.assertRaisesRegex(ValueError, "outside the fetched integration branch"):
            build_bundle("uat", "release-unreviewed", *self.fixture("uat", "release-unreviewed")[:3],
                         self.policies, self.values)

    def test_managed_intermediate_route_uses_the_explicit_environment_binding(self):
        Path("studio").mkdir()
        Path("studio/release-resources.json").write_text('{"services":["fineract_api"]}')
        self.checkpoint("release-intermediate")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        expected, config, verified, _ = self.fixture("sit", "release-intermediate")
        request_id, operation, plan_id = (str(uuid4()) for _ in range(3))
        plan = {
            "id": plan_id, "stage": "integration_test", "env_id": "83",
            "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            **{key: verified[key] for key in ("tag", "commit", "manifest_sha256")},
            "resources": {"services": {"fineract_api": {
                "url": "http://release-lab-fineract.studio-release-lab-sit.svc.cluster.local:8080",
            }}},
        }
        release = {key: verified[key] for key in ("tag", "commit", "manifest_sha256", "dependency_sha256")}
        client = Mock()
        receipt = {"request": {
            "id": request_id, "release": release, "stages": {"integration_test": {
                "resource_plan_id": plan_id, "approved_by": "fixture-admin",
                "dag_source_sha256": verified["dag_source_sha256"],
            }},
            "flow": {"transitions": [{"target": "integration_test", "channel": "git"}]},
        }, "resource_plan": plan, "dags": verified["dags"]}
        client.call.side_effect = [{"resource_plan": plan}, receipt]
        bundle = prepare(client, "sit", "release-intermediate", expected, config, self.policies, self.values,
                         workflow=(request_id, operation), environment_id="83")
        self.assertEqual(bundle["release"]["studio_release"]["operation"], operation)
        self.assertTrue(all(item["metadata"]["labels"]["studio.datastrato.com/environment-id"] == "83"
                            for item in bundle["configmaps"]["items"]))
        client.call.assert_any_call(f"requests/{request_id}/targets/83/preflight", release_flow=True)
        self.assertFalse(any(call.args == ("targets",) for call in client.call.call_args_list))

        client.call.side_effect = [{"resource_plan": plan}, receipt]
        with self.assertRaisesRegex(ValueError, "Approve the exact"):
            prepare(client, "sit", "release-intermediate", expected, config, self.policies, self.values,
                    workflow=(request_id, operation), environment_id="84")

    def test_managed_publication_embeds_the_approved_operation(self):
        Path("studio").mkdir()
        Path("studio/release-resources.json").write_text('{"services":["fineract_api"]}')
        self.checkpoint("release-managed")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        expected, config, verified, _ = self.fixture("prod", "release-managed")
        request_id, operation = str(uuid4()), str(uuid4())
        plan_id = str(uuid4())
        plan = {
            **{key: verified[key] for key in ("tag", "commit", "manifest_sha256", "env_id")},
            "id": plan_id, "stage": "production", "config_revision": str(uuid4()), "config_sha256": "d" * 64,
            "resources": {"services": {"fineract_api": {
                "url": "http://release-lab-fineract.studio-release-lab-prod.svc.cluster.local:8080",
            }}},
        }
        receipt = {"id": request_id, "release": {
            key: verified[key] for key in ("tag", "commit", "manifest_sha256", "dependency_sha256")
        }, "stages": {"production": {"resource_plan_id": plan_id, "approved_by": "fixture-admin",
                                     "dag_source_sha256": verified["dag_source_sha256"]}},
                   "flow": {"transitions": [{"target": "production", "channel": "git"}]}}
        reply = {"request": receipt, "resource_plan": plan}
        client = Mock()
        client.call.side_effect = [{"prod": "21"}, {"resource_plan": plan}, {**reply, "dags": verified["dags"]}]
        bundle = prepare(client, "prod", "release-managed", expected, config, self.policies, self.values,
                         workflow=(request_id, operation))
        artifact = io.BytesIO()
        recorded = json.loads(expected.read_bytes())
        def write_archive(signed):
            artifact.seek(0)
            artifact.truncate()
            with zipfile.ZipFile(artifact, "w") as archive:
                archive.writestr("manifest.json", expected.read_bytes())
                if signed:
                    archive.writestr("manifest.ed25519", b"verified by Studio")
                for filename in recorded["files"]:
                    archive.writestr("project/" + filename, Path(filename).read_bytes())
            payload = artifact.getvalue()
            return payload, digest(payload)

        git_snapshot = write_archive(False)
        signed_package = write_archive(True)
        client.target_package.return_value = git_snapshot
        client.call.side_effect = [{"prod": "21"}, reply]
        with patch("manifest.git", side_effect=AssertionError("Unexpected Git lookup")), \
                patch("target_bundle.git", side_effect=AssertionError("Unexpected Git source lookup")), \
                patch("target_bundle.subprocess.run", side_effect=AssertionError("Unexpected Git ancestry lookup")):
            captured = prepare(client, "prod", "release-managed", None, config, self.policies, self.values,
                               workflow=(request_id, operation))
        self.assertEqual(captured, bundle)
        client.target_package.assert_called_once_with(request_id, "21", git_snapshot=True)
        client.target_package.reset_mock()
        client.target_package.return_value = signed_package
        receipt["flow"]["transitions"][0]["channel"] = "offline"
        client.call.side_effect = [{"prod": "21"}, reply]
        with patch("manifest.git", side_effect=AssertionError("Unexpected Git lookup")), \
                patch("target_bundle.git", side_effect=AssertionError("Unexpected Git source lookup")), \
                patch("target_bundle.subprocess.run", side_effect=AssertionError("Unexpected Git ancestry lookup")):
            offline = prepare(client, "prod", "release-managed", None, config, self.policies, self.values,
                              workflow=(request_id, operation))
        self.assertEqual(offline, bundle)
        client.target_package.assert_called_once_with(request_id, "21")
        provenance = {"request_id": request_id, "resource_plan_id": plan_id, "operation": operation}
        self.assertEqual(bundle["release"]["studio_release"], provenance)
        catalog = json.loads(bundle["configmaps"]["items"][0]["data"]["catalog.json"])
        self.assertEqual(catalog["native.a"]["release"]["studio_release"], provenance)
        client.call.assert_called_with(f"requests/{request_id}/targets/21/preflight", release_flow=True)
        receipt["stages"]["production"].pop("approved_by")
        client.call.side_effect = [{"prod": "21"}, reply]
        with self.assertRaisesRegex(ValueError, "Approve the exact"):
            prepare(client, "prod", "release-managed", expected, config, self.policies, self.values,
                    workflow=(request_id, operation))
