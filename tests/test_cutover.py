"""Check that publication preserves the pause across uncertain target mutations."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
from uuid import uuid4

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from cutover import CLUSTER_UID, PROJECT, STAGES, GkeTarget, deploy_next, mounted_matches, objects, publish, resource_env, retain_overlays


class TargetBindingTests(TestCase):
    def test_intermediate_runner_requires_an_explicit_environment_and_matching_labels(self):
        with self.assertRaisesRegex(ValueError, "explicit Studio environment ID"):
            GkeTarget("sit", "kubeconfig", "helm", "chart")
        with self.assertRaisesRegex(ValueError, "Invalid deployment environment name"):
            GkeTarget("sit.*", "kubeconfig", "helm", "chart", environment_id="83")
        target = GkeTarget("sit", "kubeconfig", "helm", "chart", environment_id="83")
        with patch.object(target, "run", side_effect=[CLUSTER_UID, json.dumps({"metadata": {"labels": {
            "studio-release-lab": "sit",
            "studio-release-lab-project": str(PROJECT),
            "studio-release-lab-environment": "83",
        }}})]):
            target.guard()
        with self.assertRaisesRegex(ValueError, "requires a managed release request"):
            publish(target, Mock(), (), Path("unused-journal"), apply=False, timeout=0)

    def test_independent_runner_requires_the_matching_cluster_namespace_binding(self):
        target = GkeTarget("prod", "kubeconfig", "helm", "chart", project_id=107, environment_id="81",
                           namespace="studio-release-lab-independent-prod")
        labels = {"studio-release-lab": "prod"}
        with patch.object(target, "run") as run:
            def observed():
                run.side_effect = [CLUSTER_UID, json.dumps({"metadata": {"labels": labels}})]

            observed()
            with self.assertRaisesRegex(ValueError, "another Studio project"):
                target.guard()
            labels.update({"studio-release-lab-project": "107", "studio-release-lab-environment": "81"})
            observed()
            target.guard()
            self.assertEqual(run.call_args.args[3], "studio-release-lab-independent-prod")

            former_target = GkeTarget("prod", "kubeconfig", "helm", "chart", project_id=PROJECT)
            with patch.object(former_target, "run",
                              side_effect=[CLUSTER_UID, json.dumps({"metadata": {"labels": labels}})]):
                with self.assertRaisesRegex(ValueError, "another Studio project"):
                    former_target.guard()


class NativePoolTests(TestCase):
    def test_checks_target_pools_once_and_reports_missing_and_disabled(self):
        target = GkeTarget("uat", "kubeconfig", "helm", "chart")
        catalog = {"native.first": {"pool": "ready"}, "native.second": {"pool": "ready"},
                   "native.third": {"pool": "disabled"}, "native.fourth": {"pool": "missing"}}
        plan = {"configmaps": {"items": [{"data": {"catalog.json": json.dumps(catalog)}}]}}
        with patch.object(target, "worker_python", return_value={"ready": -1, "disabled": 0}) as query:
            with self.assertRaisesRegex(ValueError, "missing or disabled on target: disabled, missing"):
                target.verify_native_pools(plan)
            query.assert_called_once()
            self.assertFalse(query.call_args.kwargs)
            self.assertIn("required_pools = ['disabled', 'missing', 'ready']", query.call_args.args[0])


class TargetSecretTests(TestCase):
    def test_only_the_immutable_owned_secret_with_the_expected_key_is_accepted(self):
        target = GkeTarget("uat", "kubeconfig", "helm", "chart")
        uid = str(uuid4())
        binding = {"configmap": "approved-resources", "credential": {
            "name": "fineract-uat", "key": "auth-token", "uid": uid,
        }}
        plan = {"resource_binding": binding}
        self.assertEqual(resource_env(binding)[1], {"name": "LAB_FINERACT_TOKEN", "valueFrom": {
            "secretKeyRef": {"name": "fineract-uat", "key": "auth-token"},
        }})
        observed = f"{uid}|true|{PROJECT}|{STAGES['uat']}|fineract|true"
        with patch.object(target, "run", return_value=observed) as run:
            target.verify_resource_secret(plan)
            self.assertEqual(run.call_args.args[1:6], ("get", "secret", "fineract-uat", "-n", target.namespace))
            self.assertIn('if index .data "auth-token"', run.call_args.args[-1])
            for invalid in (observed.replace(uid, str(uuid4())), observed.replace("|true|", "|false|", 1),
                            observed.replace(STAGES["uat"], STAGES["prod"]), observed[:-4] + "false"):
                run.return_value = invalid
                with self.assertRaisesRegex(ValueError, "Secret version is unavailable"):
                    target.verify_resource_secret(plan)


class RuntimeOverlayTests(TestCase):
    def test_preview_and_apply_can_reuse_the_same_target_without_a_stale_renderer(self):
        target = GkeTarget("uat", "kubeconfig", "helm", "chart")
        with TemporaryDirectory() as preview:
            target.retain_current_overlays("preview", Path(preview))
            old_renderer = Path(target.renderer[1])
            self.assertTrue(old_renderer.exists())
        with TemporaryDirectory() as apply:
            target.retain_current_overlays("apply", Path(apply))
            self.assertNotEqual(Path(target.renderer[1]), old_renderer)
            self.assertTrue(Path(target.renderer[1]).exists())
            self.assertEqual((Path(apply) / "active.yaml").read_text(), "apply")

    def test_cutover_preserves_reviewed_images_and_dp_log_service(self):
        log_host = {"name": "STUDIO_NATIVE_WORKSPACE_LOG_HOST", "value": "worker.sit.svc.cluster.local"}
        log_port = {"name": "STUDIO_NATIVE_WORKSPACE_LOG_PORT", "value": "8793"}

        def manifest(tag):
            def workload(name, containers):
                return {
                    "kind": "StatefulSet",
                    "metadata": {"name": name},
                    "spec": {"template": {"spec": {"containers": containers}}},
                }

            containers = [{"name": name, "image": f"{name}:{tag}"}
                          for name in ("agent", "dp-server", "scheduler", "worker")]
            containers[1]["env"] = [{"name": "POD_NAME", "value": tag}]
            if tag == "active":
                containers[1]["env"].extend([log_host, log_port])
            native = workload("studio-execution-native-worker", [{"name": "worker", "image": f"native:{tag}"}])
            native["spec"]["template"]["metadata"] = {"labels": {"studio-release-lab-worker": "sit"}} if tag == "active" else {}
            webserver = workload("studio-execution-native-webserver", [{"name": "webserver", "image": f"webserver:{tag}"}])
            webserver["kind"] = "Deployment"
            return yaml.safe_dump_all([workload("studio-execution", containers), native, webserver])

        merged = objects(retain_overlays(manifest("active"), manifest("chart")))
        containers = merged["StatefulSet", "studio-execution"]["spec"]["template"]["spec"]["containers"]
        self.assertEqual([c["image"] for c in containers], [
            "agent:chart", "dp-server:active", "scheduler:active", "worker:active",
        ])
        self.assertEqual(containers[1]["env"], [{"name": "POD_NAME", "value": "chart"}, log_host, log_port])
        native = merged["StatefulSet", "studio-execution-native-worker"]["spec"]["template"]["spec"]["containers"]
        self.assertEqual([c["image"] for c in native], ["native:active"])
        worker_template = merged["StatefulSet", "studio-execution-native-worker"]["spec"]["template"]
        self.assertEqual(worker_template["metadata"]["labels"]["studio-release-lab-worker"], "sit")
        webserver = merged["Deployment", "studio-execution-native-webserver"]["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(webserver["image"], "webserver:active")

    def test_preserves_only_laboratory_service_profile_mounts(self):
        def render(active):
            dp = {"name":"dp-server", "image":"dp-server:base", "env":[], "volumeMounts":[]}
            volumes = []
            if active:
                dp["env"].append({"name":"STUDIO_DEV_TRIAL_SERVICE_PROFILES_FILE","value":"/profile/profiles.json"})
                dp["env"].append({"name":"STUDIO_RELEASE_SERVICE_PROFILES_FILE","value":"/release/profiles.json"})
                dp["volumeMounts"] = [{"name":name, "mountPath":f"/{name}", "readOnly":True}
                                      for name in ("dev-trial-profile", "dev-trial-fineract-key",
                                                   "release-service-profiles", "release-service-credentials", "unrelated")]
                volumes = [{"name":"dev-trial-profile", "configMap":{"name":"profile"}},
                           {"name":"dev-trial-fineract-key", "secret":{"secretName":"fixture"}},
                           {"name":"release-service-profiles", "configMap":{"name":"profiles-v1"}},
                           {"name":"release-service-credentials", "projected":{"sources":[]}},
                           {"name":"unrelated", "emptyDir":{}}]
            execution = {"containers":[dp, {"name":"scheduler","image":"scheduler:base"},
                                       {"name":"worker","image":"worker:base"}], "volumes":volumes}
            native = {"containers":[{"name":"worker","image":"native:base"}]}
            return yaml.safe_dump_all([
                {"kind":"StatefulSet","metadata":{"name":name},"spec":{"template":{"spec":spec}}}
                for name,spec in (("studio-execution",execution),("studio-execution-native-worker",native))
            ])

        output = objects(retain_overlays(render(True), render(False)))
        spec = output["StatefulSet", "studio-execution"]["spec"]["template"]["spec"]
        expected = ["dev-trial-profile", "dev-trial-fineract-key", "release-service-profiles", "release-service-credentials"]
        self.assertEqual([item["name"] for item in spec["volumes"]], expected)
        self.assertEqual([item["name"] for item in spec["containers"][0]["volumeMounts"]], expected)
from manifest import digest


class CutoverTests(TestCase):
    def test_mounted_dags_allow_only_empty_removed_subpath_placeholders(self):
        expected = {"catalog": digest(b"catalog"), "dags": {"published.py": digest(b"published")}}
        actual = {**expected, "dags": {**expected["dags"], "standby.py": digest(b"")}}
        self.assertTrue(mounted_matches(actual, expected))
        actual["dags"]["standby.py"] = digest(b"stale executable")
        self.assertFalse(mounted_matches(actual, expected))
        actual["dags"] = {"published.py": digest(b"")}
        self.assertFalse(mounted_matches(actual, expected))

    def setUp(self):
        self.target = Mock(stage="uat", environment_id=STAGES["uat"])
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.values.return_value = {"generation": 3}
        self.target.deployed_revision.return_value = 9
        self.target.render.side_effect = ["baseline", "candidate"]
        self.target.airflow_state.return_value = {
            "active_runs": 0, "active_tasks": 0, "scheduled_soon": [],
        }
        self.target.studio_dag_pauses.return_value = {"11": False}
        self.plan = {"release": {"tag": "release-first"}, "configmaps": {"items": [
            {"metadata": {"labels": {"studio.datastrato.com/environment-id": "572537019553366016"}}},
        ]}, "values_overrides": {"generation": 4}}
        self.studio = Mock()
        self.studio.call.side_effect = lambda path, data: {
            **data, "state": "open" if path.endswith("resume") else "held", "pending_dispatches": 0,
        }
        self.journal = Path(self.enterContext(TemporaryDirectory())) / "journal"
        self.enterContext(patch("cutover.prepare", return_value=self.plan))
        self.enterContext(patch("cutover.objects", side_effect=lambda raw: {("fixture", "release"): {"manifest": raw}}))
        self.enterContext(patch("cutover.expected_changes"))

    def states(self):
        return [json.loads(row)["state"] for row in self.journal.read_text().splitlines()]

    def test_preview_has_no_cutover_or_cluster_write(self):
        self.assertEqual(publish(self.target, self.studio, (), self.journal, apply=False, timeout=0)["state"],
                         "validated")
        self.target.apply_maps.assert_called_once_with(self.plan, dry_run=True)
        self.target.upgrade.assert_not_called()
        self.target.verify_native_pools.assert_called_once_with(self.plan)
        self.studio.call.assert_not_called()
        self.assertFalse(self.journal.exists())

    def test_resume_only_after_live_manifest_and_runtime_verify(self):
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        self.assertEqual(result["state"], "open")
        self.assertEqual(self.states(), ["acquiring", "held", "upgrading", "verified", "open"])
        self.target.verify.assert_called_once_with(self.plan)
        self.assertEqual(self.studio.call.call_args.args, ("cutover/uat/resume", {"operation": result["operation"]}))

    def test_native_schedule_is_held_and_prior_pauses_restored_after_verification(self):
        old = {"native.daily": {"filename": "daily.py"},
               "native.retired": {"filename": "retired.py"}}
        incoming = {name: {"filename": filename, "sha256": "0" * 64, "release": {"tag": "release-first"}}
                    for name, filename in (("native.daily", "daily.py"), ("native.new", "new.py"))}
        self.plan["configmaps"]["items"][0]["data"] = {"catalog.json": json.dumps(incoming)}
        self.target.native_catalog.return_value = old
        idle = {"active_runs": 0, "active_tasks": 0, "scheduled_soon": []}
        self.target.airflow_state.side_effect = [{**idle, "scheduled_soon": ["native.daily"]}, idle, idle]
        snapshot = {"native.daily": False, "native.retired": True}
        trace = Mock()
        trace.attach_mock(self.target.native_dag_control, "control")
        trace.attach_mock(self.target.upgrade, "upgrade")
        trace.attach_mock(self.target.verify, "verify")
        trace.attach_mock(self.studio.call, "studio")
        self.target.native_dag_control.side_effect = [snapshot, True, True, True]
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        self.assertEqual(result["native_boundary"]["snapshot"], snapshot)
        self.assertEqual(result["native_boundary"]["restore"], {"native.daily": False, "native.new": True})
        checkpoints = [json.loads(row) for row in self.journal.read_text().splitlines()]
        self.assertEqual(checkpoints[-2]["native_boundary"]["restore"], result["native_boundary"]["restore"])
        actions = [call.args[0] if call[0] == "control" else call[0] for call in trace.mock_calls]
        self.assertEqual([action for action in actions if action != "studio"],
                         ["snapshot", "pause", "upgrade", "verify", "verify", "restore"])
        self.assertTrue(trace.mock_calls[-1].args[0].endswith("/resume"))

    def test_hold_pins_the_resource_plan_until_activation_is_verified(self):
        binding = {"id": "resource-plan-id", "revision": "resource-revision"}
        self.plan["resource_binding"] = binding
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        holds = [call.args[1] for call in self.studio.call.call_args_list if call.args[0].endswith("/hold")]
        self.assertTrue(holds)
        self.assertTrue(all(body["resource_plan_id"] == binding["id"] for body in holds))
        self.assertEqual(result["resource_config_revision"], binding["revision"])

    def test_api_deploy_stages_workflows_and_uses_the_configured_hold_handler(self):
        self.plan.update(deployment_mode="api", managed_workflows=True,
                         resource_binding={"id": "plan", "revision": "config"})
        self.studio.call.side_effect = lambda path, data, **_: {
            **data, "state": "open" if path.endswith("/resume") else "held", "pending_dispatches": 0,
        }
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0,
                         release_request_id="request", deployment_mode="api")
        self.assertEqual((result["deployment_mode"], result["state"]), ("api", "open"))
        calls = self.studio.call.call_args_list
        self.assertEqual([call.args[0].rsplit("/", 1)[-1] for call in calls[:3]],
                         ["stage-workflows", "register-workflows", "hold"])
        self.assertTrue(all(call.kwargs["mode"] == "api" for call in calls[:-1]))
        self.assertNotIn("mode", calls[-1].kwargs)
        self.target.upgrade.assert_called_once()

    def test_manual_runner_cannot_deploy_an_api_request(self):
        self.plan["deployment_mode"] = "api"
        with self.assertRaisesRegex(ValueError, "different deployment handler"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.studio.call.assert_not_called()
        self.target.upgrade.assert_not_called()

    def test_automatic_deploy_uses_the_queued_tag_plan_and_operation(self):
        operation, plan_id, request_id = (str(uuid4()) for _ in range(3))
        work = {"tag": "release-first", "request_id": request_id, "resource_plan_id": plan_id, "operation": operation}
        self.plan.update(deployment_mode="automatic", resource_binding={"id": plan_id, "revision": "config"})

        def studio(path, data=None, **options):
            if path.startswith("automatic-deployment/"):
                return {"deployment": work}
            self.assertEqual(data["operation"], operation)
            if path.endswith("/hold"):
                self.assertEqual(options["mode"], "automatic")
                return {**data, "state": "held", "pending_dispatches": 0}
            return {**data, "state": "open"}

        self.studio.call.side_effect = studio
        state = self.journal.parent
        result = deploy_next(self.target, self.studio, ("manifest", "configuration", {}), state, 0)
        self.assertEqual((result["operation"], result["state"]), (operation, "open"))
        self.assertTrue((state / f"{operation}.jsonl").is_file())
        self.target.upgrade.assert_called_once()

    def test_runner_replays_the_failure_report_before_resuming_the_same_journal(self):
        operation, plan_id, request_id = (str(uuid4()) for _ in range(3))
        work = {"tag": "release-first", "request_id": request_id, "resource_plan_id": plan_id,
                "operation": operation, "recovery_reporting": True}
        reports = []
        queued = True

        def studio(path, data=None, **options):
            nonlocal queued
            if path.startswith("automatic-deployment/"):
                return {"deployment": work if queued else None}
            self.assertTrue(path.endswith("/deployment-failure"), path)
            reports.append(data)
            if len(reports) == 1:
                raise ValueError("Response was lost")
            queued = False
            return {"failure_id": data["failure_id"]}

        def fail(target, client, inputs, journal, **values):
            journal.write_text(json.dumps({"state": "upgrading", "operation": operation,
                                           "release_request_id": request_id}) + "\n")
            raise ValueError("Helm interrupted")

        self.studio.call.side_effect = studio
        state = self.journal.parent
        with patch("cutover.publish", side_effect=fail) as run:
            with self.assertRaisesRegex(ValueError, "Response was lost"):
                deploy_next(self.target, self.studio, (), state, 0)
            outcome = deploy_next(self.target, self.studio, (), state, 0)
            self.assertEqual(outcome["state"], "recovery_required")
            self.assertEqual(reports[0], reports[1])
            self.assertEqual(deploy_next(self.target, self.studio, (), state, 0)["state"],
                             "waiting_for_approved_deployment")
            run.assert_called_once()
        queued = True
        with patch("cutover.publish", return_value={"operation": operation}) as resumed:
            deploy_next(self.target, self.studio, (), state, 0)
        self.assertEqual(resumed.call_args.args[3], state / f"{operation}.jsonl")
        self.assertEqual(resumed.call_args.kwargs["queued_deployment"], work)

    def test_scheduled_run_due_during_cutover_aborts_before_mutation(self):
        self.target.airflow_state.return_value["scheduled_soon"] = ["daily"]
        with self.assertRaisesRegex(ValueError, "schedule is due"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        self.target.upgrade.assert_not_called()
        self.target.apply_maps.assert_called_once_with(self.plan, dry_run=True)
        self.assertEqual(self.states()[-1], "aborted-before-upgrade")
        self.assertEqual(self.studio.call.call_args.args[0], "cutover/uat/resume")

    def test_ambiguous_upgrade_does_not_admit_new_dispatches(self):
        self.target.upgrade.side_effect = ValueError("Helm outcome unknown")
        with self.assertRaisesRegex(ValueError, "Helm outcome unknown"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        self.target.verify.assert_not_called()
        self.assertEqual(self.states()[-1], "upgrading")
        self.assertTrue(all(call.args[0].endswith("/hold") for call in self.studio.call.call_args_list))

    def test_recover_installed_release_before_workflow_activation_without_redeploying(self):
        self.target.align_studio_dags.side_effect = [ValueError("Scheduler unavailable"), None]
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        self.studio.call.side_effect = lambda path, data, **_: {
            **data, "state": "open" if path.endswith("resume") else "held", "pending_dispatches": 0,
            "workflow_activation_sha256": "a" * 64, "workflow_jobs": {"22": "new"}, "retiring_workflow_jobs": {},
        }
        with self.assertRaisesRegex(ValueError, "Scheduler unavailable"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(self.states()[-1], "upgrading")
        operation = json.loads(self.journal.read_text().splitlines()[-1])["operation"]
        self.target.values.return_value = {"generation": 4}
        self.target.manifest.side_effect = ["candidate", "candidate", "candidate"]
        self.target.render.side_effect = ["candidate", "unrelated"]
        with self.assertRaisesRegex(ValueError, "candidate differs from the recorded upgrade"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.target.manifest.side_effect = ["candidate", "candidate", "candidate"]
        self.target.render.side_effect = ["candidate", "candidate"]
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(result["operation"], operation)
        self.assertEqual(result["state"], "open")
        self.target.upgrade.assert_called_once()
        self.assertEqual(self.target.apply_maps.call_count, 2)

    def test_resume_after_helm_rollback_reuses_verified_migration_and_operation(self):
        migration = {"id": "create_customer", "definition_sha256": "a" * 64}
        self.plan.update(deployment_mode="automatic",
                         resource_binding={"id": "plan", "revision": "config", "migrations": [migration]})
        work = {"operation": str(uuid4()), "resource_plan_id": "plan"}
        self.target.upgrade.side_effect = [ValueError("Atomic upgrade rolled back"), None]
        migrations = []

        def respond(path, data, **_):
            if path.endswith("/migrate"):
                migrations.append(data["operation"])
                return {**data, "migrations": [{**migration, "state": "applied"}]}
            return {**data, "state": "open" if path.endswith("/resume") else "held",
                    "pending_dispatches": 0, "migrations_verified": bool(migrations)}

        self.studio.call.side_effect = respond
        options = {"apply": True, "timeout": 0, "release_request_id": "request",
                   "deployment_mode": "automatic", "queued_deployment": work}
        with self.assertRaisesRegex(ValueError, "Atomic upgrade rolled back"):
            publish(self.target, self.studio, (), self.journal, **options)
        self.assertEqual(self.states()[-1], "upgrading")
        self.assertFalse(any(call.args[0].endswith("/resume") for call in self.studio.call.call_args_list))

        self.target.deployed_revision.side_effect = ValueError("Helm has not settled")
        self.target.manifest.side_effect = ["baseline"]
        self.target.render.side_effect = ["baseline", "candidate"]
        with self.assertRaisesRegex(ValueError, "has not settled"):
            publish(self.target, self.studio, (), self.journal, **options)

        self.target.deployed_revision.side_effect = None
        self.target.deployed_revision.return_value = 11
        self.target.values.return_value = {"generation": 3, "unexpected_setting": True}
        self.target.manifest.side_effect = ["baseline"]
        self.target.render.side_effect = ["baseline", "candidate"]
        with self.assertRaisesRegex(ValueError, "original Helm baseline"):
            publish(self.target, self.studio, (), self.journal, **options)
        self.target.upgrade.assert_called_once()

        self.target.values.return_value = {"generation": 3}
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.render.side_effect = ["baseline", "candidate"]
        result = publish(self.target, self.studio, (), self.journal, **options)
        self.assertEqual(result["state"], "open")
        self.assertEqual(result["operation"], work["operation"])
        self.assertEqual(result["execution_generation"], 4)
        self.assertEqual(result["migrations"], [{**migration, "state": "applied"}])
        self.assertEqual(migrations, [work["operation"]])
        self.assertEqual(self.target.upgrade.call_count, 2)

    def test_resume_pins_the_airflow_job_switch_after_target_readback(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        proof = "a" * 64

        def respond(path, data, **_):
            if path.endswith("/resume"):
                self.target.studio_dag_pauses.assert_called_with({"11": "old"}, {"11": True}, require_idle=True)
                self.target.verify.assert_called_once_with(self.plan)
                self.target.align_studio_dags.assert_called_once_with({"22": "new"}, {"11": "old"}, 0)
                self.assertEqual(data["workflow_activation_sha256"], proof)
                return {**data, "state": "open"}
            return {**data, "state": "held", "pending_dispatches": 0, "pending_workflow_runs": 0,
                    "workflow_activation_sha256": proof, "workflow_jobs": {"22": "new"},
                    "retiring_workflow_jobs": {"11": "old"}}

        self.studio.call.side_effect = respond
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(result["workflow_jobs"], {"22": "new"})

    def test_retiring_dag_runs_to_completion_before_freeze_and_rechecks_concurrent_run(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        old = {"11": "old"}
        idle = {"active_runs": 0, "active_tasks": 0, "scheduled_soon": ["11"]}
        drained = {**idle, "scheduled_soon": []}
        self.target.airflow_state.side_effect = [
            {**idle, "active_runs": 1}, idle, idle, drained, drained,
        ]
        self.target.studio_dag_pauses.side_effect = [{"11": False}, None, {"11": True}]
        self.studio.call.side_effect = lambda path, data, **_: {
            **data, "state": "open" if path.endswith("resume") else "held", "pending_dispatches": 0,
            "pending_workflow_runs": 0, "workflow_activation_sha256": "a" * 64,
            "workflow_jobs": {"22": "new"}, "retiring_workflow_jobs": old,
        }
        original_state = self.target.airflow_state.side_effect

        def observe_activity():
            observation = next(original_state)
            if observation["active_runs"]:
                self.target.studio_dag_pauses.assert_called_once_with(old)
            return observation

        self.target.airflow_state.side_effect = observe_activity
        with patch("cutover.time.sleep"):
            result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=20, release_request_id="request")
        self.assertEqual(result["state"], "open")
        self.assertEqual(self.target.studio_dag_pauses.call_count, 3)
        self.target.studio_dag_pauses.assert_called_with(old, {"11": True}, require_idle=True)

    def test_unrelated_due_schedule_aborts_before_pausing_any_dag(self):
        self.target.airflow_state.return_value["scheduled_soon"] = ["unrelated-dag"]
        self.studio.call.side_effect = lambda path, data, **_: {
            **data, "state": "open" if path.endswith("resume") else "held",
            "pending_dispatches": 0, "workflow_activation_sha256": "a" * 64,
            "retiring_workflow_jobs": {"11": "old"},
        }
        with self.assertRaisesRegex(ValueError, "schedule is due"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        calls = [item.args for item in self.target.studio_dag_pauses.call_args_list]
        self.assertEqual(calls, [({"11": "old"},)])
        self.target.upgrade.assert_not_called()

    def test_target_policy_pauses_new_workflows_and_overrides_inherited_state(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        self.target.studio_dag_pauses.return_value = {"11": True}
        self.studio.call.side_effect = lambda path, data, **_: {
            **data, "state": "open" if path.endswith("resume") else "held", "pending_dispatches": 0,
            "workflow_activation_sha256": "a" * 64, "workflow_jobs": {"22": "new", "23": "new"},
            "retiring_workflow_jobs": {"11": "old"}, "workflow_pause_sources": {"22": "11"},
            "workflow_pause_overrides": {"22": False, "23": True},
        }
        publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        states = {"22": False, "23": True}
        self.target.align_studio_dags.assert_called_once_with(
            {"22": "new", "23": "new"}, {"11": "old"}, 0, incoming_pauses=states,
        )
        self.assertEqual(self.studio.call.call_args.args[1]["workflow_pause_states"], states)

    def test_retry_after_lost_activation_response_only_reopens_the_verified_release(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        proof = "a" * 64
        resumptions = []
        resume_timeouts = []

        def respond(path, data, **options):
            if path.endswith("/resume"):
                resumptions.append(data.copy())
                resume_timeouts.append(options.get("timeout"))
                if len(resumptions) == 1:
                    raise TimeoutError("Response lost after activation")
                return {**data, "state": "open"}
            return {**data, "state": "held", "pending_dispatches": 0, "workflow_activation_sha256": proof,
                    "workflow_jobs": {"22": "new"}, "retiring_workflow_jobs": {}}

        self.studio.call.side_effect = respond
        with self.assertRaisesRegex(TimeoutError, "Response lost"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(self.states()[-1], "verified")
        # Helm now reports generation 4, while preparing another release
        # against it would propose generation 5.
        self.target.values.return_value = {"generation": 4}
        self.plan["values_overrides"] = {"generation": 5}
        self.target.manifest.side_effect = ["changed"]
        self.target.render.side_effect = ["changed", "changed"]
        with self.assertRaisesRegex(ValueError, "no longer matches"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(len(resumptions), 1)
        self.target.manifest.side_effect = ["candidate"]
        self.target.render.side_effect = lambda file: (
            "candidate" if json.loads(file.read_text())["generation"] == 4 else "next-generation"
        )
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(resumptions, [{"operation": result["operation"], "workflow_activation_sha256": proof}] * 2)
        self.assertEqual(resume_timeouts, [200, 200])
        self.target.upgrade.assert_called_once()
        self.target.align_studio_dags.assert_called_once()
        self.assertEqual(self.states()[-1], "open")

    def test_retry_after_lost_hold_response_reuses_the_recorded_operation(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        submitted = []

        def respond(path, data, **_):
            if path.endswith("/hold"):
                submitted.append(data.copy())
                if len(submitted) == 1:
                    raise TimeoutError("Response lost after hold")
            return {**data, "state": "open" if path.endswith("/resume") else "held", "pending_dispatches": 0}

        self.studio.call.side_effect = respond
        with self.assertRaisesRegex(TimeoutError, "after hold"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(self.states(), ["acquiring"])
        self.target.upgrade.assert_not_called()
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.render.side_effect = ["baseline", "candidate"]
        with self.assertRaisesRegex(ValueError, "Reconcile the existing release journal"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="other")
        self.assertEqual(len(submitted), 1)
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.render.side_effect = ["baseline", "candidate"]
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(self.states(), ["acquiring", "held", "upgrading", "verified", "open"])
        self.assertEqual(submitted, [{"operation": result["operation"], "resource_plan_id": "plan"}] * 4)
        self.target.upgrade.assert_called_once()

    def test_new_job_inherits_pause_from_the_same_asset_and_lost_response_rechecks_it(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        proof = "a" * 64
        requests = []
        expected = {"22": True, "44": False}

        def respond(path, data, **_):
            if path.endswith("/resume"):
                requests.append(data)
                if len(requests) == 1:
                    raise TimeoutError("Response lost after activation")
                return {**data, "state": "open"}
            return {**data, "state": "held", "pending_dispatches": 0, "pending_workflow_runs": 0,
                    "workflow_activation_sha256": proof, "workflow_jobs": {"22": "new", "44": "added"},
                    "retiring_workflow_jobs": {"11": "old", "33": "removed"},
                    "workflow_pause_sources": {"22": "11"}}

        self.studio.call.side_effect = respond
        self.target.studio_dag_pauses.side_effect = [{"11": True, "33": True}, {"11": True, "33": True}, expected]
        with self.assertRaisesRegex(TimeoutError, "Response lost"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.target.align_studio_dags.assert_called_once_with({"22": "new", "44": "added"},
                                                             {"11": "old", "33": "removed"}, 0,
                                                             incoming_pauses=expected)
        self.target.manifest.side_effect = ["candidate"]
        self.target.render.side_effect = ["candidate", "candidate"]
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(result["workflow_pause_states"], expected)
        self.assertEqual([payload["workflow_pause_states"] for payload in requests], [expected, expected])
        self.target.studio_dag_pauses.assert_called_with(expected)

    def test_unfinished_studio_workflow_aborts_without_activating_new_jobs(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}

        def respond(path, data, **_):
            if path.endswith("/resume"):
                self.assertTrue(data["abort"])
                self.assertNotIn("workflow_activation_sha256", data)
                return {**data, "state": "open"}
            return {**data, "state": "held", "pending_dispatches": 0, "pending_workflow_runs": 1,
                    "workflow_activation_sha256": "b" * 64}

        self.studio.call.side_effect = respond
        with self.assertRaisesRegex(ValueError, "in-flight work"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertFalse(any(call.args[0].endswith("/stop-next-workflow") for call in self.studio.call.call_args_list))
        self.target.align_studio_dags.assert_not_called()
        self.target.upgrade.assert_not_called()
        self.assertEqual(self.states()[-1], "aborted-before-upgrade")

    def test_configured_automatic_stop_runs_before_upgrade_and_uses_the_same_hold(self):
        self.plan["resource_binding"] = {"id": "plan", "revision": "config"}
        stops = []

        def respond(path, data, **kwargs):
            action = path.rsplit("/", 1)[-1]
            if action == "stop-next-workflow":
                self.target.upgrade.assert_not_called()
                self.assertTrue(kwargs["release_flow"])
                self.assertGreater(kwargs["timeout"], 0)
                stops.append(data["operation"])
                return {"state": "confirmed", "job_id": "17", "run_id": "scheduled__old"}
            if action == "resume":
                return {**data, "state": "open"}
            return {**data, "state": "held", "pending_dispatches": 0,
                    "pending_workflow_runs": 0 if stops else 1, "automatic_workflow_stop": True}

        self.studio.call.side_effect = respond
        with patch("cutover.time.sleep"):
            result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=15,
                             release_request_id="request")
        self.assertEqual(stops, [result["operation"]])
        self.target.upgrade.assert_called_once()

    def test_migration_waits_for_the_target_receipt_before_helm(self):
        self.target.environment_id = "12345"
        for item in self.plan["configmaps"]["items"]:
            item["metadata"]["labels"]["studio.datastrato.com/environment-id"] = "12345"
        migration = {"id": "create_customer", "definition_sha256": "a" * 64}
        self.plan["resource_binding"] = {"id": "plan", "revision": "config", "migrations": [migration]}
        calls = []
        def respond(path, data, **kwargs):
            self.assertTrue(path.startswith("requests/request/targets/12345/"), path)
            action = path.rsplit("/", 1)[-1]
            calls.append(action)
            if action == "migrate":
                self.assertEqual(kwargs["timeout"], 600)
                self.target.upgrade.assert_not_called()
                return {**data, "migrations": [{**migration, "state": "applied"}]}
            return {**data, "state": "open" if action == "resume" else "held",
                    "pending_dispatches": 0, "migrations_verified": "migrate" in calls}
        self.studio.call.side_effect = respond
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(result["migrations"], [{**migration, "state": "applied"}])
        self.assertEqual(self.states(), ["acquiring", "held", "migrating", "migration-verified", "upgrading", "verified", "open"])

    def test_unknown_migration_result_keeps_hold_and_reuses_same_operation(self):
        migration = {"id": "create_customer", "definition_sha256": "b" * 64}
        self.plan["resource_binding"] = {"id": "plan", "revision": "config", "migrations": [migration]}
        attempts = []
        def respond(path, data, **_):
            action = path.rsplit("/", 1)[-1]
            if action == "migrate":
                attempts.append(data["operation"])
                if len(attempts) == 1:
                    raise ValueError("Unknown SQL execution result")
                return {**data, "migrations": [{**migration, "state": "already_applied"}]}
            return {**data, "state": "open" if action == "resume" else "held", "pending_dispatches": 0,
                    "migrations_verified": len(attempts) > 1}
        self.studio.call.side_effect = respond
        with self.assertRaisesRegex(ValueError, "Unknown SQL execution"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(self.states()[-1], "migrating")
        self.target.upgrade.assert_not_called()
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.render.side_effect = ["baseline", "candidate"]
        publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(attempts, [attempts[0], attempts[0]])
        self.assertEqual(self.states()[-1], "open")

    def test_transient_drain_probe_failure_reuses_the_existing_managed_hold(self):
        migration = {"id": "create_customer", "definition_sha256": "c" * 64}
        self.plan["resource_binding"] = {"id": "plan", "revision": "config", "migrations": [migration]}
        active = self.target.airflow_state.return_value
        self.target.airflow_state.side_effect = ValueError("Worker temporarily unavailable")
        receipts = []
        def respond(path, data, **_):
            action = path.rsplit("/", 1)[-1]
            if action == "migrate":
                receipts.append(data["operation"])
                return {**data, "migrations": [{**migration, "state": "applied"}]}
            return {**data, "state": "open" if action == "resume" else "held",
                    "pending_dispatches": 0, "migrations_verified": bool(receipts)}
        self.studio.call.side_effect = respond
        with self.assertRaisesRegex(ValueError, "Worker temporarily unavailable"):
            publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        held = json.loads(self.journal.read_text().splitlines()[-1])
        self.assertEqual(held["state"], "held")
        self.target.airflow_state.side_effect = None
        self.target.airflow_state.return_value = active
        self.target.manifest.side_effect = ["baseline", "baseline", "baseline", "candidate"]
        self.target.render.side_effect = ["baseline", "candidate"]
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0, release_request_id="request")
        self.assertEqual(result["operation"], held["operation"])
        self.assertEqual(receipts, [held["operation"]])
