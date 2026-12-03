"""Check that publication preserves the pause across uncertain target mutations."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from cutover import mounted_matches, publish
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
        self.target = Mock(stage="uat")
        self.target.manifest.side_effect = ["baseline", "baseline", "candidate"]
        self.target.values.return_value = {"generation": 3}
        self.target.render.side_effect = ["baseline", "candidate"]
        self.target.airflow_state.return_value = {
            "active_runs": 0, "active_tasks": 0, "scheduled_soon": [],
        }
        self.plan = {"release": {"tag": "release-first"}, "configmaps": {"items": [
            {"metadata": {"labels": {"studio.datastrato.com/environment-id": "572537019553366016"}}},
        ]}, "values_overrides": {"generation": 4}}
        self.studio = Mock()
        self.studio.call.side_effect = lambda path, data: {
            **data, "state": "open" if path.endswith("resume") else "held", "pending_dispatches": 0,
        }
        self.journal = Path(self.enterContext(TemporaryDirectory())) / "journal"
        self.enterContext(patch("cutover.prepare", return_value=self.plan))
        self.enterContext(patch("cutover.objects", side_effect=lambda raw: raw))
        self.enterContext(patch("cutover.expected_changes"))

    def states(self):
        return [json.loads(row)["state"] for row in self.journal.read_text().splitlines()]

    def test_preview_has_no_cutover_or_cluster_write(self):
        self.assertEqual(publish(self.target, self.studio, (), self.journal, apply=False, timeout=0)["state"],
                         "validated")
        self.target.apply_maps.assert_called_once_with(self.plan, dry_run=True)
        self.target.upgrade.assert_not_called()
        self.studio.call.assert_not_called()
        self.assertFalse(self.journal.exists())

    def test_resume_only_after_live_manifest_and_runtime_verify(self):
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        self.assertEqual(result["state"], "open")
        self.assertEqual(self.states(), ["acquiring", "held", "upgrading", "verified", "open"])
        self.target.verify.assert_called_once_with(self.plan)
        self.assertEqual(self.studio.call.call_args.args, ("cutover/uat/resume", {"operation": result["operation"]}))

    def test_hold_pins_the_resource_plan_until_activation_is_verified(self):
        binding = {"id": "resource-plan-id", "revision": "resource-revision"}
        self.plan["resource_binding"] = binding
        result = publish(self.target, self.studio, (), self.journal, apply=True, timeout=0)
        holds = [call.args[1] for call in self.studio.call.call_args_list if call.args[0].endswith("/hold")]
        self.assertTrue(holds)
        self.assertTrue(all(body["resource_plan_id"] == binding["id"] for body in holds))
        self.assertEqual(result["resource_config_revision"], binding["revision"])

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
