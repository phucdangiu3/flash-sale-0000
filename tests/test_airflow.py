"""Exercise the host launcher without requiring Airflow or Docker on Windows."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from scripts import run_airflow as app


class AirflowLauncherTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(app, "AUTH", root / ".env.airflow.json"))
        self.enterContext(patch.object(app, "ROOT", root))
        self.enterContext(patch.object(app.time, "sleep"))
        self.enterContext(patch("builtins.print"))
        self.good = {"scheduler": {"status": "healthy"}, "metadatabase": {"status": "healthy"}}
        self.bad = {**self.good, "scheduler": {"status": "unhealthy"}}
        self.ready = [{"access_token": "local"}, self.good, {"is_paused": False}]
        self.tasks = {"task_instances": [{"task_id": t, "state": "success"} for t in app.TASKS]}
        self.api = self.enterContext(patch.object(app, "request"))

    def sequence(self, state="success", tasks=None):
        self.api.side_effect = [*self.ready, {"dag_runs": []}, {}, self.good,
                                {"state": state}, self.tasks if tasks is None else tasks]

    def test_password_survives_restart(self):
        self.assertEqual(app.credentials(), app.credentials())

    def test_missing_input_stops_launch(self):
        with self.assertRaisesRegex(RuntimeError, "Missing"):
            app.preflight()
        self.api.assert_not_called()

    def test_success_tracks_exact_trigger_id(self):
        self.sequence()
        result = app.trigger("local")
        posted = self.api.call_args_list[4].args[2]
        self.assertEqual(posted["dag_run_id"], result["dag_run_id"])
        self.assertIn(result["dag_run_id"], self.api.call_args_list[-1].args[0])
        self.assertEqual(len(result["tasks"]), 6)

    def test_upstream_failure_is_not_success(self):
        self.sequence("failed")
        with self.assertRaisesRegex(RuntimeError, "run failed"):
            app.trigger("local")

    def test_missing_task_blocks_green_run(self):
        self.sequence(tasks={"task_instances": self.tasks["task_instances"][:-1]})
        with self.assertRaisesRegex(RuntimeError, "Unexpected task"):
            app.trigger("local")

    def test_skipped_task_blocks_green_run(self):
        self.tasks["task_instances"][2]["state"] = "skipped"
        self.sequence()
        with self.assertRaisesRegex(RuntimeError, "Unexpected task"):
            app.trigger("local")

    def test_wait_for_registration_unpause_once(self):
        self.api.side_effect = [{"access_token": "local"}, self.good, HTTPError("local", 404, "", {}, None),
                                self.good, {"is_paused": True}, {}, {"dag_runs": []},
                                {}, self.good, {"state": "success"}, self.tasks]
        self.assertEqual(app.trigger("local")["state"], "success")
        self.assertEqual(self.api.call_args_list[5].args[-1], "PATCH")

    def test_abort_if_input_switched(self):
        result = {"dag_run_id": "manual__one"}
        with patch.object(app, "preflight", side_effect=["a" * 32, "b" * 32]), \
             patch.object(app, "compose"), patch.object(app, "trigger", return_value=result):
            with self.assertRaisesRegex(RuntimeError, "Manifest changed"):
                app.main()

    def test_metadata_credentials_stable(self):
        app.metadata_env()
        file = app.ROOT / ".env.airflow-meta"
        original = file.read_bytes()
        app.metadata_env()
        self.assertEqual(file.read_bytes(), original)
        self.assertIn(b"@airflow-meta:5432/airflow_meta", original)

    def test_damaged_credentials_not_replaced(self):
        file = app.ROOT / ".env.airflow-meta"
        file.write_text("broken")
        with self.assertRaisesRegex(RuntimeError, "Restore"):
            app.metadata_env()
        self.assertEqual(file.read_text(), "broken")

    def test_wait_for_heartbeat_before_triggering(self):
        self.api.side_effect = [self.ready[0], self.bad, *self.ready[1:], {"dag_runs": []},
                                {}, self.good, {"state": "success"}, self.tasks]
        app.trigger("local")
        self.assertEqual(self.api.call_args_list[2].args[0], "/api/v2/monitor/health")

    def test_watchdog_stops_polling_on_scheduler_failure(self):
        self.api.side_effect = [*self.ready, {"dag_runs": []}, {},
                                *([self.bad, {"state": "running"}, self.tasks] * 3)]
        with self.assertRaisesRegex(RuntimeError, "unhealthy"):
            app.trigger("local")

    def test_attach_without_posting(self):
        active = "manual__flash_" + "1" * 32
        self.api.side_effect = [*self.ready, {"dag_runs": [{"dag_run_id": active}]},
                                self.good, {"state": "success"}, self.tasks]
        self.assertEqual(app.trigger("local")["dag_run_id"], active)
        self.assertTrue(all(len(c.args) <= 2 for c in self.api.call_args_list))

    def test_no_trigger_if_another_run_exists(self):
        self.api.side_effect = [*self.ready, {"dag_runs": [{"dag_run_id": "other"}]}]
        with self.assertRaisesRegex(RuntimeError, "Other active runs"):
            app.trigger("local")

    def test_check_run_in_metadata_only(self):
        run = "manual__flash_" + "4" * 32
        with patch.object(app, "compose") as dc:
            app.check_metadata([], run)
            self.assertIn("airflow-meta", dc.call_args.args)
            self.assertIn(run, dc.call_args.args[-1])
            with self.assertRaisesRegex(RuntimeError, "Invalid DAG run"):
                app.check_metadata([], "unknown")
            dc.assert_called_once()
