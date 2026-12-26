import unittest
from unittest.mock import Mock, patch

from flask import Flask

from handlers.feldera import bp
from services import feldera_client as client
from services.compiler_bench.engines import EngineCrashed
from services.compiler_bench.engines_cloud import FelderaAdapter


class FelderaPollingTest(unittest.TestCase):
    def test_crash_during_wait_or_control_returns_engine_error_without_retry(self):
        app = Flask(__name__)
        app.register_blueprint(bp)
        for action, replies in (
            ("wait", [{"global_metrics": {"total_initiated_steps": 1}}, None]),
            ("resume", [{}, None]),
            ("pause", [None]),
        ):
            failure = {
                "deployment_status": "Stopped",
                "deployment_runtime_status": None,
                "deployment_error": {"message": "write failed: no storage space."},
            }
            with self.subTest(action=action), patch.object(
                client, "_api_request", side_effect=[*replies, failure]
            ) as api, patch("time.sleep") as sleep:
                response = app.test_client().post(f"/{action}/feldera")
                self.assertEqual(response.status_code, 502)
                self.assertEqual(response.json["failure_kind"], "engine")
                self.assertIn("Stopped: write failed: no storage space.", response.json["error"])
                api.assert_called_with("GET", f"/v0/pipelines/{client.FELDERA_PIPELINE_NAME}?selector=status")
                sleep.assert_not_called()

    def test_missing_stats_and_unreachable_manager_recover(self):
        replies = [
            {"global_metrics": {"total_initiated_steps": 1}},
            None, {"deployment_status": "Running"},
            None, None,
            {"global_metrics": {"total_initiated_steps": 2, "pipeline_complete": True}},
        ]
        with patch.object(client, "_api_request", side_effect=replies), patch("time.sleep"):
            success, _, _ = client.poll_output_completion()
        self.assertTrue(success)

    def test_deployment_allows_clean_start_but_stops_on_error(self):
        adapter = FelderaAdapter()
        for status in ("Stopping", "Stopped", "Failed"):
            with self.subTest(status=status), patch.object(adapter, "_request") as request, patch("time.sleep"):
                request.side_effect = [
                    Mock(json=Mock(return_value={"deployment_status": "Stopped"})),
                    Mock(json=Mock(return_value={"deployment_status": "Provisioning"})),
                    Mock(json=Mock(return_value={
                        "deployment_status": status, "deployment_error": {"message": "worker panic"},
                    })),
                ]
                with self.assertRaisesRegex(EngineCrashed, f"{status}: worker panic"):
                    adapter._await_deployment(timeout_s=30)
