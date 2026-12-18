import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from models.result import EngineResult
from models.experiments import FeatureFlags
from services.engine_runner import EngineRunner
from services.oat_runner import disk_cleanup_after_experiment


class FabricProfileExportTest(unittest.TestCase):
    def test_experiment_validation_default_and_explicit_opt_in(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertFalse(FeatureFlags.from_env().openivm_validate)
        with patch.dict(os.environ, {"OPENIVM_VALIDATE": "1"}, clear=True):
            self.assertTrue(FeatureFlags.from_env().openivm_validate)

    def runner(self, root, engine="fabric-openivm-jvm-35"):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._engine = SimpleNamespace(name=engine)
        runner._config = SimpleNamespace(workload="standard", repo_dir=root, scale_factor=100)
        runner._dbt_url = "http://dbt"
        runner._emit = Mock()
        runner._result = EngineResult(engine=engine)
        return runner

    @patch("services.engine_runner.requests.post")
    def test_profiles_and_sql_use_engine_specific_artifacts(self, post):
        for engine in ("fabric-openivm-jvm-35", "spark-openivm"):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as root:
                runner = self.runner(root, engine)
                post.return_value = Mock(status_code=200)
                post.return_value.json.return_value = {
                    "status": "ok", "row_count": 1, "csv": {"profile": "profile-data"}
                }
                runner._export_spark_openivm_profile("run", 2)
                self.assertEqual(post.call_args.args[0], f"http://dbt/profile/{engine}/run/2")
                base = Path(root) / "mount/results/100"
                self.assertEqual((base / f"dbt-server/{engine}-profile-batch2.csv").read_text(), "profile-data")
                post.return_value.json.return_value = {"status": "ok", "rows": [{
                    "view_name": "v", "refresh_id": "refresh_1", "stmt_order": 1,
                    "attempt_idx": 0, "category": "apply", "sql_text": "SELECT 1",
                }]}
                runner._export_spark_openivm_query_log("run", 2)
                self.assertEqual(post.call_args.args[0], f"http://dbt/query-log/{engine}/run/2")
                sql = list((base / engine / "query-log").rglob("*.sql"))
                self.assertEqual(len(sql), 1)
                self.assertIn("SELECT", sql[0].read_text())
                disk_cleanup_after_experiment(root, 100, [engine], emit=lambda _: None)
                self.assertFalse(sql[0].exists())
                raw = json.loads((base / f"dbt-server/{engine}-query-log-batch2.json").read_text())
                self.assertEqual(raw["rows"][0]["sql_text"], "SELECT 1")
                self.assertTrue((base / f"dbt-server/{engine}-profile-batch2.csv").exists())

    @patch.dict(os.environ, {"OPENIVM_VALIDATE": "1", "OPENIVM_PROFILE_REFRESH": "1", "OPENIVM_QUERY_LOG": "1",
                             "EXTENDED_SPARK_PROFILE": "1"})
    @patch("services.engine_runner.requests.post")
    def test_fabric_exports_are_after_batch_timer(self, post):
        runner = self.runner("unused")
        for method in ("_persist_batch_result", "_batch_loader_append", "_capture_delta_stats",
                       "_save_openivm_ops_chart", "_capture_storage_metrics",
                       "_ensure_cpu_measurement_status"):
            setattr(runner, method, Mock())
        now = [100.0]
        def run_batch(_batch):
            now[0] += 10.0
            return "run"
        def export(*_args):
            self.assertEqual(runner._result.batches[1].duration_s, 10.0)
            now[0] += 50.0
        def history(*args, **_kwargs):
            export()
            self.assertEqual(args[0], "http://dbt/metrics/fabric/spark-history/2")
            return Mock(**{"json.return_value": {"status": "ok"}})

        def validate(*args):
            post.assert_called_once()
            export(*args)

        post.side_effect = history
        runner._run_fabric = Mock(side_effect=run_batch)
        runner._validate_spark_openivm = Mock(side_effect=validate)
        runner._export_spark_openivm_profile = Mock(side_effect=export)
        runner._export_spark_openivm_query_log = Mock(side_effect=export)
        with patch("services.engine_runner.time.time", side_effect=lambda: now[0]):
            runner._run_batch(2)
        runner._validate_spark_openivm.assert_called_once_with("run", 2)
        runner._export_spark_openivm_profile.assert_called_once_with("run", 2)
        runner._export_spark_openivm_query_log.assert_called_once_with("run", 2)
        self.assertEqual(runner._result.batches[1].duration_s, 10.0)
        self.assertEqual(runner._result.batches[1].status, "completed")
        self.assertEqual(runner._result.batches[1].extra["spark_history"]["status"], "ok")

    @patch.dict(os.environ, {"EXTENDED_SPARK_PROFILE": "1"})
    @patch("services.engine_runner.requests.post")
    def test_final_capture_sends_each_batchs_bounds_and_the_runs_actual_caller_evidence(self, post):
        create = "CREATE MATERIALIZED VIEW `f` AS SELECT 1"
        shapes = [
            # IVM-DS records each model's maintenance statements.
            ("ivm-ds", "extended-tpcds", {"sql_statements": [
                {"phase": "eligibility_preflight", "model_id": "f", "status": "completed",
                 "sql": "EXPLAIN " + create, "started_at_ms": 100, "duration_s": 1.0},
                {"phase": "maintenance", "model_id": "f", "status": "completed", "sql": create,
                 "started_at_ms": 2000, "duration_s": 1.5}]},
             [{"name": "f", "statements": [{"sql": create, "start_ms": 2000, "end_ms": 3500.0}]}],
             "maintenance_spans"),
            # An IVM-DS run file that lost its statements still requires spans; it is
            # never downgraded to names.
            ("ivm-ds without sql_statements", "extended-tpcds", {}, [{"name": "f", "statements": []}],
             "maintenance_spans"),
            # TPC-DI dbt results (run 50221225534) keep node names and durations only.
            ("tpc-di", "standard", {}, ["f"], "model_names"),
        ]
        for label, workload, fields, models, evidence in shapes:
            with self.subTest(shape=label), tempfile.TemporaryDirectory() as root:
                runner = self.runner(root)
                runner._config.workload = workload
                runner._persist_batch_result = Mock()
                path = Path(root) / "mount/results/100/dbt-server/run-fabric-openivm-jvm-35-batch1.json"
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps({"nodes": [
                    {"name": "f", "resource_type": "model", "status": "success", "execution_time_s": 1.5},
                    {"name": "g", "resource_type": "model", "status": "error"},
                    {"name": "op", "resource_type": "operation", "status": "success"}], **fields}))
                batch = runner._result.batches[0]
                batch.status = "completed"
                batch.extra.update(wall_window_start_ms=10, wall_window_end_ms=20,
                                   spark_history={"status": "partial", "failures": [], "incomplete": True})
                runner._result.batches[1].status = "failed"
                post.return_value = Mock(**{"json.return_value": {
                    "status": "ok", "batches": {"1": {"status": "ok", "gaps": []}}}})
                runner._capture_final_fabric_history()
                self.assertEqual(post.call_args.args[0], "http://dbt/metrics/fabric/spark-history/final")
                self.assertEqual(post.call_args.kwargs["json"], {"engine": "fabric-openivm-jvm-35", "batches": [
                    {"batch_num": 1, "window_start_ms": 10, "window_end_ms": 20, "models": models,
                     "caller_evidence": evidence}]})
                self.assertFalse(batch.extra["spark_history"]["incomplete"])
                runner._persist_batch_result.assert_called_once_with(1, batch)
        post.return_value = Mock(**{"json.return_value": {
            "status": "partial", "problems": [{"reason": "session_not_idle", "state": "busy"}]}})
        runner._capture_final_fabric_history()
        self.assertTrue(batch.extra["spark_history"]["incomplete"])
        self.assertEqual([g["reason"] for g in batch.extra["spark_history"]["eventlog"]["gaps"]],
                         ["final_capture_partial", "session_not_idle"])
        # A batch that reconciled cleanly stays incomplete while the run-level capture is partial.
        post.return_value = Mock(**{"json.return_value": {
            "status": "partial", "batches": {"1": {"status": "ok", "gaps": []}}}})
        runner._capture_final_fabric_history()
        self.assertTrue(batch.extra["spark_history"]["incomplete"])

    def test_final_capture_precedes_every_teardown_and_never_blocks_cleanup(self):
        from models.config import BenchmarkConfig
        from services.engine_runner import EngineExecutionError

        for workload in ("standard", "extended-tpcds"):
            with self.subTest(workload=workload), tempfile.TemporaryDirectory() as root:
                runner = self.runner(root)
                runner._config = BenchmarkConfig(scale_factor=100)
                runner._config.workload = workload
                runner._config.repo_dir = root
                runner._parallel = False
                runner._storage_barrier = None
                runner._override_file = runner._batch_override_file = None
                runner._engine_mgr = Mock()
                runner._compiler_bench_enabled = Mock(return_value=False)
                order = []
                for method in ("_batch_loader_init", "_batch_loader_append", "_up_with_retry",
                               "_resolve_dbt_server_port", "_wait_for_dbt_health", "_start_stats",
                               "_persist_batch_result", "_stop_stats", "_collect_feldera_debug", "_capture_logs",
                               "_databricks_enzyme_drop_mvs", "_cleanup_staging", "_capture_delta_stats",
                               "_fetch_sql_analysis", "_fetch_lineage", "_check_fabric_compute"):
                    setattr(runner, method, Mock())
                for method in ("_capture_final_fabric_history", "_cleanup_extended_tpcds", "_fabric_cleanup"):
                    setattr(runner, method, Mock(side_effect=lambda m=method: order.append(m)))
                runner._capture_final_fabric_history.side_effect = lambda: (
                    order.append("_capture_final_fabric_history"), (_ for _ in ()).throw(RuntimeError("capture")))
                runner._engine_mgr.down.side_effect = lambda **_: order.append("down")
                failure = EngineExecutionError("batch 2 failed")

                def batch(n):
                    if n == 2:
                        raise failure
                    runner._result.batches[n - 1].status = "completed"
                runner._run_extended_tpcds_batch = Mock(side_effect=batch)
                runner._run_batch = Mock(side_effect=batch)
                result = runner.run()
                self.assertIn("batch 2 failed", result.error)
                self.assertEqual(order, ["_capture_final_fabric_history", "_cleanup_extended_tpcds",
                                         "_fabric_cleanup", "down"])

    @patch.dict(os.environ, {"EXTENDED_SPARK_PROFILE": "1"})
    @patch("services.engine_runner.requests.post")
    def test_unavailable_fabric_history_is_recorded_without_failing_the_batch(self, post):
        from requests import Timeout

        runner = self.runner("unused")
        post.side_effect = Timeout("history timed out")
        runner._export_fabric_spark_history(2)
        extra = runner._result.batches[1].extra["spark_history"]
        self.assertEqual(extra["status"], "unavailable")
        self.assertEqual(extra["error"], "history timed out")
        self.assertTrue(extra["incomplete"])
        post.side_effect = None
        post.return_value = Mock(**{"json.return_value": {"status": "partial", "counts": {"sql": 0},
                                                          "failures": [{"kind": "sql", "error": "HTTPError"}]}})
        runner._export_fabric_spark_history(2)
        self.assertTrue(runner._result.batches[1].extra["spark_history"]["incomplete"])
        self.assertIn("WARN", runner._emit.call_args.args[0])

    @patch.dict(os.environ, {"OPENIVM_VALIDATE": "1", "OPENIVM_PROFILE_REFRESH": "0", "EXTENDED_SPARK_PROFILE": "1"})
    @patch("services.engine_runner.requests.post")
    def test_ivm_ds_history_is_exported_after_saved_timer_and_before_validation(self, post):
        for engine, exported in (("fabric-jvm-35", True), ("fabric-openivm-jvm-35", True), ("spark-openivm", False)):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as root:
                runner = self.runner(root, engine)
                runner._config.workload = "extended-tpcds"
                events = []
                runner._persist_batch_result = Mock(side_effect=lambda _n, batch: events.append(("persist", batch.duration_s)))
                for method in ("_start_cpu_measurement", "_finish_cpu_measurement", "_ensure_cpu_measurement_status"):
                    setattr(runner, method, Mock())

                def respond(url, **_kwargs):
                    kind = "batch" if "/batch/" in url else "history" if "spark-history" in url else "validate"
                    events.append(("post", kind))
                    if kind == "batch":
                        body = {"duration_s": 12.5, "plan_id": "plan", "classification_counts": {},
                                "model_sql_duration_s": {"m": 12.5}, "profiling": {"status": "disabled"}}
                    elif kind == "history":
                        self.assertTrue(url.endswith("/metrics/fabric/spark-history/2"))
                        body = {"status": "ok", "counts": {"sql": 3}}
                    else:
                        body = {"status": "passed"}
                    return Mock(status_code=200, **{"json.return_value": body})

                post.side_effect = respond
                runner._run_extended_tpcds_batch(2)
                batch = runner._result.batches[1]
                self.assertEqual(batch.status, "completed")
                self.assertEqual(batch.duration_s, 12.5)
                posts = [e[1] for e in events if e[0] == "post"]
                if exported:
                    self.assertEqual(posts, ["batch", "history", "validate"])
                    history = events.index(("post", "history"))
                    self.assertEqual(events[history - 1], ("persist", 12.5))
                    self.assertEqual(batch.extra["spark_history"]["status"], "ok")
                else:
                    self.assertEqual(posts, ["batch", "validate"])
                    self.assertNotIn("spark_history", batch.extra)

    def test_validation_is_opt_in_at_every_scale(self):
        for engine in ("fabric-openivm-jvm-35", "spark-openivm"):
            for sf in (10, 100):
                for enabled in (None, "0", "1"):
                    with self.subTest(engine=engine, sf=sf, enabled=enabled), \
                            patch.dict(os.environ, {"OPENIVM_PROFILE_REFRESH": "0", "OPENIVM_QUERY_LOG": "0"}):
                        os.environ.pop("OPENIVM_VALIDATE", None)
                        if enabled is not None:
                            os.environ["OPENIVM_VALIDATE"] = enabled
                        runner = self.runner("unused", engine)
                        runner._config.scale_factor = sf
                        for method in ("_persist_batch_result", "_batch_loader_append", "_capture_delta_stats",
                                       "_save_openivm_ops_chart", "_capture_storage_metrics",
                                       "_ensure_cpu_measurement_status", "_start_cpu_measurement", "_finish_cpu_measurement"):
                            setattr(runner, method, Mock())
                        runner._run_fabric = Mock(return_value="run")
                        runner._run_spark_openivm = Mock(return_value="run")
                        runner._validate_spark_openivm = Mock()
                        runner._run_batch(2)
                        self.assertEqual(runner._validate_spark_openivm.call_count, int(enabled == "1"))

    @patch("services.engine_runner.requests.post")
    def test_empty_exports_are_not_saved_as_success(self, post):
        for engine in ("fabric-openivm-jvm-35", "spark-openivm"):
            for kind in ("profile", "query_log"):
                with self.subTest(engine=engine, kind=kind), tempfile.TemporaryDirectory() as root:
                    runner = self.runner(root, engine)
                    post.return_value = Mock(status_code=200)
                    post.return_value.json.return_value = {
                        "status": "ok", "row_count": 0, "rows": [], "csv": {}
                    }
                    with self.assertRaisesRegex(RuntimeError, "export is empty"):
                        getattr(runner, f"_export_spark_openivm_{kind}")("run", 1)
                    self.assertFalse((Path(root) / "mount").exists())

    @patch("services.engine_runner.requests.post")
    def test_failed_export_is_not_saved_as_success(self, post):
        with tempfile.TemporaryDirectory() as root:
            runner = self.runner(root)
            post.return_value = Mock(status_code=500)
            post.return_value.json.return_value = {"status": "error", "error": "session gone"}
            with self.assertRaisesRegex(RuntimeError, "session gone"):
                runner._export_spark_openivm_profile("run", 2)
            self.assertFalse((Path(root) / "mount").exists())


if __name__ == "__main__":
    unittest.main()
