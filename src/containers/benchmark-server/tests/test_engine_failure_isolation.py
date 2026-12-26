import sys
from copy import deepcopy
import unittest
from pathlib import Path
from threading import Barrier, BrokenBarrierError
from types import SimpleNamespace
from unittest.mock import Mock, patch


BENCHMARK_SERVER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHMARK_SERVER))

from models.config import BenchmarkConfig  # noqa: E402
from models.result import BenchmarkResult, EngineResult  # noqa: E402
from services.engine_runner import EngineExecutionError, EngineRunner
from services.orchestrator import Orchestrator  # noqa: E402
from services.storage_sync import storage_snapshot_barrier  # noqa: E402


class EngineFailureIsolationTest(unittest.TestCase):
    @patch("services.engine_runner.requests.post")
    def test_feldera_control_requires_a_confirmed_engine_failure(self, post):
        import requests

        runner = EngineRunner.__new__(EngineRunner)
        runner._dbt_url = "http://dbt"
        response = post.return_value
        response.status_code = 502
        response.raise_for_status.side_effect = requests.HTTPError("bad gateway")
        response.json.return_value = {"error": "bad gateway"}
        with self.assertRaises(requests.HTTPError):
            runner._feldera_control("resume")
        response.json.return_value = {"failure_kind": "engine", "error": "Stopped: no storage space"}
        with self.assertRaisesRegex(EngineExecutionError, "Stopped: no storage space"):
            runner._feldera_control("resume")

    def test_dynamic_dbt_port_updates_the_health_check_url(self):
        runner = EngineRunner.__new__(EngineRunner)
        runner._dynamic_dbt_port = True
        runner._docker_host = "host.docker.internal"
        runner._dbt_url = "http://host.docker.internal:5000"
        runner._engine = SimpleNamespace(name="spark")
        runner._engine_mgr = Mock()
        runner._engine_mgr.published_port.return_value = 32768
        runner._emit = Mock()

        runner._resolve_dbt_server_port()

        runner._engine_mgr.published_port.assert_called_once_with("dbt-server", 5000)
        self.assertEqual(runner._dbt_url, "http://host.docker.internal:32768")

    def test_materialize_runner_checks_fences_resources_and_fabric_ds_dispatch(self):
        import requests

        runner = EngineRunner.__new__(EngineRunner)
        runner._engine = SimpleNamespace(name="materialize-emulator")
        runner._config = SimpleNamespace(
            repeated_refresh=False, workload="standard", batch_count=3, scale_factor=3, prebuilt_images=False,
        )
        runner._result = EngineResult(engine="materialize-emulator")
        runner._parallel = False
        runner._storage_barrier = None
        runner._built_engine_images = None
        runner._override_file = None
        runner._batch_override_file = None
        runner._engine_mgr = Mock()
        runner._compiler_bench_enabled = Mock(return_value=False)
        runner._run_materialize_emulator = Mock(side_effect=requests.Timeout("fence timed out"))
        for name in (
            "_emit", "_batch_loader_init", "_up_with_retry", "_wait_for_dbt_health",
            "_start_stats", "_capture_delta_stats", "_start_cpu_measurement",
            "_ensure_cpu_measurement_status", "_persist_batch_result", "_stop_stats",
            "_collect_feldera_debug", "_capture_logs", "_databricks_enzyme_drop_mvs",
            "_fabric_cleanup", "_cleanup_staging",
        ):
            setattr(runner, name, Mock())
        response = Mock()
        response.json.return_value = {"size": "50cc", "processes": 1, "workers": 1}
        with patch("services.engine_runner.requests.post", return_value=response):
            runner._result.extra["materialize_emulator"] = {"cluster_workers": 1}
            runner._dbt_url = "http://dbt"
            result = runner.run()
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.batches[0].status, "failed")
        self.assertEqual([batch.status for batch in result.batches[1:]], ["not_run", "not_run"])
        runner._run_materialize_emulator.assert_called_once_with(1)
        runner._engine_mgr.down.assert_called_once_with(volumes=True)

        runner._result = EngineResult(engine="materialize-emulator")
        runner._result.extra["materialize_emulator"] = {"cluster_workers": 1}
        runner._run_materialize_emulator.reset_mock()
        response.json.return_value = {"size": "50cc", "processes": 1, "workers": 2}
        with patch("services.engine_runner.requests.post", return_value=response):
            result = runner.run()
        self.assertEqual(result.status, "failed")
        self.assertIn("2 workers, expected 1", result.error)
        runner._run_materialize_emulator.assert_not_called()

        runner._config.workload = 'extended-tpcds'
        runner._result = EngineResult(engine='materialize-emulator')
        runner._result.extra['materialize_emulator'] = {'cluster_workers':1}
        response.json.return_value = {'size':'50cc','processes':1,'workers':1}
        runner._batch_loader_init.reset_mock()
        runner._run_extended_tpcds_batch = Mock(side_effect=lambda n: setattr(runner._result.batches[n-1],'status','completed'))
        with patch('services.engine_runner.requests.post',return_value=response):
            result = runner.run()
        self.assertEqual(result.status,'completed',result.error)
        self.assertEqual([c.args[0] for c in runner._run_extended_tpcds_batch.call_args_list],[1,2,3])
        runner._run_materialize_emulator.assert_not_called()
        runner._batch_loader_init.assert_not_called()

        runner._compiler_bench_enabled.return_value = True
        runner._config.workload = "standard"
        runner._engine_mgr.build.reset_mock()
        result = runner.run()
        self.assertEqual(result.status, "failed")
        self.assertIn("does not support compiler-bench", result.error)
        runner._engine_mgr.build.assert_not_called()

    def test_crashes_preserve_completed_batches_and_run_siblings_at_both_scales(self):
        import os

        def runner(name, scale):
            value = EngineRunner.__new__(EngineRunner)
            value._engine = SimpleNamespace(name=name)
            value._config = BenchmarkConfig(scale_factor=scale)
            value._result = EngineResult(engine=name)
            value._parallel = False
            value._storage_barrier = None
            value._override_file = value._batch_override_file = None
            value._engine_mgr = Mock()
            value._built_engine_images = None
            value._compiler_bench_enabled = Mock(return_value=False)
            for method in (
                "_emit", "_batch_loader_init", "_batch_loader_append", "_up_with_retry",
                "_resolve_dbt_server_port", "_wait_for_dbt_health", "_start_stats",
                "_capture_delta_stats", "_start_cpu_measurement", "_finish_cpu_measurement",
                "_ensure_cpu_measurement_status", "_persist_batch_result", "_stop_stats",
                "_collect_feldera_debug", "_capture_logs", "_databricks_enzyme_drop_mvs",
                "_export_fabric_spark_history", "_fabric_cleanup", "_cleanup_staging",
                "_save_openivm_ops_chart", "_capture_storage_metrics", "_fetch_sql_analysis", "_fetch_lineage",
            ):
                setattr(value, method, Mock())
            value._run_duckdb_ducklake = Mock(return_value=None)
            value._run_duckdb_openivm = Mock(return_value=None)
            return value

        for scale in (10, 100):
            for crash_at in ("startup", "batch2"):
                with self.subTest(scale=scale, crash_at=crash_at), patch.dict(
                    os.environ, {"ALLOW_ENGINE_FAILURES": "1"}
                ):
                    crashed, sibling = runner("duckdb", scale), runner("duckdb-openivm", scale)
                    failure = EngineExecutionError("process exited with code 137: out of memory")
                    if crash_at == "startup":
                        crashed._up_with_retry.side_effect = failure
                    else:
                        crashed._run_duckdb_ducklake.side_effect = [None, failure]
                    orchestrator = Orchestrator.__new__(Orchestrator)
                    orchestrator._config = BenchmarkConfig(
                        scale_factor=scale, engines=["duckdb", "duckdb-openivm"],
                    )
                    orchestrator._result = BenchmarkResult()
                    orchestrator._benchmark_id = "test"
                    orchestrator.emit = Mock()
                    with patch("services.orchestrator.EngineRunner", side_effect=[crashed, sibling]):
                        failed = orchestrator._run_engines_serial({"duckdb": Mock(), "duckdb-openivm": Mock()})
                    orchestrator._require_engine_outcomes(failed)
                    result = crashed.result.to_dict()
                    expected = ["failed", "not_run", "not_run"] if crash_at == "startup" else ["completed", "failed", "not_run"]
                    self.assertEqual([b["status"] for b in result["batches"]], expected)
                    for batch in result["batches"]:
                        if batch["status"] != "completed":
                            self.assertIsNone(batch["duration_s"])
                    self.assertIn(crash_at.replace("batch2", "batch"), result["error"])
                    self.assertEqual(sibling.result.status, "completed")
                    sibling._run_duckdb_openivm.assert_any_call(3)
                    crashed._engine_mgr.down.assert_called_once()
                    persisted = {call.args[0]: call.args[1] for call in crashed._persist_batch_result.call_args_list}
                    self.assertEqual([persisted[n].status for n in (1, 2, 3)], expected)
                    with patch.dict(os.environ, {"ALLOW_ENGINE_FAILURES": "0"}):
                        with self.assertRaisesRegex(RuntimeError, "Engines failed"):
                            orchestrator._require_engine_outcomes(failed)
                    crashed.result.extra["failure_kind"] = "infrastructure"
                    with self.assertRaisesRegex(RuntimeError, "Engines failed"):
                        orchestrator._require_engine_outcomes(failed)

        for failing_method in ("_up_with_retry", "_resolve_dbt_server_port", "_run_duckdb_ducklake"):
            with self.subTest(failing_method=failing_method):
                value = runner("duckdb", 100)
                getattr(value, failing_method).side_effect = RuntimeError("invalid setup")
                self.assertEqual(value.run().extra["failure_kind"], "infrastructure")

    @patch("services.engine_runner.time.sleep")
    @patch("services.engine_runner.requests.get")
    def test_missing_or_malformed_terminal_results_are_not_engine_crashes(self, get, _sleep):
        import requests
        value = EngineRunner.__new__(EngineRunner)
        value._engine = SimpleNamespace(name="duckdb")
        value._dbt_url = "http://dbt"
        value._result = EngineResult(engine="duckdb")
        for error in (requests.HTTPError("404 not found"), ValueError("invalid JSON")):
            response = Mock()
            response.raise_for_status.side_effect = error if isinstance(error, requests.HTTPError) else None
            response.json.side_effect = error if isinstance(error, ValueError) else None
            get.return_value = response
            with self.subTest(error=type(error)), self.assertRaisesRegex(RuntimeError, "collect a terminal result") as raised:
                value._check_run_result("missing", 1)
            self.assertNotIsInstance(raised.exception, EngineExecutionError)

    def test_sqlite_failed_and_unattempted_durations_are_null(self):
        import json
        import sqlite3
        import tempfile
        value = EngineRunner.__new__(EngineRunner)
        value._engine = SimpleNamespace(name="duckdb")
        value._benchmark_id = "run"
        result = EngineResult(engine="duckdb")
        with tempfile.TemporaryDirectory() as root:
            db = str(Path(root) / "state.db")
            with sqlite3.connect(db) as connection:
                connection.execute("CREATE TABLE engine_batches (benchmark_id, engine, batch_num, status, duration_s, result_json, error)")
                connection.executemany("INSERT INTO engine_batches VALUES ('run','duckdb',?,'pending',0,NULL,NULL)", [(1,), (2,), (3,)])
            for batch, status in zip(result.batches, ("completed", "failed", "not_run")):
                batch.status, batch.duration_s = status, 12.0
                with patch("services.engine_runner.get_db", side_effect=lambda: sqlite3.connect(db)):
                    value._persist_batch_result(batch.batch_num, batch)
            with sqlite3.connect(db) as connection:
                rows = connection.execute("SELECT status,duration_s,result_json FROM engine_batches ORDER BY batch_num").fetchall()
            self.assertEqual([(r[0], r[1]) for r in rows], [("completed", 12), ("failed", None), ("not_run", None)])
            self.assertEqual([json.loads(r[2])["duration_s"] for r in rows], [12, None, None])
    def test_startup_requires_an_observed_engine_exit(self):
        value = EngineRunner.__new__(EngineRunner)
        value._engine = SimpleNamespace(name="spark")
        value._engine_mgr = Mock()
        value._engine_mgr.up.side_effect = RuntimeError("compose startup failed")
        for code, error_type in (("unknown", RuntimeError), ("137", EngineExecutionError)):
            value._engine_mgr.get_exit_code.return_value = code
            with self.subTest(code=code), self.assertRaises(error_type) as raised:
                value._up_with_retry()
            self.assertIs(type(raised.exception), error_type)

    def test_accepted_engine_failure_still_archives_forensics(self):
        import tempfile
        from models.experiments import ExperimentInputs
        from services import oat_runner
        value = Orchestrator.__new__(Orchestrator)
        inputs = ExperimentInputs(engines=["duckdb"])
        value._experiments = [inputs]
        value._oat_run_id = "run"
        value._benchmark_id = "benchmark"
        value._oat_per_exp_dicts = []
        for method in (
            "emit", "_apply_experiment", "_init_benchmark_run_record_from_config",
            "_teardown_existing", "_pre_create_dirs", "_run_datagen",
            "_record_source_row_counts", "_emit_spark_metrics", "_save_benchmark_results",
            "_oat_write_per_experiment_imgs", "_persist_oat_experiment_row", "_update_benchmark_run",
        ):
            setattr(value, method, Mock())
        value._cost_model_bench_enabled = Mock(return_value=False)
        value._compiler_bench_enabled = Mock(return_value=False)
        value._run_benchmark_repetitions = Mock(side_effect=lambda: value._result.engines.update({
            "duckdb": EngineResult(engine="duckdb", status="failed"),
        }))
        with tempfile.TemporaryDirectory() as root:
            value._config = BenchmarkConfig(repo_dir=root)
            with patch.object(oat_runner, "disk_check_ok", return_value=(True, 90)), \
                    patch.object(oat_runner, "disk_check_pct_free", return_value=90), \
                    patch.object(oat_runner, "disk_cleanup_after_experiment") as cleanup, \
                    patch.object(oat_runner, "archive_storage_artifacts"), \
                    patch.object(oat_runner, "archive_compute_artifacts"), \
                    patch.object(oat_runner, "build_per_experiment_dict", return_value={}), \
                    patch.object(oat_runner, "write_per_experiment_outputs"):
                value._run_one_oat_experiment(0, inputs, 10)
            self.assertEqual(value._result.status, "completed")
            self.assertEqual(Path(cleanup.call_args.kwargs["failure_archive_dir"]),
                             Path(root) / "mount/oat-state/run/exp-000/forensics")

    def test_broken_storage_barrier_does_not_fail_surviving_engine(self):
        barrier = Barrier(2)
        barrier.abort()

        entered = False
        with storage_snapshot_barrier(barrier):
            entered = True

        self.assertTrue(entered)

    def test_barrier_break_after_snapshot_still_preserves_result(self):
        class BreakAfterSnapshotStarts:
            calls = 0

            def wait(self):
                self.calls += 1
                if self.calls == 2:
                    raise BrokenBarrierError

        barrier = BreakAfterSnapshotStarts()

        with storage_snapshot_barrier(barrier):
            pass

        self.assertEqual(barrier.calls, 2)

    @patch("services.orchestrator.EngineRunner")
    def test_serial_failure_does_not_skip_next_engine(self, engine_runner):
        failed_runner = Mock()
        failed_runner.run.return_value = EngineResult(
            engine="failed", status="failed", error="boom"
        )
        successful_runner = Mock()
        successful_runner.run.return_value = EngineResult(
            engine="successful", status="completed"
        )
        engine_runner.side_effect = [failed_runner, successful_runner]

        orchestrator = Orchestrator.__new__(Orchestrator)
        orchestrator._config = SimpleNamespace(workload="standard", engines=["failed", "successful"], refresh_rates=())
        orchestrator._result = BenchmarkResult()
        orchestrator._benchmark_id = "test"
        orchestrator.emit = Mock()

        failed = orchestrator._run_engines_serial(
            {"failed": Mock(), "successful": Mock()}
        )

        self.assertEqual(failed, ["failed"])
        successful_runner.run.assert_called_once_with()
        self.assertEqual(orchestrator._result.engines["successful"].status, "completed")

    @patch("services.orchestrator.compute_engine_configs", return_value={})
    def test_host_failure_does_not_skip_cloud_wave(self, _compute_configs):
        orchestrator = Orchestrator.__new__(Orchestrator)
        orchestrator._config = BenchmarkConfig(
            engines=["duckdb", "databricks-enzyme"],
            schedule="serial-host-parallel-cloud",
        )
        orchestrator._result = BenchmarkResult()
        orchestrator.emit = Mock()
        orchestrator._init_parallel_staging = Mock()
        orchestrator._run_engines_serial = Mock(side_effect=lambda _configs: ["duckdb"])

        def run_cloud(_engines, _configs):
            orchestrator._result.engines["databricks-enzyme"] = EngineResult(
                engine="databricks-enzyme", status="completed"
            )

        orchestrator._run_engine_wave = Mock(side_effect=run_cloud)

        with self.assertRaisesRegex(RuntimeError, "Engines failed: duckdb"):
            orchestrator._run_serial_host_parallel_cloud()

        orchestrator._run_engine_wave.assert_called_once()


class DatabricksFailureDiagnosticsTest(unittest.TestCase):
    def test_explain_observer_runs_after_initial_batch_timer_and_not_on_refresh(self):
        for batch_num in (1, 2):
            with self.subTest(batch_num=batch_num):
                runner = EngineRunner.__new__(EngineRunner)
                runner._engine = SimpleNamespace(name="databricks-enzyme")
                runner._config = SimpleNamespace(workload="standard", scale_factor=10)
                runner._result = EngineResult(engine="databricks-enzyme")
                batch = runner._result.batches[batch_num - 1]
                for name in ("_emit", "_persist_batch_result", "_batch_loader_append", "_capture_delta_stats",
                             "_databricks_enzyme_warmup", "_ensure_cpu_measurement_status", "_export_query_plans",
                             "_export_databricks_enzyme_metrics", "_collect_databricks_enzyme_flow_metrics",
                             "_save_openivm_ops_chart", "_capture_storage_metrics"):
                    setattr(runner, name, Mock())
                runner._run_databricks_enzyme = Mock(return_value="run")

                def observe(_sf):
                    self.assertEqual(batch.duration_s, 10)
                    self.assertEqual(batch.extra["wall_window_end_ms"], 110000)

                runner._export_databricks_enzyme_explain = Mock(side_effect=observe)
                with patch("services.engine_runner.time.time", side_effect=[100, 110, 110]), \
                        patch("services.engine_runner.time.monotonic", side_effect=[200, 330]):
                    runner._run_batch(batch_num)
                self.assertEqual(batch.duration_s, 10)
                self.assertEqual(batch.status, "completed")
                if batch_num == 1:
                    runner._export_databricks_enzyme_explain.assert_called_once_with(10)
                    self.assertEqual(batch.extra["databricks_explain_s"], 130)
                else:
                    runner._export_databricks_enzyme_explain.assert_not_called()

    def setUp(self):
        self.run = {
            "started_at": "2026-10-13T19:40:00+00:00",
            "full_refresh": False,
            "nodes": [{"name": "fact_market_history", "status": "error",
                       "message": "[TASK_FAILED_EXECUTOR_LOSS] Command exited with code 52, oom"}],
        }
        self.events = {"pipelines": [{
            "table": "fact_market_history", "updates": [{
                "creation_time": 1791920401000, "state": "UpdateInfoState.FAILED",
                "full_refresh": False,
                "events": [
                    {"details": {"abnormal_termination": {"cause": "OUT_OF_MEMORY"}}},
                    {"details": {"resource_info": {"vertical_autoscaling_info": [
                        {"scaling_decision": "WILL_SCALE_UP"}
                    ]}}},
                ],
            }],
        }]}

    def classifier(self, batch_num=2):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._dbt_url = "http://dbt"
        runner._emit = Mock()
        runner._export_databricks_enzyme_pipeline_events = Mock(return_value=self.events)
        with patch("services.engine_runner.requests.get") as get:
            get.return_value.json.return_value = self.run
            result = runner._is_databricks_transient("failed-run", batch_num)
        return result, runner

    def test_oom_with_explicit_scale_up_retries_refresh(self):
        result, runner = self.classifier()
        self.assertTrue(result[0])
        self.assertIn("OUT_OF_MEMORY", result[1])
        runner._export_databricks_enzyme_pipeline_events.assert_called_once_with(2)

    def test_driver_disconnect_is_retryable_but_mixed_sql_failure_is_not(self):
        self.run["nodes"] = [{
            "name": "trades_history", "status": "error",
            "message": "Communication lost with driver. Cluster "
                       "1016-223934-sjcqo5z-v2n was not reachable for 120 seconds.",
        }]
        result, runner = self.classifier()
        self.assertTrue(result[0])
        runner._export_databricks_enzyme_pipeline_events.assert_not_called()
        self.run["nodes"].append({
            "name": "other_model", "status": "error", "message": "UNRESOLVED_COLUMN"
        })
        result, _runner = self.classifier()
        self.assertFalse(result[0])

    @patch("services.engine_runner.time.sleep")
    @patch("services.engine_runner.requests.get")
    @patch("services.engine_runner.requests.post")
    def test_driver_disconnect_retries_refresh_without_reappending_sources(self, post, get, sleep):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._config = SimpleNamespace(workload="standard", scale_factor=10)
        runner._dbt_url = "http://dbt"
        runner._result = EngineResult(engine="databricks-enzyme")
        batch = runner._result.batches[1]
        for name in ("_emit", "_stream_dbt_progress", "_save_run_result"):
            setattr(runner, name, Mock())
        message = ("Communication lost with driver. Cluster "
                   "1016-223934-sjcqo5z-v2n was not reachable for 120 seconds.")
        get.return_value.json.return_value = {
            "nodes": [{"name": "trades_history", "status": "error", "message": message}]
        }
        append_response, failed_response, success_response = Mock(), Mock(), Mock()
        append_response.status_code = 200
        append_response.json.return_value = {"status": "ok"}
        failed_response.json.return_value = {"run_id": "unreachable"}
        success_response.json.return_value = {"run_id": "recovered"}
        post.side_effect = [append_response, failed_response, success_response]

        def check(run_id, batch_num):
            self.assertEqual(batch_num, 2)
            batch.status = "failed" if run_id == "unreachable" else "completed"
            batch.error = message if run_id == "unreachable" else ""

        runner._check_run_result = Mock(side_effect=check)
        self.assertEqual(runner._run_databricks_enzyme(2), "recovered")
        self.assertEqual([call.args[0] for call in post.call_args_list], [
            "http://dbt/sources/databricks-enzyme/append/2/10",
            "http://dbt/run/databricks-enzyme",
            "http://dbt/run/databricks-enzyme",
        ])
        for call in post.call_args_list[1:]:
            self.assertEqual(call.kwargs["json"], {"scale_factor": 10, "full_refresh": False})
        runner._save_run_result.assert_any_call("unreachable", 2, suffix="-attempt1")
        runner._save_run_result.assert_any_call("recovered", 2)
        sleep.assert_called_once()
        self.assertEqual(batch.status, "completed")

    def test_scale_up_requires_matching_latest_failed_update(self):
        for case in ("no_oom", "no_scale_up", "old", "completed", "full_refresh",
                     "newer_update", "ambiguous", "missing_started_at"):
            with self.subTest(case=case):
                events = deepcopy(self.events)
                run = deepcopy(self.run)
                update = events["pipelines"][0]["updates"][0]
                if case == "no_oom":
                    update["events"].pop(0)
                elif case == "no_scale_up":
                    update["events"].pop()
                elif case == "old":
                    update["creation_time"] -= 2000
                elif case == "completed":
                    update["state"] = "UpdateInfoState.COMPLETED"
                elif case == "full_refresh":
                    update["full_refresh"] = True
                elif case == "newer_update":
                    events["pipelines"][0]["updates"].append({
                        "creation_time": update["creation_time"] + 1,
                        "state": "COMPLETED", "full_refresh": False,
                    })
                elif case == "ambiguous":
                    events["pipelines"].append(deepcopy(events["pipelines"][0]))
                else:
                    run.pop("started_at")
                self.assertEqual(EngineRunner._databricks_scale_up_models(run, events), set())

    def test_initialization_does_not_use_scale_up_recovery(self):
        result, runner = self.classifier(batch_num=1)
        self.assertFalse(result[0])
        runner._export_databricks_enzyme_pipeline_events.assert_not_called()
        self.run["full_refresh"] = True
        result, runner = self.classifier()
        self.assertFalse(result[0])
        runner._export_databricks_enzyme_pipeline_events.assert_not_called()

    def test_sql_error_prevents_retry_even_when_another_node_can_scale(self):
        self.run["nodes"].append({
            "name": "other_model", "status": "error", "message": "UNRESOLVED_COLUMN"
        })
        result, _runner = self.classifier()
        self.assertFalse(result[0])

    def test_oom_without_scale_up_does_not_retry(self):
        self.events["pipelines"][0]["updates"][0]["events"].pop()
        result, _runner = self.classifier()
        self.assertFalse(result[0])

    @patch("services.engine_runner.time.sleep")
    @patch("services.engine_runner.requests.post")
    def test_scale_up_retries_are_bounded_and_preserve_final_error(self, post, sleep):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._config = SimpleNamespace(workload="standard", scale_factor=10)
        runner._dbt_url = "http://dbt"
        runner._result = EngineResult(engine="databricks-enzyme")
        batch = runner._result.batches[1]
        for name in ("_emit", "_stream_dbt_progress", "_save_run_result"):
            setattr(runner, name, Mock())
        runner._is_databricks_transient = Mock(return_value=(True, "WILL_SCALE_UP"))
        post.return_value.json.return_value = {"run_id": "still-oom"}

        def fail(*_args):
            batch.status = "failed"
            batch.error = "oom"

        runner._check_run_result = Mock(side_effect=fail)
        with patch("services.engine_runner.DATABRICKS_ENZYME_MAX_RETRIES", 2):
            self.assertEqual(runner._run_databricks_enzyme_dbt_with_retry(2, False), "still-oom")
        self.assertEqual(post.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        runner._save_run_result.assert_called_with("still-oom", 2)
        self.assertEqual(batch.status, "failed")
        self.assertEqual(batch.error, "oom")

    @patch("services.engine_runner.time.sleep")
    @patch("services.engine_runner.requests.post")
    def test_recovery_keeps_refresh_payload_and_archives_attempt(self, post, sleep):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._config = SimpleNamespace(workload="standard", scale_factor=10)
        runner._dbt_url = "http://dbt"
        runner._result = EngineResult(engine="databricks-enzyme")
        batch = runner._result.batches[1]
        for name in ("_emit", "_stream_dbt_progress", "_save_run_result"):
            setattr(runner, name, Mock())
        runner._is_databricks_transient = Mock(return_value=(True, "WILL_SCALE_UP"))
        post.return_value.json.side_effect = [{"run_id": "oom"}, {"run_id": "scaled"}]

        def check(run_id, batch_num):
            self.assertEqual(batch_num, 2)
            batch.status = "failed" if run_id == "oom" else "completed"
            batch.error = "oom" if run_id == "oom" else ""

        runner._check_run_result = Mock(side_effect=check)
        self.assertEqual(runner._run_databricks_enzyme_dbt_with_retry(2, False), "scaled")
        self.assertEqual(post.call_count, 2)
        for call in post.call_args_list:
            self.assertEqual(call.kwargs["json"], {"scale_factor": 10, "full_refresh": False})
            self.assertEqual(call.args[0], "http://dbt/run/databricks-enzyme")
        runner._save_run_result.assert_any_call("oom", 2, suffix="-attempt1")
        runner._save_run_result.assert_any_call("scaled", 2)
        self.assertEqual(batch.status, "completed")
        sleep.assert_called_once()

    @patch("services.engine_runner.time.time", side_effect=[100, 103, 103])
    def test_failed_refresh_captures_events_and_retains_error_and_timing(self, _time):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._engine = SimpleNamespace(name="databricks-enzyme")
        runner._result = EngineResult(engine="databricks-enzyme")
        batch = runner._result.batches[1]
        for name in (
            "_emit", "_persist_batch_result", "_batch_loader_append",
            "_capture_delta_stats", "_databricks_enzyme_warmup",
            "_ensure_cpu_measurement_status", "_export_databricks_enzyme_metrics",
            "_save_openivm_ops_chart", "_capture_storage_metrics",
        ):
            setattr(runner, name, Mock())

        def failed_refresh(_batch_num):
            batch.status = "failed"
            batch.error = "JVM_OUT_OF_MEMORY"
            return "failed-run"

        def capture_events(_batch_num, result):
            self.assertEqual(result.duration_s, 3)
            self.assertEqual(result.extra["wall_window_start_ms"], 100000)
            self.assertEqual(result.extra["wall_window_end_ms"], 103000)

        runner._run_databricks_enzyme = Mock(side_effect=failed_refresh)
        runner._collect_databricks_enzyme_flow_metrics = Mock(side_effect=capture_events)
        runner._run_batch(2)

        runner._collect_databricks_enzyme_flow_metrics.assert_called_once_with(2, batch)
        runner._export_databricks_enzyme_metrics.assert_not_called()
        runner._capture_storage_metrics.assert_not_called()
        runner._save_openivm_ops_chart.assert_not_called()
        self.assertEqual(batch.status, "failed")
        self.assertEqual(batch.error, "JVM_OUT_OF_MEMORY")
        self.assertEqual(batch.duration_s, 3)
        self.assertEqual(runner._persist_batch_result.call_count, 2)


class OpenIvmValidationHookTest(unittest.TestCase):
    def test_databricks_failed_validation_payload_survives_http_error(self):
        import requests

        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._engine = SimpleNamespace(name="databricks-openivm")
        runner._result = EngineResult(engine="databricks-openivm")
        runner._dbt_url = "http://dbt.invalid"
        for name in ("_emit", "_persist_batch_result", "_batch_loader_append", "_capture_delta_stats",
                     "_databricks_enzyme_warmup", "_ensure_cpu_measurement_status"):
            setattr(runner, name, Mock())
        runner._run_databricks_openivm = Mock(return_value="run")
        payload = {"status": "error", "models": [{"model": "trade_volume_stats", "missing_rows": 1,
                                                   "extra_rows": 0, "diagnostics": {"sample": "retained"}}]}
        validation = Mock()
        validation.json.return_value = payload
        validation.raise_for_status.side_effect = requests.HTTPError("422 validation failed")
        with patch("services.engine_runner.requests.post", side_effect=[Mock(), validation]), \
                patch.dict("os.environ", {"OPENIVM_VALIDATE": "1"}):
            with self.assertRaisesRegex(requests.HTTPError, "422 validation failed"):
                runner._run_batch(3)
        batch = runner._result.batches[2]
        self.assertEqual(batch.status, "failed")
        self.assertEqual(batch.extra["openivm_validation"], payload)
        runner._persist_batch_result.assert_called_with(3, batch)

    def runner(self, repo_dir, scale_factor):
        from services.engine_runner import EngineRunner
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = SimpleNamespace(workload="standard")
        runner._engine = SimpleNamespace(name="fabric-openivm-jvm-35")
        runner._config = SimpleNamespace(workload="standard", repo_dir=repo_dir, scale_factor=scale_factor)
        runner._dbt_url = "http://dbt.invalid"
        runner._emit = Mock()
        return runner

    def test_validation_uses_digest_at_every_scale_and_engine_specific_artifacts(self):
        from tempfile import TemporaryDirectory
        for engine in ("fabric-openivm-jvm-35", "spark-openivm"):
            for sf in (10, 100):
                with self.subTest(engine=engine, sf=sf), TemporaryDirectory() as repo, \
                        patch("services.engine_runner.requests.post") as post:
                    post.return_value = Mock(status_code=200)
                    post.return_value.json.return_value = {
                        "status": "passed", "models_checked": 49, "validation_method": "count_hash_rounded"
                    }
                    runner = self.runner(repo, sf)
                    runner._engine.name = engine
                    runner._validate_spark_openivm("run", 2)
                    self.assertEqual(post.call_args.args[0], f"http://dbt.invalid/validate/{engine}/run")
                    self.assertNotIn("json", post.call_args.kwargs)
                    self.assertTrue((Path(repo) / f"mount/results/{sf}/dbt-server/validation-{engine}-batch2.json").exists())

    def test_failed_comparison_fails_batch_at_any_scale(self):
        from tempfile import TemporaryDirectory
        from services.engine_runner import OpenIvmValidationError
        with TemporaryDirectory() as repo, patch("services.engine_runner.requests.post") as post:
            post.return_value = Mock(status_code=200)
            post.return_value.json.return_value = {"status": "failed", "validation_method": "count_hash_rounded"}
            with self.assertRaisesRegex(OpenIvmValidationError, "validation failed"):
                self.runner(repo, 10)._validate_spark_openivm("run", 2)

    def test_lost_statement_is_reported_as_not_compared_rather_than_a_row_diff(self):
        from tempfile import TemporaryDirectory
        from services.engine_runner import OpenIvmValidationError
        failures = [
            {"schema": "s", "name": "lost", "diff_count": -1,
             "error": "Runtime Error\n  Livy statement poll failed (HTTP 404)"},
            {"schema": "s", "name": "wrong", "diff_count": 3},
        ]
        with TemporaryDirectory() as repo, patch("services.engine_runner.requests.post") as post:
            post.return_value = Mock(status_code=500)
            post.return_value.json.return_value = {"status": "failed", "failures": failures}
            with self.assertRaises(OpenIvmValidationError) as raised:
                self.runner(repo, 100)._validate_spark_openivm("run", 2)
        message = str(raised.exception)
        self.assertIn("s.lost not compared: Runtime Error Livy statement poll failed (HTTP 404)", message)
        self.assertNotIn("diff=-1", message)
        self.assertIn("s.wrong diff=3", message)


if __name__ == "__main__":
    unittest.main()
