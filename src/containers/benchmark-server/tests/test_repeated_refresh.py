import csv
import gzip
import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, call, patch

BENCHMARK_SERVER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHMARK_SERVER))

from models.config import BenchmarkConfig
from models.experiments import ExperimentInputs, parse_experiments_json
from models.result import BatchResult, EngineResult
from services import oat_runner
from services.engine_runner import EngineRunner
from services.oat_runner import apply_experiment_env, generate_results_csv
from services.source_row_counts import activate_refresh_rate, collect_source_row_counts
from services.orchestrator import Orchestrator
from services.resource_calc import compute_engine_configs


class RepeatedRefreshTest(unittest.TestCase):
    def test_sql_command_spans_map_spark_events_without_a_write_target(self):
        from services.spark_metrics import _model_command_windows, build_engine_rows, read_batch_windows

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            events = root / 'events'
            events.mkdir()
            with (events / 'events_1_app').open('w') as log:
                for execution_id, time_ms in enumerate((15, 25, 35, 55), start=1):
                    log.write(json.dumps({'Event': 'SparkListenerSQLExecutionStart', 'executionId': execution_id,
                                          'time': time_ms, 'physicalPlanDescription': 'scan only'}) + '\n')
                log.write(json.dumps({'Event': 'SparkListenerJobStart', 'Job ID': 3, 'Stage IDs': [4],
                                      'Properties': {'spark.sql.execution.id': '2'}}) + '\n')
                log.write(json.dumps({'Event': 'SparkListenerTaskEnd', 'Stage ID': 4,
                                      'Task Info': {'Task ID': 5, 'Finish Time': 28},
                                      'Task Metrics': {'Input Metrics': {'Bytes Read': 4096}}}) + '\n')
            db_path = str(root / 'benchmark.db')
            with sqlite3.connect(db_path) as db:
                db.execute('CREATE TABLE engine_batches(benchmark_id, engine, batch_num, result_json)')
                extra = {'wall_window_start_ms': 10, 'wall_window_end_ms': 40,
                         'engine_result': {'sql_statements': [
                             {'phase': phase, 'model_id': model, 'started_at_ms': start, 'duration_s': 0.01}
                             for phase, model, start in [('source', 'source', 10), ('maintenance', 'm', 20),
                                                         ('maintenance', 'n', 30), ('observer', 'validation', 50)]
                         ]}}
                db.execute('INSERT INTO engine_batches VALUES (?, ?, ?, ?)',
                           ('bench', 'spark', 2, json.dumps({'extra': extra})))
            windows = read_batch_windows(db_path, 'bench', 'spark')
            model_windows = _model_command_windows(db_path, 'bench', 'spark')
            long_rows, _, executions, _, _ = build_engine_rows('spark', '1', 'bench', str(events), windows, model_windows)
            self.assertEqual([(row['batch'], row['dbt_model']) for row in executions],
                             [(2, None), (2, 'm'), (2, 'n'), (None, None)])
            (input_bytes,) = [row for row in long_rows if row['metric_name'] == 'input_bytes']
            self.assertEqual((input_bytes['batch'], input_bytes['dbt_model'], input_bytes['metric_value']),
                             (2, 'm', 4096))

    def test_extended_sweep_shares_source_settings_and_selects_each_rate(self):
        preset = BENCHMARK_SERVER / "experiments" / "sf100-extended-tpcdi-compounded.json"
        inputs = parse_experiments_json(preset.read_text())
        self.assertEqual([experiment.batch_count for experiment in inputs], [21, 21])
        self.assertEqual([experiment.refresh_pct for experiment in inputs], ["1", "5"])
        self.assertEqual(len({Orchestrator._refresh_group_key(experiment) for experiment in inputs}), 1)
        for experiment in inputs:
            self.assertEqual(experiment.scale_factor, 100)
            self.assertEqual(experiment.workload, "databricks-dense")
            self.assertEqual(experiment.engines, ["duckdb", "materialize-emulator", "databricks-enzyme"])
            self.assertEqual(experiment.databricks_refresh_policy, "FULL")
            self.assertEqual(experiment.schedule, "serial")
        self.assertEqual(inputs[0].to_compose_env()["REFRESH_RATES"], "1,5")
        retry = preset.with_name("sf100-extended-tpcdi-compounded-5.json")
        self.assertEqual(
            parse_experiments_json(retry.read_text()),
            [replace(inputs[1], engines=["materialize-emulator"], refresh_rates=("5",))],
        )
        for invalid in ([2, 5, 6], [1, 5, 5], [1, True, 5], [1, "NaN"]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                ExperimentInputs(repeated_refresh=True, refresh_count=1, refresh_rates=invalid)

    def test_switching_refresh_rates_preserves_the_initial_snapshot(self):
        with tempfile.TemporaryDirectory() as root:
            delta = Path(root).resolve()
            (delta / "batch1").mkdir()
            (delta / "refresh-group.json").write_text(json.dumps({
                "unavailable_rates": {"20": "needs more than 1200 days"},
            }))
            for rate in ("1", "5"):
                variant = delta / f"rate-{rate}"
                variant.mkdir()
                (variant / "refresh-plan.json").write_text(json.dumps({"refresh_pct": rate}))
                for batch in range(2, 22):
                    (variant / f"batch{batch}").mkdir()
            for rate in ("5", "1"):
                activate_refresh_rate(delta, rate, 20)
                self.assertEqual(len(list(delta.glob("batch*"))), 21)
                self.assertEqual(json.loads((delta / "refresh-plan.json").read_text())["refresh_pct"], rate)
                self.assertEqual((delta / "batch2").resolve(), delta / f"rate-{rate}" / "batch2")
                self.assertFalse((delta / "batch1").is_symlink())
            with self.assertRaisesRegex(ValueError, "needs more than 1200 days"):
                activate_refresh_rate(delta, "20", 20)

    def test_percentage_sweep_prepares_once_and_starts_each_arm_fresh(self):
        preset = BENCHMARK_SERVER / "experiments" / "sf100-extended-tpcdi-compounded.json"
        with tempfile.TemporaryDirectory() as root:
            orchestrator = Orchestrator(BenchmarkConfig(repo_dir=root))
            orchestrator._experiments = parse_experiments_json(preset.read_text())
            orchestrator._oat_run_id = "run"
            for method in (
                "_teardown_existing", "_pre_create_dirs", "_clean_mount", "_phase1_prep",
                "_init_benchmark_run_record_from_config", "_apply_experiment", "_run_datagen",
                "_record_source_row_counts", "_run_benchmark_repetitions", "_emit_spark_metrics",
                "_save_benchmark_results", "_oat_write_per_experiment_imgs", "_persist_oat_experiment_row",
            ):
                setattr(orchestrator, method, Mock())
            with (
                patch.object(oat_runner, "disk_check_ok", return_value=(True, 90)),
                patch.object(oat_runner, "disk_check_pct_free", return_value=90),
                patch.object(oat_runner, "disk_cleanup_after_experiment") as cleanup,
                patch.object(oat_runner, "write_per_experiment_outputs"),
                patch("services.orchestrator.activate_refresh_rate") as activate,
            ):
                orchestrator._phase0_one_time_prep(orchestrator._experiments)
                for idx, experiment in enumerate(orchestrator._experiments):
                    orchestrator._run_one_oat_experiment(idx, experiment, 10)
            delta = Path(root) / "mount/raw/100/delta"
            orchestrator._phase1_prep.assert_called_once()
            orchestrator._run_datagen.assert_called_once_with(0)
            self.assertEqual(orchestrator._experiments[0].to_compose_env()["REFRESH_HORIZON"], "53")
            self.assertEqual(activate.call_args_list, [call(delta, rate, 20) for rate in ("1", "5")])
            self.assertEqual(orchestrator._run_benchmark_repetitions.call_count, 2)
            self.assertEqual(orchestrator._teardown_existing.call_count, 3)
            self.assertEqual([entry.kwargs["keep_raw"] for entry in cleanup.call_args_list],
                             [True, False])

    def test_extended_spark_profile_includes_post_batch_without_widening_timed_window(self):
        from services.spark_metrics import _write_extended_profile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            events = root / "events"
            events.mkdir()
            with (events / "events_1_app").open("w") as event_log:
                for event in (
                    {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"secret": "omit"}},
                    {"Event": "SparkListenerJobStart", "Job ID": 5, "Stage IDs": [2],
                     "Properties": {"secret": "omit", "spark.sql.execution.id": "42"}},
                ):
                    event_log.write(json.dumps(event) + "\n")
            _write_extended_profile(
                tmp, "spark-openivm", str(events),
                [{"start_ms": 15, "batch": 2}, {"start_ms": 25, "batch": None}],
                {2: (10, 20)}, {2: (5, 30)},
            )
            with gzip.open(root / "spark-openivm-executions.jsonl.gz", "rt") as f:
                rows = [json.loads(line) for line in f]
            with gzip.open(root / "spark-openivm-plan-events.jsonl.gz", "rt") as f:
                jobs = [json.loads(line) for line in f]
            self.assertEqual([row["phase"] for row in rows], ["timed", "post_batch"])
            self.assertEqual([row["profile_batch"] for row in rows], [2, 2])
            self.assertEqual([row["batch"] for row in rows], [2, None])
            self.assertEqual(jobs, [{"Event": "SparkListenerJobStart", "app_id": "app",
                                     "Job ID": 5, "Stage IDs": [2], "executionId": "42"}])

    def test_thread_overrides_are_independent_and_do_not_leak_between_experiments(self):
        inputs = ExperimentInputs.from_dict({
            "databricks_dbt_threads": 2, "spark_tunables": {"dbt_threads": 4},
        })
        self.assertEqual(ExperimentInputs.from_dict(inputs.to_dict()), inputs)
        with patch.dict(os.environ, {}, clear=True):
            apply_experiment_env(inputs)
            self.assertEqual(os.environ["DATABRICKS_DBT_THREADS"], "2")
            self.assertEqual(os.environ["SPARK_DBT_THREADS"], "4")
            apply_experiment_env(ExperimentInputs())
            self.assertNotIn("DATABRICKS_DBT_THREADS", os.environ)
            self.assertNotIn("SPARK_DBT_THREADS", os.environ)
        rows = list(csv.DictReader(io.StringIO(generate_results_csv({"experiments": [{
            "inputs": inputs.to_dict(),
        }]}))))
        self.assertEqual(rows[0]["databricks_dbt_threads"], "2")
        self.assertEqual(rows[0]["spark_dbt_threads"], "4")
        for invalid in (0, -1, True, 1.5, "4"):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "positive integer"):
                ExperimentInputs(databricks_dbt_threads=invalid)

    def test_generated_and_loaded_rows_remain_distinct_in_plan_and_csv(self):
        with tempfile.TemporaryDirectory() as root:
            def table(path, rows):
                log = Path(root, path, "_delta_log")
                log.mkdir(parents=True)
                (log / "00000000000000000000.json").write_text(json.dumps({
                    "add": {"path": "part.parquet", "stats": json.dumps({"numRecords": rows})},
                }) + "\n")
            for path, rows in (("batch1/trade", 100), ("batch1/time", 86),
                               ("batch1/batch_date", 1), ("audit", 2), ("batch2/trade", 2)):
                table(path, rows)
            plan = {"initial_rows": 102,
                    "initial_tables": {"trade": 100, "time": 0, "batch_date": 0, "audit": 2},
                    "rounds": [{"batch_num": 2, "before_rows": 102,
                                "inserted_rows": 2, "resulting_rows": 104,
                                "tables": {"trade": {"inserted_rows": 2}}}]}
            counts = collect_source_row_counts(root, 2, refresh_plan=plan)
            self.assertEqual(counts["generated_batches"]["1"]["total_rows"], 189)
            self.assertEqual(counts["batches"]["1"]["total_rows"], 102)
            self.assertEqual(collect_source_row_counts(root, 2)["batches"]["1"]["total_rows"], 187)
            rows = list(csv.DictReader(io.StringIO(generate_results_csv({"experiments": [{
                "inputs": {"engines": ["duckdb"], "repeated_refresh": True, "refresh_count": 1},
                "source_row_counts": counts,
            }]}))))
            self.assertEqual(rows[0]["source_rows"], "102")
            self.assertEqual(rows[0]["generated_source_rows"], "189")
            self.assertEqual(rows[0]["source_rows_after"], rows[1]["source_rows_before"])
            self.assertEqual(rows[1]["source_rows_after"], "104")
            plan["rounds"][0]["tables"]["trade"]["inserted_rows"] = 3
            with self.assertRaisesRegex(ValueError, "does not match its refresh plan"):
                collect_source_row_counts(root, 2, refresh_plan=plan)

    def test_real_engine_configuration_and_runner_initialization(self):
        for repeated, workload, count in (
            (False, "standard", 3), (True, "standard", 21),
            (True, "databricks", 21),
            (True, "databricks-dense", 21),
        ):
            with self.subTest(repeated=repeated, workload=workload):
                config = BenchmarkConfig(
                    repeated_refresh=repeated, workload=workload,
                    engines=["duckdb-openivm"], host_cores=8, host_memory_gb=32,
                )
                engine = compute_engine_configs(config)["duckdb-openivm"]
                runner = EngineRunner(config, engine, Mock())
                self.assertEqual(len(runner.result.batches), count)
                self.assertEqual(config.batch_2_days, 0 if workload == "standard" else 1)
        with self.assertRaises(ValueError):
            BenchmarkConfig(repeated_refresh=True, refresh_pct="NaN")

    def test_materialize_appends_and_fences_every_dense_refresh(self):
        name = "materialize-emulator"
        config = BenchmarkConfig(repeated_refresh=True, workload="databricks-dense",
                                 engines=[name], host_cores=32, host_memory_gb=128)
        runner = EngineRunner(config, compute_engine_configs(config)[name], Mock())
        for operation in ("_stream_dbt_progress", "_check_run_result"):
            setattr(runner, operation, Mock())
        with patch("services.engine_runner.requests.post") as post:
            post.return_value.json.return_value = {"run_id": "initial", "tables": {"staging_trade": 15}}
            for batch in range(1, config.batch_count + 1):
                runner._run_materialize_emulator(batch)
        actions = [c.args[0].split(name, 1)[-1] for c in post.call_args_list]
        expected = ["/init", "", "/fence"]
        for n in range(2, 22):
            expected.extend([f"/append/{n}", "/fence"])
        self.assertEqual(actions, expected)
        self.assertEqual(sum("completion_fence" in b.extra for b in runner.result.batches), 21)
        self.assertEqual(runner.result.batches[-1].extra["source_rows_copied"], {"staging_trade": 15})

    def test_datagen_failure_keeps_generator_logs_and_stops_containers(self):
        from contextlib import nullcontext
        for engine in ("duckdb", "risingwave"):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as root:
                orchestrator = Orchestrator.__new__(Orchestrator)
                orchestrator._config = BenchmarkConfig(
                    repo_dir=root, repeated_refresh=True, engines=[engine],
                )
                orchestrator._oat_run_id = "run"
                generator_log = Path(root, "mount/datagen-cache/3/digen/horizon-2/generator.log")
                generator_log.parent.mkdir(parents=True)
                generator_log.write_text("Exception in thread HouseKeeper")
                orchestrator.emit = Mock()
                orchestrator._heartbeat = Mock(side_effect=lambda _: nullcontext())
                manager = Mock()
                manager.logs.return_value = "generator thread failed writing HoldingHistory"
                def fail(**kwargs):
                    if kwargs["services"] == ["iceberg-minio"]:
                        self.assertTrue(kwargs["detach"])
                        return
                    self.assertEqual(kwargs["services"], ["tpc-di-gen", "spark-digen-delta"])
                    kwargs["stream_callback"]("generator started")
                    raise RuntimeError("compose timed out")
                manager.up.side_effect = fail
                with patch("services.orchestrator.DockerManager", return_value=manager):
                    with self.assertRaisesRegex(RuntimeError, "generator thread failed"):
                        orchestrator._run_datagen(7)
                expected_services = [["tpc-di-gen", "spark-digen-delta"]]
                if engine == "risingwave":
                    expected_services.insert(0, ["iceberg-minio"])
                self.assertEqual(
                    [call.kwargs["services"] for call in manager.up.call_args_list], expected_services,
                )
                manager.down.assert_called_once()
                for log_dir in ("mount/logs/3/datagen", "mount/oat-state/run/exp-007/datagen"):
                    log = Path(root, log_dir, "horizon-2.log").read_text()
                    self.assertIn("generator started", log)
                    self.assertIn("HoldingHistory", log)
                    self.assertIn("HouseKeeper", Path(root, log_dir, "generator-horizon-2.log").read_text())

    def test_legacy_defaults_and_both_repeated_workloads(self):
        self.assertEqual(BenchmarkConfig().batch_count, 3)
        self.assertFalse(ExperimentInputs().repeated_refresh)
        for workload, days in (("standard", 0), ("databricks", 1), ("databricks-dense", 1)):
            inputs = parse_experiments_json(json.dumps({"experiments": [{
                "repeated_refresh": True, "workload": workload,
            }]}))[0]
            self.assertEqual((inputs.refresh_count, inputs.refresh_pct), (20, "1"))
            self.assertEqual(inputs.to_compose_env()["TPCDI_BATCH_2_DAYS"], str(days))
            self.assertEqual(inputs.to_compose_env()["REPEATED_REFRESH"], "1")
            self.assertEqual(ExperimentInputs.from_dict(inputs.to_dict()), inputs)
            self.assertEqual(BenchmarkConfig(repeated_refresh=True).batch_count, 21)

    def test_invalid_knobs_fail_before_running_engines(self):
        for overrides in (
            {"workload": "unknown"}, {"refresh_horizon": 1}, {"refresh_horizon": 1201}, {"refresh_count": 0}, {"refresh_count": 2.5},
            {"refresh_count": True}, {"refresh_pct": "NaN"},
            {"refresh_pct": "Infinity"}, {"refresh_pct": "0"},
            {"refresh_pct": "-1"}, {"batch_2_delete_pct": "1"},
            {"feature_flags": {"compiler_bench": True}},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                ExperimentInputs.from_dict({"repeated_refresh": True, **overrides})

    def test_runner_initializes_once_and_keeps_all_refresh_results(self):
        runner = EngineRunner.__new__(EngineRunner)
        runner._config = BenchmarkConfig(repeated_refresh=True, refresh_count=4)
        runner._built_engine_images = set()
        runner._engine = Mock(name="spark")
        runner._engine.name = "spark"
        runner._parallel = False
        runner._result = EngineResult(engine="spark", batches=[BatchResult(i) for i in range(1, 6)])
        runner._emit = Mock()
        runner._override_file = runner._batch_override_file = None
        runner._compiler_bench_enabled = Mock(return_value=False)
        for method in ("_batch_loader_init", "_up_with_retry", "_wait_for_dbt_health",
                       "_start_stats", "_capture_delta_stats", "_fetch_sql_analysis",
                       "_fetch_lineage", "_stop_stats", "_collect_feldera_debug", "_capture_logs",
                       "_databricks_enzyme_drop_mvs", "_fabric_cleanup", "_cleanup_staging"):
            setattr(runner, method, Mock())
        runner._engine_mgr = Mock()
        runner._run_batch = Mock()
        runner.run()
        runner._batch_loader_init.assert_called_once()
        self.assertEqual([call.args[0] for call in runner._run_batch.call_args_list], [1, 2, 3, 4, 5])
        runner.run()
        runner._engine_mgr.build.assert_called_once()
        self.assertEqual(runner._up_with_retry.call_count, 2)
        self.assertEqual(len(runner.result.batches), 5)

    def test_artifacts_keep_rounds_above_three(self):
        with tempfile.TemporaryDirectory() as root:
            log = Path(root, "batch5/trade/_delta_log")
            log.mkdir(parents=True)
            (log / "00000000000000000000.json").write_text(json.dumps({
                "add": {"path": "part.parquet", "stats": json.dumps({"numRecords": 7})},
            }) + "\n")
            self.assertEqual(collect_source_row_counts(root, 5)["batches"]["5"]["total_rows"], 7)
        csv_text = generate_results_csv({"experiments": [{
            "inputs": {"engines": ["duckdb"], "repeated_refresh": True, "refresh_count": 4},
            "source_row_counts": {"refresh_plan": {"rounds": [{
                "batch_num": 5, "before_rows": 100, "resulting_rows": 107,
            }]}},
        }]})
        rows = list(csv.DictReader(io.StringIO(csv_text)))
        self.assertEqual(len(rows), 5)
        self.assertEqual(rows[-1]["source_rows_before"], "100")
        self.assertEqual(rows[-1]["source_rows_after"], "107")

    def test_generator_sizing_remeasures_horizon_and_preserves_initial_counts(self):
        for engine in ("duckdb", "risingwave"):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as root:
                delta = Path(root, "mount/raw/3/delta")
                delta.mkdir(parents=True)
                orchestrator = Orchestrator.__new__(Orchestrator)
                orchestrator._config = BenchmarkConfig(
                    repo_dir=root, repeated_refresh=True, engines=[engine],
                )
                orchestrator.emit = Mock()
                from contextlib import nullcontext
                orchestrator._heartbeat = Mock(side_effect=lambda _: nullcontext())
                manager = Mock()
                manager.get_exit_code.return_value = "0"
                generations = []
                def generate(**kwargs):
                    if kwargs["services"] == ["iceberg-minio"]:
                        self.assertTrue(kwargs["detach"])
                        return
                    self.assertEqual(kwargs["services"], ["tpc-di-gen", "spark-digen-delta"])
                    generations.append(kwargs)
                    plan = ({"status": "needs_more_data", "next_horizon": 80,
                             "available_insert_rows": 500, "required_insert_rows": 20000,
                             "initial_tables": {"trade": 100}}
                            if len(generations) == 1 else {
                                "status": "ready", "initial_tables": {"trade": 100},
                            })
                    (delta / "refresh-plan.json").write_text(json.dumps(plan))
                manager.up.side_effect = generate
                with patch("services.orchestrator.DockerManager", return_value=manager), patch("os.system"):
                    orchestrator._run_datagen()
                expected_env = [
                    {"DIGEN_INCREMENTAL_BATCHES": "2"}, {"DIGEN_INCREMENTAL_BATCHES": "80"},
                ]
                expected_services = [["tpc-di-gen", "spark-digen-delta"]]
                if engine == "risingwave":
                    expected_env.insert(0, {
                        "DATAGEN_OUTPUT_FORMATS": "delta,iceberg", "COMPOSE_PROFILES": "iceberg",
                    })
                    expected_services.insert(0, ["iceberg-minio"])
                self.assertEqual([call.args[0] for call in manager.update_env.call_args_list], expected_env)
                self.assertEqual(
                    [call.kwargs["services"] for call in manager.up.call_args_list], expected_services * 2,
                )
                self.assertEqual(manager.down.call_count, 2)
                manager.reset_mock()
                generations.clear()
                def changed_initial(**kwargs):
                    generate(**kwargs)
                    if kwargs["services"] == ["tpc-di-gen", "spark-digen-delta"] and len(generations) == 2:
                        (delta / "refresh-plan.json").write_text(json.dumps({
                            "status": "ready", "initial_tables": {"trade": 101},
                        }))
                manager.up.side_effect = changed_initial
                with patch("services.orchestrator.DockerManager", return_value=manager), patch("os.system"):
                    with self.assertRaisesRegex(RuntimeError, "changed the requested initial"):
                        orchestrator._run_datagen()



if __name__ == "__main__":
    unittest.main()
