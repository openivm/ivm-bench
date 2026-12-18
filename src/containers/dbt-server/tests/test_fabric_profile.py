import csv
import gzip
import io
import json
import os
import re
import sys
import tempfile
import threading
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services import fabric, spark_openivm_profile, spark_openivm_query_log


T0 = 1797592579726  # the r2 openivm batch-1 window start


def event_log(sql_ids, *, first_ms=T0 - 60_000, step_ms=1000, start_event=True, end_open=(), parts=1):
    """A Spark event log: one SQL execution and one job per ID, ``step_ms`` apart."""
    lines = []
    if start_event:
        lines.append({"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"})
        lines.append({"Event": "SparkListenerApplicationStart", "Timestamp": first_ms})
    for n, i in enumerate(sql_ids):
        at = first_ms + (n + 1) * step_ms
        lines.append({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
                      "executionId": i, "time": at, "description": f"model {i}"})
        lines.append({"Event": "SparkListenerJobStart", "Job ID": i, "Submission Time": at, "Stage IDs": [i],
                      "Properties": {"spark.sql.execution.id": str(i)}})
        lines.append({"Event": "SparkListenerStageCompleted", "Stage Info": {
            "Stage ID": i, "Stage Attempt ID": 0, "Stage Name": "run", "Number of Tasks": 4,
            "Submission Time": at, "Completion Time": at + 400,
            "Accumulables": [{"Name": "internal.metrics.executorRunTime", "Value": 900},
                             {"Name": "unrelated", "Value": 1}]}})
        lines.append({"Event": "SparkListenerJobEnd", "Job ID": i, "Completion Time": at + 500,
                      "Job Result": {"Result": "JobSucceeded"}})
        if i not in end_open:
            lines.append({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
                          "executionId": i, "time": at + 500})
    text = [json.dumps(line) for line in lines]
    size = -(-len(text) // parts)
    return {f"eventlog_v2_app/events_{n + 1}_app": "\n".join(text[n * size:(n + 1) * size]) + "\n"
            for n in range(parts)}


class FabricSparkHistoryTest(unittest.TestCase):
    def _export(self, rest_sql, files=None, window=(None, None), download_error=None, rest_jobs=()):
        """REST pages for one session, then its event log zip (``files``) or a download error."""
        self.enterContext(patch("services.fabric._workspace_base", return_value="https://example.invalid/workspace"))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lakehouse"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value={}))
        pages = [rest_sql[i:i + 100] for i in range(0, len(rest_sql), 100)]
        if not pages or len(pages[-1]) == 100:
            pages.append([])
        responses = [{"value": [{"livyId": "session", "sparkApplicationId": "app"}]}, *pages, [],
                     list(rest_jobs), {"attempts": [{"attemptId": "1"}]}]
        transport = self.enterContext(patch("services.fabric._fabric_req"))
        transport.side_effect = [Mock(**{"json.return_value": payload}) for payload in responses]
        urls = []

        def download(url, headers, target, deadline):
            urls.append(url)
            if download_error:
                raise download_error
            import zipfile
            with zipfile.ZipFile(target, "w") as archive:
                for name, content in (files or {}).items():
                    archive.writestr(name, content)

        self.enterContext(patch("services.fabric._download_event_log", side_effect=download))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fabric-spark-history-batch2.jsonl.gz"
            summary = fabric.export_spark_history(path, *window)
            self.assertEqual(json.loads((Path(tmp) / "fabric-spark-history-batch2-summary.json").read_text()), summary)
            with gzip.open(path, "rt") as f:
                rows = [json.loads(line) for line in f]
        return summary, rows, urls, transport

    def test_event_log_recovers_executions_the_rest_view_evicted(self):
        # r2 openivm batch 1: about 2000 executions, REST kept only the newest 1000 (from ID 1037).
        ids = list(range(2037))
        window = (T0, T0 + 2525_000)
        from datetime import datetime, timezone
        submitted = lambda i: datetime.fromtimestamp((T0 - 60_000 + (i + 1) * 1200) / 1000, timezone.utc) \
            .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "GMT"
        summary, rows, urls, transport = self._export(
            [{"id": i, "submissionTime": submitted(i)} for i in range(1037, 2037)],
            event_log(ids, step_ms=1200, parts=3), window)
        self.assertEqual([t["reason"] for t in summary["truncated"]], ["starts_after_window"])
        self.assertEqual(summary["status"], "ok", summary)
        self.assertEqual(summary["counts"]["sql"], 1000)
        self.assertEqual(summary["counts"]["eventlog_sql"], 2037)
        self.assertEqual(summary["eventlog"]["window_sql"], sum(1 for i in ids if T0 - 60_000 + (i + 1) * 1200 >= T0))
        self.assertEqual(transport.call_args_list[2].kwargs["params"]["offset"], 100)
        self.assertTrue(urls[0].endswith("/livySessions/session/applications/app/1/logs"))
        stage = next(r["data"] for r in rows if r["kind"] == "eventlog_stages")
        self.assertEqual(stage["metrics"], {"executorRunTime": 900})
        job = next(r["data"] for r in rows if r["kind"] == "eventlog_jobs")
        self.assertEqual((job["jobId"], job["sql_id"], job["result"]), (0, 0, "JobSucceeded"))

    def test_any_gap_in_the_event_log_keeps_the_history_partial(self):
        window = (T0, T0 + 100_000)
        rest = [{"id": i} for i in range(5)]
        cases = {
            "eventlog_missing_start": dict(files=event_log(range(1265, 1400), start_event=False)),
            "eventlog_starts_after_window": dict(files=event_log(range(200), first_ms=T0 + 10_000)),
            "eventlog_behind_rest_sql": dict(files=event_log(range(300)), rest=[{"id": i} for i in range(300, 310)]),
            "sql_ids_missing": dict(files=event_log([*range(100), *range(101, 300)])),
            "no_sql_in_window": dict(files=event_log(range(2), first_ms=T0 - 1500), window=(T0, T0 + 1)),
            "sql_unfinished_in_window": dict(files=event_log(range(300), end_open={150})),
            "eventlog_codec": dict(files={"eventlog_v2_app/events_1_app.zstd": "x"}),
            "eventlog_unavailable": dict(download_error=requests.HTTPError("404 Client Error")),
        }
        for reason, case in cases.items():
            with self.subTest(reason=reason):
                summary, *_ = self._export(case.get("rest", rest), case.get("files"), case.get("window", window),
                                           case.get("download_error"))
                self.assertEqual(summary["status"], "partial")
                self.assertIn(reason, [gap["reason"] for gap in summary["eventlog"]["gaps"]])

    def test_a_failed_rest_page_keeps_the_history_partial_even_with_a_complete_event_log(self):
        self.enterContext(patch("services.fabric._workspace_base", return_value="https://example.invalid/workspace"))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lakehouse"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value={}))
        failed = Mock(**{"raise_for_status.side_effect": requests.HTTPError("500")})
        ok = lambda payload: Mock(**{"json.return_value": payload})
        self.enterContext(patch("services.fabric._fabric_req", side_effect=[
            ok({"value": [{"livyId": "session", "sparkApplicationId": "app"}]}), failed, ok([]), ok([]), ok({})]))

        def download(url, headers, target, deadline):
            import zipfile
            with zipfile.ZipFile(target, "w") as archive:
                for name, content in event_log(range(300)).items():
                    archive.writestr(name, content)

        self.enterContext(patch("services.fabric._download_event_log", side_effect=download))
        with tempfile.TemporaryDirectory() as tmp:
            summary = fabric.export_spark_history(Path(tmp) / "history.jsonl.gz", T0, T0 + 100_000)
        self.assertEqual(summary["eventlog"]["status"], "ok")
        self.assertEqual(summary["status"], "partial")
        self.assertEqual(summary["failures"][0]["kind"], "sql")

    def test_exports_requested_executor_shape_for_pinned_runs(self):
        self.enterContext(patch.dict(os.environ, {"FABRIC_SPARK_EXECUTOR_RANGE": "[4,9]"}))
        self.enterContext(patch("services.fabric._workspace_base", return_value="https://example.invalid/workspace"))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lakehouse"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value={}))
        self.enterContext(patch("services.fabric._download_event_log", side_effect=requests.HTTPError("404")))
        transport = self.enterContext(patch("services.fabric._fabric_req"))
        resources = {"executorCores": 8, "numExecutors": 4, "dynamicAllocationMaxExecutors": 9}
        responses = [{"value": [{"livyId": "session", "sparkApplicationId": "app"}]},
                     resources, [{"id": 0}], [], [], {}]
        transport.side_effect = [Mock(**{"json.return_value": payload}) for payload in responses]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "history.jsonl.gz"
            fabric.export_spark_history(path)
            with gzip.open(path, "rt") as export:
                session = json.loads(next(export))["data"]
        self.assertEqual({key: session[key] for key in resources}, resources)
        self.assertTrue(transport.call_args_list[1].args[1].endswith("/livySessions/session"))

class FabricBundleProvenanceTest(unittest.TestCase):
    PINS = {"OPENIVM_COMMIT": "a" * 40, "LPTS_COMMIT": "b" * 40, "DUCKDB_CLI_VERSION": "v2.0.1"}

    def _bundle(self, tmp, *, built_openivm="a" * 40, built_native=b"ext", baked_native=b"ext"):
        import hashlib
        import zipfile
        jar = Path(tmp) / "openivm-extension.jar"
        with zipfile.ZipFile(jar, "w") as archive:
            archive.writestr("openivm-native/openivm.duckdb_extension", baked_native)
            archive.writestr("openivm-native/duckdb", b"cli")
        sha = lambda data: hashlib.sha256(data).hexdigest()
        info = {"commits": {"spark_openivm": {"requested": "c" * 40, "actual": "c" * 40},
                            "openivm": {"requested": "a" * 40, "actual": built_openivm},
                            "lpts": {"requested": "b" * 40, "actual": "b" * 40}},
                "duckdb_cli": {"actual_version": "v2.0.1"},
                "sha256": {"openivm-extension.jar": sha(jar.read_bytes()),
                           "openivm.duckdb_extension": sha(built_native), "duckdb": sha(b"cli")}}
        (Path(tmp) / "BUILD-INFO.json").write_text(json.dumps(info))
        (Path(tmp) / "openivm-spark-pins.env").write_text("".join(f"{k}={v}\n" for k, v in self.PINS.items()))
        return jar

    def test_matching_bundle_records_jar_and_native_provenance(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp:
            jar = self._bundle(tmp)
            record = fabric.verify_openivm_bundle(jar)
            jar_sha = hashlib.sha256(jar.read_bytes()).hexdigest()
        self.assertEqual(record["openivm_jar"], {"sha256": jar_sha, "spark_openivm_commit": "c" * 40})
        self.assertEqual(record["native"]["openivm_commit"], "a" * 40)
        self.assertEqual(record["native"]["openivm_extension_sha256"], hashlib.sha256(b"ext").hexdigest())

    def test_bundle_not_matching_its_pins_env_is_rejected(self):
        cases = {"native commit": ({"built_openivm": "d" * 40}, "openivm commit"),
                 "baked native": ({"baked_native": b"other"}, "baked into the openivm JAR")}
        for name, (kwargs, message) in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                with self.assertRaisesRegex(RuntimeError, message):
                    fabric.verify_openivm_bundle(self._bundle(tmp, **kwargs))

    def test_bundle_without_pins_env_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            jar = self._bundle(tmp)
            (Path(tmp) / "openivm-spark-pins.env").unlink()
            with self.assertRaisesRegex(RuntimeError, "pins.env"):
                fabric.verify_openivm_bundle(jar)


class FabricCursorOwnershipTest(unittest.TestCase):
    def setUp(self):
        self.session = MagicMock(is_new_session_required=False)
        self.session.try_reuse_session.return_value = True
        self.cursors = [MagicMock(description=[("value",)]), MagicMock(description=[("value",)])]
        self.cursors[0].fetchall.return_value = [[1]]
        self.cursors[1].fetchall.return_value = [[2]]
        self.cursor_factory = Mock(side_effect=self.cursors)
        modules = {
            "dbt.adapters.fabricspark.credentials": types.SimpleNamespace(FabricSparkCredentials=Mock()),
            "dbt.adapters.fabricspark.livysession": types.SimpleNamespace(
                LivySession=Mock(return_value=self.session), LivyCursor=self.cursor_factory),
        }
        self.enterContext(patch.dict(sys.modules, modules))
        self.enterContext(patch("services.fabric.Path.read_text", return_value="saved"))
        self.enterContext(patch("services.fabric._load_resolved", return_value={"lakehouse_name": "compute", "lakehouse_id": "lake"}))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lake"))

    def test_statements_have_separate_cursors_and_keep_session_alive(self):
        with fabric.ProfileClient() as client:
            results = [client.execute("SELECT 1"), client.execute("SELECT 2")]
        self.assertEqual([r["output"]["data"]["application/json"]["data"] for r in results], [[[1]], [[2]]])
        self.session.try_reuse_session.assert_called_once_with("saved")
        for cursor, sql in zip(self.cursors, ("SELECT 1", "SELECT 2")):
            cursor.execute.assert_called_once_with(sql)
            cursor.close.assert_called_once()
        self.session.close.assert_not_called()

    def test_query_failure_closes_cursor_without_deleting_session(self):
        self.cursors[0].execute.side_effect = RuntimeError("query failed")
        with fabric.ProfileClient() as client:
            with self.assertRaisesRegex(RuntimeError, "query failed"):
                client.execute("SELECT 1")
        self.cursors[0].close.assert_called_once()
        self.session.close.assert_not_called()

    def test_parallel_statements_keep_separate_result_buffers(self):
        barrier = threading.Barrier(2)
        for cursor in self.cursors:
            cursor.execute.side_effect = lambda _sql: barrier.wait(timeout=5)
        with fabric.ProfileClient() as client, ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(client.execute, ("SELECT 1", "SELECT 2")))
        self.assertEqual(sorted(r["output"]["data"]["application/json"]["data"][0][0]
                                for r in results), [1, 2])
        self.session.try_reuse_session.assert_called_once()
        for cursor in self.cursors:
            cursor.close.assert_called_once()
        self.session.close.assert_not_called()

    def test_dead_or_lost_session_never_creates_replacement(self):
        self.session.try_reuse_session.return_value = False
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            with fabric.ProfileClient():
                self.fail("attached to dead session")
        self.cursor_factory.assert_not_called()
        self.session.try_reuse_session.return_value = True
        with fabric.ProfileClient() as client:
            self.session.is_new_session_required = True
            with self.assertRaisesRegex(RuntimeError, "session was lost"):
                client.execute("SELECT 1")
        self.cursor_factory.assert_not_called()
        self.session.close.assert_not_called()


try:
    import dbt.adapters.fabricspark.livysession
    HAS_ADAPTER = True
except ImportError:
    HAS_ADAPTER = False


@unittest.skipUnless(HAS_ADAPTER, "requires dbt-server requirements (dbt-fabricspark)")
class FabricProfileTest(unittest.TestCase):
    def setUp(self):
        self.resolved = {
            "lakehouse_id": "11111111-1111-1111-1111-111111111111",
            "lakehouse_name": "benchmark",
        }
        self.patches = [
            patch("services.fabric.Path.read_text", return_value="existing-session\n"),
            patch("services.fabric._load_resolved", return_value=self.resolved),
            patch("dbt.adapters.fabricspark.livysession.get_headers", return_value={}),
            patch("dbt.adapters.fabricspark.livysession.requests.get"),
            patch("dbt.adapters.fabricspark.livysession.requests.post"),
            patch("dbt.adapters.fabricspark.livysession.requests.delete"),
            patch("dbt.adapters.fabricspark.livysession.LivySessionManager.connect"),
        ]
        self.file, _, _, self.get, self.post, self.delete, self.connect = [
            self.enterContext(p) for p in self.patches
        ]
        self.post.return_value = Mock(status_code=200)
        self.post.return_value.json.return_value = {"id": 17}

    def output(self, columns, rows):
        session = Mock(status_code=200)
        session.json.return_value = {"state": "idle", "livyInfo": {"currentState": "idle"}}
        statement = Mock(status_code=200)
        statement.json.return_value = {"state": "available", "output": {
            "status": "ok", "data": {"application/json": {
                "schema": {"fields": [
                    {"name": c, "type": "string", "nullable": True} for c in columns
                ]}, "data": rows,
            }},
        }}
        self.get.return_value = session
        self.get.side_effect = [session, statement]
        return statement

    def test_profile_uses_existing_session_and_keeps_it_alive(self):
        cols = list(reversed(spark_openivm_profile._PROFILE_COLS))
        row = dict(zip(spark_openivm_profile._PROFILE_COLS,
                       ["r1", "v1", "2026-09-25", 1, "execute", 42, "incremental"]))
        self.output(cols, [[row[c] for c in cols]])
        result = spark_openivm_profile.export_profile("run", 2, client=fabric.ProfileClient())
        records = list(csv.DictReader(io.StringIO(result["csv"]["profile"])))
        self.assertEqual(records[0]["duration_ms"], "42")
        self.assertEqual(records[0]["exported_after_batch"], "2")
        self.assertEqual(result["row_count"], 1)
        self.assertIn("/sessions/existing-session/statements", self.post.call_args.args[0])
        self.connect.assert_not_called()
        self.delete.assert_not_called()

    def test_missing_read_result_is_reissued_once_with_a_new_statement_id(self):
        statement = self.output(["count"], [[42]])
        session = self.get.return_value
        missing = Mock(status_code=404, text='{"message":"Statement not found"}')
        self.get.side_effect = [session] + [missing] * 21 + [statement]
        responses = [Mock(status_code=200), Mock(status_code=200)]
        for response, statement_id in zip(responses, (17, 18)):
            response.json.return_value = {"id": statement_id}
        self.post.side_effect = responses
        with patch("dbt.adapters.fabricspark.livysession.time.sleep"), \
                patch("services.fabric.logger.warning"), fabric.ProfileClient() as client:
            result = client.execute_read("SELECT COUNT(*) FROM existing_model")
        self.assertEqual(result["output"]["data"]["application/json"]["data"], [[42]])
        self.assertEqual(self.post.call_count, 2)
        self.assertEqual(self.post.call_args_list[0].kwargs["data"],
                         self.post.call_args_list[1].kwargs["data"])
        self.assertTrue(self.get.call_args.args[0].endswith("/statements/18"))
        self.connect.assert_not_called()
        self.delete.assert_not_called()

    def test_persistent_missing_result_fails_after_one_read_reissue(self):
        from dbt_common.exceptions import DbtRuntimeError

        self.output(["count"], [[42]])
        session = self.get.return_value
        missing = Mock(status_code=404, text='{"message":"Statement not found"}')
        self.get.side_effect = [session] + [missing] * 42
        with patch("dbt.adapters.fabricspark.livysession.time.sleep"), \
                patch("services.fabric.logger.warning"), fabric.ProfileClient() as client:
            with self.assertRaisesRegex(DbtRuntimeError, "HTTP 404"):
                client.execute_read("SELECT COUNT(*) FROM existing_model")
        self.assertEqual(self.post.call_count, 2)
        self.connect.assert_not_called()

    def test_other_read_errors_do_not_reissue(self):
        from dbt_common.exceptions import DbtRuntimeError

        self.output(["count"], [[42]])
        session = self.get.return_value
        forbidden = Mock(status_code=403, text='{"message":"Statement not found"}')
        self.get.side_effect = [session, forbidden]
        with fabric.ProfileClient() as client:
            with self.assertRaisesRegex(DbtRuntimeError, "HTTP 403"):
                client.execute_read("SELECT COUNT(*) FROM existing_model")
        self.assertEqual(self.post.call_count, 1)

    def test_idempotent_session_ddl_is_reissued_once_after_missing_result(self):
        statement = self.output([], [])
        session = self.get.return_value
        missing = Mock(status_code=404, text='{"message":"Statement not found"}')
        self.get.side_effect = [session] + [missing] * 21 + [statement]
        responses = [Mock(status_code=200), Mock(status_code=200)]
        for response, statement_id in zip(responses, (17, 18)):
            response.json.return_value = {"id": statement_id}
        self.post.side_effect = responses
        with patch("dbt.adapters.fabricspark.livysession.time.sleep"), \
                patch("services.fabric.logger.warning"), \
                fabric.ProfileClient(require_tabular=False) as client:
            client.execute_idempotent("CREATE OR REPLACE TEMPORARY VIEW expected AS SELECT 1")
        self.assertEqual(self.post.call_count, 2)
        self.assertTrue(self.get.call_args.args[0].endswith("/statements/18"))
        self.connect.assert_not_called()
        self.delete.assert_not_called()

    def test_mutating_commands_are_not_reissued_after_missing_result(self):
        from dbt_common.exceptions import DbtRuntimeError

        for sql in ("CREATE TEMP VIEW expected AS SELECT 1", "DROP VIEW expected",
                    "REFRESH MATERIALIZED VIEW existing_model", "INSERT INTO target SELECT 1"):
            with self.subTest(sql=sql):
                self.post.reset_mock()
                self.output([], [])
                session = self.get.return_value
                missing = Mock(status_code=404, text='{"message":"Statement not found"}')
                self.get.side_effect = [session] + [missing] * 21
                with patch("dbt.adapters.fabricspark.livysession.time.sleep"), \
                        fabric.ProfileClient(require_tabular=False) as client:
                    with self.assertRaisesRegex(DbtRuntimeError, "HTTP 404"):
                        client.execute(sql)
                self.assertEqual(self.post.call_count, 1)
        self.connect.assert_not_called()

    def test_query_log_preserves_sql_and_refresh_identity(self):
        row = ["r1", "v1", "2026-09-25", 1, 0, "incremental", "apply", "merge", 17,
               "MERGE INTO v1 USING delta ON v1.id = delta.id WHEN MATCHED THEN DELETE"]
        self.output(spark_openivm_query_log._QUERY_LOG_COLS, [row])
        result = spark_openivm_query_log.export_query_log("run", 3, client=fabric.ProfileClient())
        self.assertEqual(result["rows"][0]["sql_text"], row[-1])
        self.assertEqual(result["rows"][0]["refresh_id"], "r1")
        self.connect.assert_not_called()

    def test_missing_session_file_does_not_create_session(self):
        self.file.side_effect = FileNotFoundError("session file")
        with self.assertRaises(FileNotFoundError):
            with fabric.ProfileClient():
                self.fail("missing session attached")
        self.post.assert_not_called()
        self.connect.assert_not_called()

    def test_dead_session_does_not_create_replacement(self):
        self.get.return_value = Mock(status_code=404)
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            with fabric.ProfileClient():
                self.fail("dead session attached")
        self.post.assert_not_called()
        self.connect.assert_not_called()

    def test_statement_failure_is_not_suppressed(self):
        statement = self.output([], [])
        statement.json.return_value = {
            "state": "available", "output": {"status": "error", "evalue": "catalog unavailable"}
        }
        with self.assertRaisesRegex(Exception, "catalog unavailable"):
            spark_openivm_profile.export_profile("run", 2, client=fabric.ProfileClient())
        self.delete.assert_not_called()
        self.connect.assert_not_called()

    def test_missing_schema_fails_export(self):
        self.output([], [])
        with self.assertRaisesRegex(RuntimeError, "no tabular schema"):
            spark_openivm_profile.export_profile("run", 2, client=fabric.ProfileClient())

    def test_validation_ddl_accepts_empty_result_and_keeps_session(self):
        self.output([], [])
        with fabric.ProfileClient(require_tabular=False) as client:
            result = client.execute("CREATE OR REPLACE TEMP VIEW expected AS SELECT 1")
        self.assertEqual(result["output"]["data"]["application/json"]["data"], [])
        self.connect.assert_not_called()
        self.delete.assert_not_called()

    def test_validation_cannot_replace_lost_driver(self):
        self.output([], [])
        with fabric.ProfileClient(require_tabular=False) as client:
            client.session.is_new_session_required = True
            with self.assertRaisesRegex(RuntimeError, "session was lost"):
                client.execute("SELECT COUNT(*) FROM expected")
        self.post.assert_not_called()
        self.connect.assert_not_called()
        self.delete.assert_not_called()


class FabricProfileConfigTest(unittest.TestCase):
    def test_compose_forwards_recording_flags_to_environment_publisher(self):
        root = Path(__file__).resolve().parents[4]
        compose = (root / "docker/docker-compose.benchmark.fabric-openivm-jvm-35.yml").read_text()
        # Exercise the actual flag bindings, including their disabled defaults.
        bindings = dict(re.findall(r'^      (OPENIVM_\w+): "\$\{(OPENIVM_\w+):-0\}"$',
                                   compose, re.MULTILINE))
        flags = {"OPENIVM_PROFILE_REFRESH": "spark.openivm.profile.refresh",
                 "OPENIVM_QUERY_LOG": "spark.openivm.queryLog.enabled"}
        for enabled in (None, *flags, "both"):
            host = {key: "1" for key in flags if enabled in (key, "both")}
            container = {key: host.get(source, "0") for key, source in bindings.items()}
            with self.subTest(enabled=enabled), patch.dict(os.environ, container, clear=True), \
                    patch("services.fabric.onelake_abfss", return_value="abfss://test"):
                properties = fabric.default_openivm_spark_properties()
                for env_key, spark_key in flags.items():
                    self.assertEqual(properties[spark_key],
                                     "true" if env_key in host else "false")


class ProfileRowLimitTest(unittest.TestCase):
    def test_batch_one_metadata_contains_effective_settings(self):
        client = MagicMock()
        client.__enter__.return_value = client
        def table(*rows):
            return {"output": {"data": {"application/json": {"data": list(rows)}}}}

        merge = spark_openivm_profile._DELTA_MERGE_SETTINGS
        client.execute.side_effect = [
            table(),
            table(["spark.sql.autoBroadcastJoinThreshold", "10485760"]),
            table([merge[0], "none"]),
            table([merge[1], "false"]),
        ]
        result = spark_openivm_profile.export_profile("run", 1, client=client)
        self.assertEqual(result["runtime_sql_settings"], {
            "spark.sql.autoBroadcastJoinThreshold": "10485760",
            merge[0]: "none",
            merge[1]: "false",
        })
        self.assertEqual([call.args[0] for call in client.execute.call_args_list],
                         ["SHOW OPENIVM REFRESH PROFILE", "SET -v", f"SET {merge[0]}", f"SET {merge[1]}"])

    def test_configuration_snapshot_excludes_unrelated_and_sensitive_settings(self):
        client = Mock()
        listed = {"output": {"data": {"application/json": {"data": [
            ["spark.sql.shuffle.partitions", "200", "description"],
            ["spark.databricks.delta.merge.materializeSource", "auto", "description"],
            ["spark.databricks.delta.merge.failSourceCachedAfterMaterialization", "true", "description"],
            ["spark.hadoop.fs.azure.account.key", "secret", "description"],
        ]}}}}
        client.execute.return_value = listed
        self.assertEqual(spark_openivm_profile._runtime_sql_settings(client), {
            "spark.sql.shuffle.partitions": "200",
            "spark.databricks.delta.merge.materializeSource": "auto",
            "spark.databricks.delta.merge.failSourceCachedAfterMaterialization": "true",
        })
        client.execute.assert_called_once_with("SET -v")

    def test_row_caps_are_not_reported_as_complete_exports(self):
        for count in (1000, 100000):
            with self.subTest(count=count):
                output = {"data": {"application/json": {"data": [[1]] * count}}}
                with self.assertRaisesRegex(RuntimeError, "Livy row limit"):
                    spark_openivm_profile._extract_rows(output, "profile")

    def test_more_than_default_cap_can_be_exported(self):
        output = {"data": {"application/json": {"data": [[1]] * 1001}}}
        self.assertEqual(len(spark_openivm_profile._extract_rows(output, "profile")), 1001)


if __name__ == "__main__":
    unittest.main()
