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
WINDOW = (T0, T0 + 2525_000)
PLAN = {"nodeName": "SortMergeJoin", "children": [
    {"nodeName": "Scan parquet spark_catalog.private_db.t", "metadata": {"Location": "abfss://w@h/private"}},
    {"nodeName": "Exchange hashpartitioning(private_col#1, 200)", "children": []}]}


def statement_log(statements, *, first_ms=T0 - 60_000, ended=True, trailing_bad=False):
    """An event log of Livy statements ``(number, text, executions)``; an execution is a
    dict with ``at=(start, end)`` and optional ``nested``, ``error``, ``job`` (a job
    result, or None for no job) and ``ended``. ``ended`` closes it with the
    application's end; otherwise it is cut after its last event."""
    events = [{"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"},
              {"Event": "SparkListenerApplicationStart", "App ID": "app", "App Attempt ID": "1",
               "Timestamp": first_ms}]
    sql_id = job_id = 0
    for number, text, executions in statements:
        for execution in executions:
            start, end = execution["at"]
            prefix = "Delta: " if execution.get("nested") else ""
            events.append({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
                           "executionId": sql_id, "time": start, "sparkPlanInfo": PLAN,
                           "physicalPlanDescription": "== Physical Plan ==\nScan abfss://w@h/private",
                           "description": f"{prefix}Job group for statement {number}: {text}"})
            result = execution.get("job", "JobSucceeded")
            if result:
                stage = {"Stage ID": job_id, "Stage Attempt ID": 0, "Stage Name": "run", "Number of Tasks": 1,
                         "Submission Time": start, "Completion Time": end}
                events += [{"Event": "SparkListenerJobStart", "Job ID": job_id, "Submission Time": start,
                            "Stage IDs": [job_id], "Properties": {"spark.sql.execution.id": str(sql_id)}},
                           {"Event": "SparkListenerStageSubmitted", "Stage Info": stage},
                           {"Event": "SparkListenerStageCompleted", "Stage Info": stage},
                           {"Event": "SparkListenerJobEnd", "Job ID": job_id, "Completion Time": end,
                            "Job Result": {"Result": result}}]
                job_id += 1
            if execution.get("ended", True):
                events.append({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
                               "executionId": sql_id, "time": end, "errorMessage": execution.get("error")})
            sql_id += 1
    if ended:
        last = max(e.get("time", e.get("Completion Time", first_ms)) for e in events[1:])
        events.append({"Event": "SparkListenerApplicationEnd", "Timestamp": last + 1000})
    text = [json.dumps(event) for event in events]
    if trailing_bad:
        text.append('{"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionSt')
    return {"eventlog_v2_app/events_1_app": "\n".join(text) + "\n"}


# r2 run 50249464888, openivm batch 1: the window's last two models, at their real
# event times (11:58:00Z = S), Livy statements 310-313 and the caller's spans.
S = 1797595080000
R2_WINDOW = (1797592579726, 1797595105220)
PREV, LAST = "fact_7d_rolling", "fact_daily"
CREATE = "CREATE MATERIALIZED VIEW `{}` AS SELECT MD5(CONCAT_WS('-', a.k)) AS id FROM `private_db`.`src` a"


def ex(start, duration, **options):
    return {"at": (S + start, S + start + duration), **options}


def r2_last_models(*, create_313=None, extra=(), **log):
    statements = [
        (310, CREATE.format(PREV), [ex(-3100, 7100), ex(2244, 82, nested=True), ex(6477, 2, job=None)]),
        (311, "EXPLAIN " + CREATE.format(LAST), [ex(8704, 3071, job=None), ex(9755, 93), ex(11788, 4, job=None)]),
        (312, f"DROP TABLE IF EXISTS `{LAST}`", [ex(12910, 336, job=None), ex(13257, 3, job=None)]),
        (313, CREATE.format(LAST), [
            ex(14229, 9340, job=None), ex(19631, 87, nested=True), ex(20038, 1426), ex(21597, 220),
            ex(23578, 2, job=None)] if create_313 is None else create_313),
        *extra]
    return statement_log(statements, **log)


def r2_callers(last_sql=None, last_span=(1797595093692, 11.53)):
    start, seconds = last_span
    return [{"name": PREV, "statements": [{"sql": CREATE.format(PREV), "start_ms": 1797595076296,
                                           "end_ms": 1797595076296 + 11730}]},
            {"name": LAST, "statements": [{"sql": last_sql or CREATE.format(LAST), "start_ms": start,
                                           "end_ms": start + seconds * 1000}]}]


def event_log(sql_ids, *, first_ms=T0 - 60_000, step_ms=1000, start_event=True, end_open=(), parts=1,
              app="app", attempt="1", drop=lambda event: False, bad_after=None, trailing_bad=False, ended=True):
    """A Spark event log: per ID one Livy statement refreshing model ``m<ID>`` with one SQL
    execution, job and stage, ``step_ms`` apart. ``drop`` removes chosen events;
    ``ended`` closes it with the application's end."""
    events = [{"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"}]
    if start_event:
        events.append({"Event": "SparkListenerApplicationStart", "App ID": app, "App Attempt ID": attempt,
                       "Timestamp": first_ms})
    for n, i in enumerate(sql_ids):
        at = first_ms + (n + 1) * step_ms
        stage = {"Stage ID": i, "Stage Attempt ID": 0, "Stage Name": "run", "Number of Tasks": 4,
                 "Submission Time": at, "Completion Time": at + 400,
                 "Accumulables": [{"Name": "internal.metrics.executorRunTime", "Value": 900},
                                  {"Name": "unrelated", "Value": 1}]}
        events += [
            {"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "executionId": i,
             "time": at, "physicalPlanDescription": "== Physical Plan ==", "sparkPlanInfo": PLAN,
             "description": f"Job group for statement {i}:\nREFRESH MATERIALIZED VIEW `m{i}`"},
            {"Event": "SparkListenerJobStart", "Job ID": i, "Submission Time": at, "Stage IDs": [i],
             "Properties": {"spark.sql.execution.id": str(i)}},
            {"Event": "SparkListenerStageSubmitted", "Stage Info": stage},
            {"Event": "SparkListenerStageCompleted", "Stage Info": stage},
            {"Event": "SparkListenerJobEnd", "Job ID": i, "Completion Time": at + 500,
             "Job Result": {"Result": "JobSucceeded"}},
        ]
        if i not in end_open:
            events.append({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
                           "executionId": i, "time": at + 500})
    if ended:
        events.append({"Event": "SparkListenerApplicationEnd",
                       "Timestamp": first_ms + (len(sql_ids) + 1) * step_ms + 1000})
    text = [json.dumps(event) for event in events if not drop(event)]
    if bad_after is not None:
        text.insert(bad_after, '{"Event": "SparkListenerJobSt')
    if trailing_bad:
        text.append('{"Event": "SparkListenerJobSt')
    size = -(-len(text) // parts)
    return {f"eventlog_v2_app/events_{n + 1}_app": "\n".join(text[n * size:(n + 1) * size]) + "\n"
            for n in range(parts)}


def timed_models(sql_ids, first_ms=T0 - 60_000, step_ms=1000, window=WINDOW):
    return [f"m{i}" for n, i in enumerate(sql_ids) if window[0] <= first_ms + (n + 1) * step_ms <= window[1]]


def timed_spans(sql_ids, first_ms=T0 - 60_000, step_ms=1000, window=WINDOW):
    """IVM-DS caller evidence for ``event_log``: each model's maintenance statement and span."""
    spans = []
    for n, i in enumerate(sql_ids):
        at = first_ms + (n + 1) * step_ms
        if window[0] <= at <= window[1]:
            spans.append({"name": f"m{i}", "statements": [
                {"sql": f"REFRESH MATERIALIZED VIEW `m{i}`", "start_ms": at - 100, "end_ms": at + 600}]})
    return spans


def is_stage(event, *, middle):
    return "Stage Info" in event and event["Stage Info"]["Stage ID"] in middle


LIVY_ID = "0f8d6c3a-1b2e-4c5d-8e9f-0a1b2c3d4e5f"
OID = "6a1f0c2e-9b7d-4e3a-8c5f-1d2e3f4a5b6c"
RUN_ID = f"{(T0 - 3_600_000) * 1000}_ab12cd"


def iso(ms):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")


def jwt(oid):
    import base64
    claims = base64.urlsafe_b64encode(json.dumps({"oid": oid}).encode()).decode().rstrip("=")
    return {"Authorization": f"Bearer e30.{claims}.sig"}


def owned_session(**overrides):
    return {"livyId": LIVY_ID, "sparkApplicationId": "app", "state": "InProgress",
            "item": {"itemId": "lakehouse"}, "submittedDateTime": iso(T0 - 1_800_000),
            "submitter": {"id": OID, "type": "User"}, **overrides}


RESOLVED = {"run_id": RUN_ID, "lakehouse_id": "lakehouse", "lakehouse_name": f"openivm_jvm_35_{RUN_ID}",
            "cache_lakehouse_id": "cache", "fresh_compute": True, "openivm": True}


class FabricSparkHistoryTest(unittest.TestCase):
    def _export(self, rest_sql, files=None, window=WINDOW, models=None, download_error=None, rest_jobs=(),
                attempts=({"attemptId": "1"},), sessions=None, livy_state="idle", session_file=LIVY_ID,
                snapshot=True, engine="fabric-openivm-jvm-35", evidence=None, resolved=RESOLVED,
                token_oid=OID, file_ms=T0 - 1_700_000):
        """The run's final capture: its own session listed for the per-run lakehouse,
        the batch-2 REST snapshot (``rest_sql``, defaulting to execution and job 0;
        ``snapshot`` may be False, "session_only" or "failed"), then the ended
        application's event log zip (``files``) or a download error. Returns batch 2's
        reconciliation as ``summary["eventlog"]`` alongside the run-level result."""
        self.enterContext(patch("services.fabric._workspace_base", return_value="https://example.invalid/workspace"))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lakehouse"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value=jwt(token_oid)))
        self.enterContext(patch("services.fabric._load_resolved", return_value=resolved))
        self.enterContext(patch("services.fabric.RUN_ID", RUN_ID))
        self.enterContext(patch("services.fabric.BASE_NAME", "openivm_jvm_35"))
        self.enterContext(patch("services.fabric.get_token", return_value="token"))
        self.enterContext(patch("services.fabric.time.sleep"))
        if evidence is None:
            evidence = "maintenance_spans" if models and all(isinstance(m, dict) for m in models) else "model_names"
        rest_sql = rest_sql or [{"id": 0}]
        rest_jobs = rest_jobs or [{"jobId": 0}]
        if sessions is None:
            sessions = [owned_session()]
        if not isinstance(attempts, Exception):
            attempts = [{"completed": True, **a} if a.get("attemptId") else a for a in attempts]
        calls = []

        def transport(method, url, **kwargs):
            calls.append((method, url))
            if isinstance(attempts, Exception) and method == "GET" and url.endswith("/applications/app"):
                return Mock(**{"raise_for_status.side_effect": attempts})
            payload = ({"value": sessions} if url.endswith("/livySessions")
                       else {"state": livy_state} if "/livyapi/" in url
                       else {"attempts": list(attempts)} if url.endswith("/applications/app") else None)
            return Mock(status_code=200, **{"json.return_value": payload})

        self.enterContext(patch("services.fabric._fabric_req", side_effect=transport))
        urls = []

        def download(url, headers, target, deadline):
            urls.append(url)
            if download_error:
                raise download_error
            if isinstance(files, bytes):
                Path(target).write_bytes(files)
                return
            import zipfile
            with zipfile.ZipFile(target, "w") as archive:
                for name, content in (files or {}).items():
                    archive.writestr(name, content)

        self.enterContext(patch("services.fabric._download_event_log", side_effect=download))
        with tempfile.TemporaryDirectory() as tmp:
            stats = Path(tmp)
            (stats / "livy.session-id").write_text(session_file)
            os.utime(stats / "livy.session-id", (file_ms / 1000, file_ms / 1000))
            if snapshot:
                rows = [("sessions", {"livyId": LIVY_ID})]
                if snapshot != "session_only":
                    rows += [*(("sql", r) for r in rest_sql), *(("jobs", r) for r in rest_jobs)]
                with gzip.open(stats / "fabric-spark-history-batch2.jsonl.gz", "wt") as out:
                    for kind, row in rows:
                        out.write(json.dumps({"kind": kind, "application": "app", "data": row}) + "\n")
                (stats / "fabric-spark-history-batch2-summary.json").write_text(json.dumps(
                    {"status": "partial", "counts": {"sql": len(rest_sql)},
                     "failures": [{"kind": "jobs", "error": "HTTPError"}] if snapshot == "failed" else []}))
            result = fabric.capture_final_spark_history(
                engine, [{"batch_num": 2, "window_start_ms": window[0], "window_end_ms": window[1],
                          "models": models, "caller_evidence": evidence}], stats, stats / "livy.session-id")
            self.assertEqual(json.loads((stats / "fabric-spark-history-final-summary.json").read_text()), result)
            final = stats / "fabric-spark-history-final.jsonl.gz"
            rows = [json.loads(line) for line in gzip.open(final, "rt")] if final.exists() else []
        coverage = result["batches"].get("2") or {"status": "partial", "gaps": result["problems"]}
        return {**result, "eventlog": coverage}, rows, urls, calls

    def test_event_log_recovers_executions_the_rest_view_evicted(self):
        # r2 openivm batch 1: about 2000 executions, REST kept only the newest 1000 (from ID 1037).
        ids = list(range(2037))
        summary, rows, urls, calls = self._export(
            [{"id": i} for i in range(1037, 2037)],
            event_log(ids, step_ms=1200, parts=3), models=timed_spans(ids, step_ms=1200))
        self.assertEqual(summary["status"], "ok", summary)
        self.assertTrue(summary["closed_session"])
        self.assertEqual(sum(1 for r in rows if r["kind"] == "eventlog_sql"), 2037)
        self.assertEqual(summary["eventlog"]["window_sql"], len(timed_models(ids, step_ms=1200)))
        self.assertEqual(summary["eventlog"]["caller_evidence"], "maintenance_spans")
        self.assertEqual(summary["eventlog"]["detail"]["stages"]["status"], "complete")
        self.assertEqual(summary["eventlog"]["detail"]["plans"]["status"], "complete")
        self.assertEqual([m for m, _ in calls], ["GET", "GET", "DELETE", "GET"])
        self.assertTrue(calls[2][1].endswith(f"/lakehouses/lakehouse/livyapi/versions/2023-12-01/sessions/{LIVY_ID}"))
        self.assertTrue(urls[0].endswith(f"/livySessions/{LIVY_ID}/applications/app/1/logs"))
        stage = next(r["data"] for r in rows if r["kind"] == "eventlog_stages")
        self.assertEqual(stage["metrics"], {"executorRunTime": 900})
        self.assertNotIn("name", stage)
        job = next(r["data"] for r in rows if r["kind"] == "eventlog_jobs")
        self.assertEqual((job["jobId"], job["sql_id"], job["result"]), (0, 0, "JobSucceeded"))

    def test_session_is_never_stopped_without_proof_it_is_ours_and_idle(self):
        ids = range(300)
        other = "1f8d6c3a-1b2e-4c5d-8e9f-0a1b2c3d4e5f"
        cases = {
            "session_ownership_unproven/session_file": dict(session_file="not-a-session"),
            "session_ownership_unproven/monitoring": dict(sessions=[owned_session(livyId=other)]),
            "session_ownership_unproven/monitoring/twice": dict(sessions=[owned_session()] * 2),
            # A session the harness reused from before this run (reuse_session: true).
            "session_ownership_unproven/session_predates_run": dict(
                sessions=[owned_session(submittedDateTime=iso(T0 - 7_200_000))]),
            "session_ownership_unproven/session_file_predates_run": dict(file_ms=T0 - 7_200_000),
            "session_ownership_unproven/submitter": dict(token_oid="7b2a1c3d-0000-4000-8000-000000000000"),
            "session_ownership_unproven/submitter/missing": dict(sessions=[owned_session(submitter=None)]),
            "session_ownership_unproven/session_item": dict(sessions=[owned_session(item={"itemId": "cache"})]),
            "session_ownership_unproven/run_identity": dict(resolved={**RESOLVED, "run_id": "1797500000000000_ff"}),
            "session_ownership_unproven/compute_lakehouse": dict(resolved={**RESOLVED, "cache_lakehouse_id": "lakehouse"}),
            "session_ownership_unproven/engine": dict(engine="fabric-jvm-35"),
            "session_ownership_unproven/saved_application": dict(sessions=[owned_session(sparkApplicationId="app2")]),
            "session_ownership_unproven/saved_application/none": dict(snapshot=False),
            "session_not_idle": dict(livy_state="busy"),
            "engine_not_fabric": dict(engine="spark-openivm"),
        }
        for label, case in cases.items():
            with self.subTest(case=label):
                summary, _, urls, calls = self._export([], event_log(ids), models=timed_models(ids), **case)
                self.assertEqual(summary["status"], "partial")
                reason, *detail = label.split("/")
                self.assertEqual(summary["problems"][0]["reason"], reason)
                if detail:
                    self.assertEqual(summary["problems"][0]["detail"], detail[0])
                self.assertNotIn("DELETE", [m for m, _ in calls])
                self.assertEqual(urls, [])
                self.assertNotIn(OID, json.dumps(summary))
        self.enterContext(patch("services.fabric.FINAL_CAPTURE_WAIT_S", 0))
        summary, _, urls, _ = self._export([], event_log(ids), models=timed_models(ids),
                                           attempts=({"attemptId": "1", "completed": False},))
        self.assertEqual((summary["problems"][0]["reason"], urls), ("application_not_completed", []))
        ended, _, _, calls = self._export([], event_log(ids), models=timed_models(ids),
                                          sessions=[owned_session(state="Succeeded")])
        self.assertEqual((ended["status"], ended["closed_session"]), ("ok", False))
        self.assertNotIn("DELETE", [m for m, _ in calls])

    def test_tpcdi_names_are_proven_without_spans_and_absent_evidence_is_never_complete(self):
        ids = range(300)
        names, _, _, _ = self._export([], event_log(ids), models=timed_models(ids), evidence="model_names")
        self.assertEqual((names["status"], names["eventlog"]["caller_evidence"]), ("ok", "model_names"))
        self.assertEqual(names["eventlog"]["window_models_with_caller_spans"], 0)
        # An IVM-DS model whose maintenance statement was not retained is not proven by names.
        spans = [{"name": m, "statements": []} for m in timed_models(ids)]
        missing, *_ = self._export([], event_log(ids), models=spans)
        gap = next(g for g in missing["eventlog"]["gaps"] if g["reason"] == "window_models_missing")
        self.assertEqual(gap["causes"], {"caller_span_missing": len(spans)})
        cases = {"caller_spans_required": dict(models=timed_models(ids), evidence="maintenance_spans"),
                 "caller_evidence_unspecified": dict(models=timed_models(ids), evidence="unspecified"),
                 "batch_rest_snapshot_no_sql_ids": dict(snapshot="session_only"),
                 "batch_rest_snapshot_failed": dict(snapshot="failed")}
        for reason, case in cases.items():
            with self.subTest(reason=reason):
                case.setdefault("models", timed_models(ids))
                summary, *_ = self._export([], event_log(ids), **case)
                self.assertEqual((summary["status"], summary["eventlog"]["status"]), ("partial", "partial"))
                self.assertIn(reason, [g["reason"] for g in summary["eventlog"]["gaps"]])

    def test_application_started_inside_the_window_is_covered_from_its_start(self):
        # TPC-DI batch 1 opens its Livy session inside the timed window.
        ids = range(300)
        summary, *_ = self._export([], event_log(ids, first_ms=T0 + 30_000),
                                   models=timed_models(ids, first_ms=T0 + 30_000))
        self.assertEqual(summary["eventlog"]["status"], "ok", summary["eventlog"])
        self.assertEqual(summary["eventlog"]["started_in_window"], ["app"])

    def test_log_cut_inside_the_window_never_proves_it(self):
        # All timed writes are present; the archive stops before a later in-window DROP.
        drop = (314, f"DROP TABLE IF EXISTS `{LAST}`", [ex(23800, 50, job=None)])
        end = R2_WINDOW[1]

        def after_end(ms):
            # Its job ends 10 ms later: the log's newest event is ``end + ms + 10``.
            return (315, "SELECT count(*) FROM `stg_private`", [{"at": (end + ms, end + ms + 10)}])

        cases = {
            "complete": (r2_last_models(), "application_end", True),
            "complete_with_later_drop": (r2_last_models(extra=[drop]), "application_end", False),
            "clean_cut": (r2_last_models(ended=False), "unproven", False),
            "trailing_partial_record": (r2_last_models(ended=False, trailing_bad=True), "unproven", False),
            "later_event_within_clock_slack": (r2_last_models(
                extra=[after_end(fabric.EVENTLOG_SPAN_SLACK_MS - 10)], ended=False, trailing_bad=True),
                "unproven", False),
            "later_event_beyond_clock_slack": (r2_last_models(
                extra=[after_end(fabric.EVENTLOG_SPAN_SLACK_MS - 9)], ended=False, trailing_bad=True),
                "later_events", True),
        }
        for label, (files, suffix, proven) in cases.items():
            for callers in (r2_callers(), [PREV, LAST]):
                with self.subTest(case=label, caller_spans=not isinstance(callers[0], str)):
                    summary, _ = self._r2(files, callers)
                    coverage = summary["eventlog"]
                    self.assertEqual(coverage["window_suffix"], {"app": suffix})
                    self.assertEqual(coverage["status"] == "ok", proven, coverage)
                    self.assertEqual(summary["status"] == "ok", proven)
                    self.assertEqual("eventlog_window_suffix_unproven" in [g["reason"] for g in coverage["gaps"]],
                                     suffix == "unproven")
                    self.assertTrue(summary["closed_session"])

    def test_false_complete_histories_stay_partial(self):
        ids = range(300)
        models = timed_models(ids)
        cases = {
            "sql_ids_not_from_zero": dict(files=event_log(range(1265, 1400)),
                                          models=timed_models(range(1265, 1400))),
            "eventlog_missing_application_start": dict(files=event_log(range(1265, 1400), start_event=False)),
            "jobs_end_without_start": dict(files=event_log(ids, drop=lambda e: e["Event"] == "SparkListenerJobStart"
                                                           and e["Job ID"] == 150)),
            "sql_end_without_start": dict(files=event_log(ids, drop=lambda e: e.get("executionId") == 150
                                                          and e["Event"].endswith("Start"))),
            "no_jobs_in_window": dict(files=event_log(ids, drop=lambda e: "Job ID" in e)),
            "eventlog_unreadable_lines": dict(files=event_log(ids, bad_after=100)),
            "eventlog_parts_missing": dict(files={k: v for k, v in event_log(ids, parts=3).items() if "_2_" not in k}),
            # Event log and REST stop together before the last timed statements.
            "window_models_missing": dict(files=event_log(range(250)), rest=[{"id": i} for i in range(150, 250)]),
            "window_models_unavailable": dict(models=None),
            "window_bounds_missing": dict(window=(None, None)),
            "sql_unfinished_in_window": dict(files=event_log(ids, end_open={150})),
            "eventlog_missing_rest_sql": dict(rest=[{"id": 400}]),
            "eventlog_application_mismatch": dict(files=event_log(ids, app="application_other")),
            "eventlog_attempt_mismatch": dict(files=event_log(ids, attempt="2")),
            "eventlog_multiple_attempts": dict(attempts=({"attemptId": "2"}, {"attemptId": "1"}),
                                               files=event_log(ids, attempt="2")),
            "eventlog_attempt_unavailable": dict(attempts=requests.HTTPError("503 for url: https://x.invalid/a")),
            "eventlog_attempt_unidentified": dict(attempts=({},)),
            "eventlog_codec": dict(files={"eventlog_v2_app/events_1_app.zstd": "x"}),
            "eventlog_unavailable": dict(download_error=requests.HTTPError("404 for url: https://x.invalid/logs")),
        }
        for reason, case in cases.items():
            with self.subTest(reason=reason):
                summary, _, urls, _ = self._export(
                    case.get("rest", []), case.get("files", event_log(ids)), case.get("window", WINDOW),
                    case.get("models", models), case.get("download_error"), attempts=case.get(
                        "attempts", ({"attemptId": "1"},)))
                self.assertEqual(summary["status"], "partial")
                self.assertIn(reason, [gap["reason"] for gap in summary["eventlog"]["gaps"]])
                self.assertNotIn("invalid", json.dumps(summary))
                if reason == "eventlog_multiple_attempts":
                    self.assertTrue(urls[0].endswith("/app/2/logs"))
                if reason.startswith("eventlog_attempt_un"):
                    self.assertEqual(urls, [])

    def _r2(self, files, models):
        summary, rows, *_ = self._export([], files, R2_WINDOW, models)
        return summary, rows

    def test_last_model_is_proven_only_by_its_own_successful_write(self):
        summary, rows = self._r2(r2_last_models(), r2_callers())
        self.assertEqual(summary["eventlog"]["status"], "ok", summary["eventlog"])
        self.assertEqual(summary["eventlog"]["window_models_with_caller_spans"], 2)
        late = S + 30_000  # after the window end
        cases = {
            # Event log and REST stop after the preflight EXPLAIN and DROP (statements 311-312).
            "no_write": r2_last_models(create_313=[]),
            "write_failed_or_unfinished": r2_last_models(create_313=[
                ex(14229, 9340, job=None), ex(19631, 87, nested=True, error="Delta conflict"), ex(20038, 1426)]),
            "write_failed_or_unfinished/job": r2_last_models(create_313=[ex(14229, 9340, job="JobFailed")]),
            "write_failed_or_unfinished/open": r2_last_models(create_313=[ex(14229, 9340, ended=False)]),
            "write_failed_or_unfinished/reversed": r2_last_models(create_313=[ex(14229, -100)]),
            "write_out_of_bounds": r2_last_models(create_313=[ex(14229, late - S - 14229)]),
            "write_reversed_or_superseded": r2_last_models(extra=[
                (314, f"DROP TABLE IF EXISTS `{LAST}`", [ex(23800, 50, job=None)])]),
        }
        for label, files in cases.items():
            for callers in (r2_callers(), [PREV, LAST]):
                with self.subTest(case=label, caller_spans=not isinstance(callers[0], str)):
                    summary, _ = self._r2(files, callers)
                    gap = next(g for g in summary["eventlog"]["gaps"] if g["reason"] == "window_models_missing")
                    self.assertEqual((gap["models"], gap["causes"]), ([LAST], {label.split("/")[0]: 1}))
        comment = '/* {"app": "dbt", "node_id": "model.extended_tpcds.%s"} */ SELECT 1' % LAST
        summary, _ = self._r2(r2_last_models(create_313=[], extra=[(313, comment, [ex(14229, 900)])]),
                              [PREV, LAST])
        self.assertIn(LAST, json.dumps(summary["eventlog"]["gaps"]))
        for label, callers in {"caller_span_unmatched": r2_callers(last_span=(S + 60_000, 11.53)),
                               "caller_span_unmatched/operation": r2_callers(
                                   last_sql=f"REFRESH MATERIALIZED VIEW `{LAST}`"),
                               "caller_span_missing": r2_callers(last_sql=f"DROP TABLE `{LAST}`")}.items():
            with self.subTest(case=label):
                summary, _ = self._r2(r2_last_models(), callers)
                gap = next(g for g in summary["eventlog"]["gaps"] if g["reason"] == "window_models_missing")
                self.assertEqual(gap["causes"], {label.split("/")[0]: 1})

    def test_refresh_and_jvm_writes_are_proven_and_rows_keep_no_statement_text(self):
        refresh = f"REFRESH MATERIALIZED VIEW `{LAST}`"
        jvm = (f"CREATE TABLE `{LAST}` USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT 1",
               f"INSERT OVERWRITE `{LAST}` SELECT /*+ MERGE(m) */ MD5(x) FROM `private_db`.`m`")
        for sql in (refresh, *jvm):
            with self.subTest(sql=sql[:20]):
                files = statement_log([(1, f"SELECT count(*) FROM `stg_private`", [ex(1000, 10)]),
                                       (2, sql, [ex(2000, 5000), ex(3000, 40, nested=True)])])
                summary, rows = self._r2(files, [{"name": LAST, "statements": [
                    {"sql": sql, "start_ms": S + 1900, "end_ms": S + 7100}]}])
                self.assertEqual(summary["eventlog"]["status"], "ok", summary["eventlog"])
        saved = [r["data"] for r in rows if r["kind"] == "eventlog_sql"]
        self.assertEqual([(r["statement"], r["operation"], r["target"], r["nested"]) for r in saved],
                         [(1, "other", None, False), (2, "insert_overwrite", LAST, False),
                          (2, "insert_overwrite", LAST, True)])
        text = json.dumps(rows)
        for secret in ("private", "abfss", "SELECT", "MD5"):
            self.assertNotIn(secret, text)
        self.assertEqual(saved[1]["plan_operators"], {"Exchange": 1, "Scan": 1, "SortMergeJoin": 1})
        plans = summary["eventlog"]["detail"]["plans"]
        self.assertEqual((plans["status"], plans["plan_text"], plans["operators"]["SortMergeJoin"]),
                         ("complete", "not_retained", 3))

    def test_unreadable_or_mixed_archives_are_partial_not_a_failed_export(self):
        import zipfile
        good = event_log(range(300))
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, content in good.items():
                archive.writestr(name, content)
        corrupt = bytearray(buffer.getvalue())
        corrupt[200:260] = bytes(60)
        cases = {"eventlog_unreadable_archive": bytes(corrupt),
                 "eventlog_members_mixed": {**good, "other/eventlog": "{}\n"},
                 "eventlog_empty_archive": {}}
        for reason, files in cases.items():
            with self.subTest(reason=reason):
                summary, *_ = self._export([], files, models=timed_models(range(300)))
                self.assertEqual(summary["status"], "partial")
                self.assertIn(reason, [gap["reason"] for gap in summary["eventlog"]["gaps"]])

    def test_a_live_applications_accepted_json_reply_is_not_read_as_its_event_log(self):
        # Live probe of run 50319652618: HTTP 202, application/json, 192 bytes, app still running.
        reply = Mock(status_code=202, headers={"Content-Type": "application/json; charset=utf-8"})
        reply.__enter__ = Mock(return_value=reply)
        reply.__exit__ = Mock(return_value=False)
        with tempfile.TemporaryDirectory() as tmp, patch("services.fabric.requests.get", return_value=reply):
            with self.assertRaises(fabric.EventLogNotReady):
                fabric._download_event_log("https://x.invalid/logs", {}, Path(tmp) / "log", 1e12)
            self.assertFalse((Path(tmp) / "log").exists())
        summary, *_ = self._export([], download_error=fabric.EventLogNotReady(202), models=timed_models(range(3)))
        self.assertEqual(summary["status"], "partial")
        self.assertIn({"application": "app", "reason": "eventlog_not_ready", "status": 202},
                      summary["eventlog"]["gaps"])

    def test_missing_stage_detail_is_labelled_without_claiming_it(self):
        ids = range(300)
        summary, *_ = self._export([], event_log(ids, drop=lambda e: is_stage(e, middle=range(100, 200))),
                                   models=timed_models(ids))
        self.assertEqual(summary["eventlog"]["status"], "ok", summary["eventlog"])
        stages = summary["eventlog"]["detail"]["stages"]
        self.assertEqual(stages["status"], "unproven")
        self.assertEqual(stages["not_submitted_skipped_or_missing"], 100)
        torn, *_ = self._export([], event_log(ids, drop=lambda e: e["Event"] == "SparkListenerStageCompleted"
                                              and e["Stage Info"]["Stage ID"] == 150), models=timed_models(ids))
        self.assertEqual(torn["eventlog"]["detail"]["stages"]["status"], "incomplete")

    def test_batch_snapshot_keeps_rest_pages_and_defers_coverage_without_touching_the_live_log(self):
        self.enterContext(patch("services.fabric._workspace_base", return_value="https://example.invalid/workspace"))
        self.enterContext(patch("services.fabric._compute_lakehouse_id", return_value="lakehouse"))
        self.enterContext(patch("services.fabric._fabric_headers", return_value={}))
        failed = Mock(**{"raise_for_status.side_effect": requests.HTTPError("500 for url: https://x.invalid")})
        ok = lambda payload: Mock(**{"json.return_value": payload})
        transport = self.enterContext(patch("services.fabric._fabric_req", side_effect=[
            ok({"value": [{"livyId": "session", "sparkApplicationId": "app"}]}),
            ok([{"id": i} for i in range(1037, 1137)]), ok([{"id": 1137}]), ok([]), failed]))
        download = self.enterContext(patch("services.fabric._download_event_log"))
        with tempfile.TemporaryDirectory() as tmp:
            summary = fabric.export_spark_history(Path(tmp) / "history.jsonl.gz", *WINDOW, timed_models(range(300)))
        download.assert_not_called()
        self.assertEqual(transport.call_args_list[2].kwargs["params"]["offset"], 100)
        self.assertEqual((summary["status"], summary["eventlog"]["status"]), ("partial", "deferred"))
        self.assertEqual(summary["counts"]["sql"], 101)
        self.assertEqual({k: summary["failures"][0][k] for k in ("kind", "error")}, {"kind": "jobs", "error": "HTTPError"})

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
