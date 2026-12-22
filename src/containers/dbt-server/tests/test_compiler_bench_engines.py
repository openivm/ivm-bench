"""Unit tests for the compiler-bench adapters.

These cover the pure parsing/verdict logic — the parts that failed *silently* on
a live run. The Livy row extractor returning nothing did not raise: it surfaced
as "classification unknown" and "verification produced no comparable result",
which read like engine properties rather than a harness bug. A payload-shape
test is the cheapest thing that would have caught it.
"""

import io
import json
import os
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from services.compiler_bench.engines import (  # noqa: E402
    EngineAdapter,
    EngineCrashed,
    FULL,
    INCREMENTAL,
    UNKNOWN,
    DuckDBAdapter,
    DuckDBOpenIVMAdapter,
    QueryFailed,
    VerificationUnsupported,
    SparkOpenIVMAdapter,
    get_adapter,
    _is_float_type,
    _is_fatal,
    _tpcc_table_names,
    _verify_probe,
    _LivyAdapter,
)
from services.compiler_bench.corpus import Corpus, Query  # noqa: E402
from services.compiler_bench.determinism import nondeterminism_reason  # noqa: E402
from services.compiler_bench.engines_cloud import DatabricksEnzymeAdapter  # noqa: E402
from services.compiler_bench.runner import (  # noqa: E402
    CompilerBenchRunner,
    PHASE_CLASSIFICATION_FAILED,
    PHASE_NONDETERMINISTIC,
    PHASE_OK,
    PHASE_VERIFY_UNSUPPORTED,
    PHASE_VERIFY_FAILED,
    SUMMARY_CSV_COLUMNS,
    summarize,
    summary_to_row,
)


def livy_response(columns, rows):
    """A Livy statement response of the shape LivyClient.execute returns.

    The table payload lives under "output", which is the level the first
    implementation dropped.
    """
    return {
        "id": 1,
        "state": "available",
        "output": {
            "status": "ok",
            "data": {
                "application/json": {
                    "schema": {"fields": [{"name": c} for c in columns]},
                    "data": [list(r) for r in rows],
                }
            },
        },
    }


class LivyRowExtractionTest(unittest.TestCase):
    def test_extracts_rows_from_statement_response(self):
        response = livy_response(["a", "b"], [[1, "x"], [2, "y"]])
        self.assertEqual(_LivyAdapter._rows(response), [[1, "x"], [2, "y"]])

    def test_does_not_read_the_top_level_data_key(self):
        # Regression: reading result["data"] instead of result["output"]["data"]
        # returned [] for every row-returning statement.
        response = livy_response(["a"], [[1]])
        self.assertNotEqual(_LivyAdapter._rows(response), [])

    def test_empty_result_set_is_empty_not_an_error(self):
        self.assertEqual(_LivyAdapter._rows(livy_response(["a"], [])), [])

    def test_text_plain_output_yields_no_rows(self):
        # Livy falls back to text/plain for some statements; no rows is the
        # right answer, and callers turn that into `unknown` rather than a fake
        # verdict.
        response = {"output": {"data": {"text/plain": "+---+\n| a |\n+---+"}}}
        self.assertEqual(_LivyAdapter._rows(response), [])

    def test_missing_and_malformed_responses(self):
        for response in ({}, {"output": {}}, {"output": {"data": {}}}, None):
            self.assertEqual(_LivyAdapter._rows(response), [])


class LivyTimeoutPropagationTest(unittest.TestCase):
    def test_adapter_passes_query_budget_to_livy_statement(self):
        class Client:
            def __init__(self):
                self.calls = []

            def execute(self, sql, *, timeout_s=None):
                self.calls.append((sql, timeout_s))
                return {"state": "available", "output": {"status": "ok"}}

        adapter = _LivyAdapter.__new__(_LivyAdapter)
        adapter._client = Client()
        adapter._ensure_client = lambda: adapter._client

        adapter._execute("SELECT 1", timeout_s=12.5)

        self.assertEqual(adapter._client.calls, [("SELECT 1", 12.5)])


class DuckDBNativePreambleTest(unittest.TestCase):
    def test_loads_revision_matched_icu_extension(self):
        adapter = DuckDBAdapter()

        self.assertEqual(
            adapter._preamble()[0],
            "LOAD '/data/bin/duckdb-openivm/icu.duckdb_extension'",
        )


class DatabricksEnzymeIdentifierTest(unittest.TestCase):
    class Frame:
        def __init__(self, values):
            self.values = values

        @property
        def empty(self):
            return not self.values

        @property
        def iloc(self):
            return self

        def __getitem__(self, key):
            return self

        def tolist(self):
            return self.values

    def _adapter(self, response=None):
        class Source:
            CATALOG = "catalog"

        adapter = DatabricksEnzymeAdapter.__new__(DatabricksEnzymeAdapter)
        adapter._src = Source()
        adapter._schema = "schema"
        adapter.calls = []
        def execute(sql, **kwargs):
            adapter.calls.append(sql)
            return response

        adapter._execute = execute
        return adapter

    def test_classification_suffix_is_inside_quoted_view_name(self):
        adapter = self._adapter(self.Frame([
            "== Incremental Update Eligibility ==\n"
            "The Materialized View can be incrementally refreshed.\n"
            "== Detailed Incrementalization Info ==\nNo issues detected."
        ]))

        self.assertEqual(adapter.classify("mv1", "SELECT 1", timeout_s=10), INCREMENTAL)
        self.assertEqual(
            adapter.calls,
            [
                "EXPLAIN CREATE MATERIALIZED VIEW "
                "`catalog`.`schema`.`mv1_explain` "
                "REFRESH POLICY INCREMENTAL STRICT AS SELECT 1"
            ],
        )

    def test_classification_reads_negative_verdict_from_plan_text(self):
        adapter = self._adapter(self.Frame([
            "== Incremental Update Eligibility ==\n"
            "The Materialized View cannot be incrementally refreshed.\n"
            "== Detailed Incrementalization Info ==\n"
            "- OPERATOR_NOT_INCREMENTALIZABLE: Window"
        ]))

        self.assertEqual(adapter.classify("mv1", "SELECT 1", timeout_s=10), FULL)

    def test_classification_rejects_empty_or_unrecognized_plan(self):
        for response in (None, self.Frame([]), self.Frame(["Physical Plan"])):
            adapter = self._adapter(response)
            with self.subTest(response=response):
                with self.assertRaisesRegex(QueryFailed, "no incrementalization eligibility"):
                    adapter.classify("mv1", "SELECT 1", timeout_s=10)

    def test_drop_quotes_original_and_classification_names_separately(self):
        adapter = self._adapter()

        adapter.drop_mv("mv1")

        self.assertEqual(
            adapter.calls,
            [
                "DROP MATERIALIZED VIEW IF EXISTS `catalog`.`schema`.`mv1`",
                "DROP MATERIALIZED VIEW IF EXISTS `catalog`.`schema`.`mv1_explain`",
            ],
        )


class DbspNetCompilerTest(unittest.TestCase):
    def test_conflicting_dml_emits_exact_signed_bag_differences(self):
        import duckdb

        adapter = get_adapter("dbspnet")
        adapter._source = self.enterContext(duckdb.connect(":memory:"))
        adapter._source.execute("CREATE TABLE changes(id INTEGER, value INTEGER)")
        adapter._source.execute("INSERT INTO changes VALUES (1, 10), (1, 10), (2, 20)")
        adapter._call = Mock()
        adapter.apply_deltas([
            "INSERT INTO changes VALUES (1, 10), (3, 30)",
            "UPDATE changes SET value = 11 WHERE id = 1",
            "DELETE FROM changes WHERE id = 3",
        ], timeout_s=10)
        records = adapter._call.call_args.kwargs["changes"]["changes"]
        self.assertCountEqual(records, [
            {"values": [1, 11], "weight": 1},
            {"values": [1, 11], "weight": 1},
            {"values": [1, 11], "weight": 1},
            {"values": [1, 10], "weight": -1},
            {"values": [1, 10], "weight": -1},
        ])
        self.assertEqual(adapter._source.execute("SELECT * FROM changes ORDER BY id").fetchall(),
                         [(1, 11), (1, 11), (1, 11), (2, 20)])


class FabricCompilerTest(unittest.TestCase):
    def test_setup_loads_cdf_tables_from_the_provisioned_lakehouse(self):
        adapter = get_adapter("fabric-openivm-jvm-35")
        corpus = Corpus(
            dialect="spark", engine=adapter.name,
            schema_ddl=["CREATE TABLE WAREHOUSE (W_ID INT)"],
            meta={"scale_factor": 3, "query_suite": "pairs"},
        )
        provisioned = {
            "resolved": {"lakehouse_id": "test-lh"},
            "publish": {"jar_abfss": "abfss://test/openivm.jar"},
        }
        with (
            patch("services.fabric.provision_run", return_value=provisioned) as provision,
            patch("services.fabric.stage_directory") as stage,
            patch("services.fabric.onelake_abfss", return_value="abfss://test/Files/compiler-bench/sf3"),
            patch.dict(os.environ, {"COMPILER_BENCH_TPCC_DATA_DIR": "/data/compiler-bench/data/sf3"}),
            patch.object(adapter, "_ensure_client"),
            patch.object(adapter, "_execute", return_value=livy_response([], [])) as execute,
        ):
            adapter.setup(corpus)
            adapter.refresh("cb_mv_1", "SELECT * FROM WAREHOUSE", timeout_s=10)
        provision.assert_called_once_with(openivm=True)
        stage.assert_called_once_with(Path("/data/compiler-bench/data/sf3"), "Files/compiler-bench/sf3")
        statements = [call.args[0] for call in execute.call_args_list]
        self.assertIn("delta.enableChangeDataFeed", statements[1])
        self.assertIn("abfss://test/Files/compiler-bench/sf3/WAREHOUSE.parquet", statements[2])
        self.assertIn("REFRESH MATERIALIZED VIEW cb_mv_1", statements[3])


class DuckDBOpenIVMTest(unittest.TestCase):
    def _adapter_raising(self, message):
        adapter = DuckDBOpenIVMAdapter.__new__(DuckDBOpenIVMAdapter)

        def fail(*args, **kwargs):
            raise QueryFailed(message)

        adapter._run = fail
        return adapter

    def test_full_refresh_warning_is_a_successful_creation(self):
        adapter = self._adapter_raising(
            "duckdb-openivm: Warning: materialized view 'mv' uses constructs "
            "not supported for incremental maintenance. Full refresh will be used."
        )

        adapter.create_mv("mv", "SELECT 1 LIMIT 1", timeout_s=10)

    def test_real_creation_error_is_not_swallowed(self):
        adapter = self._adapter_raising("duckdb-openivm: Binder Error: missing table")

        with self.assertRaises(QueryFailed):
            adapter.create_mv("mv", "SELECT * FROM missing", timeout_s=10)

    def test_reads_observed_mode_and_clears_the_archive_for_an_empty_refresh(self):
        adapter = DuckDBOpenIVMAdapter()
        adapter._corpus = Corpus(dialect="duckdb", engine=adapter.name, meta={"query_suite": "pairs"})
        statement = {"stmt_order": 0, "sql": "DELETE FROM openivm_data_mv"}
        output = [json.dumps([{**statement, "observed_refresh": "full"}]), ""]
        with patch.object(adapter, "_run", side_effect=output):
            self.assertEqual(adapter.observed_classification("mv", timeout_s=10), "full")
            self.assertEqual(adapter.maintenance_statements(), [statement])
            self.assertEqual(adapter.observed_classification("mv", timeout_s=10), "unknown")
            self.assertEqual(adapter.maintenance_statements(), [])


class SparkOpenIVMAdapterTest(unittest.TestCase):
    def test_base_query_probe_does_not_skip_spark_optimization(self):
        for engine in ("spark", "spark-openivm", "fabric-openivm-jvm-35"):
            with self.subTest(engine=engine):
                adapter = get_adapter(engine)
                response = livy_response(["plan"], [["== Physical Plan ==\nScan ExistingRDD"]])
                adapter._execute = Mock(return_value=response)

                adapter.run_base_query("SELECT 1", timeout_s=10)

                adapter._execute.assert_called_once_with("EXPLAIN SELECT 1", timeout_s=10)

    def test_base_query_probe_surfaces_explain_planning_error(self):
        adapter = SparkOpenIVMAdapter.__new__(SparkOpenIVMAdapter)
        error = "org.apache.spark.sql.AnalysisException: Found conflicting attributes"
        adapter._execute = Mock(return_value=livy_response(["plan"], [[f"== Physical Plan ==\n{error}"]]))

        with self.assertRaisesRegex(QueryFailed, "Found conflicting attributes"):
            adapter.run_base_query("SELECT 1", timeout_s=10)

    """The EXPLAIN verdict, which the engine returns as one JSON string."""

    def _classify(self, response):
        adapter = SparkOpenIVMAdapter.__new__(SparkOpenIVMAdapter)
        adapter._execute = lambda sql, *, timeout_s: response  # type: ignore[assignment]
        return SparkOpenIVMAdapter.classify(adapter, "mv1", "SELECT 1", timeout_s=10)

    def test_eligible_true_is_incremental(self):
        payload = '{"view":"mv1","eligible":true,"refresh_type":0}'
        self.assertEqual(self._classify(livy_response(["explain"], [[payload]])), INCREMENTAL)

    def test_eligible_false_is_full(self):
        payload = '{"view":"mv1","eligible":false,"refresh_type":3}'
        self.assertEqual(self._classify(livy_response(["explain"], [[payload]])), FULL)

    def test_refresh_type_used_when_eligible_absent(self):
        # refresh_type 3 is FULL_REFRESH, matching openivm's DuckDB catalog.
        self.assertEqual(
            self._classify(livy_response(["explain"], [['{"refresh_type":3}']])), FULL
        )
        self.assertEqual(
            self._classify(livy_response(["explain"], [['{"refresh_type":1}']])), INCREMENTAL
        )

    def test_unparseable_verdict_is_unknown_never_full(self):
        # Reporting `full` here would make an engine we failed to interrogate
        # look like a well-behaved full-refresh engine.
        for payload in ("not json", "", "{}"):
            self.assertEqual(
                self._classify(livy_response(["explain"], [[payload]])), UNKNOWN
            )

    def test_no_rows_is_unknown(self):
        self.assertEqual(self._classify(livy_response(["explain"], [])), UNKNOWN)


    def test_spark_refresh_modes_come_from_executed_statement_categories(self):
        def log_row(refresh, category, *, view="db.mv1", mode="refresh"):
            return [refresh, view, "", 0, 0, mode, category, "select", 0, "SELECT 1"]

        for categories, expected in (
            (["original_query", "full_refresh_stmt"], FULL),
            (["original_query", "rewritten_stmt"], INCREMENTAL),
            (["original_query", "fused_view_delta_select"], INCREMENTAL),
            (["rewritten_stmt", "full_refresh_stmt"], FULL),
            (["original_query"], UNKNOWN),
        ):
            with self.subTest(categories=categories):
                adapter = SparkOpenIVMAdapter.__new__(SparkOpenIVMAdapter)
                logs = [log_row("old", "full_refresh_stmt"), log_row("create", "initial_load_ctas", mode="create")]
                logs.extend(log_row("current", category) for category in categories)
                logs.append(log_row("unrelated", "full_refresh_stmt", view="db.other"))
                adapter._execute = lambda sql, *, timeout_s: livy_response([], logs)
                self.assertEqual(adapter.observed_classification("mv1", timeout_s=10), expected)
                self.assertEqual([stmt["category"] for stmt in adapter.maintenance_statements()], categories)


class VerifyProbeTest(unittest.TestCase):
    def test_float_columns_are_rounded_and_others_are_not(self):
        probe = _verify_probe("mv", "SELECT 1", [("a", "INTEGER"), ("b", "DOUBLE")])
        self.assertIn("round(CAST(c1 AS DOUBLE), 10)", probe)
        self.assertNotIn("round(CAST(c0", probe)

    def test_decimal_is_exact_and_not_rounded(self):
        # DECIMAL is exact; only DOUBLE/FLOAT/REAL drift between an incremental
        # view and a re-run of the query.
        self.assertFalse(_is_float_type("DECIMAL(12,2)"))
        for t in ("DOUBLE", "FLOAT", "REAL"):
            self.assertTrue(_is_float_type(t))

    def test_probe_compares_both_directions(self):
        probe = _verify_probe("mv", "SELECT 1", [("a", "INTEGER")])
        self.assertEqual(probe.count("EXCEPT ALL"), 2)

    def test_falls_back_when_columns_unknown(self):
        probe = _verify_probe("mv", "SELECT 1", [])
        self.assertIn("EXCEPT ALL", probe)
        self.assertNotIn("round(", probe)


class DeterminismHeuristicTest(unittest.TestCase):
    def test_matches_lpts_nondeterministic_shapes(self):
        cases = (
            "SELECT * FROM t LIMIT 1",
            "SELECT avg(x) FROM t",
            "SELECT row_number() OVER (ORDER BY x) FROM t",
            "SELECT string_agg(x, ',') FROM t",
            "SELECT random()",
            "SELECT * FROM t TABLESAMPLE 10%",
        )
        for sql in cases:
            with self.subTest(sql=sql):
                self.assertIsNotNone(nondeterminism_reason(sql))

    def test_function_names_require_a_word_boundary(self):
        for sql in (
            "SELECT moving_avg(x) FROM t",
            "SELECT know()",
            "SELECT watchlist(x) FROM t",
        ):
            with self.subTest(sql=sql):
                self.assertIsNone(nondeterminism_reason(sql))

    def test_plain_relational_query_is_deterministic(self):
        self.assertIsNone(nondeterminism_reason("SELECT a, count(*) FROM t GROUP BY a"))


class DeterminismVerdictTest(unittest.TestCase):
    class Adapter:
        supports_verify = True

        def __init__(self, correct):
            self.correct = correct

        def run_base_query(self, sql, *, timeout_s):
            return None

        def create_mv(self, mv_name, sql, *, timeout_s):
            return None

        def classify(self, mv_name, sql, *, timeout_s):
            return "incremental"

        def apply_deltas(self, statements, *, timeout_s):
            return None

        def refresh(self, mv_name, sql, *, timeout_s):
            return None

        def observed_classification(self, mv_name, *, timeout_s):
            return "unknown"

        def verify(self, mv_name, sql, *, timeout_s):
            return self.correct

    @staticmethod
    def _run(sql, correct):
        corpus = Corpus(
            dialect="duckdb",
            engine="duckdb-openivm",
            queries=[Query(name="q", sql=sql, translated=True)],
        )
        return CompilerBenchRunner(
            DeterminismVerdictTest.Adapter(correct), corpus, timeout_s=10
        )._run_query(corpus.queries[0], "mv")

    def test_nondeterministic_mismatch_is_unverified(self):
        result = self._run("SELECT * FROM t LIMIT 1", False)
        self.assertEqual(result.phase_reached, PHASE_NONDETERMINISTIC)
        self.assertIsNone(result.is_correct)
        self.assertTrue(result.is_likely_nondeterministic)
        self.assertIn("LIMIT", result.nondeterminism_reason)
        totals = summarize([result], engine="test")["totals"]
        self.assertEqual(totals["nondeterministic"], 1)
        self.assertEqual(totals["verified"], 0)
        self.assertEqual(totals["correct"], 0)
        row = summary_to_row(summarize([result], engine="test"))
        self.assertEqual(list(row), SUMMARY_CSV_COLUMNS)
        self.assertEqual(row["nondeterministic"], 1)
        self.assertEqual(row["verify_failed"], 0)
        self.assertEqual(row["incorrect"], 0)

    def test_deterministic_mismatch_remains_incorrect(self):
        result = self._run("SELECT * FROM t", False)
        self.assertEqual(result.phase_reached, PHASE_VERIFY_FAILED)
        self.assertFalse(result.is_correct)
        self.assertFalse(result.is_likely_nondeterministic)
        self.assertEqual(result.error, "MV contents differ from the base query")

    def test_adapter_can_report_mismatch_details(self):
        class DetailedAdapter(self.Adapter):
            def verification_error(self):
                return "digest 1 differs from digest 2"

        corpus = Corpus(
            dialect="duckdb",
            engine="duckdb-openivm",
            queries=[Query(name="q", sql="SELECT * FROM t", translated=True)],
        )
        result = CompilerBenchRunner(
            DetailedAdapter(False), corpus, timeout_s=10
        )._run_query(corpus.queries[0], "mv")

        self.assertEqual(result.phase_reached, PHASE_VERIFY_FAILED)
        self.assertEqual(result.error, "digest 1 differs from digest 2")

    def test_matching_flagged_query_remains_correct(self):
        result = self._run("SELECT avg(x) FROM t", True)
        self.assertEqual(result.phase_reached, PHASE_OK)
        self.assertTrue(result.is_correct)
        self.assertTrue(result.is_likely_nondeterministic)

    def test_verifier_capability_gap_is_not_counted_as_incorrect(self):
        class UnsupportedAdapter(self.Adapter):
            def verify(self, mv_name, sql, *, timeout_s):
                raise VerificationUnsupported("ad-hoc planner lacks arg_min")

        corpus = Corpus(
            dialect="feldera",
            engine="feldera",
            queries=[
                Query(
                    name="q",
                    sql="SELECT arg_min(a, b) FROM t",
                    translated=True,
                )
            ],
        )
        result = CompilerBenchRunner(
            UnsupportedAdapter(True), corpus, timeout_s=10
        )._run_query(corpus.queries[0], "mv")
        summary = summarize([result], engine="feldera")
        row = summary_to_row(summary)

        self.assertEqual(result.phase_reached, PHASE_VERIFY_UNSUPPORTED)
        self.assertIsNone(result.is_correct)
        self.assertEqual(row["verify_unsupported"], 1)
        self.assertEqual(row["verify_failed"], 0)
        self.assertEqual(row["incorrect"], 0)


class ErrorClassificationTest(unittest.TestCase):
    def test_engine_death_is_fatal(self):
        for message in ("Segmentation fault", "out of memory", "Connection refused"):
            self.assertTrue(_is_fatal(message))

    def test_ordinary_sql_errors_are_not_fatal(self):
        # Over-matching here would reclassify bad queries as crashes and inflate
        # the crash rate.
        for message in (
            "Catalog Error: Table with name x does not exist",
            "Binder Error: No function matches",
            "Parser Error: syntax error at or near",
        ):
            self.assertFalse(_is_fatal(message))


class ClassificationOnlyRunnerTest(unittest.TestCase):
    class Adapter:
        supports_verify = True

        def __init__(self, verdict="incremental", error=None):
            self.verdict = verdict
            self.error = error

        def classify(self, mv_name, sql, *, timeout_s):
            if self.error:
                raise QueryFailed(self.error)
            return self.verdict

        def __getattr__(self, name):
            if name in (
                "run_base_query", "create_mv", "apply_deltas", "refresh", "verify"
            ):
                raise AssertionError(f"classification-only mode called {name}")
            raise AttributeError(name)

    @staticmethod
    def _run(adapter):
        corpus = Corpus(
            dialect="spark",
            engine="databricks-enzyme",
            queries=[Query(name="q", sql="SELECT * FROM t", translated=True)],
        )
        runner = CompilerBenchRunner(
            adapter, corpus, timeout_s=10, verify=False, classify_only=True
        )
        result = runner._run_query(corpus.queries[0], "mv")
        return result, summarize(
            [result],
            engine="databricks-enzyme",
            corpus=corpus,
            classification_only=True,
        )

    def test_records_planner_verdict_without_claiming_view_creation(self):
        result, summary = self._run(self.Adapter())
        row = summary_to_row(summary)

        self.assertEqual(result.phase_reached, PHASE_OK)
        self.assertEqual(result.classification, "incremental")
        self.assertFalse(result.mv_created)
        self.assertIsNone(result.is_correct)
        self.assertEqual(row["mode"], "classification_only")
        self.assertEqual(row["classified"], 1)
        self.assertEqual(row["incremental"], 1)
        self.assertEqual(row["mv_created"], 0)
        self.assertEqual(row["verified"], 0)

    def test_classification_error_has_its_own_phase(self):
        result, summary = self._run(self.Adapter(error="planner rejected query"))
        row = summary_to_row(summary)

        self.assertEqual(result.phase_reached, PHASE_CLASSIFICATION_FAILED)
        self.assertEqual(row["classification_failed"], 1)
        self.assertEqual(row["classified"], 0)
        self.assertEqual(row["incorrect"], 0)


class SchemaHelperTest(unittest.TestCase):
    def test_table_names_parsed_from_ddl(self):
        ddl = ["CREATE TABLE WAREHOUSE (W_ID INT)", "CREATE TABLE ORDER_LINE (OL_W_ID INT)"]
        self.assertEqual(_tpcc_table_names(ddl), ["WAREHOUSE", "ORDER_LINE"])


if __name__ == "__main__":
    unittest.main()


class FelderaChunkedProbeTest(unittest.TestCase):
    """Chunked pre-filter: accept whole chunks, bisect only what fails.

    Per-view probing measured ~5s/query (one full SQL compilation each), which
    projects to ~3h for the 2505-query corpus. These tests pin the two
    properties that make chunking correct: every view still gets an individual
    verdict, and a passing chunk costs one compile.
    """

    def _adapter(self, bad_names):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        adapter = FelderaAdapter.__new__(FelderaAdapter)
        adapter._accepted = {}
        adapter._rejected = {}
        adapter.compiles = []

        def chunk_compiles(views, *, timeout_s):
            adapter.compiles.append([n for n, _ in views])
            bad = [n for n, _ in views if n in bad_names]
            return f"cannot compile {bad[0]}" if bad else None

        adapter._chunk_compiles = chunk_compiles
        return adapter

    @staticmethod
    def _views(n):
        return [(f"cb_mv_{i}", f"SELECT {i}") for i in range(1, n + 1)]

    def test_recovery_waits_for_stop_and_clear_before_deleting(self):
        adapter = self._adapter(set())
        adapter._pipeline = "test"
        adapter._COMPILE_POLL_S = 0
        states = iter([("Running", "InUse"), ("Stopping", "InUse"),
                       ("Stopped", "InUse"), ("Stopped", "Clearing"), ("Stopped", "Cleared")])
        calls = []

        def request(method, path, **kwargs):
            calls.append((method, path))
            response = Mock()
            if method == "GET":
                deployment, storage = next(states)
                response.json.return_value = {"deployment_status": deployment, "storage_status": storage}
            return response

        adapter._request = request
        adapter._discard_program()
        path = "/v0/pipelines/test"
        self.assertEqual(calls, [
            ("GET", path), ("POST", path + "/stop"), ("GET", path), ("GET", path),
            ("POST", path + "/clear"), ("GET", path), ("GET", path), ("DELETE", path),
        ])

    def test_recovery_does_not_delete_on_storage_error(self):
        adapter = self._adapter(set())
        adapter._pipeline = "test"
        stopped = Mock()
        stopped.json.return_value = {"deployment_status": "Stopped", "storage_status": "InUse"}
        refused = Mock()
        refused.raise_for_status.side_effect = RuntimeError("clear failed")
        adapter._request = Mock(side_effect=[stopped, refused])
        with self.assertRaisesRegex(RuntimeError, "clear failed"):
            adapter._discard_program()
        self.assertEqual(adapter._request.call_args.args, ("POST", "/v0/pipelines/test/clear"))

    def test_recovery_times_out_without_deleting_while_clearing(self):
        from services.compiler_bench.engines import EngineTimeout
        adapter = self._adapter(set())
        adapter._pipeline = "test"
        adapter._request = Mock()
        adapter._request.return_value.json.return_value = {
            "deployment_status": "Stopped", "storage_status": "Clearing"
        }
        with patch("time.monotonic", side_effect=[0, 121]), self.assertRaisesRegex(EngineTimeout, "storage_status"):
            adapter._discard_program()
        self.assertTrue(all(call.args[0] == "GET" for call in adapter._request.call_args_list))

    def test_ingest_panics_are_isolated_before_rebuilding_survivors(self):
        adapter = self._adapter(set())
        adapter._discard_program = Mock()
        adapter._pipeline = "test"
        def load(views, timeout_s):
            if {"cb_mv_2", "cb_mv_4"}.intersection(dict(views)):
                raise EngineCrashed("DBSP error: worker panicked")
        adapter._deploy_views = Mock(side_effect=load)
        adapter.build_batch(self._views(5), timeout_s=60)
        self.assertEqual(adapter._deploy_views.call_args.args[0], self._views(5)[::2])
        for name in ("cb_mv_2", "cb_mv_4"):
            with self.assertRaisesRegex(EngineCrashed, "panicked"):
                adapter.create_mv(name, "", timeout_s=1)
        adapter.create_mv("cb_mv_1", "", timeout_s=1)

    def test_infrastructure_failure_does_not_blame_views(self):
        adapter = self._adapter(set())
        adapter._deploy_views = Mock(side_effect=EngineCrashed("connection refused"))
        with self.assertRaisesRegex(EngineCrashed, "connection refused"):
            adapter.build_batch(self._views(4), timeout_s=60)
        adapter._deploy_views.assert_called_once()

    def test_all_good_chunk_costs_one_compile(self):
        adapter = self._adapter(bad_names=set())
        adapter._partition(self._views(50), timeout_s=60)
        self.assertEqual(len(adapter.compiles), 1)
        self.assertEqual(len(adapter._accepted), 50)
        self.assertEqual(adapter._rejected, {})

    def test_full_corpus_compile_budget_scales_past_thirty_minutes(self):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        timeout = FelderaAdapter._batch_compile_timeout(600, 2505)

        self.assertEqual(timeout, 7515)

    def test_single_bad_view_is_isolated_and_others_accepted(self):
        adapter = self._adapter(bad_names={"cb_mv_7"})
        adapter._partition(self._views(16), timeout_s=60)
        self.assertEqual(set(adapter._rejected), {"cb_mv_7"})
        self.assertEqual(len(adapter._accepted), 15)
        # Bisection, not a per-view sweep: far fewer compiles than 16.
        self.assertLess(len(adapter.compiles), 12)

    def test_rejected_view_keeps_the_compiler_message(self):
        adapter = self._adapter(bad_names={"cb_mv_3"})
        adapter._partition(self._views(4), timeout_s=60)
        self.assertIn("cannot compile cb_mv_3", adapter._rejected["cb_mv_3"])

    def test_every_view_gets_a_verdict(self):
        adapter = self._adapter(bad_names={"cb_mv_2", "cb_mv_9"})
        views = self._views(12)
        adapter._partition(views, timeout_s=60)
        decided = set(adapter._accepted) | set(adapter._rejected)
        self.assertEqual(decided, {n for n, _ in views})

    def test_all_bad_rejects_each_individually(self):
        adapter = self._adapter(bad_names={f"cb_mv_{i}" for i in range(1, 5)})
        adapter._partition(self._views(4), timeout_s=60)
        self.assertEqual(len(adapter._rejected), 4)
        self.assertEqual(adapter._accepted, {})

    def test_empty_input_does_nothing(self):
        adapter = self._adapter(bad_names=set())
        adapter._partition([], timeout_s=60)
        self.assertEqual(adapter.compiles, [])


class FelderaAdHocResponseTest(unittest.TestCase):
    """The ad-hoc endpoint returns newline-delimited JSON.

    Shapes captured from a live pipeline. Calling response.json() on NDJSON and
    looking for a "rows" key returned nothing, which surfaced as "verification
    produced no comparable result" for every query rather than as an error.
    """

    def _rows(self, text):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        return FelderaAdapter._ndjson_rows(text)

    def test_multiple_rows_one_json_object_per_line(self):
        self.assertEqual(
            self._rows('{"a":1,"s":30}\n{"a":2,"s":5}'),
            [{"a": 1, "s": 30}, {"a": 2, "s": 5}],
        )

    def test_single_row_probe_result(self):
        self.assertEqual(self._rows('{"diff":0}'), [{"diff": 0}])

    def test_blank_lines_and_empty_body(self):
        self.assertEqual(self._rows('\n{"diff":2}\n\n'), [{"diff": 2}])
        self.assertEqual(self._rows(""), [])

    def test_a_json_array_is_not_the_shape_returned(self):
        # Guard against reverting to the array assumption: an array body yields
        # one element, not the rows inside it.
        self.assertEqual(self._rows('[{"diff":0}]'), [[{"diff": 0}]])


class FelderaDeltaParsingTest(unittest.TestCase):
    """DML -> ingress records.

    Feldera has no UPDATE: a change arrives as insert/delete records, so an
    UPDATE becomes delete-old + insert-new. Mis-parsing here would apply the
    wrong changes and still verify "successfully" against them, so the parser
    returns None for anything it does not recognise rather than guessing.
    """

    def _parse(self, sql):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        return FelderaAdapter.parse_delta(sql)

    def test_update_splits_assignments_and_predicate(self):
        got = self._parse(
            "UPDATE CUSTOMER SET C_BALANCE = -329.0, C_PAYMENT_CNT = 1 "
            "WHERE C_W_ID = 1 AND C_D_ID = 2"
        )
        self.assertEqual(got["op"], "update")
        self.assertEqual(got["table"], "CUSTOMER")
        self.assertEqual(got["set"], {"c_balance": -329.0, "c_payment_cnt": 1})
        self.assertEqual(got["where"], "C_W_ID = 1 AND C_D_ID = 2")

    def test_delete_keeps_predicate(self):
        got = self._parse("DELETE FROM NEW_ORDER WHERE NO_W_ID = 1 AND NO_D_ID = 2")
        self.assertEqual((got["op"], got["table"]), ("delete", "NEW_ORDER"))
        self.assertEqual(got["where"], "NO_W_ID = 1 AND NO_D_ID = 2")

    def test_insert_values_are_typed(self):
        got = self._parse(
            "INSERT INTO HISTORY VALUES (24, 1, 1, 1, 1, '2026-01-01 00:00:00', 175.00, 'Payment')"
        )
        self.assertEqual(got["op"], "insert")
        self.assertEqual(got["values"][0], 24)
        self.assertEqual(got["values"][5], "2026-01-01 00:00:00")
        self.assertAlmostEqual(got["values"][6], 175.0)
        self.assertEqual(got["values"][7], "Payment")

    def test_timestamp_prefixed_literal(self):
        got = self._parse("INSERT INTO T VALUES (TIMESTAMP'2026-01-01 00:00:00', 1)")
        self.assertEqual(got["values"][0], "2026-01-01 00:00:00")

    def test_comma_inside_a_string_does_not_split_values(self):
        got = self._parse("INSERT INTO T VALUES ('a,b', 2)")
        self.assertEqual(got["values"], ["a,b", 2])

    def test_unrecognised_statement_is_none_not_a_guess(self):
        for sql in ("SELECT 1", "MERGE INTO T USING S ON (1=1)", "", "UPDATE T SET a = 1"):
            self.assertIsNone(self._parse(sql))

    def test_every_generated_pool_statement_parses(self):
        # The pool this must handle is generated by the benchmark-server; if its
        # shapes change, this fails rather than silently skipping deltas.
        import importlib.util
        from pathlib import Path

        path = (Path(__file__).resolve().parents[2]
                / "benchmark-server" / "services" / "compiler_bench_corpus.py")
        spec = importlib.util.spec_from_file_location("cbc", path)
        module = importlib.util.module_from_spec(spec)
        # dataclasses in the loaded module resolve their annotations through
        # sys.modules, so it has to be registered before exec.
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)

        for dialect in ("duckdb", "spark"):
            for stmt in module.tpcc_delta_pool(3, dialect):
                self.assertIsNotNone(self._parse(stmt), f"unparsed: {stmt}")

    def test_schema_columns_do_not_split_decimal_precision(self):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        adapter = FelderaAdapter.__new__(FelderaAdapter)
        adapter._schema_sql = [
            "CREATE TABLE HISTORY (H_C_ID INTEGER, H_DATE TIMESTAMP, "
            "H_AMOUNT DECIMAL(6,2), H_DATA VARCHAR(24))"
        ]
        self.assertEqual(
            adapter._columns_of("HISTORY"),
            ["h_c_id", "h_date", "h_amount", "h_data"],
        )


class FelderaDecimalSchemaTest(unittest.TestCase):
    """Feldera AVG must be able to represent its internal count constant."""

    def _widen(self, ddl):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        return FelderaAdapter._widen_zero_integer_decimals(ddl)

    def test_adds_one_integer_digit_when_precision_equals_scale(self):
        ddl = "CREATE TABLE T (tax DECIMAL(4,4), ratio decimal ( 12 , 12 ))"
        self.assertEqual(
            self._widen(ddl),
            "CREATE TABLE T (tax DECIMAL(5,4), ratio DECIMAL(13,12))",
        )

    def test_keeps_scale_and_existing_integer_digits_unchanged(self):
        ddl = "CREATE TABLE T (amount DECIMAL(12,2), tax DECIMAL(5,4))"
        self.assertEqual(self._widen(ddl), ddl)

    def test_does_not_exceed_feldera_maximum_precision(self):
        ddl = "CREATE TABLE T (fraction DECIMAL(38,38))"
        self.assertEqual(self._widen(ddl), ddl)


class FelderaIngressCompletionTest(unittest.TestCase):
    """Ingress is asynchronous; dependent reads must wait for its token."""

    class Response:
        def __init__(self, status_code, body):
            self.status_code = status_code
            self._body = body
            self.text = str(body)

        def json(self):
            return self._body

    def test_push_waits_until_completion_before_returning(self):
        from services.compiler_bench.engines_cloud import FelderaAdapter

        adapter = FelderaAdapter()
        adapter._pipeline = "p"
        calls = []
        responses = iter([
            self.Response(200, {"token": "t"}),
            self.Response(202, {"status": "inprogress"}),
            self.Response(200, {"status": "complete"}),
        ])

        def request(method, path, **kwargs):
            calls.append((method, path, kwargs.get("params")))
            return next(responses)

        adapter._request = request
        adapter._push("T", [{"insert": {"id": 1}}], timeout_s=1)

        self.assertEqual(calls[0][0:2], ("POST", "/v0/pipelines/p/ingress/T"))
        self.assertEqual(
            calls[1:],
            [
                ("GET", "/v0/pipelines/p/completion_status", {"token": "t"}),
                ("GET", "/v0/pipelines/p/completion_status", {"token": "t"}),
            ],
        )

    def test_ingress_http_error_is_not_silently_ignored(self):
        from services.compiler_bench.engines import QueryFailed
        from services.compiler_bench.engines_cloud import FelderaAdapter

        adapter = FelderaAdapter.__new__(FelderaAdapter)
        with self.assertRaisesRegex(QueryFailed, "bad record"):
            adapter._await_ingress(
                self.Response(400, "bad record"), timeout_s=1
            )

    def test_apply_deltas_propagates_ingress_errors(self):
        from services.compiler_bench.engines import QueryFailed
        from services.compiler_bench.engines_cloud import FelderaAdapter

        adapter = FelderaAdapter.__new__(FelderaAdapter)
        adapter._deployed = True
        adapter._schema_sql = ["CREATE TABLE T (ID INTEGER)"]
        adapter._push = lambda *args, **kwargs: (_ for _ in ()).throw(
            QueryFailed("ingress failed")
        )
        with self.assertRaisesRegex(QueryFailed, "ingress failed"):
            adapter.apply_deltas(["INSERT INTO T VALUES (1)"], timeout_s=1)


class FelderaDuckDBVerifyTest(unittest.TestCase):
    def test_load_keeps_the_native_reference_and_submitted_sql_separate(self):
        from services.compiler_bench.corpus import load

        with TemporaryDirectory() as directory:
            base = Path(directory) / "feldera"
            for subdir in ("queries", "reference_queries"):
                (base / subdir).mkdir(parents=True)
            (base / "translation.csv").write_text("query_name,status\ncase,translated\n")
            (base / "queries" / "case.sql").write_text("SELECT 1 AS submitted\n")
            (base / "reference_queries" / "case.sql").write_text("SELECT 1 AS native\n")
            (query,) = load("feldera", root=Path(directory)).queries
            self.assertEqual(query.sql, "SELECT 1 AS submitted")
            self.assertEqual(query.source_sql, "SELECT 1 AS native")

    def setUp(self):
        import duckdb
        from services.compiler_bench.engines_cloud import FelderaAdapter

        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "response.parquet"
        self.producer = duckdb.connect()
        self.addCleanup(self.producer.close)
        self.adapter = FelderaAdapter()
        self.adapter._request = self._request
        self.adapter._await_ingress = Mock()
        self.addCleanup(self.adapter.teardown)
        self.reads = []
        self.responses = {
            "a": "SELECT * FROM (VALUES (1), (1), (1), (2)) input(x)",
            "b": "SELECT * FROM (VALUES (1), (1)) input(x)",
        }
        self.adapter.setup(Corpus(
            "feldera", "feldera",
            queries=[
                Query("except", "SELECT missing FROM a", True,
                      source_sql="SELECT x FROM a EXCEPT ALL SELECT x FROM b"),
                Query("intersect", "SELECT missing FROM a", True,
                      source_sql="SELECT x FROM a INTERSECT ALL SELECT x FROM b"),
            ],
            schema_ddl=["CREATE TABLE A (x INTEGER)", "CREATE TABLE B (x INTEGER)"],
        ))

    def _request(self, method, path, *, params=None, stream=False, **kwargs):
        from requests import Response

        response = Response()
        response.status_code = 200
        if method != "GET":
            return response
        self.assertTrue(path.endswith("/query"))
        self.assertTrue(stream)
        self.assertEqual(params["format"], "parquet")
        # The remote API sees only SELECT * scans. The query definition runs in DuckDB.
        prefix = "SELECT * FROM "
        self.assertTrue(params["sql"].startswith(prefix))
        table = params["sql"][len(prefix):].strip()
        self.assertIn(table, self.responses)
        self.reads.append(table)
        self.producer.sql(self.responses[table]).write_parquet(str(self.path))
        response.raw = io.BytesIO(self.path.read_bytes())
        response._content_consumed = False
        return response

    def test_set_operations_preserve_right_hand_multiplicity(self):
        self.responses["cb_mv_1"] = "SELECT * FROM (VALUES (2), (1)) result(renamed)"
        self.responses["cb_mv_2"] = "SELECT * FROM (VALUES (1), (1)) result(renamed)"
        self.assertTrue(self.adapter.verify("cb_mv_1", "SELECT missing FROM a", timeout_s=10))
        self.assertTrue(self.adapter.verify("cb_mv_2", "SELECT missing FROM a", timeout_s=10))
        self.assertEqual(self.reads, ["a", "b", "cb_mv_1", "cb_mv_2"])

        self.responses["cb_mv_1"] = "SELECT 2 AS renamed"
        self.responses["cb_mv_2"] = "SELECT * FROM (VALUES (1), (1), (1)) result(renamed)"
        self.assertFalse(self.adapter.verify("cb_mv_1", "SELECT missing FROM a", timeout_s=10))
        self.assertEqual(self.adapter.verification_error(), "DuckDB reference bag difference count is 1")
        self.assertFalse(self.adapter.verify("cb_mv_2", "SELECT missing FROM a", timeout_s=10))
        self.assertEqual(self.adapter.verification_error(), "DuckDB reference bag difference count is 1")

    def test_fresh_input_snapshot_after_ingress(self):
        self.responses["cb_mv_1"] = "SELECT * FROM (VALUES (1), (2)) result(x)"
        self.assertTrue(self.adapter.verify("cb_mv_1", "", timeout_s=10))
        self.responses["b"] = "SELECT 1 AS x"
        self.adapter._push("B", [{"delete": {"x": 1}}], timeout_s=10)
        self.responses["cb_mv_1"] = "SELECT * FROM (VALUES (1), (1), (2)) result(x)"
        self.assertTrue(self.adapter.verify("cb_mv_1", "", timeout_s=10))
        self.assertEqual(self.reads, ["a", "b", "cb_mv_1", "b", "cb_mv_1"])

    def test_values_nulls_and_empty_bags(self):
        self.responses["v"] = "SELECT * FROM (VALUES (NULL), (1)) result(x)"
        self.assertTrue(self.adapter.verify("v", "SELECT * FROM (VALUES (1), (NULL)) expected(y)", timeout_s=10))
        self.assertFalse(self.adapter.verify("v", "SELECT * FROM (VALUES (2), (NULL)) expected(y)", timeout_s=10))
        self.responses["v"] = "SELECT 1 AS x WHERE FALSE"
        self.assertTrue(self.adapter.verify("v", "SELECT 2 AS y WHERE FALSE", timeout_s=10))
        self.assertFalse(self.adapter.verify("v", "SELECT 2 AS y", timeout_s=10))

    def test_float_tolerance_preserves_exact_decimal_comparisons(self):
        self.responses["v"] = "SELECT 1.00000000001::DOUBLE AS x, 1.00000000001::DECIMAL(14,11) AS y"
        self.assertTrue(self.adapter.verify("v", "SELECT 1.00000000002::DOUBLE, 1.00000000001", timeout_s=10))
        self.assertFalse(self.adapter.verify("v", "SELECT 1.001::DOUBLE, 1.00000000001", timeout_s=10))
        self.assertFalse(self.adapter.verify("v", "SELECT 1.00000000002::DOUBLE, 1.00000000002", timeout_s=10))

    def test_unsupported_reference_query_has_no_correctness_verdict(self):
        with self.assertRaises(VerificationUnsupported):
            self.adapter.verify("v", "SELECT function_only_in_other_engine(x) FROM a", timeout_s=10)
        self.assertEqual(self.reads, ["a", "b"])


class PairedCompilerBenchTest(unittest.TestCase):
    def test_both_views_see_one_shared_batch_and_separate_verdicts(self):
        class Adapter(EngineAdapter):
            def __init__(self):
                self.events = []

            def setup(self, corpus):
                pass

            def run_base_query(self, sql, *, timeout_s):
                pass

            def create_mv(self, mv_name, sql, *, timeout_s):
                self.events.append(("create", mv_name))

            def classify(self, mv_name, sql, *, timeout_s):
                return INCREMENTAL

            def apply_deltas(self, statements, *, timeout_s):
                self.events.append(("deltas", list(statements)))

            def refresh(self, mv_name, sql, *, timeout_s):
                self.events.append(("refresh", mv_name))

            def observed_classification(self, mv_name, *, timeout_s):
                return FULL if mv_name.endswith("2") else INCREMENTAL

            def verify(self, mv_name, sql, *, timeout_s):
                self.events.append(("verify", mv_name))
                return True

        adapter = Adapter()
        corpus = Corpus(
            dialect="spark",
            engine="spark-openivm",
            queries=[
                Query(variant, "SELECT id FROM t", True,
                      pair_id="stress_001", pair_variant=variant, query_family="aggregate")
                for variant in ["challenge", "control"]
            ],
            deltas=["DELETE FROM t WHERE id = 1", "INSERT INTO t VALUES (2)"],
            meta={"query_suite": "pairs"},
        )
        runner = CompilerBenchRunner(adapter, corpus, delta_batch_size=2)
        runner.run()
        self.assertEqual(adapter.events, [
            ("create", "cb_mv_1"),
            ("create", "cb_mv_2"),
            ("deltas", corpus.deltas),
            ("refresh", "cb_mv_1"),
            ("verify", "cb_mv_1"),
            ("refresh", "cb_mv_2"),
            ("verify", "cb_mv_2"),
        ])
        self.assertEqual([r.observed_refresh for r in runner.results], [INCREMENTAL, FULL])
        self.assertEqual([r.planner_classification for r in runner.results], [INCREMENTAL, INCREMENTAL])
        self.assertEqual([r.is_correct for r in runner.results], [True, True])
