"""Cloud/managed engine adapters: databricks-enzyme, feldera, fabric.

Split from engines.py because these need live credentials to exercise, so they
are validated by a CI run rather than on a dev box.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Timer
from typing import List, Optional, Sequence

from services.compiler_bench.corpus import Corpus
from sql_catalog import load_sql
from services.compiler_bench.engines import (
    FULL,
    INCREMENTAL,
    UNKNOWN,
    EngineAdapter,
    EngineCrashed,
    EngineTimeout,
    QueryFailed,
    VerificationUnsupported,
    _is_fatal,
    _tpcc_data_dir,
    _tpcc_table_names,
    _verify_probe,
)

logger = logging.getLogger(__name__)


def _sql(engine: str, template: str, **params) -> str:
    return load_sql(engine, "inline", f"compiler_bench/engines_cloud/{template}", **params)


def _shared_sql(engine: str, template: str, **params) -> str:
    return load_sql(engine, "inline", f"compiler_bench/engines/{template}", **params)

_NOT_INCREMENTALIZABLE = "MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE"


class DatabricksEnzymeAdapter(EngineAdapter):
    """Run strict eligibility probes and collect observed AUTO refresh outcomes."""

    name = "databricks-enzyme"
    source_sql_engine = "databricks-enzyme"

    def __init__(self) -> None:
        from services import databricks_enzyme_sources as src

        self._src = src
        self._schema = f"{src.data_schema()}_compiler_bench"
        self._corpus: Optional[Corpus] = None

    def _fq(self, name: str) -> str:
        return f"`{self._src.CATALOG}`.`{self._schema}`.`{name}`"

    def _execute(self, sql: str, *, timeout_s: float):
        # The module-level connection, NOT execute_isolated: the corpus queries
        # are unqualified and rely on the `USE CATALOG` / `USE SCHEMA` issued in
        # setup(), and an isolated connection per statement drops that session
        # state — every query then fails with TABLE_OR_VIEW_NOT_FOUND. Safe here
        # because compiler-bench runs with storage metrics off and no concurrent
        # dbt run, which is what execute_isolated exists to avoid colliding with.
        #
        # That connection has no per-statement timeout, so the query budget is
        # enforced here. A timed-out statement keeps running server-side; the
        # session is reset so the next query does not inherit its state.
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(self._src._execute, sql)
                try:
                    return future.result(timeout=max(5.0, timeout_s))
                except FuturesTimeout:
                    self._reset_connection()
                    raise EngineTimeout(
                        f"{self.name}: statement exceeded {timeout_s:.0f}s"
                    )
        except (EngineTimeout, EngineCrashed):
            raise
        except Exception as exc:
            message = str(exc)
            if isinstance(exc, TimeoutError) or "timeout" in message.lower():
                raise EngineTimeout(f"{self.name}: {message[:600]}") from exc
            if _is_fatal(message):
                raise EngineCrashed(f"{self.name}: {message[:800]}") from exc
            raise QueryFailed(f"{self.name}: {message[:800]}") from exc

    def _reset_connection(self) -> None:
        """Drop the shared connection so the next statement gets a fresh one.

        Also re-issues the session default, which does not survive the drop.
        """
        try:
            self._src._drop_connection()
        except Exception:
            logger.debug("[%s] dropping connection failed", self.name, exc_info=True)
        try:
            self._src._execute(_sql(self.source_sql_engine, "databricks_use_schema", catalog=self._src.CATALOG, schema=self._schema))
        except Exception:
            logger.warning("[%s] could not restore session schema", self.name, exc_info=True)

    def _upload_tpcc_data(self, corpus: Corpus) -> str:
        """Copy the TPC-C Parquet into a UC volume and return the volume path.

        Databricks Serverless SQL has no access to the benchmark host's
        filesystem, so reading `parquet.'<local path>'` fails with
        FAILED_TO_CREATE_PLAN_FOR_DIRECT_QUERY. The data has to live in a volume
        the warehouse can read. Reuses the same shared cache volume (and its
        size-aware sync) that init_sources uses for the TPC-DI sources, so a
        repeat run at the same scale re-uploads nothing.
        """
        from pathlib import Path

        local = Path(_tpcc_data_dir(corpus))
        if not local.is_dir():
            raise EngineCrashed(
                f"{self.name}: TPC-C Parquet not found at {local} — corpus prep "
                "must generate it before the engine runs"
            )
        scale_factor = corpus.meta.get("scale_factor", 3)
        remote = f"{self._src._cache_volume_root()}/compiler-bench/sf{scale_factor}"
        try:
            ws = self._src._workspace_client()
            self._src._ensure_cache_schema(ws)
            uploaded, skipped = self._src._sync_dir(ws, local, remote)
        except Exception as exc:
            raise EngineCrashed(
                f"{self.name}: uploading TPC-C data to {remote} failed: {exc}"
            ) from exc
        logger.info(
            "[%s] TPC-C data in volume %s (%d uploaded, %d already current)",
            self.name, remote, uploaded, skipped,
        )
        return remote

    def setup(self, corpus: Corpus) -> None:
        self._corpus = corpus
        self._execute(
            _sql(self.source_sql_engine, "databricks_create_schema", catalog=self._src.CATALOG, schema=self._schema),
            timeout_s=120,
        )
        self._execute(_sql(self.source_sql_engine, "databricks_use_schema", catalog=self._src.CATALOG, schema=self._schema), timeout_s=60)
        data_dir = self._upload_tpcc_data(corpus)
        for stmt in corpus.schema_ddl:
            table = _tpcc_table_names([stmt])[0]
            self._execute(_shared_sql(self.name, "spark_drop_table", table=self._fq(table)), timeout_s=300)
            # Row tracking is what makes Enzyme able to maintain a view
            # incrementally over this table at all.
            prefix = _sql(self.source_sql_engine, "databricks_create_table_prefix", table=table)
            qualified = _sql(self.source_sql_engine, "databricks_create_table_prefix", table=self._fq(table))
            statement = stmt.replace(prefix, qualified, 1)
            properties = _sql(self.source_sql_engine, "databricks_delta_properties")
            self._execute(f"{statement} {properties}", timeout_s=600)
            self._execute(
_sql(self.source_sql_engine, "databricks_insert_parquet", table=self._fq(table), path=f"{data_dir}/{table}.parquet"),
                timeout_s=1800,
            )

    def teardown(self) -> None:
        try:
            self._execute(
_sql(self.source_sql_engine, "databricks_drop_schema", catalog=self._src.CATALOG, schema=self._schema),
                timeout_s=600,
            )
        except Exception:
            logger.warning("[%s] schema cleanup failed", self.name, exc_info=True)

    def run_base_query(self, sql: str, *, timeout_s: float) -> None:
        self._execute(_shared_sql(self.name, "run_base_query", sql=sql), timeout_s=timeout_s)

    def classify(self, mv_name: str, sql: str, *, timeout_s: float) -> str:
        from services.databricks_enzyme_plan import classify_incrementalization_plan

        self._planner_output = ""
        probe = self._fq(f"{mv_name}_explain")
        try:
            frame = self._execute(
_sql(self.name, "databricks_explain_mv", probe=probe, sql=sql),
                timeout_s=timeout_s,
            )
        except QueryFailed as exc:
            self._planner_output = str(exc)
            if _NOT_INCREMENTALIZABLE in str(exc):
                return FULL
            raise
        plan = "" if frame is None or frame.empty else "\n".join(
            str(value) for value in frame.iloc[:, 0].tolist()
        ).rstrip()
        self._planner_output = plan
        classification, error = classify_incrementalization_plan(plan)
        if classification == UNKNOWN:
            raise QueryFailed(f"{self.name}: {error}")
        return classification

    def planner_output(self) -> str:
        return getattr(self, "_planner_output", "")

    def create_mv(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        self._execute(
            _sql(self.name, "databricks_create_mv", mv_name=self._fq(mv_name), sql=sql), timeout_s=timeout_s
        )

    def apply_deltas(self, statements: Sequence[str], *, timeout_s: float) -> None:
        for stmt in statements:
            try:
                self._execute(stmt, timeout_s=timeout_s)
            except QueryFailed:
                continue

    def refresh(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        self._refresh_started_ms = time.time_ns() // 1_000_000
        self._execute(
            _sql(self.name, "databricks_refresh_mv", mv_name=self._fq(mv_name)), timeout_s=timeout_s
        )

    def observed_classification(self, mv_name: str, *, timeout_s: float) -> str:
        self._refresh_plan = []
        if not self._corpus or self._corpus.meta.get("query_suite") != "pairs":
            return UNKNOWN
        frame = self._execute(
            _sql(self.name, "databricks_refresh_plan", mv_name=self._fq(mv_name),
                 started_ms=self._refresh_started_ms), timeout_s=timeout_s,
        )
        if frame is None or frame.empty:
            return UNKNOWN
        message, details = frame.iloc[0, :2]
        self._refresh_plan = [{"message": message, "details": details}]
        chosen = re.search(r"executed as ([A-Z_]+)", str(message))
        if not chosen:
            return UNKNOWN
        technique = chosen[1]
        if technique in ("FULL_RECOMPUTE", "COMPLETE_RECOMPUTE"):
            return FULL
        if technique in (
            "ROW_BASED", "PARTITION_OVERWRITE", "WINDOW_FUNCTION",
            "APPEND_ONLY", "GROUP_AGGREGATE", "GENERIC_AGGREGATE",
        ):
            return INCREMENTAL
        return UNKNOWN

    def maintenance_statements(self) -> Sequence[dict]:
        return getattr(self, "_refresh_plan", ())

    def verify(self, mv_name: str, sql: str, *, timeout_s: float) -> bool:
        frame = self._execute(
            _verify_probe(self._fq(mv_name), sql, engine=self.name), timeout_s=timeout_s
        )
        if frame is None or frame.empty:
            raise QueryFailed(f"{self.name}: verification produced no comparable result")
        return int(frame.iloc[0, 0]) == 0

    def drop_mv(self, mv_name: str) -> None:
        for stmt in (
            _sql(self.name, "databricks_drop_mv", mv_name=self._fq(mv_name)),
            _sql(self.name, "databricks_drop_mv", mv_name=self._fq(f"{mv_name}_explain")),
        ):
            try:
                self._execute(stmt, timeout_s=300)
            except Exception:
                pass


class FelderaAdapter(EngineAdapter):
    """Feldera (DBSP), run as ONE batched pipeline.

    Feldera has no per-view DDL: a pipeline is a single program, and deploying it
    compiles Rust — minutes. One program per query is therefore intractable at
    corpus scale, which is why this batches every view into one program, pays the
    compile once, ingests the data once, and then verifies each view.

    Consequences of batching, and how they are handled:
      * One view that fails to compile fails the WHOLE program. So each view is
        first probed alone through the SQL-compilation stage (seconds, no Rust)
        and only the accepted ones go into the batch. A view rejected there is
        reported as mv_creation_failed with its compiler message, which is the
        same verdict a per-view run would give.
      * Classification stays constant: DBSP maintains everything it accepts
        incrementally, with no full-recompute mode to fall back to.
      * Refresh is not a per-view operation — the pipeline maintains continuously
        — so `refresh` waits for the pipeline to quiesce after the deltas.
    """

    name = "feldera"
    supports_verify = True

    _COMPILE_POLL_S = 5.0
    _SQL_PROBE_PIPELINE = "compiler_bench_probe"
    _BATCH_COMPILE_MIN_S = 1800.0
    _BATCH_COMPILE_PER_VIEW_S = 3.0

    @classmethod
    def _batch_compile_timeout(cls, requested_s: float, view_count: int) -> float:
        return max(
            requested_s,
            cls._BATCH_COMPILE_MIN_S,
            view_count * cls._BATCH_COMPILE_PER_VIEW_S,
        )

    def __init__(self) -> None:
        self._base_url = os.environ.get("FELDERA_URL", "http://pipeline-manager:8080")
        self._pipeline = os.environ.get("COMPILER_BENCH_FELDERA_PIPELINE", "compiler_bench")
        self._corpus: Optional[Corpus] = None
        self._schema_sql: List[str] = []
        #: views that survived the per-view SQL probe and are in the batch program
        self._ingest_crashes = {}
        self._accepted: dict = {}
        self._rejected: dict = {}
        self._reference_resources = ExitStack()
        self._reference = None
        self._dirty_sources: set[str] = set()
        self._source_queries: dict[str, str] = {}
        self._last_verification_error = ""
        self._deployed = False

    # ----- HTTP -----

    def _request(self, method: str, path: str, *, json_body=None, data=None,
                 params=None, timeout_s: float = 60.0, stream: bool = False):
        import requests

        url = f"{self._base_url.rstrip('/')}{path}"
        try:
            response = requests.request(
                method, url, json=json_body, data=data, params=params,
                timeout=max(5.0, timeout_s), stream=stream,
            )
        except requests.RequestException as exc:
            raise EngineCrashed(f"{self.name}: pipeline-manager unreachable: {exc}") from exc
        if response.status_code >= 500:
            raise EngineCrashed(
                f"{self.name}: pipeline-manager {response.status_code}: {response.text[:400]}"
            )
        return response

    @staticmethod
    def _program_status(body: dict) -> str:
        status = (body or {}).get("program_status")
        if isinstance(status, str):
            return status
        if isinstance(status, dict) and status:
            return next(iter(status))
        return ""

    def _await_program(self, pipeline: str, *, until: Sequence[str], timeout_s: float) -> dict:
        """Poll until program_status hits one of `until`, or an error status."""
        deadline = time.monotonic() + timeout_s
        while True:
            if time.monotonic() > deadline:
                raise EngineTimeout(
                    f"{self.name}: compilation exceeded {timeout_s:.0f}s"
                )
            body = self._request("GET", f"/v0/pipelines/{pipeline}", timeout_s=30).json()
            status = self._program_status(body)
            if status in ("SqlError", "RustError", "SystemError"):
                raise QueryFailed(
                    f"{self.name}: {str(body.get('program_error') or status)[:800]}"
                )
            if status in until:
                return body
            time.sleep(self._COMPILE_POLL_S)

    def _await_deployment(self, *, timeout_s: float) -> None:
        """Poll deployment_status until the pipeline can accept data."""
        deadline = time.monotonic() + timeout_s
        last = ""
        while True:
            if time.monotonic() > deadline:
                raise EngineTimeout(
                    f"{self.name}: pipeline not deployed within {timeout_s:.0f}s "
                    f"(last deployment_status={last!r})"
                )
            body = self._request(
                "GET", f"/v0/pipelines/{self._pipeline}", timeout_s=30
            ).json()
            status = body.get("deployment_status")
            last = status if isinstance(status, str) else str(status)
            if last in ("Running", "Provisioned", "Initializing", "Paused"):
                if last in ("Running", "Paused"):
                    return
            if last in ("Failed", "Stopping"):
                raise EngineCrashed(
                    f"{self.name}: pipeline deployment {last}: "
                    f"{str(body.get('deployment_error'))[:600]}"
                )
            time.sleep(self._COMPILE_POLL_S)

    # ----- program assembly -----

    def _program(self, views: Sequence[tuple]) -> str:
        """Table DDL plus one MATERIALIZED VIEW per (name, sql).

        MATERIALIZED so the ad-hoc query endpoint can read them back for
        verification; a plain VIEW in Feldera is not queryable after the fact.
        """
        # Input tables must be materialized too, not just the views: the verify
        # probe re-runs the base query through the ad-hoc endpoint, which refuses
        # to "SELECT from a non-materialized source".
        parts = [
            _sql(self.name, "feldera_materialized_table", stmt=stmt.rstrip(";"))
            for stmt in self._schema_sql
        ]
        for name, sql in views:
            parts.append(_sql(self.name, "feldera_create_view", view_name=name, sql=sql))
        return "\n".join(parts)

    # ----- phases -----

    _DECIMAL_TYPE = re.compile(
        r"\bDECIMAL\s*\(\s*(?P<precision>\d+)\s*,\s*(?P<scale>\d+)\s*\)",
        re.IGNORECASE,
    )

    @classmethod
    def _widen_zero_integer_decimals(cls, ddl: str) -> str:
        """Give ``DECIMAL(p,p)`` one integer digit without changing its scale.

        Feldera's AVG code generation derives a decimal representation for the
        aggregate count.  With a zero-integer-digit input such as DECIMAL(4,4),
        it generates a DECIMAL(12,12) constant and panics while constructing
        the value 1.  DECIMAL(p+1,p) represents every original value exactly,
        but leaves room for that count constant.  Keep DECIMAL(38,38) unchanged
        because Feldera's maximum precision cannot be widened.
        """
        def widen(match: re.Match) -> str:
            precision = int(match.group("precision"))
            scale = int(match.group("scale"))
            if precision != scale or precision >= 38:
                return match.group(0)
            return f"DECIMAL({precision + 1},{scale})"

        return cls._DECIMAL_TYPE.sub(widen, ddl)

    def setup(self, corpus: Corpus) -> None:
        self._corpus = corpus
        self._schema_sql = [
            self._widen_zero_integer_decimals(stmt.rstrip(";"))
            for stmt in corpus.schema_ddl
        ]
        self._dirty_sources = {table.casefold() for table in _tpcc_table_names(corpus.schema_ddl)}
        self._source_queries = {
            f"cb_mv_{index}": query.source_sql
            for index, query in enumerate(corpus.queries, start=1) if query.source_sql
        }
        # Clear any pipeline left by an earlier run so its program cannot be
        # mistaken for this one's.
        for pipeline in (self._pipeline, self._SQL_PROBE_PIPELINE):
            try:
                self._request("DELETE", f"/v0/pipelines/{pipeline}", timeout_s=60)
            except Exception:
                logger.debug("[%s] no pipeline %s to clear", self.name, pipeline)

    #: Views per probe program. Chunking is what makes the pre-filter scale: a
    #: per-view probe costs one full SQL compilation (~5s measured), so 2186
    #: queries would be ~3h serial. A chunk that compiles accepts every view in
    #: it from one round trip; only failing chunks are split.
    _PROBE_CHUNK = 50

    def _chunk_compiles(self, views: Sequence[tuple], *, timeout_s: float) -> Optional[str]:
        """None if every view in `views` compiles, else the compiler's message."""
        try:
            self._request(
                "PUT",
                f"/v0/pipelines/{self._SQL_PROBE_PIPELINE}",
                json_body={
                    "name": self._SQL_PROBE_PIPELINE,
                    "program_code": self._program(list(views)),
                },
                timeout_s=timeout_s,
            )
            self._await_program(
                self._SQL_PROBE_PIPELINE,
                until=("SqlCompiled", "CompilingRust", "Success"),
                timeout_s=timeout_s,
            )
            return None
        except (QueryFailed, EngineTimeout) as exc:
            return str(exc)

    def _partition(self, views: Sequence[tuple], *, timeout_s: float) -> None:
        """Accept/reject each view, splitting only what fails to compile.

        Bisecting costs ~log2(chunk) extra compiles per bad view, which beats a
        per-view probe whenever most views compile — the measured rejection rate
        is a few percent.
        """
        if not views:
            return
        error = self._chunk_compiles(views, timeout_s=timeout_s)
        if error is None:
            for name, sql in views:
                self._accepted[name] = sql
            return
        if len(views) == 1:
            self._rejected[views[0][0]] = error
            return
        middle = len(views) // 2
        self._partition(views[:middle], timeout_s=timeout_s)
        self._partition(views[middle:], timeout_s=timeout_s)

    def build_batch(self, queries: Sequence[tuple], *, timeout_s: float) -> None:
        """Pre-filter by chunked probing, then deploy ONE program.

        Called by the runner before the per-query loop; see runner.py.
        """
        probe_budget = min(timeout_s, 600)
        for start in range(0, len(queries), self._PROBE_CHUNK):
            self._partition(
                list(queries[start : start + self._PROBE_CHUNK]), timeout_s=probe_budget
            )
        logger.info(
            "[%s] batch: %d views accepted, %d rejected by the SQL compiler",
            self.name, len(self._accepted), len(self._rejected),
        )
        self._ingest_crashes = {}
        while self._accepted:
            views = list(self._accepted.items())
            if self._load_views(views, timeout_s):
                self._deployed = True
                return
            if len(views) == len(self._accepted):
                raise EngineCrashed("Feldera panic only reproduced with combined views")

    def _load_views(self, views, timeout_s):
        """Isolate initial DBSP panics, then rebuild survivors on fresh inputs."""
        logger.info("[feldera] loading %d views starting at %s", len(views), views[0][0])
        try:
            self._deploy_views(views, timeout_s)
            return True
        except EngineCrashed as exc:
            if "panicked" not in str(exc) or "DBSP" not in str(exc):
                raise
            self._discard_program()
            if len(views) == 1:
                name = views[0][0]
                logger.warning("[feldera] isolated %s: %s", name, exc)
                self._ingest_crashes[name] = str(exc)
                del self._accepted[name]
            else:
                mid = len(views) // 2
                for part in (views[:mid], views[mid:]):
                    if self._load_views(part, timeout_s):
                        self._discard_program()
            return False

    def _discard_program(self):
        """Discard the current trial before probing the next subset of views."""
        path = f"/v0/pipelines/{self._pipeline}"

        def status():
            response = self._request("GET", path, timeout_s=30)
            response.raise_for_status()
            return response.json()

        def wait_for(field, target):
            deadline = time.monotonic() + 120
            while True:
                state = status()
                if state[field] == target:
                    return state
                if time.monotonic() >= deadline:
                    raise EngineTimeout(f"Feldera recovery timed out waiting for {field}={target}")
                time.sleep(self._COMPILE_POLL_S)

        # Feldera stops compute and clears storage independently. Both
        # operations are asynchronous, and DELETE requires both to finish.
        state = status()
        if state["deployment_status"] != "Stopped":
            if state["deployment_status"] != "Stopping":
                self._request("POST", path + "/stop", params={"force": "true"}, timeout_s=60).raise_for_status()
            state = wait_for("deployment_status", "Stopped")
        if state["storage_status"] != "Cleared":
            if state["storage_status"] == "InUse":
                self._request("POST", path + "/clear", timeout_s=60).raise_for_status()
            wait_for("storage_status", "Cleared")
        self._request("DELETE", path, timeout_s=60).raise_for_status()

    def _deploy_views(self, views, timeout_s):
        self._request(
            "PUT",
            f"/v0/pipelines/{self._pipeline}",
            json_body={
                "name": self._pipeline,
                "program_code": self._program(views),
            },
            timeout_s=timeout_s,
        ).raise_for_status()
        # Its generated program grows with the number of views.  The old fixed
        # 30-minute ceiling was enough for 500 views (~10 minutes) but could
        # abort a healthy full-corpus compile.  Scale the allowance while
        # retaining the same 30-minute floor for smaller validation runs.
        compile_timeout_s = max(
            self._batch_compile_timeout(timeout_s, len(views)),
            float(os.environ.get("FELDERA_COMPILER_BENCH_RUST_TIMEOUT_S", "0")),
        )
        self._await_program(self._pipeline, until=("Success",), timeout_s=compile_timeout_s)
        self._request("POST", f"/v0/pipelines/{self._pipeline}/start", timeout_s=300).raise_for_status()
        # Feldera tracks compilation and deployment separately: program_status
        # reaching Success only means the binary is built. Ingesting before
        # deployment_status leaves Stopped/Provisioning fails with
        # "PipelineInteractionNotDeployed".
        self._await_deployment(timeout_s=900)
        self._ingest(timeout_s=1800)

    def _ingest(self, *, timeout_s: float) -> None:
        """Push the TPC-C CSV into each input table over HTTP."""
        data_dir = Path(_tpcc_data_dir(self._corpus))
        for table in _tpcc_table_names(self._corpus.schema_ddl):
            csv_path = data_dir / f"{table}.csv"
            if not csv_path.exists():
                raise EngineCrashed(
                    f"{self.name}: {csv_path} missing — corpus prep must emit CSV "
                    "for Feldera ingestion"
                )
            response = self._request(
                "POST",
                f"/v0/pipelines/{self._pipeline}/ingress/{table}",
                params={"format": "csv"},
                data=csv_path.read_bytes(),
                timeout_s=timeout_s,
            )
            self._await_ingress(response, timeout_s=timeout_s)

    def run_base_query(self, sql: str, *, timeout_s: float) -> None:
        # Acceptance is decided by the SQL probe in build_batch, so there is no
        # separate base-query phase to run.
        return None

    def create_mv(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        if mv_name in self._ingest_crashes:
            raise EngineCrashed(self._ingest_crashes[mv_name])
        if mv_name in self._rejected:
            raise QueryFailed(self._rejected[mv_name])
        if mv_name not in self._accepted:
            raise QueryFailed(f"{self.name}: {mv_name} was not part of the batch program")
        if not self._deployed:
            raise EngineCrashed(f"{self.name}: batch program was never deployed")

    def classify(self, mv_name: str, sql: str, *, timeout_s: float) -> str:
        # Constant by construction: DBSP has no full-recompute mode.
        return INCREMENTAL

    def observed_classification(self, mv_name: str, *, timeout_s: float) -> str:
        return INCREMENTAL

    # The delta pool is SQL DML aimed at engines with an UPDATE statement.
    # Feldera takes changes as insert/delete records on its ingress endpoint, so
    # each statement is translated into that form. Shapes come from
    # compiler_bench_corpus.tpcc_delta_pool, which generates exactly these three.
    _RE_UPDATE = re.compile(
        r"^UPDATE\s+(?P<table>\w+)\s+SET\s+(?P<sets>.+?)\s+WHERE\s+(?P<where>.+)$",
        re.IGNORECASE | re.DOTALL,
    )
    _RE_DELETE = re.compile(
        r"^DELETE\s+FROM\s+(?P<table>\w+)\s+WHERE\s+(?P<where>.+)$",
        re.IGNORECASE | re.DOTALL,
    )
    _RE_INSERT = re.compile(
        r"^INSERT\s+INTO\s+(?P<table>\w+)\s+VALUES\s*\((?P<values>.+)\)\s*$",
        re.IGNORECASE | re.DOTALL,
    )

    @staticmethod
    def _split_top_level(text: str, sep: str) -> List[str]:
        """Split on `sep` outside quotes, so values containing it stay intact."""
        parts, buf, quote, depth = [], [], None, 0
        for ch in text:
            if quote:
                buf.append(ch)
                if ch == quote:
                    quote = None
                continue
            if ch in "'\"":
                quote = ch
                buf.append(ch)
                continue
            if ch == "(":
                depth += 1
            elif ch == ")" and depth:
                depth -= 1
            if ch == sep and depth == 0:
                parts.append("".join(buf))
                buf = []
                continue
            buf.append(ch)
        parts.append("".join(buf))
        return [p.strip() for p in parts if p.strip()]

    @staticmethod
    def _literal(text: str):
        """SQL literal -> Python value, for JSON ingress records."""
        text = text.strip()
        if text.upper() == "NULL":
            return None
        if len(text) >= 2 and text[0] == "'" and text[-1] == "'":
            return text[1:-1].replace("''", "'")
        if text.upper().startswith("TIMESTAMP'") and text.endswith("'"):
            return text[len("TIMESTAMP'"):-1]
        try:
            return int(text)
        except ValueError:
            pass
        try:
            return float(text)
        except ValueError:
            return text

    @classmethod
    def parse_delta(cls, statement: str) -> Optional[dict]:
        """Break one DML statement into the parts an ingress translation needs.

        Returns None for anything unrecognised, so an unexpected shape is
        skipped rather than silently applied as something else.
        """
        stmt = statement.strip().rstrip(";")
        match = cls._RE_UPDATE.match(stmt)
        if match:
            assignments = {}
            for item in cls._split_top_level(match.group("sets"), ","):
                if "=" not in item:
                    return None
                column, _, value = item.partition("=")
                assignments[column.strip().lower()] = cls._literal(value)
            return {"op": "update", "table": match.group("table"),
                    "set": assignments, "where": match.group("where").strip()}
        match = cls._RE_DELETE.match(stmt)
        if match:
            return {"op": "delete", "table": match.group("table"),
                    "where": match.group("where").strip()}
        match = cls._RE_INSERT.match(stmt)
        if match:
            values = [cls._literal(v) for v in cls._split_top_level(match.group("values"), ",")]
            return {"op": "insert", "table": match.group("table"), "values": values}
        return None

    def _columns_of(self, table: str) -> List[str]:
        for stmt in self._schema_sql:
            match = re.match(r"CREATE TABLE\s+(\w+)\s*\((.*)\)\s*$", stmt.strip(),
                             re.IGNORECASE | re.DOTALL)
            if match and match.group(1).lower() == table.lower():
                return [c.split()[0].lower()
                        for c in self._split_top_level(match.group(2), ",")]
        return []

    def _select_rows(self, table: str, where: str, *, timeout_s: float) -> List[dict]:
        response = self._request(
            "GET",
            f"/v0/pipelines/{self._pipeline}/query",
            params={"sql": _sql(self.name, "feldera_select_rows", table=table, where=where), "format": "json"},
            timeout_s=timeout_s,
        )
        if response.status_code >= 400:
            raise QueryFailed(f"{self.name}: {response.text[:400]}")
        return [r for r in self._ndjson_rows(response.text) if isinstance(r, dict)]

    def _push(self, table: str, records: Sequence[dict], *, timeout_s: float) -> None:
        if not records:
            return
        # Invalidate before making the request. A failed completion check may
        # still leave the input table changed.
        self._dirty_sources.add(table.casefold())
        body = "\n".join(json.dumps(r) for r in records)
        response = self._request(
            "POST",
            f"/v0/pipelines/{self._pipeline}/ingress/{table}",
            params={"format": "json", "update_format": "insert_delete"},
            data=body.encode(),
            timeout_s=timeout_s,
        )
        self._await_ingress(response, timeout_s=timeout_s)

    def _await_ingress(self, response, *, timeout_s: float) -> None:
        """Wait until Feldera has processed one asynchronous ingress request."""
        if response.status_code >= 400:
            raise QueryFailed(f"{self.name}: ingress failed: {response.text[:400]}")
        try:
            token = response.json().get("token")
        except (TypeError, ValueError):
            token = None
        if not token:
            raise QueryFailed(f"{self.name}: ingress returned no completion token")

        deadline = time.monotonic() + timeout_s
        while True:
            status = self._request(
                "GET",
                f"/v0/pipelines/{self._pipeline}/completion_status",
                params={"token": token},
                timeout_s=min(30.0, timeout_s),
            )
            if status.status_code >= 400:
                raise QueryFailed(
                    f"{self.name}: ingress completion failed: {status.text[:400]}"
                )
            try:
                state = str(status.json().get("status", "")).lower()
            except (TypeError, ValueError):
                state = ""
            if state == "complete":
                return
            if state != "inprogress":
                raise QueryFailed(
                    f"{self.name}: invalid ingress completion response: {status.text[:400]}"
                )
            if time.monotonic() >= deadline:
                raise EngineTimeout(
                    f"{self.name}: ingress was not processed within {timeout_s:.0f}s"
                )
            time.sleep(0.1)

    def apply_deltas(self, statements: Sequence[str], *, timeout_s: float) -> None:
        """Apply the delta batch as ingress records.

        An UPDATE becomes delete-old + insert-new, which needs the current rows —
        read back from the input tables, which are materialized. Reading them
        from Feldera itself (rather than replaying the DML elsewhere) keeps the
        change set consistent with what this pipeline actually holds.
        """
        if not self._deployed:
            return
        for statement in statements:
            parsed = self.parse_delta(statement)
            if not parsed:
                logger.debug("[%s] skipping unrecognised delta: %s", self.name, statement[:120])
                continue
            table = parsed["table"]
            if parsed["op"] == "insert":
                columns = self._columns_of(table)
                values = parsed["values"]
                if len(columns) != len(values):
                    raise QueryFailed(
                        f"{self.name}: {table} INSERT has {len(values)} values "
                        f"for {len(columns)} columns"
                    )
                self._push(table, [{"insert": dict(zip(columns, values))}],
                           timeout_s=timeout_s)
                continue
            try:
                rows = self._select_rows(table, parsed["where"], timeout_s=timeout_s)
            except QueryFailed:
                # As in the C++ benchmark, a delta that does not apply is not a
                # verdict on the query.
                continue
            if not rows:
                continue
            records = [{"delete": row} for row in rows]
            if parsed["op"] == "update":
                for row in rows:
                    records.append({"insert": {**row, **parsed["set"]}})
            # Ingress/completion errors are harness failures, not inapplicable
            # DML, so deliberately let them propagate to the delta phase.
            self._push(table, records, timeout_s=timeout_s)

    def refresh(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        # Continuous maintenance — the only meaningful wait is for the pipeline
        # to finish processing what has been ingested.
        self._request("GET", f"/v0/pipelines/{self._pipeline}/stats", timeout_s=timeout_s)

    @staticmethod
    def _ndjson_rows(text: str) -> List[dict]:
        """Parse the ad-hoc endpoint's newline-delimited JSON.

        It returns one JSON object per line — NOT a JSON array and not
        {"rows": [...]}. Observed against a live pipeline:
            {"a":1,"s":30}
            {"a":2,"s":5}
        response.json() parses only a single-row body and then finds no "rows"
        key, which surfaced as "verification produced no comparable result" for
        every query instead of as an error.
        """
        rows = []
        for line in (text or "").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return rows

    def _snapshot(self, relation: str, path: Path, *, deadline: float) -> None:
        import requests

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise EngineTimeout(f"{self.name}: validation timed out before reading {relation}")
        sql = _sql(self.name, "feldera_view_read_all", mv_name=relation)
        try:
            with self._request(
                "GET", f"/v0/pipelines/{self._pipeline}/query",
                params={"sql": sql, "format": "parquet"}, timeout_s=remaining, stream=True,
            ) as response:
                if response.status_code >= 400:
                    raise QueryFailed(f"{self.name}: could not read {relation}: {response.text[:600]}")
                with path.open("wb") as output:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if time.monotonic() >= deadline:
                            raise EngineTimeout(f"{self.name}: validation timed out while reading {relation}")
                        output.write(chunk)
        except requests.Timeout as exc:
            raise EngineTimeout(f"{self.name}: validation timed out while reading {relation}") from exc
        except requests.RequestException as exc:
            raise EngineCrashed(f"{self.name}: snapshot transfer failed for {relation}: {exc}") from exc

    def verify(self, mv_name: str, sql: str, *, timeout_s: float) -> bool:
        import duckdb

        self._last_verification_error = ""
        deadline = time.monotonic() + timeout_s
        if self._reference is None:
            self._snapshot_dir = Path(self._reference_resources.enter_context(
                TemporaryDirectory(prefix="ivm-bench-feldera-")
            ))
            self._reference = self._reference_resources.enter_context(duckdb.connect())
        db = self._reference
        source_sql = self._source_queries.get(mv_name, sql)
        try:
            for table in sorted(self._dirty_sources):
                path = self._snapshot_dir / f"{table}.parquet"
                self._snapshot(table, path, deadline=deadline)
                db.read_parquet(str(path)).create_view(table, replace=True)
                self._dirty_sources.remove(table)

            expected_types = db.sql(source_sql).types
            path = self._snapshot_dir / "__cb_actual.parquet"
            self._snapshot(mv_name, path, deadline=deadline)
            actual = db.read_parquet(str(path))
            if len(actual.columns) != len(expected_types):
                self._last_verification_error = (
                    f"Feldera returned {len(actual.columns)} columns; DuckDB expected {len(expected_types)}"
                )
                return False
            actual.create_view("__cb_actual", replace=True)
            float_types = {"FLOAT", "DOUBLE", "REAL"}
            columns = [
                (name, "DOUBLE" if {str(found), str(expected)} & float_types else "")
                for name, found, expected in zip(actual.columns, actual.types, expected_types)
            ]
            probe = _verify_probe("__cb_actual", source_sql, columns, engine="duckdb-openivm")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise EngineTimeout(f"{self.name}: validation timed out before DuckDB comparison")
            timer = Timer(remaining, db.interrupt)
            timer.start()
            try:
                ((differences,),) = db.execute(probe).fetchall()
            finally:
                timer.cancel()
                timer.join()
        except duckdb.InterruptException as exc:
            raise EngineTimeout(f"{self.name}: DuckDB comparison timed out") from exc
        except (duckdb.BinderException, duckdb.CatalogException, duckdb.ParserException,
                duckdb.NotImplementedException) as exc:
            raise VerificationUnsupported(f"{self.name}: DuckDB could not validate the outputs: {exc}") from exc
        except duckdb.Error as exc:
            raise QueryFailed(f"{self.name}: DuckDB validation error: {exc}") from exc
        if differences:
            self._last_verification_error = f"DuckDB reference bag difference count is {differences}"
        return differences == 0

    def verification_error(self) -> str:
        return self._last_verification_error

    def drop_mv(self, mv_name: str) -> None:
        # Views live in the batch program; dropping one would mean recompiling.
        return None

    def plan_artifacts(self) -> dict:
        if not self._deployed:
            return {}
        response = self._request("GET", f"/v0/pipelines/{self._pipeline}/dataflow_graph", timeout_s=120)
        if response.status_code != 200:
            raise QueryFailed(f"{self.name}: dataflow graph unavailable: {response.text[:400]}")
        return {"dataflow_graph": response.json()}

    def teardown(self) -> None:
        try:
            self._request("DELETE", f"/v0/pipelines/{self._pipeline}", timeout_s=120)
        except Exception:
            logger.debug("[%s] pipeline cleanup failed", self.name, exc_info=True)
        finally:
            self._reference_resources.close()


class FabricVanillaAdapter(EngineAdapter):
    name = "fabric-jvm-35"

    def setup(self, corpus: Corpus) -> None:
        raise EngineCrashed("The compiler survey uses the incremental Fabric OpenIVM adapter.")


_CLOUD_ADAPTERS = {
    "databricks-enzyme": DatabricksEnzymeAdapter,
    "feldera": FelderaAdapter,
    "fabric-jvm-35": FabricVanillaAdapter,
}


def get_adapter(engine: str) -> Optional[EngineAdapter]:
    if engine == "databricks-openivm":
        from services.compiler_bench.engines_databricks_openivm import DatabricksOpenIVMAdapter

        return DatabricksOpenIVMAdapter()
    if engine == "fabric-openivm-jvm-35":
        from services.compiler_bench.engines_fabric import FabricOpenIVMAdapter

        return FabricOpenIVMAdapter()
    factory = _CLOUD_ADAPTERS.get(engine)
    return factory() if factory else None
