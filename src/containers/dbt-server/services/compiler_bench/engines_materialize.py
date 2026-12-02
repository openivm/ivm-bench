"""Execute compiler survey queries on the Materialize emulator's native tables."""

import logging
import math
from pathlib import Path

from psycopg2 import OperationalError, ProgrammingError, errors
from psycopg2.extensions import FLOAT

from services.compiler_bench.corpus import Corpus
from services.compiler_bench.engines import (
    INCREMENTAL, EngineAdapter, EngineCrashed, EngineTimeout, QueryFailed,
    _sql, _tpcc_data_dir, _tpcc_table_names, _verify_probe,
)
from services.materialize_sources import connect
from sql_catalog import load_sql

logger = logging.getLogger(__name__)


class MaterializeAdapter(EngineAdapter):
    name = "materialize-emulator"
    supports_verify = True

    def __init__(self) -> None:
        self._conn = None
        self._columns: list[tuple[str, str]] = []
        self._view_columns: dict[str, list[tuple[str, str]]] = {}
        self._paired = False
        self._planner_output = ""

    def _fence_sql(self, name, **params):
        return load_sql(self.name, "inline", f"dbt_server/services_materialize_fence/{name}", **params)

    def _connection(self):
        if self._conn is None or self._conn.closed:
            try:
                self._conn = connect()
                with self._conn.cursor() as cursor:
                    cursor.execute(self._fence_sql("set_isolation"))
            except OperationalError as exc:
                raise EngineCrashed(f"{self.name}: {exc}") from exc
        return self._conn

    def _execute(self, statement, *, timeout_s):
        with self._connection().cursor() as cursor:
            try:
                cursor.execute(self._fence_sql("set_timeout", seconds=max(1, math.ceil(timeout_s))))
                cursor.execute(statement)
                return (cursor.fetchall(), cursor.description) if cursor.description else ([], ())
            except errors.QueryCanceled as exc:
                raise EngineTimeout(f"{self.name}: {exc}") from exc
            except OperationalError as exc:
                raise EngineCrashed(f"{self.name}: {exc}") from exc
            except ProgrammingError as exc:
                raise QueryFailed(f"{self.name}: {exc}") from exc

    def setup(self, corpus: Corpus) -> None:
        self._paired = corpus.meta.get("query_suite") == "pairs"
        for statement in corpus.schema_ddl:
            self._execute(statement, timeout_s=120)
        folder = Path(_tpcc_data_dir(corpus))
        with self._connection().cursor() as cursor:
            cursor.execute(self._fence_sql("set_timeout", seconds=1800))
            for table in _tpcc_table_names(corpus.schema_ddl):
                with (folder / f"{table}.csv").open("rb") as source:
                    cursor.copy_expert(_sql(self.name, "materialize_copy_csv", relation=table), source)

    def run_base_query(self, sql: str, *, timeout_s: float) -> None:
        _, description = self._execute(_sql(self.name, "run_base_query", sql=sql), timeout_s=timeout_s)
        self._columns = [(col.name, "FLOAT" if col.type_code in FLOAT.values else "") for col in description]

    def create_mv(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        aliases = ", ".join(f"c{index}" for index in range(len(self._columns)))
        statement = _sql(self.name, "materialize_create_mv", mv_name=mv_name, aliases=aliases, sql=sql)
        self._execute(statement, timeout_s=timeout_s)
        self._view_columns[mv_name] = self._columns
        # Creation can return before the initial dataflow has hydrated.
        self.refresh(mv_name, sql, timeout_s=timeout_s)

    def classify(self, mv_name: str, sql: str, *, timeout_s: float) -> str:
        self._planner_output = ""
        if self._paired:
            try:
                explain = _sql(self.name, "materialize_explain_mv", mv_name=mv_name)
                rows, _ = self._execute(explain, timeout_s=timeout_s)
                self._planner_output = "\n".join(str(row[0]) for row in rows)
            except QueryFailed as exc:
                logger.warning("[%s] could not explain %s: %s", self.name, mv_name, exc)
        return INCREMENTAL

    def planner_output(self) -> str:
        return self._planner_output

    def apply_deltas(self, statements, *, timeout_s: float) -> None:
        for statement in statements:
            self._execute(statement, timeout_s=timeout_s)

    def refresh(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        self._execute(self._fence_sql("read_relation", relation=mv_name), timeout_s=timeout_s)

    def verify(self, mv_name: str, sql: str, *, timeout_s: float) -> bool:
        probe = _verify_probe(mv_name, sql, self._view_columns[mv_name], engine=self.name)
        rows, _ = self._execute(probe, timeout_s=timeout_s)
        return int(rows[0][0]) == 0

    def drop_mv(self, mv_name: str) -> None:
        self._view_columns.pop(mv_name, None)
        self._execute(_sql(self.name, "materialize_drop_mv", mv_name=mv_name), timeout_s=120)

    def reset(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def teardown(self) -> None:
        self.reset()
