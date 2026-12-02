"""Drive native DbspNet circuits with exact signed changes from the shared SQL DML."""

import json
from datetime import datetime
from decimal import Decimal
from urllib.error import HTTPError, URLError

import sqlglot
from sqlglot import exp

from services.compiler_bench.corpus import Corpus
from services.compiler_bench.engines import (
    INCREMENTAL, EngineAdapter, EngineCrashed, EngineTimeout, QueryFailed, VerificationUnsupported,
    _tpcc_data_dir, _tpcc_table_names,
)
from services.dbspnet_client import _api_request
from sql_catalog import load_sql


class DbspNetAdapter(EngineAdapter):
    name = "dbspnet"
    supports_verify = True

    def __init__(self) -> None:
        self._source = None
        self._schema = []
        self._paired = False
        self._plan = ""
        self._operators = []
        self._verification_error = ""

    def _sql(self, template, **params):
        return load_sql(self.name, "inline", f"compiler_bench/engines_dbspnet/{template}", **params)

    def _call(self, operation, *, timeout_s, **params):
        try:
            return _api_request("POST", "/compiler-bench", {"operation": operation, **params}, timeout=timeout_s)
        except HTTPError as exc:
            message = exc.read(8192).decode(errors="replace")
            try:
                message = json.loads(message).get("error", message)
            except (ValueError, AttributeError):
                pass
            if operation == "verify" and ("RecursiveCtePlan" in message or "unsupported" in message.lower()):
                raise VerificationUnsupported(f"{self.name}: {message[:800]}") from exc
            raise QueryFailed(f"{self.name}: {message[:800]}") from exc
        except TimeoutError as exc:
            raise EngineTimeout(f"{self.name}: {operation} exceeded {timeout_s:.0f}s") from exc
        except URLError as exc:
            raise EngineCrashed(f"{self.name}: {exc}") from exc

    @staticmethod
    def _wire_rows(rows, weight):
        def encode(value):
            if isinstance(value, datetime):
                return value.isoformat()
            if isinstance(value, Decimal):
                return str(value)
            return value

        return [{"values": [encode(value) for value in row], "weight": weight} for row in rows]

    def setup(self, corpus: Corpus) -> None:
        import duckdb

        self._source = duckdb.connect(":memory:")
        self._schema = corpus.schema_ddl
        self._paired = corpus.meta.get("query_suite") == "pairs"
        data_dir = _tpcc_data_dir(corpus)
        for statement in self._schema:
            self._source.execute(statement)
            table = _tpcc_table_names([statement])[0]
            self._source.execute(load_sql(
                "duckdb-openivm", "inline", "compiler_bench/engines/duckdb_insert_parquet",
                table=table, path=f"{data_dir}/{table}.parquet",
            ))
        self.reset()

    def reset(self) -> None:
        changes = {
            table.casefold(): self._wire_rows(self._source.execute(self._sql("read_table", table=table)).fetchall(), 1)
            for table in _tpcc_table_names(self._schema)
        }
        self._call("setup", timeout_s=120, schema=self._schema, changes=changes)

    def run_base_query(self, sql: str, *, timeout_s: float) -> None:
        ddl = self._sql("create_view", view="cb_base", sql=sql)
        self._call("base", timeout_s=timeout_s, name="cb_base", ddl=ddl)

    def create_mv(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        ddl = self._sql("create_view", view=mv_name, sql=sql)
        output = self._call("create", timeout_s=timeout_s, name=mv_name, ddl=ddl, capturePlan=self._paired)
        self._plan = output.get("plan") or ""

    def classify(self, mv_name: str, sql: str, *, timeout_s: float) -> str:
        return INCREMENTAL

    def planner_output(self) -> str:
        return self._plan

    def apply_deltas(self, statements, *, timeout_s: float) -> None:
        tables = sorted({sqlglot.parse_one(sql, read="postgres").find(exp.Table).name.casefold()
                         for sql in statements})
        self._source.begin()
        try:
            for table in tables:
                self._source.execute(self._sql("snapshot", table=table))
            for statement in statements:
                self._source.execute(statement)
            changes = {}
            for table in tables:
                snapshot = f"cb_before_{table}"
                added = self._source.execute(self._sql("difference", left=table, right=snapshot)).fetchall()
                removed = self._source.execute(self._sql("difference", left=snapshot, right=table)).fetchall()
                changes[table] = self._wire_rows(added, 1) + self._wire_rows(removed, -1)
                self._source.execute(self._sql("drop_snapshot", table=snapshot))
            self._call("changes", timeout_s=timeout_s, changes=changes)
        except Exception:
            self._source.rollback()
            raise
        self._source.commit()

    def refresh(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        self._operators = self._call("refresh", timeout_s=timeout_s, name=mv_name)["operators"]

    def maintenance_statements(self):
        return self._operators

    def verify(self, mv_name: str, sql: str, *, timeout_s: float) -> bool:
        result = self._call("verify", timeout_s=timeout_s, name=mv_name)
        self._verification_error = f"{result['distinctDifferences']} distinct rows with unequal weight"
        return result["correct"]

    def verification_error(self) -> str:
        return self._verification_error

    def drop_mv(self, mv_name: str) -> None:
        self._call("drop", timeout_s=30, name=mv_name)

    def teardown(self) -> None:
        if self._source is not None:
            self._source.close()
            self._source = None
