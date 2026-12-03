"""Run the production OpenIVM SQL compiler and maintenance path on Databricks."""

import json
import math

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from services import databricks_openivm as ivm
from services.compiler_bench.corpus import Corpus
from services.compiler_bench.engines import (
    FULL, INCREMENTAL, UNKNOWN, EngineCrashed, EngineTimeout, QueryFailed, _is_fatal,
    _tpcc_table_names, _verify_probe,
)
from services.compiler_bench.engines_cloud import DatabricksEnzymeAdapter, _sql
from sql_catalog import load_sql


class DatabricksOpenIVMAdapter(DatabricksEnzymeAdapter):
    name = "databricks-openivm"
    supports_verify = True

    def __init__(self) -> None:
        super().__init__()
        self._schema = f"{self._src.data_schema()}_compiler_openivm"
        self._executor = None
        self._known = {}
        self._sources = {}
        self._views = {}
        self._node = {}
        self._executed = []

    def setup(self, corpus: Corpus) -> None:
        super().setup(corpus)
        self._sources = {
            name.casefold(): f"{self._src.CATALOG}.{self._schema}.{name.casefold()}"
            for name in _tpcc_table_names(corpus.schema_ddl)
        }
        self._known = {source: source for source in self._sources.values()}

    def _qualify_sources(self, sql: str) -> str:
        tree = sqlglot.parse_one(sql, read="databricks")
        for scope in traverse_scope(tree):
            for node, source in scope.selected_sources.values():
                if not isinstance(source, exp.Table) or source.db or source.catalog:
                    continue
                name = self._sources.get(source.name.casefold())
                if name is None:
                    continue
                table = sqlglot.to_table(ivm.quote(name), dialect="databricks")
                for field in ("this", "db", "catalog"):
                    node.set(field, table.args.get(field))
        return tree.sql(dialect="databricks")

    def _maintain(self, mv_name: str, *, full_refresh: bool, timeout_s: float) -> None:
        try:
            if self._executor is None:
                self._executor = ivm.SqlExecutor()
            self._executor.statements.clear()
            setting = _sql(self.name, "openivm_statement_timeout", seconds=max(1, math.ceil(timeout_s)))
            self._executor.execute(setting, phase="configuration")
            self._views[mv_name] = ivm.maintain_model(
                self._executor, ivm.BatchMetadata(), mv_name, self._node[mv_name],
                self._known, self._views, {}, full_refresh=full_refresh,
            )
        except Exception as exc:
            message = str(exc)
            if isinstance(exc, TimeoutError) or "timeout" in message.lower() or "timed out" in message.lower():
                raise EngineTimeout(f"{self.name}: {message[:800]}") from exc
            if _is_fatal(message):
                raise EngineCrashed(f"{self.name}: {message[:800]}") from exc
            raise QueryFailed(f"{self.name}: {message[:800]}") from exc

    def create_mv(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        node = {"name": mv_name, "database": self._src.CATALOG, "schema": self._schema,
                "compiled_code": self._qualify_sources(sql)}
        self._node[mv_name] = node
        public = ivm.relation(node)
        self._known[public] = ivm.physical(public)
        self._maintain(mv_name, full_refresh=True, timeout_s=timeout_s)

    def classify(self, mv_name: str, sql: str, *, timeout_s: float) -> str:
        view = self._views[mv_name]
        if self._corpus and self._corpus.meta.get("query_suite") == "pairs":
            self._planner_output = json.dumps({key: view.get(key) for key in (
                "refresh_type", "refresh_type_name", "initial_sql", "compiled_sql",
            )})
        return FULL if view["refresh_type"] == 3 else INCREMENTAL

    def refresh(self, mv_name: str, sql: str, *, timeout_s: float) -> None:
        self._executed = []
        self._maintain(mv_name, full_refresh=False, timeout_s=timeout_s)
        self._executed = [entry for entry in self._executor.statements
                          if entry["status"] == "completed" and entry["phase"] in ("cdf_setup", "maintenance")]

    def observed_classification(self, mv_name: str, *, timeout_s: float) -> str:
        if not self._executed:
            return UNKNOWN
        return FULL if self._views[mv_name]["refresh_type"] == 3 else INCREMENTAL

    def maintenance_statements(self):
        return self._executed

    def verify(self, mv_name: str, sql: str, *, timeout_s: float) -> bool:
        fields = self._views[mv_name]["output_schema"]["fields"]
        columns = [(field["name"], str(field.get("type", ""))) for field in fields]
        frame = self._execute(_verify_probe(self._fq(mv_name), sql, columns, engine=self.name), timeout_s=timeout_s)
        if frame is None or frame.empty:
            raise QueryFailed(f"{self.name}: verification produced no comparable result")
        return int(frame.iloc[0, 0]) == 0

    def drop_mv(self, mv_name: str) -> None:
        node = self._node.pop(mv_name, None)
        self._views.pop(mv_name, None)
        if node is None:
            return
        public = ivm.relation(node)
        target = self._known.pop(public)
        self._execute(_sql(self.name, "openivm_drop_view", view=ivm.quote(public)), timeout_s=120)
        for table in (target, f"{self._src.CATALOG}.{self._schema}._openivm_delta_{mv_name}"):
            statement = load_sql(self.name, "inline", "dbt_server/services_databricks_openivm/drop_table",
                                 table=ivm.quote(table))
            self._execute(statement, timeout_s=120)

    def reset(self) -> None:
        if self._executor is not None:
            self._executor.close()
            self._executor = None
        self._reset_connection()

    def teardown(self) -> None:
        try:
            super().teardown()
        finally:
            if self._executor is not None:
                self._executor.close()
                self._executor = None
