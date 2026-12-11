"""Run the Spark OpenIVM compiler survey in an isolated Fabric lakehouse."""

import json
import logging
import math
from pathlib import Path

import requests

from services import fabric
from services.compiler_bench.corpus import Corpus
from services.compiler_bench.engines import (
    EngineCrashed, EngineTimeout, QueryFailed, SparkOpenIVMAdapter, _is_fatal, _tpcc_data_dir,
)

logger = logging.getLogger(__name__)


class FabricOpenIVMAdapter(SparkOpenIVMAdapter):
    name = "fabric-openivm-jvm-35"

    def setup(self, corpus: Corpus) -> None:
        published = fabric.provision_run(openivm=True)
        self._resolved = published["resolved"]
        self._jar_uri = published["publish"]["jar_abfss"]
        data = Path(_tpcc_data_dir(corpus))
        stage = f"Files/compiler-bench/{data.name}"
        fabric.stage_directory(data, stage)
        self._source_uri = fabric.onelake_abfss(stage)
        super().setup(corpus)

    def _parquet_path(self, corpus: Corpus, table: str) -> str:
        return f"{self._source_uri}/{table}.parquet"

    def _ensure_client(self):
        if self._client is None:
            from dbt.adapters.fabricspark.credentials import FabricSparkCredentials
            from dbt.adapters.fabricspark.livysession import LivySessionManager

            credentials = FabricSparkCredentials(
                workspaceid=fabric.WORKSPACE_ID,
                lakehouseid=self._resolved["lakehouse_id"],
                lakehouse=self._resolved["lakehouse_name"],
                endpoint=f"{fabric.FABRIC_API_BASE}/v1",
                session_start_timeout=900,
                spark_config={
                    "name": "ivm-compiler-bench",
                    "conf": {
                        "spark.fabric.environmentDetails": json.dumps({"id": self._resolved["environment_id"]}),
                        "spark.jars": self._jar_uri,
                        "livy.rsc.sql.num-rows": "100000",
                    },
                },
            )
            self._client = LivySessionManager.connect(credentials)
        return self._client

    def _execute(self, sql: str, *, timeout_s: float) -> dict:
        from dbt_common.exceptions import DbtRuntimeError

        try:
            client = self._ensure_client()
            client.credential.statement_timeout = max(1, math.ceil(timeout_s))
            cursor = client.cursor()
            cursor.execute(sql)
            rows = cursor.fetchall() or []
            return {"output": {"data": {"application/json": {"data": rows}}}}
        except requests.RequestException as exc:
            raise EngineCrashed(f"{self.name}: Fabric Livy transport failure: {exc}") from exc
        except DbtRuntimeError as exc:
            message = str(exc)
            if "waiting for statement" in message.lower() and "timeout" in message.lower():
                raise EngineTimeout(f"{self.name}: {message[:800]}") from exc
            if _is_fatal(message):
                raise EngineCrashed(f"{self.name}: {message[:800]}") from exc
            raise QueryFailed(f"{self.name}: {message[:800]}") from exc

    def reset(self) -> None:
        self.teardown()

    def teardown(self) -> None:
        if self._client is None:
            return
        from dbt.adapters.fabricspark.livysession import LivySessionManager

        try:
            session = LivySessionManager.livy_global_session
            if session is not None:
                session.delete_session()
        except requests.RequestException:
            logger.warning("[%s] could not close the Fabric Livy session", self.name, exc_info=True)
        finally:
            self._client.close()
            self._client = None
            LivySessionManager.livy_global_session = None
