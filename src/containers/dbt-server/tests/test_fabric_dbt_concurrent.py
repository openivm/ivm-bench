"""dbt's Fabric statements through the driver sessions, against a fake driver."""
import json
import os
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parents[1]))
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parents[2]))

from dbt_common.exceptions import DbtDatabaseError
from jinja2 import Environment

from services import fabric_dbt_concurrent
from services import livy_driver_sessions as sessions
from sql_catalog import load_sql
from test_livy_driver_sessions import FakeLivy


class Cursor:
    """The parts of the adapter's cursor that the routing reads and writes."""

    def __init__(self):
        self.credential, self.livy_session = SimpleNamespace(statement_timeout=60), object()
        self._rows = self._schema = 'stale'

    def _getLivySQL(self, sql):
        return sql.replace('/* dbt */', '').strip()

    def execute(self, sql, *parameters):
        raise AssertionError('a statement went to Livy directly')


class FabricDbtConcurrentTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(sessions.time, 'sleep'))

    def install(self, livy, threads=4):
        self.enterContext(patch.object(sessions.requests, 'Session', return_value=livy))
        livysession = SimpleNamespace(LivyCursor=type('LivyCursor', (Cursor,), {}),
                                      LivyConnection=lambda credential, session: livy)
        words = ('timeout', 'retry')
        connections = SimpleNamespace(
            _is_retryable_error=lambda error: str(error) if any(w in str(error).lower() for w in words) else '')
        close = fabric_dbt_concurrent.install(livysession, connections, threads)
        self.addCleanup(close)
        return livysession, connections, close

    def test_threads_overlap_on_their_own_sessions_and_get_named_columns(self):
        both, by_worker = threading.Barrier(2, timeout=5), {}

        def run(worker, statement):
            by_worker.setdefault(worker, []).append(statement)
            if statement.startswith('CREATE'):
                both.wait()
                return []
            return {'rows': [['lake', 'a', False]],
                    'columns': [['namespace', 'string', False], ['tableName', 'string', False], ['isTemporary', 'boolean', False]]}
        livy = FakeLivy(run)
        livysession, _, _ = self.install(livy)

        def model(name):
            cursor = livysession.LivyCursor()
            cursor.execute(f'/* dbt */ CREATE TABLE {name} AS SELECT %s AS id', 1)
            created = (cursor._rows, cursor._schema)
            cursor.execute('SHOW TABLES')
            return created, cursor._rows, cursor._schema
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(model, ['a', 'b']))
        for created, rows, schema in results:
            self.assertEqual(created, ([], []))
            self.assertEqual(rows, [['lake', 'a', False]])
            self.assertEqual(schema[0], {'name': 'namespace', 'type': 'string', 'nullable': False})
            self.assertEqual([field['name'] for field in schema], ['namespace', 'tableName', 'isTemporary'])
        self.assertCountEqual(by_worker.values(), [['CREATE TABLE a AS SELECT 1 AS id', 'SHOW TABLES'],
                                                   ['CREATE TABLE b AS SELECT 1 AS id', 'SHOW TABLES']])
        self.assertEqual(livy.threads, [4])

    def test_statements_a_hook_joined_run_at_once_and_the_first_error_is_raised_after_all_ended(self):
        three, ran = threading.Barrier(3, timeout=5), {}

        def run(worker, statement):
            ran[statement] = worker
            three.wait()
            if statement.endswith('b'):
                raise RuntimeError('[TABLE_NOT_FOUND] b')
            return [[1]]
        livy = FakeLivy(run)
        livysession, _, _ = self.install(livy)
        cursor = livysession.LivyCursor()
        joined = fabric_dbt_concurrent.TOGETHER.join(['/* dbt */ INSERT INTO a', 'INSERT INTO b', 'INSERT INTO c'])
        with self.assertRaisesRegex(DbtDatabaseError, 'TABLE_NOT_FOUND. b'):
            cursor.execute(joined)
        self.assertCountEqual(ran, ['INSERT INTO a', 'INSERT INTO b', 'INSERT INTO c'])
        self.assertEqual(len(set(ran.values())), 3)
        three.reset()
        three = threading.Barrier(2, timeout=5)
        cursor.execute(fabric_dbt_concurrent.TOGETHER.join(['INSERT INTO a', 'INSERT INTO c']))
        self.assertEqual((cursor._rows, cursor._schema), ([], []))

    def test_the_source_hooks_join_their_independent_loads(self):
        for engine in ('fabric-jvm-35', 'fabric-openivm-jvm-35'):
            for batch, tables, loads in ((1, '', 19), (2, 'trade,account', 2)):
                with self.subTest(engine=engine, batch=batch):
                    env = {'FABRIC_BATCH_NUM': str(batch), 'FABRIC_CACHE_ROOT': 'root',
                           'FABRIC_INCREMENTAL_STAGING_TABLES': tables, 'FABRIC_STAGING_MUTATIONS': '["DELETE FROM lake.x"]'}
                    queries = []
                    macro = Environment(extensions=['jinja2.ext.do']).from_string(
                        load_sql(engine, 'macros', 'load_fabric_sources')
                    ).make_module(dict(target={'type': 'fabricspark', 'schema': 'lake'}, execute=False,
                                       run_query=queries.append, env_var=lambda name, default=None: env.get(name, default),
                                       fromjson=json.loads, log=Mock()))
                    macro.load_fabric_sources()
                    self.assertEqual(queries[:-1], [] if batch == 1 else ['DELETE FROM lake.x'])
                    parts = queries[-1].split(fabric_dbt_concurrent.TOGETHER)
                    self.assertEqual(len(parts), loads)
                    verb = 'CREATE OR REPLACE TABLE lake.' if batch == 1 else 'INSERT INTO lake.staging_'
                    self.assertTrue(all(part.startswith(verb) for part in parts), parts)

    def test_spark_errors_keep_the_adapters_retry_rules_and_unknown_outcomes_are_never_sent_again(self):
        def run(worker, statement):
            raise RuntimeError(statement)
        livy = FakeLivy(run)
        livysession, connections, close = self.install(livy)
        cursor = livysession.LivyCursor()
        for message, retried in (('AnalysisException: [COLUMN_NOT_FOUND] real message', False),
                                 ('lock wait timeout, retry later', True)):
            with self.subTest(message=message), self.assertRaises(DbtDatabaseError) as raised:
                cursor.execute(message)
            self.assertEqual(str(raised.exception.msg), 'Error while executing query: ' + message)
            self.assertEqual(bool(connections._is_retryable_error(raised.exception)), retried)
            self.assertEqual((cursor._rows, cursor._schema), (None, None))
        close()
        with self.assertRaisesRegex(DbtDatabaseError, 'Spark driver sessions are closed') as raised:
            cursor.execute('CREATE TABLE late AS SELECT 1')
        self.assertEqual(connections._is_retryable_error(raised.exception), '')
        self.assertTrue(livy.stopped)

    def test_a_statement_past_its_timeout_is_cancelled_and_not_sent_again(self):
        release = threading.Event()
        self.addCleanup(release.set)
        livy = FakeLivy(lambda worker, statement: release.wait(5) and [])
        livysession, connections, _ = self.install(livy)
        cursor = livysession.LivyCursor()
        cursor.credential.statement_timeout = -1
        with self.assertRaisesRegex(DbtDatabaseError, 'cancelled after its -1s timeout') as raised:
            cursor.execute('CREATE TABLE slow AS SELECT 1')
        self.assertEqual(connections._is_retryable_error(raised.exception), '')
        self.assertEqual(len(livy.cancelled), 1)

    def test_a_later_dbt_process_finds_the_program_and_starts_its_own_batch(self):
        livy = FakeLivy(lambda worker, statement: [])
        for _ in range(2):
            livysession, _, close = self.install(livy)
            livysession.LivyCursor().execute('SELECT 1')
            close()
        self.assertEqual(len(livy.programs), 1)
        self.assertEqual(len(livy.batches), 2)

    def test_a_profiled_run_ends_the_driver_sessions_before_its_timings_close(self):
        order = []

        def profiled(finish):
            finish()
            order.append('timings closed')
            return 0
        adapter = SimpleNamespace(connections=object(), livysession=object())
        with patch.dict(sys.modules, {'dbt.adapters.fabricspark': adapter}), \
                patch.dict(os.environ, {'FABRIC_DBT_TIMINGS_PATH': '/x/fabric-timings-batch2-r.jsonl'}), \
                patch.object(fabric_dbt_concurrent.logging, 'basicConfig'), \
                patch.object(fabric_dbt_concurrent, 'install', return_value=lambda: order.append('close')) as install, \
                patch('services.fabric_dbt_profile.main', profiled):
            self.assertEqual(fabric_dbt_concurrent.main(), 0)
        self.assertEqual(install.call_args.args[3], '/x/fabric-driver-samples-batch2-r.json')
        self.assertEqual(order[:2], ['close', 'timings closed'])


if __name__ == '__main__':
    unittest.main()
