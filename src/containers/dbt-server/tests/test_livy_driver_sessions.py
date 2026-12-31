"""Concurrent Fabric models over one serial Livy session, against a fake driver."""
import base64
import json
import os
import re
import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parents[1]))
os.environ['EXTENDED_TPCDS_WORKLOAD_DIR'] = str(Path(__file__).parents[3]/'workloads/extended-tpcds')

import requests

from services import extended_tpcds_sql as sql
from services import livy_driver_sessions as sessions


def response(status, body=None):
    answer = requests.Response()
    answer.status_code = status
    answer._content = json.dumps(body or {'message': 'Statement not found'}).encode()
    return answer


class FakeLivy:
    """Runs control statements one by one, as the Scala program would."""

    def __init__(self, run):
        self.run, self.changed = run, threading.Condition()
        self.seen, self.done, self.cancelled, self.codes, self.outputs = set(), {}, [], [], []
        self.faults = lambda method, count: None
        self.calls = {'POST': 0, 'GET': 0}
        self.batch, self.batches, self.threads = None, set(), []
        self.functions, self.broken_compiles, self.programs = set(), 0, []

    def get_connect_url(self):
        return 'http://livy'

    def get_session_id(self):
        return '42'

    def get_headers(self):
        return {'Authorization': 'Bearer t'}

    def request(self, method, url, headers, timeout, json=None):
        assert headers == self.get_headers()
        if method == 'POST':
            assert url == 'http://livy/sessions/42/statements' and json['kind'] in ('spark', 'sql')
            self.codes.append(json['code'])
            self.outputs.append(self.statement(json['kind'], json['code']))
            answer = response(200, {'id': len(self.outputs)-1, 'state': 'waiting'})
        else:
            answer = response(200, {'state': 'available', 'output': self.outputs[int(url.rsplit('/', 1)[1])]})
        self.calls[method] += 1
        fault = self.faults(method, self.calls[method])
        if isinstance(fault, Exception):
            raise fault
        return answer if fault is None else fault

    def finish(self, request, worker, statement):
        try:
            result = self.run(worker, statement)
            result = result if isinstance(result, dict) else {'rows': result}
        except Exception as error:
            result = {'error': str(error)}
        with self.changed:
            self.done.setdefault(request, {'id': request, 'seconds': 0.5, **result})
            self.changed.notify_all()

    def statement(self, kind, code):
        if kind == 'spark':
            self.programs.append(re.match('object (\\w+) ', code)[1])
            if self.broken_compiles:
                self.broken_compiles -= 1
                return {'status': 'error', 'ename': 'Error', 'evalue': 'illegal cyclic reference'}
            self.functions.add(code.split('"')[-2])
            return {'status': 'ok', 'data': {'text/plain': 'defined object x\n'}}
        name, encoded = re.match("SELECT (\\w+)[(]'([^']*)', [0-9]+L[)] AS reply FROM VALUES [(]1[)]$", code).groups()
        if name not in self.functions:
            return {'status': 'error', 'ename': 'Error', 'evalue': '[UNRESOLVED_ROUTINE] ' + name}
        if not encoded:
            return {'status': 'ok', 'data': {'application/json': {'data': [['[]']]}}}
        message = json.loads(base64.b64decode(encoded))
        if message['batch'] not in self.batches:
            self.batches.add(message['batch'])
            self.batch, self.done = message['batch'], {}
            self.threads.append(message['threads'])
        if message['batch'] != self.batch:
            return {'status': 'error', 'ename': 'Error', 'evalue': 'a later batch replaced this one'}
        if message.get('sampled'):
            reply = json.dumps({'interval_ms': message['sample_ms'], 'samples': {'job | None | a.B.c | Own.d': 7}})
            return {'status': 'ok', 'data': {'application/json': {'data': [[reply]]}}}
        with self.changed:
            for request in message['ack']:
                self.done.pop(request, None)
        for request, worker, statement in message['submit']:
            if request not in self.seen:
                self.seen.add(request)
                threading.Thread(target=self.finish, args=(request, worker, statement), daemon=True).start()
        with self.changed:
            for request in message['cancel']:
                self.cancelled.append(request)
                self.done.setdefault(request, {'id': request, 'seconds': 0, 'error': 'cancelled'})
            self.stopped = message['stop']
            self.changed.wait_for(lambda: self.done, 0.02)
            reply = json.dumps(list(self.done.values()))
        return {'status': 'ok', 'data': {'application/json': {'data': [[reply]]}}}


class DriverSessionsTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(sessions.time, 'sleep'))

    def open(self, run, threads=8, timeout=60, samples_path=None):
        livy = FakeLivy(run)
        self.enterContext(patch.object(sessions.requests, 'Session', return_value=livy))
        driver = sessions.DriverSessions(livy, timeout, samples_path)
        driver.start(threads)
        return livy, driver

    def connection(self, run, engine='fabric-openivm-jvm-35', threads=8):
        livy = FakeLivy(run)
        self.enterContext(patch.object(sessions.requests, 'Session', return_value=livy))
        self.enterContext(patch('services.fabric.onelake_abfss', side_effect=lambda path: 'abfss://x/'+path))
        connection = sql.Connection.__new__(sql.Connection)
        connection.engine, connection.schema, connection.catalog = engine, 'xt', 'lake'
        connection.timeout, connection.statements, connection.phase = 60, [], 'maintenance'
        connection.handle = Mock(handle=livy)
        connection.driver = sessions.DriverSessions(livy, 60)
        connection.start_workers(threads)
        self.addCleanup(connection.close)
        return livy, connection

    def test_ready_models_overlap_and_children_wait_for_their_parents(self):
        queries = {'child':'SELECT * FROM lake.xt.a', 'a':'SELECT 1 AS id', 'b':'SELECT 2 AS id'}
        for engine, command in (('fabric-openivm-jvm-35', 'REFRESH MATERIALIZED VIEW `a`'),
                                ('fabric-jvm-35', 'INSERT OVERWRITE `a` SELECT 1 AS id')):
            with self.subTest(engine=engine):
                roots, child, state, ran, settings = threading.Barrier(2, timeout=5), threading.Event(), {}, [], {}

                def run(worker, statement):
                    if statement.startswith(('SET', 'USE')):
                        settings.setdefault(worker, []).append(statement)
                        return []
                    ran.append(statement)
                    if '`child`' in statement:
                        self.assertIn('a', state['materializations'])
                        child.set()
                    else:
                        roots.wait()
                        if '`b`' in statement:
                            self.assertTrue(child.wait(5))
                    return []
                livy, connection = self.connection(run, engine)
                self.assertEqual(list(sql.build(connection, queries, state, threads=8)), list(queries))
                self.assertIn(command, ran)
                self.assertEqual(len(ran), 3)
                expected = ["SET TIME ZONE 'UTC'", 'USE `lake`.`xt`']
                if 'openivm' in engine:
                    expected += ['SET spark.openivm.managedTablesRoot=abfss://x/Tables/xt',
                                 'SET spark.openivm.catalogPreservesColumnCase=true']
                self.assertGreaterEqual(len(settings), 2)
                self.assertEqual(list(settings.values()), [expected]*len(settings))
                maintenance = [s for s in connection.statements if s['phase'] == 'maintenance']
                self.assertCountEqual([s['model_id'] for s in maintenance], queries)
                self.assertEqual({s['driver_duration_s'] for s in maintenance}, {0.5})
                connection.handle.cursor.assert_not_called()

    def test_a_failed_statement_logs_where_spark_threw_it(self):
        trace = 'java.lang.IllegalArgumentException: requirement failed\n  at scala.Predef$.require(Predef.scala:268)'
        _, driver = self.open(lambda worker, statement: {'error': 'java.lang.IllegalArgumentException: requirement failed',
                                                         'trace': trace})
        self.addCleanup(driver.close)
        with self.assertLogs(level='ERROR') as logs, self.assertRaisesRegex(RuntimeError, 'requirement failed$'):
            driver.worker().execute('REFRESH MATERIALIZED VIEW `a`')
        self.assertIn('at scala.Predef$.require(Predef.scala:268)', logs.output[0])

    def test_a_profiled_batch_saves_where_the_driver_threads_were(self):
        import tempfile
        path = Path(tempfile.mkdtemp())/'samples.json'
        livy, driver = self.open(lambda worker, statement: [[1]], samples_path=str(path))
        driver.worker().execute('SELECT 1')
        driver.close()
        self.assertEqual(json.loads(path.read_text()),
                         {'interval_ms': 100, 'samples': {'job | None | a.B.c | Own.d': 7}})
        self.assertTrue(livy.stopped)

    def test_an_unprofiled_batch_asks_for_no_samples(self):
        livy, driver = self.open(lambda worker, statement: [[1]])
        driver.worker().execute('SELECT 1')
        driver.close()
        calls = [code.split("'")[1] for code in livy.codes if code.startswith('SELECT ')]
        messages = [json.loads(base64.b64decode(call)) for call in calls if call]
        self.assertTrue(messages)
        self.assertFalse(any('sample_ms' in message or 'sampled' in message for message in messages))

    def test_failed_model_stops_dependants_and_keeps_the_spark_message(self):
        both, ran = threading.Barrier(2, timeout=5), []

        def run(worker, statement):
            if statement.startswith('REFRESH'):
                ran.append(statement.split('`')[1])
                both.wait()
                if '`a`' in statement:
                    raise RuntimeError('AnalysisException: [COLUMN_NOT_FOUND] real message')
            return []
        _, connection = self.connection(run)
        state = {}
        with self.assertLogs(level='ERROR'), self.assertRaisesRegex(RuntimeError, 'COLUMN_NOT_FOUND. real message'):
            sql.build(connection, {'a':'SELECT 1', 'b':'SELECT 2', 'child':'SELECT * FROM lake.xt.a'}, state, threads=8)
        self.assertCountEqual(ran, ['a', 'b'])
        # The active worker drained before the error left.
        self.assertEqual({s['model_id']: s['status'] for s in connection.statements if s['phase'] == 'maintenance'},
                         {'a': 'failed', 'b': 'completed'})

    def test_preflight_setting_reaches_only_the_checking_sessions(self):
        verdict = json.dumps({'eligible':True, 'source_tables':['s'], 'refresh_type_name':'X',
                              'compile_refresh_type_name':'X', 'reason':''})
        by_worker = {}

        def run(worker, statement):
            by_worker.setdefault(worker, []).append(statement)
            return [[verdict]] if statement.startswith('EXPLAIN') else []
        _, connection = self.connection(run)
        connection.handle.cursor.return_value.description = None
        sql.build(connection, {'m':'SELECT 1'}, {}, initial=True, fallback_policy='strict', threads=8)
        check, build = by_worker.values()
        self.assertEqual(check[-2:], ['SET spark.openivm.explain.standIns=true', 'EXPLAIN CREATE MATERIALIZED VIEW `m` AS SELECT 1'])
        self.assertEqual(build[-1], 'CREATE MATERIALIZED VIEW `m` REFRESH POLICY INCREMENTAL STRICT AS SELECT 1')
        self.assertFalse([s for s in build if 'standIns' in s])

    def test_lost_statements_are_sent_again_but_sql_runs_once(self):
        crash = response(200, {'state': 'available', 'output': {
            'status': 'error', 'ename': 'Error', 'evalue': 'Internal Error: assertion failed'}})
        faults = {'refused': lambda method, n: response(503) if method == 'POST' and n % 2 else None,
                  'throttled': lambda method, n: response(429) if n % 2 else None,
                  'answer lost': lambda method, n: requests.ConnectionError('reset') if n % 2 else None,
                  'result lost': lambda method, n: response(404) if method == 'GET' and n % 7 else None,
                  'compiler crash': lambda method, n: crash if method == 'GET' and n % 2 else None}
        for name, fault in faults.items():
            with self.subTest(name):
                ran = []
                livy, driver = self.open(lambda worker, statement: ran.append(statement) or [[len(statement)]])
                livy.faults = fault
                worker = driver.worker()
                with self.assertLogs(level='WARNING') if name in ('result lost', 'compiler crash') else patch.object(sessions.logging, 'debug'):
                    for statement in ('INSERT 1', 'INSERT 22'):
                        worker.execute(statement)
                        self.assertEqual(worker.fetchall(), [[len(statement)]])
                driver.close()
                self.assertEqual(ran, ['INSERT 1', 'INSERT 22'])
                self.assertGreater(len(livy.codes), len(set(livy.codes)))

    def test_rejected_control_statement_fails_waiting_and_later_sql(self):
        release = threading.Event()
        self.addCleanup(release.set)
        livy, driver = self.open(lambda worker, statement: release.wait(5) and [])
        livy.faults = lambda method, n: response(400, {'message': 'session is dead'}) if n > 5 else None
        for _ in range(2):
            with self.assertLogs(level='ERROR') if not driver.failure else patch.object(sessions.logging, 'debug'), \
                    self.assertRaisesRegex(RuntimeError, 'session is dead'):
                driver.worker().execute('INSERT 1')
        with self.assertLogs(level='ERROR'):
            driver.close()

    def test_timeout_cancels_the_statement_once(self):
        release = threading.Event()
        self.addCleanup(release.set)
        livy, driver = self.open(lambda worker, statement: release.wait(5) and [], timeout=0.05)
        with self.assertRaisesRegex(TimeoutError, '0.05s timeout'):
            driver.worker().execute('REFRESH')
        self.assertEqual(livy.cancelled, list(livy.seen))
        driver.close()
        self.assertTrue(livy.stopped)

    def test_repeated_control_failure_reports_a_short_message(self):
        livy, driver = self.open(lambda worker, statement: [])
        livy.faults = lambda method, n: response(200, {'state': 'available', 'output': {
            'status': 'error', 'ename': 'Error', 'evalue': 'Internal Error:\n  ' + 'scala.Name '*500}}) if method == 'GET' else None
        with self.assertLogs(level='WARNING'), self.assertRaisesRegex(RuntimeError, 'failed: Error: Internal') as caught:
            driver.worker().execute('INSERT 1')
        self.assertLess(len(str(caught.exception)), 500)
        with self.assertLogs(level='ERROR'):
            driver.close()

    def test_only_the_program_is_scala_and_waits_fit_the_idle_workers(self):
        release = threading.Event()
        self.addCleanup(release.set)
        for threads, expected in ((8, [250, 1000, 4000, 4000]), (1, [4000]*4)):
            with self.subTest(threads=threads):
                release.clear()
                livy, driver = self.open(lambda worker, statement: release.wait(5) and [], threads)
                model = threading.Thread(target=driver.worker().execute, args=('INSERT 1',))
                model.start()
                while len(livy.codes) < 9:
                    release.wait(0.01)
                release.set()
                model.join()
                driver.close()
                # Probe, program, probe, start, then the statement's own polls.
                self.assertEqual([code.startswith('SELECT') for code in livy.codes], [True, False]+[True]*(len(livy.codes)-2))
                self.assertEqual([int(code.rsplit(', ', 1)[1].split('L')[0]) for code in livy.codes[4:8]], expected)

    def test_batches_and_restarted_clients_share_one_compiled_program(self):
        ran = []
        livy, driver = self.open(lambda worker, statement: ran.append((worker, statement)) or [[statement]], threads=8)
        for batch, threads in enumerate((8, 3, 8)):
            if batch:
                # A new client knows nothing about the one before.
                driver = sessions.DriverSessions(livy, 60)
                driver.start(threads)
            worker = driver.worker()
            worker.execute(f'REFRESH {batch}')
            self.assertEqual(worker.fetchall(), [[f'REFRESH {batch}']])
            driver.close()
        self.assertEqual(len(livy.programs), 1)
        self.assertEqual(livy.threads, [8, 3, 8])
        self.assertEqual(len({worker for worker, _ in ran}), 3)
        another, driver = self.open(lambda worker, statement: [])
        driver.close()
        self.assertEqual(len(another.programs), 1)

    def test_client_of_a_replaced_batch_fails(self):
        livy, old = self.open(lambda worker, statement: [])
        new = sessions.DriverSessions(livy, 60)
        new.start(8)
        with self.assertLogs(), self.assertRaisesRegex(RuntimeError, 'later batch replaced'):
            old.worker().execute('REFRESH')
        with self.assertLogs(level='ERROR'):
            old.close()
        new.worker().execute('REFRESH')
        new.close()

    def test_failed_compile_is_tried_once_more_under_another_name(self):
        for broken in (1, 2):
            with self.subTest(broken=broken):
                livy = FakeLivy(lambda worker, statement: [])
                livy.broken_compiles = broken
                with patch.object(sessions.requests, 'Session', return_value=livy), self.assertLogs(level='ERROR'):
                    if broken == 1:
                        sessions.DriverSessions(livy, 60)
                    else:
                        with self.assertRaisesRegex(RuntimeError, 'illegal cyclic reference'):
                            sessions.DriverSessions(livy, 60)
                self.assertEqual(len(set(livy.programs)), 2)

    def test_large_sql_arrives_unchanged(self):
        statement = "SELECT 'é" + 'x'*150000 + "'"
        ran = []
        livy, driver = self.open(lambda worker, received: ran.append(received) or [])
        driver.worker().execute(statement)
        driver.close()
        self.assertEqual(ran, [statement])


if __name__ == '__main__':
    unittest.main()
