"""Extended TPC-DS HTTP and CLI execution contract."""

import json
import os
import tempfile
import sys
import time
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

APP = Path(__file__).resolve().parents[1]
os.environ['EXTENDED_TPCDS_WORKLOAD_DIR'] = str(APP.parents[1] / 'workloads' / 'extended-tpcds')
sys.path.insert(0,str(APP))
from services.extended_tpcds import CliConnection, build
from services.compiler_bench.engines import QueryFailed
from services.compiler_bench.engines import EngineTimeout
from flask import Flask
from handlers.extended_tpcds import ExtendedTPCDSHandler


class ExtendedStorageTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.work = self.root / 'extended-tpcds'
        self.work.mkdir()
        self.schema = 'xt_plan_duckdb_local'
        self.manifest = {'plan_id': 'plan', 'initial': {'src': {}}}

    def collect(self, engine):
        from services import storage_metrics
        batch = dict(engine=engine, plan_id='plan', batch_num=1, status='completed', model_rows={'out': 4})
        (self.work / 'batch1.json').write_text(json.dumps(batch))
        state = dict(dirty=False, batch_num=1, plan_id='plan', namespace='catalog.' + self.schema)
        (self.work / 'sql-checkpoint.json').write_text(json.dumps(state))
        with patch.dict(os.environ, {'TPCDI_WORKLOAD': 'extended-tpcds'}), \
             patch.dict(storage_metrics.PROCESSED_ROOTS, {engine: self.root}), \
             patch('services.extended_tpcds.context', return_value=(None, self.manifest, self.work)):
            return storage_metrics.collect_storage_metrics(engine, 1)

    def test_ducklake_attributes_files_to_sources_and_outputs(self):
        from services import storage_metrics
        lake = self.work / 'lake'
        (self.work / 'reference.duckdb').write_bytes(b'unrelated')
        for engine, catalog, prefix in (('duckdb', 'metadata.db', ''),
                                        ('duckdb-openivm', 'openivm.ducklake', 'openivm_data_')):
            with self.subTest(engine=engine):
                rows, tables = [], []
                for number, (table, size) in enumerate((('src', 7), ('xt_run', 2), (prefix + 'out', 5)), 1):
                    path = lake / 'data' / 'main' / table
                    path.mkdir(parents=True, exist_ok=True)
                    (path / 'f.parquet').write_bytes(b'x' * size)
                    tables.append((number, 'main', 'main/', 1, table, table + '/', 1))
                    rows.append(('main', 'main/', 1, table, table + '/', 1, 'f.parquet', 1, None, None))
                (lake / catalog).write_bytes(b'catalog')
                connection = Mock()
                connection.execute.side_effect = lambda sql: Mock(fetchall=Mock(return_value={
                    'files': rows, 'tables': tables}.get(sql, [])))
                queries = lambda *args: args[-1].rsplit('ducklake_', 1)[-1]
                with patch.object(storage_metrics, 'load_sql', side_effect=queries), \
                     patch.object(storage_metrics.sqlite3, 'connect', return_value=connection):
                    snap = self.collect(engine)
                self.assertEqual((snap['status'], snap['errors']), ('ok', []))
                self.assertEqual(snap['totals']['source_bytes'], 9)
                self.assertEqual(snap['totals']['visible_output_bytes'], 5)
                self.assertEqual(snap['totals']['metadata_bytes'], 7)
                for path in lake.rglob('*'):
                    if path.is_file():
                        path.unlink()
        (self.work / 'batch2.json').touch()
        with self.assertRaisesRegex(ValueError, 'earlier batch'):
            self.collect('duckdb')

    def test_spark_counts_only_current_schema_and_checks_completeness(self):
        root = self.root / (self.schema + '.db')
        for table in ('src', 'out', 'extra'):
            path = root / table
            (path / '_delta_log').mkdir(parents=True)
            (path / '_delta_log' / 'log').write_bytes(b'x')
            (path / 'data').write_bytes(table.encode())
        snap = self.collect('spark')
        self.assertEqual(snap['status'], 'ok')
        self.assertEqual(snap['totals']['source_bytes'], 3)
        self.assertEqual(snap['totals']['visible_output_bytes'], 3)
        self.assertEqual(snap['totals']['metadata_bytes'], 2)
        self.assertEqual(snap['totals']['total_bytes'], 8)
        self.manifest['initial']['missing'] = {}
        self.assertEqual(self.collect('spark')['status'], 'partial')

    def test_feldera_adds_live_state_and_excludes_harness_files(self):
        for table in ('sources/src', 'outputs/out'):
            (self.work / table / '_delta_log').mkdir(parents=True)
            (self.work / table / 'data').write_bytes(b'123')
        with patch('services.feldera_client.get_stats', return_value={'global_metrics': {'storage_bytes': 9}}):
            snap = self.collect('feldera')
        self.assertEqual(snap['status'], 'ok')
        self.assertEqual(snap['totals']['helper_data_bytes'], 9)
        self.assertEqual(snap['totals']['total_bytes'], 15)

    def test_fabric_checks_namespace_and_skips_shared_cache(self):
        paths = [{'path':'Tables/' + self.schema + '/' + name, 'bytes': 5}
                 for name in ('src/data', 'out/data', 'out/_delta_log/log')]
        paths.extend([{'path': 'Tables/reference/out/data', 'bytes': 90},
                      {'path': 'Files/cache/plan', 'bytes': 80}])
        with patch('services.fabric.list_storage_paths', return_value=paths):
            snap = self.collect('fabric-jvm-35')
            self.assertEqual(snap['status'], 'ok')
            self.assertEqual(snap['totals']['total_bytes'], 15)
            self.assertEqual(snap['totals']['source_bytes'], 5)
            self.assertEqual(snap['totals']['metadata_bytes'], 5)
            self.manifest['initial']['missing'] = {}
            self.assertEqual(self.collect('fabric-jvm-35')['status'], 'partial')


class ExtendedServiceTests(unittest.TestCase):
    def test_native_validation_does_not_issue_cleanup_sql_to_a_timed_out_worker(self):
        from services import extended_tpcds as workload
        c=Mock();c.execute.return_value=c;c.fetchone.return_value=('main',)
        c.session.alive=True
        def stop_worker(*args,**kwargs):
            c.session.alive=False
            raise EngineTimeout('original statement timeout')
        with patch.object(workload.mutations,'load_initial'), \
             patch.object(workload.pipeline,'build',side_effect=stop_worker):
            with self.assertRaisesRegex(EngineTimeout,'original statement timeout'):
                workload.validate(c,{'batches':[]},Path('/plan'),1,'all')
        self.assertFalse(any(call.args[0].startswith('DETACH') for call in c.execute.call_args_list))

    def test_reference_rollback_failure_preserves_the_original_timeout(self):
        from services.extended_tpcds import pipeline
        c=Mock()
        c.fetchone.return_value=('{}',)
        def execute(sql):
            if sql.startswith('CREATE OR REPLACE TABLE'):
                raise EngineTimeout('original statement timeout')
            if sql=='ROLLBACK':
                raise RuntimeError('worker already stopped')
            return c
        c.execute.side_effect=execute
        with patch.object(pipeline,'selected_models',return_value=['m']), \
             patch.object(pipeline,'render_model',return_value='SELECT 1'),self.assertLogs(level='ERROR'):
            with self.assertRaisesRegex(EngineTimeout,'original statement timeout'):
                pipeline.build(c)

    def test_cli_accepts_multiple_result_sets_and_dates(self):
        with patch('services.extended_tpcds._DuckDBSession') as factory:
            session=factory.return_value
            session.execute.return_value='[{"x":null}]\n[{"version":"v1.5.4"}]\n'
            c=CliConnection('duckdb','state.duckdb')
            self.assertEqual(c.engine_version,'v1.5.4')
            session.execute.return_value='[{"first":"2002-12-31","n":5}]'
            self.assertEqual(c.execute('SELECT date,count').fetchone(),(date(2002,12,31),5))
            c.close()
            session.close.assert_called_once()

    def test_both_engines_keep_their_tables_in_ducklake(self):
        for openivm, catalog in ((False, 'metadata.db'), (True, 'openivm.ducklake')):
            with self.subTest(openivm=openivm), patch('services.extended_tpcds._DuckDBSession') as factory:
                session = factory.return_value
                session.execute.return_value = '[{"version":"v2.0.1"}]'
                CliConnection('duckdb', '/work/lake/state.duckdb', openivm=openivm)
                sql = [call.args[0] for call in session.execute.call_args_list]
                attach = next(i for i, text in enumerate(sql) if text.startswith('ATTACH'))
                self.assertIn(f"'ducklake:sqlite:/work/lake/{catalog}'", sql[attach])
                self.assertIn("DATA_PATH '/work/lake/data'", sql[attach])
                self.assertIn('data_inlining_row_limit 0', sql[attach])
                self.assertEqual(sql[attach + 1], 'USE ducklake')
                self.assertEqual('SET openivm_snapshot_publication=true' in sql[:attach], openivm)

    def test_failed_extension_load_closes_worker(self):
        with patch('services.extended_tpcds._DuckDBSession') as factory:
            def execute(sql, **kwargs):
                if sql.startswith('LOAD '):
                    raise QueryFailed('cannot load json')
                return ''
            factory.return_value.execute.side_effect=execute
            with self.assertRaisesRegex(QueryFailed,'cannot load'):
                CliConnection('duckdb','state.duckdb')
            factory.return_value.close.assert_called_once()

    def test_invalid_resource_setting_fails_instead_of_running_unbounded(self):
        with patch('services.extended_tpcds._DuckDBSession') as factory:
            def execute(sql, **kwargs):
                if sql.startswith('SET memory_limit='):
                    raise QueryFailed('invalid memory limit')
                return ''
            factory.return_value.execute.side_effect=execute
            with self.assertRaisesRegex(QueryFailed,'invalid memory limit'):
                CliConnection('duckdb','state.duckdb',memory_limit='invalid')
            factory.return_value.close.assert_called_once()

    def test_http_keeps_validation_outside_execution_request(self):
        app=Flask(__name__);ExtendedTPCDSHandler().register(app)
        with patch('services.extended_tpcds.run_batch',return_value={'status':'completed'}) as run, patch('services.extended_tpcds.validate_batch',return_value={'status':'failed','differences':{'m':2}}) as validate:
            client=app.test_client()
            self.assertEqual(client.post('/workloads/extended-tpcds/duckdb/batch/1').status_code,200)
            run.assert_called_once_with('duckdb',1,validate_results=False)
            response=client.post('/workloads/extended-tpcds/duckdb/validate/1')
            self.assertEqual(response.status_code,422)
            self.assertEqual(response.json['differences']['m'],2)
            validate.assert_called_once_with('duckdb',1)

    def test_create_rejection_has_explicit_table_fallback(self):
        c=Mock();c.session.last_sql_time_s=.01
        def execute(sql,*args):
            if sql.startswith('CREATE MATERIALIZED'):raise QueryFailed('unsupported window')
            if sql.startswith('PRAGMA refresh_status'):raise QueryFailed('view not registered')
            c.fetchone.return_value=(1,)
            return c
        c.execute.side_effect=execute
        with patch('services.extended_tpcds.pipeline.selected_models',return_value=['m']),patch('services.extended_tpcds.pipeline.render_model',return_value='SELECT 1 AS x'):
            result=build(c,{},'all',{'_engine':'duckdb-openivm'},'table')
        self.assertEqual(result['materializations']['m']['classification'],'unsupported_mv_table_fallback')
        self.assertEqual(result['materializations']['m']['create_message'],'unsupported window')
        self.assertTrue(any(call.args[0].startswith('CREATE TABLE m') for call in c.execute.call_args_list))

    def test_classification_probe_is_timed_apart_from_maintenance(self):
        c=Mock();c.session.last_sql_time_s=.01;c.rows=[{'refresh_strategy':'simple_projection'}]
        def execute(sql,*args):
            if sql.startswith('PRAGMA refresh_status'):time.sleep(.05)
            return c
        c.execute.side_effect=execute
        with patch('services.extended_tpcds.pipeline.selected_models',return_value=['a','b']),patch('services.extended_tpcds.pipeline.render_model',return_value='SELECT 1 AS x'):
            state={'_engine':'duckdb-openivm'}
            created=build(c,{},'all',state,'table')
            refreshed=build(c,{},'all',state,'table')
            plain=build(c,{},'all',{'_engine':'duckdb'},'table')
        self.assertGreaterEqual(created['classification_probe_s'],.1)
        self.assertEqual(created['materializations']['a']['classification'],'incremental')
        # Only the initial OpenIVM creation asks for a classification.
        self.assertEqual(refreshed['classification_probe_s'],0)
        self.assertEqual(plain['classification_probe_s'],0)

    def test_refresh_failure_is_not_hidden_by_table_fallback(self):
        c=Mock();c.execute.side_effect=QueryFailed('Binder Error: broken refresh')
        state={'_engine':'duckdb-openivm','m':{'kind':'materialized_view','classification':'incremental'}}
        with patch('services.extended_tpcds.pipeline.selected_models',return_value=['m']),patch('services.extended_tpcds.pipeline.render_model',return_value='SELECT 1'):
            with self.assertRaisesRegex(QueryFailed,'broken refresh'):
                build(c,{},'all',state,'table')
        self.assertEqual(c.execute.call_count,1)


if __name__=='__main__':unittest.main()
