import importlib.util
import json
import time
import os
from pathlib import Path
import tempfile
import threading
import sys
sys.path.insert(0, str(Path(__file__).parents[1]))
os.environ['EXTENDED_TPCDS_WORKLOAD_DIR'] = str(Path(__file__).parents[3]/'workloads/extended-tpcds')
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location('extended_tpcds_sql_tested', Path(__file__).parents[1]/'services/extended_tpcds_sql.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ExtendedTPCDSSqlTest(unittest.TestCase):
    def test_warehouse_configuration_drift_fails_before_source_replay(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);manifest=root/'manifest.json';manifest.write_text(json.dumps({'plan_id':'p'}))
            (root/'sql-checkpoint.json').write_text(json.dumps({'plan_id':'p','batch_num':1,'dirty':False,
                'options':{},'compute':{'id':'w','cluster_size':'Small'}}))
            c=Mock(compute={'id':'w','cluster_size':'Large'},statements=[])
            with patch.object(module,'Connection',return_value=c),patch.object(module,'replay') as replay:
                with self.assertRaisesRegex(ValueError,'compute configuration changed'):
                    module.run_batch('databricks-openivm',2,manifest,root,{})
                replay.assert_not_called()
                c.close.assert_called_once()

    def test_enzyme_policy_is_configurable_validated_and_cannot_change_mid_run(self):
        for policy in ('AUTO','INCREMENTAL','INCREMENTAL STRICT','FULL'):
            with self.subTest(policy=policy),patch.dict(os.environ,{'DATABRICKS_REFRESH_POLICY':policy}):
                c=Mock(engine='databricks-enzyme',namespace='cat.work')
                state={}
                module.build(c,{'m':'SELECT 1 AS x'},state,initial=True)
                c.execute.assert_called_once_with(f'CREATE MATERIALIZED VIEW `cat`.`work`.`m` REFRESH POLICY {policy} AS SELECT 1 AS x')
                module.build(c,{'m':'SELECT 1 AS x'},state)
                self.assertEqual(state['materializations']['m']['refresh_policy'],policy)
                with patch.dict(os.environ,{'DATABRICKS_REFRESH_POLICY':'FULL' if policy!='FULL' else 'AUTO'}):
                    with self.assertRaisesRegex(ValueError,'policy changed'):
                        module.build(c,{'m':'SELECT 1 AS x'},state)
        with patch.dict(os.environ,{'DATABRICKS_REFRESH_POLICY':'AUTO; DROP TABLE m'}):
            c=Mock(engine='databricks-enzyme',namespace='cat.work')
            with self.assertRaisesRegex(ValueError,'invalid Databricks refresh policy'):
                module.build(c,{'m':'SELECT 1'}, {}, initial=True)
            c.execute.assert_not_called()

    def test_databricks_preflight_requires_verified_serverless_before_opening_sql(self):
        from services import databricks_enzyme_sources as src
        for engine in ('databricks-enzyme','databricks-openivm'):
            for enabled in (True,False,None):
                with self.subTest(engine=engine,enabled=enabled),patch.object(src,'warehouse_settings',return_value={
                         'status':'ok','id':'w','enable_serverless_compute':enabled}), \
                     patch.object(src,'open_connection') as opened:
                    options={'statement_timeout_s':123,'databricks_require_serverless':True}
                    if enabled is not True:
                        with self.assertRaisesRegex(ValueError,'serverless SQL warehouse required'):
                            module.Connection(engine,Path('/plan'),{'plan_id':'p'},options)
                        opened.assert_not_called()
                    else:
                        opened.return_value.cursor.return_value.description=None
                        c=module.Connection(engine,Path('/plan'),{'plan_id':'p'},options)
                        self.assertEqual(c.compute['id'],'w')
                        c.close()

    def test_relation_rewrite_preserves_ctes_literals_and_aliases(self):
        sql = "WITH s AS (SELECT a FROM source) SELECT s.a, 'source' AS label FROM s JOIN model m ON s.a=m.a"
        actual = module.translate(sql, {'source':'cat.xt.source', 'model':'cat.xt.model', 's':'cat.xt.wrong'})
        import sqlglot
        from sqlglot import exp
        tables = [t.sql(dialect='spark') for t in sqlglot.parse_one(actual,read='spark').find_all(exp.Table)]
        self.assertIn('`cat`.`xt`.`source`',tables)
        self.assertIn('`cat`.`xt`.`model` AS m',tables)
        self.assertIn('s',tables)
        self.assertNotIn('wrong',actual)
        self.assertIn("'source' AS label",actual)

    def test_local_spark_connection_uses_existing_adapter_profile(self):
        from services import dbt_runner
        project_root = Path(__file__).parents[1]/'dbt-projects'
        with patch.object(dbt_runner,'PROJECTS_DIR',str(project_root)), patch('dbt.adapters.fabricspark.connections.FabricSparkConnectionManager.open') as open_connection:
            handle=open_connection.return_value.handle
            handle.cursor.return_value.description = None
            connection = module.Connection('spark',Path('/plan'),{'plan_id':'p'},{'statement_timeout_s':123})
            credentials=open_connection.call_args.args[0].credentials
            self.assertEqual(credentials.livy_url,'http://spark:8998')
            self.assertEqual(credentials.statement_timeout,123)
            handle.cursor.return_value.execute.assert_any_call("SET TIME ZONE 'UTC'")
            self.assertEqual(connection.execute('SELECT 1'),[])
            connection.close()
            handle.close.assert_called_once()

    def test_validation_connection_uses_its_own_larger_budget(self):
        from services import dbt_runner
        project_root=Path(__file__).parents[1]/'dbt-projects'
        for validation,expected in ((False,123),(True,14400)):
            with patch.object(dbt_runner,'PROJECTS_DIR',str(project_root)), \
                 patch('dbt.adapters.fabricspark.connections.FabricSparkConnectionManager.open') as opened, \
                 patch.object(module.LivyClient, 'execute', return_value={
                     'output': {'data': {'application/json': {'data': []}}}}) as execute:
                opened.return_value.handle.cursor.return_value.description=None
                opened.return_value.handle.handle.get_session_id.return_value = '42'
                connection=module.Connection('spark',Path('/plan'),{'plan_id':'p'},
                                             {'statement_timeout_s':123,'validation_timeout_s':14400},validation=validation)
                self.assertEqual(opened.call_args.args[0].credentials.statement_timeout,expected)
                if validation:
                    ctas = 'CREATE TABLE ref USING DELTA AS SELECT 1'
                    self.assertEqual(connection.execute(ctas), [])
                    execute.assert_called_with(ctas, timeout_s=expected)
                    self.assertEqual(connection.validation_livy.session_id, '42')
                    self.assertFalse(connection.validation_livy._owned)
                    opened.return_value.handle.cursor.assert_not_called()
                else:
                    execute.assert_not_called()
                connection.close()
                opened.return_value.handle.close.assert_called_once()

    def test_compiler_compatible_window_and_position_spellings_round_trip(self):
        sql="SELECT first_value(v IGNORE NULLS) OVER (PARTITION BY k ORDER BY t) AS latest, strpos(path,'/order-lines/') AS pos FROM s"
        actual=module.translate(sql)
        self.assertIn('FIRST_VALUE(v, TRUE)',actual)
        self.assertIn("INSTR(path, '/order-lines/')",actual)
        self.assertNotIn('LOCATE(',actual)
        self.assertIn('FIRST_VALUE(v, TRUE)',module.full_recompute_query(actual))
        import duckdb
        with duckdb.connect() as db:
            db.execute('CREATE TABLE s(k INT,t INT,v VARCHAR,path VARCHAR)')
            db.execute("INSERT INTO s VALUES (1,1,NULL,'/a/order-lines/b'),(1,2,'ready','/x'),(2,1,NULL,NULL),(2,2,NULL,'/order-lines/'),(NULL,1,'web','🦆/order-lines/é')")
            expected=db.execute(sql).fetchall()
            lowered=module.sqlglot.transpile(actual,read='spark',write='duckdb')[0]
            self.assertCountEqual(db.execute(lowered).fetchall(),expected)

    def test_strict_spark_creation_checks_incrementality_and_retains_verdict_across_refresh(self):
        for engine in ('spark-openivm','fabric-openivm-jvm-35'):
            for eligible,sources,tied in ((True,['source'],False),(True,['source'],True),(False,[],False),(False,['source'],False)):
                with self.subTest(engine=engine,eligible=eligible,sources=sources,tied=tied):
                    c=Mock(engine=engine,namespace='cat.xt')
                    verdict={'eligible':eligible,'source_tables':sources,'tie_dependent':tied,'refresh_type_name':'GROUP_RECOMPUTE' if eligible else 'FULL_REFRESH',
                             'compile_refresh_type_name':'GROUP_RECOMPUTE' if eligible else 'SIMPLE_PROJECTION',
                             'reason':'kept' if eligible else 'no_real_delta'}
                    c.execute.return_value=[[json.dumps(verdict)]]
                    state={}
                    if not eligible and sources:
                        with self.assertRaisesRegex(ValueError,'not incrementalizable'):
                            module.build(c,{'m':'SELECT 1'},state,initial=True,fallback_policy='strict')
                        self.assertEqual([call.args[0].split('=')[0] for call in c.execute.call_args_list],
                                         ['SET spark.openivm.explain.standIns','EXPLAIN CREATE MATERIALIZED VIEW `m` AS SELECT 1',
                                          'SET spark.openivm.explain.standIns','DROP TABLE IF EXISTS `m`'])
                    else:
                        module.build(c,{'m':'SELECT 1'},state,initial=True,fallback_policy='strict')
                        # The check runs with stand-ins on, which only that pass may see.
                        sql=[call.args[0] for call in c.execute.call_args_list]
                        self.assertEqual(sql[0],'SET spark.openivm.explain.standIns=true')
                        self.assertTrue(sql[1].startswith('EXPLAIN CREATE MATERIALIZED VIEW'))
                        self.assertEqual(sql[2],'SET spark.openivm.explain.standIns=false')
                        self.assertTrue(sql[3].startswith('DROP TABLE IF EXISTS'))
                        self.assertTrue(sql[4].startswith('CREATE MATERIALIZED VIEW'))
                        self.assertEqual('REFRESH POLICY INCREMENTAL STRICT' in sql[4], eligible and not tied)
                        expected='incremental' if eligible else 'static'
                        self.assertEqual(state['materializations']['m']['classification'],expected)
                        module.build(c,{'m':'SELECT 1'},state,fallback_policy='strict')
                        self.assertEqual(state['materializations']['m']['preflight'],verdict)
                        self.assertEqual(state['materializations']['m']['classification'],expected)

    def test_strict_eligibility_check_is_timed_apart_from_model_maintenance(self):
        verdict={'eligible':True,'source_tables':['source'],'refresh_type_name':'GROUP_RECOMPUTE',
                 'compile_refresh_type_name':'GROUP_RECOMPUTE','reason':'kept'}
        for engine in ('spark-openivm','fabric-openivm-jvm-35'):
            with self.subTest(engine=engine):
                c=Mock(engine=engine,namespace='cat.xt',phase='maintenance')
                phases=[]
                def execute(sql):
                    phases.append((sql.split()[0],c.phase))
                    time.sleep(0.05 if sql.startswith(('EXPLAIN','DROP')) else 0 if sql.startswith('SET') else 0.01)
                    return [[json.dumps(verdict)]]
                c.execute.side_effect=execute
                state,preflight={},{}
                durations=module.build(c,{'m':'SELECT 1'},state,initial=True,fallback_policy='strict',preflight_s=preflight)
                self.assertEqual(phases,[('SET','eligibility_preflight'),('EXPLAIN','eligibility_preflight'),('SET','eligibility_preflight'),
                                         ('DROP','eligibility_preflight'),('CREATE','maintenance')])
                self.assertEqual(c.phase,'maintenance')
                self.assertGreaterEqual(preflight['m'],0.1)
                self.assertLess(durations['m'],0.05)
                self.assertEqual(state['materializations']['m']['preflight'],verdict)
                # A refresh has no eligibility check to take out.
                preflight={}
                module.build(c,{'m':'SELECT 1'},state,fallback_policy='strict',preflight_s=preflight)
                self.assertEqual(preflight,{})
        # Every model is checked, and its stub removed, before the first one is built:
        # a check that held a worker would delay builds in a way no subtraction undoes.
        c=Mock(engine='spark-openivm',namespace='cat.xt',phase='maintenance')
        statements=[]
        def execute(sql):
            if sql.startswith('SET'):
                self.assertEqual(c.phase,'eligibility_preflight')
                return []
            statements.append((sql.split()[0],sql.split('`')[1],c.phase))
            time.sleep(0.02)
            return [[json.dumps(verdict)]]
        c.execute.side_effect=execute
        preflight,windows={},[]
        models={'a':'SELECT 1','b':'SELECT * FROM `cat`.`xt`.`a`'}
        durations=module.build(c,models,{},initial=True,fallback_policy='strict',preflight_s=preflight,preflight_windows=windows)
        self.assertEqual(statements,[(verb,name,phase) for verb,phase in
            (('EXPLAIN','eligibility_preflight'),('DROP','eligibility_preflight'),('CREATE','maintenance')) for name in 'ab'])
        self.assertEqual(len(windows),1)
        started,checked,ended=windows[0]
        self.assertEqual(checked,ended)
        self.assertGreaterEqual(module.preflight_only_seconds(windows),0.08)
        self.assertAlmostEqual(sum(preflight.values()),checked-started,delta=0.02)
        self.assertLess(max(durations.values()),0.04)
        # A rejected model still reports the seconds its check took.
        c=Mock(engine='spark-openivm',namespace='cat.xt',phase='maintenance')
        c.execute.return_value=[[json.dumps({**verdict,'eligible':False,'refresh_type_name':'FULL_REFRESH','reason':'no_real_delta'})]]
        preflight={}
        with self.assertRaisesRegex(ValueError,'not incrementalizable'):
            module.build(c,{'m':'SELECT 1'},{},initial=True,fallback_policy='strict',preflight_s=preflight)
        self.assertIn('m',preflight)
        self.assertEqual(c.phase,'maintenance')

    def test_validation_query_failure_is_not_masked_by_cleanup_sql(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);manifest=root/'manifest.json'
            manifest.write_text(json.dumps({'plan_id':'p'}))
            (root/'sql-checkpoint.json').write_text(json.dumps({'dirty':False,'batch_num':1,'plan_id':'p','namespace':'lake.xt'}))
            c=Mock(namespace='lake.xt')
            with patch.object(module,'Connection',return_value=c) as opened,patch.object(module,'replay'), \
                 patch.object(module,'queries',return_value={'m':'SELECT 1'}), \
                 patch.object(module,'build',side_effect=RuntimeError('original query timeout')):
                with self.assertRaisesRegex(RuntimeError,'original query timeout'):
                    module.validate_batch('spark',1,manifest,root,{'validation_timeout_s':14400})
            self.assertTrue(opened.call_args.kwargs['validation'])
            self.assertFalse(any('DROP SCHEMA' in call.args[0] for call in c.execute.call_args_list))
            c.close.assert_called_once()

    def test_fabric_profile_is_parsed_before_rendering_quoted_environment_json(self):
        from services import dbt_runner
        root = Path(__file__).parents[1]/'dbt-projects'
        with patch.object(dbt_runner, 'PROJECTS_DIR', str(root)):
            for engine in ('fabric-jvm-35', 'fabric-openivm-jvm-35'):
                with self.subTest(engine=engine):
                    values = dbt_runner.load_profile(engine, {'FABRIC_ENVIRONMENT_ID': 'env-id',
                                                              'FABRIC_LAKEHOUSE_ID': 'lake-id'})
                    self.assertEqual(values['spark_config']['conf']['spark.fabric.environmentDetails'],
                                     '{"id": "env-id"}')
                    self.assertEqual(values['lakehouseid'], 'lake-id')
                    self.assertIsInstance(values['threads'], int)

    def test_feldera_profile_retains_native_resource_types(self):
        from services import dbt_runner
        root = Path(__file__).parents[1]/'dbt-projects'
        with patch.object(dbt_runner, 'PROJECTS_DIR', str(root)):
            for limit in ('0', '8192'):
                values = dbt_runner.load_profile('feldera', {'FELDERA_MAX_RSS_MB': limit})
                self.assertEqual(values['max_rss_mb'], int(limit))
                self.assertIsInstance(values['workers'], int)
                self.assertIsInstance(values['timeout'], int)
                self.assertIs(values['dev_tweaks']['adaptive_joins'], True)

    def test_parquet_timestamps_use_utc_ltz_without_changing_non_timestamp_fields(self):
        connection = module.Connection.__new__(module.Connection)
        connection.remote_root = '/plan'
        connection.schemas = {'events': {'_source_row_id': 'VARCHAR', 'ts': 'TIMESTAMP', 'day': 'DATE'}}
        actual = connection.parquet({'path': 'initial/events.parquet'}, 'events')
        self.assertIn('CAST(`ts` AS TIMESTAMP_LTZ) AS `ts`', actual)
        self.assertIn('`_source_row_id`', actual)
        self.assertIn('`day`', actual)
        self.assertNotIn('CAST(`day`', actual)
        self.assertIn('parquet.`/plan/initial/events.parquet`', actual)

    def test_timestamp_and_dynamic_interval_translation(self):
        sql = "SELECT TRY_STRPTIME(d,'%Y%m%d'), DATE '2002-12-31' + INTERVAL (-(365)) DAY, d + INTERVAL (-lag.n) DAY"
        actual = module.translate(sql)
        self.assertIn("TRY_TO_TIMESTAMP(d, 'yyyyMMdd')",actual)
        self.assertIn("INTERVAL '-365' DAY",actual)
        self.assertIn("(-lag.n) * INTERVAL '1' DAY",actual)
        self.assertNotIn('TRY_STRPTIME',actual)

    def test_timestamp_casts_match_utc_sources_and_survive_compiler_remapping(self):
        from services.databricks_openivm import remap_sql
        sql = "SELECT CAST(TRY_STRPTIME(d, '%Y%m%d') AS TIMESTAMP) AS ts FROM events"
        actual = module.translate(sql)
        self.assertIn('AS TIMESTAMP)', actual)
        compiled = remap_sql(actual, {}, for_compiler=True)
        self.assertNotIn('TIMESTAMP_NTZ', compiled)

    def test_fabric_uses_schema_enabled_lakehouse_and_qualified_namespace(self):
        from services import dbt_runner, fabric
        project_root = Path(__file__).parents[1]/'dbt-projects'
        def resolved(env):
            env.update(FABRIC_LAKEHOUSE_NAME='compute_lake', FABRIC_LAKEHOUSE_ID='11111111-1111-1111-1111-111111111111',
                       FABRIC_ENVIRONMENT_ID='22222222-2222-2222-2222-222222222222')
        for engine in ('fabric-jvm-35', 'fabric-openivm-jvm-35'):
            with self.subTest(engine=engine), \
                 patch.object(dbt_runner, 'PROJECTS_DIR', str(project_root)), \
                 patch.object(dbt_runner, '_inject_fabric_resolved', side_effect=resolved), \
                 patch.object(fabric, 'provision_run') as provision, \
                 patch.object(fabric, 'resolve_cache_lakehouse', return_value='cache'), \
                 patch.object(fabric, '_azcopy'), \
                 patch.object(fabric, 'onelake_abfss', side_effect=lambda path, lakehouse_id=None: 'abfss://'+(lakehouse_id or 'compute')+'/'+path), \
                 patch.object(module, 'DriverSessions') as driver, \
                 patch('dbt.adapters.fabricspark.connections.FabricSparkConnectionManager.open') as open_connection:
                handle = open_connection.return_value.handle
                handle.cursor.return_value.description = None
                # The driver program is compiled before the session runs any SQL.
                driver.side_effect = lambda *_: handle.cursor.assert_not_called()
                module.Connection(engine, Path('/plan'), {'plan_id':'p'}, {'validation_timeout_s':9}, validation=True)
                driver.assert_not_called()
                handle.cursor.reset_mock()
                c = module.Connection(engine, Path('/plan'), {'plan_id':'p'},
                                      {'statement_timeout_s':123}, initialize=True)
                driver.assert_called_once_with(handle.handle, 123)
                provision.assert_called_once_with(openivm='openivm' in engine, enable_schemas=True)
                self.assertEqual(open_connection.call_args.args[0].credentials.spark_config['conf']['spark.scheduler.mode'], 'FAIR')
                self.assertEqual(c.catalog, 'compute_lake')
                self.assertEqual(open_connection.call_args.args[0].credentials.schema, 'dbo')
                self.assertTrue(c.namespace.startswith('compute_lake.xt_p_'))
                calls = c.handle.cursor.return_value.execute
                calls.assert_any_call('CREATE SCHEMA '+module.identifier(c.namespace))
                if 'openivm' in engine:
                    calls.assert_any_call('SET spark.openivm.managedTablesRoot=abfss://compute/Tables/'+c.schema)
                    calls.assert_any_call('SET spark.openivm.catalogPreservesColumnCase=true')
                else:
                    self.assertFalse(any('managedTablesRoot' in c.args[0] for c in calls.call_args_list))

    def test_statement_closes_owned_cursor_on_success_and_error_but_keeps_livy_session(self):
        for borrowed, failure in ((False, False), (False, True), (True, False)):
            with self.subTest(borrowed=borrowed, failure=failure):
                c = module.Connection.__new__(module.Connection)
                c.engine = 'databricks-enzyme'
                c.statements = []
                c.handle = Mock()
                cursor = c.handle if borrowed else Mock()
                c.handle.cursor.return_value = cursor
                cursor.description = [('n',)]
                cursor.fetchall.return_value = [[1]]
                if failure:
                    cursor.execute.side_effect = ValueError('SQL failed')
                    with self.assertLogs(level='ERROR'), self.assertRaisesRegex(ValueError, 'SQL failed'):
                        c.execute('SELECT 1')
                else:
                    self.assertEqual(c.execute('SELECT 1'), [[1]])
                if borrowed:
                    c.handle.close.assert_not_called()
                else:
                    cursor.close.assert_called_once()
                    c.handle.close.assert_not_called()

    def test_replay_normalizes_guard_counts_and_still_rejects_mismatches(self):
        from services.extended_tpcds import mutations
        for before_count, duplicate_count in (('0','0'), ('1','0'), ('0','1')):
            with self.subTest(before=before_count, duplicates=duplicate_count), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                images = []
                for name in ('before', 'after'):
                    path = root/(name+'.parquet')
                    path.write_bytes(name.encode())
                    images.append({'path':path.name, 'sha256':mutations.file_checksum(path)})
                manifest = {'schemas':{'events':{}}, 'batches':[{'operations':[{
                    'kind':'update', 'table':'events', 'before':images[0], 'after':images[1]}]}]}
                c = Mock()
                c.parquet.return_value = '(SELECT 1 AS _source_row_id)'
                c.execute.side_effect = [[[before_count]], [], [[duplicate_count]]]
                if before_count != '0':
                    with self.assertRaisesRegex(ValueError, 'before-image mismatch'):
                        module.replay(c, manifest, root, 2)
                    self.assertEqual(c.execute.call_count, 1)
                elif duplicate_count != '0':
                    with self.assertRaisesRegex(ValueError, 'duplicate source IDs'):
                        module.replay(c, manifest, root, 2)
                else:
                    module.replay(c, manifest, root, 2)
                    self.assertTrue(c.execute.call_args_list[1].args[0].startswith('MERGE INTO'))

    def test_event_feeds_are_month_partitioned_and_retention_deletes_by_partition(self):
        from services.extended_tpcds import mutations
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root/'image.parquet'
            path.write_bytes(b'rows')
            image = {'path':path.name, 'sha256':mutations.file_checksum(path)}
            retention = {'column':'event_month', 'through':'200105'}
            manifest = {'schemas':{'events':{}, 'history':{}},
                        'settings':{'source_partitions':{'events':['event_month']}},
                        'initial':{'events':image, 'history':image},
                        'batches':[{'operations':[{'kind':'delete', 'table':'events', 'before':image, 'after':None,
                                                   'retention':retention}]}]}
            c = Mock(engine='spark')
            c.parquet.return_value = '(SELECT 1)'
            c.execute.return_value = [['0']]
            module.replay(c, manifest, root, 1)
            created = [call.args[0] for call in c.execute.call_args_list]
            self.assertIn('USING DELTA PARTITIONED BY (`event_month`) TBLPROPERTIES', created[0])
            self.assertNotIn('PARTITIONED BY', created[1])
            c.execute.reset_mock()
            module.replay(c, manifest, root, 2)
            guard, delete = [call.args[0] for call in c.execute.call_args_list[:2]]
            # The guard compares the whole retained partitions with the before image.
            self.assertIn("SELECT * FROM `events` WHERE `event_month` <= '200105'", guard)
            self.assertEqual(delete, "DELETE FROM `events` WHERE `event_month` <= '200105'")
            for bad in ({'column':'region', 'through':'200105'}, {'column':'event_month', 'through':"2001' OR TRUE"}):
                manifest['batches'][0]['operations'][0]['retention'] = bad
                with self.assertRaisesRegex(ValueError, 'invalid retention delete'):
                    module.replay(c, manifest, root, 2)

    def test_validation_normalizes_numeric_strings_without_hiding_nonzero_counts(self):
        for difference in ('0', '2', 0):
            with self.subTest(difference=difference), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                manifest = root/'manifest.json'
                manifest.write_text(json.dumps({'plan_id':'p'}))
                (root/'sql-checkpoint.json').write_text(json.dumps({
                    'dirty':False, 'batch_num':1, 'plan_id':'p', 'namespace':'lake.xt'}))
                c = Mock(namespace='lake.xt')
                c.execute.side_effect = lambda sql: [['v','int']] if sql.startswith('DESCRIBE ') else (
                    [[difference]] if sql.startswith('SELECT ') else [])
                with patch.object(module, 'Connection', return_value=c), patch.object(module, 'replay'), \
                     patch.object(module, 'queries', return_value={'m':'SELECT 1 AS v'}), patch.object(module, 'build'):
                    result = module.validate_batch('fabric-jvm-35', 1, manifest, root, {})
                self.assertEqual(result['differences'], {'m':int(difference)})
                self.assertEqual(result['status'], 'passed' if int(difference)==0 else 'failed')

    def test_cross_engine_check_reads_the_public_rows_of_view_backed_mvs(self):
        # OpenIVM exposes an MV with hidden maintenance columns as a view over
        # `<mv>__ivm_data`; a view has no Delta location of its own.
        described = {
            '`lake`.`xt`.`table_mv`': [['v', 'int', ''], ['Type', 'MANAGED', ''], ['Location', 'file:/w/table_mv', '']],
            '`lake`.`xt`.`view_mv`': [['v', 'int', ''], ['Type', 'VIEW', ''], ['View Text', 'SELECT v FROM view_mv__ivm_data', '']],
            '`lake`.`xt_reference`.`xt_public_view_mv`': [['Type', 'MANAGED', ''],
                                                         ['Location', 'file:/w/xt_reference.db/xt_public_view_mv', '']],
        }
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = root/'manifest.json'
            manifest.write_text(json.dumps({'plan_id':'p'}))
            (root/'sql-checkpoint.json').write_text(json.dumps({
                'dirty':False, 'batch_num':1, 'plan_id':'p', 'namespace':'lake.xt'}))
            c = Mock(namespace='lake.xt')
            c.execute.side_effect = lambda sql: (described[sql.removeprefix('DESCRIBE TABLE EXTENDED ')]
                                                 if sql.startswith('DESCRIBE TABLE EXTENDED ') else
                                                 [['v', 'int']] if sql.startswith('DESCRIBE ') else
                                                 [[0]] if sql.startswith('SELECT ') else [])
            from services import extended_tpcds_crosscheck
            with patch.object(module, 'Connection', return_value=c), patch.object(module, 'replay'), \
                 patch.object(module, 'queries', return_value={'table_mv':'SELECT 1 AS v', 'view_mv':'SELECT 1 AS v'}), \
                 patch.object(module, 'build'), \
                 patch.object(extended_tpcds_crosscheck, 'compare_delta_outputs',
                              return_value={'status':'passed'}) as compare:
                result = module.validate_batch('spark-openivm', 1, manifest, root, {})
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(compare.call_args.args[-1], {
            'table_mv': '/w/table_mv', 'view_mv': '/w/xt_reference.db/xt_public_view_mv'})
        snapshots = [call.args[0] for call in c.execute.call_args_list if call.args[0].startswith('CREATE TABLE')]
        self.assertEqual(snapshots, ['CREATE TABLE `lake`.`xt_reference`.`xt_public_view_mv` USING DELTA '
                                     'AS SELECT * FROM `lake`.`xt`.`view_mv`'])

    def test_baseline_refresh_preserves_table_identity_and_enables_cdf(self):
        c = Mock(engine='spark')
        state = {}
        module.build(c, {'model':'SELECT 1 AS a'},state, initial=True)
        self.assertIn('delta.enableChangeDataFeed',c.execute.call_args.args[0])
        module.build(c, {'model':'SELECT 2 AS a'},state)
        self.assertEqual(c.execute.call_args.args[0],'INSERT OVERWRITE `model` SELECT 2 AS a')
        self.assertEqual(state['materializations']['model']['classification'],'full')

    def test_grouped_fact_joins_use_merge_only_for_full_materializations(self):
        import duckdb
        query = '''SELECT a.k, a.n, m.total FROM
            (SELECT k, count(*) n FROM events GROUP BY k) a LEFT JOIN
            (SELECT k, sum(v) total FROM events GROUP BY k) m ON a.k <=> m.k'''
        planned = module.full_recompute_query(query)
        self.assertIn('/*+ MERGE(m) */', planned)
        # Hints must preserve duplicate and NULL-key semantics.
        db = duckdb.connect()
        try:
            db.execute('CREATE TABLE events(k INTEGER, v INTEGER)')
            db.execute('INSERT INTO events VALUES (1,2),(1,2),(NULL,3),(NULL,3),(2,NULL)')
            actual = db.execute(module.sqlglot.transpile(planned, read='spark', write='duckdb')[0]).fetchall()
            expected = db.execute(module.sqlglot.transpile(query, read='spark', write='duckdb')[0]).fetchall()
            self.assertCountEqual(actual, expected)
        finally:
            db.close()
        for engine in module.SQL_ENGINES:
            c = Mock(engine=engine, namespace='cat.xt')
            # Every engine's independent reference uses full recomputation.
            module.build(c, {'m':query}, {}, initial=True, reference=True)
            self.assertIn('/*+ MERGE(m) */', c.execute.call_args.args[0])
            if engine != 'databricks-openivm':
                module.build(c, {'m':query}, {}, initial=True)
                self.assertEqual('/*+ MERGE(m) */' in c.execute.call_args.args[0],
                                 engine in ('spark', 'fabric-jvm-35'))
        c = Mock(engine='spark')
        module.build(c, {'m':query}, {})
        self.assertIn('/*+ MERGE(m) */', c.execute.call_args.args[0])

    def test_small_lookup_joins_keep_their_strategy(self):
        query = 'SELECT a.k FROM (SELECT k, count(*) n FROM events GROUP BY k) a JOIN lookup m ON a.k=m.k'
        self.assertNotIn('MERGE', module.full_recompute_query(query))

    def test_enzyme_and_spark_openivm_use_their_own_materialization_commands(self):
        for engine in ('spark-openivm','fabric-openivm-jvm-35','databricks-enzyme'):
            c=Mock(engine=engine, namespace='cat.xt')
            module.build(c,{'m':'SELECT 1'},{},initial=True)
            create=c.execute.call_args.args[0]
            self.assertIn('CREATE MATERIALIZED VIEW',create)
            self.assertEqual('REFRESH POLICY AUTO' in create,engine=='databricks-enzyme')
            if engine=='databricks-enzyme':
                self.assertIn('CREATE MATERIALIZED VIEW `cat`.`xt`.`m`', create)
            module.build(c,{'m':'SELECT 1'},{})
            self.assertEqual(c.execute.call_args.args[0], 'REFRESH MATERIALIZED VIEW '+('`cat`.`xt`.`m`' if engine=='databricks-enzyme' else '`m`'))

    def test_databricks_openivm_cannot_use_enzyme_materialization(self):
        with self.assertRaisesRegex(ValueError,'compiled SQL'):
            module.build(Mock(engine='databricks-openivm', namespace='cat.xt'),{'m':'SELECT 1'},{},initial=True)

    def test_failed_build_keeps_original_error_and_catalog_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = root/'manifest.json'
            manifest.write_text(json.dumps({'plan_id':'p'}))
            connection = Mock(engine='databricks-enzyme', namespace='cat.xt', statements=[],compute={'status':'unavailable'})
            diagnose = module.Connection.diagnose_failure
            connection.diagnose_failure.side_effect = lambda: diagnose(connection)
            connection.execute.return_value = [['xt', 'stg_customer_policy_history', False]]
            failure = RuntimeError('missing staging relation')
            with patch.object(module, 'Connection', return_value=connection), \
                 patch.object(module, 'queries', return_value={'m':'SELECT 1'}), \
                 patch.object(module, 'replay'), patch.object(module, 'build', side_effect=failure), \
                 self.assertLogs(level='ERROR') as logs:
                with self.assertRaises(RuntimeError) as caught:
                    module.run_batch('databricks-enzyme', 1, manifest, root, {})
            self.assertIs(caught.exception, failure)
            connection.execute.assert_any_call('SHOW TABLES IN `cat`.`xt`')
            self.assertIn('system.access.audit', connection.execute.call_args.args[0])
            self.assertIn('stg_customer_policy_history', '\n'.join(logs.output))
            self.assertTrue(json.loads((root/'sql-checkpoint.json').read_text())['dirty'])
            connection.close.assert_called_once()

    def test_denied_audit_access_does_not_replace_failure_diagnostics(self):
        c = module.Connection.__new__(module.Connection)
        c.engine, c.catalog, c.schema = 'databricks-enzyme', 'cat', 'xt'
        c.execute = Mock(side_effect=[[['xt','m',False]], PermissionError('audit denied')])
        with self.assertLogs(level='ERROR') as logs:
            c.diagnose_failure()
        self.assertEqual(c.execute.call_count, 2)
        self.assertIn('audit denied', '\n'.join(logs.output))

    def test_dirty_or_replayed_batch_is_rejected_before_connecting(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); manifest=root/'manifest.json';manifest.write_text(json.dumps({'plan_id':'p'}))
            checkpoint=root/'sql-checkpoint.json'
            for state in ({'batch_num':1,'dirty':False},{'batch_num':0,'dirty':True}):
                checkpoint.write_text(json.dumps({**state,'plan_id':'p','options':{}}))
                with patch.object(module,'Connection') as connection:
                    with self.assertRaisesRegex(ValueError,'checkpoint'):
                        module.run_batch('spark',1,manifest,root,{})
                    connection.assert_not_called()

    def test_model_graph_releases_a_model_only_after_the_models_it_reads(self):
        graph = module.model_graph({
            'child':'SELECT a.id FROM `cat`.`xt`.`root` AS a JOIN cat.xt.src AS s ON a.id=s.id',
            'root':'WITH child AS (SELECT id FROM cat.xt.src) SELECT id FROM child',
            'other':'SELECT id FROM cat.other.root'}, 'cat.xt')
        self.assertEqual(set(graph.get_ready()), {'root','other'})
        graph.done('other')
        self.assertEqual(graph.get_ready(), ())
        graph.done('root')
        self.assertEqual(graph.get_ready(), ('child',))

    def test_databricks_openivm_models_overlap_and_children_wait_for_their_parent(self):
        from services import databricks_openivm as ivm
        queries = {'a':'SELECT id FROM cat.xt.src', 'b':'SELECT id FROM cat.xt.src', 'c':'SELECT id FROM cat.xt.a'}
        manifest = {'plan_id':'p', 'source_configuration':{}, 'schemas':{'src':{}}}
        roots_started = threading.Barrier(2, timeout=5)
        release_b = threading.Event()
        executors = []

        def executor():
            executors.append(Mock(statements=[{'sql':'x', 'started_at_ms':-len(executors)}]))
            return executors[-1]

        def build(executor, metadata, uid, node, known, state, by_relation, run_id, initial, timings):
            name = node['name']
            self.assertEqual(executor.model_id, uid)
            if name in ('a','b'):
                roots_started.wait()
            if name == 'b':
                self.assertTrue(release_b.wait(5))
            if name == 'c':
                # The parent is published; the unrelated root is still running.
                self.assertEqual(state['model.extended_tpcds.a']['refresh_type_name'], 'a')
                self.assertNotIn('model.extended_tpcds.b', state)
                release_b.set()
            return {'refresh_type':3 if name == 'b' else 1, 'refresh_type_name':name}

        connection = Mock(engine='databricks-openivm', namespace='cat.xt', statements=[])
        state = {}
        try:
            with patch.object(ivm,'SqlExecutor',side_effect=executor), patch.object(ivm,'_build_model',side_effect=build), \
                 patch('services.db.get_db'):
                durations = module.build_databricks_openivm(connection, queries, manifest, state, True, 2)
        finally:
            release_b.set()
        self.assertEqual(list(durations), ['a','b','c'])
        self.assertEqual({name:m['classification'] for name, m in state['materializations'].items()},
                         {'a':'incremental', 'b':'full', 'c':'incremental'})
        self.assertEqual(len(executors), 2)
        self.assertEqual([s['started_at_ms'] for s in connection.statements], [-1, 0])
        for executor in executors:
            executor.close.assert_called_once()

    def test_failed_databricks_openivm_model_keeps_statements_and_closes_every_session(self):
        from services import databricks_openivm as ivm
        executor = Mock(statements=[{'sql':'x', 'started_at_ms':1}])
        connection = Mock(engine='databricks-openivm', namespace='cat.xt', statements=[])
        failure = RuntimeError('warehouse rejected the statement')
        with patch.object(ivm,'SqlExecutor',return_value=executor), patch.object(ivm,'_build_model',side_effect=failure), \
             patch('services.db.get_db'), self.assertRaises(RuntimeError) as caught:
            module.build_databricks_openivm(connection, {'a':'SELECT 1', 'b':'SELECT id FROM cat.xt.a'},
                                            {'plan_id':'p', 'source_configuration':{}, 'schemas':{}}, {}, True, 4)
        self.assertIs(caught.exception, failure)
        self.assertEqual(connection.statements, executor.statements)
        executor.close.assert_called_once()

    def test_enzyme_workers_use_their_own_sessions_in_dependency_order(self):
        queries = {'a':'SELECT 1 AS x', 'b':'SELECT x FROM cat.xt.a', 'c':'SELECT 2 AS x'}
        sessions, statements = [], []

        def worker():
            session = Mock(engine='databricks-enzyme', namespace='cat.xt')
            session.execute.side_effect = statements.append
            sessions.append(session)
            return session

        connection = Mock(engine='databricks-enzyme', namespace='cat.xt')
        connection.worker.side_effect = worker
        state = {}
        durations = module.build(connection, queries, state, initial=True, threads=2)
        self.assertEqual(list(durations), ['a','b','c'])
        connection.execute.assert_not_called()
        create = {name:f'CREATE MATERIALIZED VIEW `cat`.`xt`.`{name}` REFRESH POLICY AUTO AS {query}' for name, query in queries.items()}
        self.assertEqual(sorted(statements), sorted(create.values()))
        self.assertLess(statements.index(create['a']), statements.index(create['b']))
        self.assertIn(len(sessions), (1, 2))
        for session in sessions:
            session.close.assert_called_once()
        self.assertEqual({m['refresh_policy'] for m in state['materializations'].values()}, {'AUTO'})
        del statements[:]
        module.build(connection, queries, state, threads=2)
        self.assertEqual(sorted(statements), [f'REFRESH MATERIALIZED VIEW `cat`.`xt`.`{name}`' for name in 'abc'])

    def test_worker_session_shares_the_statement_record_and_namespace(self):
        from services import databricks_enzyme_sources as src
        connection = object.__new__(module.Connection)
        connection.engine, connection.catalog, connection.schema = 'databricks-enzyme', 'cat', 'xt'
        connection.timeout, connection.statements, connection.phase = 123, [], 'maintenance'
        connection.handle = Mock()
        handle = Mock()
        handle.cursor.return_value.description = None
        with patch.object(src,'open_connection',return_value=handle) as opened:
            session = connection.worker()
        opened.assert_called_once_with(123)
        self.assertIs(session.statements, connection.statements)
        self.assertEqual([(s['sql'], s['phase']) for s in connection.statements],
                         [("SET TIME ZONE 'UTC'", 'setup'), ('USE `cat`.`xt`', 'setup')])
        self.assertEqual(session.phase, 'maintenance')
        connection.handle.cursor.assert_not_called()
        session.close()
        handle.close.assert_called_once()
        connection.handle.close.assert_not_called()

    def test_local_models_share_one_driver_and_release_children_after_commit(self):
        for engine in ('spark', 'spark-openivm'):
            for fail in (False, True):
                with self.subTest(engine=engine, fail=fail):
                    connection = module.Connection.__new__(module.Connection)
                    connection.engine, connection.schema, connection.catalog = engine, 'xt', None
                    connection.livy_url, connection.timeout = 'http://local:8998', 123
                    connection.handle = Mock()
                    connection.handle.handle.get_session_id.return_value = '42'
                    connection.statements, connection.phase = [], 'maintenance'
                    queries = {'child':'SELECT * FROM xt.a', 'a':'SELECT 1 AS id', 'b':'SELECT 2 AS id'}
                    roots = threading.Barrier(2, timeout=5)
                    child = threading.Event()
                    state = {}

                    def execute(client, sql, timeout_s):
                        self.assertEqual((client.base_url, client.session_id, timeout_s), (connection.livy_url, '42', 123))
                        self.assertTrue(sql.startswith('IVM_DS_PARALLEL\n'))
                        name = sql.split('`')[1]
                        if name == 'child':
                            self.assertIn('a', state['materializations'])
                            child.set()
                        else:
                            roots.wait()
                            if name == 'a' and fail:
                                raise RuntimeError('parent failed')
                            if name == 'b' and not fail:
                                self.assertTrue(child.wait(5))
                        return {'output':{'data':{'application/json':{'data':[]}}}}

                    with patch.object(module.LivyClient, 'execute', execute):
                        if fail:
                            with self.assertLogs(level='ERROR'), self.assertRaisesRegex(RuntimeError, 'parent failed'):
                                module.build(connection, queries, state, threads=8)
                            self.assertFalse(child.is_set())
                        else:
                            self.assertEqual(list(module.build(connection, queries, state, threads=8)), list(queries))
                    self.assertCountEqual([s['model_id'] for s in connection.statements], ['a','b'] if fail else queries.keys())
                    connection.handle.close.assert_not_called()

    def test_parallel_preflight_excludes_only_check_only_wall_time(self):
        # Checks [0,4], [1,6], [8,10]; maintenance [4,7], [6,9], [10,11].
        self.assertEqual(module.preflight_only_seconds([(0,4,7), (1,6,9), (8,10,11)]), 5)

    def test_constant_metadata_waits_for_declared_snapshot_parents(self):
        from services.extended_tpcds import pipeline
        mapping = pipeline.mapping()
        graph = module.model_graph({n:'SELECT 1' for n in mapping}, 'xt', mapping)
        completed = set()
        while graph.is_active():
            ready = graph.get_ready()
            if 'meta_ingestion' in ready:
                self.assertTrue(set(mapping['meta_ingestion']['parent_models'].split(';')) <= completed)
            completed.update(ready)
            graph.done(*ready)

    def test_batches_record_and_pin_model_concurrency(self):
        def built(connection, queries, state, **options):
            state.setdefault('materializations', {})['m'] = {'classification':'incremental'}
            return {'m':0.1}

        for engine, setting, expected in (('databricks-enzyme', '', 3), ('spark', '', 8),
                                          ('spark-openivm', '30', 8), ('spark-openivm', '1', 1),
                                          ('fabric-jvm-35', '', 8), ('fabric-openivm-jvm-35', '1', 1)):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); manifest = root/'manifest.json'
                manifest.write_text(json.dumps({'plan_id':'p', 'source_configuration':{}}))
                connection = Mock(engine=engine, namespace='cat.xt', compute={'id':'w'}, statements=[])
                connection.execute.return_value = [[0]]
                with patch.object(module,'Connection',return_value=connection), patch.object(module,'queries',return_value={'m':'SELECT 1'}), \
                     patch('services.extended_tpcds.pipeline.mapping',return_value={'m':{'parent_models':''}}), \
                     patch.object(module,'replay',return_value=0.0) as replay, patch.object(module,'build',side_effect=built) as build, \
                     patch('services.extended_tpcds_profile.BatchProfile') as profile:
                    profile.return_value.finish.return_value = {}
                    with patch.dict(os.environ, {'DATABRICKS_DBT_THREADS':'3','SPARK_DBT_THREADS':setting}):
                        result = module.run_batch(engine, 1, manifest, root, {})
                    self.assertEqual(result['model_concurrency'], expected)
                    # The fixture has no sources; collection reports, never fails the batch.
                    self.assertTrue(result['source_input_rows']['status'].startswith('error:KeyError'))
                    self.assertEqual(build.call_args.kwargs['threads'], expected)
                    if engine.startswith('fabric-'):
                        connection.start_workers.assert_called_once_with(expected)
                    else:
                        connection.start_workers.assert_not_called()
                    replay.reset_mock()
                    with patch.dict(os.environ, {'DATABRICKS_DBT_THREADS':'4','SPARK_DBT_THREADS':'4'}):
                        with self.assertRaisesRegex(ValueError, 'model concurrency changed'):
                            module.run_batch(engine, 2, manifest, root, {})
                        replay.assert_not_called()

    def test_source_input_rows_use_history_remotely_and_the_delta_log_locally(self):
        c = Mock(engine='databricks-enzyme', namespace='cat.ns')
        c.execute.side_effect = [[[7, 'ts']], [[8, 't', None, None, 'WRITE', {}, None, None, None, 7, 'S', True,
                                                {'numOutputRows': '4', 'numFiles': '1'}], [7] + [None] * 12]]
        self.assertEqual(module._source_version(c, 'src'), 7)
        self.assertEqual(module._source_input_rows(c, 'src', 7)['rows_added'], 4)
        self.assertEqual([call.args[0] for call in c.execute.call_args_list],
                         ['DESCRIBE HISTORY `cat`.`ns`.`src` LIMIT 1', 'DESCRIBE HISTORY `cat`.`ns`.`src`'])
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder)/'_delta_log').mkdir()
            (Path(folder)/'_delta_log'/f'{0:020d}.json').write_text(json.dumps(
                {'add': {'path': 'a', 'dataChange': True, 'stats': '{"numRecords": 3}'}}))
            with patch.object(module, '_delta_location', return_value=folder) as location:
                c = Mock(engine='spark')
                self.assertEqual(module._source_version(c, 'src'), 0)
                self.assertEqual(module._source_input_rows(c, 'src', -1)['rows_added'], 3)
                location.assert_called_with(c, '`src`')

    def test_all_model_queries_translate_to_spark(self):
        import sqlglot
        from services.extended_tpcds import pipeline

        root=Path(__file__).parents[3]/'workloads/extended-tpcds'
        config = {'report_date': '2002-12-31', 'history_months': 12}
        count=0
        hinted=[]
        for p in (root/'models').glob('*.sql'):
            sql = pipeline.render_model(p.stem, config)
            with self.subTest(model=p.stem):
                translated=module.translate(sql)
                sqlglot.parse_one(translated,read='spark')
                if '/*+ MERGE(m) */' in module.full_recompute_query(translated):
                    hinted.append(p.stem)
            count+=1
        self.assertEqual(count,98)
        expected = {'fact_engagement_status_'+kind+'_'+window+suffix
                    for kind in ('active','evaluated','channel_eligibility')
                    for window in ('daily','7d_rolling','28d_rolling')
                    for suffix in ('','_hist_12m')}
        self.assertEqual(set(hinted),expected)


if __name__=='__main__':unittest.main()
