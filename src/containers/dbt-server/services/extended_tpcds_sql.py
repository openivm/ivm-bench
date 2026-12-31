"""SQL-engine execution of the immutable IVM-DS row-image plan.

The workload owns ordering, checkpoints and validation. Connections own dialect,
remote file placement and engine materialization commands.
"""
import copy
import json
import logging
import hashlib
import os
import threading
import time
from contextlib import ExitStack
from graphlib import TopologicalSorter
from pathlib import Path

import sqlglot
from sqlglot import exp
from services.spark_compiler_dialect import CompilerSpark
from services.spark_openivm_sources import LivyClient
from services.livy_driver_sessions import DriverSessions, Worker

from services.compiler_bench.engines import _verify_probe
from services import source_input_rows

LOCAL_DELTA_ENGINES = ('spark', 'spark-openivm')
SQL_ENGINES = ("spark", "spark-openivm", "fabric-jvm-35", "fabric-openivm-jvm-35",
               "databricks-enzyme", "databricks-openivm")


def identifier(name):
    return '.'.join('`' + part.replace('`', '``') + '`' for part in name.split('.'))


def translate(sql, relations=None):
    tree = sqlglot.parse_one(sql, read='duckdb')
    # Spark requires a literal interval and has a separate null-on-error parser.
    for interval in tree.find_all(exp.Interval):
        value = interval.this
        sign = 1
        while isinstance(value, (exp.Paren, exp.Neg)):
            if isinstance(value, exp.Neg):
                sign *= -1
            value = value.this
        if isinstance(value, exp.Literal) and not value.is_string:
            interval.set('this', exp.Literal.string(str(sign*int(value.this))))
        elif not isinstance(value, exp.Literal):
            interval.replace(exp.Mul(this=interval.this.copy(), expression=exp.Interval(this=exp.Literal.string('1'), unit=interval.args['unit'].copy())))
    for function in list(tree.find_all(exp.Anonymous)):
        if function.name.upper() == 'TRY_STRPTIME':
            source, pattern = function.expressions
            if not isinstance(pattern, exp.Literal) or pattern.this != '%Y%m%d':
                raise ValueError('unsupported workload timestamp format')
            function.replace(exp.Anonymous(this='TRY_TO_TIMESTAMP', expressions=[source.copy(), exp.Literal.string('yyyyMMdd')]))
    for kind in tree.find_all(exp.DataType):
        if kind.this in (exp.DataType.Type.TIMESTAMP, exp.DataType.Type.TIMESTAMPNTZ):
            # The workload uses one UTC clock and LTZ source timestamps. Keep
            # casts on that same representation instead of emitting Spark NTZ.
            kind.set('this', exp.DataType.Type.TIMESTAMPTZ)
    # Scope-aware traversal keeps CTE names and aliases local to their query.
    from sqlglot.optimizer.scope import traverse_scope
    for scope in traverse_scope(tree):
        for _, source in scope.sources.items():
            if isinstance(source, exp.Table) and source.name in (relations or {}):
                replacement = sqlglot.to_table(identifier(relations[source.name]), dialect='spark')
                for key in ('this', 'db', 'catalog'):
                    source.set(key, replacement.args.get(key))
    return tree.sql(dialect=CompilerSpark)


class Connection:
    validation_livy = None
    driver = None

    def __init__(self, engine, directory, manifest, options, *, initialize=False, validation=False):
        self.engine = engine
        self.schemas = manifest.get('schemas', {})
        self.timeout = options.get('validation_timeout_s',14400) if validation else options['statement_timeout_s']
        self.schema = 'xt_' + manifest['plan_id'] + '_' + engine.replace('-', '_') + '_' + str(os.environ.get('DATABRICKS_EXPERIMENT_ID') or os.environ.get('FABRIC_RUN_ID') or 'local').replace('-', '_')
        self.remote_root = str(directory)
        self.statements = []
        self.compute = {'status':'not_applicable'}
        if engine.startswith('databricks-'):
            from services import databricks_enzyme_sources as src
            self.catalog = src.CATALOG
            try:
                self.compute = src.warehouse_settings()
            except Exception as error:
                self.compute = {'status':'unavailable', 'error_type':type(error).__name__}
            if options.get('databricks_require_serverless') and self.compute.get('enable_serverless_compute') is not True:
                raise ValueError('Verified serverless SQL warehouse required for this Databricks benchmark: '+str(self.compute))
            self.handle = src.open_connection(self.timeout)
            if initialize:
                ws = src._workspace_client()
                src._ensure_cache_schema(ws)
                self.remote_root = src._cache_volume_root() + '/extended-tpcds/' + manifest['plan_id']
                src._sync_dir(ws, directory, self.remote_root)
            else:
                self.remote_root = src._cache_volume_root() + '/extended-tpcds/' + manifest['plan_id']
        else:
            from dbt.adapters.fabricspark.credentials import FabricSparkCredentials
            from dbt.adapters.fabricspark.connections import FabricSparkConnectionManager
            from dbt.adapters.contracts.connection import Connection as DbtConnection
            from services.dbt_runner import _inject_fabric_resolved, load_profile
            if engine.startswith('fabric-'):
                from services import fabric
                if initialize:
                    fabric.provision_run(openivm='openivm' in engine, enable_schemas=True)
                    fabric._azcopy(directory, 'Files/extended-tpcds/' + manifest['plan_id'] + '/plan', fabric.resolve_cache_lakehouse())
                self.remote_root = fabric.onelake_abfss('Files/extended-tpcds/' + manifest['plan_id'] + '/plan', fabric.resolve_cache_lakehouse())
            env = os.environ.copy()
            _inject_fabric_resolved(env)
            values = load_profile(engine, env)
            values = {k:v for k,v in values.items() if k not in ('type','threads')}
            values.update(statement_timeout=int(self.timeout), reuse_session=True)
            if engine.startswith('fabric-'):
                # Bootstrap in the existing default schema before creating the
                # isolated workload namespace on this schema-enabled lakehouse.
                values['schema'] = 'dbo'
                # Concurrent models share the cores, as on the local engines.
                values['spark_config']['conf']['spark.scheduler.mode'] = 'FAIR'
            credentials = FabricSparkCredentials.from_dict(values)
            dbt_connection = DbtConnection(type='fabricspark', name='extended-tpcds', credentials=credentials)
            self.handle = FabricSparkConnectionManager.open(dbt_connection).handle
            if engine in LOCAL_DELTA_ENGINES:
                self.livy_url = credentials.livy_url
                if validation:
                    self.validation_livy = self._borrow_livy()
            elif not validation:
                self.driver = DriverSessions(self.handle.handle, self.timeout)
            self.catalog = values['lakehouse'] if engine.startswith('fabric-') else None
        self.execute("SET TIME ZONE 'UTC'")
        if initialize:
            self.execute('CREATE SCHEMA ' + identifier(self.namespace))
        self._enter_namespace()

    def _enter_namespace(self):
        self.use(self.namespace)
        if self.engine == 'fabric-openivm-jvm-35':
            # Fabric owns the catalog location under Tables/<schema>. The
            # unqualified MV commands must write that same managed Delta path.
            from services import fabric
            self.execute('SET spark.openivm.managedTablesRoot='+fabric.onelake_abfss('Tables/'+self.schema))
            self.execute('SET spark.openivm.catalogPreservesColumnCase=true')

    @property
    def namespace(self):
        return (self.catalog + '.' if self.catalog else '') + self.schema

    def use(self, schema):
        self.execute('USE ' + identifier(schema))

    def _borrow_livy(self):
        # Keep the adapter as session owner. Do not reconnect or open a second JVM.
        client = LivyClient(self.livy_url)
        client.session_id = self.handle.handle.get_session_id()
        if not client.session_id:
            raise RuntimeError('The local Spark connection has no live Livy session ID')
        return client

    def start_workers(self, threads):
        """Give Fabric's ``worker()`` sessions threads in this session's Spark driver."""
        self.driver.start(threads)

    def worker(self):
        """Isolate model/phase and cursor state; share the statement log."""
        session = copy.copy(self)
        if self.engine in LOCAL_DELTA_ENGINES:
            # Borrow the exact driver, never attach by file or open another
            # JVM against the same RocksDB catalog.
            session.handle = self._borrow_livy()
            return session
        if self.driver is not None:
            session.handle, session.driver = self.driver.worker(), None
        else:
            from services import databricks_enzyme_sources as src
            session.handle = src.open_connection(self.timeout)
        session.phase, session.model_id = 'setup', None
        session.execute("SET TIME ZONE 'UTC'")
        session._enter_namespace()
        session.phase = getattr(self, 'phase', 'setup')
        return session

    def execute(self, sql):
        start = time.monotonic()
        record = {'sql':sql, 'status':'failed', 'phase':getattr(self,'phase','setup'),
                  'model_id':getattr(self,'model_id',None), 'started_at_ms':time.time()*1000}
        try:
            if self.validation_livy is not None or isinstance(self.handle, LivyClient):
                client = self.validation_livy if self.validation_livy is not None else self.handle
                code = sql if self.validation_livy is not None else 'IVM_DS_PARALLEL\n' + sql
                result = client.execute(code, timeout_s=self.timeout)
                rows = result['output']['data']['application/json']['data']
                record['status'] = 'completed'
                return rows
            cursor = self.handle.cursor()
            try:
                cursor.execute(sql)
                if self.engine.startswith('databricks-'):
                    record['query_id'] = cursor.query_id
                elif isinstance(cursor, Worker):
                    # Excludes the wait for Livy, unlike duration_s.
                    record['driver_duration_s'] = cursor.seconds
                rows = [list(r) for r in cursor.fetchall()] if cursor.description else []
            finally:
                # The Livy adapter returns its connection wrapper as the cursor;
                # only independent DB-API cursors are owned by this statement.
                if cursor is not self.handle:
                    cursor.close()
            record['status'] = 'completed'
            return rows
        except Exception as error:
            record['error'] = str(error)
            logging.exception('IVM-DS %s SQL failed: %s', self.engine, sql)
            raise
        finally:
            record['duration_s'] = time.monotonic() - start
            self.statements.append(record)

    def diagnose_failure(self):
        diagnostics = {'catalog': 'SHOW TABLES IN '+identifier(self.namespace)}
        if self.engine == 'databricks-enzyme':
            namespace = self.namespace.replace("'", "''")
            diagnostics['deletion audit'] = (
                "SELECT CAST(event_time AS STRING), service_name, action_name, user_identity.email, "
                "request_params['full_name_arg'], user_agent FROM system.access.audit "
                "WHERE event_date >= date_sub(current_date(), 1) "
                "AND event_time >= current_timestamp() - INTERVAL 2 HOURS "
                f"AND contains(to_json(request_params), '{namespace}') "
                "AND lower(action_name) RLIKE 'delete|drop|create' ORDER BY event_time"
            )
        for label, sql in diagnostics.items():
            try:
                logging.error('IVM-DS %s %s after failure: %s', self.engine, label, self.execute(sql))
            except Exception:
                logging.exception('Could not inspect workload %s', label)

    def parquet(self, image, table):
        # Paths come from the checksum-verified local manifest, never SQL text.
        path = self.remote_root.rstrip('/') + '/' + image['path']
        relation = 'parquet.`' + path.replace('`','``') + '`'
        # DuckDB's unzoned Parquet timestamps infer as Spark TIMESTAMP_NTZ.
        # The workload clock is UTC; normalize the representation on every read
        # so sources, mutation guards and references use the supported LTZ type.
        columns = [f'CAST({identifier(name)} AS TIMESTAMP_LTZ) AS {identifier(name)}'
                   if kind.startswith('TIMESTAMP') else identifier(name)
                   for name, kind in self.schemas[table].items()]
        return '(SELECT ' + ', '.join(columns) + ' FROM ' + relation + ')'

    def close(self):
        if self.driver is not None:
            self.driver.close()
        self.handle.close()


def replay(connection, manifest, directory, batch_num):
    """Apply one batch's source images; return seconds spent in integrity checks."""
    from services.extended_tpcds import mutations
    guard = 0.0
    started = time.monotonic()
    images = manifest['initial'].values() if batch_num == 1 else (
        image for op in manifest['batches'][batch_num-2]['operations']
        for image in (op['before'], op['after']) if image)
    for image in images:
        if mutations.file_checksum(directory / image['path']) != image['sha256']:
            raise ValueError('source image checksum mismatch: ' + image['path'])
    guard += time.monotonic() - started
    # Month-partitioned event feeds let retention deletes drop whole files.
    partitions = manifest.get('settings', {}).get('source_partitions', {})
    if batch_num == 1:
        for table, image in manifest['initial'].items():
            properties = "'delta.enableChangeDataFeed'='true'"
            if connection.engine.startswith("databricks-"):
                properties += ", 'delta.enableRowTracking'='true'"
            layout = f" PARTITIONED BY ({', '.join(map(identifier, partitions[table]))})" if table in partitions else ''
            connection.execute(f"CREATE TABLE {identifier(table)} USING DELTA{layout} TBLPROPERTIES ({properties}) AS SELECT * FROM {connection.parquet(image, table)}")
        return guard
    for operation in manifest['batches'][batch_num-2]['operations']:
        table = operation['table']
        if table not in manifest['schemas']:
            raise ValueError('unknown source: ' + table)
        target = identifier(table)
        before, after = operation['before'], operation['after']
        retention = operation.get('retention')
        if retention:
            # A retention delete is a predicate on the partition column, so Delta
            # removes whole files; the guard checks it matches the before image.
            month = str(retention['through'])
            if [retention['column']] != partitions.get(table) or not (len(month) == 6 and month.isdigit()):
                raise ValueError('invalid retention delete: ' + table)
            retained = f"{identifier(retention['column'])} <= '{month}'"
        started = time.monotonic()
        if before:
            expected = connection.parquet(before, table)
            actual = (f'SELECT * FROM {target} WHERE {retained}' if retention else
                      f'SELECT * FROM {target} WHERE _source_row_id IN (SELECT _source_row_id FROM {expected})')
            mismatch = int(connection.execute(f'SELECT count(*) FROM ((SELECT * FROM {expected} EXCEPT ALL {actual}) UNION ALL ({actual} EXCEPT ALL SELECT * FROM {expected}))')[0][0])
            if mismatch:
                raise ValueError('before-image mismatch: ' + table)
        guard += time.monotonic() - started
        if operation['kind'] == 'delete' and retention:
            connection.execute(f'DELETE FROM {target} WHERE {retained}')
        elif operation['kind'] == 'delete':
            connection.execute(f'DELETE FROM {target} WHERE _source_row_id IN (SELECT _source_row_id FROM {connection.parquet(before, table)})')
        elif operation['kind'] == 'update':
            connection.execute(f'MERGE INTO {target} t USING {connection.parquet(after, table)} a ON t._source_row_id=a._source_row_id WHEN MATCHED THEN UPDATE SET *')
        elif operation['kind'] == 'insert':
            connection.execute(f'INSERT INTO {target} SELECT * FROM {connection.parquet(after, table)}')
        else:
            raise ValueError('unknown source operation')
        started = time.monotonic()
        duplicates = int(connection.execute(f'SELECT count(*)-count(DISTINCT _source_row_id) FROM {target}')[0][0])
        guard += time.monotonic() - started
        if duplicates:
            raise ValueError('duplicate source IDs: ' + table)
    return guard


def queries(manifest, options, namespace):
    from services.extended_tpcds import pipeline
    names = pipeline.selected_models()
    relations = {name:namespace+'.'+name for name in [*manifest['schemas'], *names]}
    return {name:translate(pipeline.render_model(name, manifest['source_configuration'], options['query_cohort']), relations) for name in names}


def full_recompute_query(query):
    """Keep the two grouped fact branches out of Spark's broadcast exchange."""
    from sqlglot.optimizer.scope import Scope, traverse_scope

    def grouped_branch(scope, relation):
        branch = scope.sources.get(relation.alias_or_name)
        while isinstance(branch, Scope) and isinstance(branch.expression, exp.Select):
            select = branch.expression
            if select.args.get('group'):
                return True
            source = select.args.get('from_')
            if source is None or select.args.get('joins'):
                break
            branch = branch.sources.get(source.this.alias_or_name)
        return False

    tree = sqlglot.parse_one(query, read='spark')
    for scope in traverse_scope(tree):
        select = scope.expression
        source = select.args.get('from_')
        if not source or not grouped_branch(scope, source.this):
            continue
        for join in select.args.get('joins', []):
            right = join.this
            if right.alias and grouped_branch(scope, right):
                # These aggregates exceed Spark's 8 GiB broadcast limit at
                # SF100. Leave small lookup/affected-partition joins alone.
                hint = select.args.get('hint') or exp.Hint(expressions=[])
                hint.append('expressions', exp.JoinHint(this='MERGE', expressions=[exp.to_table(right.alias)]))
                select.set('hint', hint)
    return tree.sql(dialect=CompilerSpark)


def model_graph(model_queries, namespace, mapping=None):
    """Include declared ordering edges (e.g. constant meta_ingestion) as well as SQL reads."""
    relations = {namespace+'.'+name:name for name in model_queries}
    graph = TopologicalSorter()
    for name, query in model_queries.items():
        tables = {'.'.join(part.name for part in t.parts)
                  for t in sqlglot.parse_one(query, read='databricks').find_all(exp.Table)}
        parents = {relations[table] for table in tables if table in relations} - {name}
        if mapping is not None:
            parents.update(filter(None, mapping[name]['parent_models'].split(';')))
            if not parents <= model_queries.keys():
                raise ValueError(f'Missing parents of {name}: {sorted(parents - model_queries.keys())}')
        graph.add(name, *parents)
    graph.prepare()
    return graph


def preflight_only_seconds(windows):
    """Subtract wall time with a check in flight but no concurrent maintenance."""
    events = []
    for start, checked, end in windows:
        events.extend(((start, 1, 0), (checked, -1, 1), (end, 0, -1)))
    checks = writes = 0
    previous = total = 0.0
    for now, check_delta, write_delta in sorted(events):
        if checks and not writes:
            total += now - previous
        checks += check_delta
        writes += write_delta
        previous = now
    return total


def build(connection, model_queries, state, *, initial=False, reference=False, fallback_policy='table',
          threads=1, preflight_s=None, preflight_windows=None, graph=None):
    """Build or refresh every model and return its maintenance seconds.

    The strict eligibility check and the removal of its stub are harness
    work, not model maintenance: their seconds go to ``preflight_s`` and are
    left out of the returned durations.
    """
    policy = ' '.join(os.environ.get('DATABRICKS_REFRESH_POLICY','AUTO').upper().split())
    if connection.engine == 'databricks-enzyme' and policy not in ('AUTO','INCREMENTAL','INCREMENTAL STRICT','FULL'):
        raise ValueError('invalid Databricks refresh policy')
    materializations = state.setdefault('materializations', {})
    durations = {}

    def build_model(connection, name):
        query = model_queries[name]
        connection.model_id = name
        started = time.monotonic()
        target = identifier(connection.namespace+'.'+name) if connection.engine.startswith('databricks-') and not reference else identifier(name)
        maintained = not reference and ('openivm' in connection.engine or connection.engine == 'databricks-enzyme')
        previous = materializations.get(name,{})
        if maintained:
            if connection.engine == 'databricks-openivm':
                raise ValueError('Databricks OpenIVM must use the compiled SQL maintenance path')
            if initial:
                if connection.engine == 'databricks-enzyme':
                    clause = ' REFRESH POLICY '+policy
                elif previous.get('classification') == 'incremental' and not previous.get('preflight',{}).get('tie_dependent'):
                    # Strict runs must stay incremental: the engine rejects any
                    # runtime full refresh instead of silently running one. It
                    # also rejects a definition whose rows depend on how ties
                    # order, which the check reports, so that one stays AUTO.
                    clause = ' REFRESH POLICY INCREMENTAL STRICT'
                else:
                    clause = ''
                connection.execute(f'CREATE MATERIALIZED VIEW {target}{clause} AS {query}')
            else:
                if connection.engine == 'databricks-enzyme' and previous.get('refresh_policy',policy) != policy:
                    raise ValueError('Databricks refresh policy changed during the run')
                connection.execute(f'REFRESH MATERIALIZED VIEW {target}')
            classification = previous.get('classification','unknown')
            if connection.engine == 'databricks-enzyme':
                previous['refresh_policy'] = policy
        else:
            # Full materializations and independent validation use the same
            # strategy; compiler input and incremental helper joins stay intact.
            query = full_recompute_query(query)
            if initial:
                connection.execute(f"CREATE TABLE {target} USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS {query}")
            else:
                # Keep identity so maintained consumers see source changes.
                connection.execute(f'INSERT OVERWRITE {target} {query}')
            classification = 'full'
        return time.monotonic() - started, {**previous,'kind':'materialized_view' if maintained else 'table', 'classification':classification}

    def check_model(connection, name):
        connection.model_id = name
        started = time.monotonic()
        phase, connection.phase = getattr(connection,'phase','setup'), 'eligibility_preflight'
        try:
            raw = connection.execute(f'EXPLAIN CREATE MATERIALIZED VIEW {identifier(name)} AS {model_queries[name]}')[0][0]
        finally:
            connection.phase = phase
            if preflight_s is not None:
                preflight_s[name] = time.monotonic() - started
        verdict = json.loads(raw)
        required = {'eligible','source_tables','refresh_type_name','compile_refresh_type_name','reason'}
        if (not required <= verdict.keys() or not isinstance(verdict.get('eligible'),bool)
                or not isinstance(verdict.get('source_tables'),list)):
            raise ValueError('incomplete incremental eligibility verdict for '+name)
        static = not verdict['source_tables'] and verdict['compile_refresh_type_name'] not in ('COMPILE_FAILED','UNKNOWN','',None)
        if not verdict['eligible'] and not static:
            raise ValueError(f"{name} is not incrementalizable: {verdict['refresh_type_name']} ({verdict['reason']})")
        return {'preflight':verdict,'classification':'incremental' if verdict['eligible'] else 'static'}

    def publish(name, built):
        durations[name], materializations[name] = built

    def run(step, record, order, settings=()):
        if threads == 1 and graph is None:
            for setting in settings:
                connection.execute(f'SET {setting}=true')
            try:
                for name in model_queries:
                    record(name, step(connection, name))
            finally:
                for setting in settings:
                    connection.execute(f'SET {setting}=false')
            return
        # The coordinator records a model before its dependants start.
        from services.databricks_openivm import run_graph
        workers, sessions = threading.local(), []

        def run_model(name):
            if not hasattr(workers, 'session'):
                workers.session = connection.worker()
                sessions.append(workers.session)
                for setting in settings:
                    workers.session.execute(f'SET {setting}=true')
            return step(workers.session, name)
        try:
            run_graph(order(), threads, run_model, record)
        finally:
            with ExitStack() as closing:
                for session in sessions:
                    closing.callback(session.close)

    if (initial and not reference and fallback_policy == 'strict'
            and connection.engine in ('spark-openivm','fabric-openivm-jvm-35')):
        # Check every model before the first one is built. A check that shares
        # the workers with the builds delays them, and that wait cannot be
        # taken out of the maintenance time afterwards.
        checking = time.monotonic()
        phase, connection.phase = getattr(connection,'phase','setup'), 'eligibility_preflight'
        try:
            # With stand-ins on, EXPLAIN registers an empty table under the
            # model's name, which the checks of the models that read it resolve.
            # An engine that always registers one ignores the setting.
            run(check_model, materializations.__setitem__, lambda: model_graph(model_queries, connection.namespace),
                settings=('spark.openivm.explain.standIns',))
        finally:
            try:
                # Initialization owns a fresh namespace; remove the stubs before
                # registering the actual MVs under the same names.
                for name in model_queries:
                    dropping = time.monotonic()
                    connection.execute(f'DROP TABLE IF EXISTS {identifier(name)}')
                    if preflight_s is not None and name in preflight_s:
                        preflight_s[name] += time.monotonic() - dropping
            finally:
                connection.phase = phase
                checked = time.monotonic()
                if preflight_windows is not None:
                    preflight_windows.append((checking, checked, checked))
    run(build_model, publish, lambda: graph if graph is not None else model_graph(model_queries, connection.namespace))
    connection.model_id = None
    return {name:durations[name] for name in model_queries}


def build_databricks_openivm(connection, model_queries, manifest, state, initial, threads=1):
    from services import databricks_openivm as ivm
    from services.db import DB_LOCK, get_db
    run_id = 'extended-tpcds-' + manifest['plan_id']
    with DB_LOCK:
        db = get_db()
        db.execute("INSERT OR IGNORE INTO runs(run_id,engine,scale_factor,created_at) VALUES (?,?,?,datetime('now'))", (run_id,connection.engine,manifest['source_configuration'].get('base_scale_factor',0)))
        db.commit()
        db.close()
    known = {connection.namespace+'.'+name:ivm.physical(connection.namespace+'.'+name) for name in model_queries}
    known.update({connection.namespace+'.'+name:connection.namespace+'.'+name for name in manifest['schemas']})
    by_relation = {connection.namespace+'.'+name:'model.extended_tpcds.'+name for name in model_queries}
    models = state.setdefault('models', {})
    materializations = state.setdefault('materializations', {})
    metadata = ivm.BatchMetadata()
    database, schema = connection.namespace.split('.')
    # TEMP views belong to a SQL session, so every worker owns one.
    workers, executors = threading.local(), []
    durations = {}

    def run_model(name):
        if not hasattr(workers, 'executor'):
            workers.executor = ivm.SqlExecutor()
            executors.append(workers.executor)
        uid = by_relation[connection.namespace+'.'+name]
        node = {'name':name, 'database':database, 'schema':schema, 'compiled_code':model_queries[name]}
        started = time.monotonic()
        workers.executor.model_id = uid
        saved = ivm._build_model(workers.executor, metadata, uid, node, known, models, by_relation, run_id, initial, {'compiler_client_s':0})
        return saved, time.monotonic()-started

    def publish(name, built):
        # Dependants read this model's state and Delta version only after here.
        uid = by_relation[connection.namespace+'.'+name]
        models[uid], durations[name] = built
        metadata.invalidate_version(known[connection.namespace+'.'+name])
        materializations[name] = {'kind':'compiled_sql', 'classification':'full' if models[uid]['refresh_type']==3 else 'incremental', 'refresh_type_name':models[uid].get('refresh_type_name')}

    try:
        ivm.run_graph(model_graph(model_queries, connection.namespace), threads, run_model, publish)
        return {name:durations[name] for name in model_queries}
    finally:
        connection.statements.extend(sorted((s for executor in executors for s in executor.statements), key=lambda s: s['started_at_ms']))
        with ExitStack() as closing:
            for executor in executors:
                closing.callback(executor.close)


def run_batch(engine, batch_num, manifest_path, work_dir, options):
    manifest = json.loads(manifest_path.read_text())
    work_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = work_dir / 'sql-checkpoint.json'
    state = {'batch_num':0, 'plan_id':manifest['plan_id'], 'options':options, 'dirty':False} if not checkpoint.exists() else json.loads(checkpoint.read_text())
    if state['dirty'] or state['batch_num'] != batch_num-1 or state['plan_id'] != manifest['plan_id'] or state['options'] != options:
        raise ValueError('SQL engine checkpoint is dirty or does not match the requested batch/plan/options')
    connection = Connection(engine, manifest_path.parent, manifest, options, initialize=batch_num==1)
    try:
        if batch_num > 1 and state.get('compute') != connection.compute:
            raise ValueError('compute configuration changed during the run')
        state['compute'] = connection.compute
        if engine.startswith('databricks-'):
            from services.databricks_openivm import model_threads
            threads = model_threads()
        else:
            requested = int(os.environ.get('SPARK_DBT_THREADS') or '8')
            if requested < 1:
                raise ValueError('SPARK_DBT_THREADS must be a positive integer')
            threads = min(8, requested)
        previous_threads = state.get('model_concurrency', threads if engine.startswith('databricks-') else 1)
        if batch_num > 1 and previous_threads != threads:
            raise ValueError('model concurrency changed during the run')
        state['model_concurrency'] = threads
        model_queries = queries(manifest, options, connection.namespace)
        graph = None
        if not engine.startswith('databricks-'):
            from services.extended_tpcds import pipeline
            graph = model_graph(model_queries, connection.namespace, pipeline.mapping())
        from services.extended_tpcds_profile import BatchProfile
        profile = BatchProfile(engine, batch_num, model_queries, connection)
        sql_identity = hashlib.sha256(json.dumps(model_queries,sort_keys=True).encode()).hexdigest()
        if batch_num>1 and state.get('sql_identity') != sql_identity:
            raise ValueError('model definitions changed after initialization')
        state['sql_identity'] = sql_identity
        if engine.startswith('fabric-'):
            connection.start_workers(threads)
        state['dirty'] = True
        checkpoint.write_text(json.dumps(state))
        connection.phase = 'observer'
        inputs_before = source_input_rows.start(manifest, batch_num, lambda table: _source_version(connection, table))
        connection.phase = 'source'
        timed_window_start_ms = int(time.time() * 1000)
        started = time.monotonic()
        guard_s = replay(connection, manifest, manifest_path.parent, batch_num)
        source_s = time.monotonic() - started
        connection.phase = 'maintenance'
        started = time.monotonic()
        preflight_s, windows = {}, []
        if engine == 'databricks-openivm':
            durations = build_databricks_openivm(connection, model_queries, manifest, state, batch_num==1, threads)
        else:
            durations = build(connection, model_queries, state, initial=batch_num==1,
                              fallback_policy=options.get('fallback_policy','table'), threads=threads,
                              preflight_s=preflight_s, preflight_windows=windows, graph=graph)
        elapsed = time.monotonic() - started
        eligibility_s = preflight_only_seconds(windows) if threads > 1 else sum(preflight_s.values())
        model_s = elapsed - eligibility_s
        timed_window_end_ms = int(time.time() * 1000)
        connection.phase = 'observer'
        incremental_models = {name for name, meta in state['materializations'].items()
                              if meta['classification'] == 'incremental'} if options.get('fallback_policy') == 'strict' else set()
        profiling = profile.finish(durations, statements=connection.statements, incremental_models=incremental_models)
        counts = {name:int(connection.execute('SELECT count(*) FROM '+identifier(name))[0][0]) for name in model_queries}
        inputs = source_input_rows.finish(inputs_before, lambda table, version: _source_input_rows(connection, table, version),
                                          'delta_log' if engine in LOCAL_DELTA_ENGINES else 'describe_history')
        state.update(batch_num=batch_num, dirty=False, namespace=connection.namespace)
        checkpoint.write_text(json.dumps(state, indent=2))
        result = {'status':'completed', 'engine':engine, 'batch_num':batch_num, 'plan_id':manifest['plan_id'],
                  'duration_s':model_s, 'model_concurrency':threads, 'source_replay_wall_s_including_guards':source_s,
                  'source_apply_s':source_s-guard_s, 'source_guard_s':guard_s,
                  'eligibility_preflight_s':eligibility_s, 'model_eligibility_preflight_s':preflight_s,
                  'wall_window_start_ms':timed_window_start_ms, 'wall_window_end_ms':timed_window_end_ms,
                  'model_wall_s_including_cli':model_s, 'model_sql_duration_s':durations, 'model_rows':counts,
                  'profiling':profiling, 'source_input_rows':inputs,
                  'compute':connection.compute,
                  'materializations':state['materializations'], 'classification_counts':{kind:sum(m['classification']==kind for m in state['materializations'].values()) for kind in {m['classification'] for m in state['materializations'].values()}},
                  'model_queries':model_queries, 'sql_statements':connection.statements,
                  'source_storage':'delta', 'timing_semantics':'duration_s is model maintenance only (complete SQL commands); source apply, integrity checks and the strict eligibility preflight are reported separately; setup, row counts and validation excluded',
                  'configuration':manifest['source_configuration'], 'options':options}
        (work_dir/f'batch{batch_num}.json').write_text(json.dumps(result, indent=2))
        return result
    except Exception:
        # Diagnostics cannot replace the original error or replay a dirty batch.
        connection.diagnose_failure()
        raise
    finally:
        (work_dir/f'sql-batch{batch_num}.json').write_text(json.dumps(connection.statements, indent=2))
        connection.close()


def _source_version(connection, table):
    if connection.engine in LOCAL_DELTA_ENGINES:
        return source_input_rows.log_version(_delta_location(connection, identifier(table)))
    return connection.execute('DESCRIBE HISTORY '+_qualified(connection, table)+' LIMIT 1')[0][0]


def _source_input_rows(connection, table, version):
    if connection.engine in LOCAL_DELTA_ENGINES:
        return source_input_rows.delta_log_rows(_delta_location(connection, identifier(table)), version)
    return source_input_rows.history_rows(connection.execute('DESCRIBE HISTORY '+_qualified(connection, table)), version)


def _qualified(connection, table):
    # Fabric's Livy session resolves DESCRIBE HISTORY against the lakehouse
    # default schema, not the session's USE, so name the run's schema.
    return identifier(connection.namespace + '.' + table)


def _delta_location(connection, relation):
    """Local directory of ``relation``'s Delta table; ``'view'`` for a view."""
    from urllib.parse import urlparse
    location = None
    for row in connection.execute('DESCRIBE TABLE EXTENDED ' + relation):
        key = str(row[0]).strip().lower() if row else ''
        if key == 'type' and str(row[1]).strip().upper() == 'VIEW':
            return 'view'
        if key == 'location' and row[1]:
            parsed = urlparse(str(row[1]))
            location = parsed.path if parsed.scheme in ('', 'file') else None
    return location


def _public_output(connection, relation, scratch_schema, name):
    """Local Delta directory holding the rows readers see in ``relation``.

    OpenIVM registers an MV that keeps hidden maintenance columns (or a HAVING
    or top-K filter) as a view over ``<mv>__ivm_data``. That backing table is
    not the public result, so snapshot the view into the scratch schema.
    """
    location = _delta_location(connection, relation)
    if location != 'view':
        return location
    snapshot = identifier(scratch_schema + '.xt_public_' + name)
    connection.execute(f'CREATE TABLE {snapshot} USING DELTA AS SELECT * FROM {relation}')
    location = _delta_location(connection, snapshot)
    return None if location == 'view' else location


def validate_batch(engine, batch_num, manifest_path, work_dir, options):
    manifest = json.loads(manifest_path.read_text())
    state = json.loads((work_dir/'sql-checkpoint.json').read_text())
    if state['dirty'] or state['batch_num'] != batch_num or state['plan_id'] != manifest['plan_id']:
        raise ValueError('validation snapshot does not match the committed batch')
    connection = Connection(engine, manifest_path.parent, manifest, options, validation=True)
    reference = state['namespace'] + '_reference'
    compared = False
    try:
        connection.execute('CREATE SCHEMA '+identifier(reference))
        connection.use(reference)
        for n in range(1,batch_num+1):
            replay(connection, manifest, manifest_path.parent, n)
        model_queries = queries(manifest, options, reference)
        build(connection, model_queries, {}, initial=True, reference=True)
        checks = {}
        for name in model_queries:
            actual = identifier(state['namespace']+'.'+name)
            expected = identifier(reference+'.'+name)
            columns = [(r[0],r[1]) for r in connection.execute('DESCRIBE '+actual) if r[0] and not str(r[0]).startswith('#')]
            # Spark, Fabric and Photon all execute the Spark SQL comparison form.
            probe = _verify_probe(actual, 'SELECT * FROM '+expected, columns,engine='spark')
            checks[name] = int(connection.execute(probe)[0][0])
        compared = True
        result = {'status':'passed' if not any(checks.values()) else 'failed', 'models_checked':len(checks),
                  'differences':checks, 'comparison':'independent source replay and full DAG recomputation on the same engine; EXCEPT ALL; floats rounded to 10 decimals'}
        if engine in LOCAL_DELTA_ENGINES:
            from services.extended_tpcds_crosscheck import compare_delta_outputs
            outputs = {name: _public_output(connection, identifier(state['namespace']+'.'+name), reference, name)
                       for name in model_queries}
            result['cross_engine'] = compare_delta_outputs(manifest, manifest_path, batch_num, options, work_dir, outputs)
            if result['cross_engine']['status'] != 'passed':
                result['status'] = 'failed'
        else:
            result['cross_engine'] = {'status':'not_available', 'reason':'outputs are in remote storage; the same Spark SQL is cross-checked on local Spark engines'}
        return result
    finally:
        try:
            # A timed-out Livy statement may still be executing. Do not queue
            # cleanup SQL behind it and obscure the original failure. Engine
            # teardown owns abandoned reference schemas.
            if compared:
                connection.use(state['namespace'])
                connection.execute('DROP SCHEMA '+identifier(reference)+' CASCADE')
        finally:
            connection.close()


def cleanup(engine, manifest_path, work_dir, options):
    """Drop this engine's isolated schema, including failed partial builds."""
    manifest = json.loads(manifest_path.read_text())
    if engine.startswith('fabric-'):
        from services import fabric
        return fabric.teardown_run()
    connection = Connection(engine, manifest_path.parent, manifest, options)
    try:
        connection.execute('DROP SCHEMA IF EXISTS '+identifier(connection.namespace+'_reference')+' CASCADE')
        if engine == 'spark-openivm':
            from services.extended_tpcds import pipeline
            for name in reversed(pipeline.selected_models()):
                connection.execute('DROP MATERIALIZED VIEW IF EXISTS '+identifier(name))
        connection.execute('DROP SCHEMA IF EXISTS '+identifier(connection.namespace)+' CASCADE')
        return {'status':'ok'}
    finally:
        connection.close()
