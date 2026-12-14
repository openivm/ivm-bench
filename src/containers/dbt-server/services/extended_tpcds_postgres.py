"""IVM-DS on native continuously maintained PostgreSQL-wire engines."""
import hashlib
import io
import json
import os
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import psycopg2
from psycopg2.extras import execute_values
import sqlglot
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sql_catalog import load_sql

ENGINES = ('materialize-emulator', 'risingwave')


class NativePostgres(Postgres):
    class Generator(Postgres.Generator):
        TRANSFORMS = {**Postgres.Generator.TRANSFORMS,
                      exp.TryCast:lambda self,e:self.workload_trycast_sql(e),
                      exp.JSONExtractScalar:lambda self,e:self.jsonextractscalar_sql(e)}
        def workload_trycast_sql(self, expression):
            # Never silently turn a nullable conversion into a throwing CAST.
            return f"TRY_CAST({self.sql(expression, 'this')} AS {self.sql(expression, 'to')})"

        def jsonextractscalar_sql(self, expression):
            path = expression.expression.expressions
            if len(path) != 2 or not isinstance(path[1], exp.JSONPathKey):
                raise ValueError('unsupported workload JSON path')
            key = exp.Literal.string(path[1].this)
            return f"(CAST({self.sql(expression.this)} AS JSONB) ->> {self.sql(key)})"


class RisingWavePostgres(NativePostgres):
    class Generator(NativePostgres.Generator):
        # These workload columns contain compact dates, integer IDs/units or
        # fixed-point price text. Other numeric casts consume typed expressions.
        TEXT_NUMERIC_COLUMNS = {
            'dim_date_id', 'event_second_key', 'purchase_second_key', 'reported_units',
            'catalog_size', 'catalog_price', 'catalog_consumption_multiplier',
            'catalog_average_revenue_per_unit',
        }

        def workload_trycast_sql(self, expression):
            value = self.sql(expression.this)
            target = self.sql(expression.to)
            kind = expression.to.this
            if kind is exp.DataType.Type.BOOLEAN:
                return f"({value} <> 0)"
            columns = {col.name for col in expression.this.find_all(exp.Column)}
            is_text_number = (
                bool(columns & self.TEXT_NUMERIC_COLUMNS)
                or isinstance(expression.this, exp.JSONExtractScalar)
            )
            # Limit the conversion to values representable as RisingWave
            # DECIMAL before any narrowing cast. Generated strings fit this
            # range and never use exponent notation.
            if is_text_number and kind in (exp.DataType.Type.INT, exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE):
                trimmed = f"TRIM({value})"
                value = (f"(CASE WHEN {trimmed} ~ '^[+-]?[0-9]{{1,19}}([.][0-9]{{1,8}})?$' "
                         f"THEN CAST({trimmed} AS DECIMAL) END)")
            if kind in (exp.DataType.Type.INT, exp.DataType.Type.BIGINT):
                bits = 32 if kind is exp.DataType.Type.INT else 64
                return (f"CASE WHEN ROUND({value}) BETWEEN {-2**(bits-1)} AND {2**(bits-1)-1} "
                        f"THEN CAST(ROUND({value}) AS {target}) END")
            # Report-date literals are validated in the experiment config.
            # Remaining casts are typed timestamps/dates, numeric widening,
            # or scalar-to-text conversions.
            return f"CAST({value} AS {target})"


def compact_date(value, engine, *, strict=False):
    year, month, day = (f"SUBSTRING({value}, {start}, {length})"
                        for start, length in ((1, 4), (5, 2), (7, 2)))
    iso_date = f"{year} || '-' || {month} || '-' || {day}"
    if strict:
        # The generator emits these event keys with strftime('%Y%m%d').
        # Parse their ISO spelling without the unsupported two-argument
        # to_timestamp overload and preserve DuckDB's unzoned result.
        return f"CAST({iso_date} AS TIMESTAMP)"
    first = f"{year} || '-' || {month} || '-01'"
    if engine == 'materialize-emulator':
        return f"CASE WHEN {value} ~ '^[0-9]{{8}}$' THEN TRY_CAST({iso_date} AS DATE) END"
    # Build from the first of a valid month. Checking the resulting month
    # rejects impossible dates, including February 29 in non-leap years.
    shifted = f"CAST({first} AS DATE) + (CAST({day} AS INT) - 1) * INTERVAL '1 DAY'"
    return (f"CASE WHEN {value} ~ '^[0-9]{{4}}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$' "
            f"AND {year} <> '0000' THEN CASE WHEN EXTRACT(MONTH FROM ({shifted})) = CAST({month} AS INT) "
            f"THEN CAST(({shifted}) AS DATE) END END")


def render(query, engine):
    from services.extended_tpcds_streaming import lower_first_value_nulls
    tree = sqlglot.parse_one(query, read='duckdb')
    lower_first_value_nulls(tree, engine)
    if engine == 'risingwave':
        for window in tree.find_all(exp.Window):
            if window.args.get('over') and not window.args.get('partition_by') and not window.args.get('alias'):
                # A typed constant represents one partition of all the rows.
                window.set('partition_by', [exp.cast(exp.Literal.number(1), 'INT')])
        for comparison in list(tree.find_all(exp.NullSafeEQ, exp.NullSafeNEQ)):
            # RisingWave parses everything after IS [NOT] DISTINCT FROM as the
            # right operand, so `x IS NOT DISTINCT FROM y AND p` binds as and(y, p).
            if not isinstance(comparison.parent, exp.Paren):
                comparison.replace(exp.Paren(this=comparison.copy()))
    for interval in list(tree.find_all(exp.Interval)):
        if not isinstance(interval.this, exp.Literal):
            unit_interval = exp.Interval(this=exp.Literal.string('1'), unit=interval.args['unit'].copy())
            interval.replace(exp.Paren(this=exp.Mul(this=interval.this.copy(), expression=unit_interval)))
    for function in list(tree.find_all(exp.StrToTime, exp.Anonymous)):
        strict = isinstance(function, exp.StrToTime)
        if strict:
            value, pattern = function.this, function.args['format']
        elif function.name.upper() == 'TRY_STRPTIME':
            value, pattern = function.expressions
        else:
            continue
        if not isinstance(pattern, exp.Literal) or pattern.this != '%Y%m%d':
            raise ValueError('unsupported workload date format')
        value_sql = exp.Paren(this=value.copy()).sql(dialect=NativePostgres)
        function.replace(sqlglot.parse_one(compact_date(value_sql, engine, strict=strict), read='postgres'))
    dialect = RisingWavePostgres if engine == 'risingwave' else NativePostgres
    query = tree.sql(dialect=dialect, identify=True, unsupported_level=sqlglot.ErrorLevel.RAISE)
    if engine == 'risingwave':
        from services.compiler_bench.engines_risingwave import to_risingwave_sql
        query = to_risingwave_sql(query)
    return query


def ident(name):
    return '"'+name.replace('"','""')+'"'


@contextmanager
def connect(engine, timeout):
    materialize = engine == 'materialize-emulator'
    prefix = 'MATERIALIZE' if materialize else 'RISINGWAVE'
    connection = psycopg2.connect(
        host=os.environ.get(prefix+'_HOST', engine),
        port=int(os.environ.get(prefix+'_PORT', '6875' if materialize else '4566')),
        user=os.environ.get(prefix+'_USER', 'materialize' if materialize else 'root'),
        password=os.environ.get(prefix+'_PASSWORD', ''),
        dbname=os.environ.get(prefix+'_DATABASE', 'materialize' if materialize else 'dev'),
        connect_timeout=10)
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            cursor.execute(f"SET statement_timeout = '{int(timeout*1000)}ms'")
            if materialize:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL STRICT SERIALIZABLE')
            else:
                # The 96 maintained views run on one benchmark node; RisingWave's
                # actor-count guardrail sizes production clusters, not this DAG.
                cursor.execute('SET bypass_cluster_limits = true')
        yield connection
    finally:
        connection.close()


def source_type(kind, engine):
    # UUIDs are physical replay identities, not analytical model columns.
    if kind.upper() == 'UUID':
        return 'TEXT'
    tree = exp.DataType.build(kind, dialect='duckdb')
    result = tree.sql(dialect='postgres')
    if engine == 'risingwave':
        from services.compiler_bench.engines_risingwave import strip_type_params
        result = strip_type_params(result)
    return result


def load_image(connection, path, table, fields, engine):
    from services.materialize_sources import _copy_field, COPY_CHUNK_BYTES
    names = list(fields)
    target = ident(table)+' ('+', '.join(map(ident,names))+')'
    copied = 0
    chunk = io.BytesIO()
    with connection.cursor() as cursor:
        def flush():
            if chunk.tell():
                chunk.seek(0)
                cursor.copy_expert('COPY '+target+' FROM STDIN',chunk)
                chunk.seek(0);chunk.truncate()
        for batch in pq.ParquetFile(path).iter_batches(batch_size=4096):
            values = []
            for row in batch.to_pylist():
                for name,kind in fields.items():
                    if kind.upper()=='UUID' and row[name] is not None:
                        value=row[name]
                        row[name]=str(uuid.UUID(bytes=value)) if isinstance(value,bytes) else str(value)
                values.append(tuple(row[name] for name in names))
            if engine == 'materialize-emulator':
                for row in values:
                    line=('\t'.join(_copy_field(value) for value in row)+'\n').encode()
                    if len(line)>COPY_CHUNK_BYTES:
                        raise ValueError('source row exceeds bounded COPY chunk')
                    if chunk.tell()+len(line)>COPY_CHUNK_BYTES:flush()
                    chunk.write(line)
            else:
                # Bound the SQL AST as well as client RAM; large multi-row
                # INSERTs can exhaust the RisingWave parser's stack.
                execute_values(cursor,'INSERT INTO '+target+' VALUES %s',values,page_size=128)
            copied += len(values)
        flush()
    return copied


def apply_update(connection, cursor, directory, operation, fields, assignments, engine):
    """Apply one update from its typed images; both images are checked against the source.

    RisingWave has neither temporary tables nor EXCEPT ALL. Physical IDs are
    unique, so a key join with null-safe column equality is an exact bag check.
    """
    target = ident(operation['table'])
    temporary = 'TEMP ' if engine == 'materialize-emulator' else ''
    def flush():
        if engine == 'risingwave':
            cursor.execute(load_sql('risingwave','inline','dbt_server/services_risingwave_sources/flush'))
    key = ident('_source_row_id')
    before, after = '_xt_update_before', '_xt_update_after'
    schema = ', '.join(ident(name)+' '+source_type(kind, engine)
                       for name, kind in fields.items())
    row_count = operation['before']['rows']
    if row_count != operation['after']['rows']:
        raise ValueError('update images have different row counts: '+target)
    if not row_count:
        return
    for name in (before, after):
        cursor.execute(f'DROP TABLE IF EXISTS {name}')
    try:
        for name, side in ((before, 'before'), (after, 'after')):
            cursor.execute(f'CREATE {temporary}TABLE {name} ({schema})')
            copied = load_image(connection, directory/operation[side]['path'], name, fields, engine)
            if copied != row_count:
                raise ValueError('source image row count mismatch: '+target)
            flush()
            cursor.execute(f'SELECT count(DISTINCT {key}) FROM {name}')
            if cursor.fetchone()[0] != row_count:
                raise ValueError('update image has duplicate or NULL physical identities: '+target)

        def check_image(image):
            same = ' AND '.join(f'(t.{ident(name)} IS NOT DISTINCT FROM i.{ident(name)})' for name in fields)
            cursor.execute(f'SELECT count(*) FROM {target} WHERE {key} IN (SELECT {key} FROM {image})')
            located = cursor.fetchone()[0]
            cursor.execute(f'SELECT count(*) FROM {target} AS t JOIN {image} AS i ON t.{key} = i.{key} AND {same}')
            if located != row_count or cursor.fetchone()[0] != row_count:
                raise ValueError(f'update image {image} does not match source: '+target)

        cursor.execute(f'SELECT count(*) FROM (SELECT {key} FROM {after} '
                       f'EXCEPT SELECT {key} FROM {before}) AS differences')
        if cursor.fetchone()[0]:
            raise ValueError('update images have different physical identities: '+target)
        check_image(before)

        # Materialize supports neither UPDATE FROM nor subqueries in SET.
        # Use bounded CASE assignments driven by the typed after image.
        parsed = sqlglot.parse_one('UPDATE '+target+' SET '+assignments, read='duckdb')
        changed = [assignment.this.name for assignment in parsed.expressions]
        path = directory/operation['after']['path']
        for batch in pq.ParquetFile(path).iter_batches(batch_size=128, columns=['_source_row_id', *changed]):
            rows = batch.to_pylist()
            ids = [str(uuid.UUID(bytes=value)) if isinstance(value, bytes) else str(value)
                   for value in (row['_source_row_id'] for row in rows)]
            parameters = []
            clauses = []
            for name in changed:
                column = ident(name)
                kind = source_type(fields[name], engine)
                branches = ' '.join(f'WHEN %s THEN CAST(%s AS {kind})' for _ in rows)
                clauses.append(f'{column} = CASE {key} {branches} ELSE {column} END')
                for identity, row in zip(ids, rows):
                    parameters.extend((identity, row[name]))
            key_parameters = ', '.join('%s' for _ in ids)
            cursor.execute(f'UPDATE {target} SET {", ".join(clauses)} WHERE {key} IN ({key_parameters})',
                           [*parameters, *ids])
        flush()
        check_image(after)
    finally:
        # RisingWave image tables are not temporary; never leave them behind.
        for name in (before, after):
            cursor.execute(f'DROP TABLE IF EXISTS {name}')


def replay(connection, manifest, directory, batch, engine):
    """Write one batch through the engine; return seconds spent in integrity checks."""
    from services.extended_tpcds import mutations
    started = time.monotonic()
    images = list(manifest['initial'].items()) if batch==1 else []
    updates = []
    if batch>1:
        for op in manifest['batches'][batch-2]['operations']:
            if op['kind']=='insert' and not op['before']:
                images.append((op['table'],op['after']))
            elif op['kind']=='update' and (op.get('assignment') or op['table'] in mutations.UPDATES):
                updates.append(op)
            else:
                raise ValueError(f'{engine} IVM-DS currently requires inserts and updates')
    checked_images = images + [(op['table'], op[side]) for op in updates for side in ('before', 'after')]
    for table,image in checked_images:
        if table not in manifest['schemas'] or mutations.file_checksum(directory/image['path'])!=image['sha256']:
            raise ValueError('unknown source or image checksum mismatch: '+table)
    guard = time.monotonic() - started
    with connection.cursor() as cursor:
        for op in updates:
            table = op['table']
            apply_update(connection, cursor, directory, op, manifest['schemas'][table],
                         op.get('assignment') or mutations.UPDATES[table], engine)
        for table,image in images:
            fields=manifest['schemas'][table]
            if batch==1:
                cursor.execute('CREATE TABLE '+ident(table)+' ('+', '.join(ident(c)+' '+source_type(t,engine) for c,t in fields.items())+')')
            copied=load_image(connection,directory/image['path'],table,fields,engine)
            if copied!=image['rows']:
                raise ValueError('source image row count mismatch: '+table)
        if engine=='risingwave':cursor.execute(load_sql('risingwave','inline','dbt_server/services_risingwave_sources/flush'))
        started = time.monotonic()
        for table,_ in images:
            cursor.execute('SELECT count(*)-count(DISTINCT _source_row_id) FROM '+ident(table))
            if cursor.fetchone()[0]:raise ValueError('duplicate physical source identities: '+table)
        guard += time.monotonic() - started
    return guard


def run_batch(engine,batch_num,manifest_path,work_dir,options):
    from services.extended_tpcds import pipeline
    from services.extended_tpcds_profile import BatchProfile
    manifest=json.loads(manifest_path.read_text())
    work_dir.mkdir(parents=True,exist_ok=True)
    checkpoint=work_dir/'pg-checkpoint.json'
    schema='xt_'+manifest['plan_id']+'_'+engine.replace('-','_')
    queries={name:render(pipeline.render_model(name,manifest['source_configuration'],options['query_cohort']),engine)
             for name in pipeline.selected_models()}
    identity=hashlib.sha256(json.dumps(queries,sort_keys=True).encode()).hexdigest()
    state={'batch_num':0,'dirty':False,'plan_id':manifest['plan_id'],'sql_identity':identity,'options':options} if not checkpoint.exists() else json.loads(checkpoint.read_text())
    if state['dirty'] or state['batch_num']!=batch_num-1 or state['plan_id']!=manifest['plan_id'] or state['sql_identity']!=identity or state['options']!=options:
        raise ValueError('PostgreSQL engine checkpoint does not match batch/plan/model definitions')
    state['dirty']=True
    checkpoint.write_text(json.dumps(state))
    durations={};counts={}
    with connect(engine,options['statement_timeout_s']) as connection, connection.cursor() as cursor:
        if batch_num==1:cursor.execute('CREATE SCHEMA '+ident(schema))
        cursor.execute('SET search_path = '+ident(schema))
        profile=BatchProfile(engine,batch_num,queries)
        started=time.monotonic()
        guard_s=replay(connection,manifest,manifest_path.parent,batch_num,engine)
        source_s=time.monotonic()-started
        started=time.monotonic()
        try:
            for name,query in queries.items():
                start=time.monotonic()
                if batch_num==1:
                    cursor.execute('CREATE MATERIALIZED VIEW '+ident(name)+' AS '+query)
                    durations[name]=time.monotonic()-start
                else:durations[name]=None
            if engine=='risingwave':cursor.execute(load_sql('risingwave','inline','dbt_server/services_risingwave_sources/flush'))
            for name in queries:
                # Materialize's strict-serializable read fences each maintained
                # output after source writes, including empty outputs.
                cursor.execute('SELECT 1 FROM '+ident(name)+' LIMIT 1');cursor.fetchall()
        except Exception as error:
            (work_dir/f'batch{batch_num}-failure.json').write_text(json.dumps({'model':name,'error':str(error),'model_queries':queries,'completed_models':durations},indent=2))
            raise
        model_s=time.monotonic()-started
        profiling=profile.finish(durations)
        for name in queries:
            cursor.execute('SELECT count(*) FROM '+ident(name));counts[name]=cursor.fetchone()[0]
    state.update(batch_num=batch_num,dirty=False,schema=schema)
    checkpoint.write_text(json.dumps(state,indent=2))
    materializations={name:{'kind':'materialized_view',
                      'classification':'incremental' if any(sqlglot.parse_one(query,read='postgres').find_all(exp.Table)) else 'static'}
                      for name,query in queries.items()}
    result={'status':'completed','engine':engine,'batch_num':batch_num,'plan_id':manifest['plan_id'],
            # Eager engines maintain their views while source rows are written,
            # so the write belongs to maintenance; integrity checks do not.
            'duration_s':source_s-guard_s+model_s,'source_replay_wall_s_including_guards':source_s,
            'source_apply_s':source_s-guard_s,'source_guard_s':guard_s,'model_wall_s_including_cli':model_s,
            'model_sql_duration_s':durations,'model_queries':queries,'model_rows':counts,'profiling':profiling,
            'materializations':materializations,
            'classification_counts':{kind:sum(m['classification']==kind for m in materializations.values()) for kind in ('incremental','static')},
            'source_storage':'native_tables',
            'options':options,'configuration':manifest['source_configuration'],
            'timing_semantics':'duration_s is source writes through the engine (which maintains views eagerly) plus MV creation/completion fences; integrity checks, counts and independent validation excluded; per-model refresh time unavailable'}
    (work_dir/f'batch{batch_num}.json').write_text(json.dumps(result,indent=2))
    return result


def validate_batch(engine,batch_num,manifest_path,work_dir,options):
    from services.extended_tpcds import mutations,pipeline
    from services.compiler_bench.engines import _verify_probe
    manifest=json.loads(manifest_path.read_text());state=json.loads((work_dir/'pg-checkpoint.json').read_text())
    if state['dirty'] or state['batch_num']!=batch_num or state['plan_id']!=manifest['plan_id']:
        raise ValueError('validation snapshot does not match committed PostgreSQL batch')
    checks={}
    with tempfile.TemporaryDirectory(dir=work_dir,prefix='validation-') as scratch, \
         duckdb.connect(str(Path(scratch)/'reference.duckdb')) as reference, \
         connect(engine,options.get('validation_timeout_s',14400)) as connection, connection.cursor() as cursor:
        reference.execute("SET TimeZone='UTC'")
        mutations.load_initial(reference,manifest,manifest_path.parent)
        for batch in manifest['batches'][:batch_num-1]:mutations.apply_batch(reference,manifest,manifest_path.parent,batch)
        pipeline.build(reference,cohort=options['query_cohort'])
        cursor.execute('SET search_path = '+ident(state['schema']))
        for name in pipeline.selected_models():
            columns=reference.execute('DESCRIBE '+ident(name)).fetchall()
            # DuckDB 2.0 removed Arrow export from execute() results. The
            # relational API retains this alias on DuckDB 1.x and 2.x.
            arrow_schema=reference.table(name).limit(0).fetch_arrow_table().schema
            reference.execute('CREATE OR REPLACE TABLE xt_actual AS SELECT * FROM '+ident(name)+' WHERE false')
            cursor.execute('SELECT * FROM '+ident(name))
            if len(cursor.description)!=len(columns):raise ValueError('output schema width differs: '+name)
            while rows:=cursor.fetchmany(4096):
                arrays=[pa.array(values,type=field.type) for values,field in zip(zip(*rows),arrow_schema)]
                reference.register('xt_chunk',pa.Table.from_arrays(arrays,schema=arrow_schema))
                reference.execute('INSERT INTO xt_actual SELECT * FROM xt_chunk')
                reference.unregister('xt_chunk')
            checks[name]=reference.execute(_verify_probe('xt_actual','SELECT * FROM '+ident(name),[(r[0],r[1]) for r in columns],engine='duckdb')).fetchone()[0]
            (work_dir/f'validation{batch_num}.json').write_text(json.dumps({'differences':checks,'models_checked':len(checks),'model':name}))
    return {'status':'passed' if not any(checks.values()) else 'failed','models_checked':len(checks),'differences':checks,
            'comparison':'independent source replay and full DAG; EXCEPT ALL by position; floats rounded to ten decimals'}
