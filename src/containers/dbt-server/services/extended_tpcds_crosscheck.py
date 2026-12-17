"""Cross-engine validation: compare an engine's Delta outputs with a DuckDB rebuild.

Same-engine validation proves that incremental maintenance equals a full
recomputation on that engine. It cannot detect a translation difference that
both paths share. This check replays the same source plan into DuckDB, builds
the reference DAG from the original (untranslated) model SQL and compares every
output as a full bag.
"""
import hashlib
import json
import tempfile
from pathlib import Path

import duckdb




def _bag_sha256(reference, columns):
    from services.compiler_bench.engines import _is_float_type
    aliases = ', '.join(f'c{i}' for i in range(len(columns)))
    fields = ', '.join(f'round(CAST(c{i} AS DOUBLE), 10) AS c{i}' if _is_float_type(kind) else f'c{i}'
                       for i, (_, kind) in enumerate(columns))
    rows = reference.execute(
        f'SELECT sha256(to_json(r)) FROM (SELECT {fields} FROM xt_actual AS a({aliases})) r ORDER BY 1')
    digest = hashlib.sha256()
    while chunk := rows.fetchmany(8192):
        digest.update(''.join(row[0] for row in chunk).encode('ascii'))
    return digest.hexdigest()


def compare_delta_outputs(manifest, manifest_path, batch_num, options, work_dir, outputs):
    """``outputs`` maps each model name to its Delta table directory (or None)."""
    from services.compiler_bench.engines import _verify_probe
    from services.extended_tpcds import mutations, pipeline
    from services.extended_tpcds_streaming import _source

    bags = {}
    checks, samples, missing = {}, {}, []
    with tempfile.TemporaryDirectory(prefix='crosscheck-', dir=work_dir) as scratch, \
            duckdb.connect(str(Path(scratch) / 'reference.duckdb')) as reference:
        mutations.load_initial(reference, manifest, manifest_path.parent)
        for batch in manifest['batches'][:batch_num - 1]:
            mutations.apply_batch(reference, manifest, manifest_path.parent, batch)
        pipeline.build(reference, cohort=options['query_cohort'])
        for name in pipeline.selected_models():
            path = outputs.get(name)
            if not path or not Path(path).is_dir():
                missing.append(name)
                continue
            _source(reference, Path(path))
            reference.execute('CREATE OR REPLACE TABLE xt_actual AS SELECT * FROM xt_source')
            columns = [(r[0], r[1]) for r in reference.execute('DESCRIBE ' + name).fetchall()]
            width = len(reference.execute('DESCRIBE xt_actual').fetchall())
            if width != len(columns):
                checks[name] = -1
                samples[name] = {'error': f'output has {width} columns, reference has {len(columns)}'}
                continue
            checks[name] = reference.execute(
                _verify_probe('xt_actual', 'SELECT * FROM ' + name, columns, engine='duckdb')).fetchall()[0][0]
            bags[name] = _bag_sha256(reference, columns)
            if checks[name]:
                samples[name] = {
                    'actual_rows': reference.execute('SELECT count(*) FROM xt_actual').fetchone()[0],
                    'reference_rows': reference.execute('SELECT count(*) FROM ' + name).fetchone()[0]}
                for label, left, right in [('extra_rows', 'xt_actual', name), ('missing_rows', name, 'xt_actual')]:
                    rows = reference.execute(
                        f'SELECT * FROM ((SELECT * FROM {left}) EXCEPT ALL (SELECT * FROM {right})) LIMIT 5').fetchall()
                    samples[name][label] = json.loads(json.dumps(rows, default=str))
    failed = missing or any(checks.values())
    return {'status': 'failed' if failed else 'passed', 'models_checked': len(checks),
            'differences': checks, 'model_bag_sha256': bags, 'unlocated_outputs': missing, 'failure_samples': samples,
            'comparison': 'fresh DuckDB source replay and full recomputation of the untranslated model SQL; '
                          'EXCEPT ALL; float values rounded to 10 decimals'}
