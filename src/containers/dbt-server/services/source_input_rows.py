"""Physical source rows each IVM-DS batch wrote, next to its logical changes.

For every source table a batch changed, sum the Delta commits after the
pre-batch version: rows and files added and removed. In-place updates and
deletes rewrite whole files, so physical rows can far exceed logical changes.
Collected outside the timed window; never raises, records ``error:<reason>``.
"""
import json
import logging
import re
from pathlib import Path

# operationMetrics arrive as a dict, JSON, Scala map text or (key, value) pairs.
METRIC = re.compile(r"""['"]?(num[A-Za-z]+)['"]?\s*(?:->|=|:|,)\s*['"]?(\d+)""")
# Commits that only reorganize files: not caused by the batch's source writes.
NON_DATA = ('OPTIMIZE', 'VACUUM', 'ANALYZE', 'SET TBLPROPERTIES', 'REORG', 'COMPUTE STATISTICS')


def error(exc):
    return 'error:' + ' '.join(f'{type(exc).__name__}: {exc}'.split())[:160]


def changed_tables(manifest, batch_num):
    if batch_num == 1:
        return sorted(manifest['initial'])
    return sorted({op['table'] for op in manifest['batches'][batch_num-2]['operations']})


def start(manifest, batch_num, version):
    """Pre-batch Delta version per changed table (-1 before creation)."""
    try:
        tables = changed_tables(manifest, batch_num)
    except Exception as exc:
        return error(exc)
    before = {}
    for table in tables:
        try:
            before[table] = -1 if batch_num == 1 else int(version(table))
        except Exception as exc:
            logging.warning('IVM-DS source version of %s unavailable', table, exc_info=True)
            before[table] = error(exc)
    return before


def finish(before, measure, method):
    """Measure each table's commits after its pre-batch version."""
    if isinstance(before, str):
        return {'status': before, 'method': method}
    tables = {}
    for table, version in before.items():
        if isinstance(version, str):
            tables[table] = {'status': version}
            continue
        try:
            tables[table] = {'status': 'ok', 'after_version': version, **measure(table, version)}
        except Exception as exc:
            logging.warning('IVM-DS source input rows of %s unavailable', table, exc_info=True)
            tables[table] = {'status': error(exc)}
    failed = [entry['status'] for entry in tables.values() if entry['status'] != 'ok']
    return {'status': failed[0] if failed else 'ok', 'method': method, 'tables': tables}


def log_version(table_dir):
    log = Path(table_dir) / '_delta_log'
    if not log.is_dir():
        raise FileNotFoundError('no local _delta_log')
    versions = [int(p.name[:20]) for p in log.glob('*.json') if p.name[:20].isdigit()]
    return max(versions, default=-1)


def _records(action):
    stats = action.get('stats')
    if not stats:
        return None
    stats = json.loads(stats) if isinstance(stats, str) else stats
    return int(stats['numRecords']) if 'numRecords' in stats else None


def _cardinality(action):
    return int((action.get('deletionVector') or {}).get('cardinality') or 0)


def delta_log_rows(table_dir, after_version):
    """Exact add/remove numRecords from ``_delta_log`` commits after a version.

    A remove and add of the same path in one commit only changes its deletion
    vector: no data is rewritten, so those rows go to ``dv_rows``.
    """
    log = Path(table_dir) / '_delta_log'
    totals = dict(rows_added=0, rows_removed=0, files_added=0, files_removed=0, dv_rows=0)
    known, operations, dv = {}, [], False
    for version in range(log_version(table_dir) + 1):
        path = log / f'{version:020d}.json'
        if not path.exists():
            if version > after_version:
                raise ValueError(f'missing Delta commit {version}')
            continue
        actions = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        adds = {a['add']['path']: a['add'] for a in actions if 'add' in a}
        removes = {a['remove']['path']: a['remove'] for a in actions if 'remove' in a}
        for file_path, add in adds.items():
            if _records(add) is not None:
                known[file_path] = _records(add)
        if version <= after_version:
            continue
        operations += [a['commitInfo'].get('operation') for a in actions if 'commitInfo' in a]
        dv |= any(a.get('deletionVector') for a in [*adds.values(), *removes.values()])
        for file_path in adds.keys() & removes.keys():
            totals['dv_rows'] += _cardinality(adds[file_path]) - _cardinality(removes[file_path])
        for file_path in adds.keys() - removes.keys():
            if adds[file_path].get('dataChange', True):
                if file_path not in known:
                    raise ValueError('add without numRecords')
                totals['rows_added'] += known[file_path]
                totals['files_added'] += 1
        for file_path in removes.keys() - adds.keys():
            remove = removes[file_path]
            if remove.get('dataChange', True):
                rows = _records(remove)
                rows = known.get(file_path) if rows is None else rows
                if rows is None:
                    raise ValueError('remove of a file without numRecords')
                totals['rows_removed'] += rows
                totals['files_removed'] += 1
    return {**totals, 'deletion_vectors': dv, 'operations': operations}


def parse_metrics(value):
    if isinstance(value, dict):
        value = json.dumps({str(k): str(v) for k, v in value.items()})
    return {key: int(number) for key, number in METRIC.findall(str(value))}


def history_rows(rows, after_version):
    """Approximate the same totals from ``DESCRIBE HISTORY`` operationMetrics.

    Columns follow Delta: version first, operation at 4, operationMetrics at
    12. Rows retired through deletion vectors go to ``dv_rows``.
    """
    totals = dict(rows_added=0, rows_removed=0, files_added=0, files_removed=0, dv_rows=0)
    commits, dv = [], False
    for row in sorted(rows, key=lambda r: int(r[0])):
        version = int(row[0])
        if version <= after_version:
            continue
        operation = str(row[4]) if len(row) > 4 else ''
        metrics = parse_metrics(row[12]) if len(row) > 12 else {}
        if not metrics:
            metrics = max((parse_metrics(cell) for cell in row), key=len)
        commits.append({'version': version, 'operation': operation, 'metrics': metrics})
        if operation.upper().startswith(NON_DATA):
            continue

        def get(*keys):
            return next((metrics[k] for k in keys if k in metrics), 0)
        used_dv = any(value > 0 for key, value in metrics.items() if 'DeletionVector' in key)
        dv |= used_dv
        totals['files_added'] += get('numTargetFilesAdded', 'numAddedFiles', 'numFiles')
        totals['files_removed'] += get('numTargetFilesRemoved', 'numRemovedFiles')
        if 'numTargetRowsCopied' in metrics or 'numTargetRowsUpdated' in metrics:
            copied, retired = get('numTargetRowsCopied'), get('numTargetRowsUpdated') + get('numTargetRowsDeleted')
            totals['rows_added'] += get('numOutputRows')
        elif 'numCopiedRows' in metrics:
            copied, retired = get('numCopiedRows'), get('numUpdatedRows') + get('numDeletedRows')
            totals['rows_added'] += copied + get('numUpdatedRows')
        else:
            copied, retired = 0, 0
            totals['rows_added'] += get('numOutputRows')
        totals['rows_removed'] += copied + (0 if used_dv else retired)
        totals['dv_rows'] += retired if used_dv else 0
    return {**totals, 'deletion_vectors': dv, 'commits': commits}


def feldera_records(metrics):
    """Cumulative records each Feldera input connector has read, by table."""
    totals = {}
    for endpoint in (metrics or {}).get('inputs') or []:
        stream = (endpoint.get('config') or {}).get('stream')
        if stream:
            totals[stream] = totals.get(stream, 0) + int(endpoint['metrics']['total_records'])
    return totals
