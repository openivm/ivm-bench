import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parents[1]))
from services import source_input_rows as rows  # noqa: E402


def commit(log, version, *actions):
    log.mkdir(parents=True, exist_ok=True)
    (log / f'{version:020d}.json').write_text('\n'.join(json.dumps(a) for a in actions) + '\n')


def add(path, records, **extra):
    return {'add': {'path': path, 'dataChange': True, 'stats': json.dumps({'numRecords': records}), **extra}}


def remove(path, **extra):
    return {'remove': {'path': path, 'dataChange': True, **extra}}


class DeltaLogTest(unittest.TestCase):
    def test_real_delta_rs_insert_update_and_delete(self):
        try:
            import pyarrow as pa
            from deltalake import DeltaTable, write_deltalake
        except ImportError:
            self.skipTest('deltalake unavailable')
        with tempfile.TemporaryDirectory() as folder:
            table = Path(folder) / 't'
            write_deltalake(str(table), pa.table({'id': list(range(100)), 'v': [0] * 100}))
            self.assertEqual(rows.log_version(table), 0)
            created = rows.delta_log_rows(table, -1)
            self.assertEqual((created['rows_added'], created['rows_removed'], created['files_removed']), (100, 0, 0))

            write_deltalake(str(table), pa.table({'id': [100, 101], 'v': [0, 0]}), mode='append')
            inserted = rows.delta_log_rows(table, 0)
            self.assertEqual((inserted['rows_added'], inserted['files_added'], inserted['rows_removed']), (2, 1, 0))

            def merge(ids):
                return DeltaTable(str(table)).merge(pa.table({'id': ids, 'v': [1] * len(ids)}),
                                                    predicate='t.id = s.id', source_alias='s', target_alias='t')
            merge([5]).when_matched_update_all().execute()
            updated = rows.delta_log_rows(table, 1)
            # One logical update rewrites the whole 100-row file.
            self.assertEqual((updated['rows_added'], updated['rows_removed']), (100, 100))
            self.assertEqual(updated['files_removed'], 1)

            merge([7]).when_matched_delete().execute()
            deleted = rows.delta_log_rows(table, 2)
            self.assertEqual(deleted['rows_removed'] - deleted['rows_added'], 1)
            self.assertGreaterEqual(deleted['rows_removed'], 2)
            everything = rows.delta_log_rows(table, 0)
            self.assertEqual(everything['rows_added'] - everything['rows_removed'], 2 - 1)

    def test_spark_log_removes_without_stats_deletion_vectors_and_compaction(self):
        with tempfile.TemporaryDirectory() as folder:
            log = Path(folder) / '_delta_log'
            commit(log, 0, {'commitInfo': {'operation': 'CREATE TABLE AS SELECT'}}, add('a', 10), add('b', 5))
            commit(log, 1, {'commitInfo': {'operation': 'MERGE'}}, remove('a'), add('c', 10))
            commit(log, 2, {'commitInfo': {'operation': 'DELETE'}}, remove('b'),
                   add('b', 5, deletionVector={'cardinality': 2}))
            commit(log, 3, {'commitInfo': {'operation': 'OPTIMIZE'}}, remove('c', dataChange=False),
                   add('d', 10, dataChange=False))
            result = rows.delta_log_rows(folder, 0)
            self.assertEqual({k: result[k] for k in ('rows_added', 'rows_removed', 'files_added', 'files_removed', 'dv_rows')},
                             {'rows_added': 10, 'rows_removed': 10, 'files_added': 1, 'files_removed': 1, 'dv_rows': 2})
            self.assertTrue(result['deletion_vectors'])
            self.assertEqual(result['operations'], ['MERGE', 'DELETE', 'OPTIMIZE'])

    def test_missing_stats_or_log_is_an_error_not_a_zero(self):
        with tempfile.TemporaryDirectory() as folder:
            commit(Path(folder) / '_delta_log', 0, {'add': {'path': 'a', 'dataChange': True}})
            with self.assertRaisesRegex(ValueError, 'numRecords'):
                rows.delta_log_rows(folder, -1)
            with self.assertRaises(FileNotFoundError):
                rows.log_version(Path(folder) / 'view')


class HistoryTest(unittest.TestCase):
    def row(self, version, operation, metrics):
        return [version, 'ts', None, None, operation, {'predicate': 'numX = 1'}, None, None, None,
                version - 1, 'Serializable', False, metrics, None, 'engine']

    def test_metric_formats_from_every_connector(self):
        expected = {'numOutputRows': 12, 'numFiles': 3}
        for value in ({'numOutputRows': '12', 'numFiles': '3'}, '{"numOutputRows":"12","numFiles":"3"}',
                      'Map(numOutputRows -> 12, numFiles -> 3)', [('numOutputRows', '12'), ('numFiles', '3')]):
            with self.subTest(value=value):
                self.assertEqual(rows.parse_metrics(value), expected)

    def test_merge_delete_with_deletion_vectors_and_optimize(self):
        history = [
            self.row(4, 'OPTIMIZE', {'numAddedFiles': '1', 'numRemovedFiles': '9'}),
            self.row(3, 'DELETE', {'numAddedFiles': '0', 'numRemovedFiles': '0', 'numCopiedRows': '0',
                                   'numDeletedRows': '7', 'numDeletionVectorsAdded': '2'}),
            self.row(2, 'MERGE', [('numTargetRowsUpdated', '5'), ('numTargetRowsCopied', '995'),
                                  ('numTargetRowsDeleted', '0'), ('numOutputRows', '1000'),
                                  ('numTargetFilesAdded', '2'), ('numTargetFilesRemoved', '1')]),
            self.row(1, 'WRITE', 'Map(numFiles -> 1, numOutputRows -> 40)'),
            self.row(0, 'CREATE TABLE AS SELECT', {'numFiles': '1', 'numOutputRows': '1000'}),
        ]
        result = rows.history_rows(history, 0)
        self.assertEqual({k: result[k] for k in ('rows_added', 'rows_removed', 'files_added', 'files_removed', 'dv_rows')},
                         {'rows_added': 1040, 'rows_removed': 1000, 'files_added': 3, 'files_removed': 1, 'dv_rows': 7})
        self.assertTrue(result['deletion_vectors'])
        self.assertEqual([c['operation'] for c in result['commits']], ['WRITE', 'MERGE', 'DELETE', 'OPTIMIZE'])


class LifecycleTest(unittest.TestCase):
    manifest = {'initial': {'a': {}, 'b': {}}, 'batches': [{'operations': [
        {'table': 'b', 'kind': 'update'}, {'table': 'b', 'kind': 'delete'}, {'table': 'a', 'kind': 'insert'}]}]}

    def test_initial_batch_starts_before_creation_and_errors_stay_per_table(self):
        self.assertEqual(rows.start(self.manifest, 1, Mock(side_effect=AssertionError)), {'a': -1, 'b': -1})
        before = rows.start(self.manifest, 2, lambda t: {'a': 3}[t])
        self.assertEqual(before['a'], 3)
        self.assertTrue(before['b'].startswith('error:KeyError'))

        def measure(table, version):
            if table == 'b':
                raise RuntimeError('history\nunavailable')
            return {'rows_added': version}
        result = rows.finish({'a': 3, 'b': 1}, measure, 'describe_history')
        self.assertEqual(result['tables']['a'], {'status': 'ok', 'after_version': 3, 'rows_added': 3})
        self.assertEqual(result['tables']['b']['status'], 'error:RuntimeError: history unavailable')
        self.assertEqual(result['status'], result['tables']['b']['status'])
        self.assertEqual(rows.finish('error:KeyError: initial', measure, 'delta_log'),
                         {'status': 'error:KeyError: initial', 'method': 'delta_log'})
        self.assertTrue(rows.start({}, 2, len).startswith('error:KeyError'))

    def test_feldera_counters_by_table(self):
        metrics = {'inputs': [{'config': {'stream': 'a'}, 'metrics': {'total_records': 5}},
                              {'config': {'stream': 'a'}, 'metrics': {'total_records': 2}},
                              {'config': {}, 'metrics': {'total_records': 9}}]}
        self.assertEqual(rows.feldera_records(metrics), {'a': 7})


if __name__ == '__main__':
    unittest.main()
