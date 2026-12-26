import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

APP = Path(__file__).parents[1]
sys.path.insert(0, str(APP))
os.environ['EXTENDED_TPCDS_WORKLOAD_DIR'] = str(APP.parents[1] / 'workloads/extended-tpcds')


class CrossEngineCheckTest(unittest.TestCase):
    def run_check(self, rows, locate=True):
        import pyarrow as pa
        from deltalake import write_deltalake
        from services import extended_tpcds as workload
        from services.extended_tpcds_crosscheck import compare_delta_outputs
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = root / 'manifest.json'
            manifest.write_text(json.dumps({'plan_id': 'p', 'schemas': {}, 'initial': {}, 'batches': []}))
            output = root / 'warehouse/v'
            write_deltalake(str(output), pa.table(rows), mode='error')

            def build(reference, **kwargs):
                reference.execute("CREATE TABLE v AS SELECT * FROM (VALUES (1::BIGINT, 0.1::DOUBLE), (2, 0.2)) t(key, value)")

            with patch.object(workload.mutations, 'load_initial'), \
                    patch.object(workload.pipeline, 'build', side_effect=build), \
                    patch.object(workload.pipeline, 'selected_models', return_value=['v']):
                result = compare_delta_outputs(json.loads(manifest.read_text()), manifest, 1, {'query_cohort': 'all'},
                                               root, {'v': str(output) if locate else None})
            self.assertEqual(list(root.glob('crosscheck-*')), [])
            return result

    def test_matching_outputs_pass_with_float_rounding(self):
        result = self.run_check({'key': [2, 1], 'value': [0.2, 0.1 + 1e-12]})
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(result['differences'], {'v': 0})

    def test_a_differing_row_fails_with_samples(self):
        result = self.run_check({'key': [1, 2], 'value': [0.1, 0.3]})
        self.assertEqual(result['status'], 'failed')
        self.assertGreater(result['differences']['v'], 0)
        self.assertEqual(result['failure_samples']['v']['actual_rows'], 2)

    def test_an_unlocated_output_fails_closed(self):
        result = self.run_check({'key': [1, 2], 'value': [0.1, 0.2]}, locate=False)
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['unlocated_outputs'], ['v'])


if __name__ == '__main__':
    unittest.main()
