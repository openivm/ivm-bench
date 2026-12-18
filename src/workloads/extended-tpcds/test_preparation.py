"""Preparation constrains every phase and validates complete source populations."""

import os
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import prepare_experiment


class PreparationTests(unittest.TestCase):
    def test_limits_and_validation_reach_each_preparation_route(self):
        limits = {'memory_limit':'2GB','threads':3,'max_temp_directory_size':'1GB'}
        for mode,initial in [('mixed','100'),('insertion','50'),('days','100')]:
            options = {'skew':'normal','seed':17,'report_date':'2002-12-31',
                       'history_months':12,'mode':mode,'days':3,'mutation_cohort':'all'}
            with self.subTest(mode=mode,initial=initial), tempfile.TemporaryDirectory() as folder, \
                 patch.dict(os.environ, {'DUCKDB_MEM_LIMIT':'2GB','DUCKDB_THREADS':'3',
                                         'DUCKDB_MAX_TEMP_DIRECTORY_SIZE':'1GB'}), \
                 patch.object(prepare_experiment.duckdb,'connect') as connect, \
                 patch.object(prepare_experiment.generate,'prepare',return_value={}) as generate, \
                 patch.object(prepare_experiment.generate,'statistics',return_value={'extension_rows':{}}), \
                 patch.object(prepare_experiment,'source_storage',return_value={}), \
                 patch.object(prepare_experiment.mutations,'sources',return_value=[]), \
                 patch.object(prepare_experiment.mutations,'plan',return_value={'plan_id':'p','batches':[]}) as plan:
                prepare_experiment.prepare(folder,.01,options,initial,[])
                self.assertEqual(connect.call_count,3)
                for call in connect.call_args_list:
                    self.assertEqual(call.kwargs['config'],limits)
                    self.assertTrue(call.args, "preparation tables must be disk-backed to permit eviction")
                    self.assertNotEqual(call.args[0], ':memory:')
                deferred = mode!='days' and initial=='100'
                self.assertEqual(generate.call_args.kwargs['skew'],'normal')
                self.assertEqual(generate.call_args.kwargs['validate_source_ids'],not deferred)
                self.assertEqual(plan.call_args.kwargs['expected_initial_rows'],{} if deferred else None)


    def test_recipe_has_no_source_size_or_profile_knobs(self):
        recipe = prepare_experiment.preparation_recipe(1, {'skew':'skewed','databricks_require_serverless':True}, '100', [])
        self.assertEqual(recipe['options'], {'skew':'skewed'})
        self.assertEqual(recipe['preparation_version'], 11)
        self.assertFalse(hasattr(prepare_experiment, '_prepare'))

    def test_source_storage_measures_all_initial_tables_not_refreshes(self):
        with tempfile.TemporaryDirectory() as folder, prepare_experiment.duckdb.connect() as connection:
            root = Path(folder)
            image = prepare_experiment.mutations.export_rows(connection,
                "SELECT n, repeat('abcdefgh', 100) AS payload FROM range(1000) t(n)", root/'initial.parquet', root)
            (root/'refresh.parquet').write_bytes(b'not part of the initial snapshot')
            result = prepare_experiment.source_storage(connection, root, {'initial':{'example':image}})
            self.assertEqual(result['rows'],1000)
            self.assertEqual(result['parquet_bytes'],(root/'initial.parquet').stat().st_size)
            self.assertGreater(result['parquet_uncompressed_bytes'],result['parquet_bytes'])
            self.assertEqual(result['tables']['example']['rows'],1000)


if __name__ == '__main__':
    unittest.main()
