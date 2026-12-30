"""Exercise schedules, exact replay, bag semantics and transaction guards."""

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

import duckdb

import benchmark
import generate
import mutations
import pipeline
from test_workload import fixture


class MutationTests(unittest.TestCase):
    def test_monthly_retention_expires_one_month_per_thirty_refreshes(self):
        with fixture() as connection, tempfile.TemporaryDirectory() as folder:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            before = connection.execute("SELECT count(*) FROM ext_customer_status_events").fetchone()[0]
            step = {"insert_pct": "0", "update_pct": "0", "delete_pct": mutations.MONTHLY}
            manifest = mutations.plan(connection, Path(folder) / "plan", mode="deletes", steps=[step] * 31)
            expiring = [batch["number"] for batch in manifest["batches"] if batch["operations"]]
            self.assertEqual(expiring, [2, 32])
            record = next(op for op in manifest["batches"][0]["operations"] if op["table"] == "ext_customer_status_events")
            self.assertEqual({op["table"] for op in manifest["batches"][0]["operations"]}, set(mutations.EVENT_TABLES))
            self.assertEqual(record["retention"]["rows_before"], before)
            self.assertAlmostEqual(record["retention"]["deleted_fraction"], record["before"]["rows"] / before)
            self.assertLessEqual(record["retention"]["partitions_dropped"], 1)

    def test_compute_requirement_does_not_change_preparation_recipe(self):
        from prepare_experiment import preparation_recipe
        a=preparation_recipe(1,{'skew':'skewed'},100,[])
        for enabled in (False,True):
            b=preparation_recipe(1,{'skew':'skewed','databricks_require_serverless':enabled},100,[])
            self.assertEqual(a,b)

    def test_export_compression_preserves_types_nulls_and_duplicates(self):
        with tempfile.TemporaryDirectory() as folder, duckdb.connect() as connection:
            root = Path(folder)
            connection.execute("""CREATE TABLE input AS SELECT * FROM (VALUES
                ('b', 12.34::DECIMAL(10,2), TIMESTAMP '2002-12-31 12:34:56.123456', TRUE, 'café'),
                ('a', 12.34::DECIMAL(10,2), TIMESTAMP '2002-12-31 12:34:56.123456', TRUE, 'café'),
                ('c', NULL, NULL, NULL, NULL)
            ) t(_source_row_id, amount, event_time, flag, payload)""")
            image = mutations.export_rows(connection, 'SELECT * FROM input', root / 'rows.parquet', root)
            expected = connection.execute('SELECT * FROM input ORDER BY _source_row_id').fetchall()
            expected_types = connection.description
            actual = connection.execute('SELECT * FROM read_parquet(?) ORDER BY _source_row_id', [str(root / image['path'])]).fetchall()
            self.assertEqual(actual, expected)
            self.assertEqual(connection.description, expected_types)
            self.assertEqual(image['rows'], 3)
            self.assertEqual(image['sha256'], mutations.file_checksum(root / image['path']))
            self.assertEqual(connection.execute('SELECT DISTINCT compression FROM parquet_metadata(?)', [str(root / image['path'])]).fetchall(), [('ZSTD',)])

    def test_read_only_insert_plans_match_mutable_plans_without_changing_sources(self):
        for mode in ('insertion', 'repeated_insertions'):
            for initial, cohort in [('0', 'all'), ('50', 'hot'), ('100', 'cold')]:
                with self.subTest(mode=mode, initial=initial, cohort=cohort), tempfile.TemporaryDirectory() as folder:
                    manifests = []
                    for compact in (False, True):
                        with fixture() as connection:
                            generate.prepare(connection, 'base', report_date=date(2002, 12, 31), source_views=compact)
                            before = generate.statistics(connection)
                            step = {'insert_pct':'30', 'update_pct':'0', 'delete_pct':'0'}
                            manifests.append(mutations.plan(connection, Path(folder) / str(compact), mode=mode,
                                                            initial_pct=initial, steps=[step, step],
                                                            mutation_cohort=cohort, mutate_source=not compact,
                                                            expected_initial_rows=before['extension_rows'] if mutations.complete_initial(mode, initial, [step, step]) else None))
                            if compact:
                                self.assertEqual(generate.statistics(connection), before)
                                self.assertEqual(connection.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE 'pool_%' OR table_name='changes'").fetchone()[0], 0)
                    # Parquet encodings may differ between a stored table and a
                    # projection. Compare schemas, ordered rows and plan metadata.
                    with duckdb.connect() as check:
                        for path in (Path(folder) / 'False').rglob('*.parquet'):
                            other = Path(folder) / 'True' / path.relative_to(Path(folder) / 'False')
                            expected = check.execute('SELECT * FROM read_parquet(?) ORDER BY _source_row_id', [str(path)]).fetchall()
                            schema = check.description
                            actual = check.execute('SELECT * FROM read_parquet(?) ORDER BY _source_row_id', [str(other)]).fetchall()
                            self.assertEqual(check.description, schema, str(path))
                            self.assertEqual(actual, expected, str(path))
                    without_encoding = lambda value: json.loads(json.dumps(value), object_hook=lambda obj: {k:v for k,v in obj.items() if k != 'sha256'})
                    self.assertEqual(without_encoding(manifests[0]), without_encoding(manifests[1]))

    def test_deferred_initial_validation_rejects_duplicates_nulls_and_incomplete_snapshots(self):
        for fault in ('duplicate', 'static_null', 'event_null'):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as folder, fixture() as connection:
                generate.prepare(connection, 'base', report_date=date(2002,12,31), validate_source_ids=False)
                expected = generate.statistics(connection)['extension_rows']
                if fault=='duplicate':
                    connection.execute('INSERT INTO ext_calendar SELECT * FROM ext_calendar LIMIT 1')
                    expected['ext_calendar'] += 1
                elif fault=='static_null':
                    connection.execute('UPDATE ext_calendar SET _source_row_id=NULL WHERE date=(SELECT min(date) FROM ext_calendar)')
                else:
                    connection.execute('UPDATE ext_purchase_usage_events SET _source_row_id=NULL WHERE _source_row_id=(SELECT min(_source_row_id) FROM ext_purchase_usage_events)')
                message = 'incomplete initial snapshot' if fault=='event_null' else 'duplicate physical identities'
                path = Path(folder)/'plan'
                with self.assertRaisesRegex(ValueError,message):
                    mutations.plan(connection,path,steps=[],expected_initial_rows=expected)
                self.assertFalse((path/'manifest.json').exists())

    def test_deferred_validation_requires_the_full_initial_population(self):
        with fixture() as connection:
            generate.prepare(connection,'base',report_date=date(2002,12,31))
            counts = generate.statistics(connection)['extension_rows']
            for mode,initial in [('insertion','50'),('insertion','100')]:
                with self.subTest(mode=mode,initial=initial), self.assertRaisesRegex(ValueError,'complete initial snapshot'):
                    mutations.plan(connection,'unused',mode=mode,initial_pct=initial,expected_initial_rows=counts)

    def test_full_initial_pool_stays_frozen_after_copy_insertions(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as connection:
            generate.prepare(connection,'base',report_date=date(2002,12,31),validate_source_ids=False)
            counts = generate.statistics(connection)['extension_rows']
            path = Path(folder)/'plan'
            result = mutations.plan(connection,path,mode='repeated_insertions',expected_initial_rows=counts,
                                    steps=[{'insert_pct':'100','update_pct':'0','delete_pct':'0'}])
            for table in mutations.EVENT_TABLES:
                image = path/result['initial'][table]['path']
                difference = connection.execute(f"""SELECT count(*) FROM (
                    (SELECT * FROM pool_{table} EXCEPT ALL SELECT * FROM read_parquet(?)) UNION ALL
                    (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM pool_{table}))""",[str(image),str(image)]).fetchone()[0]
                self.assertEqual(difference,0,table)
                self.assertEqual(connection.execute(f'SELECT count(*) FROM pool_{table}').fetchone()[0],counts[table])
            self.assertGreater(result['batches'][0]['source_rows']['ext_purchase_usage_events'],counts['ext_purchase_usage_events'])

    def test_arrival_batches_partition_every_timeline_source_at_common_cutoffs(self):
        for mode, step in [("insertion", {"insert_pct":"10","update_pct":"0","delete_pct":"0"}),
                           ("mixed", {"insert_pct":"10","update_pct":"20","delete_pct":"5"})]:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder, fixture() as connection:
                config = generate.prepare(connection, "base", report_date=date(2002, 12, 31))
                generated = {table: dict(connection.execute(f"SELECT _source_row_id, {expression} FROM {table}").fetchall())
                             for table, expression in mutations.ARRIVALS.items()}
                root = Path(folder) / "plan"
                manifest = mutations.plan(connection, root, mode=mode, initial_pct="100", steps=[step, step])
                self.assertEqual(manifest["settings"]["insert_semantics"], "arrival_time_slices_with_original_physical_ids")
                cutoffs = manifest["settings"]["arrival"]["cutoffs"]
                self.assertEqual(len(cutoffs), 3)
                self.assertEqual(cutoffs[-1], "end")
                read = lambda image: {row[0] for row in connection.execute("SELECT _source_row_id FROM read_parquet(?)", [str(root / image["path"])]).fetchall()}
                for table, arrival in generated.items():
                    slices = [read(manifest["initial"][table])]
                    for batch in manifest["batches"]:
                        images = [op["after"] for op in batch["operations"] if op["table"] == table and op["kind"] == "insert"]
                        slices.append(read(images[0]) if images else set())
                    # Nothing is copied or lost: the slices partition the generated timeline.
                    self.assertEqual(sum(map(len, slices)), len(arrival), table)
                    self.assertEqual(set().union(*slices), set(arrival), table)
                    # Every source is cut at the same instants.
                    for number, later in enumerate(slices[1:], 1):
                        lower = datetime.fromisoformat(cutoffs[number - 1])
                        self.assertTrue(all(arrival[key] > lower for key in later), table)
                        self.assertTrue(all(arrival[key] is None or arrival[key] <= lower for key in slices[0]), table)
                # Each batch is about 10/120 of the benchmark-region, in-window events.
                window = mutations.event_window(config)
                counts = [0, 0, 0]
                for table in mutations.EVENT_TABLES:
                    total = connection.execute(f"SELECT count(*) FROM pool_{table} WHERE {window[table]}").fetchone()[0]
                    counts[0] += total
                    for number, batch in enumerate(manifest["batches"], 1):
                        image = [op["after"] for op in batch["operations"] if op["table"] == table and op["kind"] == "insert"]
                        if image:
                            counts[number] += connection.execute(f"SELECT count(*) FROM read_parquet(?) WHERE {window[table]}", [str(root / image[0]["path"])]).fetchone()[0]
                for later in counts[1:]:
                    self.assertAlmostEqual(later / counts[0], 10 / 120, delta=0.02)

    def test_report_date_advances_one_day_per_daily_refresh(self):
        for arrivals, batches in (("uniform", 4), ("bursty", 2)):
            with self.subTest(arrivals=arrivals), tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
                generate.prepare(planner, "base", report_date=date(2002, 12, 31), arrivals=arrivals)
                root = Path(folder) / "plan"
                steps = [mutations.default_percentages("insertion") for _ in range(batches)]
                manifest = mutations.plan(planner, root, mode="insertion", steps=steps)
                mutations.load_initial(replay, manifest, root)
                days = []
                for batch in [None, *manifest["batches"]]:
                    if batch:
                        mutations.apply_batch(replay, manifest, root, batch)
                    pipeline.build(replay)
                    days.append(replay.execute("SELECT report_date FROM stg_report_date").fetchone()[0])
                    self.assertEqual(replay.execute("SELECT max(report_as_of_date)::DATE, count(*) FROM int_hist_date_spine").fetchone()[0], days[-1])
                    sentinel = replay.execute("SELECT count(*) FROM int_customer_universe WHERE customer_path = 'not applicable'").fetchone()[0]
                    self.assertEqual(sentinel, 1)
                self.assertEqual(days, [date(2002, 12, 31 - left) for left in range(batches, -1, -1)])

    def test_arrival_batches_only_insert_and_replay_the_final_current_versions(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, fixture() as final, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            generate.prepare(final, "base", report_date=date(2002, 12, 31))
            step = {"insert_pct": "30", "update_pct": "0", "delete_pct": "0"}
            root = Path(folder) / "plan"
            manifest = mutations.plan(planner, root, mode="insertion", steps=[step, step])
            mutations.load_initial(replay, manifest, root)
            for table, key in mutations.VERSION_KEYS.items():
                # The initial image has one current version per key.
                self.assertEqual(replay.execute(f"SELECT count(*) FROM (SELECT {key} FROM {table} WHERE is_current GROUP BY ALL HAVING count(*) > 1)").fetchone()[0], 0, table)
            for batch in manifest["batches"]:
                self.assertEqual({operation["kind"] for operation in batch["operations"]}, {"insert"})
                # Attribute histories keep receiving new versions, all current.
                versions = [operation for operation in batch["operations"] if operation["table"] in mutations.VERSION_KEYS]
                self.assertTrue(versions)
                for operation in versions:
                    self.assertEqual(replay.execute("SELECT bool_and(is_current) FROM read_parquet(?)", [str(root / operation["after"]["path"])]).fetchone()[0], True)
                mutations.apply_batch(replay, manifest, root, batch)
            latest = lambda connection, table, key: connection.execute(f"""SELECT * EXCLUDE (rn) FROM (SELECT *, row_number() OVER
                (PARTITION BY {key} ORDER BY {mutations.VERSION_ORDER}) AS rn FROM {table} WHERE is_current) WHERE rn = 1 ORDER BY _source_row_id""").fetchall()
            for table in mutations.sources():
                if table in mutations.VERSION_KEYS:
                    # Predecessors stay current; the latest current version per key is the generated current row.
                    key = mutations.VERSION_KEYS[table]
                    self.assertEqual(latest(replay, table, key), final.execute(f"SELECT * FROM {table} WHERE is_current ORDER BY _source_row_id").fetchall(), table)
                    expected = final.execute(f"SELECT * EXCLUDE (is_current) FROM {table} ORDER BY _source_row_id").fetchall()
                    self.assertEqual(replay.execute(f"SELECT * EXCLUDE (is_current) FROM {table} ORDER BY _source_row_id").fetchall(), expected, table)
                else:
                    # Replaying every batch reproduces the generated final state exactly.
                    expected = final.execute(f"SELECT * FROM {table} ORDER BY _source_row_id").fetchall()
                    self.assertEqual(replay.execute(f"SELECT * FROM {table} ORDER BY _source_row_id").fetchall(), expected, table)

    def test_mixed_updates_latest_history_versions_retains_event_months_and_inserts_arrivals(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            step = {"insert_pct": "30", "update_pct": "30", "delete_pct": "20"}
            root = Path(folder) / "plan"
            manifest = mutations.plan(planner, root, mode="mixed", steps=[step, step])
            mutations.load_initial(replay, manifest, root)
            read = lambda image: {row[0] for row in replay.execute("SELECT _source_row_id FROM read_parquet(?)", [str(root / image["path"])]).fetchall()}
            seen = {"update": 0, "delete": 0, "insert": 0}
            for batch in manifest["batches"]:
                latest = {table: {row[0] for row in replay.execute(f"""SELECT _source_row_id FROM (SELECT _source_row_id, row_number() OVER
                    (PARTITION BY {key} ORDER BY {mutations.VERSION_ORDER}) AS rn FROM {table} WHERE is_current) WHERE rn = 1""").fetchall()}
                    for table, key in mutations.VERSION_KEYS.items()}
                kinds = [operation["kind"] for operation in batch["operations"]]
                # Retention runs first, then in-place updates, then the arrival slice.
                self.assertEqual(kinds, sorted(kinds, key=["delete", "update", "insert"].index))
                deleted = {operation["table"] for operation in batch["operations"] if operation["kind"] == "delete"}
                self.assertEqual(deleted, set(mutations.EVENT_TABLES))
                mutations.apply_batch(replay, manifest, root, batch)
                for operation in batch["operations"]:
                    table, kind = operation["table"], operation["kind"]
                    seen[kind] += (operation["after"] or operation["before"])["rows"]
                    if kind == "update" and table in mutations.VERSION_KEYS:
                        # History updates change the latest current version in place.
                        self.assertTrue(read(operation["before"]) <= latest[table], table)
                    if kind == "delete":
                        self.assertEqual({key: operation["retention"][key] for key in ("column", "through")}, {"column": "event_month", "through": batch["retention_through"]})
            self.assertGreater(min(seen.values()), 0)
            self.assertEqual(manifest["settings"]["history_mutations"], {"update": "latest_current_version", "delete": "none"})

    def test_retention_drops_the_oldest_whole_months_and_advances_each_batch(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            union = " UNION ALL ".join(f"SELECT event_month FROM {table}" for table in mutations.EVENT_TABLES)
            root = Path(folder) / "plan"
            step = {"insert_pct": "0", "update_pct": "0", "delete_pct": "10"}
            tiny = {"insert_pct": "0", "update_pct": "0", "delete_pct": "0.0001"}
            manifest = mutations.plan(planner, root, mode="deletes", steps=[step, step, tiny])
            self.assertEqual(manifest["settings"]["source_partitions"], {table: ["event_month"] for table in mutations.EVENT_TABLES})
            mutations.load_initial(replay, manifest, root)
            previous = None
            for batch in manifest["batches"]:
                months = replay.execute(f"SELECT event_month, count(*) FROM ({union}) GROUP BY 1 ORDER BY 1").fetchall()
                total, through = sum(rows for _, rows in months), batch["retention_through"]
                # The cutoff advances and always drops at least one whole month.
                self.assertTrue(previous is None or through > previous)
                self.assertGreaterEqual(through, months[0][0])
                previous = through
                cumulative, errors = 0, []
                for month, rows in months:
                    cumulative += rows
                    errors.append((abs(cumulative - total * float(batch["percentages"]["delete_pct"]) / 100), month))
                # The month count is the one closest to the requested share.
                self.assertEqual(through, min(errors)[1])
                self.assertEqual({operation["table"] for operation in batch["operations"]}, set(mutations.EVENT_TABLES))
                for operation in batch["operations"]:
                    table = operation["table"]
                    self.assertEqual(operation["kind"], "delete")
                    expected = replay.execute(f"SELECT count(*) FROM {table} WHERE event_month <= ?", [through]).fetchone()[0]
                    self.assertEqual(operation["before"]["rows"], expected, table)
                mutations.apply_batch(replay, manifest, root, batch)
                self.assertGreater(replay.execute(f"SELECT min(event_month) FROM ({union})").fetchone()[0], through)
            # Histories, the registry and static sources are never deleted.
            for table in mutations.sources():
                if table not in mutations.EVENT_TABLES:
                    self.assertEqual(replay.execute(f"SELECT count(*) FROM {table}").fetchone()[0], manifest["initial"][table]["rows"], table)

    def test_updates_only_update_and_initial_images_follow_arrival_order(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            root = Path(folder) / "plan"
            manifest = mutations.plan(planner, root, mode="updates")
            for batch in manifest["batches"]:
                self.assertEqual({operation["kind"] for operation in batch["operations"]}, {"update"})
                self.assertNotIn("retention_through", batch)
            for table, expression in mutations.ARRIVALS.items():
                path = str(root / manifest["initial"][table]["path"])
                disorder = planner.execute(f"""SELECT count(*) FROM (SELECT {expression} AS arrival,
                    lag({expression}) OVER (ORDER BY file_row_number) AS previous FROM read_parquet(?, file_row_number=true))
                    WHERE arrival < previous""", [path]).fetchone()[0]
                self.assertEqual(disorder, 0, table)

    def test_read_only_planning_rejects_modes_requiring_source_mutations(self):
        for mode in ('mixed', 'updates', 'deletes'):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, 'insert-only'):
                mutations.plan(None, 'unused', mode=mode, mutate_source=False)

    def test_days_mode_is_rejected(self):
        self.assertNotIn('days', mutations.MODES)
        with tempfile.TemporaryDirectory() as folder, self.assertRaisesRegex(ValueError, 'unknown mutation mode'):
            mutations.plan(None, Path(folder) / 'plan', mode='days')
        with self.assertRaises(TypeError):
            mutations.plan(None, 'unused', days=3)

    def test_cli_imports_existing_experiment_percentages_and_checks_scale(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as connection:
            root = Path(folder)
            generate.prepare(connection, "base", report_date=date(2002, 12, 31), base_scale_factor=1)
            connection.execute("ATTACH " + generate.quote(root / "input.duckdb") + " AS exported")
            connection.execute("COPY FROM DATABASE memory TO exported")
            connection.execute("DETACH exported")
            experiment = {"scale_factor":1,"batch_1_pct":50,"batch_2_insert_pct":20,
                          "batch_2_update_pct":30,"batch_2_delete_pct":10,"batch_3_pct":40}
            path = root / "experiment.json"
            path.write_text(json.dumps({"experiments":[experiment]}))
            command = [sys.executable,str(mutations.HERE / "mutations.py"),"--database",str(root / "input.duckdb"),
                       "--output-dir",str(root / "plan"),"--mode","mixed","--batches","3","--experiment",str(path)]
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            manifest = json.loads((root / "plan/manifest.json").read_text())
            self.assertEqual(manifest["settings"]["initial_pct"], "50")
            self.assertEqual(manifest["settings"]["steps"][0], {"insert_pct":20,"update_pct":30,"delete_pct":10})
            self.assertEqual(manifest["settings"]["steps"][1]["insert_pct"], 40)
            experiment["scale_factor"] = 2
            path.write_text(json.dumps(experiment))
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("scale factor differs", result.stderr)

    def test_all_modes_recompute_and_validate_every_model_after_every_batch(self):
        for mode in mutations.MODES:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                with fixture() as planner:
                    generate.prepare(planner, "base", report_date=date(2002, 12, 31))
                    percentages = {"insert_pct": "20" if mode in ("insertion", "repeated_insertions", "mixed") else "0",
                                   "update_pct": "30" if mode in ("updates", "mixed") else "0",
                                   "delete_pct": "20" if mode in ("deletes", "mixed") else "0"}
                    manifest = mutations.plan(planner, root / "plan", mode=mode,
                                              steps=[dict(percentages) for _ in range(2)])
                with contextlib.redirect_stdout(io.StringIO()):
                    results = benchmark.run(root / "plan/manifest.json", root / "run")
                self.assertEqual(len(results["batches"]), 3)
                for batch in results["batches"]:
                    self.assertEqual(batch["reference_check"]["models_checked"], 98)
                    self.assertEqual(len(batch["cardinality_checks"]), 10)
                    self.assertEqual(batch["configuration"]["report_date"], "2002-12-31")
                self.assertEqual(results["batches"][-1]["source_rows"], manifest["batches"][-1]["source_rows"])

    def test_update_trace_is_identical_across_batch_boundaries(self):
        def trace(root, widths):
            with fixture() as planner, duckdb.connect() as replay:
                generate.prepare(planner, "base", report_date=date(2002, 12, 31))
                manifest = mutations.plan(planner, root, mode="updates", steps=[
                    {"insert_pct": "0", "update_pct": width, "delete_pct": "0"}
                    for width in widths
                ])
                mutations.load_initial(replay, manifest, root)
                changes = []
                for batch in manifest["batches"]:
                    mutations.apply_batch(replay, manifest, root, batch)
                    for operation in batch["operations"]:
                        for side in ("before", "after"):
                            image = operation[side]
                            rows = replay.execute("SELECT to_json(r) FROM read_parquet(?) r",
                                                  [str(root / image["path"])]).fetchall()
                            changes.extend((side, operation["table"], row[0]) for row in rows)
                final = {
                    table: replay.execute(f"SELECT * FROM {table} ORDER BY _source_row_id").fetchall()
                    for table in mutations.sources()
                }
                return changes, final

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            combined, combined_state = trace(root / "combined", ["100", "1.0001"])
            split, split_state = trace(root / "split", ["99", "1", "0.33335", "0.33335", "0.3334"])
            self.assertGreater(len(combined), 0)
            self.assertCountEqual(combined, split)
            self.assertEqual(combined_state, split_state)

    def test_replay_matches_planned_source_payloads(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            step = {"insert_pct": "40", "update_pct": "30", "delete_pct": "20"}
            manifest = mutations.plan(planner, Path(folder) / "plan", mode="mixed", steps=[step, step])
            mutations.load_initial(replay, manifest, Path(folder) / "plan")
            for batch in manifest["batches"]:
                mutations.apply_batch(replay, manifest, Path(folder) / "plan", batch)
            for table in mutations.sources():
                planned = planner.execute(f"SELECT * FROM {table} ORDER BY _source_row_id").fetchall()
                observed = replay.execute(f"SELECT * FROM {table} ORDER BY _source_row_id").fetchall()
                self.assertEqual(planned, observed, table)

    def test_empty_initial_state_and_full_delete_keep_all_models_valid(self):
        scenarios = [
            ("insertion", "0", {"insert_pct":"100","update_pct":"0","delete_pct":"0"}),
            ("deletes", "100", {"insert_pct":"0","update_pct":"0","delete_pct":"100"}),
        ]
        for mode, initial, step in scenarios:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder, fixture() as connection:
                generate.prepare(connection, "base", report_date=date(2002, 12, 31))
                root = Path(folder)
                mutations.plan(connection, root / "plan", mode=mode, initial_pct=initial, steps=[step])
                with contextlib.redirect_stdout(io.StringIO()):
                    results = benchmark.run(root / "plan/manifest.json", root / "run")
                empty_batch = results["batches"][0 if mode == "insertion" else 1]
                self.assertEqual(empty_batch["model_rows"]["fact_purchase_quantity_monthly_snapshot"], 0)
                self.assertEqual(empty_batch["model_rows"]["int_hist_active_candidates_28d"], 0)

    def test_image_corruption_and_wrong_plan_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            root = Path(folder) / "plan"
            manifest = mutations.plan(planner, root)
            mutations.load_initial(replay, manifest, root)
            wrong = {**manifest, "plan_id":"another-plan"}
            with self.assertRaisesRegex(ValueError, "does not match"):
                mutations.apply_batch(replay, wrong, root, manifest["batches"][0])
            image = manifest["batches"][0]["operations"][0]["after"]
            path = root / image["path"]
            path.write_bytes(path.read_bytes() + b"corrupted")
            with self.assertRaisesRegex(ValueError, "checksum"):
                mutations.apply_batch(replay, manifest, root, manifest["batches"][0])
            self.assertEqual(replay.execute("SELECT number FROM xt_applied_batch").fetchone()[0], 1)

    def test_repeated_insertions_keep_payloads_but_use_new_physical_keys(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            step = {"insert_pct": "100", "update_pct": "0", "delete_pct": "0"}
            manifest = mutations.plan(planner, Path(folder) / "plan", mode="repeated_insertions", steps=[step] * 4)
            mutations.load_initial(replay, manifest, Path(folder) / "plan")
            initial_count, initial_sum = replay.execute("SELECT count(*),sum(purchase_quantity) FROM ext_purchase_usage_events").fetchone()
            previous_keys = set()
            for round_number, batch in enumerate(manifest["batches"], 2):
                image = next(op["after"] for op in batch["operations"] if op["table"] == "ext_purchase_usage_events")
                file = Path(folder) / "plan" / image["path"]
                inserted_keys = {row[0] for row in replay.execute("SELECT _source_row_id FROM read_parquet(?)", [str(file)]).fetchall()}
                self.assertFalse(previous_keys & inserted_keys)
                previous_keys |= inserted_keys
                difference = replay.execute("SELECT count(*) FROM ((SELECT * EXCLUDE(_source_row_id) FROM read_parquet(?) EXCEPT ALL SELECT * EXCLUDE(_source_row_id) FROM read_parquet(?)) UNION ALL (SELECT * EXCLUDE(_source_row_id) FROM read_parquet(?) EXCEPT ALL SELECT * EXCLUDE(_source_row_id) FROM read_parquet(?)))", [str(file),str(Path(folder)/"plan"/manifest["initial"]["ext_purchase_usage_events"]["path"])]*2).fetchone()[0]
                self.assertEqual(difference, 0)
                mutations.apply_batch(replay, manifest, Path(folder) / "plan", batch)
                count, total = replay.execute("SELECT count(*),sum(purchase_quantity) FROM ext_purchase_usage_events").fetchone()
                self.assertEqual(count, initial_count * round_number)
                self.assertEqual(total, initial_sum * round_number)

    def test_percentages_are_validated_before_writing(self):
        for value in ["NaN", "Infinity", "-1", "101", "garbage"]:
            with self.assertRaises(ValueError):
                mutations.percentage(value)
        with tempfile.TemporaryDirectory() as folder, fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            path = Path(folder) / "plan"
            with self.assertRaisesRegex(ValueError, "sum"):
                mutations.plan(connection, path, mode="mixed", steps=[{"insert_pct":"0","update_pct":"60","delete_pct":"60"}])
            self.assertFalse(path.exists())

    def test_failed_batch_rolls_back_and_replayed_batch_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as planner, duckdb.connect() as replay:
            generate.prepare(planner, "base", report_date=date(2002, 12, 31))
            manifest = mutations.plan(planner, Path(folder) / "plan", mode="updates", steps=[{"insert_pct":"0","update_pct":"100","delete_pct":"0"}])
            mutations.load_initial(replay, manifest, Path(folder) / "plan")
            total = replay.execute("SELECT sum(purchase_quantity) FROM ext_purchase_usage_events").fetchone()[0]
            # A later feed fails after the purchase update would already run.
            replay.execute("UPDATE ext_customer_status_events SET customer_status='unexpected'")
            with self.assertRaisesRegex(ValueError, "before-image"):
                mutations.apply_batch(replay, manifest, Path(folder) / "plan", manifest["batches"][0])
            self.assertEqual(replay.execute("SELECT sum(purchase_quantity) FROM ext_purchase_usage_events").fetchone()[0], total)
            self.assertEqual(replay.execute("SELECT number FROM xt_applied_batch").fetchone()[0], 1)
            # Restore from the initial image and retry the same atomic batch.
            path = str(Path(folder)/"plan"/manifest["initial"]["ext_customer_status_events"]["path"])
            replay.execute("CREATE OR REPLACE TABLE ext_customer_status_events AS SELECT * FROM read_parquet(?)", [path])
            mutations.apply_batch(replay, manifest, Path(folder) / "plan", manifest["batches"][0])
            with self.assertRaisesRegex(ValueError, "once"):
                mutations.apply_batch(replay, manifest, Path(folder) / "plan", manifest["batches"][0])

    def test_plan_identity_includes_modes_batches_and_bindings(self):
        with tempfile.TemporaryDirectory() as folder:
            identifiers = []
            for index, settings in enumerate([{}, {"mode":"updates"}, {"mutation_cohort":"hot"}, {"seed":31}]):
                with fixture() as connection:
                    generate.prepare(connection, "base", report_date=date(2002, 12, 31))
                    manifest = mutations.plan(connection, Path(folder) / str(index), **settings)
                    identifiers.append(manifest["plan_id"])
            self.assertEqual(len(set(identifiers)), 4)

    def test_mutation_cohort_leaves_other_households_unchanged(self):
        with tempfile.TemporaryDirectory() as folder, fixture() as connection:
            generate.prepare(connection, "base", skew="skewed", report_date=date(2002, 12, 31))
            cold = {table: connection.execute(f"SELECT * FROM {table} WHERE {mutations.cohort_predicate(table, 'cold')} ORDER BY _source_row_id").fetchall() for table in mutations.UPDATES}
            step = {"insert_pct":"100","update_pct":"100","delete_pct":"0"}
            manifest = mutations.plan(connection, Path(folder) / "plan", mode="mixed", steps=[step], mutation_cohort="hot")
            self.assertEqual(manifest["settings"]["mutation_cohort"], "hot")
            for table, expected in cold.items():
                observed = connection.execute(f"SELECT * FROM {table} WHERE {mutations.cohort_predicate(table, 'cold')} ORDER BY _source_row_id").fetchall()
                self.assertEqual(expected, observed, table)


if __name__ == "__main__":
    unittest.main()
