"""Execute the workload over small TPC-DS-shaped inputs, without downloads."""

import json
import tempfile
import unittest
import unittest.mock
from datetime import date
from pathlib import Path

import duckdb

import generate
import mutations
import pipeline


def fixture():
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA base")
    connection.execute("""CREATE TABLE base.customer AS
        SELECT n+1 AS c_customer_sk, 'customer-' || n AS c_customer_id FROM range(10) c(n)""")
    connection.execute("""CREATE TABLE base.item AS
        SELECT n+1 AS i_item_sk, 'item-' || (n//2) AS i_item_id,
               'Retail' AS i_category, CAST(12.34 AS DECIMAL(7,2)) AS i_current_price,
               'Item ' || (n//2) AS i_item_desc FROM range(6) i(n)""")
    connection.execute("""CREATE TABLE base.date_dim AS
        SELECT CASE WHEN n<0 THEN 1000-n ELSE n+1 END AS d_date_sk, DATE '2002-11-01'+n::INTEGER AS d_date FROM range(-800, 61) d(n)""")
    connection.execute("CREATE TABLE base.time_dim AS SELECT 1 AS t_time_sk, 50400 AS t_time")
    for table, prefix, customer, order in [
        ("store_sales", "ss", "customer_sk", "ticket_number"),
        ("catalog_sales", "cs", "bill_customer_sk", "order_number"),
        ("web_sales", "ws", "bill_customer_sk", "order_number"),
    ]:
        connection.execute(f"""CREATE TABLE base.{table} AS
            SELECT CASE WHEN d.n=0 THEN 1 WHEN d.n=1 THEN 15 ELSE 61 END AS {prefix}_sold_date_sk,
                   1 AS {prefix}_sold_time_sk, i.n+1 AS {prefix}_item_sk,
                   c.n+1 AS {prefix}_{customer}, c.n*10+d.n AS {prefix}_{order},
                   2 AS {prefix}_quantity, CAST(12.34 AS DECIMAL(7,2)) AS {prefix}_sales_price
            FROM range(10) c(n) CROSS JOIN range(6) i(n) CROSS JOIN range(3) d(n)""")
    connection.execute("INSERT INTO base.store_sales VALUES (61,1,1,NULL,999,3,12.34),(NULL,1,1,1,998,4,12.34)")
    return connection


class WorkloadTests(unittest.TestCase):
    def test_binary_key_count_with_small_budget_retains_null_and_duplicate_semantics(self):
        with tempfile.TemporaryDirectory() as folder, duckdb.connect(config={
            'memory_limit':'64MB', 'threads':1, 'temp_directory':folder,
            'max_temp_directory_size':'1GB',
        }) as connection:
            identities = ["md5(n::VARCHAR)::UUID",
                          "('0000'||"+generate.row_identity(2,'n//2','n%2+1')+")::UUID"]
            for identity in identities:
                with self.subTest(identity=identity):
                    counts = generate.key_counts(connection, f"""SELECT {identity} AS key FROM (
                        SELECT n FROM range(2000000) t(n) UNION ALL SELECT 0
                        UNION ALL SELECT 1 UNION ALL SELECT NULL::BIGINT) rows""")
                    self.assertEqual(counts, (2000003, 2000000))

    def test_structured_identity_boundaries_do_not_overlap_or_truncate(self):
        with duckdb.connect() as connection:
            identities = []
            for family in (0, 1, 65535):
                for ordinal in (0, 1, 2**64-1):
                    for suffix in (0, 1, 2**32-1):
                        token = connection.execute('SELECT lower('+generate.row_identity(family,ordinal,suffix)+')').fetchone()[0]
                        self.assertEqual(token,f'{family:04x}{ordinal:016x}{suffix:08x}')
                        identities.append('0012'+token)
            self.assertEqual(len(set(identities)),len(identities))
            for parts in [('NULL',0,0),(0,'NULL',0),(0,0,'NULL')]:
                self.assertIsNone(connection.execute('SELECT '+generate.row_identity(*parts)).fetchone()[0])
            for family,ordinal,suffix in [(-1,0,0),(65536,0,0),(0,-1,0),(0,2**64,0),(0,0,-1),(0,0,2**32)]:
                with self.subTest(components=(family,ordinal,suffix)), self.assertRaises(duckdb.Error):
                    connection.execute('SELECT '+generate.row_identity(family,ordinal,suffix)).fetchone()

    def test_population_quotas_are_exact_and_regionized(self):
        settings = generate.targets()
        for skew in generate.SKEWS:
            with self.subTest(skew=skew), fixture() as connection:
                config = generate.prepare(connection, 'base', skew=skew, report_date=date(2002, 12, 31))
                population = {row[0]: row[1:] for row in connection.execute("""SELECT region, customers, containers, engagements,
                    live_engagements, rel_purchase, billed, assessed, capacity_omitted FROM xt_population""").fetchall()}
                self.assertEqual(len(population), settings['regions'])
                self.assertEqual(config['benchmark_region'], 'r00')
                actual = {row[0]: row[1:] for row in connection.execute("""SELECT c.region, count(*), count(*) FILTER (WHERE is_container),
                    (SELECT count(*) FROM xt_engagements e WHERE e.region = c.region),
                    (SELECT count(*) FILTER (WHERE is_live) FROM xt_engagements e WHERE e.region = c.region),
                    (SELECT count(*) FILTER (WHERE relationship_type = 'purchase') FROM xt_engagements e WHERE e.region = c.region),
                    (SELECT count(*) FILTER (WHERE billed) FROM xt_engagements e WHERE e.region = c.region),
                    (SELECT count(*) FILTER (WHERE assessed) FROM xt_engagements e WHERE e.region = c.region),
                    (SELECT count(*) FILTER (WHERE capacity_omitted) FROM xt_engagements e WHERE e.region = c.region)
                    FROM xt_customers c GROUP BY c.region""").fetchall()}
                self.assertEqual({key: value for key, value in population.items() if key in actual}, actual)
                minimum = settings['benchmark_minimums']
                bench = population['r00']
                self.assertGreaterEqual(bench[0], minimum['customers'])
                self.assertGreaterEqual(bench[4], minimum['purchase'])
                self.assertGreaterEqual(bench[7], minimum['capacity_omitted'])
                # Engagements inherit their container's account and household cohort.
                self.assertEqual(connection.execute("""SELECT count(*) FROM xt_engagements e JOIN xt_customers c ON c._customer_key = e._container_key
                    WHERE NOT c.is_container OR c.account_id <> e.account_id OR c.household_cohort <> e.household_cohort""").fetchone()[0], 0)
                # Filler regions carry 97.5% of raw rows, so staging keeps about 2.5%.
                rows, staged = connection.execute("SELECT count(*), count(*) FILTER (WHERE region_partition = 'r00') FROM ext_engagement_status_events").fetchone()
                self.assertLess(staged / rows, 0.25)

    def test_zipf_exponent_hits_the_requested_top_share(self):
        for count, share in [(4, 0.25), (162, 0.25), (99, 0.834), (1128, 0.2427)]:
            exponent = generate.zipf_exponent(count, share)
            self.assertAlmostEqual(1 / sum(rank ** -exponent for rank in range(1, count + 1)), share, places=6)
        self.assertEqual(generate.zipf_exponent(3, 0.25), 0.0)

    def test_skew_flag_controls_the_largest_owner_share(self):
        shares = {}
        for skew in generate.SKEWS:
            with fixture() as connection:
                generate.prepare(connection, 'base', skew=skew, report_date=date(2002, 12, 31))
                shares[skew] = connection.execute("""SELECT max(n)::DOUBLE / sum(n) FROM (SELECT count(*) AS n FROM xt_customers
                    WHERE region = 'r00' GROUP BY account_id)""").fetchone()[0]
        self.assertGreater(shares['skewed'], shares['normal'])
        with fixture() as connection, self.assertRaisesRegex(ValueError, 'skew'):
            generate.prepare(connection, 'base', skew='calibrated')

    def test_source_projections_preserve_tables_keys_and_statistics(self):
        for skew in generate.SKEWS:
            with self.subTest(skew=skew), fixture() as tables, fixture() as views:
                expected = generate.prepare(tables, 'base', skew=skew, report_date=date(2002, 12, 31))
                actual = generate.prepare(views, 'base', skew=skew, report_date=date(2002, 12, 31), source_views=True)
                self.assertEqual(actual, expected)
                self.assertEqual(generate.statistics(views), generate.statistics(tables))
                stats = generate.statistics(views)
                rows, keys = views.execute("""SELECT count(*), count(DISTINCT engagement_registry_key) FROM ext_engagement_status_events
                    WHERE region_partition='r00' AND event_month BETWEEN '200201' AND '200212'""").fetchone()
                self.assertEqual((stats['status_event_rows'], stats['status_registry_keys']), (rows,keys))
                cohorts = views.execute("""SELECT e.household_cohort, count(*), count(DISTINCT s.engagement_registry_key)
                    FROM ext_engagement_status_events s JOIN xt_engagements e USING (engagement_registry_key)
                    WHERE s.region_partition='r00' GROUP BY 1 ORDER BY 1""").fetchall()
                self.assertEqual(stats['cohorts'], [{'cohort':c,'events':n,'registry_keys':k} for c,n,k in cohorts])
                for namespace, name in enumerate(json.loads((generate.HERE / 'source-schema.json').read_text()),1):
                    invalid = views.execute(f"SELECT count(*) FROM {name} WHERE _source_row_id IS NULL OR length(_source_row_id)<>32 OR substr(_source_row_id,1,4)<>'{namespace:04x}'").fetchone()[0]
                    self.assertEqual(invalid,0,name)
                    self.assertEqual(views.execute(f'SELECT * FROM {name} ORDER BY _source_row_id').fetchall(),
                                     tables.execute(f'SELECT * FROM {name} ORDER BY _source_row_id').fetchall(), name)
                self.assertEqual(views.execute("SELECT count(*) FROM information_schema.tables WHERE table_type='VIEW' AND table_name LIKE 'ext_%'").fetchone()[0], 19)

    def test_sql_dependencies_match_mapping(self):
        configuration = {"report_date": "2002-12-31", "history_months": 12}
        with duckdb.connect() as connection:
            with self.assertRaisesRegex(ValueError, "region"):
                pipeline.render_model("stg_entity_registry", {**configuration, "benchmark_region": "r00' OR TRUE --"})
            self.assertIn("region_partition = 'r07'", pipeline.render_model("stg_entity_registry", {**configuration, "benchmark_region": "r07"}))
            for name, row in pipeline.mapping().items():
                actual = connection.get_table_names(pipeline.render_model(name, configuration))
                expected = set(filter(None, row["parent_models"].split(";")))
                if row["extension_source"]:
                    expected.add(row["extension_source"])
                if name == "meta_ingestion":
                    self.assertEqual(actual, set())
                    self.assertEqual(len(expected), 4)
                else:
                    self.assertEqual(actual, expected, name)

    def test_scale_follows_tpcds_sales_lines_and_vocabulary(self):
        with fixture() as connection:
            config = generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            self.assertEqual(config["sales_lines"], 542)
            self.assertAlmostEqual(config["scale"], 542 / generate.targets()["sales_lines_sf100"])
            self.assertEqual(config["skew"], "normal")
            self.assertNotIn("profile", config)
            self.assertEqual(connection.execute("SELECT count(*) FROM ext_price_catalog").fetchone()[0], 3)
            self.assertEqual(connection.execute("""SELECT count(*) FROM xt_customers c
                WHERE split_part(split_part(customer_path, '/', 3), '-r', 1) NOT IN (SELECT lower(c_customer_id) FROM base.customer)""").fetchone()[0], 0)
            self.assertFalse(config["base_rows_transformed"])
        # Without an explicit report date the window ends at the last sale.
        with fixture() as connection:
            self.assertEqual(generate.prepare(connection, "base")["report_date"], "2002-12-31")

    def test_all_models_and_independent_cardinality_checks(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            result = pipeline.build(connection)
            self.assertEqual(len(result["model_rows"]), 98)
            checks = pipeline.validate(connection, result["model_rows"])
            self.assertEqual(len(checks), 10)
            self.assertGreater(checks["monthly_quantity"]["actual_rows"], 0)
            self.assertEqual(result["model_rows"]["meta_ingestion"], 1)
            self.assertGreater(result["model_rows"]["int_engagement_observation_latest"], 0)

    def test_daily_evaluated_running_window_propagates_a_late_correction(self):
        config = {"report_date": "2002-12-31", "history_months": 12}
        sql = pipeline.render_model("fact_engagement_status_evaluated_daily_hist_12m", config)
        with duckdb.connect() as connection:
            connection.execute("""
                CREATE TABLE int_hist_active_daily AS
                SELECT report_as_of_date, NULL::BIGINT AS household_id, household_key,
                       1 AS product_version_key, 1 AS product_tier_key, 1 AS preference_key,
                       NULL::VARCHAR AS service_role, 'web' AS reported_platform,
                       'regular' AS policy_type, engagement_registry_key,
                       1 AS allocated_units, 1 AS order_line_count,
                       NULL::VARCHAR AS customer_path, 0 AS parent_capacity, 0 AS parent_limit,
                       TRUE AS is_evaluated
                FROM (VALUES
                    (DATE '2002-12-01', 1, 'a'), (DATE '2002-12-01', 1, 'a'),
                    (DATE '2002-12-01', 1, 'b'), (DATE '2002-12-02', 1, NULL),
                    (DATE '2002-12-03', 1, 'a'), (DATE '2002-12-03', 2, 'a')
                ) AS t(report_as_of_date, household_key, engagement_registry_key)
            """)
            result = f"""
                SELECT household_key, report_as_of_date, evaluated_engagements,
                       running_evaluated_engagement_days
                FROM ({sql}) AS fact
                ORDER BY household_key, report_as_of_date
            """
            self.assertEqual(connection.execute(result).fetchall(), [
                (1, date(2002, 12, 1), 2, 2),
                (1, date(2002, 12, 3), 1, 3),
                (2, date(2002, 12, 3), 1, 1),
            ])
            connection.execute("""
                UPDATE int_hist_active_daily
                SET engagement_registry_key = 'a'
                WHERE household_key = 1 AND report_as_of_date = DATE '2002-12-01'
                  AND engagement_registry_key = 'b'
            """)
            self.assertEqual(connection.execute(result).fetchall(), [
                (1, date(2002, 12, 1), 1, 1),
                (1, date(2002, 12, 3), 1, 2),
                (2, date(2002, 12, 3), 1, 1),
            ])

    def test_null_safe_household_joins_preserve_original_model_bags(self):
        with fixture() as connection:
            configuration = generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            pipeline.build(connection)
            # Null and zero identifiers must remain distinct, including duplicate inputs.
            for suffix in ("28d", "7d", "daily"):
                parent = "int_hist_unpivoted_" + suffix
                connection.execute(f"UPDATE {parent} SET household_id=NULL WHERE household_key=(SELECT min(household_key) FROM {parent})")
                connection.execute(f"INSERT INTO {parent} SELECT * REPLACE (0 AS household_id) FROM {parent} WHERE household_id IS NULL ORDER BY report_as_of_date LIMIT 1")
                connection.execute(f"INSERT INTO {parent} SELECT * FROM {parent} WHERE household_id IS NULL ORDER BY report_as_of_date LIMIT 1")
            self.assertGreater(connection.execute("SELECT count(*) FROM int_hist_unpivoted_28d WHERE household_id IS NULL").fetchone()[0], 0)
            checked = []
            predicate = "a.household_id IS NOT DISTINCT FROM m.household_id"
            original = "(a.household_id = m.household_id OR (a.household_id IS NULL AND m.household_id IS NULL))"
            for name in pipeline.mapping():
                sql = pipeline.render_model(name, configuration)
                if predicate not in sql:
                    continue
                connection.execute(f"CREATE OR REPLACE TABLE {name} AS {sql}")
                reference = sql.replace(predicate, original)
                difference = connection.execute(f"""SELECT count(*) FROM (
                    (SELECT * FROM {name} EXCEPT ALL SELECT * FROM ({reference}))
                    UNION ALL
                    (SELECT * FROM ({reference}) EXCEPT ALL SELECT * FROM {name})
                )""").fetchone()[0]
                self.assertEqual(difference, 0, name)
                checked.append(name)
            self.assertEqual(len(checked), 9)

    def test_repeatable_metadata_and_input_identity(self):
        configs, digests = [], []
        for reverse in [False, True]:
            with fixture() as connection:
                if reverse:
                    connection.execute("CREATE OR REPLACE TABLE base.store_sales AS SELECT * FROM base.store_sales ORDER BY ss_ticket_number DESC,ss_item_sk DESC")
                configs.append(generate.prepare(connection, "base", seed=31, report_date=date(2002, 12, 31)))
                digests.append(connection.execute("SELECT bit_xor(md5_number(to_json(t))) FROM ext_engagement_channel_history t").fetchone()[0])
        self.assertEqual(configs[0]["dataset_id"], configs[1]["dataset_id"])
        self.assertEqual(digests[0], digests[1])
        with fixture() as connection:
            connection.execute("UPDATE base.customer SET c_customer_id='renamed' WHERE c_customer_sk=1")
            config = generate.prepare(connection, "base", seed=31, report_date=date(2002, 12, 31))
            self.assertNotEqual(configs[0]["dataset_id"], config["dataset_id"])

    def test_calibration_report_covers_every_reference_target(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            references = json.loads((generate.HERE / "profiles.json").read_text())["measured_reference_targets"]
            stats = generate.statistics(connection)
            self.assertEqual(set(stats["calibration"]), {entry["metric"] for entry in references})
            self.assertEqual(set(stats["staging_selectivity"]), set(stats["extension_rows"]))
            for table, fraction in stats["staging_selectivity"].items():
                self.assertLessEqual(fraction, 1, table)
            # Channel assessments exist only for assessed purchase engagements.
            self.assertGreater(stats["calibration"]["channel_assessment_nonnull_fraction"]["observed"], 0)

    def test_attribute_histories_have_one_current_version(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            for table, key in [("ext_engagement_capacity_history", "engagement_path"), ("ext_customer_profile_history", "customer_path"),
                               ("ext_account_profile", "account_id"), ("ext_engagement_channel_history", "assessment_key")]:
                keys, current, versions = connection.execute(f"""SELECT count(DISTINCT {key}), count(*) FILTER (WHERE is_current), count(*)
                    FROM {table}""").fetchone()
                self.assertEqual(keys, current, table)
                self.assertGreaterEqual(versions, keys, table)
                self.assertEqual(connection.execute(f"""SELECT count(*) FROM {table} c WHERE is_current AND effective_start <
                    (SELECT max(effective_start) FROM {table} h WHERE h.{key} = c.{key})""").fetchone()[0], 0, table)
            rows, keys = connection.execute("SELECT count(*), count(DISTINCT registry_key) FROM ext_entity_registry").fetchone()
            self.assertEqual(rows, keys)

    def test_history_changes_follow_the_observed_or_the_sensitivity_share(self):
        # Channel history: 8 of 28,338 new rows observed on existing keys. Use all regions for a stable share.
        shares = {}
        for changes in generate.HISTORY_CHANGES:
            with fixture() as connection:
                generate.prepare(connection, "base", history_changes=changes, report_date=date(2002, 12, 31))
                existing, rows = connection.execute("""SELECT count(*) FILTER (WHERE rn > 1), count(*) FROM (
                    SELECT load_time, row_number() OVER (PARTITION BY assessment_key ORDER BY effective_start) AS rn
                    FROM ext_engagement_channel_history) WHERE load_time >= TIMESTAMP '2002-12-08'""").fetchone()
                self.assertGreater(rows, 100)
                shares[changes] = existing / rows
        self.assertLess(shares["observed"], 0.02)
        self.assertAlmostEqual(shares["sensitivity"], 0.25, delta=0.1)
        with fixture() as connection, self.assertRaisesRegex(ValueError, "history changes"):
            generate.prepare(connection, "base", history_changes="half")

    def test_schedules_are_paired_and_drain_to_the_same_outputs(self):
        steps = [mutations.default_percentages("insertion")] * 14
        sources, sizes, outputs = {}, {}, {}
        with tempfile.TemporaryDirectory() as folder:
            for arrivals in generate.ARRIVALS:
                with fixture() as connection:
                    generate.prepare(connection, "base", arrivals=arrivals, report_date=date(2002, 12, 31))
                    directory = Path(folder) / arrivals
                    manifest = mutations.plan(connection, directory, steps=steps)
                    feeds = generate.statistics(connection)["arrivals"]["feeds"]
                    self.assertTrue(all(feed["min_lag_seconds"] >= 0 for feed in feeds.values()))
                with duckdb.connect() as engine:
                    mutations.load_initial(engine, manifest, directory)
                    content = lambda: {table: engine.execute(f"SELECT count(*), bit_xor(md5_number(to_json(t)))::VARCHAR FROM (SELECT COLUMNS(lambda c: c <> 'load_time') FROM {table}) t").fetchone()
                                       for table in mutations.sources()}
                    initial = content()
                    for batch in manifest["batches"]:
                        mutations.apply_batch(engine, manifest, directory, batch)
                    sources[arrivals] = initial, content()
                    pipeline.build(engine)
                    outputs[arrivals] = {model: engine.execute(f"SELECT count(*), bit_xor(md5_number(to_json(t)))::VARCHAR FROM {model} t").fetchone()
                                         for model in pipeline.selected_models()}
                sizes[arrivals] = [sum(op["after"]["rows"] for op in batch["operations"] if op["table"] == "ext_customer_status_events")
                                   for batch in manifest["batches"]]
        # Same logical rows before the first and after the last refresh, and equal model outputs.
        self.assertEqual(sources["uniform"], sources["bursty"])
        self.assertEqual(outputs["uniform"], outputs["bursty"])
        uniform, bursty = sizes["uniform"], sizes["bursty"]
        expected = list(uniform)
        for early in (1, 10):
            expected[early - 1] += expected[early]
            expected[early] = 0
        self.assertEqual(bursty, expected)
        self.assertGreater(min(uniform), 0)

    def test_a_bursty_schedule_never_moves_a_load_into_the_initial_snapshot(self):
        with fixture() as connection, tempfile.TemporaryDirectory() as folder:
            generate.prepare(connection, "base", arrivals="bursty", report_date=date(2002, 12, 31))
            with self.assertRaisesRegex(ValueError, "one more or one fewer"):
                mutations.plan(connection, Path(folder) / "plan", steps=[mutations.default_percentages("insertion")] * 4)
        with fixture() as connection, self.assertRaisesRegex(ValueError, "arrivals"):
            generate.prepare(connection, "base", arrivals="daily")

    def test_equal_timestamp_observations_have_deterministic_winners(self):
        for reverse in [False, True]:
            with fixture() as connection:
                generate.prepare(connection, "base", report_date=date(2002, 12, 31))
                pipeline.build(connection, ["int_engagement_observation_latest"])
                path, parent = connection.execute("SELECT engagement_path,customer_path FROM int_engagement_observation_latest LIMIT 1").fetchone()
                values = [3, 9] if not reverse else [9, 3]
                for units in values:
                    connection.execute("INSERT INTO ext_engagement_observation_events VALUES (?,TIMESTAMP '2002-12-31 23:59:59',?,?,?,'r00','200212',TIMESTAMP '2002-12-31 23:59:59')", [str(units), path, parent, str(units)])
                pipeline.build(connection, ["int_engagement_observation_latest"])
                self.assertEqual(connection.execute("SELECT engagement_reported_units FROM int_engagement_observation_latest WHERE engagement_path=?", [path]).fetchone()[0], 9)

    def test_most_accounts_share_the_unmanaged_household(self):
        targets = json.loads((Path(__file__).parent / "profiles.json").read_text())["generation"]
        minimums = {**targets["benchmark_minimums"], "accounts": 20000, "tenants": 7570, "households": 2150}
        with fixture() as connection, unittest.mock.patch.object(generate, "targets", return_value={**targets, "benchmark_minimums": minimums}):
            configuration = generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            total, unmanaged, zero, tenants, households = connection.execute("""SELECT count(*), count(*) FILTER (WHERE household_id = -1),
                count(*) FILTER (WHERE household_id = 0), count(DISTINCT _tenant), count(DISTINCT household_id) FROM xt_accounts""").fetchone()
            shared = targets["shared_households"]
            self.assertAlmostEqual(unmanaged / total, shared["unmanaged_account_share"], delta=0.02)
            self.assertAlmostEqual(zero / total, shared["zero_account_share"], delta=0.02)
            self.assertEqual((tenants, households), (configuration["tenants"], configuration["households"] + 2))
            self.assertEqual(connection.execute("SELECT count(*) FROM (SELECT _tenant FROM xt_accounts GROUP BY 1 HAVING count(DISTINCT household_id) > 1)").fetchone()[0], 0)

    def test_hot_cold_cohorts_split_households_and_build_valid_models(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            self.assertEqual({row[0] for row in connection.execute("SELECT DISTINCT household_cohort FROM xt_accounts").fetchall()}, {"hot", "cold"})
            cold = pipeline.build(connection, pipeline.PILOT_TARGETS, "cold")
            pipeline.validate(connection, cold["model_rows"])
            hot = pipeline.build(connection, pipeline.PILOT_TARGETS, "hot")
            pipeline.validate(connection, hot["model_rows"])
            full = pipeline.build(connection, pipeline.PILOT_TARGETS)
            self.assertLessEqual(hot["model_rows"]["int_hist_eligible_status"] + cold["model_rows"]["int_hist_eligible_status"],
                                 full["model_rows"]["int_hist_eligible_status"])
            households = connection.execute("SELECT household_type,count(*) FROM dim_household WHERE household_type IN ('hot','cold') GROUP BY 1").fetchall()
            self.assertLessEqual(abs(dict(households)["hot"]-dict(households)["cold"]), 1)

    def test_leading_null_channel_history_uses_full_frame(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            key, status = connection.execute("SELECT assessment_key,store_eligibility FROM ext_engagement_channel_history WHERE is_current AND store_eligibility IS NOT NULL LIMIT 1").fetchone()
            pipeline.build(connection, ["int_channel_status_latest"])
            # Staging keeps one version per key, so feed the window two staged rows directly.
            connection.execute("""INSERT INTO stg_engagement_channel_history
                SELECT assessment_key,NULL,catalog_eligibility,web_eligibility,ingestion_time+INTERVAL 1 DAY,effective_start+INTERVAL 1 DAY
                FROM stg_engagement_channel_history WHERE assessment_key=?""", [key])
            sql = pipeline.render_model("int_channel_status_latest", json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0]))
            self.assertEqual(connection.execute(f"SELECT store_eligibility FROM ({sql}) WHERE assessment_key=?", [key]).fetchall(), [(status,)])

    def test_staging_keeps_the_latest_current_version_of_each_key(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            key = connection.execute("SELECT assessment_key FROM ext_engagement_channel_history WHERE is_current AND store_eligibility IS NOT NULL LIMIT 1").fetchone()[0]
            # An appended version leaves its predecessor current; the later arrival wins.
            connection.execute("""INSERT INTO ext_engagement_channel_history
                SELECT 'new-null',assessment_key,NULL,catalog_eligibility,web_eligibility,
                       ingestion_time+INTERVAL 1 DAY,effective_start+INTERVAL 1 DAY,is_current,region_partition,load_time
                FROM ext_engagement_channel_history WHERE assessment_key=? AND is_current""", [key])
            pipeline.build(connection, ["int_channel_status_latest"])
            self.assertEqual(connection.execute("SELECT count(*) FROM stg_engagement_channel_history WHERE assessment_key=?", [key]).fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT store_eligibility FROM int_channel_status_latest WHERE assessment_key=?", [key]).fetchall(), [(None,)])

    def test_latest_observation_insertion_and_retraction(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            pipeline.build(connection, pipeline.PILOT_TARGETS)
            registry_key, old_key = connection.execute("SELECT engagement_registry_key,assessment_key FROM int_hist_active_28d WHERE report_as_of_date=DATE '2002-12-31' LIMIT 1").fetchone()
            connection.execute("""INSERT INTO ext_engagement_status_events
                SELECT 'new-observation',engagement_registry_key,'20021231','86399',TIMESTAMP '2002-12-31 23:59:59',
                       TIMESTAMP '2003-01-01 00:59:59','new-assessment','20021231','200212','r00',TIMESTAMP '2003-01-01 00:59:59'
                FROM ext_engagement_status_events WHERE engagement_registry_key=? LIMIT 1""", [registry_key])
            result = pipeline.build(connection, pipeline.PILOT_TARGETS + ["int_pit_active_28d"])
            pipeline.validate(connection, result["model_rows"])
            self.assertEqual(connection.execute("SELECT assessment_key FROM int_hist_active_28d WHERE engagement_registry_key=? AND report_as_of_date=DATE '2002-12-31'", [registry_key]).fetchone()[0], "new-assessment")
            self.assertEqual(connection.execute("SELECT assessment_key FROM int_pit_active_28d WHERE engagement_registry_key=?", [registry_key]).fetchone()[0], "new-assessment")
            connection.execute("DELETE FROM ext_engagement_status_events WHERE _source_row_id='new-observation'")
            result = pipeline.build(connection, pipeline.PILOT_TARGETS)
            pipeline.validate(connection, result["model_rows"])
            self.assertEqual(connection.execute("SELECT assessment_key FROM int_hist_active_28d WHERE engagement_registry_key=? AND report_as_of_date=DATE '2002-12-31'", [registry_key]).fetchone()[0], old_key)

    def test_monthly_effective_units_round_half_away_from_zero(self):
        with duckdb.connect() as connection:
            connection.execute("""CREATE TABLE int_engagement_status_transaction AS
                SELECT TIMESTAMP '2002-12-01' AS event_time,
                       'engagement-' || household_key AS engagement_path,
                       household_key, 1 AS account_offer_key, 1 AS account_usage_key,
                       1 AS platform_key, 1 AS preference_key, 1 AS product_tier_key,
                       1 AS product_version_key, 1 AS engagement_type_key, 1 AS mode_key,
                       effective_units::DOUBLE AS effective_units
                FROM (VALUES (1, 0.49), (2, 0.5), (3, -0.5), (4, 1.5),
                             (5, -1.5), (6, NULL)) t(household_key, effective_units)""")
            sql = pipeline.render_model("fact_engagement_status_monthly_snapshot",
                                        {"report_date": "2002-12-31", "history_months": 12})
            connection.execute("CREATE TABLE snapshot AS " + sql)
            self.assertEqual(connection.execute(
                "SELECT household_key,effective_units_count FROM snapshot ORDER BY household_key"
            ).fetchall(), [(1, 0), (2, 1), (3, -1), (4, 2), (5, -2), (6, None)])

    def test_monthly_fractional_units_use_fixed_precision_before_summing(self):
        # These nearby DOUBLE values straddle a half-unit total depending on
        # reduction order; at ten decimal places each contributes 0.0384615385.
        values = [0.038461538461538464] * 12 + [0.03846153846153846]
        for reverse in (False, True):
            with self.subTest(reverse=reverse), duckdb.connect(config={"memory_limit": "128MB", "threads": 1}) as connection:
                connection.execute("""CREATE TABLE int_engagement_status_transaction AS
                    SELECT TIMESTAMP '2002-12-01' AS event_time,
                           'engagement-' || household_key || '-' || i AS engagement_path,
                           household_key, 1 AS account_offer_key, 1 AS account_usage_key,
                           1 AS platform_key, 1 AS preference_key, 1 AS product_tier_key,
                           1 AS product_version_key, 1 AS engagement_type_key, 1 AS mode_key,
                           units * sign AS effective_units
                    FROM (SELECT unnest(?::DOUBLE[]) AS units, unnest(range(13)) AS i)
                    CROSS JOIN (VALUES (1,1),(2,-1)) s(household_key,sign)""",
                    [values[::-1] if reverse else values])
                sql = pipeline.render_model("fact_engagement_status_monthly_snapshot",
                                            {"report_date": "2002-12-31", "history_months": 12})
                connection.execute("CREATE TABLE snapshot AS " + sql)
                self.assertEqual(connection.execute(
                    "SELECT household_key,effective_units_count FROM snapshot ORDER BY household_key"
                ).fetchall(), [(1, 1), (2, -1)])

    def test_hidden_monthly_grain_preserves_equal_projected_rows(self):
        with fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            pipeline.build(connection, pipeline.PILOT_TARGETS)
            before = connection.execute("SELECT count(*) FROM fact_purchase_quantity_monthly_snapshot").fetchone()[0]
            connection.execute("""INSERT INTO int_purchase_usage_transaction
                SELECT event_time,'/engagements/additional-business-id',price_catalog_id,household_key,
                       account_offer_key,account_usage_key,platform_key,preference_key,product_tier_key,
                       product_version_key,engagement_type_key,price_catalog_key,purchase_quantity
                FROM int_purchase_usage_transaction LIMIT 1""")
            config = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
            connection.execute("CREATE OR REPLACE TABLE fact_purchase_quantity_monthly_snapshot AS " + pipeline.render_model("fact_purchase_quantity_monthly_snapshot", config))
            after = connection.execute("SELECT count(*) FROM fact_purchase_quantity_monthly_snapshot").fetchone()[0]
            self.assertEqual(after, before+1)
            pipeline.validate(connection, {"fact_purchase_quantity_monthly_snapshot": after})


if __name__ == "__main__":
    unittest.main()
