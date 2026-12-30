"""Single-key change probes and ownership-only skew."""

import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

import duckdb

import generate
import mutations
import pipeline
from test_workload import fixture

STEP = {"insert_pct": "1", "update_pct": "0", "delete_pct": "0"}


def without_checksums(value):
    if isinstance(value, dict):
        return {key: without_checksums(item) for key, item in value.items() if key != "sha256"}
    if isinstance(value, list):
        return [without_checksums(item) for item in value]
    return value


def probe_plan(folder, name, **settings):
    with fixture() as connection:
        generate.prepare(connection, "base", report_date=date(2002, 12, 31))
        return mutations.plan(connection, Path(folder) / name, mode="insertion", steps=[STEP], **settings)


class ChangeProbeTests(unittest.TestCase):
    def test_default_target_keeps_plan_identity_and_manifest(self):
        with tempfile.TemporaryDirectory() as folder:
            for mode in ("insertion", "mixed"):
                manifests = []
                for name, settings in (("implicit", {}), ("explicit", {"change_target": "default"})):
                    with fixture() as connection:
                        generate.prepare(connection, "base", report_date=date(2002, 12, 31))
                        manifests.append(mutations.plan(connection, Path(folder) / f"{mode}-{name}", mode=mode))
                self.assertEqual(manifests[0]["plan_id"], manifests[1]["plan_id"])
                self.assertEqual(without_checksums(manifests[0]), without_checksums(manifests[1]))
                self.assertNotIn("change_target", manifests[0]["settings"])
                self.assertNotIn("paired_default_plan_id", manifests[0])
                self.assertTrue(all("change_probe" not in batch for batch in manifests[0]["batches"]))

    def test_probe_batch_is_exactly_one_profile_insert_that_wins_latest_version(self):
        with tempfile.TemporaryDirectory() as folder:
            default = probe_plan(folder, "default")
            manifest = probe_plan(folder, "hot", change_target="hot")
            self.assertEqual(len(manifest["batches"]), 1)
            batch = manifest["batches"][0]
            self.assertEqual([(op["table"], op["kind"], op["before"], op["after"]["rows"]) for op in batch["operations"]],
                             [("ext_account_profile", "insert", None, 1)])
            initial = {table: image["rows"] for table, image in manifest["initial"].items()}
            self.assertEqual(batch["source_rows"], {**initial, "ext_account_profile": initial["ext_account_profile"] + 1})
            # Same initial snapshot content as the default plan with this schedule.
            self.assertEqual(without_checksums(manifest["initial"]), without_checksums(default["initial"]))
            self.assertEqual(manifest["paired_default_plan_id"], default["plan_id"])
            probe = batch["change_probe"]
            with duckdb.connect() as replay:
                mutations.load_initial(replay, manifest, Path(folder) / "hot")
                targets = ["dim_account_usage"]
                pipeline.build(replay, targets)
                before = dict(replay.execute("SELECT account_id, account_usage FROM int_account").fetchall())
                keys = replay.execute("SELECT * FROM dim_account_usage ORDER BY ALL").fetchall()
                mutations.apply_batch(replay, manifest, Path(folder) / "hot", batch)
                pipeline.build(replay, targets)
                after = dict(replay.execute("SELECT account_id, account_usage FROM int_account").fetchall())
                latest = replay.execute(f"""SELECT _source_row_id, usage_type FROM ext_account_profile WHERE account_id = ? AND is_current
                    ORDER BY {mutations.VERSION_ORDER} LIMIT 1""", [probe["account_id"]]).fetchone()
                # Both categories still exist, so usage keys are not renumbered.
                self.assertEqual(replay.execute("SELECT * FROM dim_account_usage ORDER BY ALL").fetchall(), keys)
            self.assertEqual(latest, (probe["source_row_id"], probe["transition"]["to_value"]))
            self.assertEqual(before[probe["account_id"]], probe["transition"]["from_category"])
            self.assertEqual(after[probe["account_id"]], probe["transition"]["to_category"])
            self.assertEqual({key: value for key, value in after.items() if key != probe["account_id"]},
                             {key: value for key, value in before.items() if key != probe["account_id"]})

    def test_hot_and_cold_selection_is_matched_and_deterministic(self):
        with tempfile.TemporaryDirectory() as folder:
            records = {name: probe_plan(folder, name, change_target=target)
                       for name, target in (("hot", "hot"), ("hot-again", "hot"), ("cold", "cold"), ("p100", "p100"), ("p50", "p50"))}
            probe = {name: manifest["batches"][0]["change_probe"] for name, manifest in records.items()}
            self.assertEqual(records["hot"]["plan_id"], records["hot-again"]["plan_id"])
            self.assertEqual(probe["hot"], probe["hot-again"])
            for name in ("cold", "p100", "p50"):
                for key in ("transition", "effective_start", "seed", "initial_snapshot_id", "paired_default_plan_id",
                            "active_accounts", "fanout_distribution"):
                    self.assertEqual(probe[name][key], probe["hot"][key], (name, key))
            self.assertGreaterEqual(probe["hot"]["fanout_customers"], probe["cold"]["fanout_customers"])
            self.assertGreater(probe["cold"]["fanout_customers"], 0)
            self.assertEqual(probe["p100"]["account_id"], probe["hot"]["account_id"])
            self.assertEqual(probe["hot"]["fanout_customers"], probe["hot"]["fanout_distribution"]["max"])
            self.assertNotEqual(records["hot"]["plan_id"], records["cold"]["plan_id"])

    def test_change_targets_are_validated(self):
        for target in ("p0", "p101", "warm", "50", "p"):
            with self.assertRaises(ValueError):
                mutations.change_target_percentile(target)
        self.assertEqual(mutations.change_target_percentile("p99.9"), 99.9)
        with tempfile.TemporaryDirectory() as folder, fixture() as connection:
            generate.prepare(connection, "base", report_date=date(2002, 12, 31))
            with self.assertRaisesRegex(ValueError, "exactly one maintenance batch"):
                mutations.plan(connection, Path(folder) / "plan", change_target="hot",
                               steps=[mutations.default_percentages("insertion")] * 2)
            self.assertFalse((Path(folder) / "plan").exists())


    def test_default_target_keeps_preparation_recipe(self):
        from prepare_experiment import preparation_recipe
        options = {"skew": "normal", "mode": "insertion", "seed": 17}
        self.assertEqual(preparation_recipe(1, {**options, "change_target": "default"}, "100", []),
                         preparation_recipe(1, options, "100", []))
        self.assertNotEqual(preparation_recipe(1, {**options, "change_target": "hot"}, "100", []),
                            preparation_recipe(1, options, "100", []))
        self.assertEqual(preparation_recipe(1, {**options, "skew": "skewed"}, "100", [])["skew_scope"], "owner_assignment_only")


class OwnershipSkewTests(unittest.TestCase):
    def generate(self, skew):
        connection = fixture()
        configuration = generate.prepare(connection, "base", skew=skew, report_date=date(2002, 12, 31))
        statistics = generate.statistics(connection)
        tables = {table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in mutations.sources()}
        containers = connection.execute("SELECT region_number, e, container FROM xt_engagements ORDER BY ALL").fetchall()
        owners = connection.execute("SELECT region_number, c, owner_rank FROM xt_customers ORDER BY ALL").fetchall()
        population = connection.execute("SELECT * EXCLUDE (owner_s) FROM xt_population ORDER BY region_number").fetchall()
        profile = connection.execute("SELECT * FROM ext_account_profile ORDER BY _source_row_id").fetchall()
        connection.close()
        return configuration, statistics, tables, containers, owners, population, profile

    def test_skew_changes_only_owner_assignment(self):
        normal, skewed = self.generate("normal"), self.generate("skewed")
        self.assertEqual(normal[0]["orphan_account_rank"], skewed[0]["orphan_account_rank"])
        self.assertEqual(normal[2], skewed[2])  # rows per source
        self.assertEqual(normal[3], skewed[3])  # container of every engagement
        self.assertEqual(normal[5], skewed[5])  # populations and container exponents
        self.assertEqual(normal[6], skewed[6])  # accounts and their profile histories
        self.assertNotEqual(normal[4], skewed[4])  # owner of each customer
        self.assertEqual([row[:2] for row in normal[4]], [row[:2] for row in skewed[4]])
        self.assertNotIn("skew_scope", normal[0])
        self.assertEqual(skewed[0]["skew_scope"], "owner_assignment_only")
        ownership = normal[1]["ownership"], skewed[1]["ownership"]
        self.assertEqual(ownership[0]["largest_container_engagement_share"], ownership[1]["largest_container_engagement_share"])
        self.assertEqual(ownership[0]["customers"], ownership[1]["customers"])
        self.assertGreater(ownership[1]["top1_owner_customer_share"], ownership[0]["top1_owner_customer_share"])


if __name__ == "__main__":
    unittest.main()
