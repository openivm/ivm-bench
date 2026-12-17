import json
import sys
import tempfile
import unittest
from pathlib import Path


BENCHMARK_SERVER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHMARK_SERVER))

from services import paired  # noqa: E402
from services.orchestrator import _spark_builder_source_hash  # noqa: E402

MAIN_SHA = "a" * 40
PR_SHA = "b" * 40
PINS_MAIN = {
    "OPENIVM_COMMIT": "1" * 40, "OPENIVM_REPO": "https://github.com/openivm/openivm.git",
    "LPTS_COMMIT": "2" * 40, "LPTS_REPO": "https://github.com/cwida/lpts.git",
    "DUCKDB_COMMIT": "3" * 40,
}
PINS_PR = {**PINS_MAIN, "OPENIVM_COMMIT": "4" * 40, "LPTS_COMMIT": "not-a-commit"}


def make_plan(root: str) -> dict:
    return {
        "schema": paired.PLAN_SCHEMA, "run_id": "123456789", "run_attempt": 2, "scale_factor": 100,
        "source_repo": "openivm/openivm-spark", "benchmark": {"repo": "openivm/ivm-bench", "commit_sha": "c" * 40},
        "output_dir": f"{root}/out", "work_dir": f"{root}/work",
        "roles": {
            "main": {"commit_sha": MAIN_SHA, "source_dir": f"{root}/main", "branch": "main", "pr_number": None},
            "pr": {"commit_sha": PR_SHA, "source_dir": f"{root}/pr", "branch": "feature", "pr_number": 7, "subject": "Faster"},
        },
    }


def write_delta(root: Path, table: str, log: str, data: bytes = b"x") -> None:
    (root / table / "_delta_log").mkdir(parents=True, exist_ok=True)
    (root / table / "_delta_log" / "00000000000000000000.json").write_text(log)
    (root / table / "part-0.parquet").write_bytes(data)


class RolePinsTest(unittest.TestCase):
    def test_each_branch_keeps_its_own_native_pins_and_the_shared_benchmark_pins(self):
        bench = {"tpcdi_generator": "5" * 40, "livy": "6" * 40}
        main_pins, main_repos = paired.role_pins(MAIN_SHA, "openivm/openivm-spark", PINS_MAIN, bench)
        pr_pins, pr_repos = paired.role_pins(PR_SHA, "openivm/openivm-spark", PINS_PR, bench)

        self.assertEqual(main_pins["openivm"], "1" * 40)
        self.assertEqual(pr_pins["openivm"], "4" * 40)
        self.assertEqual(main_pins["openivm_spark"], MAIN_SHA)
        self.assertEqual(pr_pins["openivm_spark"], PR_SHA)
        self.assertEqual(main_repos["lpts"], "cwida/lpts")
        self.assertEqual(main_repos["duckdb"], "duckdb/duckdb")
        self.assertEqual(main_pins["tpcdi_generator"], pr_pins["tpcdi_generator"])
        self.assertEqual(main_repos["livy"], "apache/livy")
        self.assertNotIn("lpts", pr_pins, "a pin that is not a commit must stay unavailable")
        self.assertNotIn("lpts", pr_repos)


class SourceManifestTest(unittest.TestCase):
    def test_manifest_follows_delta_logs_and_ignores_per_leg_staging(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_delta(root, "trade", '{"add":1}')
            write_delta(root, "account", '{"add":2}')
            baseline = paired.source_manifest(tmp)
            self.assertEqual(baseline["delta_table_count"], 2)

            write_delta(root / "staging_batch1", "trade", '{"add":9}')
            self.assertEqual(paired.source_manifest(tmp), baseline)

            (root / "trade" / "_delta_log" / "00000000000000000000.json").write_text('{"add":3}')
            self.assertNotEqual(paired.source_manifest(tmp), baseline)

    def test_a_data_file_edited_in_place_at_the_same_size_changes_the_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_delta(root, "trade", '{"add":1}', data=b"aaaa")
            baseline = paired.source_manifest(tmp)
            (root / "trade" / "part-0.parquet").write_bytes(b"aaab")
            self.assertNotEqual(paired.source_manifest(tmp), baseline)

    def test_sources_without_a_delta_table_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(paired.PairedError) as raised:
                paired.source_manifest(tmp)
            self.assertEqual(raised.exception.stage, "inputs")


class BundleHashesTest(unittest.TestCase):
    def test_bundle_changes_when_any_native_file_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in (paired.JAR_FILE, *paired.NATIVE_FILES):
                (root / name).write_bytes(name.encode())
            first = paired.bundle_hashes(tmp)
            (root / "duckdb").write_bytes(b"other")
            second = paired.bundle_hashes(tmp)
            self.assertEqual(first["spark_openivm_jar"], second["spark_openivm_jar"])
            self.assertNotEqual(first["native_bundle"], second["native_bundle"])

    def test_missing_artifacts_fail_the_build_stage(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, paired.JAR_FILE).write_bytes(b"jar")
            with self.assertRaises(paired.PairedError) as raised:
                paired.bundle_hashes(tmp)
            self.assertEqual(raised.exception.stage, "build")
            self.assertIn("openivm.duckdb_extension", str(raised.exception))

    def test_compiled_revisions_and_exported_files_must_match_the_build_record(self):
        pins = {"OPENIVM_COMMIT": "a" * 40, "LPTS_COMMIT": "b" * 40, "DUCKDB_COMMIT": "c" * 40}
        compiled = {"spark_openivm": "d" * 40, "openivm": "a" * 40, "lpts": "b" * 40, "duckdb": "c" * 40}

        with tempfile.TemporaryDirectory() as tmp:
            for name in (paired.JAR_FILE, *paired.NATIVE_FILES):
                Path(tmp, name).write_bytes(name.encode())
            info = Path(tmp, "BUILD-INFO.json")

            def record(**override):
                return json.dumps({
                    "commits": {key: {"requested": value, "actual": value}
                                for key, value in {**compiled, **override}.items()},
                    "sha256": {name: paired.file_sha256(str(Path(tmp, name)))
                               for name in (paired.JAR_FILE, *paired.NATIVE_FILES)},
                })

            info.write_text(record())
            paired.verify_build_info(tmp, "d" * 40, pins)
            info.write_text(record(openivm="e" * 40))
            with self.assertRaises(paired.PairedError) as raised:
                paired.verify_build_info(tmp, "d" * 40, pins)
            self.assertEqual(raised.exception.stage, "build")
            self.assertIn("openivm", str(raised.exception))
            info.write_text(record())
            Path(tmp, "libstdc++.so.6").write_bytes(b"swapped after the build")
            with self.assertRaises(paired.PairedError) as raised:
                paired.verify_build_info(tmp, "d" * 40, pins)
            self.assertIn("libstdc++.so.6", str(raised.exception))
            info.unlink()
            with self.assertRaises(paired.PairedError):
                paired.verify_build_info(tmp, "d" * 40, pins)


class PlanTest(unittest.TestCase):
    def test_a_complete_plan_is_accepted_and_incomplete_identity_is_rejected(self):
        plan = make_plan("/mnt/paired")
        self.assertIs(paired.validate_plan(plan), plan)

        for mutate in (
            lambda p: p["benchmark"].update(repo=None),
            lambda p: p["roles"]["pr"].update(commit_sha="HEAD"),
            lambda p: p.update(run_attempt=0),
            lambda p: p["roles"]["main"].update(source_dir="relative/main"),
            lambda p: p.update(validation_mode="exact"),
            lambda p: p.update(batches=[1, 3]),
            lambda p: p.update(batches=[1]),
        ):
            broken = make_plan("/mnt/paired")
            mutate(broken)
            with self.assertRaises(paired.PairedError):
                paired.validate_plan(broken)

    def test_batch_3_can_be_skipped_and_the_input_mix_lists_only_executed_batches(self):
        plan = make_plan("/mnt/paired")
        source = {"delta_table_count": 20, "manifest_sha256": "sha256:" + "0" * 64}
        self.assertEqual(paired.batches(plan), [1, 2, 3])
        self.assertEqual(paired.input_manifest(100, "g" * 40, source, paired.batches(plan))["batch_insert_pct"],
                         {"1": 100, "2": 1, "3": 2})
        plan["batches"] = [1, 2]
        self.assertEqual(paired.batches(paired.validate_plan(plan)), [1, 2])
        self.assertEqual(paired.input_manifest(100, "g" * 40, source, paired.batches(plan))["batch_insert_pct"],
                         {"1": 100, "2": 1})

    def test_context_records_honest_validation_and_only_known_role_facts(self):
        plan = make_plan("/mnt/paired")
        specs = {role: {"pins": {"openivm_spark": plan["roles"][role]["commit_sha"]}, "pin_repos": {}, "engine_versions": {}}
                 for role in paired.ROLES}
        context = paired.build_context(plan, specs, {"scale_factor": 100}, {"dbt_threads": 4}, {}, 12.5)

        self.assertEqual(context["comparison_id"], "123456789.2")
        self.assertEqual(context["validation"], {"mode": "disabled", "status": "not_run"})
        self.assertEqual(context["workflow"]["run_id"], "123456789")
        self.assertEqual(context["roles"]["pr"]["pr_number"], 7)
        self.assertNotIn("pr_number", context["roles"]["main"])
        self.assertNotIn("author", context["roles"]["pr"])
        json.dumps(context)


class LegEvidenceTest(unittest.TestCase):
    def write(self, leg, name, value):
        path = Path(leg, "dbt-server", name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    def test_effective_merge_settings_are_typed_and_must_be_recorded(self):
        with tempfile.TemporaryDirectory() as leg:
            with self.assertRaises(paired.PairedError):
                paired.merge_config(leg)
            settings = {"spark.databricks.delta.merge.materializeSource": "none",
                        "spark.databricks.delta.merge.failSourceCachedAfterMaterialization": "false"}
            self.write(leg, paired.PROFILE_EXPORT, {"runtime_sql_settings": settings})
            self.assertEqual(paired.merge_config(leg), {"delta_merge_materialize_source": "none",
                                                        "delta_merge_fail_source_cached": False})
            settings["spark.databricks.delta.merge.materializeSource"] = "<undefined>"
            self.write(leg, paired.PROFILE_EXPORT, {"runtime_sql_settings": settings})
            with self.assertRaises(paired.PairedError):
                paired.merge_config(leg)

    def test_digest_validation_is_claimed_only_when_every_batch_passed(self):
        plan = make_plan("/mnt/paired")
        self.assertEqual(paired.validation_record(plan, {}), {"mode": "disabled", "status": "not_run"})
        plan["validation_mode"] = "digest"
        models = ("dim_trade", "fact_watches")
        passed = {"status": "passed", "validation_method": "count_hash_rounded", "failures": [], "models_checked": 2,
                  "results": [{"schema": "gold", "name": name, "unique_id": f"model.tpcdi.{name}", "status": "pass",
                               "diff_count": 0} for name in models]}
        with tempfile.TemporaryDirectory() as leg:
            for batch in paired.batches(plan):
                self.write(leg, f"run-spark-openivm-batch{batch}.json",
                           {"nodes": [{"unique_id": f"model.tpcdi.{name}", "resource_type": "model"} for name in models]})
            for batch in paired.batches(plan)[:-1]:
                self.write(leg, f"validation-spark-openivm-batch{batch}.json", passed)
            with self.assertRaises(paired.PairedError):
                paired.validation_record(plan, {"main": leg})
            self.write(leg, "validation-spark-openivm-batch3.json", {**passed, "status": "failed"})
            with self.assertRaises(paired.PairedError):
                paired.validation_record(plan, {"main": leg})
            self.write(leg, "validation-spark-openivm-batch3.json", passed)
            self.assertEqual(paired.validation_record(plan, {"main": leg}), {"mode": "digest", "status": "passed"})

    def test_digest_validation_must_cover_every_model_the_batch_ran(self):
        passed = {"status": "passed", "validation_method": "count_hash_rounded", "failures": [], "models_checked": 2,
                  "results": [{"schema": "gold", "name": name, "unique_id": f"model.tpcdi.{name}", "status": "pass",
                               "diff_count": 0} for name in ("dim_trade", "fact_watches")]}
        run = {"nodes": [{"unique_id": f"model.tpcdi.{name}", "resource_type": "model"}
                         for name in ("dim_trade", "fact_watches", "fact_trade")]}
        with tempfile.TemporaryDirectory() as leg:
            self.write(leg, "run-spark-openivm-batch1.json", run)
            self.write(leg, "validation-spark-openivm-batch1.json", passed)
            with self.assertRaises(paired.PairedError):
                paired.read_validation(leg, 1)
            full = {**passed, "models_checked": 3, "results": passed["results"] + [
                {"schema": "gold", "name": "fact_trade", "unique_id": "model.tpcdi.fact_trade", "status": "pass", "diff_count": 0}]}
            self.write(leg, "validation-spark-openivm-batch1.json", full)
            self.assertEqual(paired.read_validation(leg, 1)["models_checked"], 3)
            drifted = {**full, "results": [*full["results"][:2], {**full["results"][2], "diff_count": 4}]}
            self.write(leg, "validation-spark-openivm-batch1.json", drifted)
            with self.assertRaises(paired.PairedError):
                paired.read_validation(leg, 1)


class BuilderHashTest(unittest.TestCase):
    def test_selected_revisions_key_the_builder_without_disturbing_the_default_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            dockerfile = Path(tmp, "Dockerfile")
            dockerfile.write_text("FROM scratch\n")
            default = _spark_builder_source_hash(str(dockerfile), "toolchain")
            self.assertEqual(default, _spark_builder_source_hash(str(dockerfile), "toolchain", {}))
            main = _spark_builder_source_hash(str(dockerfile), "toolchain", {"SPARK_OPENIVM_COMMIT": MAIN_SHA})
            pr = _spark_builder_source_hash(str(dockerfile), "toolchain", {"SPARK_OPENIVM_COMMIT": PR_SHA})
            self.assertEqual(len({default, main, pr}), 3)

    def test_any_file_in_the_build_context_keys_the_builder(self):
        with tempfile.TemporaryDirectory() as tmp:
            dockerfile = Path(tmp, "Dockerfile")
            dockerfile.write_text("FROM scratch\n")
            before = _spark_builder_source_hash(str(dockerfile), "toolchain")
            Path(tmp, "entrypoint.sh").write_text("echo one\n")
            one = _spark_builder_source_hash(str(dockerfile), "toolchain")
            Path(tmp, "entrypoint.sh").write_text("echo two\n")
            self.assertEqual(len({before, one, _spark_builder_source_hash(str(dockerfile), "toolchain")}), 3)


class LocalBundleTest(unittest.TestCase):
    REPO = Path(__file__).resolve().parents[4]

    def test_the_local_spark_41_engine_gets_a_bundle_of_its_own(self):
        local = paired.spark_openivm_bundles(["spark", "spark-openivm"], "/repo")
        self.assertEqual([bundle["out_dir"] for bundle in local], ["/repo/mount/bin/spark-openivm-4.1"])
        self.assertEqual(local[0]["build_env"]["SCALA_BINARY_VERSION"], "2.13")
        self.assertEqual(local[0]["build_env"]["JDK_VERSION"], "21")
        self.assertEqual(local[0]["build_env"]["SPARK_OPENIVM_TARGET"], "spark-4.1")

        shared = paired.spark_openivm_bundles(["databricks-openivm", "fabric-openivm-jvm-35"], "/repo")
        self.assertEqual(shared, [{"role": None, "build_env": None, "out_dir": None}])

        both = paired.spark_openivm_bundles(["spark-openivm", "fabric-openivm-jvm-35"], "/repo")
        self.assertEqual(len(both), 2)
        self.assertEqual(paired.spark_openivm_bundles(["spark", "duckdb"], "/repo"), [])

    def test_each_engine_mounts_the_bundle_built_for_it(self):
        mount = "${SPARK_OPENIVM_BIN_DIR:-../mount/bin/%s}:/opt/spark-openivm:ro"
        local = (self.REPO / "docker" / "docker-compose.benchmark.spark-openivm.yml").read_text()
        self.assertIn(mount % paired.LOCAL_BUNDLE_DIR, local)
        for engine in paired.SHARED_BUNDLE_ENGINES:
            compose = (self.REPO / "docker" / f"docker-compose.benchmark.{engine}.yml").read_text()
            self.assertIn("../mount/bin/spark-openivm", compose)
            self.assertNotIn(paired.LOCAL_BUNDLE_DIR, compose)


class LivyRevisionTest(unittest.TestCase):
    def test_livy_pin_is_read_from_the_runtime_dockerfile(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(paired.livy_revision(tmp))
            dockerfile = Path(tmp, "src", "containers", "spark", "Dockerfile")
            dockerfile.parent.mkdir(parents=True)
            dockerfile.write_text(f"ARG LIVY_REPO=https://github.com/apache/livy.git\nARG LIVY_COMMIT={'d' * 40}\n")
            self.assertEqual(paired.livy_revision(tmp), "d" * 40)


if __name__ == "__main__":
    unittest.main()
