import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services import paired, runtime_info  # noqa: E402


def inspect_output(*labels):
    return subprocess.CompletedProcess([], 0, stdout="\n".join(json.dumps(label) for label in labels), stderr="")


class RuntimeInfoTest(unittest.TestCase):
    def test_versions_come_only_from_image_labels(self):
        output = inspect_output({"org.openivm.spark.version": "4.1.0", "unrelated": "x"}, None, {"org.openivm.livy.commit": "d" * 40})
        with mock.patch("subprocess.run", return_value=output):
            self.assertEqual(runtime_info.image_versions(["a", "b", "c"]), {"spark": "4.1.0", "livy": "d" * 40})

    def test_native_bundle_is_recorded_only_for_the_openivm_engine(self):
        with tempfile.TemporaryDirectory() as bin_dir, mock.patch("subprocess.run", return_value=inspect_output({})):
            Path(bin_dir, paired.JAR_FILE).write_bytes(b"jar")
            for name in paired.NATIVE_FILES:
                Path(bin_dir, name).write_bytes(name.encode())
            plain = runtime_info.collect("spark", ["sha256:1"], bin_dir)
            openivm = runtime_info.collect(paired.ENGINE, ["sha256:1"], bin_dir)
        self.assertEqual(set(plain["artifact_hashes"]), {"runtime_image"})
        self.assertEqual(set(openivm["artifact_hashes"]), {"runtime_image", "spark_openivm_jar", "native_bundle"})
        self.assertEqual(openivm["schema"], runtime_info.SCHEMA)


GOOD = {"duckdb": "1" * 40, "extension-ci-tools": "2" * 40, "third_party/lpts": "3" * 40}
LOCK = {"spark_openivm": "a" * 40, "openivm": "b" * 40, "duckdb": "c" * 40, "lpts": "d" * 40,
        "lpts_ducklake": "e" * 40, "extension_ci_tools": "f" * 40, "vcpkg": "0" * 40}
CLI_SHA256 = "5" * 64
PINS = ("".join(f"{key}={LOCK[name]}\n" for name, key in runtime_info.SPARK_NATIVE_PINS.items())
        + f"DUCKDB_CLI_VERSION=v1.4.1\nDUCKDB_CLI_SHA256={CLI_SHA256}\n")


def write_bundle(root: str, files, target: str, commits: dict, **extra) -> None:
    for name in files:
        Path(root, name).write_bytes(name.encode())
    info = {"target": target, "commits": {k: {"requested": v, "actual": v} for k, v in commits.items()},
            "sha256": {name: paired.file_sha256(str(Path(root, name))) for name in files}, **extra}
    Path(root, "BUILD-INFO.json").write_text(json.dumps(info))


def write_duckdb(root: str, deps=None, **extra) -> None:
    deps = {name: {"expected": sha, "actual": sha} for name, sha in GOOD.items()} if deps is None else deps
    write_bundle(root, runtime_info.DUCKDB_FILES, "duckdb-cli", {"openivm": "a" * 40}, dependencies=deps, **extra)


def write_spark(root: str, target="spark-3.5", commits=LOCK, pins=PINS, cli="v1.4.1", cli_requested=None,
                cli_sha256=CLI_SHA256) -> None:
    write_bundle(root, (paired.JAR_FILE, *paired.NATIVE_FILES), target, commits,
                 duckdb_cli={"requested_version": cli if cli_requested is None else cli_requested,
                             "actual_version": cli, "requested_sha256": cli_sha256})
    if pins is not None:
        Path(root, runtime_info.SPARK_PINS_FILE).write_text(pins)


class RecordRuntimeTest(unittest.TestCase):
    def record(self, engine, workload, compiler_bench=False):
        from models.config import BenchmarkConfig
        from models.result import EngineResult
        from services.engine_runner import EngineRunner

        with tempfile.TemporaryDirectory() as repo:
            bundle = runtime_info.bundle_dir(engine, repo)
            os.makedirs(bundle)
            write_duckdb(bundle)
            runner = EngineRunner.__new__(EngineRunner)
            runner._engine = mock.Mock()
            runner._engine.name = engine
            runner._config = BenchmarkConfig(engines=[engine], workload=workload, scale_factor=1)
            runner._config.repo_dir = repo
            runner._result = EngineResult(engine=engine)
            runner._engine_mgr = mock.Mock(runtime_images=mock.Mock(return_value=["sha256:1"]))
            runner._compiler_bench_enabled = mock.Mock(return_value=compiler_bench)
            with mock.patch("subprocess.run", return_value=inspect_output()):
                runner._record_runtime()
            with open(os.path.join(repo, "mount", "results", str(runner._config.scale_factor), "dbt-server",
                                   f"runtime-{engine}.json")) as handle:
                return runner._result.extra.get("build_evidence"), json.load(handle)

    def test_the_cli_bundle_is_evidence_only_for_arms_that_execute_it(self):
        for engine, workload, bench in (("duckdb", "extended-tpcds", False), ("duckdb", "standard", True),
                                        ("duckdb-openivm", "standard", False)):
            evidence, record = self.record(engine, workload, bench)
            self.assertEqual(evidence["status"], "verified", (engine, workload, bench))
            self.assertEqual(record["build_evidence"], evidence)
        evidence, record = self.record("duckdb", "standard")
        self.assertIsNone(evidence)
        self.assertNotIn("build_evidence", record)
        self.assertEqual(record["artifact_hashes"], {"runtime_image": record["artifact_hashes"]["runtime_image"]})


class BuildEvidenceTest(unittest.TestCase):
    def test_both_duckdb_arms_verify_the_shared_cli_and_its_checked_out_dependencies(self):
        with tempfile.TemporaryDirectory() as repo:
            bundle = runtime_info.bundle_dir("duckdb", repo)
            self.assertEqual(bundle, runtime_info.bundle_dir("duckdb-openivm", repo))
            os.makedirs(bundle)
            write_duckdb(bundle, log="build output", env={"TOKEN": "x"}, submodules={"evil": "1" * 40})
            evidence = runtime_info.build_evidence("duckdb", bundle)
            self.assertEqual(evidence["status"], "verified", evidence["problems"])
            self.assertEqual(evidence, runtime_info.build_evidence("duckdb-openivm", bundle))
            for leaked in ("build output", "TOKEN", "evil"):
                self.assertNotIn(leaked, json.dumps(evidence))

            diverged = {name: {"expected": sha, "actual": sha} for name, sha in GOOD.items()}
            diverged["duckdb"]["actual"] = "9" * 40
            del diverged["third_party/lpts"]
            write_duckdb(bundle, deps=diverged)
            problems = runtime_info.build_evidence("duckdb", bundle)["problems"]
            self.assertIn("duckdb checkout is not the gitlink openivm records", problems)
            self.assertIn("third_party/lpts checkout is not the gitlink openivm records", problems)

            write_bundle(bundle, runtime_info.DUCKDB_FILES, "duckdb-cli", {}, dependencies=diverged)
            info = json.loads(Path(bundle, "BUILD-INFO.json").read_text())
            info["commits"]["openivm"] = {"requested": None, "actual": "a" * 40}
            info["dependencies"] = {name: {"expected": sha, "actual": sha} for name, sha in GOOD.items()}
            Path(bundle, "BUILD-INFO.json").write_text(json.dumps(info))
            self.assertEqual(runtime_info.build_evidence("duckdb", bundle)["problems"],
                             ["openivm was not built at a valid requested revision"])

            write_duckdb(bundle)
            Path(bundle, "json.duckdb_extension").write_bytes(b"swapped after the build")
            self.assertEqual(runtime_info.build_evidence("duckdb", bundle)["problems"],
                             ["json.duckdb_extension on disk is not the file the builder recorded"])
            Path(bundle, "BUILD-INFO.json").unlink()
            self.assertEqual(runtime_info.build_evidence("duckdb", bundle)["status"], "unverified")

    def test_databricks_openivm_is_checked_against_the_built_spark_35_lock(self):
        with tempfile.TemporaryDirectory() as repo, mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SPARK_OPENIVM_BIN_DIR", None)
            bundle = runtime_info.bundle_dir("databricks-openivm", repo)
            self.assertEqual(os.path.basename(bundle), "spark-openivm")
            os.makedirs(bundle)
            write_spark(bundle)
            evidence = runtime_info.build_evidence("databricks-openivm", bundle)
            self.assertEqual(evidence["status"], "verified", evidence["problems"])
            self.assertEqual(set(evidence["commits"]), set(runtime_info.SPARK_COMMITS))

            write_spark(bundle, commits={**LOCK, "openivm": "9" * 40})
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["openivm in the bundle is not pins.env OPENIVM_COMMIT"])
            write_spark(bundle, cli="v1.3.0")
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["DuckDB CLI version is not pins.env DUCKDB_CLI_VERSION"])
            write_spark(bundle, cli_requested="")
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["DuckDB CLI version is not pins.env DUCKDB_CLI_VERSION"])
            write_spark(bundle, cli_sha256=None)
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["DuckDB CLI archive is not pins.env DUCKDB_CLI_SHA256"])
            # An incomplete lock never verifies, even when the bundle requested nothing for the missing pins.
            write_spark(bundle, pins=PINS.replace(f"VCPKG_COMMIT={'0' * 40}\n", "")
                        .replace(f"LPTS_DUCKLAKE_COMMIT={'e' * 40}", "LPTS_DUCKLAKE_COMMIT=not-a-commit")
                        .replace(f"DUCKDB_CLI_SHA256={CLI_SHA256}\n", ""))
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["pins.env LPTS_DUCKLAKE_COMMIT is missing or not a commit",
                              "pins.env VCPKG_COMMIT is missing or not a commit",
                              "pins.env DUCKDB_CLI_SHA256 is missing or not a sha256"])
            write_spark(bundle, pins=PINS.replace("DUCKDB_CLI_VERSION=v1.4.1\n", ""))
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["pins.env DUCKDB_CLI_VERSION is missing or not a release"])
            write_spark(bundle, pins=PINS.replace(f"OPENIVM_COMMIT={'b' * 40}\n", ""))
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["pins.env OPENIVM_COMMIT is missing or not a commit"])

            def edit_commits(**requested):
                write_spark(bundle)
                info = json.loads(Path(bundle, "BUILD-INFO.json").read_text())
                for name, value in requested.items():
                    info["commits"][name]["requested"] = value
                Path(bundle, "BUILD-INFO.json").write_text(json.dumps(info))
                return runtime_info.build_evidence("databricks-openivm", bundle)

            self.assertEqual(edit_commits(vcpkg=None, lpts_ducklake=None)["problems"],
                             ["lpts_ducklake was not built at its requested revision",
                              "vcpkg was not built at its requested revision"])
            for value in (None, "9" * 40):
                self.assertEqual(edit_commits(openivm=value)["problems"],
                                 ["openivm was not built at its requested revision"])
            for value in ("9" * 40, "not-a-commit"):
                self.assertEqual(edit_commits(extension_ci_tools=value)["problems"],
                                 ["extension_ci_tools was not built at its requested revision"])

            write_spark(bundle, pins=None)
            Path(bundle, runtime_info.SPARK_PINS_FILE).write_bytes(b"OPENIVM_COMMIT=\xff\xfe\n")
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["problems"],
                             ["pins.env of the built openivm-spark revision is missing or unreadable"])
            write_spark(bundle, pins=None)
            Path(bundle, runtime_info.SPARK_PINS_FILE).unlink()
            self.assertIn("pins.env of the built openivm-spark revision is missing or unreadable",
                          runtime_info.build_evidence("databricks-openivm", bundle)["problems"])

            write_spark(bundle, target="spark-4.1 <unexpected>")
            evidence = runtime_info.build_evidence("databricks-openivm", bundle)
            self.assertEqual(evidence["problems"], ["build target is not spark-3.5"])
            self.assertNotIn("unexpected", json.dumps(evidence))
            self.assertIsNone(runtime_info.build_evidence("spark", bundle))
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", os.path.join(repo, "absent"))["problems"],
                             ["bundle directory is missing"])

if __name__ == "__main__":
    unittest.main()
