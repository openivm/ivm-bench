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


def write_bundle(root: str, files, target: str, commits: dict, **extra) -> None:
    for name in files:
        Path(root, name).write_bytes(name.encode())
    info = {"target": target, "commits": {k: {"requested": v, "actual": v} for k, v in commits.items()},
            "sha256": {name: paired.file_sha256(str(Path(root, name))) for name in files}, **extra}
    Path(root, "BUILD-INFO.json").write_text(json.dumps(info))


class BuildEvidenceTest(unittest.TestCase):
    def test_both_duckdb_arms_verify_the_shared_cli_and_any_gap_is_unverified(self):
        with tempfile.TemporaryDirectory() as repo:
            bundle = runtime_info.bundle_dir("duckdb", repo)
            self.assertEqual(bundle, runtime_info.bundle_dir("duckdb-openivm", repo))
            os.makedirs(bundle)
            write_bundle(bundle, runtime_info.DUCKDB_FILES, "duckdb-cli", {"openivm": "a" * 40},
                         submodules={"duckdb": "b" * 40}, log="build output", env={"TOKEN": "x"})
            evidence = runtime_info.build_evidence("duckdb", bundle)
            self.assertEqual(evidence["status"], "verified", evidence["problems"])
            self.assertEqual(evidence, runtime_info.build_evidence("duckdb-openivm", bundle))
            self.assertEqual(evidence["submodules"], {"duckdb": "b" * 40})
            self.assertNotIn("log", json.dumps(evidence))
            self.assertNotIn("TOKEN", json.dumps(evidence))

            Path(bundle, "json.duckdb_extension").write_bytes(b"swapped after the build")
            evidence = runtime_info.build_evidence("duckdb", bundle)
            self.assertEqual(evidence["status"], "unverified")
            self.assertIn("json.duckdb_extension on disk is not the file the builder recorded", evidence["problems"])

            write_bundle(bundle, runtime_info.DUCKDB_FILES, "duckdb-cli", {"openivm": "a" * 40})
            info = json.loads(Path(bundle, "BUILD-INFO.json").read_text())
            info["commits"]["openivm"]["actual"] = "c" * 40
            Path(bundle, "BUILD-INFO.json").write_text(json.dumps(info))
            self.assertIn("openivm was not built at its requested revision",
                          runtime_info.build_evidence("duckdb", bundle)["problems"])

            Path(bundle, "BUILD-INFO.json").unlink()
            evidence = runtime_info.build_evidence("duckdb", bundle)
            self.assertEqual(evidence["status"], "unverified")
            self.assertIn("BUILD-INFO.json is missing or unreadable", evidence["problems"])
            self.assertIn("duckdb", evidence["sha256"])

    def test_databricks_openivm_is_checked_against_the_mounted_spark_35_bundle(self):
        commits = {"spark_openivm": "a" * 40, "openivm": "b" * 40, "duckdb": "c" * 40}
        files = (paired.JAR_FILE, *paired.NATIVE_FILES)
        with tempfile.TemporaryDirectory() as repo, mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SPARK_OPENIVM_BIN_DIR", None)
            bundle = runtime_info.bundle_dir("databricks-openivm", repo)
            self.assertEqual(os.path.basename(bundle), "spark-openivm")
            os.makedirs(bundle)
            write_bundle(bundle, files, "spark-3.5", commits)
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", bundle)["status"], "verified")

            write_bundle(bundle, files, "spark-4.1", commits)
            self.assertIn("build target is not spark-3.5",
                          runtime_info.build_evidence("databricks-openivm", bundle)["problems"])
            self.assertIsNone(runtime_info.build_evidence("spark", bundle))
            self.assertEqual(runtime_info.build_evidence("databricks-openivm", os.path.join(repo, "absent"))["problems"],
                             ["bundle directory is missing"])


if __name__ == "__main__":
    unittest.main()
