import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[4]
COMMANDS = Path(__file__).parent / "fixtures/datagen/bin"
GENERATOR_REVISION = "fdabb3da316cd7b9cbb35291f92d0b99d07ccee2"


class DatagenEntrypointTest(unittest.TestCase):
    def run_generator(self, root, repeated=True, **failures):
        tools = root / "bin"
        shutil.copytree(COMMANDS, tools, dirs_exist_ok=True)
        if not (tools / "python3").exists():
            (tools / "python3").symlink_to(sys.executable)
        (root / "digen/pdgf").mkdir(parents=True, exist_ok=True)
        (root / "generator-revision").write_text(f"{GENERATOR_REVISION}\n")
        env = {
            **{key: value for key, value in os.environ.items() if not key.startswith("FAKE_")},
            "PATH": os.pathsep.join((str(tools), os.environ["PATH"])),
            "LC_ALL": "C.UTF-8",
            "DIGEN_PATH": str(root / "output"),
            "DIGEN_DIR": str(root / "digen"),
            "DIGEN_SETTLE_LIMIT": "1",
            "TPCDI_GENERATOR_REVISION_FILE": str(root / "generator-revision"),
            "TMPDIR": str(root),
            "REPEATED_REFRESH": "1" if repeated else "0",
            "DIGEN_INCREMENTAL_BATCHES": "53",
            "SCALE_FACTOR": "10",
            **{f"FAKE_{name.upper()}": "1" for name, enabled in failures.items() if enabled},
        }
        return subprocess.run(
            ["bash", str(REPO / "src/containers/tpc-di-gen/entrypoint.sh")],
            # The 54-batch fixture generates and hashes files in many subprocesses.
            env=env, text=True, capture_output=True, timeout=60,
        )

    def assert_rejected(self, root, message, output="output/horizon-53", **failures):
        result = self.run_generator(root, **failures)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stdout)
        self.assertFalse((root / output / ".generation-complete").exists())
        return root / output

    def test_only_verified_generation_is_cached(self):
        with tempfile.TemporaryDirectory(prefix="datagen 'quoted' ") as tmp:
            root = Path(tmp)
            # Neither a reference file nor the old empty sentinel proves completion.
            partial = root / "output/horizon-53/Batch1"
            partial.mkdir(parents=True)
            (partial / "Date.txt").write_text("incomplete")
            (partial.parent / ".generation-complete").touch()
            result = self.run_generator(root)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            manifest = json.loads((partial.parent / ".generation-complete").read_text())
            self.assertEqual((partial.parent / ".ivmbench-generator-revision").read_text().strip(),
                             GENERATOR_REVISION)
            self.assertEqual(manifest["incremental_batches"], 53)
            self.assertEqual(len(manifest["batches"]), 54)
            self.assertEqual(manifest["batches"]["1"]["total_records"], 29)
            self.assertEqual(manifest["batches"]["1"]["files"]["CustomerMgmt.xml"], 2)
            self.assertEqual(manifest["batches"]["1"]["files"]["FINWIRE"], 3)
            self.assertIn("finished successfully", (partial.parent / "generator.log").read_text())
            self.assertIn("Skipping", self.run_generator(root).stdout)

    def test_legacy_discards_date_only_cache_and_keeps_horizons(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "output/Batch1").mkdir(parents=True)
            (root / "output/Batch1/Date.txt").write_text("incomplete")
            (root / "output/horizon-53").mkdir()
            (root / "output/horizon-53/.generation-complete").write_text("{}")
            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Discarding", result.stdout)
            manifest = json.loads((root / "output/.generation-complete").read_text())
            self.assertEqual(sorted(manifest["batches"]), ["1", "2", "3"])
            self.assertNotIn("incomplete", (root / "output/Batch1/Date.txt").read_text())
            self.assertTrue((root / "output/horizon-53/.generation-complete").exists())

    def test_restart_regenerates_truncation_hidden_by_sampling(self):
        for repeated in (False, True):
            with self.subTest(repeated=repeated), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                result = self.run_generator(root, repeated=repeated)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                output = root / ("output/horizon-53" if repeated else "output")
                cash = output / "Batch2/CashTransaction.txt"
                original = cash.read_bytes()
                self.assertEqual(len(original.splitlines()), 199)
                cash.write_bytes(b"".join(original.splitlines(keepends=True)[:-1]))
                self.assertEqual(len(cash.read_bytes().splitlines()), 198)
                # applyLimit keeps two rows in either case: Delta cannot detect this.
                self.assertEqual(math.ceil(199 * 0.01), math.ceil(198 * 0.01))

                result = self.run_generator(root, repeated=repeated)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("Discarding", result.stdout)
                self.assertNotIn("Skipping", result.stdout)
                self.assertEqual(cash.read_bytes(), original)
                cached = self.run_generator(root, repeated=repeated)
                self.assertEqual(cached.returncode, 0, cached.stdout + cached.stderr)
                self.assertIn("Skipping", cached.stdout)

    def test_restart_regenerates_changed_bytes_with_same_row_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            customer = root / "output/Batch1/CustomerMgmt.xml"
            original = customer.read_bytes()
            customer.write_bytes(original.replace(b"</TPCDI:Actions>", b""))

            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Discarding", result.stdout)
            self.assertEqual(customer.read_bytes(), original)

    def test_joint_raw_and_audit_truncation_cannot_survive_failed_regeneration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            output = root / "output"
            manifest = json.loads((output / ".generation-complete").read_text())
            cash = output / "Batch2/CashTransaction.txt"
            cash.write_bytes(b"".join(cash.read_bytes().splitlines(keepends=True)[:-1]))
            audit = output / "Batch2/Batch_audit.csv"
            audit.write_text(audit.read_text().replace("CT_RECORDS, 199,", "CT_RECORDS, 198,"))
            log = output / "generator.log"
            total = manifest["batches"]["2"]["total_records"]
            log.write_text(log.read_text().replace(
                f"TotalRecords for Batch2: {total}", f"TotalRecords for Batch2: {total - 1}",
            ))

            result = self.run_generator(root, repeated=False, crash=True)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Discarding", result.stdout)
            self.assertIn("PDGF failed", result.stdout)
            self.assertFalse((output / ".generation-complete").exists())

    def test_restart_regenerates_manifest_without_integrity_fingerprint(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            sentinel = root / "output/.generation-complete"
            manifest = json.loads(sentinel.read_text())
            for batch in manifest["batches"].values():
                batch.pop("content_sha256", None)
            sentinel.write_text(json.dumps(manifest))

            result = self.run_generator(root, repeated=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Discarding", result.stdout)
            self.assertIn("content_sha256", json.loads(sentinel.read_text())["batches"]["1"])

    def test_worker_crash_fails_promptly_and_keeps_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = self.assert_rejected(Path(tmp), "PDGF failed", crash=True)
            self.assertIn("HouseKeeper", (output / "generator.log").read_text())

    def test_config_error_before_first_file_fails_promptly_and_keeps_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = self.assert_rejected(Path(tmp), "PDGF failed", config_error=True)
            self.assertFalse((output / "Batch1/Date.txt").exists())
            self.assertIn("minUpdateSize", (output / "generator.log").read_text())

    def test_stalled_generation_is_not_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assert_rejected(Path(tmp), "no file progress", stall=True)

    def test_rows_beyond_pdgf_audit_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assert_rejected(Path(tmp), "but PDGF reported 29", extra_rows=True)


if __name__ == "__main__":
    unittest.main()
