import json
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


if __name__ == "__main__":
    unittest.main()
