"""Observed per-engine runtime facts for the dashboard: the built images and, for OpenIVM, the native bundle."""

import json
import logging
import os
import subprocess
from typing import Any, Dict, List, Optional

from services import paired

logger = logging.getLogger(__name__)

SCHEMA = "ivmbench.engine-runtime/1"

# Image labels set by the Spark Dockerfiles -> the engine version component they record.
_LABEL_VERSIONS = {
    "org.openivm.spark.version": "spark",
    "org.openivm.scala.version": "scala",
    "org.openivm.java.version": "java",
    "org.openivm.delta.version": "delta",
    "org.openivm.livy.commit": "livy",
}


def image_versions(image_ids: List[str]) -> Dict[str, str]:
    """Versions recorded as labels on the built images; a component stays absent unless an image states it."""
    result = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{json .Config.Labels}}", *image_ids],
        capture_output=True, text=True, timeout=60,
    )
    if result.returncode:
        raise RuntimeError(f"Cannot inspect built images: {result.stderr[-500:]}")
    versions: Dict[str, str] = {}
    for line in result.stdout.splitlines():
        labels = json.loads(line) if line.strip() else None
        for label, component in _LABEL_VERSIONS.items():
            value = (labels or {}).get(label)
            if value:
                versions.setdefault(component, value)
    return versions


EVIDENCE_SCHEMA = "ivmbench.build-evidence/1"
DUCKDB_ENGINES = ("duckdb", "duckdb-openivm")
DUCKDB_BUNDLE_DIR = "duckdb-openivm"
# The files the DuckDB arms actually load: both run the same exported CLI.
DUCKDB_FILES = ("duckdb", "icu.duckdb_extension", "json.duckdb_extension")
SHARED_BUNDLE_DIR = "spark-openivm"
SHARED_BUNDLE_TARGET = "spark-3.5"
# The Databricks OpenIVM compiler runs on the mounted Spark 3.5 bundle, never the local 4.1 one.
EVIDENCE_ENGINES = (*DUCKDB_ENGINES, "databricks-openivm")


def bundle_dir(engine: str, repo_dir: str) -> Optional[str]:
    """The exported bundle the engine's stack mounts, as its compose file resolves it."""
    bin_root = os.path.join(repo_dir, "mount", "bin")
    if engine == paired.ENGINE:
        return os.environ.get("SPARK_OPENIVM_BIN_DIR") or os.path.join(bin_root, paired.LOCAL_BUNDLE_DIR)
    if engine == "databricks-openivm":
        return os.environ.get("SPARK_OPENIVM_BIN_DIR") or os.path.join(bin_root, SHARED_BUNDLE_DIR)
    if engine in DUCKDB_ENGINES:
        return os.path.join(bin_root, DUCKDB_BUNDLE_DIR)
    return None


def _commit(value: Any) -> Optional[str]:
    return value if isinstance(value, str) and paired.is_commit(value) else None


def build_evidence(engine: str, bin_dir: Optional[str]) -> Optional[Dict[str, Any]]:
    """What the builder recorded against what is on disk. Never raises: a gap is reported, never proof.

    Only revisions, the build target and sha256 digests are exported."""
    if engine not in EVIDENCE_ENGINES:
        return None
    duckdb = engine in DUCKDB_ENGINES
    files = DUCKDB_FILES if duckdb else (paired.JAR_FILE, *paired.NATIVE_FILES)
    evidence: Dict[str, Any] = {
        "schema": EVIDENCE_SCHEMA, "bundle": DUCKDB_BUNDLE_DIR if duckdb else SHARED_BUNDLE_DIR,
        "status": "unverified", "problems": [], "target": None, "commits": {}, "sha256": {},
    }
    problems: List[str] = evidence["problems"]
    if not bin_dir or not os.path.isdir(bin_dir):
        problems.append("bundle directory is missing")
        return evidence
    for name in files:
        try:
            evidence["sha256"][name] = paired.file_sha256(os.path.join(bin_dir, name))
        except OSError:
            problems.append(f"{name} is missing")
    try:
        with open(os.path.join(bin_dir, "BUILD-INFO.json"), encoding="utf-8") as handle:
            info = json.load(handle)
    except (OSError, ValueError):
        problems.append("BUILD-INFO.json is missing or unreadable")
        return evidence
    info = info if isinstance(info, dict) else {}
    target = info.get("target")
    evidence["target"] = target if isinstance(target, str) and len(target) <= 64 else None
    expected_target = "duckdb-cli" if duckdb else SHARED_BUNDLE_TARGET
    if evidence["target"] != expected_target:
        problems.append(f"build target is not {expected_target}")
    commits = info.get("commits") if isinstance(info.get("commits"), dict) else {}
    for key, entry in sorted(commits.items()):
        if not isinstance(entry, dict) or not isinstance(key, str) or len(key) > 64:
            continue
        requested, actual = _commit(entry.get("requested")), _commit(entry.get("actual"))
        evidence["commits"][key] = {"requested": requested, "actual": actual}
        if entry.get("requested") and (not requested or actual != requested):
            problems.append(f"{key} was not built at its requested revision")
    required = ("openivm",) if duckdb else ("spark_openivm", "openivm", "duckdb")
    for key in required:
        if not (evidence["commits"].get(key) or {}).get("actual"):
            problems.append(f"{key} revision is not recorded")
    if duckdb:
        submodules = info.get("submodules") if isinstance(info.get("submodules"), dict) else {}
        evidence["submodules"] = {
            path: _commit(commit) for path, commit in sorted(submodules.items())
            if isinstance(path, str) and len(path) <= 128
        }
    recorded = info.get("sha256") if isinstance(info.get("sha256"), dict) else {}
    for name in files:
        if name in evidence["sha256"] and recorded.get(name) != evidence["sha256"][name]:
            problems.append(f"{name} on disk is not the file the builder recorded")
    if not problems:
        evidence["status"] = "verified"
    return evidence


def collect(engine: str, image_ids: List[str], bin_dir: Optional[str],
            evidence: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    hashes = {"runtime_image": paired.image_identity(image_ids)}
    if bin_dir and engine in (paired.ENGINE, "databricks-openivm"):
        hashes.update(paired.bundle_hashes(bin_dir))
    record = {"schema": SCHEMA, "engine": engine, "versions": image_versions(image_ids), "artifact_hashes": hashes}
    if evidence is not None:
        record["build_evidence"] = evidence
    return record


def write(results_dir: str, record: Dict[str, Any]) -> str:
    os.makedirs(results_dir, exist_ok=True)
    path = os.path.join(results_dir, f"runtime-{record['engine']}.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(record, handle, indent=2)
    return path
