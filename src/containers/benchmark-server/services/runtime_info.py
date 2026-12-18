"""Observed per-engine runtime facts for the dashboard: the built images and, for OpenIVM, the native bundle."""

import hashlib
import json
import logging
import os
import re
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
DUCKDB_TARGET = "duckdb-cli"
# Core build dependencies of the DuckDB CLI: the checked-out HEAD must be the gitlink OpenIVM records.
DUCKDB_DEPENDENCIES = ("duckdb", "extension-ci-tools", "third_party/lpts")
SHARED_BUNDLE_DIR = "spark-openivm"
SHARED_BUNDLE_TARGET = "spark-3.5"
SPARK_PINS_FILE = "openivm-spark-pins.env"
# BUILD-INFO.json commit names of the Spark bundle, and the pins.env key that locks each native one.
SPARK_COMMITS = ("spark_openivm", "openivm", "lpts", "lpts_ducklake", "extension_ci_tools", "duckdb", "vcpkg")
SPARK_NATIVE_PINS = {
    "openivm": "OPENIVM_COMMIT", "lpts": "LPTS_COMMIT", "lpts_ducklake": "LPTS_DUCKLAKE_COMMIT",
    "extension_ci_tools": "EXTENSION_CI_TOOLS_COMMIT", "duckdb": "DUCKDB_COMMIT", "vcpkg": "VCPKG_COMMIT",
}
_CLI_VERSION = re.compile(r"^v\d{1,3}\.\d{1,3}\.\d{1,3}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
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


def _mapping(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _commit_pairs(info: Dict[str, Any], names) -> Dict[str, Dict[str, Optional[str]]]:
    commits = _mapping(info.get("commits"))
    return {name: {"requested": _commit(_mapping(commits.get(name)).get("requested")),
                   "actual": _commit(_mapping(commits.get(name)).get("actual"))} for name in names}


def _check_duckdb(info: Dict[str, Any], evidence: Dict[str, Any], problems: List[str]) -> None:
    evidence["commits"] = _commit_pairs(info, ("openivm",))
    openivm = evidence["commits"]["openivm"]
    if not openivm["requested"] or openivm["actual"] != openivm["requested"]:
        problems.append("openivm was not built at a valid requested revision")
    recorded = _mapping(info.get("dependencies"))
    evidence["dependencies"] = {}
    for name in DUCKDB_DEPENDENCIES:
        entry = _mapping(recorded.get(name))
        dep = {"expected": _commit(entry.get("expected")), "actual": _commit(entry.get("actual"))}
        evidence["dependencies"][name] = dep
        if not dep["expected"] or dep["actual"] != dep["expected"]:
            problems.append(f"{name} checkout is not the gitlink openivm records")


def _check_spark(bin_dir: str, info: Dict[str, Any], evidence: Dict[str, Any], problems: List[str]) -> None:
    evidence["commits"] = _commit_pairs(info, SPARK_COMMITS)
    spark = evidence["commits"]["spark_openivm"]
    if not spark["requested"] or spark["actual"] != spark["requested"]:
        problems.append("spark_openivm was not built at a valid requested revision")
    try:
        with open(os.path.join(bin_dir, SPARK_PINS_FILE), encoding="utf-8") as handle:
            pins_text = handle.read()
    except (OSError, UnicodeDecodeError):
        problems.append("pins.env of the built openivm-spark revision is missing or unreadable")
        return
    evidence["pins_env_sha256"] = hashlib.sha256(pins_text.encode("utf-8")).hexdigest()
    pins = paired.parse_env_text(pins_text)
    raw = _mapping(info.get("commits"))
    # OPENIVM_COMMIT is mandatory: the lock pins it and the bundle requested and built exactly it.
    # The transitive pins are optional, but a value that is present is never skipped: a malformed pin,
    # or an explicit requested revision that is malformed or not the one built, stays unverified.
    for name, key in SPARK_NATIVE_PINS.items():
        built = evidence["commits"][name]
        pinned, want = pins.get(key, ""), _commit(pins.get(key))
        requested = _mapping(raw.get(name)).get("requested")
        if key == "OPENIVM_COMMIT" and not want:
            problems.append(f"pins.env {key} is missing or not a commit")
        elif pinned and not want:
            problems.append(f"pins.env {key} is not a commit")
        elif want and built["actual"] != want:
            problems.append(f"{name} in the bundle is not pins.env {key}")
        if key == "OPENIVM_COMMIT" and (not built["requested"] or built["requested"] != built["actual"]):
            problems.append(f"{name} was not built at a valid requested revision")
        elif requested is not None and (not built["requested"] or built["requested"] != built["actual"]):
            problems.append(f"{name} was not built at its requested revision")
    if not evidence["commits"]["duckdb"]["actual"]:
        problems.append("duckdb revision is not recorded")
    cli = _mapping(info.get("duckdb_cli"))
    actual_version = cli.get("actual_version")
    evidence["duckdb_cli"] = {
        "actual_version": actual_version if isinstance(actual_version, str) and _CLI_VERSION.match(actual_version) else None,
        "requested_sha256": cli.get("requested_sha256") if isinstance(cli.get("requested_sha256"), str)
        and _SHA256.match(cli["requested_sha256"]) else None,
    }
    if pins.get("DUCKDB_CLI_VERSION") and evidence["duckdb_cli"]["actual_version"] != pins["DUCKDB_CLI_VERSION"]:
        problems.append("DuckDB CLI version is not pins.env DUCKDB_CLI_VERSION")
    if pins.get("DUCKDB_CLI_SHA256") and evidence["duckdb_cli"]["requested_sha256"] != pins["DUCKDB_CLI_SHA256"]:
        problems.append("DuckDB CLI archive is not pins.env DUCKDB_CLI_SHA256")


def build_evidence(engine: str, bin_dir: Optional[str]) -> Optional[Dict[str, Any]]:
    """What the builder recorded against what is on disk and, for Spark, the built revision's lock.

    Never raises: any gap leaves the evidence unverified. Only allowlisted revisions, known targets and
    sha256 digests are exported; problem text names only allowlisted items."""
    if engine not in EVIDENCE_ENGINES:
        return None
    duckdb = engine in DUCKDB_ENGINES
    files = DUCKDB_FILES if duckdb else (paired.JAR_FILE, *paired.NATIVE_FILES)
    expected_target = DUCKDB_TARGET if duckdb else SHARED_BUNDLE_TARGET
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
            info = _mapping(json.load(handle))
    except (OSError, ValueError):
        problems.append("BUILD-INFO.json is missing or unreadable")
        return evidence
    if info.get("target") == expected_target:
        evidence["target"] = expected_target
    else:
        problems.append(f"build target is not {expected_target}")
    if duckdb:
        _check_duckdb(info, evidence, problems)
    else:
        _check_spark(bin_dir, info, evidence, problems)
    recorded = _mapping(info.get("sha256"))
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
