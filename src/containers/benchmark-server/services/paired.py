"""Pure helpers for the paired main/PR benchmark: plans, pins, input and artifact identity."""

import hashlib
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

PLAN_SCHEMA = "ivmbench.paired-plan/1"
CONTEXT_SCHEMA = "ivmbench.paired-context/1"
LEG_SCHEMA = "ivmbench.paired-leg/1"
RESULT_SCHEMA = "ivmbench.paired-result/1"

ROLES = ("main", "pr")
ENGINE = "spark-openivm"
WARMUP_ENGINE = "spark"
BATCH_PCT = {"1": "100", "2": "1", "3": "2"}
DEFAULT_DBT_THREADS = 4
MAX_DBT_THREADS = 999
VALIDATION_MODES = ("disabled", "digest")
# Batch 3 may be skipped. Datagen always stages all three batches, so the inputs stay identical either way.
DEFAULT_BATCHES = [1, 2, 3]
ALLOWED_BATCHES = ([1, 2, 3], [1, 2])
PROFILE_EXPORT = "spark-openivm-profile-export-batch1.json"
# Delta MERGE settings that decide how the cached MERGE source is handled, as Spark itself reports them.
MERGE_SETTINGS = {
    "spark.databricks.delta.merge.materializeSource": "delta_merge_materialize_source",
    "spark.databricks.delta.merge.failSourceCachedAfterMaterialization": "delta_merge_fail_source_cached",
}
_SETTING_VALUE = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")

_HEX40 = re.compile(r"^[0-9a-f]{40}$")
_REPO = re.compile(r"^[A-Za-z0-9._-]{1,64}/[A-Za-z0-9._-]{1,100}$")
_RUN_ID = re.compile(r"^\d{1,20}$")
_GITHUB_URL = re.compile(r"^https://github\.com/([A-Za-z0-9._-]+/[A-Za-z0-9._-]+?)(?:\.git)?/?$")

# pins.env entries read from each role's own openivm-spark revision: pin key -> (commit key, repository key).
_ROLE_PINS = {
    "openivm": ("OPENIVM_COMMIT", "OPENIVM_REPO"),
    "lpts": ("LPTS_COMMIT", "LPTS_REPO"),
    "lpts_ducklake": ("LPTS_DUCKLAKE_COMMIT", None),
    "extension_ci_tools": ("EXTENSION_CI_TOOLS_COMMIT", None),
    "duckdb": ("DUCKDB_COMMIT", None),
    "vcpkg": ("VCPKG_COMMIT", "VCPKG_REPO"),
}
_DEFAULT_PIN_REPOS = {
    "extension_ci_tools": "duckdb/extension-ci-tools",
    "duckdb": "duckdb/duckdb",
    "livy": "apache/livy",
    "tpcdi_generator": "shannon-barrow/databricks-tpc-di",
}

NATIVE_FILES = ("duckdb", "openivm.duckdb_extension", "libstdc++.so.6", "libgcc_s.so.1")
JAR_FILE = "openivm-extension.jar"

# The local spark-openivm engine runs Spark 4.1 / Scala 2.13 / JDK 21, so its extension is built for that
# target into a bundle of its own. The default bundle stays Spark 3.5 for the Fabric and Databricks engines.
LOCAL_BUNDLE_DIR = "spark-openivm-4.1"
LOCAL_BUILD_ENV = {"SPARK_OPENIVM_TARGET": "spark-4.1", "SCALA_BINARY_VERSION": "2.13", "JDK_VERSION": "21"}
SHARED_BUNDLE_ENGINES = ("fabric-openivm-jvm-35", "databricks-openivm")


def spark_openivm_bundles(engines: List[str], repo_dir: str) -> List[Dict[str, Any]]:
    """The OpenIVM bundles an ordinary run builds: role, build arguments and output directory of each."""
    bundles: List[Dict[str, Any]] = []
    if ENGINE in engines:
        bundles.append({
            "role": "spark41", "build_env": dict(LOCAL_BUILD_ENV),
            "out_dir": os.path.join(repo_dir, "mount", "bin", LOCAL_BUNDLE_DIR),
        })
    if any(engine in engines for engine in SHARED_BUNDLE_ENGINES):
        bundles.append({"role": None, "build_env": None, "out_dir": None})
    return bundles


class PairedError(RuntimeError):
    """A failure attributed to one stage of the paired protocol."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


def parse_env_text(text: str) -> Dict[str, str]:
    values: Dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip("'\"")
    return values


def repo_slug(url: str) -> Optional[str]:
    match = _GITHUB_URL.match(url or "")
    return match.group(1) if match else None


def role_pins(source_sha: str, source_repo: str, pins_env: Dict[str, str], bench_pins: Dict[str, str]):
    """Return (pins, pin_repos) for one role: its own native pins plus the shared benchmark pins."""
    pins = {"openivm_spark": source_sha}
    repos = {"openivm_spark": source_repo}
    for key, (commit_key, repo_key) in _ROLE_PINS.items():
        commit = pins_env.get(commit_key, "")
        if not _HEX40.match(commit):
            continue
        pins[key] = commit
        slug = repo_slug(pins_env.get(repo_key, "")) if repo_key else _DEFAULT_PIN_REPOS.get(key)
        if slug:
            repos[key] = slug
    for key, commit in bench_pins.items():
        if _HEX40.match(commit or ""):
            pins[key] = commit
            repos[key] = _DEFAULT_PIN_REPOS[key]
    return pins, repos


def is_commit(value: Optional[str]) -> bool:
    return bool(_HEX40.match(value or ""))


def livy_revision(repo_dir: str) -> Optional[str]:
    """The Apache Livy revision the Spark runtime image builds (the Dockerfile verifies it after checkout)."""
    try:
        with open(os.path.join(repo_dir, "src", "containers", "spark", "Dockerfile"), encoding="utf-8") as handle:
            match = re.search(r"^ARG LIVY_COMMIT=([0-9a-f]{40})\s*$", handle.read(), re.MULTILINE)
    except OSError:
        return None
    return match.group(1) if match else None


def image_identity(image_ids: List[str]) -> str:
    """One identity for the set of locally built images that make up an engine runtime."""
    if not image_ids:
        raise PairedError("build", "The engine runtime built no images.")
    return "sha256:" + hashlib.sha256("\n".join(sorted(image_ids)).encode("utf-8")).hexdigest()


def file_sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def source_manifest(delta_dir: str) -> Dict[str, Any]:
    """Identify the read-only Delta sources by the path, size and SHA-256 of every file.

    Contents are hashed, not just names and sizes, so an in-place edit of a data file is
    detected. ``staging*`` directories are mutable per-leg state and are excluded.
    """
    paths: List[str] = []
    tables = 0
    for root, dirs, files in os.walk(delta_dir):
        if os.path.samefile(root, delta_dir):
            dirs[:] = [name for name in dirs if not name.startswith("staging")]
        dirs.sort()
        if os.path.basename(root) == "_delta_log":
            tables += 1
        paths.extend(os.path.join(root, name) for name in sorted(files))
    if not tables:
        raise PairedError("inputs", "No Delta tables were found in the generated sources.")
    with ThreadPoolExecutor(max_workers=min(16, (os.cpu_count() or 1) * 2)) as pool:
        hashes = list(pool.map(file_sha256, paths))
    digest = hashlib.sha256()
    for path, content in zip(paths, hashes):
        relative = os.path.relpath(path, delta_dir).replace(os.sep, "/")
        digest.update(f"{relative}\t{os.path.getsize(path)}\t{content}\n".encode("utf-8"))
    return {"manifest_sha256": f"sha256:{digest.hexdigest()}", "delta_table_count": tables}


def bundle_hashes(bin_dir: str) -> Dict[str, str]:
    """Hash one OpenIVM bundle: the Spark extension jar and the native files that ship with it."""
    jar = os.path.join(bin_dir, JAR_FILE)
    missing = [name for name in (JAR_FILE, *NATIVE_FILES) if not os.path.isfile(os.path.join(bin_dir, name))]
    if missing:
        raise PairedError("build", f"OpenIVM bundle is missing {', '.join(missing)}.")
    native = hashlib.sha256()
    for name in sorted(NATIVE_FILES):
        native.update(f"{name}\t{file_sha256(os.path.join(bin_dir, name))}\n".encode("utf-8"))
    return {"spark_openivm_jar": f"sha256:{file_sha256(jar)}", "native_bundle": f"sha256:{native.hexdigest()}"}


def verify_build_info(bin_dir: str, source_sha: str, pins_env: Dict[str, str]) -> None:
    """The revisions the builder actually compiled must be exactly the ones this role pins, in the files exported."""
    try:
        with open(os.path.join(bin_dir, "BUILD-INFO.json"), encoding="utf-8") as handle:
            info = json.load(handle)
        commits = info["commits"]
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise PairedError("build", "The OpenIVM bundle has no readable build record.") from error
    expected = {"spark_openivm": source_sha}
    for key, (commit_key, _) in _ROLE_PINS.items():
        if _HEX40.match(pins_env.get(commit_key, "")):
            expected[key] = pins_env[commit_key]
    for key, want in expected.items():
        entry = commits.get(key) if isinstance(commits, dict) else None
        if not isinstance(entry, dict) or entry.get("actual") != want:
            raise PairedError("build", f"The {key} revision compiled into the OpenIVM bundle is not its pin.")
    recorded = info.get("sha256")
    for name in (JAR_FILE, *NATIVE_FILES):
        built = recorded.get(name) if isinstance(recorded, dict) else None
        if built != file_sha256(os.path.join(bin_dir, name)):
            raise PairedError("build", f"{name} in the OpenIVM bundle is not the file the builder recorded.")


def input_manifest(scale_factor: int, generator_revision: str, source: Dict[str, Any],
                   batches: List[int] = DEFAULT_BATCHES) -> Dict[str, Any]:
    return {
        "workload": "standard",
        "scale_factor": scale_factor,
        "generator": "digen",
        "generator_revision": generator_revision,
        "batch_insert_pct": {str(batch): int(BATCH_PCT[str(batch)]) for batch in batches},
        "delta_table_count": source["delta_table_count"],
        "manifest_sha256": source["manifest_sha256"],
    }


def load_plan(path: str) -> Dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        plan = json.load(handle)
    return validate_plan(plan)


def validate_plan(plan: Dict[str, Any]) -> Dict[str, Any]:
    def need(condition: Any, message: str) -> None:
        if not condition:
            raise PairedError("inputs", f"Invalid paired plan: {message}")

    def text(value: Any) -> str:
        return value if isinstance(value, str) else ""

    benchmark = plan.get("benchmark") or {}
    need(plan.get("schema") == PLAN_SCHEMA, "unsupported schema")
    need(isinstance(plan.get("run_id"), str) and _RUN_ID.match(plan["run_id"]), "run_id")
    need(isinstance(plan.get("run_attempt"), int) and 1 <= plan["run_attempt"] <= 1000, "run_attempt")
    need(isinstance(plan.get("scale_factor"), int) and plan["scale_factor"] >= 1, "scale_factor")
    need(plan.get("validation_mode", "disabled") in VALIDATION_MODES, "validation_mode")
    threads = plan.get("dbt_threads", DEFAULT_DBT_THREADS)
    need(isinstance(threads, int) and not isinstance(threads, bool) and 1 <= threads <= MAX_DBT_THREADS, "dbt_threads")
    need(plan.get("batches", DEFAULT_BATCHES) in ALLOWED_BATCHES, "batches")
    need(_REPO.match(text(plan.get("source_repo"))), "source_repo")
    need(_HEX40.match(text(benchmark.get("commit_sha"))), "benchmark commit")
    need(_REPO.match(text(benchmark.get("repo"))), "benchmark repository")
    for key in ("output_dir", "work_dir"):
        need(os.path.isabs(text(plan.get(key))), key)
    for role in ROLES:
        spec = (plan.get("roles") or {}).get(role) or {}
        need(_HEX40.match(text(spec.get("commit_sha"))), f"{role} commit")
        need(os.path.isabs(text(spec.get("source_dir"))), f"{role} source_dir")
    return plan


def read_role_files(source_dir: str) -> Dict[str, Dict[str, str]]:
    base = os.path.join(source_dir, "spark-ext", "dev")
    with open(os.path.join(base, "pins.env"), encoding="utf-8") as handle:
        pins_env = parse_env_text(handle.read())
    with open(os.path.join(base, "targets", "spark-4.1.env"), encoding="utf-8") as handle:
        target_env = parse_env_text(handle.read())
    return {"pins": pins_env, "target": target_env}


def dbt_threads(plan: Dict[str, Any]) -> int:
    return plan.get("dbt_threads", DEFAULT_DBT_THREADS)


def batches(plan: Dict[str, Any]) -> List[int]:
    return list(plan.get("batches", DEFAULT_BATCHES))


def validating(plan: Dict[str, Any]) -> bool:
    return plan.get("validation_mode", "disabled") == "digest"


def merge_config(leg_dir: str) -> Dict[str, Any]:
    """The MERGE settings the OpenIVM session ran with, read back from Spark after the leg's first batch."""
    try:
        with open(os.path.join(leg_dir, "dbt-server", PROFILE_EXPORT), encoding="utf-8") as handle:
            settings = json.load(handle)["runtime_sql_settings"]
        config = {}
        for key, name in MERGE_SETTINGS.items():
            value = settings[key]
            if not _SETTING_VALUE.match(value):
                raise ValueError(key)
            config[name] = value == "true" if value in ("true", "false") else value
        return config
    except (OSError, ValueError, KeyError, TypeError):
        raise PairedError("verify", "The leg did not record its effective Delta MERGE settings.") from None


def read_validation(leg_dir: str, batch: int) -> Dict[str, Any]:
    """One batch's digest validation, which must cover exactly the models the batch materialized and pass every one."""
    try:
        directory = os.path.join(leg_dir, "dbt-server")
        with open(os.path.join(directory, f"validation-{ENGINE}-batch{batch}.json"), encoding="utf-8") as handle:
            data = json.load(handle)
        with open(os.path.join(directory, f"run-{ENGINE}-batch{batch}.json"), encoding="utf-8") as handle:
            expected = sorted(node["unique_id"] for node in json.load(handle)["nodes"] if node["resource_type"] == "model")
        results = data["results"]
        passed = (data["status"] == "passed" and data["validation_method"] == "count_hash_rounded"
                  and not data["failures"] and bool(expected) and data["models_checked"] == len(expected)
                  and sorted(item["unique_id"] for item in results) == expected
                  and all(item["status"] == "pass" and item["diff_count"] == 0 for item in results))
        models = sorted(f"{item['schema']}.{item['name']}" for item in results)
    except (OSError, ValueError, KeyError, TypeError):
        passed = False
    if not passed:
        raise PairedError("verify", f"Batch {batch} did not record a passing digest validation of every model it ran.")
    return {"batch": batch, "models_checked": data["models_checked"], "models": models}


def validation_record(plan: Dict[str, Any], leg_dirs: Dict[str, str]) -> Dict[str, str]:
    if not validating(plan):
        return {"mode": "disabled", "status": "not_run"}
    for leg_dir in leg_dirs.values():
        for batch in batches(plan):
            read_validation(leg_dir, batch)
    return {"mode": "digest", "status": "passed"}


def build_context(
    plan: Dict[str, Any], role_specs: Dict[str, Dict[str, Any]], inputs: Dict[str, Any],
    engine_config: Dict[str, Any], host: Dict[str, Any], warmup_duration_s: Optional[float],
    validation: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    roles = {}
    for role in ROLES:
        commit = plan["roles"][role]
        roles[role] = {
            **{key: commit[key] for key in ("commit_sha", "committed_at", "branch", "pr_number", "pr_title", "subject", "author")
               if commit.get(key) not in (None, "")},
            **role_specs[role],
        }
    return {
        "schema": CONTEXT_SCHEMA,
        "comparison_id": f"{plan['run_id']}.{plan['run_attempt']}",
        "benchmark": plan["benchmark"],
        "source_repo": plan["source_repo"],
        "workflow": {**plan.get("workflow", {}), "run_id": plan["run_id"], "run_attempt": plan["run_attempt"]},
        "runner": plan.get("runner", {}),
        "host": host,
        "renderer_commit_sha": plan.get("renderer_commit_sha"),
        "validation": validation or {"mode": "disabled", "status": "not_run"},
        "input_manifest": inputs,
        "engine_config": engine_config,
        "protocol": {"warmup_duration_s": warmup_duration_s},
        "roles": roles,
    }
