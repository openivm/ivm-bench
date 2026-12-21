"""Microsoft Fabric backend for the ``fabric-openivm-jvm-35`` / ``fabric-jvm-35``
engines.

Consolidates everything the dbt-server does *around* the dbt-fabricspark build:

* auth — ``az login --identity`` (brokered by the imds-router sidecar) + token
  minting for the Fabric REST, OneLake storage, and Power BI (Livy) audiences;
* Environment manager — upload the openivm JAR + push a fresh Spark-config set
  into Fabric Environment "35", then publish (openivm engine only);
* shared cache — stage the locally-generated TPC-DI Delta dirs into a
  workload-specific path in the lakehouse ``Files/_shared_cache`` area via
  azcopy (mirrors the databricks-enzyme UC-Volume cache);
* blow-up — drop the lakehouse ``Tables/`` contents + the openivm state
  (``Files/_openivm``) between runs so each experiment starts clean.

The source-table CREATE/INSERT SQL itself runs inside the dbt Livy session via
the ``load_fabric_sources`` on-run-start macro (so it shares the openivm
extension + RocksDB state); this module only moves bytes and manages the
Environment.
"""

import gzip
import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time
import zipfile
import zlib
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests

from services.source_cache import (
    STAGING_TABLES,
    batch_cache_root,
    generated_batch_dirs,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config (from the fabric-* compose environment)
# ---------------------------------------------------------------------------

FABRIC_API_BASE = os.environ.get("FABRIC_API_BASE", "https://api.fabric.microsoft.com").rstrip("/")
WORKSPACE_ID = os.environ.get("FABRIC_WORKSPACE_ID", "")
ONELAKE_HOST = os.environ.get("FABRIC_ONELAKE_HOST", "msit-onelake.dfs.fabric.microsoft.com")
UAMI_CLIENT_ID = os.environ.get("UAMI_CLIENT_ID", "")
OPENIVM_JAR_PATH = os.environ.get("OPENIVM_JAR_PATH", "/data/bin/openivm-extension.jar")
RAW_DELTA_DIR = os.environ.get("RAW_DELTA_DIR", "/data/raw/delta")

# ── Dynamic per-run provisioning ────────────────────────────────────────────
# The compute Lakehouse + Environment are created FRESH per run (named
# ``<BASE_NAME>_<RUN_ID>``) and torn down at the end; orphaned ones (from crashed
# runs) are swept by age. Only the shared CACHE lakehouse (raw TPC-DI sources) is
# persistent — resolved find-or-create by a stable name so nothing but the
# workspace needs to be pinned in ``.env``.
CACHE_LAKEHOUSE_NAME = os.environ.get("FABRIC_CACHE_LAKEHOUSE_NAME", "ivmbench_cache")
# Per-flavor compute base name; the compose files map the per-flavor .env value.
BASE_NAME = os.environ.get("FABRIC_BASE_NAME", "openivm_jvm_35")
# Minted per-experiment by the orchestrator (mirrors DATABRICKS_EXPERIMENT_ID).
RUN_ID = os.environ.get("FABRIC_RUN_ID", "")
# Both jvm-35 engines must use the Spark 3.5 runtime, independently of Fabric defaults.
RUNTIME_VERSION = "1.3"
STALE_MAX_AGE_S = int(os.environ.get("FABRIC_STALE_RESOURCE_MAX_AGE_SECONDS", "") or "86400")
# Per-run resolved IDs (compute + cache), persisted so dbt_runner can inject them
# into the dbt subprocess env and teardown can find what to delete.
_RESOLVED_PATH = os.environ.get("FABRIC_RESOLVED_PATH", "/tmp/fabric-resolved.json")

# Token audiences.
FABRIC_RESOURCE = "https://api.fabric.microsoft.com"
STORAGE_RESOURCE = "https://storage.azure.com"
# dbt-fabricspark's CLI auth scope (Fabric Livy). Pre-warmed into az's token
# cache so the adapter's AzureCliCredential (10s subprocess timeout) never pays
# the cold imds-router relay round-trip mid-build.
LIVY_SCOPE = "https://analysis.windows.net/powerbi/api/.default"

# OneLake cache + state layout (under the lakehouse Files/ area).
CACHE_ROOT = "Files/_shared_cache/tpcdi_raw_cache"
# RocksDB state mirror — matches spark.openivm.stateSync.uri (Files/_openivm).
STATE_ROOT = "Files/_openivm"
# openivm MV Delta warehouse — matches spark.sql.warehouse.dir pushed to Env "35"
# (Files/_ivm-warehouse). Holds the MV tables + DML staging Delta; blown away
# between runs so a fresh CREATE MATERIALIZED VIEW never hits a stale path.
WAREHOUSE_ROOT = "Files/_ivm-warehouse"

# TPC-DI source-table groups (mirror databricks_enzyme_sources).
BATCH1_TABLES: List[str] = [
    "customer_mgmt", "date", "finwire", "hr", "industry",
    "status_type", "tax_rate", "trade_history", "trade_type",
]
_HTTP_TIMEOUT = 300

# Continuous token keep-warm. dbt-fabricspark's AzureCliCredential shells
# ``az account get-access-token`` per token acquisition with a ~10s subprocess
# timeout; a 30-thread dbt build fires many of these across a ~15 min batch. If
# az's MSAL cache lapses mid-build the refresh pays a cold imds-router relay
# round-trip that can exceed 10s → "Failed to invoke the Azure CLI" fails the
# node. A daemon thread re-mints all three audiences every _KEEPWARM_INTERVAL s
# so az always answers from a warm cache (<1s) and any slow relay refresh lands
# on the background thread, never on dbt's hot path.
_KEEPWARM_INTERVAL = 30
_KEEPWARM_SCOPES = (LIVY_SCOPE,)
_KEEPWARM_RESOURCES = (STORAGE_RESOURCE, FABRIC_RESOURCE)
_AZ_LOGIN_ATTEMPTS = 5
_keepwarm_started = False
_keepwarm_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

def _warm_livy_token(timeout: Optional[float] = None) -> None:
    """Synchronously mint the Livy (Power BI) token into az's cache so the very
    first dbt statement of a batch reads a warm token."""
    subprocess.run(
        ["az", "account", "get-access-token", "--scope", LIVY_SCOPE, "-o", "none"],
        capture_output=True, text=True, timeout=timeout,
    )


def _bounded_timeout(
    deadline: Optional[float], timeout: Optional[float]
) -> Optional[float]:
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Fabric storage collection deadline exceeded")
    return remaining if timeout is None else min(timeout, remaining)


def _keepwarm_loop() -> None:
    while True:
        for scope in _KEEPWARM_SCOPES:
            try:
                subprocess.run(
                    ["az", "account", "get-access-token", "--scope", scope, "-o", "none"],
                    capture_output=True, text=True, timeout=60,
                )
            except Exception as e:  # noqa: BLE001 — never let keep-warm die
                logger.warning("[fabric] keep-warm scope %s failed: %s", scope, e)
        for resource in _KEEPWARM_RESOURCES:
            try:
                subprocess.run(
                    ["az", "account", "get-access-token", "--resource", resource, "-o", "none"],
                    capture_output=True, text=True, timeout=60,
                )
            except Exception as e:  # noqa: BLE001
                logger.warning("[fabric] keep-warm resource %s failed: %s", resource, e)
        time.sleep(_KEEPWARM_INTERVAL)


def _start_keepwarm() -> None:
    """Start the token keep-warm daemon exactly once."""
    global _keepwarm_started
    with _keepwarm_lock:
        if _keepwarm_started:
            return
        threading.Thread(target=_keepwarm_loop, name="fabric-token-keepwarm", daemon=True).start()
        _keepwarm_started = True
        logger.info("[fabric] token keep-warm daemon started (every %ss)", _KEEPWARM_INTERVAL)


def ensure_az_login(
    *,
    timeout: Optional[float] = None,
    deadline: Optional[float] = None,
    warm_livy: bool = True,
    force: bool = False,
) -> None:
    """Idempotently ``az login --identity`` through the imds-router sidecar, then
    pre-warm the Livy token and start the keep-warm daemon.

    dbt-fabricspark's ``authentication: CLI`` and azcopy's AZCLI auth both shell
    out to ``az account get-access-token``, which requires a logged-in ``az``.
    Safe to call repeatedly — a live login short-circuits.
    """
    logged_in = False
    if not force:
        probe = subprocess.run(
            ["az", "account", "show"],
            capture_output=True,
            text=True,
            timeout=_bounded_timeout(deadline, timeout),
        )
        logged_in = probe.returncode == 0
    if not logged_in:
        cmd = ["az", "login", "--identity", "--allow-no-subscriptions"]
        if UAMI_CLIENT_ID:
            cmd += ["--client-id", UAMI_CLIENT_ID]
        for attempt in range(_AZ_LOGIN_ATTEMPTS):
            res = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=_bounded_timeout(deadline, timeout),
            )
            if res.returncode == 0:
                logger.info("[fabric] az login --identity OK")
                break
            if attempt == _AZ_LOGIN_ATTEMPTS - 1:
                raise RuntimeError(f"`az login --identity` failed: {res.stderr[:500]}")
            delay = 5 * (2 ** attempt)
            logger.warning(
                "[fabric] az login --identity failed (attempt %d/%d), retrying in %ds: %s",
                attempt + 1, _AZ_LOGIN_ATTEMPTS, delay, res.stderr[:300],
            )
            time.sleep(delay)
    if warm_livy:
        _warm_livy_token(timeout=_bounded_timeout(deadline, timeout))
    _start_keepwarm()


def get_token(
    resource: str,
    *,
    timeout: Optional[float] = None,
    deadline: Optional[float] = None,
    warm_livy: bool = True,
) -> str:
    ensure_az_login(
        timeout=timeout,
        deadline=deadline,
        warm_livy=warm_livy,
    )
    for attempt in range(2):
        res = subprocess.run(
            ["az", "account", "get-access-token", "--resource", resource,
             "--query", "accessToken", "-o", "tsv"],
            capture_output=True,
            text=True,
            timeout=_bounded_timeout(deadline, timeout),
        )
        if res.returncode == 0:
            return res.stdout.strip()
        if attempt == 0:
            ensure_az_login(timeout=timeout, deadline=deadline, warm_livy=warm_livy, force=True)
    raise RuntimeError(f"az token for {resource} failed: {res.stderr[:300]}")


def _fabric_headers() -> Dict[str, str]:
    return {"Authorization": f"Bearer {get_token(FABRIC_RESOURCE)}"}


def _storage_headers(deadline: Optional[float] = None) -> Dict[str, str]:
    return {
        "Authorization": (
            f"Bearer {get_token(STORAGE_RESOURCE, deadline=deadline, warm_livy=False)}"
        ),
        "x-ms-version": "2021-10-04",
    }


# ---------------------------------------------------------------------------
# Per-run resolved IDs (compute lakehouse/env + shared cache lakehouse)
# ---------------------------------------------------------------------------

_resolved_cache: Dict[str, object] = {}


def _load_resolved() -> Dict[str, object]:
    global _resolved_cache
    if _resolved_cache:
        return _resolved_cache
    try:
        with open(_RESOLVED_PATH) as f:
            _resolved_cache = json.load(f)
    except (OSError, ValueError):
        _resolved_cache = {}
    return _resolved_cache


def _save_resolved(d: Dict[str, object]) -> None:
    global _resolved_cache
    _resolved_cache = dict(d)
    with open(_RESOLVED_PATH, "w") as f:
        json.dump(_resolved_cache, f)


def _compute_lakehouse_id() -> str:
    lid = str(_load_resolved().get("lakehouse_id", "") or "")
    if not lid:
        raise RuntimeError(
            "compute lakehouse not provisioned — call POST /environment/fabric/provision first"
        )
    return lid


def _compute_environment_id() -> str:
    eid = str(_load_resolved().get("environment_id", "") or "")
    if not eid:
        raise RuntimeError(
            "compute environment not provisioned — call POST /environment/fabric/provision first"
        )
    return eid


# ---------------------------------------------------------------------------
# Fabric Items REST — create / list / delete lakehouses + environments
# ---------------------------------------------------------------------------

def _workspace_base() -> str:
    return f"{FABRIC_API_BASE}/v1/workspaces/{WORKSPACE_ID}"


def _fabric_json_headers() -> Dict[str, str]:
    return {**_fabric_headers(), "Content-Type": "application/json"}


def _fabric_req(method: str, url: str, *, retries: int = 8, **kwargs) -> requests.Response:
    """Fabric REST call with 429/503 retry honoring ``Retry-After``. Fabric
    throttles bursts of item/environment operations, so provisioning (which fires
    create + list + publish + poll in quick succession) would otherwise 429."""
    kwargs.setdefault("timeout", 120)
    backoff = 5.0
    r = requests.request(method, url, **kwargs)
    for attempt in range(1, retries + 1):
        if r.status_code not in (429, 503) or attempt == retries:
            return r
        try:
            wait = float(r.headers.get("Retry-After", ""))
        except ValueError:
            wait = backoff
        logger.warning(
            "[fabric] %s ...%s -> HTTP %s, retry %d/%d in %.0fs",
            method, url[-48:], r.status_code, attempt, retries, min(max(wait, 1.0), 60),
        )
        time.sleep(min(max(wait, 1.0), 60))
        backoff = min(backoff * 2, 60)
        r = requests.request(method, url, **kwargs)
    return r


def _lro_poll(location: str, timeout_s: int = 900, interval_s: int = 10) -> None:
    """Poll a Fabric long-running-operation Location URL until it succeeds."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        r = _fabric_req("GET", location, headers=_fabric_headers())
        r.raise_for_status()
        status = (r.json() or {}).get("status", "").lower()
        if status == "succeeded":
            return
        if status in ("failed", "cancelled"):
            raise RuntimeError(f"Fabric operation {status}: {r.text[:300]}")
        time.sleep(interval_s)
    raise RuntimeError("Fabric operation timed out")


def _create_item(item_type: str, name: str, *, creation_payload: dict | None = None) -> str:
    """Create a workspace item (``lakehouses`` | ``environments``); return its id.

    Handles the sync (201) and async LRO (202 + Location poll) responses; the id
    is resolved by re-listing by displayName (robust across both paths)."""
    payload = {"displayName": name}
    if creation_payload is not None:
        payload["creationPayload"] = creation_payload
    r = _fabric_req(
        "POST",
        f"{_workspace_base()}/{item_type}",
        headers=_fabric_json_headers(),
        json=payload,
        timeout=180,
    )
    if r.status_code in (200, 201):
        body = r.json() if r.text else {}
        if body.get("id"):
            return str(body["id"])
    elif r.status_code == 202:
        loc = r.headers.get("Location")
        if loc:
            _lro_poll(loc)
    else:
        raise RuntimeError(
            f"create {item_type} '{name}' failed: HTTP {r.status_code} {r.text[:300]}"
        )
    found = _find_item_by_name(item_type, name)
    if not found:
        raise RuntimeError(f"create {item_type} '{name}' — item not found after create")
    return found["id"]


def _list_items(item_type: str) -> List[Dict[str, str]]:
    """List all workspace items of a type, following continuation tokens."""
    items: List[Dict[str, str]] = []
    url = f"{_workspace_base()}/{item_type}"
    params: Dict[str, str] = {}
    for _ in range(50):  # hard page cap
        r = _fabric_req("GET", url, headers=_fabric_headers(), params=params)
        if r.status_code != 200:
            break
        body = r.json() or {}
        items += [
            {"id": str(it.get("id", "")), "displayName": str(it.get("displayName", ""))}
            for it in (body.get("value") or [])
            if it.get("id")
        ]
        token = body.get("continuationToken")
        if not token:
            break
        params = {"continuationToken": token}
    return items


def _find_item_by_name(item_type: str, name: str) -> Optional[Dict[str, str]]:
    for it in _list_items(item_type):
        if it["displayName"] == name:
            return it
    return None


def _delete_item(item_type: str, item_id: str) -> bool:
    r = _fabric_req(
        "DELETE", f"{_workspace_base()}/{item_type}/{item_id}", headers=_fabric_headers(), timeout=180
    )
    return r.status_code in (200, 202, 404)


def resolve_cache_lakehouse() -> str:
    """Find-or-create the persistent shared cache lakehouse by name; return id."""
    cached = str(_load_resolved().get("cache_lakehouse_id", "") or "")
    if cached:
        return cached
    found = _find_item_by_name("lakehouses", CACHE_LAKEHOUSE_NAME)
    lid = found["id"] if found else _create_item("lakehouses", CACHE_LAKEHOUSE_NAME)
    logger.info("[fabric] cache lakehouse '%s' id=%s", CACHE_LAKEHOUSE_NAME, lid)
    return lid


# ---------------------------------------------------------------------------
# Per-run provisioning + orphan sweep
# ---------------------------------------------------------------------------

def _run_ts_us(name: str, base: str) -> Optional[float]:
    """Extract the microsecond epoch from a ``<base>_<microsec>_<rand>`` item name."""
    prefix = f"{base}_"
    if not name.startswith(prefix):
        return None
    ts_str = name[len(prefix):].split("_", 1)[0]
    if not ts_str.isdigit() or len(ts_str) < 15:
        return None
    return float(ts_str)


def sweep_stale_resources(max_age_s: Optional[int] = None) -> dict:
    """Delete this flavor's compute lakehouses + environments (named
    ``<BASE_NAME>_<microsec>_<rand>``) whose run-id timestamp is older than
    ``max_age_s`` (default ``FABRIC_STALE_RESOURCE_MAX_AGE_SECONDS``). The age
    guard keeps a concurrent runner's live resources (< threshold) safe."""
    max_age = max_age_s if max_age_s is not None else STALE_MAX_AGE_S
    now_us = time.time() * 1_000_000
    deleted: List[str] = []
    for item_type in ("lakehouses", "environments"):
        for it in _list_items(item_type):
            name = it["displayName"]
            ts = _run_ts_us(name, BASE_NAME)
            if ts is None:
                continue
            if RUN_ID and name == f"{BASE_NAME}_{RUN_ID}":
                continue  # never sweep our own
            if (now_us - ts) / 1_000_000 <= max_age:
                continue
            if _delete_item(item_type, it["id"]):
                deleted.append(f"{item_type}/{name}")
    if deleted:
        logger.info("[fabric] swept %d stale resource(s): %s", len(deleted), deleted)
    return {"status": "ok", "deleted": deleted, "max_age_s": max_age}


def provision_run(openivm: bool, *, enable_schemas: bool = False) -> dict:
    """Batch-1 provisioning: sweep orphans -> resolve the shared cache lakehouse
    -> create a FRESH compute lakehouse + environment named ``<BASE_NAME>_<RUN_ID>``
    -> (openivm) publish the JAR + Spark config into that environment; (baseline)
    publish the empty environment so it is attachable. Persists the resolved IDs
    for the dbt run + teardown."""
    if not RUN_ID:
        raise RuntimeError("FABRIC_RUN_ID not set (the orchestrator must mint it per experiment)")
    swept = sweep_stale_resources()
    cache_id = resolve_cache_lakehouse()
    name = f"{BASE_NAME}_{RUN_ID}"
    lakehouse_id = (_create_item("lakehouses", name, creation_payload={"enableSchemas": True})
                    if enable_schemas else _create_item("lakehouses", name))
    environment_id = _create_item("environments", name)
    resolved = {
        "run_id": RUN_ID,
        "cache_lakehouse_id": cache_id,
        "cache_lakehouse_name": CACHE_LAKEHOUSE_NAME,
        "lakehouse_id": lakehouse_id,
        "lakehouse_name": name,
        "environment_id": environment_id,
        "environment_name": name,
        "openivm": bool(openivm),
        "fresh_compute": True,
    }
    _save_resolved(resolved)
    logger.info(
        "[fabric] provisioned %s: lakehouse=%s environment=%s (cache=%s)",
        name, lakehouse_id, environment_id, cache_id,
    )
    publish = refresh_environment() if openivm else publish_empty_environment()
    return {"status": "ok", "resolved": resolved, "swept": swept["deleted"], "publish": publish}


def _history_ms(value) -> Optional[int]:
    """Spark REST times look like ``2026-12-18T00:46:16.687GMT``."""
    from datetime import datetime, timezone
    try:
        text = str(value).removesuffix("GMT").removesuffix("Z")
        return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)
    except (TypeError, ValueError):
        return None


def _history_truncation(rows_by_app: Dict[str, Dict[str, list]], window_start_ms: Optional[int]) -> List[dict]:
    """Spark UI retention evicts the oldest rows. A truncated application either
    filled the retention cap or evicted rows (lowest ID above 0) whose retained
    remainder starts after the timed window."""
    caps = {"sql": int(SPARK_UI_RETENTION["spark.sql.ui.retainedExecutions"]),
            "jobs": int(SPARK_UI_RETENTION["spark.ui.retainedJobs"])}
    id_keys = {"sql": "id", "jobs": "jobId"}
    found = []
    for app, kinds in rows_by_app.items():
        for kind, rows in kinds.items():
            if not rows:
                continue
            if len(rows) >= caps[kind]:
                found.append({"kind": kind, "application": app, "reason": "retention_cap", "count": len(rows)})
                continue
            if window_start_ms is None:
                continue
            ids = [row.get(id_keys[kind]) for row in rows if isinstance(row.get(id_keys[kind]), int)]
            times = [t for t in (_history_ms(row.get("submissionTime")) for row in rows) if t is not None]
            if ids and min(ids) > 0 and times and min(times) > window_start_ms:
                found.append({"kind": kind, "application": app, "reason": "starts_after_window",
                              "earliest_ms": min(times), "window_start_ms": window_start_ms, "lowest_id": min(ids)})
    return found


# The monitoring REST views keep only the newest ~1000 SQL executions and evict job
# prefixes regardless of the session's UI retention, and they are served from the
# same listener events as the event log, so neither proves on its own that a timed
# window was captured. Coverage is judged from the application's event log and
# checked against the models the caller timed in the window.
EVENTLOG_MAX_BYTES = int(os.environ.get("FABRIC_EVENTLOG_MAX_BYTES", str(8 * 1024 ** 3)))
EVENTLOG_DEADLINE_S = int(os.environ.get("FABRIC_EVENTLOG_DEADLINE_S", "1200"))
_EVENTLOG_CODECS = (".lz4", ".lzf", ".snappy", ".zstd")
EVENTLOG_SPAN_SLACK_MS = int(os.environ.get("FABRIC_EVENTLOG_SPAN_SLACK_MS", "2000"))
# Livy runs each submitted statement as ``Job group for statement N:`` plus its text;
# Delta's own executions inside it carry a ``Delta: `` prefix.
_LIVY_STATEMENT = re.compile(r"^(Delta:\s*)?Job group for statement (\d+):\s*")
_RELATION = r"((?:`[^`]+`|\w+)(?:\.(?:`[^`]+`|\w+))*)"
_OPERATIONS = (
    ("explain", re.compile(r"EXPLAIN\b", re.I)),
    ("create_materialized_view", re.compile(
        rf"CREATE\s+(?:OR\s+REPLACE\s+)?MATERIALIZED\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?{_RELATION}", re.I)),
    ("refresh_materialized_view", re.compile(rf"REFRESH\s+MATERIALIZED\s+VIEW\s+{_RELATION}", re.I)),
    ("create_table", re.compile(rf"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{_RELATION}", re.I)),
    ("create_view", re.compile(rf"CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?{_RELATION}", re.I)),
    ("insert_overwrite", re.compile(rf"INSERT\s+OVERWRITE\s+(?:TABLE\s+)?{_RELATION}", re.I)),
    ("insert_into", re.compile(rf"INSERT\s+INTO\s+(?:TABLE\s+)?{_RELATION}", re.I)),
    ("merge_into", re.compile(rf"MERGE\s+INTO\s+{_RELATION}", re.I)),
    ("drop", re.compile(rf"DROP\s+(?:MATERIALIZED\s+VIEW|TABLE|VIEW)\s+(?:IF\s+EXISTS\s+)?{_RELATION}", re.I)),
    ("truncate", re.compile(rf"TRUNCATE\s+TABLE\s+{_RELATION}", re.I)),
)
_WRITE_OPERATIONS = frozenset({"create_materialized_view", "refresh_materialized_view", "create_table",
                               "create_view", "insert_overwrite", "insert_into", "merge_into"})
_REVERSING_OPERATIONS = frozenset({"drop", "truncate"})
_LEADING_COMMENT = re.compile(r"^\s*(?:/\*.*?\*/|--[^\n]*(?:\n|$))", re.S)


def classify_statement(text: str) -> Tuple[str, Optional[str]]:
    """An allowlisted operation label and the unqualified relation it acts on.

    Only the statement's leading verb counts: ``EXPLAIN CREATE ...`` is an
    explain, and a dbt comment naming a model is not a write to it."""
    text = text.lstrip()
    while True:
        stripped = _LEADING_COMMENT.sub("", text, count=1)
        if stripped == text:
            break
        text = stripped.lstrip()
    for operation, pattern in _OPERATIONS:
        match = pattern.match(text)
        if match:
            relation = match.group(1).rsplit(".", 1)[-1].strip("`").lower() if match.groups() else None
            return operation, relation
    return "other", None


def _livy_statement(description: str) -> Tuple[Optional[int], bool, str]:
    """The Livy statement number, whether Delta nested it, and the statement text."""
    match = _LIVY_STATEMENT.match(description)
    if not match:
        return None, False, description
    return int(match.group(2)), bool(match.group(1)), description[match.end():]


# Physical operator names worth keeping to diagnose joins and shuffles; anything
# else (and every name, path or expression in a plan) is dropped.
_PLAN_OPERATORS = frozenset({
    "AdaptiveSparkPlan", "AQEShuffleRead", "BroadcastExchange", "BroadcastHashJoin", "BroadcastNestedLoopJoin",
    "BroadcastQueryStage", "CartesianProduct", "Coalesce", "CollectLimit", "ColumnarToRow", "Exchange",
    "Expand", "Filter", "Generate", "GlobalLimit", "HashAggregate", "InMemoryTableScan", "LocalLimit",
    "LocalTableScan", "ObjectHashAggregate", "Project", "ReusedExchange", "Scan", "ShuffledHashJoin",
    "ShuffleQueryStage", "Sort", "SortAggregate", "SortMergeJoin", "Subquery", "SubqueryBroadcast",
    "TakeOrderedAndProject", "Union", "Window", "WholeStageCodegen", "Execute", "WriteFiles",
    "AppendData", "OverwriteByExpression", "OverwritePartitionsDynamic", "AtomicCreateTableAsSelect",
    "AtomicReplaceTableAsSelect", "CreateTableAsSelect", "ReplaceTableAsSelect"})
_PLAN_NODE_LIMIT = 20_000


def _plan_operators(plan) -> Optional[Dict[str, int]]:
    """Counts of allowlisted operators in a ``sparkPlanInfo`` tree, or None without one."""
    if not isinstance(plan, dict):
        return None
    counts: Dict[str, int] = {}
    stack, seen = [plan], 0
    while stack and seen < _PLAN_NODE_LIMIT:
        node = stack.pop()
        if not isinstance(node, dict):
            continue
        seen += 1
        match = re.match(r"[A-Za-z]+", str(node.get("nodeName", "")))
        name = match.group(0) if match and match.group(0) in _PLAN_OPERATORS else "other"
        counts[name] = counts.get(name, 0) + 1
        stack.extend(node.get("children") or [])
    if stack:
        counts["truncated"] = 1
    return counts
_STAGE_METRICS = ("executorRunTime", "executorCpuTime", "jvmGCTime", "resultSize", "peakExecutionMemory",
                  "memoryBytesSpilled", "diskBytesSpilled", "input.bytesRead", "input.recordsRead",
                  "output.bytesWritten", "output.recordsWritten", "shuffle.read.remoteBytesRead",
                  "shuffle.read.localBytesRead", "shuffle.read.recordsRead", "shuffle.read.fetchWaitTime",
                  "shuffle.write.bytesWritten", "shuffle.write.recordsWritten", "shuffle.write.writeTime")


def _eventlog_part(name: str) -> Optional[int]:
    match = re.search(r"(?:^|/)events_(\d+)_", name)
    return int(match.group(1)) if match else None


def _eventlog_members(names: List[str]) -> List[str]:
    """Event log files in write order: a rolling log's ``events_<n>_...`` parts, else the single file."""
    return sorted((n for n in names if not n.endswith("/") and "appstatus_" not in n.rsplit("/", 1)[-1]),
                  key=lambda name: (_eventlog_part(name) or 0, name))


def parse_event_log(lines_by_file) -> dict:
    """Compact SQL, job and stage records plus the facts needed to judge completeness."""
    parsed = {"sql": {}, "jobs": {}, "stages": [], "stages_submitted": set(), "first_ms": None,
              "last_ms": None, "application": None, "ended": False, "bad_lines": 0,
              "trailing_partial_line": False, "codec": None, "compacted": False, "parts": []}
    pending_bad = False

    def seen(ms):
        if isinstance(ms, int):
            parsed["first_ms"] = ms if parsed["first_ms"] is None else min(parsed["first_ms"], ms)
            parsed["last_ms"] = ms if parsed["last_ms"] is None else max(parsed["last_ms"], ms)

    for name, lines in lines_by_file:
        bare = name.removesuffix(".inprogress")
        parsed["parts"].append(_eventlog_part(name))
        if bare.endswith(".compact"):
            parsed["compacted"] = True
        if bare.endswith(_EVENTLOG_CODECS):
            parsed["codec"] = bare.rsplit(".", 1)[-1]
            continue
        for line in lines:
            if not line.strip():
                continue
            try:
                event = json.loads(line)
                if not isinstance(event, dict):
                    raise ValueError
            except ValueError:
                # Only the last line of a log still being written may be cut mid-write.
                parsed["bad_lines"] += int(pending_bad)
                pending_bad = True
                continue
            parsed["bad_lines"] += int(pending_bad)
            pending_bad = False
            kind = str(event.get("Event", ""))
            if kind == "SparkListenerApplicationStart":
                parsed["application"] = {"id": event.get("App ID"), "attempt": event.get("App Attempt ID"),
                                         "start_ms": event.get("Timestamp")}
                seen(event.get("Timestamp"))
            elif kind.endswith("SparkListenerSQLExecutionStart"):
                row = parsed["sql"].setdefault(event.get("executionId"), {})
                statement, nested, text = _livy_statement(str(event.get("description", "")))
                operation, target = classify_statement(text) if statement is not None else ("other", None)
                row.update(start_ms=event.get("time"), statement=statement, nested=nested, operation=operation,
                           target=target, plan_present=bool(event.get("physicalPlanDescription")),
                           plan_operators=_plan_operators(event.get("sparkPlanInfo")))
                seen(event.get("time"))
            elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
                operators = _plan_operators(event.get("sparkPlanInfo"))
                if operators is not None:
                    parsed["sql"].setdefault(event.get("executionId"), {}).update(
                        plan_operators=operators, plan_adaptive_final=True)
            elif kind.endswith("SparkListenerSQLExecutionEnd"):
                parsed["sql"].setdefault(event.get("executionId"), {}).update(
                    end_ms=event.get("time"), failed=bool(event.get("errorMessage")))
                seen(event.get("time"))
            elif kind == "SparkListenerJobStart":
                sql_id = (event.get("Properties") or {}).get("spark.sql.execution.id")
                parsed["jobs"].setdefault(event.get("Job ID"), {}).update(
                    start_ms=event.get("Submission Time"), stage_ids=event.get("Stage IDs"),
                    sql_id=int(sql_id) if str(sql_id or "").isdigit() else None)
                seen(event.get("Submission Time"))
            elif kind == "SparkListenerJobEnd":
                parsed["jobs"].setdefault(event.get("Job ID"), {}).update(
                    end_ms=event.get("Completion Time"), result=(event.get("Job Result") or {}).get("Result"))
                seen(event.get("Completion Time"))
            elif kind == "SparkListenerStageSubmitted":
                info = event.get("Stage Info") or {}
                parsed["stages_submitted"].add((info.get("Stage ID"), info.get("Stage Attempt ID")))
            elif kind == "SparkListenerStageCompleted":
                info = event.get("Stage Info") or {}
                metrics = {}
                for acc in info.get("Accumulables") or []:
                    metric = str(acc.get("Name", "")).removeprefix("internal.metrics.")
                    if metric in _STAGE_METRICS:
                        metrics[metric] = acc.get("Value")
                parsed["stages"].append({
                    "stageId": info.get("Stage ID"), "attemptId": info.get("Stage Attempt ID"),
                    "numTasks": info.get("Number of Tasks"),
                    "submission_ms": info.get("Submission Time"), "completion_ms": info.get("Completion Time"),
                    "failed": bool(info.get("Failure Reason")), "metrics": metrics})
                seen(info.get("Completion Time"))
            elif kind == "SparkListenerApplicationEnd":
                parsed["ended"] = True
                seen(event.get("Timestamp"))
    parsed["trailing_partial_line"] = pending_bad
    return parsed


def _ids_from_zero(kind: str, rows: dict) -> List[dict]:
    """Spark numbers SQL executions and jobs from 0 per application, so a complete
    log holds every ID from 0 to its newest one."""
    ids = sorted(i for i in rows if isinstance(i, int))
    if len(ids) != len(rows):
        return [{"reason": f"{kind}_ids_invalid", "count": len(rows) - len(ids)}]
    if not ids:
        return []
    if ids[0] != 0:
        return [{"reason": f"{kind}_ids_not_from_zero", "lowest_id": ids[0]}]
    missing = ids[-1] + 1 - len(ids)
    return [{"reason": f"{kind}_ids_missing", "count": missing}] if missing else []


def _in_window(ms, window_start_ms: int, window_end_ms: int) -> bool:
    return isinstance(ms, int) and window_start_ms <= ms <= window_end_ms


def _window_suffix(parsed: dict, window_end_ms: int) -> str:
    """What shows the log holds everything up to the window end: the application's end,
    or a readable event past the caller's end plus clock slack. A log cut inside the
    window would otherwise hide a later DROP or failed write there."""
    if parsed["ended"]:
        return "application_end"
    last = parsed["last_ms"]
    if isinstance(last, int) and last > window_end_ms + EVENTLOG_SPAN_SLACK_MS:
        return "later_events"
    return "unproven"


def eventlog_gaps(parsed: dict, window_start_ms: Optional[int], window_end_ms: Optional[int],
                  rest_ids: Optional[Dict[str, list]] = None, application: Optional[str] = None,
                  attempt: Optional[str] = None) -> List[dict]:
    """Every reason one application's event log does not prove its share of the timed window."""
    gaps = []
    if parsed["codec"]:
        gaps.append({"reason": "eventlog_codec", "codec": parsed["codec"]})
    if parsed["compacted"]:
        gaps.append({"reason": "eventlog_compacted"})
    for problem in parsed.get("archive_problems", []):
        gaps.append(dict(problem))
    parts = [p for p in parsed["parts"] if p is not None]
    if parts and sorted(parts) != list(range(1, len(parsed["parts"]) + 1)):
        gaps.append({"reason": "eventlog_parts_missing", "parts": len(parsed["parts"])})
    app = parsed["application"]
    if not app:
        gaps.append({"reason": "eventlog_missing_application_start"})
    else:
        if application is not None and app["id"] != application:
            gaps.append({"reason": "eventlog_application_mismatch"})
        if attempt is not None and str(app["attempt"]) != str(attempt):
            gaps.append({"reason": "eventlog_attempt_mismatch"})
    if parsed["bad_lines"]:
        gaps.append({"reason": "eventlog_unreadable_lines", "count": parsed["bad_lines"]})
    if parsed["trailing_partial_line"] and parsed["ended"]:
        gaps.append({"reason": "eventlog_unreadable_lines", "count": 1})
    for kind, key in (("sql", "id"), ("jobs", "jobId")):
        gaps += _ids_from_zero(kind, parsed[kind])
        unstarted = sum(1 for row in parsed[kind].values() if not isinstance(row.get("start_ms"), int))
        if unstarted:
            gaps.append({"reason": f"{kind}_end_without_start", "count": unstarted})
        rest = {row.get(key) for row in (rest_ids or {}).get(kind, []) if isinstance(row.get(key), int)}
        absent = len(rest - set(parsed[kind]))
        if absent:
            gaps.append({"reason": f"eventlog_missing_rest_{kind}", "count": absent})
    orphan = sum(1 for job in parsed["jobs"].values()
                 if job.get("sql_id") is not None and job["sql_id"] not in parsed["sql"])
    if orphan:
        gaps.append({"reason": "jobs_reference_missing_sql", "count": orphan})
    if window_start_ms is not None and window_end_ms is not None:
        timed = [s for s in parsed["sql"].values() if _in_window(s.get("start_ms"), window_start_ms, window_end_ms)]
        unfinished = sum(1 for s in timed if not isinstance(s.get("end_ms"), int))
        if unfinished:
            gaps.append({"reason": "sql_unfinished_in_window", "count": unfinished})
        jobs = [j for j in parsed["jobs"].values() if _in_window(j.get("start_ms"), window_start_ms, window_end_ms)]
        if timed and not jobs:
            gaps.append({"reason": "no_jobs_in_window"})
        unfinished = sum(1 for j in jobs if not isinstance(j.get("end_ms"), int))
        if unfinished:
            gaps.append({"reason": "jobs_unfinished_in_window", "count": unfinished})
        if _window_suffix(parsed, window_end_ms) == "unproven":
            gaps.append({"reason": "eventlog_window_suffix_unproven"})
    return gaps


def _detail_coverage(logs: List[dict], window_start_ms: int, window_end_ms: int) -> dict:
    """Stage and plan detail for the timed jobs, reported apart from SQL/job coverage.

    A stage a job lists but never submits is either skipped (its output was reused)
    or lost; the event log cannot tell these apart, so such stages stay unproven.
    Plan text is never kept: a plan is either merely present or summarised as
    counts of allowlisted operators."""
    referenced = submitted = completed = unmatched = present = summarised = sql = 0
    operators: Dict[str, int] = {}
    for log in logs:
        done = {(s["stageId"], s["attemptId"]) for s in log["stages"]}
        unmatched += len(done - log["stages_submitted"]) + len(log["stages_submitted"] - done)
        run = {stage for stage, _ in log["stages_submitted"]}
        finished = {stage for stage, _ in done}
        for job in log["jobs"].values():
            if not _in_window(job.get("start_ms"), window_start_ms, window_end_ms):
                continue
            ids = [i for i in job.get("stage_ids") or [] if isinstance(i, int)]
            referenced += len(ids)
            submitted += sum(1 for i in ids if i in run)
            completed += sum(1 for i in ids if i in finished)
        for row in log["sql"].values():
            if _in_window(row.get("start_ms"), window_start_ms, window_end_ms):
                sql += 1
                present += int(bool(row.get("plan_present")))
                if row.get("plan_operators") is not None:
                    summarised += 1
                    for name, count in row["plan_operators"].items():
                        operators[name] = operators.get(name, 0) + count
    stages = ("complete" if not unmatched and submitted == completed == referenced
              else "unproven" if not unmatched and submitted == completed else "incomplete")
    return {"stages": {"status": stages, "referenced": referenced, "submitted": submitted,
                       "completed": completed, "unpaired_events": unmatched,
                       "not_submitted_skipped_or_missing": referenced - submitted},
            "plans": {"status": "complete" if summarised == sql else "incomplete", "window_sql": sql,
                      "plan_present": present, "operator_summaries": summarised, "plan_text": "not_retained",
                      "operators": dict(sorted(operators.items()))}}


def _statements(log: dict) -> Dict[int, dict]:
    """Livy statements in one application with their executions' combined outcome."""
    jobs_by_sql: Dict[int, List[dict]] = {}
    for job in log["jobs"].values():
        if job.get("sql_id") is not None:
            jobs_by_sql.setdefault(job["sql_id"], []).append(job)
    statements: Dict[int, dict] = {}
    for sql_id, row in log["sql"].items():
        number = row.get("statement")
        if number is None:
            continue
        entry = statements.setdefault(number, {"operation": None, "target": None, "rows": [], "jobs": []})
        entry["rows"].append(row)
        entry["jobs"].extend(jobs_by_sql.get(sql_id, []))
        if not row.get("nested") and entry["operation"] is None:
            entry["operation"], entry["target"] = row.get("operation"), row.get("target")
    for entry in statements.values():
        rows = entry["rows"]
        starts = [r.get("start_ms") for r in rows]
        ends = [r.get("end_ms") for r in rows]
        timed = all(isinstance(t, int) for t in starts + ends) and all(
            r["start_ms"] <= r["end_ms"] for r in rows)
        entry["start_ms"] = min(starts) if timed else None
        entry["end_ms"] = max(ends) if timed else None
        entry["succeeded"] = timed and entry["operation"] is not None and not any(r.get("failed") for r in rows) \
            and all(isinstance(j.get("end_ms"), int) and j.get("result") == "JobSucceeded" for j in entry["jobs"])
    return statements


def _unproven_models(models: List[dict], logs: List[dict], window_start_ms: int, window_end_ms: int,
                     slack_ms: int = EVENTLOG_SPAN_SLACK_MS) -> Dict[str, str]:
    """Each timed model without a completed, successful in-window write, and why.

    A write is a Livy statement whose own leading verb writes the model; every
    execution under it must end without error and every job succeed, inside the
    window, and no later statement in the window may drop or truncate it. When the
    caller retained its maintenance statements, each must match such a write by
    operation and fall inside the caller's span (plus clock slack)."""
    touching: Dict[str, List[dict]] = {}
    for log in logs:
        for entry in _statements(log).values():
            if entry["target"] and (entry["operation"] in _WRITE_OPERATIONS
                                    or entry["operation"] in _REVERSING_OPERATIONS):
                touching.setdefault(entry["target"], []).append(entry)
    unproven = {}
    for model in models:
        name, spans = model["name"], model["spans"]
        entries = sorted(touching.get(name, []), key=lambda e: e["start_ms"] if e["start_ms"] is not None else -1)
        in_window = [e for e in entries if e["start_ms"] is None or _in_window(e["start_ms"], window_start_ms,
                                                                                window_end_ms)]
        writes = [e for e in in_window if e["operation"] in _WRITE_OPERATIONS]
        if not writes:
            unproven[name] = "no_write"
        elif not any(e["succeeded"] for e in writes):
            unproven[name] = "write_failed_or_unfinished"
        elif not any(e["succeeded"] and e["end_ms"] <= window_end_ms for e in writes):
            unproven[name] = "write_out_of_bounds"
        elif in_window[-1]["operation"] not in _WRITE_OPERATIONS or not in_window[-1]["succeeded"]:
            unproven[name] = "write_reversed_or_superseded"
        elif spans is not None:
            caller = [s for s in spans if s["operation"] in _WRITE_OPERATIONS and s["target"] == name]
            if not caller:
                unproven[name] = "caller_span_missing"
            elif not all(any(e["succeeded"] and e["operation"] == s["operation"]
                             and s["start_ms"] - slack_ms <= e["start_ms"]
                             and e["end_ms"] <= s["end_ms"] + slack_ms for e in writes) for s in caller):
                unproven[name] = "caller_span_unmatched"
    return unproven


def _normalise_models(models) -> Optional[List[dict]]:
    """Caller models as names, or as ``{name, statements}`` with its maintenance spans."""
    if models is None:
        return None
    normalised = []
    for model in models:
        if isinstance(model, str):
            normalised.append({"name": model.lower(), "spans": None})
            continue
        spans = []
        for statement in model.get("statements") or []:
            start, end = statement.get("start_ms"), statement.get("end_ms")
            if not isinstance(start, (int, float)) or not isinstance(end, (int, float)) or end < start:
                continue
            operation, target = classify_statement(str(statement.get("sql", "")))
            spans.append({"operation": operation, "target": target, "start_ms": start, "end_ms": end})
        normalised.append({"name": str(model["name"]).lower(), "spans": spans})
    return normalised


def _eventlog_coverage(apps: List[str], parsed: Dict[str, dict], unavailable: Dict[str, List[dict]],
                       window_start_ms: Optional[int], window_end_ms: Optional[int],
                       rest_ids: Optional[Dict[str, Dict[str, list]]] = None,
                       models: Optional[List[str]] = None,
                       attempts: Optional[Dict[str, Optional[str]]] = None) -> dict:
    """``ok`` only when every application's event log was read whole and verified, and
    together the logs overlapping the timed window hold every model the caller timed."""
    gaps = {app: list(found) for app, found in unavailable.items()}
    problems = []
    windowed = window_start_ms is not None and window_end_ms is not None
    if not windowed:
        problems.append({"reason": "window_bounds_missing"})
    in_window = []
    for app in apps:
        if app not in parsed:
            continue
        log = parsed[app]
        overlaps = windowed and log["first_ms"] is not None and log["first_ms"] <= window_end_ms and (
            not log["ended"] or (log["last_ms"] is not None and log["last_ms"] >= window_start_ms))
        found = eventlog_gaps(log, window_start_ms if overlaps else None, window_end_ms if overlaps else None,
                              (rest_ids or {}).get(app), app, (attempts or {}).get(app))
        if overlaps:
            in_window.append(app)
        if found:
            gaps[app] = gaps.get(app, []) + found
    problems += [{"application": app, **gap} for app, found in gaps.items() for gap in found]
    if not apps:
        problems.append({"reason": "no_applications"})
    logs = [parsed[app] for app in in_window]
    summary = {"applications": len(apps), "window_applications": in_window}
    if windowed:
        if not in_window and not unavailable:
            problems.append({"reason": "no_application_in_window"})
        summary["window_sql"] = sum(1 for log in logs for s in log["sql"].values()
                                    if _in_window(s.get("start_ms"), window_start_ms, window_end_ms))
        if not summary["window_sql"] and in_window:
            problems.append({"reason": "no_sql_in_window"})
        summary["started_in_window"] = [app for app in in_window if (parsed[app]["application"] or {}).get(
            "start_ms", window_start_ms) > window_start_ms]
        summary["window_suffix"] = {app: _window_suffix(parsed[app], window_end_ms) for app in in_window}
        models = _normalise_models(models)
        if models is None:
            problems.append({"reason": "window_models_unavailable"})
        else:
            unproven = _unproven_models(models, logs, window_start_ms, window_end_ms)
            summary["window_models"] = len(models)
            summary["window_models_with_caller_spans"] = sum(1 for m in models if m["spans"] is not None)
            if not models:
                problems.append({"reason": "window_models_unavailable"})
            elif unproven:
                causes: Dict[str, int] = {}
                for cause in unproven.values():
                    causes[cause] = causes.get(cause, 0) + 1
                problems.append({"reason": "window_models_missing", "count": len(unproven),
                                 "causes": causes, "models": list(unproven)[:10]})
        summary["detail"] = _detail_coverage(logs, window_start_ms, window_end_ms)
    return {"status": "ok" if not problems else "partial", **summary, "gaps": problems}


class EventLogNotReady(Exception):
    """The event log endpoint answered without the log itself (e.g. 202 Accepted)."""

    def __init__(self, status: int):
        super().__init__(f"event log not ready: HTTP {status}")
        self.status = status


def _download_event_log(url: str, headers: Dict[str, str], target: Path, deadline: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Spark event log deadline reached")
    with requests.get(url, headers=headers, stream=True, timeout=(30, min(300, remaining))) as response:
        response.raise_for_status()
        # A live application's log answered 202 with a JSON body rather than the archive.
        if response.status_code != 200 or "json" in response.headers.get("Content-Type", "").lower():
            raise EventLogNotReady(response.status_code)
        size = 0
        with open(target, "wb") as out:
            for chunk in response.iter_content(1024 * 1024):
                size += len(chunk)
                if size > EVENTLOG_MAX_BYTES:
                    raise ValueError(f"Spark event log exceeds {EVENTLOG_MAX_BYTES} bytes")
                if time.monotonic() > deadline:
                    raise TimeoutError("Spark event log deadline reached")
                out.write(chunk)


def _read_event_log(path: Path) -> dict:
    """Parse a downloaded event log; archive layouts it cannot trust become gaps."""
    import io
    if not zipfile.is_zipfile(path):
        with open(path, encoding="utf-8", errors="replace") as handle:
            return parse_event_log([("eventlog", handle)])
    with zipfile.ZipFile(path) as archive:
        members = _eventlog_members(archive.namelist())
        problems = []
        if not members:
            problems.append({"reason": "eventlog_empty_archive"})
        rolling = [m for m in members if _eventlog_part(m) is not None]
        folders = {m.rsplit("/", 1)[0] if "/" in m else "" for m in members}
        if (rolling and len(rolling) != len(members)) or len(folders) > 1:
            # Parts of one rolling log next to other files cannot be ordered or attributed.
            problems.append({"reason": "eventlog_members_mixed", "members": len(members)})
            members = []

        def files():
            for name in members:
                with archive.open(name) as raw:
                    yield name, io.TextIOWrapper(raw, encoding="utf-8", errors="replace")
        parsed = parse_event_log(files())
    parsed["archive_problems"] = problems
    return parsed


_ARCHIVE_ERRORS = (zipfile.BadZipFile, zlib.error, OSError, ValueError, EOFError, NotImplementedError,
                   RuntimeError, LookupError)


def _eventlog_row(row: dict, known: set) -> dict:
    """An event log SQL row without statement text: operation, its target when it is a
    timed model, and IDs and timings."""
    keep = {k: row.get(k) for k in ("statement", "nested", "operation", "start_ms", "end_ms", "failed",
                                    "plan_present", "plan_operators", "plan_adaptive_final") if k in row}
    keep["target"] = row.get("target") if row.get("target") in known else None
    return keep


def _event_log_attempt(base: str, get) -> Tuple[Optional[str], List[dict]]:
    """The application's latest attempt, or the reasons it cannot be identified."""
    try:
        attempts = (get(base) or {}).get("attempts")
    except (requests.RequestException, ValueError, AttributeError, TimeoutError) as error:
        return None, [{"reason": "eventlog_attempt_unavailable", "error": type(error).__name__}]
    ids = [str(a.get("attemptId")) for a in attempts or [] if isinstance(a, dict) and a.get("attemptId")]
    if not attempts or len(ids) != len(attempts) or not all(i.isdigit() for i in ids):
        return None, [{"reason": "eventlog_attempt_unidentified"}]
    # Spark lists attempts newest first; an earlier attempt may hold timed work.
    gaps = [{"reason": "eventlog_multiple_attempts", "count": len(ids)}] if len(ids) > 1 else []
    return max(ids, key=int), gaps


def _safe_error(error: BaseException) -> str:
    """An error label without URLs, tokens or response text."""
    status = getattr(getattr(error, "response", None), "status_code", None)
    return f"{type(error).__name__}" + (f" HTTP {status}" if status else "")


def _history_get(deadline: float, headers: Dict[str, str]):
    def get(url, **params):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Spark history export deadline reached")
        response = _fabric_req("GET", url, headers=headers, params=params, timeout=min(60, remaining), retries=1)
        response.raise_for_status()
        return response.json()
    return get


def _list_sessions(lakehouse: str, get) -> List[dict]:
    continuation = {}
    sessions = []
    while True:
        page = get(lakehouse, **continuation)
        sessions.extend(page["value"])
        token = page.get("continuationToken")
        if not token:
            return sessions
        if token == continuation.get("continuationToken"):
            raise ValueError("Repeated Fabric session continuation token")
        continuation = {"continuationToken": token}


def export_spark_history(output: Path = Path("/data/stats/fabric-spark-history.jsonl.gz"),
                         window_start_ms: Optional[int] = None,
                         window_end_ms: Optional[int] = None,
                         models: Optional[List[str]] = None) -> dict:
    """Save the retained REST view of SQL plans and stage metrics before validation
    displaces the timed work.

    The REST view keeps only the newest executions, so it never proves coverage on
    its own; the event log of a running application is not downloadable (HTTP 202),
    so each batch is reconciled once by ``capture_final_spark_history`` after the
    session ends. ``models`` is accepted for that later reconciliation's callers."""
    output.parent.mkdir(parents=True, exist_ok=True)
    lakehouse = f"{_workspace_base()}/lakehouses/{_compute_lakehouse_id()}/livySessions"
    get = _history_get(time.monotonic() + 420, _fabric_headers())
    counts = {"sessions": 0, "sql": 0, "jobs": 0, "stages": 0}
    failures = []
    rows_by_app: Dict[str, Dict[str, list]] = {}
    with gzip.open(output.with_suffix(".tmp"), "wt", encoding="utf-8") as out:
        def write(kind, application, rows):
            for row in rows:
                out.write(json.dumps({"kind": kind, "application": application, "data": row}) + "\n")
            counts[kind] += len(rows)
            if kind in ("sql", "jobs"):
                rows_by_app.setdefault(application, {}).setdefault(kind, []).extend(
                    {k: row.get(k) for k in ("id", "jobId", "submissionTime")} for row in rows)

        sessions = []
        try:
            sessions = _list_sessions(lakehouse, get)
        except (requests.RequestException, ValueError, KeyError, TimeoutError) as error:
            failures.append({"kind": "sessions", "error": _safe_error(error)})

        # Prefer completed sessions so their metrics include validation and teardown jobs.
        for session in sorted(sessions, key=lambda x: not x.get("endDateTime")):
            livy_id, app_id = session.get("livyId"), session.get("sparkApplicationId")
            if not livy_id or not app_id:
                continue
            identity = {
                k: session[k] for k in ("livyId", "sparkApplicationId", "state", "runtimeVersion",
                                        "startDateTime", "endDateTime", "attemptNumber",
                                        "driverMemory", "driverCores", "executorMemory", "executorCores",
                                        "numExecutors", "queuedDuration", "runningDuration") if k in session
            }
            if os.environ.get("FABRIC_SPARK_EXECUTOR_RANGE"):
                try:
                    details = get(f"{lakehouse}/{livy_id}")
                    for key in ("driverMemory", "driverCores", "executorMemory", "executorCores",
                                "numExecutors", "dynamicAllocationMaxExecutors", "isDynamicAllocationEnabled"):
                        if key in details:
                            identity[key] = details[key]
                except (requests.RequestException, ValueError, TimeoutError) as error:
                    failures.append({"kind": "session_compute", "application": app_id, "error": _safe_error(error)})
            write("sessions", app_id, [identity])
            base = f"{lakehouse}/{livy_id}/applications/{app_id}"
            for kind in ("sql", "stages", "jobs"):
                try:
                    if kind == "sql":
                        offset = 0
                        seen = set()
                        while True:
                            rows = get(f"{base}/sql", details="true", planDescription="true",
                                       offset=offset, length=100)
                            ids = {row["id"] for row in rows}
                            if ids & seen:
                                raise ValueError("Repeated SQL execution IDs in Fabric history")
                            write(kind, app_id, rows)
                            seen.update(ids)
                            if len(rows) < 100:
                                break
                            offset += len(rows)
                    else:
                        options = {"withSummaries": "true", "details": "false"} if kind == "stages" else {}
                        write(kind, app_id, get(f"{base}/{kind}", **options))
                except (requests.RequestException, ValueError, KeyError, TimeoutError) as error:
                    failures.append({"kind": kind, "application": app_id, "error": _safe_error(error)})

    output.with_suffix(".tmp").replace(output)
    summary = {"status": "partial", "counts": counts, "failures": failures,
               "truncated": _history_truncation(rows_by_app, window_start_ms),
               "eventlog": {"status": "deferred", "reason": "eventlog_read_after_session_end"},
               "window_start_ms": window_start_ms, "window_end_ms": window_end_ms}
    summary_path = output.with_name(f"{output.name.removesuffix('.jsonl.gz')}-summary.json")
    summary_path.write_text(json.dumps(summary, indent=2) + "\n")
    return summary


FABRIC_ENGINES = ("fabric-jvm-35", "fabric-openivm-jvm-35")
LIVY_RESOURCE = "https://analysis.windows.net/powerbi/api"
FINAL_CAPTURE_WAIT_S = int(os.environ.get("FABRIC_FINAL_CAPTURE_WAIT_S", "600"))
_ENDED_SESSION_STATES = frozenset({"Succeeded", "Cancelled", "Failed", "Dead", "Killed", "Stopped"})


def _read_batch_snapshot(path: Path) -> dict:
    """What one batch's REST snapshot saved: its applications, Livy sessions, SQL/job
    IDs per application and whether its own export reported failures."""
    if not path.exists():
        return {"problem": "batch_rest_snapshot_missing"}
    snapshot = {"apps": set(), "livy_ids": set(), "ids": {}}
    try:
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            for line in handle:
                row = json.loads(line)
                data = row.get("data") or {}
                snapshot["apps"].add(row.get("application"))
                if row.get("kind") == "sessions":
                    snapshot["livy_ids"].add(data.get("livyId"))
                elif row.get("kind") in ("sql", "jobs"):
                    snapshot["ids"].setdefault(row.get("application"), {"sql": [], "jobs": []})[row["kind"]].append(
                        {k: data.get(k) for k in ("id", "jobId")})
        summary = json.loads(path.with_name(f"{path.name.removesuffix('.jsonl.gz')}-summary.json").read_text())
    except (OSError, ValueError, EOFError) as error:
        return {"problem": "batch_rest_snapshot_unreadable", "error": type(error).__name__}
    snapshot["failed"] = bool(summary.get("failures")) or not isinstance(summary.get("counts"), dict)
    return snapshot


def _batch_snapshot(snapshot: dict, application: str) -> Tuple[Optional[Dict[str, list]], List[dict]]:
    """REST SQL/job IDs a batch saved for ``application``, or the reasons they cannot be used.
    A snapshot proves nothing unless its export succeeded and it holds comparable IDs."""
    if "problem" in snapshot:
        return None, [{k: v for k, v in (("reason", snapshot["problem"]), ("error", snapshot.get("error"))) if v}]
    problems = []
    if snapshot["failed"]:
        problems.append({"reason": "batch_rest_snapshot_failed"})
    if application not in snapshot["apps"]:
        problems.append({"reason": "batch_application_differs"})
    elif len(snapshot["apps"]) > 1:
        problems.append({"reason": "batch_multiple_applications", "count": len(snapshot["apps"])})
    ids = snapshot["ids"].get(application, {"sql": [], "jobs": []})
    for kind, key in (("sql", "id"), ("jobs", "jobId")):
        if not any(isinstance(row.get(key), int) for row in ids[kind]):
            problems.append({"reason": f"batch_rest_snapshot_no_{kind}_ids"})
    return ids, problems


OWNERSHIP_SLACK_MS = int(os.environ.get("FABRIC_OWNERSHIP_SLACK_MS", "300000"))


def _token_principal(headers: Dict[str, str]) -> Optional[str]:
    """The ``oid`` claim of our own bearer token (read locally, never logged)."""
    import base64
    try:
        payload = headers.get("Authorization", "").split(" ", 1)[1].split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (IndexError, ValueError, TypeError):
        return None
    oid = claims.get("oid")
    return oid.lower() if isinstance(oid, str) else None


def _session_not_ours(engine: str, livy_id: str, session: dict, session_file: Path,
                      snapshots: Dict[int, dict], headers: Dict[str, str]) -> Optional[str]:
    """Why a listed session cannot be shown to be one this run created, or None.

    The harness reuses Livy sessions (``reuse_session``), so a session-file match is
    not enough: the session must sit on this run's own fresh compute lakehouse, be
    submitted by our principal after the run started, and be the session and
    application every saved batch snapshot recorded."""
    resolved = _load_resolved()
    lakehouse_id = str(resolved.get("lakehouse_id") or "")
    name = f"{BASE_NAME}_{RUN_ID}"
    if not RUN_ID or resolved.get("run_id") != RUN_ID or resolved.get("lakehouse_name") != name:
        return "run_identity"
    if resolved.get("fresh_compute") is not True or not lakehouse_id or \
            lakehouse_id == str(resolved.get("cache_lakehouse_id") or ""):
        return "compute_lakehouse"
    if bool(resolved.get("openivm")) != (engine == "fabric-openivm-jvm-35"):
        return "engine"
    run_us = _run_ts_us(name, BASE_NAME)
    if run_us is None:
        return "run_identity"
    started_ms = run_us / 1000 - OWNERSHIP_SLACK_MS
    if (session.get("item") or {}).get("itemId") != lakehouse_id:
        return "session_item"
    submitted = _iso_ms(session.get("submittedDateTime"))
    if submitted is None or submitted < started_ms:
        return "session_predates_run"
    try:
        if session_file.stat().st_mtime * 1000 < started_ms:
            return "session_file_predates_run"
    except OSError:
        return "session_file"
    ours = _token_principal(headers)
    submitter = str((session.get("submitter") or {}).get("id") or "").lower()
    if not ours or submitter != ours:
        return "submitter"
    saved = [s for s in snapshots.values() if "problem" not in s]
    if not saved:
        return "saved_application"
    app_id = session.get("sparkApplicationId")
    if any(s["apps"] != {app_id} or s["livy_ids"] != {livy_id} for s in saved):
        return "saved_application"
    return None


def _iso_ms(value) -> Optional[float]:
    from datetime import datetime
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000
    except ValueError:
        return None


def capture_final_spark_history(engine: str, batches: List[dict], stats_dir: Path = Path("/data/stats"),
                                session_file: Optional[Path] = None) -> dict:
    """Once, after every batch and its validation, read the completed event log of
    this run's own Livy application and reconcile it against each batch.

    The application is ours only when the per-run lakehouse lists exactly one
    session whose Livy ID is the one dbt wrote to its session file. The session is
    closed only through the documented Livy API, and only while it is idle; its
    application must then report a completed attempt before the log is read. Any
    unproven step leaves the session alone and the result partial."""
    stats_dir.mkdir(parents=True, exist_ok=True)
    output = stats_dir / "fabric-spark-history-final.jsonl.gz"
    summary_path = stats_dir / "fabric-spark-history-final-summary.json"
    result = {"status": "partial", "engine": engine, "closed_session": False, "problems": [], "batches": {}}

    def finish(reason: Optional[str] = None, **detail):
        if reason:
            result["problems"].append({"reason": reason, **detail})
        summary_path.write_text(json.dumps(result, indent=2) + "\n")
        return result

    if engine not in FABRIC_ENGINES:
        return finish("engine_not_fabric")
    if not batches:
        return finish("no_batches")
    session_file = session_file or Path(f"/tmp/{engine}-livy.session-id")
    try:
        livy_id = session_file.read_text().strip()
    except OSError:
        livy_id = ""
    if not re.fullmatch(r"[0-9a-fA-F-]{36}", livy_id):
        return finish("session_ownership_unproven", detail="session_file")

    lakehouse_id = _compute_lakehouse_id()
    monitoring = f"{_workspace_base()}/lakehouses/{lakehouse_id}/livySessions"
    livy = (f"{FABRIC_API_BASE}/v1/workspaces/{WORKSPACE_ID}/lakehouses/{lakehouse_id}"
            f"/livyapi/versions/2023-12-01/sessions/{livy_id}")
    headers = _fabric_headers()
    get = _history_get(time.monotonic() + FINAL_CAPTURE_WAIT_S + 300, headers)
    try:
        owned = [s for s in _list_sessions(monitoring, get) if s.get("livyId") == livy_id]
    except (requests.RequestException, ValueError, KeyError, TimeoutError) as error:
        return finish("session_listing_failed", error=_safe_error(error))
    if len(owned) != 1 or not owned[0].get("sparkApplicationId"):
        return finish("session_ownership_unproven", detail="monitoring", matches=len(owned))
    app_id = owned[0]["sparkApplicationId"]
    snapshots = {batch.get("batch_num"): _read_batch_snapshot(
        stats_dir / f"fabric-spark-history-batch{batch.get('batch_num')}.jsonl.gz") for batch in batches}
    # Checked before anything is stopped: a reused or foreign session is never closed.
    not_ours = _session_not_ours(engine, livy_id, owned[0], session_file, snapshots, headers)
    if not_ours:
        return finish("session_ownership_unproven", detail=not_ours)
    result["application_identified"] = True
    base = f"{monitoring}/{livy_id}/applications/{app_id}"

    if owned[0].get("state") not in _ENDED_SESSION_STATES:
        livy_headers = {"Authorization": f"Bearer {get_token(LIVY_RESOURCE)}"}
        try:
            state = _fabric_req("GET", livy, headers=livy_headers, timeout=60, retries=1)
            state.raise_for_status()
            livy_state = str((state.json() or {}).get("state", "")).lower()
        except (requests.RequestException, ValueError) as error:
            return finish("session_state_unavailable", error=_safe_error(error))
        if livy_state != "idle":
            # A running statement belongs to someone; never stop it.
            return finish("session_not_idle", state=livy_state if livy_state in (
                "busy", "starting", "not_started", "shutting_down", "error", "dead", "killed", "success") else "other")
        try:
            closed = _fabric_req("DELETE", livy, headers=livy_headers, timeout=120, retries=1)
        except requests.RequestException as error:
            return finish("session_close_failed", error=_safe_error(error))
        if closed.status_code not in (200, 404):
            return finish("session_close_failed", status=closed.status_code)
        result["closed_session"] = closed.status_code == 200

    attempt, attempt_gaps, waited = None, [], time.monotonic() + FINAL_CAPTURE_WAIT_S
    while True:
        try:
            attempts = (get(base) or {}).get("attempts") or []
        except (requests.RequestException, ValueError, AttributeError, TimeoutError) as error:
            return finish("eventlog_attempt_unavailable", error=_safe_error(error))
        attempt, attempt_gaps = _event_log_attempt(base, lambda _url: {"attempts": attempts})
        if attempt is None:
            result["problems"].extend(attempt_gaps)
            return finish()
        latest = next((a for a in attempts if isinstance(a, dict) and str(a.get("attemptId")) == attempt), None)
        if latest and latest.get("completed") is True:
            break
        if time.monotonic() >= waited:
            return finish("application_not_completed")
        time.sleep(15)

    parsed, unavailable = None, list(attempt_gaps)
    with tempfile.TemporaryDirectory(dir=stats_dir) as tmp:
        local = Path(tmp) / "eventlog"
        try:
            _download_event_log(f"{base}/{attempt}/logs", headers, local, time.monotonic() + EVENTLOG_DEADLINE_S)
        except EventLogNotReady as error:
            unavailable.append({"reason": "eventlog_not_ready", "status": error.status})
        except (requests.RequestException, OSError, ValueError, TimeoutError) as error:
            unavailable.append({"reason": "eventlog_unavailable", "error": _safe_error(error)})
        else:
            try:
                parsed = _read_event_log(local)
            except _ARCHIVE_ERRORS as error:
                unavailable.append({"reason": "eventlog_unreadable_archive", "error": type(error).__name__})

    known = {(m if isinstance(m, str) else str(m.get("name", ""))).lower()
             for batch in batches for m in batch.get("models") or []}
    if parsed is not None:
        with gzip.open(output.with_suffix(".tmp"), "wt", encoding="utf-8") as out:
            for kind, rows in (("eventlog_sql", [{"id": i, **_eventlog_row(r, known)} for i, r in parsed["sql"].items()]),
                               ("eventlog_jobs", [{"jobId": i, **r} for i, r in parsed["jobs"].items()]),
                               ("eventlog_stages", parsed["stages"])):
                for row in rows:
                    out.write(json.dumps({"kind": kind, "application": app_id, "data": row}) + "\n")
        output.with_suffix(".tmp").replace(output)
    for batch in batches:
        number = batch.get("batch_num")
        rest, snapshot_gaps = _batch_snapshot(snapshots[number], app_id)
        evidence_gaps = _caller_evidence_gaps(batch)
        gaps = unavailable + snapshot_gaps + evidence_gaps
        coverage = _eventlog_coverage(
            [app_id], {app_id: parsed} if parsed is not None else {},
            {app_id: gaps} if gaps else {},
            batch.get("window_start_ms"), batch.get("window_end_ms"), {app_id: rest} if rest else None,
            batch.get("models"), {app_id: attempt})
        coverage["caller_evidence"] = batch.get("caller_evidence", "unspecified")
        result["batches"][str(number)] = coverage
    if not result["problems"] and all(c["status"] == "ok" for c in result["batches"].values()):
        result["status"] = "ok"
    return finish()


def _caller_evidence_gaps(batch: dict) -> List[dict]:
    """IVM-DS must send each timed model's maintenance spans; a bare model name is
    never accepted as one. TPC-DI sends names, its only per-model evidence."""
    evidence, models = batch.get("caller_evidence"), batch.get("models") or []
    if evidence == "maintenance_spans":
        bare = sum(1 for m in models if not isinstance(m, dict) or not isinstance(m.get("statements"), list))
        return [{"reason": "caller_spans_required", "count": bare}] if bare else []
    if evidence == "model_names":
        return []
    return [{"reason": "caller_evidence_unspecified"}]


def teardown_run() -> dict:
    """End-of-run: delete this run's compute lakehouse + environment (the shared
    cache lakehouse is preserved). Best-effort; orphan-sweep is the backstop."""
    r = _load_resolved()
    deleted: List[str] = []
    for item_type, id_key, name_key in (
        ("environments", "environment_id", "environment_name"),
        ("lakehouses", "lakehouse_id", "lakehouse_name"),
    ):
        iid = str(r.get(id_key, "") or "")
        if iid and _delete_item(item_type, iid):
            deleted.append(f"{item_type}/{r.get(name_key, iid)}")
    try:
        if os.path.exists(_RESOLVED_PATH):
            os.unlink(_RESOLVED_PATH)
    except OSError:
        pass
    global _resolved_cache
    _resolved_cache = {}
    logger.info("[fabric] torn down: %s", deleted)
    return {"status": "ok", "deleted": deleted}


# ---------------------------------------------------------------------------
# OneLake path helpers
# ---------------------------------------------------------------------------

def onelake_dfs_url(rel_path: str, lakehouse_id: Optional[str] = None) -> str:
    """HTTPS DFS URL for a path under a lakehouse (defaults to the compute one)."""
    lid = lakehouse_id or _compute_lakehouse_id()
    return f"https://{ONELAKE_HOST}/{WORKSPACE_ID}/{lid}/{rel_path.lstrip('/')}"


def onelake_abfss(rel_path: str, lakehouse_id: Optional[str] = None) -> str:
    """ABFSS URI (for Spark ``delta.`...``` reads) for a path under a lakehouse."""
    lid = lakehouse_id or _compute_lakehouse_id()
    return f"abfss://{WORKSPACE_ID}@{ONELAKE_HOST}/{lid}/{rel_path.lstrip('/')}"


def cache_section_abfss(sf: int, batch_num: int, section: str) -> str:
    """ABFSS URI of a cache section (``batch1/<t>``, ``staging/<t>``,
    ``staging_batch<N>/<t>``, ``audit``) — read from the shared CACHE lakehouse."""
    root = batch_cache_root(CACHE_ROOT, sf, batch_num)
    return onelake_abfss(
        f"{root}/{section}", lakehouse_id=resolve_cache_lakehouse()
    )


# ---------------------------------------------------------------------------
# OneLake DFS (marker checks + blow-up)
# ---------------------------------------------------------------------------

def _dfs_exists(rel_path: str, lakehouse_id: Optional[str] = None) -> bool:
    r = requests.head(onelake_dfs_url(rel_path, lakehouse_id), headers=_storage_headers(), timeout=60)
    return r.status_code == 200


def _dfs_put_marker(rel_path: str, lakehouse_id: Optional[str] = None) -> None:
    url = onelake_dfs_url(rel_path, lakehouse_id)
    hdr = _storage_headers()
    requests.put(f"{url}?resource=file", headers=hdr, timeout=60)
    requests.patch(
        f"{url}?action=append&position=0",
        headers={**hdr, "Content-Type": "application/octet-stream"},
        data=b"ok\n", timeout=60,
    )
    requests.patch(
        f"{url}?action=flush&position=3",
        headers=hdr, timeout=60,
    )


def _dfs_delete(rel_path: str, recursive: bool = True, lakehouse_id: Optional[str] = None) -> bool:
    r = requests.delete(
        f"{onelake_dfs_url(rel_path, lakehouse_id)}?recursive={'true' if recursive else 'false'}",
        headers=_storage_headers(), timeout=_HTTP_TIMEOUT,
    )
    return r.status_code in (200, 202, 404)


def _dfs_list(rel_dir: str, lakehouse_id: Optional[str] = None) -> List[str]:
    """List immediate paths under a lakehouse directory (relative paths)."""
    lid = lakehouse_id or _compute_lakehouse_id()
    url = f"https://{ONELAKE_HOST}/{WORKSPACE_ID}"
    params = {
        "resource": "filesystem",
        "recursive": "false",
        "directory": f"{lid}/{rel_dir.lstrip('/')}",
    }
    r = requests.get(url, headers=_storage_headers(), params=params, timeout=_HTTP_TIMEOUT)
    if r.status_code != 200:
        return []
    return [p["name"] for p in (r.json().get("paths") or []) if p.get("name")]


def list_storage_paths(deadline: Optional[float] = None) -> List[Dict[str, object]]:
    """List durable files owned by the active compute lakehouse.

    The persistent shared raw cache is deliberately excluded: it is reusable
    benchmark input, not storage created by this experiment.  ADLS pagination
    and the caller's collection deadline are honored for every root.
    """
    lid = _compute_lakehouse_id()
    base_url = f"https://{ONELAKE_HOST}/{WORKSPACE_ID}"
    headers = _storage_headers(deadline)
    out: List[Dict[str, object]] = []
    for rel_dir in ("Tables", WAREHOUSE_ROOT, STATE_ROOT):
        continuation: Optional[str] = None
        for _ in range(1000):
            remaining = _HTTP_TIMEOUT if deadline is None else deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Fabric storage collection deadline exceeded")
            params = {
                "resource": "filesystem",
                "recursive": "true",
                "directory": f"{lid}/{rel_dir.lstrip('/')}",
            }
            if continuation:
                params["continuation"] = continuation
            response = requests.get(
                base_url,
                headers=headers,
                params=params,
                timeout=max(1.0, min(float(_HTTP_TIMEOUT), remaining)),
            )
            if response.status_code == 404:
                break
            response.raise_for_status()
            for record in (response.json().get("paths") or []):
                if record.get("isDirectory") in (True, "true", "True"):
                    continue
                name = str(record.get("name") or "")
                prefix = f"{lid}/"
                if name.startswith(prefix):
                    name = name[len(prefix):]
                if name:
                    out.append({
                        "path": name,
                        "bytes": int(record.get("contentLength") or 0),
                    })
            continuation = response.headers.get("x-ms-continuation")
            if not continuation:
                break
        else:
            raise RuntimeError(f"Fabric storage listing exceeded page cap for {rel_dir}")
    return out


# ---------------------------------------------------------------------------
# azcopy — stage local Delta dirs into the OneLake Files cache
# ---------------------------------------------------------------------------

# azcopy's AZCLI auto-login spawns its own `az account get-access-token` for the
# storage audience. When two Fabric stacks run in parallel and mint tokens against
# the shared relay/UAMI at once, that az can be killed mid-flight ("failed to
# perform Auto-login: AzureCLICredential: ... killed"). Pre-warm the storage token
# and retry the transient auth failures with backoff.
_AZCOPY_TRANSIENT_SIGNATURES = (
    "failed to perform auto-login",
    "azureclicredential",
    "please authenticate",
    "killed",
    "context deadline exceeded",
    "authenticationfailed",
    "no cached token",
)


def _warm_storage_token() -> None:
    """Synchronously mint the storage token so azcopy's internal AZCLI login is a
    warm cache hit (<1s) rather than a cold relay round-trip that can be killed."""
    try:
        subprocess.run(
            ["az", "account", "get-access-token", "--resource", STORAGE_RESOURCE, "-o", "none"],
            capture_output=True, text=True, timeout=60,
        )
    except Exception as e:  # noqa: BLE001 — a warm failure just means the retry pays the cold path
        logger.warning("[fabric] storage token warm failed: %s", e)


def _run_azcopy(args: List[str], what: str, attempts: int = 5, backoff_s: float = 6.0) -> None:
    """Run ``azcopy <args>`` with AZCLI auto-login, retrying on ANY failure with
    exponential backoff. azcopy failures are almost always transient — either an
    auth token killed under parallel token contention (see
    ``_AZCOPY_TRANSIENT_SIGNATURES``) or a single flaky file transfer out of many
    (more likely at high SF) — and the copy is idempotent (``--overwrite=true``),
    so a whole-command retry is safe."""
    env = {
        **os.environ,
        "AZCOPY_AUTO_LOGIN_TYPE": "AZCLI",
        "AZCOPY_LOG_LOCATION": "/tmp/azcopy",
        "AZCOPY_JOB_PLAN_LOCATION": "/tmp/azcopy",
    }
    last = ""
    delay = backoff_s
    for attempt in range(1, attempts + 1):
        ensure_az_login()
        _warm_storage_token()
        res = subprocess.run(["azcopy", *args], capture_output=True, text=True, env=env)
        if res.returncode == 0:
            return
        last = res.stderr or res.stdout or ""
        if attempt == attempts:
            break
        kind = "auth" if any(s in last.lower() for s in _AZCOPY_TRANSIENT_SIGNATURES) else "transfer"
        logger.warning(
            "[fabric] azcopy %s %s failure (attempt %d/%d), retrying in %.0fs: %s",
            what, kind, attempt, attempts, delay, last[-200:],
        )
        time.sleep(delay)
        delay = min(delay * 2, 60)
    raise RuntimeError(f"azcopy {what} failed: {last[-500:]}")


def _azcopy(local_dir: Path, dest_rel: str, lakehouse_id: Optional[str] = None) -> int:
    """Copy a local Delta dir into the lakehouse so it lands exactly at
    ``dest_rel`` (whose last segment must equal ``local_dir.name``). Returns
    file count.

    azcopy places a source dir *under* the destination as ``<dest>/<dirname>``,
    so we target the PARENT of ``dest_rel`` and let azcopy recreate the leaf.
    """
    files = sum(1 for _ in local_dir.rglob("*") if _.is_file())
    parent_url = onelake_dfs_url(dest_rel, lakehouse_id).rsplit("/", 1)[0]
    _run_azcopy(
        ["copy", str(local_dir), f"{parent_url}/",
         "--recursive", "--overwrite=true", "--output-type=text",
         "--trusted-microsoft-suffixes=*.fabric.microsoft.com;*.dfs.fabric.microsoft.com"],
        what=f"{local_dir} -> {dest_rel}",
    )
    return files


def _all_init_sections() -> List[Tuple[str, str]]:
    """(local_subdir, cache_section) pairs for the batch-1 seed."""
    out = [(f"batch1/{t}", f"batch1/{t}") for t in BATCH1_TABLES]
    out += [(f"staging/{t}", f"staging/{t}") for t in STAGING_TABLES]
    out.append(("audit", "audit"))
    return out


def seed_cache_init(sf: int) -> dict:
    """Idempotently stage the batch-1 + initial-staging + audit Delta dirs into
    a workload-keyed path in the shared CACHE lakehouse. Marker-guarded."""
    cache_lh = resolve_cache_lakehouse()
    root = batch_cache_root(CACHE_ROOT, sf, 1)
    marker = f"{root}/_UPLOADED_INIT"
    if _dfs_exists(marker, lakehouse_id=cache_lh):
        return {"status": "ok", "files_uploaded": 0, "already_seeded": True}
    total = 0
    for subdir, section in _all_init_sections():
        local = Path(RAW_DELTA_DIR) / subdir
        if not local.is_dir():
            continue
        total += _azcopy(
            local, f"{root}/{section}", lakehouse_id=cache_lh
        )
    _dfs_put_marker(marker, lakehouse_id=cache_lh)
    return {"status": "ok", "files_uploaded": total, "already_seeded": False}


def seed_cache_batch(sf: int, batch_num: int) -> dict:
    """Idempotently stage the per-batch staging Delta into the shared CACHE
    lakehouse's workload-keyed ``staging_batch<N>/``. Marker-guarded."""
    if batch_num < 2:
        raise ValueError(f"seed_cache_batch requires batch >= 2, got {batch_num}")
    cache_lh = resolve_cache_lakehouse()
    root = batch_cache_root(CACHE_ROOT, sf, batch_num)
    marker = f"{root}/_UPLOADED_BATCH{batch_num}"
    if _dfs_exists(marker, lakehouse_id=cache_lh):
        return {"status": "ok", "files_uploaded": 0, "already_seeded": True}
    total = 0
    for t, local_batch in generated_batch_dirs(RAW_DELTA_DIR, batch_num):
        total += _azcopy(
            local_batch,
            f"{root}/staging_batch{batch_num}/{t}",
            lakehouse_id=cache_lh,
        )
    _dfs_put_marker(marker, lakehouse_id=cache_lh)
    return {"status": "ok", "files_uploaded": total, "already_seeded": False}


# ---------------------------------------------------------------------------
# Blow-up — drop lakehouse Tables/ + openivm state between runs
# ---------------------------------------------------------------------------

def cleanup_tables_and_state() -> dict:
    """Delete every table under ``Tables/``, the openivm RocksDB state mirror
    (``Files/_openivm``) and the openivm MV Delta warehouse
    (``Files/_ivm-warehouse``) so the next experiment starts clean. The source
    cache (``Files/_shared_cache``) is preserved (re-used across same-SF runs)."""
    dropped_tables = 0
    for path in _dfs_list("Tables"):
        # path is "<lakehouseId>/Tables/<table>"; keep the tail after Tables/.
        tail = path.split("Tables/", 1)[-1]
        if tail and _dfs_delete(f"Tables/{tail}"):
            dropped_tables += 1
    state_deleted = _dfs_delete(STATE_ROOT)
    warehouse_deleted = _dfs_delete(WAREHOUSE_ROOT)
    return {
        "status": "ok",
        "dropped_tables": dropped_tables,
        "state_deleted": state_deleted,
        "warehouse_deleted": warehouse_deleted,
    }


def cleanup_cache_for_sf(sf: int) -> dict:
    ok = _dfs_delete(f"{CACHE_ROOT}/sf={sf}", lakehouse_id=resolve_cache_lakehouse())
    return {"status": "ok", "sf": sf, "deleted": ok}


# ---------------------------------------------------------------------------
# Environment "35" — openivm JAR + Spark config
# ---------------------------------------------------------------------------

def default_openivm_spark_properties() -> Dict[str, str]:
    """Fresh Spark-config set pushed to the openivm Fabric Environment. Mirrors
    the local spark-openivm ``spark-defaults.conf.tmpl`` openivm keys, adapted
    for Fabric:

    * RocksDB state lives on LOCAL driver disk (``spark.openivm.statePath``) —
      Fabric Livy sessions have no ``/lakehouse/default`` FUSE mount and RocksDB
      needs a real POSIX filesystem;
    * ``spark.openivm.stateSync.uri`` mirrors that local state into OneLake
      ``Files/_openivm`` (via the Hadoop FS) so it survives session recycling;
    * ``spark.sql.warehouse.dir`` is an OneLake path so MV/staging Delta land in
      durable object storage.

    The DuckDB CLI + extension the compile bridge needs are baked into the
    openivm JAR (see MaterializedViewCommands.extractBundledAssets) — no
    ``compiler.assetsUri`` / OneLake staging is required.
    """
    def _b(env_key: str, default: str = "0") -> str:
        return "true" if os.environ.get(env_key, default) == "1" else "false"

    add_opens = " ".join(
        f"--add-opens=java.base/{m}=ALL-UNNAMED"
        for m in (
            "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io",
            "java.net", "java.nio", "java.util", "java.util.concurrent",
            "java.util.concurrent.atomic", "sun.nio.ch", "sun.nio.cs",
            "sun.security.action", "sun.util.calendar",
        )
    ) + " --add-exports=java.base/sun.nio.ch=ALL-UNNAMED"

    state_sync_uri = onelake_abfss(STATE_ROOT)
    warehouse_uri = onelake_abfss(WAREHOUSE_ROOT)

    return {
        "spark.sql.extensions": (
            "io.delta.sql.DeltaSparkSessionExtension,"
            "org.openivm.spark.OpenIvmSparkExtensions"
        ),
        "spark.openivm.enabled": "true",
        "spark.openivm.changeFeed.mode": "cdf",
        # RocksDB on local driver disk; mirrored to OneLake for durability.
        "spark.openivm.statePath": "/tmp/openivm-state",
        "spark.openivm.stateSync.uri": state_sync_uri,
        # MV / staging Delta land in durable OneLake, not the ephemeral driver.
        "spark.sql.warehouse.dir": warehouse_uri,
        "spark.openivm.rocksdb.multiProcess": "false",
        "spark.openivm.delta.enableDeletionVectors": "true",
        "spark.openivm.refresh.semiJoinPrune.enabled": "true",
        "spark.openivm.refresh.scd2RangeAccel.enabled": "true",
        "spark.openivm.refresh.windowRunningIncremental.enabled": os.environ.get("OPENIVM_RUNNING_WINDOWS", "false"),
        "spark.openivm.refresh.groupedWindowState.enabled": os.environ.get("OPENIVM_GROUPED_WINDOWS", "false"),
        "spark.openivm.compile.classificationCache.enabled": os.environ.get("OPENIVM_COMPILE_CACHE", "false"),
        "spark.databricks.delta.schema.autoMerge.enabled": "true",
        "spark.openivm.profile.refresh": _b("OPENIVM_PROFILE_REFRESH"),
        "spark.openivm.refresh.adaptiveBroadcast.enabled": _b('OPENIVM_REFRESH_ADAPTIVE_BROADCAST','1'),
        "spark.openivm.queryLog.enabled": _b("OPENIVM_QUERY_LOG"),
        "spark.driver.extraJavaOptions": add_opens,
        "spark.executor.extraJavaOptions": add_opens,
    }


def _env_base() -> str:
    return f"{FABRIC_API_BASE}/v1/workspaces/{WORKSPACE_ID}/environments/{_compute_environment_id()}"


def publish_empty_environment() -> dict:
    """Publish the baseline Environment with the same explicit Spark runtime."""
    properties = _stage_spark_compute({})
    pub = _fabric_req("POST", f"{_env_base()}/staging/publish", headers=_fabric_headers())
    if pub.status_code in (200, 202):
        state = _poll_publish()
        _verify_published_compute(properties)
        provenance = {"environment": "baseline", "openivm_jar": None, "runtime_version": RUNTIME_VERSION,
                      "spark_properties": properties}
        _write_provenance(provenance)
        return {"publish_state": state, "provenance": provenance}
    raise RuntimeError(f"baseline environment publish failed: HTTP {pub.status_code}")


# Live Spark UI retention read by the history export. Defaults (1000) kept only
# the last ~26 min of a 40-min SF100 IVM-DS batch; one session reached ~12k SQL
# executions, ~11k jobs and ~20k stages across three batches, so these hold a
# whole session with ~4x headroom.
SPARK_UI_RETENTION = {
    "spark.sql.ui.retainedExecutions": "50000",
    "spark.ui.retainedJobs": "50000",
    "spark.ui.retainedStages": "100000",
}


def _with_ui_retention(properties: Dict[str, str]) -> Dict[str, str]:
    conflicts = [key for key, value in SPARK_UI_RETENTION.items() if properties.get(key, value) != value]
    if conflicts:
        raise ValueError(f"Spark UI retention conflicts with configured {', '.join(conflicts)}")
    return {**properties, **SPARK_UI_RETENTION}


def _compute_mismatches(compute: dict, properties: Dict[str, str]) -> List[str]:
    staged = {item["key"]: item["value"] for item in compute.get("sparkProperties") or []}
    return [key for key, value in properties.items() if staged.get(key) != value]


def _verify_published_compute(properties: Dict[str, str]) -> None:
    """The published Environment, not only its staging copy, must carry the staged Spark properties."""
    response = _fabric_req("GET", f"{_env_base()}/sparkcompute", headers=_fabric_headers(),
                           params={"beta": "false"})
    if response.status_code != 200:
        raise RuntimeError(f"published sparkcompute GET failed: HTTP {response.status_code}")
    compute = response.json()
    if compute.get("runtimeVersion") != RUNTIME_VERSION:
        raise RuntimeError(f"Published Fabric runtime is {compute.get('runtimeVersion')}, expected {RUNTIME_VERSION}")
    mismatches = _compute_mismatches(compute, properties)
    if mismatches:
        raise RuntimeError(f"Published Fabric Spark properties differ: {', '.join(mismatches)}")


def _stage_spark_compute(properties: Dict[str, str]) -> Dict[str, str]:
    """Use the stable API contract and verify the runtime/config before publish."""
    properties = _with_ui_retention(properties)
    executor_range = os.environ.get("FABRIC_SPARK_EXECUTOR_RANGE")
    allocation = {}
    if executor_range:
        limits = json.loads(executor_range)
        if (not isinstance(limits, list) or len(limits) != 2
                or any(type(n) is not int for n in limits) or not 1 <= limits[0] <= limits[1]):
            raise ValueError("FABRIC_SPARK_EXECUTOR_RANGE requires positive [min, max] executor counts")
        allocation = {"enabled": True, "minExecutors": limits[0], "maxExecutors": limits[1]}
    shuffle = os.environ.get("FABRIC_SPARK_SHUFFLE_PARTITIONS")
    if shuffle:
        if not shuffle.isdigit() or int(shuffle) < 1:
            raise ValueError("FABRIC_SPARK_SHUFFLE_PARTITIONS requires a positive integer")
        key = "spark.sql.shuffle.partitions"
        if properties.get(key, str(int(shuffle))) != str(int(shuffle)):
            raise ValueError(f"{key} conflicts with FABRIC_SPARK_SHUFFLE_PARTITIONS")
        properties = {**properties, key: str(int(shuffle))}
    url = f"{_env_base()}/staging/sparkcompute"
    hdr = {**_fabric_headers(), "Content-Type": "application/json"}
    params = {"beta": "false"}
    before = _fabric_req("GET", url, headers=hdr, params=params)
    if before.status_code != 200:
        raise RuntimeError(f"sparkcompute GET failed: HTTP {before.status_code}")
    logger.info("[fabric] staging runtime before pin: %s", before.json().get("runtimeVersion"))
    patch = _fabric_req(
        "PATCH", url, headers=hdr, params=params,
        json={"runtimeVersion": RUNTIME_VERSION,
              "sparkProperties": [{"key": key, "value": value} for key, value in properties.items()],
              **({"dynamicExecutorAllocation": allocation} if allocation else {})},
    )
    if patch.status_code not in (200, 202):
        raise RuntimeError(f"sparkcompute PATCH failed: HTTP {patch.status_code} {patch.text[:300]}")
    if patch.status_code == 202 and patch.headers.get("Location"):
        _lro_poll(patch.headers["Location"])
    actual = _fabric_req("GET", url, headers=hdr, params=params)
    if actual.status_code != 200:
        raise RuntimeError(f"sparkcompute verification GET failed: HTTP {actual.status_code}")
    compute = actual.json()
    if compute.get("runtimeVersion") != RUNTIME_VERSION:
        raise RuntimeError(f"Fabric runtime pin not applied: expected {RUNTIME_VERSION}, got {compute.get('runtimeVersion')}")
    mismatches = _compute_mismatches(compute, properties)
    if mismatches:
        raise RuntimeError(f"Fabric Spark properties not applied: {', '.join(mismatches)}")
    actual_allocation = compute.get("dynamicExecutorAllocation") or {}
    if any(actual_allocation.get(key) != value for key, value in allocation.items()):
        raise RuntimeError(f"Fabric executor allocation pin not applied: expected {allocation}, got {actual_allocation}")
    logger.info("[fabric] verified runtime=%s, Spark properties=%d, executor allocation=%s",
                RUNTIME_VERSION, len(properties), actual_allocation)
    return properties


def _staged_library_names(hdr: Dict[str, str]) -> List[str]:
    r = _fabric_req("GET", f"{_env_base()}/staging/libraries", headers=hdr)
    if r.status_code != 200:
        return []
    names: List[str] = []
    cl = (r.json() or {}).get("customLibraries") or {}
    for v in cl.values():
        if isinstance(v, list):
            names += [x for x in v if isinstance(x, str)]
    return names


def _delete_staged_libraries(hdr: Dict[str, str]) -> List[str]:
    names = _staged_library_names(hdr)
    for name in names:
        _fabric_req(
            "DELETE", f"{_env_base()}/staging/libraries",
            headers=hdr, params={"libraryToDelete": name},
        )
    return names


def _poll_publish(timeout_s: int = 1800, interval_s: int = 15) -> str:
    import time
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        r = _fabric_req("GET", _env_base(), headers=_fabric_headers())
        r.raise_for_status()
        state = (
            (r.json().get("properties") or {})
            .get("publishDetails", {})
            .get("state", "")
        ).lower()
        if state == "success":
            return state
        if state in ("failed", "cancelled"):
            raise RuntimeError(f"Environment publish {state}")
        time.sleep(interval_s)
    raise RuntimeError("Environment publish timed out")


def upload_jar_to_lib() -> str:
    """azcopy the openivm assembly JAR into OneLake ``Files/_openivm-lib`` so the
    dbt profile's ``spark.jars`` can put it on the Fabric Livy DRIVER classpath.

    openivm runs entirely driver-side (parser/analyzer/optimizer/strategy rewrite
    + RocksDB catalog + the DuckDB compile bridge, whose native binaries are now
    BAKED INTO the JAR). Fabric Environment libraries reach executors only, and
    executors run vanilla Spark/Delta — so no separate DuckDB upload and no
    Environment JAR library are needed. Overwrites any prior copy. Returns the
    JAR's abfss path."""
    jar = Path(OPENIVM_JAR_PATH)
    if not jar.exists():
        raise RuntimeError(f"openivm JAR not found at {OPENIVM_JAR_PATH}")
    dest = onelake_dfs_url("Files/_openivm-lib")
    _run_azcopy(
        ["copy", str(jar), f"{dest}/", "--overwrite=true", "--output-type=text",
         "--trusted-microsoft-suffixes=*.fabric.microsoft.com;*.dfs.fabric.microsoft.com"],
        what=f"{jar.name} -> lib",
    )
    return onelake_abfss(f"Files/_openivm-lib/{jar.name}")


def refresh_environment(spark_properties: Optional[Dict[str, str]] = None) -> dict:
    """Refresh the openivm Fabric Environment: remove any stale custom library,
    stage the freshly-built openivm JAR into OneLake (for the DRIVER classpath),
    PATCH a fresh Spark config, publish, and block until published.

    The JAR is deliberately NOT uploaded as an Environment library: Fabric
    attaches those to EXECUTORS only, and openivm runs entirely driver-side
    (plan rewrite + RocksDB catalog + DuckDB compile bridge) — executors run
    vanilla Spark/Delta. The driver loads the JAR via the profile's
    ``spark.jars`` (the OneLake copy staged here)."""
    _compute_environment_id()  # raises if not provisioned
    jar = Path(OPENIVM_JAR_PATH)
    if not jar.exists():
        raise RuntimeError(f"openivm JAR not found at {OPENIVM_JAR_PATH}")

    provenance = verify_openivm_bundle(jar)
    sha = provenance["openivm_jar"]["sha256"]
    logger.info(
        "[fabric] openivm JAR %s sha256=%s size=%d spark_openivm=%s openivm=%s",
        jar.name, sha, jar.stat().st_size, provenance["openivm_jar"]["spark_openivm_commit"],
        provenance["native"]["openivm_commit"],
    )

    hdr = _fabric_headers()
    base = _env_base()

    # Remove any stale custom library (e.g. a JAR left by the earlier
    # executor-upload design) so the published env carries config only.
    deleted = _delete_staged_libraries(hdr)

    # Stage the fresh JAR to OneLake for the profile's spark.jars (driver
    # classpath). azcopy --overwrite=true replaces any prior copy.
    jar_abfss = upload_jar_to_lib()
    if _sha256_file(jar) != sha:
        raise RuntimeError("openivm JAR changed while it was uploaded")

    props = _stage_spark_compute(spark_properties or default_openivm_spark_properties())

    pub = _fabric_req("POST", f"{base}/staging/publish", headers=hdr)
    if pub.status_code not in (200, 202):
        raise RuntimeError(f"publish failed: HTTP {pub.status_code} {pub.text[:300]}")

    state = _poll_publish()
    _verify_published_compute(props)
    remaining = _staged_library_names(hdr)
    if remaining:
        logger.warning(
            "[fabric] Environment still lists custom libraries after publish: %s",
            remaining,
        )
    provenance = {"environment": "openivm", "runtime_version": RUNTIME_VERSION, "spark_properties": props,
                  **provenance}
    provenance["openivm_jar"]["abfss"] = jar_abfss
    _write_provenance(provenance)
    return {
        "status": "ok",
        "deleted_libraries": deleted,
        "remaining_libraries": remaining,
        "jar": jar.name,
        "jar_sha256": sha,
        "jar_abfss": jar_abfss,
        "spark_properties": len(props),
        "publish_state": state,
        "runtime_version": RUNTIME_VERSION,
        "provenance": provenance,
    }


# pins.env commit keys -> BUILD-INFO.json commit names (as in benchmark-server's paired.py).
_NATIVE_PINS = {
    "OPENIVM_COMMIT": "openivm",
    "LPTS_COMMIT": "lpts",
    "LPTS_DUCKLAKE_COMMIT": "lpts_ducklake",
    "EXTENSION_CI_TOOLS_COMMIT": "extension_ci_tools",
    "DUCKDB_COMMIT": "duckdb",
    "VCPKG_COMMIT": "vcpkg",
}
_JAR_NATIVE = {"openivm.duckdb_extension": "openivm-native/openivm.duckdb_extension",
               "duckdb": "openivm-native/duckdb"}
PROVENANCE_PATH = Path("/data/stats/fabric-environment-provenance.json")


def _sha256_file(path: Path) -> str:
    import hashlib
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_env(text: str) -> Dict[str, str]:
    values = {}
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip().strip("'\"")
    return values


def verify_openivm_bundle(jar: Path) -> dict:
    """Tie the JAR about to be uploaded, and the native code baked into it, to the
    openivm-spark revision it was built from and that revision's pins.env."""
    import hashlib
    import re
    import zipfile

    bundle = jar.parent
    try:
        info = json.loads((bundle / "BUILD-INFO.json").read_text(encoding="utf-8"))
        commits, recorded = info["commits"], info["sha256"]
        pins_text = (bundle / "openivm-spark-pins.env").read_text(encoding="utf-8")
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise RuntimeError(f"openivm bundle has no readable build record and pins.env: {error}") from error
    pins = _parse_env(pins_text)
    spark = commits.get("spark_openivm") or {}
    hex40 = re.compile(r"^[0-9a-f]{40}$")
    if not hex40.match(str(spark.get("requested") or "")) or spark.get("actual") != spark.get("requested"):
        raise RuntimeError(f"openivm JAR was not built from its pinned openivm-spark revision: {spark}")
    if not hex40.match(pins.get("OPENIVM_COMMIT", "")):
        raise RuntimeError("pins.env of the built openivm-spark revision pins no native OpenIVM commit")
    for pin, name in _NATIVE_PINS.items():
        want = pins.get(pin, "")
        if hex40.match(want) and (commits.get(name) or {}).get("actual") != want:
            raise RuntimeError(f"bundle {name} commit {(commits.get(name) or {}).get('actual')} is not pins.env {pin}={want}")
    cli = info.get("duckdb_cli") or {}
    if pins.get("DUCKDB_CLI_VERSION") and cli.get("actual_version") != pins["DUCKDB_CLI_VERSION"]:
        raise RuntimeError(f"bundle DuckDB CLI {cli.get('actual_version')} is not pins.env {pins['DUCKDB_CLI_VERSION']}")

    jar_sha = _sha256_file(jar)
    if jar_sha != recorded.get("openivm-extension.jar"):
        raise RuntimeError("openivm JAR is not the file its build record hashed")
    native = {}
    with zipfile.ZipFile(jar) as archive:
        for name, entry in _JAR_NATIVE.items():
            try:
                native[name] = hashlib.sha256(archive.read(entry)).hexdigest()
            except KeyError as error:
                raise RuntimeError(f"openivm JAR has no baked-in {entry}") from error
            if native[name] != recorded.get(name):
                raise RuntimeError(f"{entry} baked into the openivm JAR is not the built {name}")
    return {
        "openivm_jar": {"sha256": jar_sha, "spark_openivm_commit": spark["actual"]},
        "native": {"openivm_commit": commits["openivm"]["actual"],
                   "openivm_extension_version": info.get("openivm_extension_version"),
                   "openivm_extension_sha256": native["openivm.duckdb_extension"],
                   "duckdb_cli_sha256": native["duckdb"],
                   "duckdb_cli_version": cli.get("actual_version"),
                   "commits": {name: (commits.get(name) or {}).get("actual") for name in _NATIVE_PINS.values()}},
        "pins_env_sha256": hashlib.sha256(pins_text.encode("utf-8")).hexdigest(),
    }


def _write_provenance(record: dict) -> None:
    try:
        PROVENANCE_PATH.parent.mkdir(parents=True, exist_ok=True)
        PROVENANCE_PATH.write_text(json.dumps(record, indent=2) + "\n")
    except OSError as error:
        logger.warning("[fabric] could not write %s: %s", PROVENANCE_PATH, error)


class ProfileClient:
    """Read telemetry from the dbt-owned Fabric session without creating one."""

    def __init__(self, *, require_tabular=True):
        self.require_tabular = require_tabular

    def __enter__(self):
        from dbt.adapters.fabricspark.credentials import FabricSparkCredentials
        from dbt.adapters.fabricspark.livysession import LivySession

        session_file = Path("/tmp/fabric-openivm-jvm-35-livy.session-id")
        session_id = session_file.read_text().strip()
        if not session_id:
            raise RuntimeError("Fabric dbt session ID is empty; cannot export telemetry")
        credentials = FabricSparkCredentials(
            endpoint=f"{FABRIC_API_BASE}/v1",
            workspaceid=WORKSPACE_ID,
            lakehouseid=_compute_lakehouse_id(),
            lakehouse=str(_load_resolved()["lakehouse_name"]),
            authentication="CLI",
            livy_mode="fabric",
            statement_timeout=1800,
            spark_config={"name": "dbt-tpcdi-fabric-openivm-jvm-35"},
        )
        self.session = LivySession(credentials)
        if not self.session.try_reuse_session(session_id):
            raise RuntimeError("Fabric dbt session is unavailable; cannot export telemetry")
        self.credentials = credentials
        return self

    def execute(self, sql: str) -> dict:
        # The adapter's session manager can create a replacement driver. A new
        # driver would not contain the catalog whose timings we are collecting.
        if self.session.is_new_session_required:
            raise RuntimeError("Fabric dbt session was lost during telemetry export")
        from dbt.adapters.fabricspark.livysession import LivyCursor

        # A statement owns its result buffer even when validation runs concurrently.
        cursor = LivyCursor(self.credentials, self.session)
        try:
            cursor.execute(sql)
            columns = cursor.description
            if not columns and self.require_tabular:
                raise RuntimeError("Fabric telemetry response has no tabular schema")
            columns = columns or []
            return {"output": {"data": {"application/json": {
                "schema": {"fields": [{"name": column[0]} for column in columns]},
                "data": cursor.fetchall() if columns else [],
            }}}}
        finally:
            cursor.close()

    def execute_read(self, sql: str) -> dict:
        """Recover one lost validation result by reissuing its read, not its poll."""
        from dbt_common.exceptions import DbtRuntimeError

        try:
            return self.execute(sql)
        except DbtRuntimeError as error:
            message = str(error)
            if ("Livy statement poll failed (HTTP 404):" not in message
                    or "Statement not found" not in message):
                raise
            # The adapter already exhausted polling this statement ID. Reads
            # are safe to repeat against the unchanged post-batch state.
            logger.warning("[fabric] Livy lost a validation statement result; reissuing once on the same session")
            return self.execute(sql)

    def execute_idempotent(self, sql: str) -> dict:
        """Recover one lost result of a statement the caller vouches is repeatable.

        Validation's session-local `CREATE OR REPLACE TEMPORARY VIEW` and
        `DROP VIEW IF EXISTS` end in the same state however often they run.
        """
        return self.execute_read(sql)

    def __exit__(self, *_args):
        # The dbt-owned session survives profile export and validation.
        pass
