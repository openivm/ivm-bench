"""Read physical source-row counts from generated Delta transaction logs."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

GENERATION_MANIFEST = ".generation-complete"
GENERATION_FORMAT = "tpc-di-gen/v1"


def activate_refresh_rate(delta_dir: Path, refresh_pct: str, refresh_count: int) -> None:
    """Expose one immutable refresh schedule under the batch paths used by every engine."""
    with (delta_dir / "refresh-group.json").open(encoding="utf-8") as handle:
        unavailable = json.load(handle)["unavailable_rates"]
    if refresh_pct in unavailable:
        raise ValueError(unavailable[refresh_pct])
    variant = Path(f"rate-{refresh_pct}")
    names = [f"batch{batch}" for batch in range(2, refresh_count + 2)]
    plan_name = "refresh-plan.json"
    if not (delta_dir / variant / plan_name).is_file() or any(
        not (delta_dir / variant / name).is_dir() for name in names
    ):
        raise ValueError(f"incomplete prepared refresh schedule {refresh_pct}% at {delta_dir}")
    for path in [*delta_dir.glob("batch*"), delta_dir / plan_name]:
        if path.is_symlink():
            path.unlink()
    for name in [*names, plan_name]:
        (delta_dir / name).symlink_to(variant / name, target_is_directory=(name != plan_name))


# Generated source file (as recorded by tpc-di-gen) -> Delta table it loads.
SOURCE_TABLES = {
    "Date.txt": "date", "Time.txt": "time", "Industry.txt": "industry",
    "StatusType.txt": "status_type", "TaxRate.txt": "tax_rate",
    "TradeType.txt": "trade_type", "HR.csv": "hr", "BatchDate.txt": "batch_date",
    "Trade.txt": "trade", "TradeHistory.txt": "trade_history",
    "DailyMarket.txt": "daily_market", "WatchHistory.txt": "watch_history",
    "HoldingHistory.txt": "holding_history", "CashTransaction.txt": "cash_transaction",
    "Customer.txt": "customer", "Account.txt": "account", "Prospect.csv": "prospect",
    "FINWIRE": "finwire", "CustomerMgmt.xml": "customer_mgmt",
}


def collect_extended_source_row_counts(directory: str) -> Dict[str, Any]:
    """Use the immutable Parquet plan; this workload has no Delta batch folders."""
    root = Path(directory)
    manifest = json.loads((root / 'plan' / 'manifest.json').read_text())
    preparation = json.loads((root / 'preparation.json').read_text())
    initial = {name: image['rows'] for name, image in manifest['initial'].items()}
    batches = {'1': {'tables': initial, 'total_rows': sum(initial.values()), 'resulting_tables': initial}}
    for batch in manifest['batches']:
        operation_rows = {'insert': {}, 'update': {}, 'delete': {}}
        for operation in batch['operations']:
            kind, name = operation['kind'], operation['table']
            tables = operation_rows[kind]
            image = operation['before'] if kind == 'delete' else operation['after']
            tables[name] = tables.get(name, 0) + image['rows']
        inserted = operation_rows['insert']
        batches[str(batch['number'])] = {'tables': inserted, 'total_rows': sum(inserted.values()),
                                         'resulting_tables': batch['source_rows'],
                                         'operation_rows': operation_rows,
                                         'percentages': batch['percentages']}
    return {'batches': batches, 'preparation': preparation, 'plan_id': manifest['plan_id']}


def _active_table_rows(table_dir: str) -> int:
    active_files: Dict[str, int] = {}
    log_dir = os.path.join(table_dir, "_delta_log")
    for name in sorted(os.listdir(log_dir)):
        if not name.endswith(".json"):
            continue
        with open(os.path.join(log_dir, name), encoding="utf-8") as log_file:
            for line in log_file:
                action = json.loads(line)
                add = action.get("add")
                if add is not None:
                    stats = json.loads(add.get("stats") or "{}")
                    if "numRecords" not in stats:
                        raise ValueError(f"missing numRecords in {table_dir}/{name}")
                    active_files[add["path"]] = int(stats["numRecords"])
                remove = action.get("remove")
                if remove is not None:
                    active_files.pop(remove["path"], None)
    return sum(active_files.values())


def collect_source_row_counts(
    delta_dir: str, batch_count: int = 3, *, refresh_plan: Optional[dict] = None,
) -> Dict[str, Any]:
    """Count physical payloads; a refresh plan also identifies loaded sources."""
    batches: Dict[str, Any] = {}
    for batch_num in range(1, batch_count + 1):
        batch_dir = os.path.join(delta_dir, f"batch{batch_num}")
        tables: Dict[str, int] = {}
        if os.path.isdir(batch_dir):
            for table in sorted(os.listdir(batch_dir)):
                table_dir = os.path.join(batch_dir, table)
                if os.path.isdir(os.path.join(table_dir, "_delta_log")):
                    tables[table] = _active_table_rows(table_dir)
        batches[str(batch_num)] = {
            "total_rows": sum(tables.values()),
            "tables": tables,
        }
    if refresh_plan is None:
        return {"batches": batches}

    # Audit is loaded from outside batch1; time and initial Category B tables
    # are generated but not loaded. Keep both inventories explicitly.
    audit = os.path.join(delta_dir, "audit")
    if os.path.isdir(os.path.join(audit, "_delta_log")):
        batches["1"]["tables"]["audit"] = _active_table_rows(audit)
        batches["1"]["total_rows"] = sum(batches["1"]["tables"].values())
    initial = refresh_plan["initial_tables"]
    loaded = {**batches, "1": {"tables": dict(initial), "total_rows": sum(initial.values())}}
    if loaded["1"]["total_rows"] != refresh_plan["initial_rows"]:
        raise ValueError("refresh plan initial table counts do not match its initial_rows")
    for round_ in refresh_plan["rounds"]:
        batch_num = str(round_["batch_num"])
        actual = batches[batch_num]["tables"]
        planned = {table: rows["inserted_rows"] for table, rows in round_["tables"].items()}
        if any(actual.get(table, 0) != planned.get(table, 0) for table in actual.keys() | planned.keys()):
            raise ValueError(f"generated batch {batch_num} does not match its refresh plan")
    return {"batches": loaded, "generated_batches": batches, "refresh_plan": refresh_plan}


def load_generation_manifest(
    digen_dir: str, *, scale_factor: Any, incremental_batches: int,
) -> Dict[str, Any]:
    """Read the manifest tpc-di-gen writes only after an audit-verified run."""
    path = os.path.join(digen_dir, GENERATION_MANIFEST)
    try:
        with open(path, encoding="utf-8") as manifest_file:
            manifest = json.load(manifest_file)
    except (OSError, ValueError) as exc:
        raise ValueError(f"no verified TPC-DI generation manifest at {path}: {exc}") from exc
    if (
        not isinstance(manifest, dict)
        or manifest.get("format") != GENERATION_FORMAT
        or str(manifest.get("scale_factor")) != str(scale_factor)
        or manifest.get("incremental_batches") != incremental_batches
    ):
        raise ValueError(
            f"{path} does not describe a verified SF={scale_factor} generation "
            f"with {incremental_batches} incremental batches"
        )
    return manifest


def validate_against_manifest(
    counts: Mapping[str, Any], manifest: Mapping[str, Any], batch_pct: Mapping[str, str],
) -> None:
    """Require every generated source to reach Delta with exactly its limited rows."""
    problems = []
    for batch, pct_value in batch_pct.items():
        pct = float(pct_value)
        expected: Dict[str, int] = {}
        for name, rows in manifest["batches"][batch]["files"].items():
            if name not in SOURCE_TABLES:
                raise ValueError(f"generation manifest batch {batch} has unmapped source {name}")
            # Mirrors TpcdiToDelta.applyLimit.
            expected[SOURCE_TABLES[name]] = rows if pct >= 100.0 else min(
                rows, max(1, math.ceil(rows * pct / 100.0)),
            )
        actual = counts["batches"][batch]["tables"]
        for table in sorted(expected.keys() | actual.keys()):
            if actual.get(table) != expected.get(table):
                problems.append(
                    f"batch{batch}/{table}: Delta has {actual.get(table, 'no table')}, "
                    f"expected {expected.get(table, 'no table')}"
                )
    if problems:
        raise ValueError(
            "Delta sources do not match the verified TPC-DI generation: " + "; ".join(problems)
        )
