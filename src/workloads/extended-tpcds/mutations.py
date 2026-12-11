"""Plan deterministic source mutations and export typed before/after row images.

Updates/deletes affect existing source rows before inserts, matching ivm-bench.
The source pool and selection work are outside measured engine execution.
"""

import argparse
import hashlib
import json
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

import duckdb

if __package__:
    from .generate import HERE, quote, key_counts
else:
    from generate import HERE, quote, key_counts

SCORE_MODULUS = 1_000_000
MODES = ("insertion", "updates", "deletes", "days", "repeated_insertions", "mixed")
# Inserts in these modes are the next slice of the event timeline: the planner
# withholds the latest events from the initial load and replays them in order.
ARRIVAL_MODES = ("insertion", "mixed")
# These feeds have independently arriving rows; the other sources are loaded
# upfront. Repeated insertions copy rows and give them new physical IDs.
EVENT_DATES = {
    "ext_purchase_usage_events": "try_strptime(purchase_date_key, '%Y%m%d')::DATE",
    "ext_engagement_status_events": "observation_time::DATE",
    "ext_customer_status_events": "try_strptime(event_date_key, '%Y%m%d')::DATE",
    "ext_purchase_receipt_events": "receipt_time::DATE",
    "ext_engagement_observation_events": "observation_time::DATE",
}
# Attribute histories that receive new versions in arrival batches, as the
# production change-event feeds update instance, machine and subscription
# attributes. Each batch retires the current version of a seeded share of
# entities and inserts its successor, rotating these columns to the next value
# in their current domain.
SCD_ARRIVALS = {
    "ext_customer_profile_history": ("platform_name",),
    "ext_customer_preference_history": ("preference_sku",),
    "ext_engagement_activity_history": ("activity_mode",),
    "ext_engagement_product_history": ("product_version", "product_tier"),
}
SCD_RETIREMENT = "is_current=FALSE"
UPDATES = {
    "ext_purchase_usage_events": "purchase_quantity=coalesce(purchase_quantity,0)+1",
    "ext_engagement_status_events": "assessment_key=md5('updated:' || coalesce(assessment_key,''))",
    "ext_customer_status_events": "customer_status=CASE WHEN customer_status='inactive' THEN 'active' ELSE 'inactive' END",
    "ext_purchase_receipt_events": "receipt_payload=json_merge_patch(receipt_payload, to_json(struct_pack(ReportedUnits := coalesce(try_cast(json_extract_string(receipt_payload,'$.ReportedUnits') AS INTEGER),0)+1)))",
    "ext_engagement_observation_events": "reported_units=(coalesce(try_cast(reported_units AS INTEGER),0)+1)::VARCHAR",
    "ext_engagement_capacity_history": "reported_units=coalesce(reported_units,0)+1, allocated_units=coalesce(allocated_units,0)+1",
    "ext_engagement_channel_history": "store_eligibility=CASE WHEN store_eligibility IS NULL THEN 'ready' ELSE NULL END",
    "ext_customer_profile_history": "parent_capacity=coalesce(parent_capacity,0)+1, parent_limit=coalesce(parent_limit,0)+2",
    "ext_account_profile": "offer_type=CASE WHEN offer_type='Member' THEN 'Guest' ELSE 'Member' END",
}


def percentage(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("percentage must be a number") from exc
    if not number.is_finite() or number < 0 or number > 100:
        raise ValueError("percentage must be finite and between 0 and 100")
    return number


def bucket_boundary(value):
    return int((value * SCORE_MODULUS / 100).to_integral_value(rounding=ROUND_HALF_UP))


def bucket_width(value):
    return bucket_boundary(percentage(value))


def score(seed, batch):
    return f"(CAST('0x' || substr(md5({quote(str(seed) + ':' + str(batch))} || ':' || _source_row_id),1,8) AS UBIGINT) % {SCORE_MODULUS})"


def sources():
    return json.loads((HERE / "source-schema.json").read_text())


def arrival_key(table, seed):
    """Total arrival order: event date, then a seeded hash, then the physical ID."""
    return (f"coalesce(strftime({EVENT_DATES[table]}, '%Y%m%d'), '00000000') || "
            f"lpad({score(seed, 'arrival')}::VARCHAR, 7, '0') || _source_row_id")


def arrival_bounds(connection, relation, table, seed, shares):
    """Return the arrival keys ending each cumulative share of ``relation``.

    ``shares`` are increasing Decimals in [0, 1]. A bound is None when nothing is
    selected and True when everything is. Only the boundary days are sorted.
    """
    day = f"coalesce(strftime({EVENT_DATES[table]}, '%Y%m%d'), '00000000')"
    days = connection.execute(f"SELECT {day} AS d, count(*) FROM {relation} GROUP BY d ORDER BY d").fetchall()
    total = sum(count for _, count in days)
    bounds = []
    for share in shares:
        position = int((total * share).to_integral_value(rounding=ROUND_HALF_UP))
        if position <= 0:
            bounds.append(None)
            continue
        if position >= total:
            bounds.append(True)
            continue
        seen = 0
        for value, count in days:
            if seen + count >= position:
                break
            seen += count
        bounds.append(connection.execute(
            f"SELECT k FROM (SELECT {arrival_key(table, seed)} AS k FROM {relation} WHERE {day} = ?) "
            f"ORDER BY k LIMIT 1 OFFSET ?", [value, position - seen - 1]).fetchone()[0])
    return bounds


def arrived_by(table, seed, bound):
    if bound is None:
        return "FALSE"
    if bound is True:
        return "TRUE"
    return f"{arrival_key(table, seed)} <= {quote(bound)}"


def successor_sql(working, columns, identity_prefix, effective, has_ingestion_time):
    """Successor versions of the rows in ``scd_changes``, with rotated attributes."""
    joins, replaced = [], []
    for index, column in enumerate(columns):
        name = '"' + column.replace('"', '""') + '"'
        joins.append(f"""LEFT JOIN (SELECT v, row_number() OVER (ORDER BY v) - 1 AS i, count(*) OVER () AS n
                FROM (SELECT DISTINCT {name} AS v FROM {working} WHERE is_current AND {name} IS NOT NULL)) d{index}
              ON d{index}.v = s.{name}
            LEFT JOIN (SELECT v, row_number() OVER (ORDER BY v) - 1 AS i
                FROM (SELECT DISTINCT {name} AS v FROM {working} WHERE is_current AND {name} IS NOT NULL)) e{index}
              ON e{index}.i = (d{index}.i + 1) % d{index}.n""")
        replaced.append(f"coalesce(e{index}.v, s.{name}) AS {name}")
    replaced += ["TRUE AS is_current", f"{effective} AS effective_start"]
    if has_ingestion_time:
        replaced.append(f"{effective} AS ingestion_time")
    return (f"SELECT md5({quote(identity_prefix)} || ':' || s._source_row_id) AS _source_row_id, "
            f"s.* EXCLUDE (_source_row_id) REPLACE ({', '.join(replaced)}) "
            f"FROM scd_changes s {' '.join(joins)}")


def complete_initial(mode, initial_pct, steps):
    """True when the initial load is the whole generated source population."""
    if mode == "days" or bucket_width(initial_pct) != SCORE_MODULUS:
        return False
    return not (mode in ARRIVAL_MODES and any(percentage(step["insert_pct"]) for step in steps))


def default_percentages(mode):
    return {"insert_pct": "1" if mode in ("insertion", "repeated_insertions", "mixed") else "0",
            "update_pct": "1" if mode in ("updates", "mixed") else "0",
            "delete_pct": "1" if mode in ("deletes", "mixed") else "0"}


def cohort_predicate(table, cohort):
    if cohort == "all":
        return "TRUE"
    if cohort not in ("hot", "cold"):
        raise ValueError("mutation cohort must be all, hot or cold")
    if table == "ext_purchase_usage_events":
        key, lookup = "registry_key", "SELECT engagement_registry_key FROM xt_engagements"
    elif table == "ext_engagement_status_events":
        key, lookup = "engagement_registry_key", "SELECT engagement_registry_key FROM xt_engagements"
    elif table == "ext_engagement_channel_history":
        key, lookup = "assessment_key", "SELECT md5('assessment:' || engagement_path) FROM xt_engagements"
    elif table in ("ext_purchase_receipt_events", "ext_engagement_observation_events", "ext_engagement_capacity_history",
                   "ext_engagement_activity_history", "ext_engagement_product_history"):
        key, lookup = "engagement_path", "SELECT engagement_path FROM xt_engagements"
    elif table == "ext_customer_status_events":
        key, lookup = "customer_registry_key", "SELECT md5(customer_path) FROM xt_customers"
    elif table in ("ext_customer_profile_history", "ext_customer_preference_history"):
        key, lookup = "customer_path", "SELECT customer_path FROM xt_customers"
    elif table == "ext_account_profile":
        key, lookup = "account_id", "SELECT account_id FROM xt_accounts"
    else:
        raise ValueError(f"no mutation cohort mapping for {table}")
    return f"{key} IN ({lookup} WHERE household_cohort={quote(cohort)})"


def file_checksum(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def export_rows(connection, sql, path, root):
    connection.execute(f"COPY ({sql}) TO {quote(path)} (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 1)")
    rows = connection.execute(f"SELECT count(*) FROM read_parquet({quote(path)})").fetchone()[0]
    return {"path": str(path.relative_to(root)), "rows": rows,
            "sha256": file_checksum(path)}


def plan(connection, directory, *, mode="insertion", initial_pct="100", steps=None,
         days=3, seed=17, mutation_cohort="all", mutate_source=True, expected_initial_rows=None):
    if mode not in MODES:
        raise ValueError("unknown mutation mode")
    if not mutate_source and mode not in ("insertion", "repeated_insertions"):
        raise ValueError("read-only planning requires an insert-only mode")
    if type(days) is not int or days < 1:
        raise ValueError("days must be a positive integer")
    if type(seed) is not int:
        raise ValueError("mutation seed must be an integer")
    if mutation_cohort not in ("all", "hot", "cold"):
        raise ValueError("mutation cohort must be all, hot or cold")
    initial_width = bucket_width(initial_pct)
    default = default_percentages(mode)
    steps = [dict(default) for _ in range(days if mode == "days" else 2)] if steps is None else steps
    arrival = mode in ARRIVAL_MODES and any(percentage(step.get("insert_pct", 0)) for step in steps)
    reuse_initial_pool = mode != "days" and not arrival and initial_width == SCORE_MODULUS
    if expected_initial_rows is not None and (not reuse_initial_pool or set(expected_initial_rows) != set(sources())):
        raise ValueError("deferred identity validation requires a complete initial snapshot")
    if mode == "days" and len(steps) != days:
        raise ValueError("days mode requires one step per day")
    for step in steps:
        if set(step) - set(default):
            raise ValueError("unknown batch percentage field")
        if any(key not in step for key in default):
            raise ValueError("each batch must specify insert, update and delete percentages")
        insert, update, delete = [percentage(step[key]) for key in default]
        if update + delete > 100:
            raise ValueError("update and delete percentages must sum to at most 100")
        if mode in ("insertion", "repeated_insertions") and (update or delete):
            raise ValueError("insert modes cannot update or delete; use mixed")
        if mode == "updates" and (insert or delete):
            raise ValueError("updates mode cannot insert or delete; use mixed")
        if mode == "deletes" and (insert or update):
            raise ValueError("deletes mode cannot insert or update; use mixed")
        if mode == "days" and insert:
            raise ValueError("daily arrival sizes follow event dates; insert percentage must be zero")
    directory = Path(directory)
    if directory.exists():
        raise ValueError("plan output must be a new directory")
    configuration = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
    report = date.fromisoformat(configuration["report_date"])
    start = report - timedelta(days=days - 1)
    settings = {"mode": mode, "initial_pct": str(initial_pct), "steps": steps, "days": days,
                "seed": seed, "mutation_cohort": mutation_cohort, "clock": "fixed_report_date",
                "insert_semantics": ("next_event_time_slice_with_original_physical_ids" if arrival
                                     else "withheld_daily_arrivals" if mode == "days"
                                     else "source_pool_copies_with_fresh_physical_ids"),
                "physical_insert_identity": ("original_source_row_id" if arrival or mode == "days" else
                                             "md5(insert:source_dataset_id:mutation_seed:batch:original_source_row_id)"),
                "repeat_selection": "same_source_selection_each_round" if mode == "repeated_insertions" else "seeded_per_batch"}
    if arrival:
        # Insert percentages are relative to the same unit as the initial load:
        # 100/1/1 loads the earliest 100/102 of each event feed, then two slices.
        settings["arrival_order"] = "event_date_then_seeded_hash"
        settings["arrival_shares"] = "cumulative (initial_pct + inserted_pct) / (initial_pct + all inserted_pct)"
        settings["version_arrivals"] = {"tables": {t: list(c) for t, c in SCD_ARRIVALS.items()},
                                        "share": "insert_pct of current versions per batch",
                                        "effective_start": "report_date + (batch - 1) hours"}
    if mode == "updates":
        settings["update_selection"] = "consecutive_seeded_buckets"
    identity = {"mutation_version": 2, "source_configuration": configuration, "settings": settings,
                "update_assignments": UPDATES, "event_date_expressions": EVENT_DATES}
    manifest = {**identity, "workload": "extended-tpcds",
                "plan_id": hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:16],
                "schemas": {name: {"_source_row_id": "VARCHAR", **columns} for name, columns in sources().items()},
                "initial": {}, "batches": []}
    directory.mkdir(parents=True)
    (directory / "initial").mkdir()
    # A frozen source pool gives repetitions a fixed denominator and lets days
    # replay withheld arrivals instead of inventing a moving reporting clock.
    # A full initial selection needs only the score's NULL behavior, not hashing.
    initial_filter = ("_source_row_id IS NOT NULL" if initial_width == SCORE_MODULUS
                      else f"{score(seed, 1)} < {initial_width}")
    bounds = {}
    if arrival:
        cumulative = [Decimal(percentage(initial_pct))]
        for step in steps:
            cumulative.append(cumulative[-1] + percentage(step["insert_pct"]))
        shares = [value / cumulative[-1] for value in cumulative]
    for table in EVENT_DATES:
        if not reuse_initial_pool:
            kind = "TABLE" if mutate_source else "VIEW"
            connection.execute(f"CREATE TEMP {kind} pool_{table} AS SELECT * FROM {table}")
        predicate = initial_filter
        if arrival:
            # Only the mutation cohort's events arrive later; other households
            # keep their whole history in the initial load.
            cohort = cohort_predicate(table, mutation_cohort)
            connection.execute(f"CREATE OR REPLACE TEMP VIEW arrivals_{table} AS SELECT * FROM pool_{table} WHERE {cohort}")
            bounds[table] = arrival_bounds(connection, f"arrivals_{table}", table, seed, shares)
            predicate = f"NOT coalesce(({cohort}),FALSE) OR {arrived_by(table, seed, bounds[table][0])}"
        if mode == "days":
            predicate += f" AND {EVENT_DATES[table]} < DATE {quote(start)}"
        if mutate_source:
            connection.execute(f"DELETE FROM {table} WHERE NOT coalesce(({predicate}),FALSE)")
    for table in sources():
        sql = f"SELECT * FROM {table}"
        if not mutate_source and table in EVENT_DATES:
            initial = (f"NOT coalesce(({cohort_predicate(table, mutation_cohort)}),FALSE) OR "
                       f"{arrived_by(table, seed, bounds[table][0])}") if arrival else initial_filter
            sql += f" WHERE {initial}"
        manifest["initial"][table] = export_rows(connection, sql, directory / "initial" / f"{table}.parquet", directory)
        if expected_initial_rows is not None:
            path = directory / manifest["initial"][table]["path"]
            total, unique = key_counts(connection, f"SELECT _source_row_id::UUID AS key FROM read_parquet({quote(path)})")
            if total != unique:
                raise ValueError(f"duplicate physical identities in {table}")
            if total != expected_initial_rows[table]:
                raise ValueError(f"incomplete initial snapshot for {table}")
    # Full initial images are the immutable source pool, even when later updates
    # mutate working tables. Partial snapshots/daily arrivals keep the full pool.
    if reuse_initial_pool:
        for table in EVENT_DATES:
            path = directory / manifest["initial"][table]["path"]
            connection.execute(f"CREATE TEMP VIEW pool_{table} AS SELECT * FROM read_parquet({quote(path)})")
    row_counts = {table: image["rows"] for table, image in manifest["initial"].items()}
    # Read-only planning binds sources as views; version arrivals need small
    # mutable copies of the four attribute histories.
    working = {table: table if mutate_source else f"scd_{table}" for table in SCD_ARRIVALS}
    if arrival and not mutate_source:
        for table in SCD_ARRIVALS:
            connection.execute(f"CREATE TEMP TABLE scd_{table} AS SELECT * FROM {table}")
    update_total = Decimal(0)
    for number, step in enumerate(steps, 2):
        batch_path = directory / f"batch{number}"
        batch_path.mkdir()
        summary = {"number": number, "percentages": step, "arrival_date": str(start + timedelta(days=number-2)) if mode == "days" else None,
                   "operations": []}
        update_width = bucket_width(step["update_pct"])
        update_score = score(seed, number)
        if mode == "updates":
            # Cut one seeded cycle at cumulative percentage boundaries.
            # Equal cumulative percentages select the same logical updates,
            # even when split at different batch boundaries or across a wrap.
            start_bucket = bucket_boundary(update_total)
            update_total += percentage(step["update_pct"])
            update_width = bucket_boundary(update_total) - start_bucket
            offset = start_bucket % SCORE_MODULUS
            update_score = f"(({score(seed, 2)} + {SCORE_MODULUS - offset}) % {SCORE_MODULUS})"
        delete_width = min(bucket_width(step["delete_pct"]), SCORE_MODULUS - update_width)
        for table, assignments in UPDATES.items():
            predicate = cohort_predicate(table, mutation_cohort)
            if table not in EVENT_DATES:
                predicate += " AND is_current"
            for operation, lower, upper in [("update", 0, update_width), ("delete", update_width, update_width + delete_width)]:
                if lower == upper:
                    continue
                # Plan both disjoint buckets against existing physical keys.
                selected = f"({predicate}) AND {update_score} >= {lower} AND {update_score} < {upper}"
                connection.execute(f"CREATE OR REPLACE TEMP TABLE changes AS SELECT * FROM {table} WHERE {selected}")
                before = export_rows(connection, "SELECT * FROM changes", batch_path / f"{table}.{operation}.before.parquet", directory)
                if operation == "delete":
                    connection.execute(f"DELETE FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM changes)")
                    after = None
                else:
                    connection.execute(f"UPDATE {table} SET {assignments} WHERE _source_row_id IN (SELECT _source_row_id FROM changes)")
                    after = export_rows(connection, f"SELECT * FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM changes)", batch_path / f"{table}.{operation}.after.parquet", directory)
                summary["operations"].append({"table": table, "kind": operation, "before": before, "after": after})
        insert_width = bucket_width(step["insert_pct"])
        successors = []
        if arrival and insert_width:
            effective = f"(TIMESTAMP {quote(configuration['report_date'])} + INTERVAL {number - 1} HOUR)"
            for table, columns in SCD_ARRIVALS.items():
                source = working[table]
                connection.execute(f"""CREATE OR REPLACE TEMP TABLE scd_changes AS SELECT * FROM {source}
                    WHERE is_current AND ({cohort_predicate(table, mutation_cohort)})
                      AND {score(seed, f'version:{number}')} < {insert_width}""")
                prefix = f"version:{configuration['dataset_id']}:{seed}:{number}"
                connection.execute("CREATE OR REPLACE TEMP TABLE scd_successors AS " +
                                   successor_sql(source, columns, prefix, effective, "ingestion_time" in sources()[table]))
                before = export_rows(connection, "SELECT * FROM scd_changes", batch_path / f"{table}.version.before.parquet", directory)
                connection.execute(f"UPDATE {source} SET {SCD_RETIREMENT} WHERE _source_row_id IN (SELECT _source_row_id FROM scd_changes)")
                after = export_rows(connection, f"SELECT * FROM {source} WHERE _source_row_id IN (SELECT _source_row_id FROM scd_changes)",
                                    batch_path / f"{table}.version.after.parquet", directory)
                summary["operations"].append({"table": table, "kind": "update", "before": before, "after": after,
                                              "assignment": SCD_RETIREMENT})
                image = export_rows(connection, "SELECT * FROM scd_successors", batch_path / f"{table}.version.insert.parquet", directory)
                connection.execute(f"INSERT INTO {source} SELECT * FROM scd_successors")
                row_counts[table] += image["rows"]
                successors.append({"table": table, "kind": "insert", "before": None, "after": image})
            connection.execute("DROP TABLE scd_changes")
            connection.execute("DROP TABLE scd_successors")
        summary["operations"].extend(successors)
        for table, day in EVENT_DATES.items():
            if mode == "days":
                selected = f"{day}=DATE {quote(summary['arrival_date'])}"
                # Original physical IDs were withheld; no synthetic copies.
                sql = f"SELECT * FROM pool_{table} WHERE {selected}"
            elif arrival:
                earlier, latest = bounds[table][number - 2], bounds[table][number - 1]
                if earlier == latest:
                    continue
                # Original physical IDs were withheld; no synthetic copies.
                sql = (f"SELECT * FROM arrivals_{table} WHERE ({arrived_by(table, seed, latest)}) "
                       f"AND NOT ({arrived_by(table, seed, earlier)})")
            elif insert_width:
                selection_batch = 2 if mode == "repeated_insertions" else number
                selected = f"{score(seed, selection_batch)} < {insert_width}"
                # IDs depend on this arrival, not on future schedule length.
                identity_prefix = f"insert:{configuration['dataset_id']}:{seed}:{number}"
                sql = f"SELECT md5({quote(identity_prefix)} || ':' || _source_row_id) AS _source_row_id, * EXCLUDE(_source_row_id) FROM pool_{table} WHERE {selected}"
            else:
                continue
            # Restrict both synthetic copies and original daily arrivals by the
            # mutation binding; query bindings are independent of this setting.
            sql += " AND " + cohort_predicate(table, mutation_cohort)
            if mutate_source:
                connection.execute("CREATE OR REPLACE TEMP TABLE changes AS " + sql)
                sql = "SELECT * FROM changes"
            after = export_rows(connection, sql, batch_path / f"{table}.insert.after.parquet", directory)
            if mutate_source:
                connection.execute(f"INSERT INTO {table} SELECT * FROM changes")
            row_counts[table] += after["rows"]
            summary["operations"].append({"table": table, "kind": "insert", "before": None, "after": after})
        summary["source_rows"] = ({table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in sources()}
                                  if mutate_source else dict(row_counts))
        manifest["batches"].append(summary)
    if arrival and not mutate_source:
        for table in SCD_ARRIVALS:
            connection.execute(f"DROP TABLE scd_{table}")
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def load_initial(connection, manifest, directory):
    if set(manifest["initial"]) != set(sources()):
        raise ValueError("initial snapshot must contain all extension sources")
    connection.execute("BEGIN")
    try:
        for table, image in manifest["initial"].items():
            path = Path(directory) / image["path"]
            if file_checksum(path) != image["sha256"]:
                raise ValueError(f"initial image checksum mismatch: {path.name}")
            connection.execute(f"CREATE TABLE {table} AS SELECT * FROM read_parquet({quote(path)})")
        connection.execute("CREATE TABLE xt_run(configuration JSON)")
        connection.execute("INSERT INTO xt_run VALUES (?)", [json.dumps(manifest["source_configuration"])])
        connection.execute("CREATE TABLE xt_applied_batch(number INTEGER, plan_id VARCHAR)")
        connection.execute("INSERT INTO xt_applied_batch VALUES (1, ?)", [manifest["plan_id"]])
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise


def apply_batch(connection, manifest, directory, batch):
    """Apply explicit row images atomically; reject replay or out-of-order batches."""
    current, plan_id = connection.execute("SELECT number,plan_id FROM xt_applied_batch").fetchone()
    if manifest["plan_id"] != plan_id:
        raise ValueError("mutation plan does not match the loaded initial snapshot")
    if batch["number"] != current + 1:
        raise ValueError("batches must be applied once, in order")
    connection.execute("BEGIN")
    try:
        for operation in batch["operations"]:
            table = operation["table"]
            if table not in sources():
                raise ValueError("unknown source in mutation batch")
            for kind in ("before", "after"):
                image = operation[kind]
                if image is not None:
                    path = Path(directory) / image["path"]
                    if file_checksum(path) != image["sha256"]:
                        raise ValueError(f"mutation image checksum mismatch: {path.name}")
            if operation["before"] is not None:
                before_path = Path(directory) / operation["before"]["path"]
                # Compare complete before-images, not just keys. Missing rows,
                # duplicate IDs and payload drift must fail before state changes.
                connection.execute(f"CREATE OR REPLACE TEMP TABLE expected_before AS SELECT * FROM read_parquet({quote(before_path)})")
                mismatch = connection.execute(f"SELECT count(*) FROM ((SELECT * FROM expected_before EXCEPT ALL SELECT * FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM expected_before)) UNION ALL (SELECT * FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM expected_before) EXCEPT ALL SELECT * FROM expected_before))").fetchone()[0]
                if mismatch:
                    raise ValueError(f"before-image mismatch in {table}")
                if operation["kind"] == "delete":
                    connection.execute(f"DELETE FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM expected_before)")
            if operation["after"] is not None:
                after_path = Path(directory) / operation["after"]["path"]
                if operation["kind"] == "update":
                    assignments = ", ".join(f"{column}=a.{column}" for column in sources()[table])
                    connection.execute(f"UPDATE {table} SET {assignments} FROM read_parquet({quote(after_path)}) a WHERE {table}._source_row_id=a._source_row_id")
                else:
                    connection.execute(f"INSERT INTO {table} SELECT * FROM read_parquet({quote(after_path)})")
                duplicate = connection.execute(f"SELECT count(*)-count(DISTINCT _source_row_id) FROM {table}").fetchone()[0]
                if duplicate:
                    raise ValueError(f"duplicate physical source keys in {table}")
        connection.execute("UPDATE xt_applied_batch SET number=?", [batch["number"]])
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True, help="generated extension database, read-only")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=MODES, default="insertion")
    parser.add_argument("--batches", type=int, default=3, help="including initial construction; days mode uses --days")
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--initial-pct", default="100")
    parser.add_argument("--insert-pct")
    parser.add_argument("--update-pct")
    parser.add_argument("--delete-pct")
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--mutation-cohort", choices=["all", "hot", "cold"], default="all")
    parser.add_argument("--experiment", type=Path, help="one ivm-bench experiment object with batch_N percentages")
    args = parser.parse_args()
    if not args.database.is_file() or args.batches < 1:
        parser.error("input database must exist and batches must be positive")
    defaults = default_percentages(args.mode)
    step = {key: getattr(args, key) if getattr(args, key) is not None else value for key, value in defaults.items()}
    steps = [dict(step) for _ in range(args.days if args.mode == "days" else args.batches - 1)]
    initial_pct = args.initial_pct
    if args.experiment:
        experiment = json.loads(args.experiment.read_text())
        if "experiments" in experiment:
            if len(experiment["experiments"]) != 1:
                parser.error("choose one experiment per mutation plan")
            experiment = experiment["experiments"][0]
        initial_pct = experiment.get("batch_1_pct", experiment.get("batch_1_insert_pct", initial_pct))
        for number, batch in enumerate(steps, 2):
            for key in defaults:
                canonical = f"batch_{number}_pct" if key == "insert_pct" else f"batch_{number}_{key}"
                batch[key] = experiment.get(canonical, experiment.get(f"batch_{number}_{key}", batch[key]))
    with duckdb.connect() as connection:
        connection.execute("ATTACH " + quote(args.database.resolve()) + " AS raw (READ_ONLY)")
        for table in [*sources(), "xt_run", "xt_engagements", "xt_customers", "xt_accounts"]:
            connection.execute(f"CREATE TABLE {table} AS SELECT * FROM raw.main.{table}")
        if args.experiment and "scale_factor" in experiment:
            config = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
            if config.get("base_scale_factor") is not None and float(experiment["scale_factor"]) != config["base_scale_factor"]:
                parser.error("experiment scale factor differs from the generated input")
        manifest = plan(connection, args.output_dir, mode=args.mode, initial_pct=initial_pct,
                        steps=steps, days=args.days, seed=args.seed, mutation_cohort=args.mutation_cohort)
    print(json.dumps({"plan_id": manifest["plan_id"], "mode": args.mode, "batches": len(manifest["batches"]) + 1,
                      "manifest": str(args.output_dir / "manifest.json")}, indent=2))


if __name__ == "__main__":
    main()
