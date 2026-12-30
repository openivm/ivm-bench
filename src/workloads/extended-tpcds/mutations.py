"""Plan deterministic source mutations and export typed before/after row images.

Updates/deletes affect existing source rows before inserts, matching ivm-bench.
The source pool and selection work are outside measured engine execution.
"""

import argparse
import hashlib
import json
import re
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

import duckdb

if __package__:
    from .generate import HERE, quote, key_counts, targets
else:
    from generate import HERE, quote, key_counts, targets

SCORE_MODULUS = 1_000_000
# A non-default change target replaces the maintenance batch with one new
# version of one account in this table (see change_probe).
PROBE_TABLE = "ext_account_profile"
MODES = ("insertion", "updates", "deletes", "repeated_insertions", "mixed")
# Inserts in these modes are the next arrival-time slice of the generated
# timeline: the planner withholds later arrivals and replays them in order.
ARRIVAL_MODES = ("insertion", "mixed")
# Insert size of a batch that takes one daily refresh, instead of a percentage.
DAILY = "daily"
# Delete size of a monthly expiration: the oldest month, once per 30 refreshes, the last one included.
MONTHLY = "monthly"
# Independently arriving event feeds. Repeated insertions copy these rows and
# give them new physical IDs.
EVENT_TABLES = ("ext_purchase_usage_events", "ext_engagement_status_events", "ext_customer_status_events",
                "ext_purchase_receipt_events", "ext_engagement_observation_events")
# Event feeds are partitioned by month (YYYYMM). Deletes are retention: each
# batch drops the oldest whole months of every event feed. Histories, the
# registry and static sources are never retained away.
RETENTION_COLUMN = "event_month"
# When each generated row becomes visible to the source system. Every other
# source (calendar, price catalog, account household) is static.
ARRIVALS = {
    "ext_purchase_usage_events": "load_time",
    "ext_engagement_status_events": "load_time",
    "ext_customer_status_events": "load_time",
    "ext_purchase_receipt_events": "load_time",
    "ext_engagement_observation_events": "load_time",
    "ext_entity_registry": "load_time",
    "ext_account_profile": "load_time",
    "ext_customer_policy_history": "load_time",
    "ext_engagement_service_history": "load_time",
    "ext_engagement_activity_history": "load_time",
    "ext_engagement_capacity_history": "load_time",
    "ext_engagement_channel_history": "load_time",
    "ext_engagement_product_history": "load_time",
    "ext_customer_profile_history": "load_time",
    "ext_customer_preference_history": "load_time",
    "ext_report_date": "load_time",
}
# Attribute histories are append-only: a new version is inserted current and
# its predecessor is left unchanged. Staging keeps the latest current version
# of each key in arrival order (VERSION_ORDER), as dbt-insights derives SCD state.
VERSION_KEYS = {
    "ext_account_profile": "account_id",
    "ext_customer_policy_history": "coalesce(customer_path, _source_row_id)",
    "ext_engagement_service_history": "engagement_path",
    "ext_engagement_activity_history": "engagement_path",
    "ext_engagement_capacity_history": "engagement_path",
    "ext_engagement_channel_history": "assessment_key",
    "ext_engagement_product_history": "engagement_path",
    "ext_customer_profile_history": "customer_path",
    "ext_customer_preference_history": "customer_path",
}
VERSION_ORDER = "effective_start DESC, _source_row_id DESC"
# Generator tables the planner reads besides the sources.
COHORT_TABLES = ("xt_run", "xt_engagements", "xt_customers", "xt_accounts")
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


def inserts(size):
    """Whether a batch of this insert size (a percentage or ``daily``) inserts anything."""
    return size == DAILY or percentage(size) > 0


def deletes(size):
    """Delete size as a percentage; a monthly expiration has no percentage target."""
    return Decimal(0) if size == MONTHLY else percentage(size)


def bucket_boundary(value):
    return int((value * SCORE_MODULUS / 100).to_integral_value(rounding=ROUND_HALF_UP))


def bucket_width(value):
    return bucket_boundary(percentage(value))


def score(seed, batch):
    return f"(CAST('0x' || substr(md5({quote(str(seed) + ':' + str(batch))} || ':' || _source_row_id),1,8) AS UBIGINT) % {SCORE_MODULUS})"


def sources():
    return json.loads((HERE / "source-schema.json").read_text())


def timestamp(value):
    return f"TIMESTAMP {quote(value.isoformat(sep=' '))}"


def arrived(expression, bound):
    """Rows visible by ``bound``: None is before everything, True after everything.

    A NULL arrival marks rows that are always part of the initial snapshot."""
    if bound is None:
        return f"(({expression}) IS NULL)"
    if bound is True:
        return "TRUE"
    return f"(({expression}) IS NULL OR ({expression}) <= {timestamp(bound)})"


def current_at(retired, bound):
    """A version is current at ``bound`` until its successor has arrived."""
    if bound is None:
        return "TRUE"
    if bound is True:
        return f"(({retired}) IS NULL)"
    return f"(({retired}) IS NULL OR ({retired}) > {timestamp(bound)})"


def event_window(configuration):
    """Benchmark-region, in-window event rows define the arrival quantiles."""
    first = configuration["window_start"][:7].replace("-", "")
    last = configuration["report_date"][:7].replace("-", "")
    region = quote(configuration["benchmark_region"])
    return {table: (f"{'region' if table in ('ext_purchase_receipt_events', 'ext_engagement_observation_events') else 'region_partition'} = {region} "
                    f"AND event_month BETWEEN {quote(first)} AND {quote(last)}") for table in EVENT_TABLES}


def arrival_cutoffs(connection, relations, configuration, shares):
    """Common time cutoffs: the cumulative-share quantiles of in-window event arrival."""
    window = event_window(configuration)
    union = " UNION ALL ".join(f"SELECT {ARRIVALS[table]} AS arrival FROM {relations[table]} WHERE {window[table]}"
                               for table in EVENT_TABLES)
    inner = [share for share in shares if 0 < share < 1]
    values = []
    if inner:
        values = connection.execute(f"SELECT quantile_disc(arrival, {[float(share) for share in inner]}) FROM ({union}) WHERE arrival IS NOT NULL").fetchone()[0] or []
    quantiles = dict(zip(inner, values))
    return [None if share <= 0 else True if share >= 1 else quantiles.get(share) for share in shares]


def retention_cutoff(connection, delete_pct, dropped):
    """Last month a retention delete drops, or None when nothing is left.

    Months are taken oldest first, at least one beyond ``dropped`` (the previous
    cutoff), and the count is the one whose cumulative rows over all event
    feeds come closest to ``delete_pct`` of the current event rows; ties keep
    fewer months."""
    union = " UNION ALL ".join(f"SELECT {RETENTION_COLUMN} AS month FROM {table}" for table in EVENT_TABLES)
    months = connection.execute(f"SELECT month, count(*) FROM ({union}) WHERE month IS NOT NULL GROUP BY month ORDER BY month").fetchall()
    target = deletes(delete_pct) * sum(rows for _, rows in months) / 100
    cutoff, error, cumulative = None, None, 0
    for month, rows in months:
        cumulative += rows
        if dropped is not None and month <= dropped:
            continue
        if error is not None and abs(cumulative - target) >= error:
            break
        cutoff, error = month, abs(cumulative - target)
    return cutoff


def complete_initial(mode, initial_pct, steps):
    """True when the initial load is the whole generated source population."""
    if bucket_width(initial_pct) != SCORE_MODULUS:
        return False
    return not (mode in ARRIVAL_MODES and any(inserts(step["insert_pct"]) for step in steps))


def default_percentages(mode):
    """One daily refresh at production rates (profiles.json, refresh_rates)."""
    rates = targets()["refresh_rates"]
    return {"insert_pct": DAILY if mode in ARRIVAL_MODES else "1" if mode == "repeated_insertions" else "0",
            "update_pct": rates["update_pct"] if mode in ("updates", "mixed") else "0",
            "delete_pct": rates["delete_pct"] if mode in ("deletes", "mixed") else "0"}


def cohort_predicate(table, cohort):
    if cohort == "all" or table == "ext_report_date":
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
                   "ext_engagement_activity_history", "ext_engagement_product_history", "ext_engagement_service_history"):
        key, lookup = "engagement_path", "SELECT engagement_path FROM xt_engagements"
    elif table == "ext_customer_status_events":
        key, lookup = "customer_registry_key", "SELECT md5(customer_path) FROM xt_customers"
    elif table in ("ext_customer_profile_history", "ext_customer_preference_history", "ext_customer_policy_history"):
        key, lookup = "customer_path", "SELECT customer_path FROM xt_customers"
    elif table in ("ext_account_profile", "ext_entity_registry"):
        key, lookup = "account_id", "SELECT account_id FROM xt_accounts"
    else:
        raise ValueError(f"no mutation cohort mapping for {table}")
    return f"{key} IN ({lookup} WHERE household_cohort={quote(cohort)})"


def change_target_percentile(target):
    """Validate a change target; return its fanout percentile, or None.

    ``default`` keeps the schedule's batches. ``hot``, ``cold`` and ``pNN``
    (0 < NN <= 100) replace the single maintenance batch with one new
    ext_account_profile version of the selected account."""
    if target in ("default", "hot", "cold"):
        return None
    match = re.fullmatch(r"p(\d+(?:\.\d+)?)", str(target))
    if not match or not 0 < float(match.group(1)) <= 100:
        raise ValueError("change target must be default, hot, cold or pNN with 0 < NN <= 100")
    return float(match.group(1))


def initial_snapshot_id(connection, directory, manifest):
    """Order-independent digest of the initial images' contents."""
    digest = hashlib.sha256()
    for table in sorted(manifest["initial"]):
        path = Path(directory) / manifest["initial"][table]["path"]
        rows, content = connection.execute(f"SELECT count(*), bit_xor(md5_number(to_json(t)))::VARCHAR FROM read_parquet({quote(path)}) t").fetchone()
        digest.update(f"{table}:{rows}:{content};".encode())
    return digest.hexdigest()[:16]


def change_probe(connection, directory, manifest, configuration, target, seed):
    """Choose the probed account and return (manifest record, row SQL).

    Fanout is the number of benchmark-region customers the entity registry
    (latest version per registry key) assigns to an account. Every target
    applies the same usage_type transition at the same time: from the usage
    category of the largest-fanout account (among categories with at least two
    accounts, so no category disappears) to the most common other category.
    Only accounts in the source category with nonzero fanout are eligible;
    ties break by account_id."""
    image = lambda table: f"read_parquet({quote(Path(directory) / manifest['initial'][table]['path'])})"
    region = quote(configuration["benchmark_region"])
    connection.execute(f"""CREATE OR REPLACE TEMP TABLE probe_registry AS
        SELECT account_id, registry_key, lower(trim(entity_type)) AS entity_type, lower(trim(entity_path)) AS entity_path
        FROM (SELECT *, row_number() OVER (PARTITION BY registry_key ORDER BY effective_start DESC, _source_row_id DESC) AS rn
              FROM {image('ext_entity_registry')} WHERE region_partition = {region}) WHERE rn = 1""")
    connection.execute(f"""CREATE OR REPLACE TEMP TABLE probe_accounts AS
        WITH latest AS (SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY account_id ORDER BY {VERSION_ORDER}) AS rn
                                       FROM {image(PROBE_TABLE)} WHERE is_current) WHERE rn = 1),
        fanout AS (SELECT account_id, count(DISTINCT entity_path) FILTER (WHERE entity_type = 'customers') AS customers,
                          count(DISTINCT entity_path) FILTER (WHERE entity_type = 'engagements') AS engagements
                   FROM probe_registry GROUP BY account_id)
        SELECT l.account_id, l._source_row_id, l.usage_type,
               coalesce(nullif(CASE WHEN l.usage_type IN ('Blank', 'None') THEN 'Unknown' ELSE l.usage_type END, ''), 'Unknown') AS category,
               coalesce(f.customers, 0) AS customers, coalesce(f.engagements, 0) AS engagements
        FROM latest l LEFT JOIN fanout f USING (account_id)""")
    hot = connection.execute("""SELECT category FROM probe_accounts WHERE customers > 0
        AND category IN (SELECT category FROM probe_accounts GROUP BY category HAVING count(*) >= 2)
        ORDER BY customers DESC, account_id LIMIT 1""").fetchone()
    if hot is None:
        raise ValueError("no account with customer fanout in a usage category shared by two accounts")
    source_category = hot[0]
    other = connection.execute("""SELECT category FROM probe_accounts WHERE category <> ?
        GROUP BY category ORDER BY count(*) DESC, category LIMIT 1""", [source_category]).fetchone()
    if other is None:
        raise ValueError("the change probe needs a second existing usage category")
    target_category = other[0]
    target_usage = connection.execute("""SELECT usage_type FROM probe_accounts WHERE category = ?
        GROUP BY usage_type ORDER BY usage_type IS NULL, count(*) DESC, usage_type LIMIT 1""", [target_category]).fetchone()[0]
    active = connection.execute("""SELECT count(*), min(customers), quantile_disc(customers, [0.5, 0.9, 0.99]), max(customers)
        FROM probe_accounts WHERE customers > 0""").fetchone()
    percentile = change_target_percentile(target)
    eligible = "FROM probe_accounts WHERE customers > 0 AND category = ?"
    if target == "hot":
        order, wanted = "customers DESC, account_id", None
    elif target == "cold":
        order, wanted = "customers, account_id", None
    else:
        wanted = connection.execute("SELECT quantile_disc(customers, ?) FROM probe_accounts WHERE customers > 0",
                                    [percentile / 100]).fetchone()[0]
        order = f"abs(customers - {int(wanted)}), account_id"
    account, row_id, usage, customers, engagements = connection.execute(
        f"SELECT account_id, _source_row_id, usage_type, customers, engagements {eligible} ORDER BY {order} LIMIT 1",
        [source_category]).fetchone()
    rank = connection.execute("SELECT 100.0 * count(*) FILTER (WHERE customers <= ?) / count(*) FROM probe_accounts WHERE customers > 0",
                              [customers]).fetchone()[0]
    keys = "SELECT registry_key FROM probe_registry WHERE account_id = " + quote(account)
    events = {name: connection.execute(f"SELECT count(*) FROM {image(table)} WHERE {column} IN ({keys})").fetchone()[0]
              for name, table, column in (("customer_status_events", "ext_customer_status_events", "customer_registry_key"),
                                          ("engagement_status_events", "ext_engagement_status_events", "engagement_registry_key"),
                                          ("purchase_usage_events", "ext_purchase_usage_events", "registry_key"))}
    probe_time = connection.execute(f"SELECT max(effective_start) + INTERVAL 1 SECOND FROM {image(PROBE_TABLE)}").fetchone()[0]
    new_id = hashlib.md5(f"change-probe:{configuration['dataset_id']}:{seed}:{account}".encode()).hexdigest()
    record = {"table": PROBE_TABLE, "rows": 1, "target": target, "percentile": percentile,
              "percentile_fanout": wanted, "account_id": account, "fanout_customers": customers,
              "fanout_engagements": engagements, "achieved_percentile_rank": round(rank, 6),
              "active_accounts": active[0], "fanout_distribution": {"min": active[1], "p50": active[2][0], "p90": active[2][1],
                                                                    "p99": active[2][2], "max": active[3]},
              "affected_source_events": events,
              "transition": {"column": "usage_type", "from_category": source_category, "from_value": usage,
                             "to_category": target_category, "to_value": target_usage},
              "effective_start": probe_time.isoformat(sep=" "), "source_row_id": new_id, "seed": seed,
              "initial_snapshot_id": initial_snapshot_id(connection, directory, manifest)}
    value = "NULL" if target_usage is None else quote(target_usage)
    stamp = f"TIMESTAMP {quote(probe_time.isoformat(sep=' '))}"
    sql = (f"SELECT {quote(new_id)} AS _source_row_id, * EXCLUDE (_source_row_id) REPLACE ({value} AS usage_type, "
           f"{stamp} AS effective_start, {stamp} AS ingestion_time, {stamp} AS load_time, TRUE AS is_current) "
           f"FROM {image(PROBE_TABLE)} WHERE _source_row_id = {quote(row_id)}")
    connection.execute("DROP TABLE probe_registry")
    connection.execute("DROP TABLE probe_accounts")
    return record, sql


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
         seed=17, mutation_cohort="all", mutate_source=True, expected_initial_rows=None,
         change_target="default"):
    if mode not in MODES:
        raise ValueError("unknown mutation mode")
    if not mutate_source and mode not in ("insertion", "repeated_insertions"):
        raise ValueError("read-only planning requires an insert-only mode")
    if type(seed) is not int:
        raise ValueError("mutation seed must be an integer")
    if mutation_cohort not in ("all", "hot", "cold"):
        raise ValueError("mutation cohort must be all, hot or cold")
    change_target_percentile(change_target)
    probe = change_target != "default"
    initial_width = bucket_width(initial_pct)
    default = default_percentages(mode)
    steps = [dict(default)] if steps is None else steps
    arrival = mode in ARRIVAL_MODES and any(inserts(step.get("insert_pct", 0)) for step in steps)
    daily = any(step.get("insert_pct") == DAILY for step in steps)
    reuse_initial_pool = not arrival and initial_width == SCORE_MODULUS
    if expected_initial_rows is not None and (not reuse_initial_pool or set(expected_initial_rows) != set(sources())):
        raise ValueError("deferred identity validation requires a complete initial snapshot")
    if probe and len(steps) != 1:
        raise ValueError("a change target probe needs exactly one maintenance batch")
    for step in steps:
        if set(step) - set(default):
            raise ValueError("unknown batch percentage field")
        if any(key not in step for key in default):
            raise ValueError("each batch must specify insert, update and delete percentages")
        insert = inserts(step["insert_pct"])
        update, delete = percentage(step["update_pct"]), deletes(step["delete_pct"]) or step["delete_pct"] == MONTHLY
        if update + delete > 100:
            raise ValueError("update and delete percentages must sum to at most 100")
        if mode in ("insertion", "repeated_insertions") and (update or delete):
            raise ValueError("insert modes cannot update or delete; use mixed")
        if mode == "updates" and (insert or delete):
            raise ValueError("updates mode cannot insert or delete; use mixed")
        if mode == "deletes" and (insert or update):
            raise ValueError("deletes mode cannot insert or update; use mixed")
    if daily and mode not in ARRIVAL_MODES:
        raise ValueError("daily batches need insertion or mixed mode")
    if daily and any(step["insert_pct"] != DAILY for step in steps):
        raise ValueError("batches must be all daily or all percentages")
    directory = Path(directory)
    if directory.exists():
        raise ValueError("plan output must be a new directory")
    configuration = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
    if arrival and not daily and configuration["arrivals"] == "bursty":
        raise ValueError("bursty arrivals need daily batches: a small percentage can fall between two loads")
    settings = {"mode": mode, "initial_pct": str(initial_pct), "steps": steps,
                "seed": seed, "mutation_cohort": mutation_cohort, "clock": "last_loaded_day",
                "insert_semantics": ("arrival_time_slices_with_original_physical_ids" if arrival
                                     else "source_pool_copies_with_fresh_physical_ids"),
                "physical_insert_identity": ("original_source_row_id" if arrival else
                                             "md5(insert:source_dataset_id:mutation_seed:batch:original_source_row_id)"),
                "repeat_selection": "same_source_selection_each_round" if mode == "repeated_insertions" else "seeded_per_batch"}
    if mode == "updates":
        settings["update_selection"] = "consecutive_seeded_buckets"
    if mode in ("updates", "mixed"):
        settings["update_basis"] = {"measured": targets()["refresh_rates"]["update_measured_on"], "other_tables": "stress"}
    # Updates change a key's latest current version; retention never deletes history.
    settings["history_mutations"] = {"update": "latest_current_version", "delete": "none"}
    settings["deletes"] = {"semantics": "retention", "tables": list(EVENT_TABLES), "column": RETENTION_COLUMN,
                           "unit": "whole oldest months; monthly expires one month per 30 refreshes, a percentage at least one month per batch",
                           "cohort": "all (partitions are not split by mutation cohort)"}
    # Engines with partitioned storage (Delta) partition these sources by month.
    settings["source_partitions"] = {table: [RETENTION_COLUMN] for table in EVENT_TABLES}
    if probe:
        # The schedule still defines the initial snapshot; only batch 2 differs.
        settings["change_target"] = change_target
        settings["change_probe"] = {"table": PROBE_TABLE, "rows": 1, "column": "usage_type",
                                    "fanout": "benchmark-region customers per account in the latest entity registry",
                                    "selection": "hot: max fanout; cold: min nonzero fanout; pNN: fanout nearest the NN-th percentile of active accounts; ties by account_id"}
    timeline = list(ARRIVALS) if arrival else []
    pools = {}
    for table in sources():
        if table in timeline or (table in EVENT_TABLES and not reuse_initial_pool):
            kind = "TABLE" if mutate_source else "VIEW"
            connection.execute(f"CREATE TEMP {kind} pool_{table} AS SELECT * FROM {table}")
            pools[table] = f"pool_{table}"
    bounds = []
    if arrival:
        if daily:
            # The benchmark places the daily refresh at midnight; the last one closes the report date.
            end = datetime.combine(date.fromisoformat(configuration["report_date"]), datetime.min.time()) + timedelta(days=1)
            # Loads have whole seconds, so a row loaded exactly at midnight belongs to the next refresh.
            bounds = [end - timedelta(days=left, seconds=1) for left in range(len(steps), 0, -1)] + [True]
            pattern = targets()["arrivals"]
            if configuration["arrivals"] == "bursty" and (len(steps) - 1) % pattern["early_load_every_days"] == pattern["early_load_offset_days"]:
                raise ValueError(f"with {len(steps)} bursty refreshes the first one's load lands in the initial snapshot; use one more or one fewer")
        else:
            cumulative = [Decimal(percentage(initial_pct))]
            for step in steps:
                cumulative.append(cumulative[-1] + percentage(step["insert_pct"]))
            bounds = arrival_cutoffs(connection, pools, configuration, [value / cumulative[-1] for value in cumulative])
        settings["arrival"] = {"cutoffs": [None if b is None else "end" if b is True else b.isoformat() for b in bounds],
                               "shares": "one daily refresh per batch" if daily else
                                         "cumulative (initial_pct + inserted_pct) / (initial_pct + all inserted_pct) of in-window benchmark-region event arrivals",
                               "expressions": ARRIVALS, "version_keys": VERSION_KEYS,
                               "versions": "insert_only_latest_current_per_key", "version_order": VERSION_ORDER}
    identity = {"mutation_version": 5, "source_configuration": configuration, "settings": settings,
                "update_assignments": UPDATES}
    manifest = {**identity, "workload": "extended-tpcds",
                "plan_id": hashlib.sha256(json.dumps(identity, sort_keys=True, default=str).encode()).hexdigest()[:16],
                "schemas": {name: {"_source_row_id": "VARCHAR", **columns} for name, columns in sources().items()},
                "initial": {}, "batches": []}
    if probe:
        # The plan_id of the default plan with the same schedule and snapshot.
        paired = {**identity, "settings": {key: value for key, value in settings.items() if key not in ("change_target", "change_probe")}}
        manifest["paired_default_plan_id"] = hashlib.sha256(json.dumps(paired, sort_keys=True, default=str).encode()).hexdigest()[:16]
    directory.mkdir(parents=True)
    (directory / "initial").mkdir()

    def arrival_of(table, alias="p"):
        # Only the mutation cohort arrives later; other households are loaded
        # upfront with their final state.
        expression = ARRIVALS[table]
        cohort = cohort_predicate(table, mutation_cohort)
        if cohort == "TRUE":
            return expression
        return f"CASE WHEN coalesce(({cohort}), FALSE) THEN {expression} END"

    # Versions of keys that change after the initial cutoff, with the arrival
    # of their successor (when the initial image no longer marks them current).
    for table in timeline:
        if table in VERSION_KEYS:
            key, pool = VERSION_KEYS[table], pools[table]
            connection.execute(f"""CREATE OR REPLACE TEMP TABLE late_{table} AS
                SELECT _source_row_id, _arrival,
                       lead(_arrival) OVER (PARTITION BY _key ORDER BY _arrival, effective_start, _source_row_id) AS _retired
                FROM (SELECT _source_row_id, {key} AS _key, {arrival_of(table)} AS _arrival, effective_start FROM {pool}
                      WHERE {key} IN (SELECT {key} FROM {pool} WHERE NOT {arrived(arrival_of(table), bounds[0])}))""")

    def snapshot(table, lower, upper):
        """Rows arriving in (lower, upper]. The initial image marks only each
        key's latest arrived version current; later versions arrive current."""
        pool = pools[table]
        selected = arrived(arrival_of(table), upper)
        current = current_at("l._retired", upper)
        if lower is not False:
            selected += f" AND NOT {arrived(arrival_of(table), lower)}"
            current = "TRUE"
        if table not in VERSION_KEYS:
            return f"SELECT * FROM {pool} p WHERE {selected}"
        return (f"SELECT p.* REPLACE (CASE WHEN l._source_row_id IS NULL THEN p.is_current ELSE {current} END AS is_current) "
                f"FROM {pool} p LEFT JOIN late_{table} l ON l._source_row_id = p._source_row_id WHERE {selected}")

    # A full initial selection needs only the score's NULL behavior, not hashing.
    initial_filter = ("_source_row_id IS NOT NULL" if initial_width == SCORE_MODULUS
                      else f"{score(seed, 1)} < {initial_width}")
    for table in sources():
        if table in timeline:
            sql = snapshot(table, False, bounds[0])
        elif table in EVENT_TABLES and not arrival:
            sql = f"SELECT * FROM {pools.get(table, table)} WHERE {initial_filter}"
        else:
            sql = f"SELECT * FROM {table}"
        if mutate_source and sql != f"SELECT * FROM {table}":
            connection.execute(f"CREATE OR REPLACE TEMP TABLE changes AS {sql}")
            connection.execute(f"DELETE FROM {table}")
            connection.execute(f"INSERT INTO {table} SELECT * FROM changes")
            sql = f"SELECT * FROM {table}"
        if table in ARRIVALS:
            # Files follow arrival time, so month partitions hold time-ordered files.
            sql = f"SELECT * FROM ({sql}) ORDER BY {ARRIVALS[table]}, _source_row_id"
        manifest["initial"][table] = export_rows(connection, sql, directory / "initial" / f"{table}.parquet", directory)
        if expected_initial_rows is not None:
            path = directory / manifest["initial"][table]["path"]
            total, unique = key_counts(connection, f"SELECT _source_row_id::UUID AS key FROM read_parquet({quote(path)})")
            if total != unique:
                raise ValueError(f"duplicate physical identities in {table}")
            if total != expected_initial_rows[table]:
                raise ValueError(f"incomplete initial snapshot for {table}")
    # Full initial images are the immutable source pool, even when later updates
    # mutate working tables.
    if reuse_initial_pool:
        for table in EVENT_TABLES:
            path = directory / manifest["initial"][table]["path"]
            connection.execute(f"CREATE TEMP VIEW pool_{table} AS SELECT * FROM read_parquet({quote(path)})")
            pools[table] = f"pool_{table}"
    row_counts = {table: image["rows"] for table, image in manifest["initial"].items()}
    update_total = Decimal(0)
    dropped = None
    for number, step in enumerate(steps, 2):
        batch_path = directory / f"batch{number}"
        batch_path.mkdir()
        summary = {"number": number, "percentages": step, "operations": []}
        if arrival and not probe:
            lower, upper = bounds[number - 2], bounds[number - 1]
            summary["arrival_window"] = [None if b is None else "end" if b is True else b.isoformat() for b in (lower, upper)]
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
        expires = (len(steps) + 1 - number) % 30 == 0 if step["delete_pct"] == MONTHLY else percentage(step["delete_pct"]) > 0
        through = retention_cutoff(connection, step["delete_pct"], dropped) if expires and not probe else None
        if through is not None:
            # Retention runs first: drop the oldest months of every event feed.
            dropped = summary["retention_through"] = through
            retained = f"{RETENTION_COLUMN} <= {quote(through)}"
            for table in EVENT_TABLES:
                rows, months, expired = connection.execute(f"""SELECT count(*), count(DISTINCT {RETENTION_COLUMN}),
                    count(DISTINCT {RETENTION_COLUMN}) FILTER (WHERE {retained}) FROM {table}""").fetchone()
                before = export_rows(connection, f"SELECT * FROM {table} WHERE {retained}", batch_path / f"{table}.delete.before.parquet", directory)
                connection.execute(f"DELETE FROM {table} WHERE {retained}")
                summary["operations"].append({"table": table, "kind": "delete", "before": before, "after": None,
                                              "retention": {"column": RETENTION_COLUMN, "through": through, "rows_before": rows,
                                                            "deleted_fraction": before["rows"] / rows if rows else 0.0,
                                                            "partitions_before": months, "partitions_dropped": expired}})
        for table, assignments in () if probe else UPDATES.items():
            predicate = cohort_predicate(table, mutation_cohort)
            key = VERSION_KEYS.get(table)
            if key:
                # Select keys by their latest current version.
                predicate += (f" AND _source_row_id IN (SELECT _source_row_id FROM (SELECT _source_row_id, row_number() OVER "
                              f"(PARTITION BY {key} ORDER BY {VERSION_ORDER}) AS rn FROM {table} WHERE is_current) WHERE rn = 1)")
            if not update_width:
                continue
            # Plan the update bucket against existing physical keys.
            selected = f"({predicate}) AND {update_score} >= 0 AND {update_score} < {update_width}"
            connection.execute(f"CREATE OR REPLACE TEMP TABLE changes AS SELECT * FROM {table} WHERE {selected}")
            before = export_rows(connection, "SELECT * FROM changes", batch_path / f"{table}.update.before.parquet", directory)
            connection.execute(f"UPDATE {table} SET {assignments} WHERE _source_row_id IN (SELECT _source_row_id FROM changes)")
            after = export_rows(connection, f"SELECT * FROM {table} WHERE _source_row_id IN (SELECT _source_row_id FROM changes)", batch_path / f"{table}.update.after.parquet", directory)
            summary["operations"].append({"table": table, "kind": "update", "before": before, "after": after})
        if probe:
            record, sql = change_probe(connection, directory, manifest, configuration, change_target, seed)
            record["plan_id"], record["paired_default_plan_id"] = manifest["plan_id"], manifest["paired_default_plan_id"]
            connection.execute(f"CREATE OR REPLACE TEMP TABLE changes AS {sql}")
            after = export_rows(connection, "SELECT * FROM changes", batch_path / f"{PROBE_TABLE}.insert.after.parquet", directory)
            if after["rows"] != 1:
                raise ValueError("a change probe must insert exactly one row")
            if mutate_source:
                connection.execute(f"INSERT INTO {PROBE_TABLE} SELECT * FROM changes")
            row_counts[PROBE_TABLE] += 1
            summary["operations"].append({"table": PROBE_TABLE, "kind": "insert", "before": None, "after": after})
            summary["change_probe"] = record
        elif arrival:
            # Insert every arrival with its original physical ID; existing
            # versions are not touched.
            for table in timeline:
                connection.execute(f"CREATE OR REPLACE TEMP TABLE changes AS {snapshot(table, lower, upper)}")
                if not connection.execute("SELECT count(*) FROM changes").fetchone()[0]:
                    continue
                after = export_rows(connection, "SELECT * FROM changes", batch_path / f"{table}.insert.after.parquet", directory)
                if mutate_source:
                    connection.execute(f"INSERT INTO {table} SELECT * FROM changes")
                row_counts[table] += after["rows"]
                summary["operations"].append({"table": table, "kind": "insert", "before": None, "after": after})
        else:
            insert_width = bucket_width(step["insert_pct"])
            for table in EVENT_TABLES if insert_width else ():
                selection_batch = 2 if mode == "repeated_insertions" else number
                selected = f"{score(seed, selection_batch)} < {insert_width}"
                # IDs depend on this arrival, not on future schedule length.
                identity_prefix = f"insert:{configuration['dataset_id']}:{seed}:{number}"
                sql = (f"SELECT md5({quote(identity_prefix)} || ':' || _source_row_id) AS _source_row_id, * EXCLUDE(_source_row_id) "
                       f"FROM {pools[table]} WHERE {selected} AND {cohort_predicate(table, mutation_cohort)}")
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
    for table in timeline:
        if table in VERSION_KEYS:
            connection.execute(f"DROP TABLE late_{table}")
    connection.execute("DROP TABLE IF EXISTS changes")
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str) + "\n")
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


def advance(connection, manifest, directory, batch_num):
    """Load the initial snapshot (batch 1) or apply batch ``batch_num``."""
    if batch_num == 1:
        load_initial(connection, manifest, directory)
    else:
        apply_batch(connection, manifest, directory, manifest["batches"][batch_num - 2])


def replay_through(connection, manifest, directory, batch_num):
    """Load the initial snapshot and apply every batch up to ``batch_num``."""
    load_initial(connection, manifest, directory)
    for batch in manifest["batches"][:batch_num - 1]:
        apply_batch(connection, manifest, directory, batch)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True, help="generated extension database, read-only")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=MODES, default="insertion")
    parser.add_argument("--batches", type=int, default=2, help="including initial construction")
    parser.add_argument("--initial-pct", default="100")
    parser.add_argument("--insert-pct", help="a percentage, or daily for one daily refresh per batch")
    parser.add_argument("--update-pct")
    parser.add_argument("--delete-pct", help="a percentage, or monthly for one expiration per 30 refreshes")
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--mutation-cohort", choices=["all", "hot", "cold"], default="all")
    parser.add_argument("--change-target", default="default",
                        help="default, or hot|cold|pNN: replace the single maintenance batch with one account-profile version")
    parser.add_argument("--experiment", type=Path, help="one ivm-bench experiment object with batch_N percentages")
    args = parser.parse_args()
    if not args.database.is_file() or args.batches < 1:
        parser.error("input database must exist and batches must be positive")
    defaults = default_percentages(args.mode)
    step = {key: getattr(args, key) if getattr(args, key) is not None else value for key, value in defaults.items()}
    steps = [dict(step) for _ in range(args.batches - 1)]
    initial_pct = args.initial_pct
    if args.experiment:
        experiment = json.loads(args.experiment.read_text())
        if "experiments" in experiment:
            if len(experiment["experiments"]) != 1:
                parser.error("choose one experiment per mutation plan")
            experiment = experiment["experiments"][0]
        options = experiment.get("ivm_ds") or experiment.get("extended_tpcds") or {}
        steps = [dict(step) for _ in range(options.get("batches", args.batches) - 1)]
        initial_pct = experiment.get("batch_1_pct", experiment.get("batch_1_insert_pct", initial_pct))
        for number, batch in enumerate(steps, 2):
            for key in defaults:
                canonical = f"batch_{number}_pct" if key == "insert_pct" else f"batch_{number}_{key}"
                batch[key] = experiment.get(canonical, experiment.get(f"batch_{number}_{key}", batch[key]))
    with duckdb.connect() as connection:
        connection.execute("ATTACH " + quote(args.database.resolve()) + " AS raw (READ_ONLY)")
        for table in [*sources(), *COHORT_TABLES]:
            connection.execute(f"CREATE TABLE {table} AS SELECT * FROM raw.main.{table}")
        if args.experiment and "scale_factor" in experiment:
            config = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
            if config.get("base_scale_factor") is not None and float(experiment["scale_factor"]) != config["base_scale_factor"]:
                parser.error("experiment scale factor differs from the generated input")
        manifest = plan(connection, args.output_dir, mode=args.mode, initial_pct=initial_pct,
                        steps=steps, seed=args.seed, mutation_cohort=args.mutation_cohort,
                        change_target=args.change_target)
    print(json.dumps({"plan_id": manifest["plan_id"], "mode": args.mode, "batches": len(manifest["batches"]) + 1,
                      "manifest": str(args.output_dir / "manifest.json")}, indent=2))


if __name__ == "__main__":
    main()
