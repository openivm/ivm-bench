"""Generate the IVM-DS source dataset from an existing DuckDB TPC-DS database.

TPC-DS supplies the vocabulary (customer and item identifiers, the calendar
and the price catalog) and the scale: every population is the production
predicate-slice count at SF100 times f = L(SF) / L(100), where L counts the
store, catalog and web sales lines. The benchmark region holds 2.5% of the raw
rows; 39 filler regions hold the rest and are removed by the staging region
predicate. One event timeline is generated; mutations.plan slices it by arrival
time into the initial snapshot and the maintenance batches. Arrivals are uniform
or bursty (daily loads); see ``arrivals`` in profiles.json.
"""

import argparse
import hashlib
import json
import math
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
SKEWS = ("normal", "skewed")
ARRIVALS = ("uniform", "bursty")
HISTORY_CHANGES = ("observed", "sensitivity")
SALES_TABLES = (("store_sales", "ss"), ("catalog_sales", "cs"), ("web_sales", "ws"))
ORDINAL_STRIDE = 1 << 40  # region_number * stride + entity ordinal
METER_SHARES = [72.17, 18.92, 3.65, 1.409, 1.271, 1.098, 0.6214, 0.3991, 0.2949, 0.1042,
                0.02, 0.01, 0.01, 0.005, 0.005, 0.005, 0.005, 0.003, 0.002] + [0.002] * 10
OFFERS = [("Member", 51.91), ("Guest", 15), ("Premium", 10), ("Trial", 7), ("Family", 5), ("Business", 3),
          ("Annual", 2), ("Monthly", 1.3), ("Gift", 0.9), ("Student", 0.6), ("Corporate", 0.4), ("Partner", 0.3),
          ("Employee", 0.2), ("Coupon", 0.15), ("Promo", 0.1), ("Legacy", 0.08), ("Seasonal", 0.05), ("Internal", 0.03)]


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def key_counts(connection, query):
    """Count rows and distinct non-null keys using a spillable fixed-width sort."""
    return connection.execute(f"""SELECT count(*), count(*) FILTER (
        WHERE key IS NOT NULL AND (previous IS NULL OR key<>previous))
        FROM (SELECT key, lag(key) OVER (ORDER BY key) AS previous FROM ({query}) keys) ordered""").fetchone()


def row_identity(family, ordinal, suffix="0"):
    """Encode integer family:uint16, ordinal:uint64, suffix:uint32 injectively.

    The source namespace supplies the remaining 16 bits. Casts reject overflow;
    integer components cannot collide or be truncated within these bounds.
    """
    return (f"lpad(hex(CAST(({family}) AS USMALLINT)),4,'0') || "
            f"lpad(hex(CAST(({ordinal}) AS UBIGINT)),16,'0') || "
            f"lpad(hex(CAST(({suffix}) AS UINTEGER)),8,'0')")


def targets():
    return json.loads((HERE / "profiles.json").read_text())["generation"]


def zipf_exponent(count, top_share):
    """Zipf exponent whose rank-1 share is ``top_share`` over ``count`` ranks (0 if unreachable)."""
    if count <= 1 or 1 / count >= top_share:
        return 0.0
    low, high = 0.0, 12.0
    for _ in range(80):
        middle = (low + high) / 2
        share = 1 / sum(rank ** -middle for rank in range(1, count + 1))
        low, high = (middle, high) if share < top_share else (low, middle)
    return (low + high) / 2


def quantile(draw, points):
    """SQL value at quantile ``draw`` of a curve that is log-linear between (quantile, value) points."""
    pieces = []
    for (low, start), (high, stop) in zip(points, points[1:]):
        slope = math.log(stop / start) / (high - low)
        pieces.append((high, f"{float(start)!r} * exp(({draw} - {low!r}) * {slope!r})"))
    return "CASE " + " ".join(f"WHEN {draw} < {high!r} THEN {value}" for high, value in pieces[:-1]) + f" ELSE {pieces[-1][1]} END"


def region_weights(settings):
    """Benchmark region weight 1; filler weights decay geometrically and sum to (1-s)/s."""
    count, share, decay = settings["regions"], settings["benchmark_share"], settings["filler_decay"]
    raw = [decay ** k for k in range(count - 1)]
    total = (1 - share) / share
    return [1.0] + [total * value / sum(raw) for value in raw]


def populations(settings, scale):
    """Per-region entity budgets. Benchmark minimums keep tiny inputs structurally complete."""
    reference, minimum = settings["populations_sf100"], settings["benchmark_minimums"]
    regions = []
    for number, weight in enumerate(region_weights(settings)):
        bench = number == 0

        def count(name, base=None):
            value = round(reference[name] * scale) if base is None else round(base * weight)
            return max(minimum.get(name, 0), value) if bench else value
        base = {name: count(name, None if bench else regions[0][name])
                for name in ("owner_accounts", "customers", "containers", "engagements",
                             "order_lines", "other_children")}
        if not bench:
            base["customers"] = max(2, base["customers"])
            base["containers"] = max(1, min(base["containers"], base["customers"] - 1))
            base["owner_accounts"] = max(1, base["owner_accounts"])
        customers, containers, engagements = base["customers"], base["containers"], base["engagements"]

        def share(name, total, of):
            return round(total * reference[name] / reference[of])
        live_customers = min(customers, max(containers + 1, share("live_customers", customers, "customers")))
        live = share("live_engagements", engagements, "engagements")
        relationships = {kind: round(live * value / reference["live_engagements"])
                         for kind, value in reference["relationships"].items()}
        if bench:
            relationships["purchase"] = max(minimum["purchase"], relationships["purchase"])
        purchase = relationships["purchase"]
        floor = (lambda name: minimum.get(name, 0)) if bench else (lambda name: 0)
        regions.append({
            "region_number": number, "region": f"r{number:02d}", "weight": weight, **base,
            "live_customers": live_customers,
            "profile_customers": min(customers, max(live_customers, share("profile_customers", customers, "customers"))),
            "status_customers": min(live_customers, max(containers, share("status_customers", customers, "customers"))),
            "policy_containers": max(1, round(containers * reference["policy_containers"] / reference["containers"])),
            "live_engagements": live, **{f"rel_{kind}": value for kind, value in relationships.items()},
            "capacity_omitted": max(floor("capacity_omitted"), round(live * reference["capacity_omitted"] / reference["live_engagements"])),
            "status_unkeyed": round(live * reference["status_unkeyed"] / reference["live_engagements"]),
            "observation_unkeyed": round(live * reference["observation_unkeyed"] / reference["live_engagements"]),
            "billed": min(purchase, max(floor("billed"), round(purchase * reference["billed"] / reference["relationships"]["purchase"]))),
            "assessed": min(purchase, max(floor("assessed"), round(purchase * reference["assessed"] / reference["relationships"]["purchase"]))),
        })
    return regions


def window_start(report_date):
    """First month start the staging window keeps: month start >= report - 365 days."""
    earliest = report_date - timedelta(days=365)
    first = earliest.replace(day=1)
    if first < earliest:
        first = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    return first


def prepare(connection, base_schema, seed=17, report_date=None, history_months=12, skew="normal", arrivals="uniform",
            history_changes="observed",
            base_scale_factor=None, base_generator=None, source_views=False, validate_source_ids=True):
    if skew not in SKEWS:
        raise ValueError("skew must be normal or skewed")
    if arrivals not in ARRIVALS:
        raise ValueError("arrivals must be uniform or bursty")
    if history_changes not in HISTORY_CHANGES:
        raise ValueError("history changes must be observed or sensitivity")
    if type(history_months) is not int or history_months < 1:
        raise ValueError("history months must be a positive integer")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    if base_scale_factor is not None and (not math.isfinite(base_scale_factor) or base_scale_factor <= 0):
        raise ValueError("base scale factor must be positive and finite")
    if not all(part.isidentifier() for part in base_schema.split(".")):
        raise ValueError("base schema must contain SQL identifiers")
    if connection.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='xt_run'").fetchone()[0]:
        raise ValueError("this database already contains an IVM-DS dataset")
    settings = targets()
    reference = settings["populations_sf100"]
    changes, pattern = settings["history"], settings["arrivals"]

    def execute(sql):
        connection.execute(sql)

    def u(key, salt):
        # MD5 keeps every draw independent of input order, parallelism and
        # DuckDB's implementation of hash(); 32 bits are ample resolution.
        prefix = quote(f"{seed}:{salt}:")
        return f"(CAST('0x' || substr(md5({prefix} || CAST(({key}) AS VARCHAR)), 1, 8) AS UBIGINT)::DOUBLE / 4294967296.0)"

    def order(key, salt):
        return f"md5({quote(f'{seed}:{salt}:')} || CAST(({key}) AS VARCHAR))"

    def choose(draw, options, default="NULL"):
        """CASE over cumulative thresholds: options are (cumulative_probability, sql_value)."""
        return "CASE " + " ".join(f"WHEN {draw} < {bound!r} THEN {value}" for bound, value in options) + f" ELSE {default} END"

    lines = sum(connection.execute(f"SELECT count(*) FROM {base_schema}.{table}").fetchone()[0]
                for table, _ in SALES_TABLES)
    if not lines:
        raise ValueError("TPC-DS input has no sales lines")
    scale = lines / settings["sales_lines_sf100"]
    if report_date is None:
        latest = " UNION ALL ".join(f"SELECT max({prefix}_sold_date_sk) AS sk FROM {base_schema}.{table}"
                                    for table, prefix in SALES_TABLES)
        report_date = connection.execute(f"SELECT max(d_date) FROM {base_schema}.date_dim WHERE d_date_sk <= (SELECT max(sk) FROM ({latest}))").fetchone()[0]
    if report_date is None:
        raise ValueError("TPC-DS input has no dated sales")
    report_date = date.fromisoformat(str(report_date))
    end = datetime.combine(report_date, datetime.min.time()) + timedelta(days=1)
    window = datetime.combine(window_start(report_date), datetime.min.time())
    span = settings["registry_span_days"]
    timestamp = lambda value: f"TIMESTAMP {quote(value.isoformat(sep=' '))}"
    T_END, W0 = timestamp(end), timestamp(window)
    SPAN_START = timestamp(end - timedelta(days=span))
    OLD_START = timestamp(window - timedelta(days=settings["out_of_window_history_days"]))
    WINDOW_SECONDS = int((end - window).total_seconds())

    def at(start, stop, draw):
        """Uniform timestamp in [start, stop), seconds resolution."""
        return f"({start} + INTERVAL 1 SECOND * floor({draw} * date_diff('second', {start}, {stop}))::BIGINT)"

    def change_share(salt):
        """Share of a history's new rows that change an existing key."""
        shares = changes["change_share"][history_changes]
        return shares[salt]["share"] if isinstance(shares, dict) else shares

    def births(entity):
        """New keys per existing key and day."""
        return changes["rows_per_day"][entity] * (1 - change_share(changes["birth_reference"][entity]))

    def born(entity, draw):
        """First appearance of a key: new keys arrive at a constant share of the existing keys per day."""
        rate = births(entity)
        return (f"({T_END} - INTERVAL 1 SECOND * least({span * 86400}, "
                f"1 + floor(-ln(1 - {draw}) * {86400 / rate!r}))::BIGINT)")

    def burst(moment, feed="daily"):
        """When production's schedule loads a row whose uniform load is at ``moment``: whole
        days at once, so a load carries the same rows as the uniform loads of its day."""
        day = f"date_trunc('day', {moment})"
        at_hour = lambda hour: f"{day} + INTERVAL '{round(hour * 3600)} seconds'"
        if feed == "ext_purchase_receipt_events":
            share = f"(date_diff('second', {day}, {moment}) / 86400.0)"
            return "(" + choose(share, [(bound, at_hour(hour)) for bound, hour in pattern["receipt_loads"][:-1]],
                                at_hour(pattern["receipt_loads"][-1][1])) + ")"
        if feed == "ext_engagement_observation_events":
            every = pattern["observation_load_every_hours"]
            return f"({day} + INTERVAL 1 HOUR * (hour({moment}) // {every} * {every}))"
        # An early load joins the previous day's refresh and leaves its own refresh empty.
        early = f"date_diff('day', {day}, {T_END} - INTERVAL 1 DAY) % {pattern['early_load_every_days']} = {pattern['early_load_offset_days']}"
        return f"(CASE WHEN {early} THEN {at_hour(-pattern['early_load_hours'])} ELSE {at_hour(pattern['daily_load_hour'])} END)"

    def lagged(rows, key, feed):
        """``rows`` drawn at their uniform load. The event precedes the bursty load by the
        measured lag under either schedule, so ``load_time`` is all that ``arrivals`` changes."""
        median, sigma = pattern["lag_seconds"][feed]
        load = "greatest(_uniform, event_time)" if arrivals == "uniform" else "_burst"
        return f"""SELECT * EXCLUDE (_uniform, _burst), least(greatest(_uniform, event_time), _burst) AS ingestion_time, {load} AS load_time
            FROM (SELECT s.* REPLACE (s._burst - INTERVAL 1 SECOND * floor({lognormal(key + " || ':' || s.idx", 'lag', median, sigma)})::BIGINT AS event_time)
                  FROM (SELECT r.*, r.event_time AS _uniform, {burst('r.event_time', feed)} AS _burst FROM ({rows}) r) s)"""

    def snapshot(moment):
        """(effective_start, load_time) of a history row whose uniform load is at ``moment``."""
        return (f"({moment} - INTERVAL {pattern['snapshot_delay_hours']} HOUR)",
                moment if arrivals == "uniform" else burst(moment))

    def lognormal(key, salt, median, sigma):
        return (f"exp(ln({median}) + {sigma} * sqrt(-2 * ln(greatest({u(key, salt + 'a')}, 1e-12)))"
                f" * cos(2 * pi() * {u(key, salt + 'b')}))")

    # DuckDB may run the ASOF joins below as nested loops over every CDF row, whose
    # cost grows with the square of the scale. The result is the same either way.
    execute("SET asof_loop_join_threshold = 0")

    # Vocabulary and region budgets ---------------------------------------
    execute(f"""CREATE TABLE xt_vocab_customer AS SELECT row_number() OVER (ORDER BY c_customer_sk, customer_id) AS n, customer_id
        FROM (SELECT c_customer_sk, coalesce(c_customer_id, 'unknown-' || c_customer_sk) AS customer_id FROM {base_schema}.customer)""")
    execute(f"""CREATE TABLE xt_vocab_item AS SELECT row_number() OVER (ORDER BY item_id) AS n, item_id
        FROM (SELECT DISTINCT coalesce(i_item_id, 'unknown') AS item_id FROM {base_schema}.item)""")
    vocab_customers = connection.execute("SELECT count(*) FROM xt_vocab_customer").fetchone()[0]
    vocab_items = connection.execute("SELECT count(*) FROM xt_vocab_item").fetchone()[0]
    if not vocab_customers or not vocab_items:
        raise ValueError("TPC-DS input needs customers and items")
    regions = populations(settings, scale)
    skew_settings = settings["skew"][skew]
    for region in regions:
        region["owner_s"] = zipf_exponent(region["owner_accounts"], skew_settings["largest_owner_share"])
        region["container_s"] = zipf_exponent(region["containers"], settings["skew"]["normal"]["largest_container_share"])
    columns = list(regions[0])
    execute("CREATE TABLE xt_population (" + ", ".join(
        f"{name} {'VARCHAR' if name == 'region' else 'DOUBLE' if name in ('weight', 'owner_s', 'container_s') else 'BIGINT'}"
        for name in columns) + ")")
    connection.executemany(f"INSERT INTO xt_population VALUES ({', '.join('?' for _ in columns)})",
                           [[region[name] for name in columns] for region in regions])
    accounts = max(settings["benchmark_minimums"]["accounts"], round(reference["accounts"] * scale))
    tenants = min(accounts, max(settings["benchmark_minimums"]["tenants"], round(reference["tenants"] * scale)))
    owners = regions[0]["owner_accounts"]
    # A tenant's accounts belong to one household. Most tenants are unmanaged and share
    # household -1, some have household 0, and the rest are spread evenly over the numbered
    # households. The tenants of the engagement owners come first and have a household each.
    owner_tenants = 1 + ((owners - 1) * tenants) // accounts
    shared = settings["shared_households"]
    managed = max(1, round((tenants - owner_tenants) * (1 - shared["unmanaged_account_share"] - shared["zero_account_share"])))
    numbered = f"(t - {owner_tenants}) * {managed}::HUGEINT // {max(1, tenants - owner_tenants)}"
    households = min(owner_tenants + managed, max(settings["benchmark_minimums"]["households"], round(reference["households"] * scale)))
    # Skew changes only how customers draw owners. Containers, the orphan
    # account and every other population are the same in both modes.
    orphan = owners

    # Distributions: ASOF joins pick ranks from cumulative lower bounds. The
    # bounds are computed here, not with SQL window sums, so float summation
    # order cannot move a boundary between DuckDB versions.
    meters = connection.execute(f"""SELECT count(*) FROM (SELECT DISTINCT i_item_id FROM {base_schema}.item
        WHERE i_item_id IS NOT NULL LIMIT {reference['price_catalog']})""").fetchone()[0]
    cdf = []

    def bounds(dist, region_number, weights):
        total, running = math.fsum(weights), 0.0
        for rank, weight in enumerate(weights, 1):
            cdf.append((dist, region_number, rank, running / total))
            running += weight
    for region in regions:
        bounds("owner", region["region_number"], [rank ** -region["owner_s"] for rank in range(1, region["owner_accounts"] + 1)])
        bounds("container", region["region_number"], [rank ** -region["container_s"] for rank in range(1, region["containers"] + 1)])
    bounds("meter", -1, METER_SHARES[:max(1, min(len(METER_SHARES), meters))])
    execute("CREATE TABLE xt_cdf (dist VARCHAR, region_number BIGINT, rank BIGINT, lo DOUBLE)")
    connection.executemany("INSERT INTO xt_cdf VALUES (?, ?, ?, ?)", cdf)

    # Accounts are global; each region's owners are a subset of them -------
    execute(f"""CREATE TABLE xt_accounts AS
        WITH a AS (SELECT a, 1 + ((a - 1) * {tenants}) // {accounts} AS t FROM range(1, {accounts} + 1) r(a)),
        h AS (SELECT a, t, CASE WHEN t <= {owner_tenants} THEN t
                WHEN {numbered} > {numbered.replace("(t - ", "(t - 1 - ")} THEN 1 + ({owner_tenants} + {numbered} - 1) % {households}
                WHEN {u("t", "unmanaged")} < {shared["unmanaged_account_share"] / (shared["unmanaged_account_share"] + shared["zero_account_share"])} THEN -1
                ELSE 0 END::BIGINT AS household_id FROM a)
        SELECT a AS _account_number,
               'account:' || lower(v.customer_id) || ':' || ((a - 1) // {vocab_customers})::VARCHAR AS account_id,
               t AS _tenant, household_id, CASE WHEN household_id % 2 = 0 THEN 'hot' ELSE 'cold' END AS household_cohort
        FROM h JOIN xt_vocab_customer v ON v.n = (a - 1) % {vocab_customers} + 1""")
    execute(f"""CREATE TABLE xt_owners AS
        SELECT p.region_number, k AS owner_rank,
               CASE WHEN p.region_number = 0 THEN k ELSE (p.region_number * 7919 + k * 104729) % {accounts} + 1 END AS _account_number
        FROM xt_population p, range(1, p.owner_accounts + 1) t(k)""")

    # Customers: containers first, then live, profiled and status-keyed ----
    customer_key = "c.region_number * " + str(ORDINAL_STRIDE) + " + c.c"
    execute(f"""CREATE TABLE xt_customers AS
        WITH c AS (
            SELECT p.region_number, p.region, t.c, p.region_number * {ORDINAL_STRIDE} + t.c AS _customer_key,
                   t.c <= p.containers AS is_container, t.c <= p.live_customers AS is_live,
                   t.c <= p.profile_customers AS has_profile, t.c <= p.status_customers AS has_status,
                   t.c <= p.policy_containers AS has_policy
            FROM xt_population p, range(1, p.customers + 1) t(c)),
        drawn AS (SELECT c.*, {u(customer_key, 'owner')} AS u_owner, {u(customer_key, 'born')} AS u_born FROM c c)
        SELECT c.* EXCLUDE (u_owner, u_born), o.owner_rank, o._account_number, a.account_id, a.household_id, a.household_cohort,
               '/customers/' || lower(v.customer_id) || '-' || c.region || '-' || ((c.c - 1) // {vocab_customers})::VARCHAR AS customer_path,
               CASE WHEN c.is_container THEN {SPAN_START} ELSE {born('customers', 'c.u_born')} END AS born
        FROM drawn c
        ASOF JOIN xt_cdf k ON k.dist = 'owner' AND k.region_number = c.region_number AND c.u_owner >= k.lo
        JOIN xt_owners o ON o.region_number = c.region_number AND o.owner_rank = k.rank
        JOIN xt_accounts a ON a._account_number = o._account_number
        JOIN xt_vocab_customer v ON v.n = (c.c - 1 + c.region_number * 7919) % {vocab_customers} + 1""")

    # Engagements hang off container customers and inherit their account ---
    engagement_key = "e.region_number * " + str(ORDINAL_STRIDE) + " + e.e"
    relationships = list(reference["relationships"])
    cumulative, running = [], "0"
    for kind in relationships:
        running = f"{running} + p.rel_{kind}"
        cumulative.append((running, quote(kind)))
    relationship = "CASE WHEN NOT e.is_live THEN NULL " + " ".join(
        f"WHEN e.rel_rank <= {bound} THEN {value}" for bound, value in cumulative) + " END"
    execute(f"""CREATE TABLE xt_engagement_draft AS
        WITH e AS (
            SELECT p.region_number, p.region, t.e, p.region_number * {ORDINAL_STRIDE} + t.e AS _engagement_key,
                   t.e <= p.live_engagements AS is_live
            FROM xt_population p, range(1, p.engagements + 1) t(e)),
        drawn AS (SELECT e.*, {u(engagement_key, 'container')} AS u_container,
                         {u(engagement_key, 'born')} AS u_born FROM e e),
        picked AS (SELECT e.*, k.rank AS container FROM drawn e
                   ASOF JOIN xt_cdf k ON k.dist = 'container' AND k.region_number = e.region_number AND e.u_container >= k.lo),
        ranked AS (SELECT e.*, row_number() OVER (PARTITION BY e.region_number, e.is_live ORDER BY {order(engagement_key, 'relationship')}) AS rel_rank
                   FROM picked e)
        SELECT e.region_number, e.region, e.e, e._engagement_key, e.is_live, e.container,
               c.customer_path, c._customer_key AS _container_key, c._account_number, c.account_id, c.household_id, c.household_cohort,
               lower(v.item_id) AS item_id,
               '/accounts/' || c.account_id || '/engagements/' || lower(v.item_id) || '-' || e.region || '-' || ((e.e - 1) // {vocab_items})::VARCHAR AS engagement_path,
               {born('engagements', 'e.u_born')} AS born,
               {relationship} AS relationship_type
        FROM ranked e JOIN xt_population p USING (region_number)
        JOIN xt_customers c ON c.region_number = e.region_number AND c.c = e.container
        JOIN xt_vocab_item v ON v.n = (e.e - 1 + e.region_number * 7919) % {vocab_items} + 1""")
    quota = lambda partition, salt: (
        f"row_number() OVER (PARTITION BY e.region_number, {partition} ORDER BY {order('e._engagement_key', salt)})")
    execute(f"""CREATE TABLE xt_engagements AS
        SELECT e.* EXCLUDE (omit_rank, billed_rank, assessed_rank, status_rank, observation_rank),
               md5(e.engagement_path) AS engagement_registry_key,
               e.is_live AND e.relationship_type IS NULL AND omit_rank <= p.capacity_omitted AS capacity_omitted,
               coalesce(e.relationship_type = 'purchase' AND billed_rank <= p.billed, FALSE) AS billed,
               coalesce(e.relationship_type = 'purchase' AND assessed_rank <= p.assessed, FALSE) AS assessed,
               e.is_live AND NOT (e.relationship_type IS NULL AND status_rank <= p.status_unkeyed) AS has_status,
               e.is_live AND NOT (e.relationship_type IS NULL AND NOT (omit_rank <= p.capacity_omitted)
                                  AND observation_rank <= p.observation_unkeyed) AS has_observations
        FROM (SELECT e.*,
                     {quota('e.is_live AND e.relationship_type IS NULL', 'omit')} AS omit_rank,
                     {quota("coalesce(e.relationship_type = 'purchase', FALSE)", 'billed')} AS billed_rank,
                     {quota("coalesce(e.relationship_type = 'purchase', FALSE)", 'assessed')} AS assessed_rank,
                     {quota('e.is_live AND e.relationship_type IS NULL', 'status')} AS status_rank,
                     {quota('e.is_live AND e.relationship_type IS NULL', 'observation')} AS observation_rank
              FROM xt_engagement_draft e) e
        JOIN xt_population p USING (region_number)""")
    execute("DROP TABLE xt_engagement_draft")
    total, unique = key_counts(connection, "SELECT md5(engagement_path)::UUID AS key FROM xt_engagements")
    if total != unique:
        raise ValueError("duplicate engagement registry identities")
    total, unique = key_counts(connection, "SELECT md5(customer_path)::UUID AS key FROM xt_customers")
    if total != unique:
        raise ValueError("duplicate customer registry identities")

    # Event densities: per-key counts are 1 + U{0..2*lambda*alive} in window,
    # plus older events so that the window keeps the production fraction.
    keyed = {
        "ext_engagement_status_events": "SELECT region_number, _engagement_key AS _key, born FROM xt_engagements WHERE has_status",
        "ext_customer_status_events": "SELECT region_number, _customer_key AS _key, born FROM xt_customers WHERE has_status",
        "ext_engagement_observation_events": "SELECT region_number, _engagement_key AS _key, born FROM xt_engagements WHERE has_observations",
    }
    alive = f"least(1.0, greatest(0.0, date_diff('second', greatest(born, {W0}), {T_END}) / {WINDOW_SECONDS}.0))"
    execute("CREATE TABLE xt_stream_rates (stream VARCHAR, region_number BIGINT, rate_in DOUBLE, rate_out DOUBLE)")
    for stream, sql in keyed.items():
        density = settings["events_per_key"][stream]
        fraction = settings["in_window_fraction"][stream]
        execute(f"""INSERT INTO xt_stream_rates
            SELECT {quote(stream)}, region_number, round(({density} - 1) / nullif(avg({alive}), 0), 9),
                   round(count(*) * {density} * (1 / {fraction} - 1) / nullif(count(*) FILTER (WHERE born < {W0}), 0), 9)
            FROM ({sql}) GROUP BY region_number""")

    def events(stream, sql, key):
        """Keyed entities expanded to (in-window + older) events with event_time.
        A key that appears inside the window has its first event at that moment."""
        draw = f"{key} || ':' || i.idx"
        return f"""SELECT k.*, i.idx, i.idx < k._n_in AS in_window,
                CASE WHEN i.idx = 0 AND k.born >= {W0} THEN k.born
                     WHEN i.idx < k._n_in THEN {at(f'greatest(k.born, {W0})', T_END, u(draw, stream + 't'))}
                     ELSE {at(f'greatest(k.born, {OLD_START})', W0, u(draw, stream + 'o'))} END AS event_time
            FROM (SELECT k.*, 1 + floor({u(key, stream + 'n')} * (2 * r.rate_in * {alive.replace('born', 'k.born')} + 1))::BIGINT AS _n_in,
                         CASE WHEN k.born < {W0} THEN floor({u(key, stream + 'm')} * (2 * coalesce(r.rate_out, 0) + 1))::BIGINT ELSE 0 END AS _n_out
                  FROM ({sql}) k JOIN xt_stream_rates r ON r.stream = {quote(stream)} AND r.region_number = k.region_number) k,
                 range(k._n_in + k._n_out) i(idx)"""

    schema = json.loads((HERE / "source-schema.json").read_text())

    def source(name, sql):
        columns = ", ".join(f"CAST({column} AS {kind}) AS {column}" for column, kind in schema[name].items())
        kind = "VIEW" if source_views else "TABLE"
        namespace = list(schema).index(name) + 1
        execute(f"CREATE {kind} {name} AS SELECT CASE WHEN row_key IS NOT NULL THEN '{namespace:04x}' || lower(_row_identity) END AS _source_row_id, {columns} FROM ({sql}) generated")
        if validate_source_ids:
            total, unique = key_counts(connection, f"SELECT _source_row_id::UUID AS key FROM {name}")
            if total != unique:
                raise ValueError(f"duplicate physical identities in {name}")

    def history(entities, key, salt, population):
        """Attribute-history versions of ``entities`` (which expose ``born`` and ``key``).

        A key's first version arrives when it is born. During the last
        ``change_window_days`` existing keys also receive new versions, so that
        ``change_share`` of the daily rows change existing keys. Capacity
        and product read one observed stream that repeats keys, so their older
        versions are spread evenly before that window."""
        days = changes["change_window_days"]
        share = change_share(salt)
        rate = births(population) * share / (1 - share)
        observed = salt in ("capacity", "product")
        stable = f"{T_END} - INTERVAL {days} DAY"
        older = (f"CASE WHEN x.born < {stable} - INTERVAL 1 DAY THEN "
                 f"floor({quantile(u('x.' + key, 'observed-versions'), changes['observed_attribute_versions'])})::BIGINT ELSE 1 END") if observed else "1::BIGINT"
        moment = at(stable, T_END, u("x." + key, salt + "t"))
        spread = (f"h.born + INTERVAL 1 SECOND * (date_diff('second', h.born, {stable}) * v.version // h._older)" if observed else "h.born")
        effective, load = snapshot(f"(CASE WHEN v.version < h._older THEN {spread} ELSE h._moment END)")
        return f"""SELECT h.*, v.version AS _version,
                {effective} + INTERVAL 1 SECOND * v.version AS effective_start, {load} AS load_time,
                v.version = h._older - 1 + h._changed::INT AS is_current,
                CASE WHEN v.version = 0 OR {u('h.' + key + " || ':' || v.version", salt + 'change')} >= {changes['value_change_probability'][salt]}
                     THEN 0 ELSE v.version END AS _av
            FROM (SELECT y.*, y._draw < {rate * days} AND y._moment > y.born + INTERVAL 1 DAY AS _changed
                  FROM (SELECT x.*, {older} AS _older, {u('x.' + key, salt + 'c')} AS _draw, {moment} AS _moment
                        FROM ({entities}) x) y) h,
                 range(h._older + h._changed::INT) v(version)"""

    # Registry: one version per key --------------------------------------------
    registry_entities = f"""
        SELECT 1 AS family, _customer_key AS ordinal, region, customer_path AS entity_path, md5(customer_path) AS registry_key,
               account_id, CASE WHEN is_live THEN 'customers' END AS entity_type, born
        FROM xt_customers
        UNION ALL
        SELECT 2, _engagement_key, region, engagement_path, engagement_registry_key, account_id,
               CASE WHEN is_live THEN 'engagements' END, born
        FROM xt_engagements
        UNION ALL
        SELECT 3, o.ordinal, e.region, e.engagement_path || '/order-lines/' ||
               {choose(u('o.ordinal', 'line-name'), [(0.005, "'test'"), (0.01, "'sample'"), (0.015, "'internal'"), (0.02, "'cancelled'")], "md5('line:' || o.ordinal)")},
               md5('line:' || e.region || ':' || o.ordinal), e.account_id, 'order_lines',
               e.born
        FROM (SELECT p.region_number, p.region_number * {ORDINAL_STRIDE} + t.o AS ordinal,
                     1 + floor({u('p.region_number * ' + str(ORDINAL_STRIDE) + ' + t.o', 'line-parent')} * p.live_engagements)::BIGINT AS parent
              FROM xt_population p, range(1, p.order_lines + 1) t(o) WHERE p.live_engagements > 0) o
        JOIN xt_engagements e ON e.region_number = o.region_number AND e.e = o.parent
        UNION ALL
        SELECT 4, x.ordinal, c.region, c.customer_path || '/extensions/' || x.ordinal, md5('extension:' || c.region || ':' || x.ordinal),
               c.account_id, 'extensions', greatest(c.born, {at(SPAN_START, T_END, u('x.ordinal', 'extension-born'))})
        FROM (SELECT p.region_number, p.region_number * {ORDINAL_STRIDE} + t.x AS ordinal,
                     1 + floor({u('p.region_number * ' + str(ORDINAL_STRIDE) + ' + t.x', 'extension-parent')} * p.live_customers)::BIGINT AS parent
              FROM xt_population p, range(1, p.other_children + 1) t(x)) x
        JOIN xt_customers c ON c.region_number = x.region_number AND c.c = x.parent"""
    source("ext_entity_registry", f"""
        SELECT {row_identity('r.family', 'r.ordinal')} AS _row_identity, 'r' AS row_key,
               r.registry_key, r.account_id, r.entity_path, r.entity_type,
               {snapshot('r.born')[0]} AS effective_start, {snapshot('r.born')[1]} AS load_time, r.region AS region_partition
        FROM ({registry_entities}) r""")

    # Accounts (no region predicate): profile history and household lookup ----
    # Owner accounts predate every customer; other accounts keep arriving.
    account_entities = f"""SELECT a.*, CASE WHEN a._account_number <= {owners} THEN {SPAN_START}
            ELSE {born('accounts', u('a._account_number', 'account-born'))} END AS born
        FROM xt_accounts a WHERE a._account_number <> {orphan}"""
    attribute = lambda salt: u("h._account_number || ':' || h._av", salt)
    offer_total = sum(weight for _, weight in OFFERS) / (1 - 0.01857)
    offer_bounds, running = [], 0.0
    for value, weight in OFFERS:
        running += weight / offer_total
        offer_bounds.append((running, quote(value)))
    # Unmanaged accounts have one household name or only a tenant-level cloud name.
    unnamed = (f"CASE WHEN h.household_id = -1 THEN {attribute('named')} >= {shared['unmanaged_named_share']} "
               f"WHEN h.household_id = 0 THEN {attribute('named')} >= {shared['zero_named_share']} ELSE FALSE END")
    household_name = f"CASE WHEN h.household_id = -1 THEN 'Unmanaged Household' ELSE 'Household ' || h.household_id END"
    named = lambda prefix, count: f"CASE WHEN h.household_id <> -1 THEN {quote(prefix)} || (1 + floor({attribute(prefix)} * {count}))::INT ELSE 'Unmanaged' END"
    source("ext_account_profile", f"""
        SELECT {row_identity(5, 'h._account_number', 'h._version')} AS _row_identity, 'a' AS row_key, h.account_id,
               'household:' || h._tenant AS loyalty_household_id, h.household_id,
               h.effective_start, h.effective_start AS ingestion_time,
               {choose(attribute('offer'), offer_bounds)} AS offer_type,
               CASE WHEN h._account_number % greatest(1, {accounts} // {max(1, round(6 * scale))}) = 7 THEN 'Modern'
                    WHEN h._account_number % greatest(1, {accounts} // {max(1, round(4 * scale))}) = 11 THEN 'Legacy'
                    ELSE {choose(attribute('usage'), [(0.8983, "'Shopping'"), (0.9517, "'Browsing'"), (0.97756, "'None'"), (0.99613, 'NULL')], "'Blank'")} END AS usage_type,
               h.household_cohort AS household_type,
               {named('Area', 6)} AS region_group, {named('Sales', 22)} AS sales_area, {named('Country', 189)} AS country_name,
               {named('Category', 16)} AS household_category, {named('Segment', 25)} AS household_segment,
               {named('Subcategory', 234)} AS household_subcategory, {named('Vertical', 46)} AS household_vertical,
               CASE WHEN {attribute('enrolled')} < 0.6029 THEN 'E' || (h._tenant + 2) // 3 END AS membership_number,
               CASE WHEN {attribute('enrolled')} < 0.6029 THEN 'Enrollment ' || h._tenant END AS membership_name,
               {attribute('priority')} < 0.03585 AS is_priority,
               CASE WHEN NOT ({unnamed}) THEN {household_name} END AS household_name_translated,
               CASE WHEN NOT ({unnamed}) THEN {household_name} END AS household_name_raw,
               CASE WHEN {attribute('cloud')} < 0.6906 THEN 'Cloud ' || h._tenant END AS household_name_secondary,
               CASE WHEN h.household_id > 0 THEN 'Household ' || h.household_id ELSE 'Account Group ' || (h._tenant % {max(1, tenants // 20)}) END AS household_name, h.is_current, h.load_time
        FROM ({history(account_entities, '_account_number', 'account', 'accounts')}) h""")
    source("ext_account_household", f"""SELECT {row_identity(5, '_account_number')} AS _row_identity, 'a' AS row_key, account_id,
        'household:' || _tenant AS loyalty_household_id FROM xt_accounts WHERE _account_number <> {orphan}""")

    source("ext_calendar", f"""SELECT {row_identity(1, "d_date_sk")} AS _row_identity, d_date_sk::VARCHAR AS row_key, strftime(d_date,'%Y%m%d') AS dim_date_id,
        d_date AS date, year(d_date) AS year, month(d_date) AS month, day(d_date) AS day,
        'th' AS day_suffix, isodow(d_date) AS week_day, dayname(d_date) AS week_day_name,
        ceil(day(d_date)/7.0) AS dow_in_month, dayofyear(d_date) AS day_of_year,
        ceil(day(d_date)/7.0) AS week_of_month, week(d_date) AS week_of_year, week(d_date) AS iso_week_of_year,
        monthname(d_date) AS month_name, quarter(d_date) AS quarter, 'Q' || quarter(d_date) AS quarter_name,
        strftime(d_date,'%m%Y') AS mmyyyy, strftime(d_date,'%Y-%m') AS month_year,
        date_trunc('month',d_date) AS first_day_of_month, last_day(d_date) AS last_day_of_month,
        date_trunc('quarter',d_date) AS first_day_of_quarter,
        date_trunc('quarter',d_date)+INTERVAL 3 MONTH-INTERVAL 1 DAY AS last_day_of_quarter,
        date_trunc('year',d_date) AS first_day_of_year,
        date_trunc('year',d_date)+INTERVAL 1 YEAR-INTERVAL 1 DAY AS last_day_of_year,
        date_trunc('month',d_date)+INTERVAL 1 MONTH AS first_day_of_next_month,
        date_trunc('year',d_date)+INTERVAL 1 YEAR AS first_day_of_next_year
        FROM {base_schema}.date_dim WHERE d_date IS NOT NULL""")
    # The report date: each day's row arrives when the day closes, so a refresh appends its own day.
    # The day before the window has no arrival time: it is in every initial snapshot, so a date always exists.
    source("ext_report_date", f"""SELECT {row_identity(1, "epoch(day)::BIGINT // 86400")} AS _row_identity, day::VARCHAR AS row_key,
        day AS report_date, CASE WHEN day >= {W0} THEN day + INTERVAL 1 DAY - INTERVAL 1 SECOND END AS load_time
        FROM range({W0} - INTERVAL 1 DAY, {T_END}, INTERVAL 1 DAY) t(day)""")
    # The price catalog is the production meter dimension (1,436 rows); the
    # most-used meters are the first catalog items in seeded order.
    catalog = {column: "'Retail'" for column in schema["ext_price_catalog"]}
    catalog.update(price_catalog_id="i_item_id", catalog_size="'1'", catalog_price="max(i_current_price)::VARCHAR",
                   catalog_consumption_multiplier="'1'", catalog_average_revenue_per_unit="max(i_current_price)::VARCHAR",
                   catalog_currency="'USD'", catalog_unit_of_measure="'Item'", catalog_description="max(i_item_desc)")
    execute(f"""CREATE TABLE xt_meters AS SELECT row_number() OVER (ORDER BY {order('i_item_id', 'meter')}) AS meter, i_item_id AS price_catalog_id
        FROM (SELECT DISTINCT i_item_id FROM {base_schema}.item WHERE i_item_id IS NOT NULL ORDER BY i_item_id LIMIT {reference['price_catalog']})""")
    source("ext_price_catalog", f"SELECT {row_identity(1, 'min(i_item_sk)')} AS _row_identity, i_item_id AS row_key, " + ",".join(f"{value} AS {key}" for key, value in catalog.items())
           + f" FROM {base_schema}.item WHERE i_item_id IN (SELECT price_catalog_id FROM xt_meters) GROUP BY i_item_id")

    # Engagement attribute histories (current versions are the staged rows) --
    live = "SELECT * FROM xt_engagements WHERE is_live"
    engagement_attribute = lambda salt: u("h._engagement_key || ':' || h._av", salt)
    common = "h.effective_start, h.is_current, h.region AS region_partition, h.load_time"
    engagement_id = row_identity(2, 'h._engagement_key', 'h._version')
    units = lambda draw: choose(engagement_attribute(draw), [(0.983, '30'), (0.99, '8'), (0.996, '4'), (0.99801, '1')])
    source("ext_engagement_capacity_history", f"""
        SELECT {engagement_id} AS _row_identity, 'e' AS row_key, h.engagement_path, h.customer_path, h.relationship_type,
               CASE WHEN h.relationship_type IS NOT NULL THEN
                    CASE WHEN {engagement_attribute('units-correlated')} < {settings['units_correlation']} THEN {units('vcore')}
                         ELSE {units('cores')} END END AS reported_units,
               {units('vcore')} AS allocated_units,
               {common}
        FROM ({history(live + ' AND NOT capacity_omitted', '_engagement_key', 'capacity', 'engagements')}) h""")
    source("ext_engagement_activity_history", f"""
        SELECT {engagement_id} AS _row_identity, 'e' AS row_key, h.engagement_path,
               {choose(engagement_attribute('mode'), [(0.9839, "'observed'"), (0.9988, "'reported'")], "'unknown'")} AS activity_mode, {common}
        FROM ({history(live, '_engagement_key', 'activity', 'engagements')}) h""")
    source("ext_engagement_service_history", f"""
        SELECT {engagement_id} AS _row_identity, 'e' AS row_key, h.engagement_path,
               CASE WHEN h.relationship_type IS NOT NULL THEN
                    {choose(engagement_attribute('role'), [(0.8831, "'none'"), (0.9332, "'replica'"), (0.9399, "'cluster_node'"), (0.9421, "'cluster_instance'")])} END AS service_role,
               {common}
        FROM ({history(live, '_engagement_key', 'service', 'engagements')}) h""")
    source("ext_engagement_product_history", f"""
        SELECT {engagement_id} AS _row_identity, 'e' AS row_key, h.engagement_path,
               {choose(engagement_attribute('version'), [(0.9899, "'V3'"), (0.99508, "'V2'"), (0.99658, "'V1'"), (0.99807, "'UNKNOWN'"),
                                                         (0.99917, "'V4'"), (0.99952, "'V7'"), (0.99982, "'V5'")], "'V6'")} AS product_version,
               {choose(engagement_attribute('tier'), [(0.9867, "'PREMIUM'"), (0.99590, "'STANDARD'"), (0.99797, "'BASIC'"), (0.99940, "'UNKNOWN'"),
                                                      (0.99960, "'PREMIUM TRIAL'"), (0.99975, "'EXPRESS'"), (0.99987, "'STANDARD TRIAL'"),
                                                      (0.99994, "'ONLINE'")], "'EVALUATION'")} AS product_tier,
               {common}
        FROM ({history(live, '_engagement_key', 'product', 'engagements')}) h""")
    eligibility = lambda salt, ready, notready: (
        f"CASE WHEN h.assessed AND {engagement_attribute(salt + '-null')} < 0.9078 THEN "
        + choose(engagement_attribute(salt), [(ready, "'ready'"), (notready, "'notready'")], "'unknown'") + " END")
    source("ext_engagement_channel_history", f"""
        SELECT {engagement_id} AS _row_identity, 'e' AS row_key, md5('assessment:' || h.engagement_path) AS assessment_key,
               {eligibility('store', 0.4922, 0.9375)} AS store_eligibility,
               {eligibility('catalog', 0.914, 0.9375)} AS catalog_eligibility,
               CASE WHEN h.assessed THEN 'ready' END AS web_eligibility,
               h.effective_start AS ingestion_time, {common}
        FROM ({history(live, '_engagement_key', 'channel', 'engagements')}) h""")

    # Customer attribute histories ------------------------------------------
    customer_attribute = lambda salt: u("h._customer_key || ':' || h._av", salt)
    customer_id = row_identity(1, 'h._customer_key', 'h._version')
    platform = choose(customer_attribute('platform'), [(0.6696, "'Store'"), (0.823, "'N/A'"), (0.9453, "'Web'"), (0.99977, "'Catalog'")], "'Kiosk'")
    capacity = choose(customer_attribute('capacity'), [(0.8841, '1'), (0.9501, '2'), (0.9901, '4'), (0.9971, '8')], '16')
    source("ext_customer_profile_history", f"""
        SELECT {customer_id} AS _row_identity, 'c' AS row_key, h.customer_path,
               {platform} AS platform_name, {platform} AS reported_platform,
               {capacity} AS parent_capacity,
               CASE WHEN {customer_attribute('limit')} < 0.02 THEN 2 * {capacity} ELSE {capacity} END AS parent_limit,
               CASE WHEN {customer_attribute('maker')} < 0.811 THEN 'Maker1' ELSE 'Maker' || (2 + floor({customer_attribute('maker-n')} * 21))::INT END AS customer_segment,
               CASE WHEN {customer_attribute('model')} < 0.8104 THEN 'Model1' ELSE 'Model' || (2 + floor({customer_attribute('model-n')} * 93))::INT END AS customer_segment_detail,
               h.is_container OR {customer_attribute('store')} > 0.99992 AS store_active,
               CASE WHEN {customer_attribute('channels')} > 0.9917 THEN NULL ELSE {customer_attribute('catalog')} < 0.000225 END AS catalog_active,
               CASE WHEN {customer_attribute('channels')} > 0.9917 THEN NULL ELSE {customer_attribute('web')} < 0.000228 END AS web_active,
               h.effective_start AS ingestion_time, {common}
        FROM ({history('SELECT * FROM xt_customers WHERE has_profile', '_customer_key', 'profile', 'customers')}) h""")
    sku = f"least(103, 1 + floor(ln(1 - {customer_attribute('sku')}) / ln(0.92035))::INT)"
    source("ext_customer_preference_history", f"""
        SELECT {customer_id} AS _row_identity, 'c' AS row_key, h.customer_path,
               'Loyalty Plan ' || {sku} AS preference_sku,
               CASE WHEN {sku} % 3 = 0 THEN 'instore' ELSE 'online' END AS preference_type,
               h.effective_start AS ingestion_time, {common}
        FROM ({history('SELECT * FROM xt_customers WHERE has_profile', '_customer_key', 'preference', 'customers')}) h""")
    policy_value = lambda draw: choose(draw, [(0.7684, "'paid'"), (0.8942, "'payg'"), (0.99359, "''")], "'licenseonly'")
    source("ext_customer_policy_history", f"""
        SELECT {customer_id} AS _row_identity, 'c' AS row_key, h.customer_path, {policy_value(customer_attribute('policy'))} AS policy_type,
               h.effective_start AS ingestion_time, {common}
        FROM ({history('SELECT * FROM xt_customers WHERE has_policy', '_customer_key', 'policy', 'customers')}) h""")

    # Event streams ---------------------------------------------------------
    status = events("ext_engagement_status_events",
                    "SELECT region_number, region, _engagement_key, engagement_path, engagement_registry_key, born FROM xt_engagements WHERE has_status",
                    "k._engagement_key")
    draw = lambda salt: u("s._engagement_key || ':' || s.idx", salt)
    source("ext_engagement_status_events", f"""
        SELECT {row_identity(2, 's._engagement_key', 's.idx')} AS _row_identity, 's' AS row_key, s.engagement_registry_key,
               strftime(s.event_time, '%Y%m%d') AS event_date_key,
               date_diff('second', date_trunc('day', s.event_time), s.event_time)::VARCHAR AS event_second_key,
               CASE WHEN {draw('inventory')} >= 0.5769 THEN s.event_time - INTERVAL 1 SECOND * floor({draw('inventory-age')} * 43200)::BIGINT END AS observation_time,
               s.ingestion_time, s.load_time,
               CASE WHEN {draw('orphan')} < {settings['orphan_assessment_fraction']} THEN md5('orphan:' || s._engagement_key || ':' || s.idx)
                    ELSE md5('assessment:' || s.engagement_path) END AS assessment_key,
               strftime(s.event_time, '%Y%m%d') AS event_date, strftime(s.event_time, '%Y%m') AS event_month, s.region AS region_partition
        FROM ({lagged(status, 's._engagement_key', 'ext_engagement_status_events')}) s""")
    machine = events("ext_customer_status_events",
                     "SELECT region_number, region, _customer_key, customer_path, is_container, born FROM xt_customers WHERE has_status",
                     "k._customer_key")
    draw = lambda salt: u("s._customer_key || ':' || s.idx", salt)
    source("ext_customer_status_events", f"""
        SELECT {row_identity(1, 's._customer_key', 's.idx')} AS _row_identity, 's' AS row_key, md5(s.customer_path) AS customer_registry_key,
               strftime(s.event_time, '%Y%m%d') AS event_date_key,
               date_diff('second', date_trunc('day', s.event_time), s.event_time)::VARCHAR AS event_second_key,
               CASE WHEN s.is_container THEN {choose(draw('status'), [(0.70, "'active'"), (0.95, "'disconnected'")], "'inactive'")}
                    ELSE {choose(draw('status'), [(0.5719, "'inactive'"), (0.8624, "'disconnected'")], "'active'")} END AS customer_status,
               s.ingestion_time, s.load_time, strftime(s.event_time, '%Y%m') AS event_month, s.region AS region_partition
        FROM ({lagged(machine, 's._customer_key', 'ext_customer_status_events')}) s""")
    observed = events("ext_engagement_observation_events",
                      "SELECT region_number, region, _engagement_key, engagement_path, customer_path, born FROM xt_engagements WHERE has_observations",
                      "k._engagement_key")
    draw = lambda salt: u("s._engagement_key || ':' || s.idx", salt)
    source("ext_engagement_observation_events", f"""
        SELECT {row_identity(2, 's._engagement_key', 's.idx')} AS _row_identity, 'o' AS row_key, s.event_time AS observation_time, s.load_time,
               s.engagement_path, CASE WHEN {draw('container')} >= 0.2268 THEN s.customer_path END AS customer_path,
               CASE WHEN {draw('units')} >= 0.469 THEN {choose(draw('units-value'), [(0.5, "'2'"), (0.8, "'4'"), (0.95, "'8'")], "'16'")} END AS reported_units,
               s.region AS region, strftime(s.event_time, '%Y%m') AS event_month
        FROM ({lagged(observed, 's._engagement_key', 'ext_engagement_observation_events')}) s""")

    # Usage and receipts: a few billed engagements produce most rows, in
    # proportion to their time in the window. Usage row i and receipt i of an
    # engagement are ready at the same moment.
    execute(f"""CREATE TABLE xt_billed AS
        SELECT b.*, round(p.billed * {settings["events_per_key"]["ext_purchase_usage_events"]} * b._w / round(sum(b._w) OVER (PARTITION BY b.region_number), 6))::BIGINT AS _usage
        FROM (SELECT e.region_number, e.region, e._engagement_key, e.engagement_path, e.customer_path, e.born,
                     round({quantile('e._rank', settings['usage_weight_quantiles'])} * {alive}, 9) AS _w,
                     k1.rank AS primary_meter, k2.rank AS secondary_meter
              FROM (SELECT *, {u('_engagement_key', 'meter-1')} AS u1, {u('_engagement_key', 'meter-2')} AS u2,
                           (row_number() OVER (PARTITION BY region_number ORDER BY {order('_engagement_key', 'usage-weight')}) - 0.5)::DOUBLE
                               / count(*) OVER (PARTITION BY region_number) AS _rank
                    FROM xt_engagements WHERE billed) e
              ASOF JOIN xt_cdf k1 ON k1.dist = 'meter' AND k1.region_number = -1 AND e.u1 >= k1.lo
              ASOF JOIN xt_cdf k2 ON k2.dist = 'meter' AND k2.region_number = -1 AND e.u2 >= k2.lo) b
        JOIN xt_population p USING (region_number)""")
    draw = lambda salt: u("b._engagement_key || ':' || b.idx", salt)

    def billed_events(feed, recent, older="0"):
        rows = f"""SELECT b.*, CASE WHEN b.idx < b._recent THEN {at(f'greatest(b.born, {W0})', T_END, draw('day'))}
                      ELSE {at(f'greatest(b.born, {OLD_START})', W0, draw('old'))} END AS event_time
            FROM (SELECT b.*, i.idx FROM (SELECT *, ({recent})::BIGINT AS _recent, ({older})::BIGINT AS _older FROM xt_billed) b,
                  range(b._recent + b._older) i(idx)) b"""
        return lagged(rows, "s._engagement_key", feed)
    quantity = choose(draw('quantity'), [(0.7421, '16'), (0.9150, '4'), (0.9685, '8'), (0.9763, '2'), (0.99994, '1')], '138640')
    source("ext_purchase_usage_events", f"""
        SELECT {row_identity(2, 'b._engagement_key', 'b.idx')} AS _row_identity, 'u' AS row_key, md5(b.engagement_path) AS registry_key,
               strftime(b.event_time, '%Y%m%d') AS purchase_date_key,
               date_diff('second', date_trunc('day', b.event_time), b.event_time)::VARCHAR AS purchase_second_key, b.load_time,
               m.price_catalog_id, {quantity} AS purchase_quantity, strftime(b.event_time, '%Y%m') AS event_month, b.region AS region_partition
        FROM ({billed_events('ext_purchase_usage_events', '_usage')}) b
        JOIN xt_meters m ON m.meter = CASE WHEN {draw('meter')} < 0.9 THEN b.primary_meter ELSE b.secondary_meter END""")
    receipts = f"_usage * {settings['receipts_per_usage']}"
    # Engagements born inside the window have no older receipts; the others carry them all.
    fraction = settings["in_window_fraction"]["ext_purchase_receipt_events"]
    older_ratio = connection.execute(f"""SELECT sum({receipts}) * (1 / {fraction} - 1) / nullif(sum({receipts}) FILTER (WHERE born < {W0}), 0)
        FROM xt_billed""").fetchone()[0] or 0
    source("ext_purchase_receipt_events", f"""
        SELECT {row_identity(2, 'b._engagement_key', 'b.idx')} AS _row_identity, 'r' AS row_key, b.event_time AS receipt_time, b.load_time,
               b.engagement_path,
               to_json(struct_pack(CustomerPath := b.customer_path, ReportedUnits := CASE WHEN {draw('receipt-units')} < 0.5 THEN 4 ELSE 8 END))::VARCHAR AS receipt_payload,
               b.region AS region, strftime(b.event_time, '%Y%m') AS event_month
        FROM ({billed_events('ext_purchase_receipt_events', f'round({receipts})',
                             f'CASE WHEN born < {W0} THEN round({receipts} * {round(older_ratio, 9)!r}) ELSE 0 END')}) b""")

    base_signature = {}
    for table in ["customer", "item", "date_dim", "time_dim"]:
        rows, checksum = connection.execute(f"SELECT count(*), bit_xor(md5_number(to_json(t)))::VARCHAR FROM {base_schema}.{table} t").fetchone()
        base_signature[table] = {"rows": rows, "row_checksum_xor": checksum}
    for table, _ in SALES_TABLES:
        base_signature[table] = {"rows": connection.execute(f"SELECT count(*) FROM {base_schema}.{table}").fetchone()[0]}
    configuration = {"generator_version": 6, "workload_name": "IVM-DS", "duckdb_version": duckdb.__version__,
                     "skew": skew, "arrivals": arrivals, "history_changes": history_changes, "base_scale_factor": base_scale_factor, "base_generator": base_generator,
                     "sales_lines": lines, "scale": scale,
                     "benchmark_region": settings["benchmark_region"], "regions": settings["regions"],
                     "benchmark_region_share": settings["benchmark_share"],
                     "window_start": str(window.date()), "timeline_end": end.isoformat(),
                     "physical_source_identity": {"encoding": "source16_family16_ordinal64_suffix32_hex",
                                                  "namespaces": {name: number for number, name in enumerate(schema, 1)}},
                     "base_signature": base_signature,
                     "seed": seed, "report_date": str(report_date), "history_months": history_months,
                     "accounts": accounts, "tenants": tenants, "households": households,
                     "orphan_account_rank": orphan,
                     "populations": [{key: region[key] for key in ("region", "owner_accounts", "customers", "containers",
                                                                   "engagements", "live_engagements", "rel_purchase", "billed")}
                                     for region in regions[:1]],
                     "base_rows_transformed": False}
    if skew != "normal":
        # Older skewed datasets also changed containers and the orphan account;
        # this marker keeps their cache identities apart. Normal is unchanged.
        configuration["skew_scope"] = "owner_assignment_only"
    configuration["dataset_id"] = hashlib.sha256(json.dumps(configuration, sort_keys=True).encode()).hexdigest()[:16]
    execute("CREATE TABLE xt_run (configuration JSON)")
    connection.execute("INSERT INTO xt_run VALUES (?)", [json.dumps(configuration)])
    return configuration


def staged_predicates(region):
    """Production predicate slice per source: region, then window or current version."""
    schema = json.loads((HERE / "source-schema.json").read_text())
    predicates = {}
    for name, columns in schema.items():
        clauses = []
        if "region_partition" in columns:
            clauses.append(f"region_partition = {quote(region)}")
        elif "region" in columns:
            clauses.append(f"region = {quote(region)}")
        if "is_current" in columns:
            clauses.append("is_current")
        predicates[name] = clauses
    return predicates


def statistics(connection):
    sources = json.loads((HERE / "source-schema.json").read_text())
    config = json.loads(connection.execute("SELECT configuration FROM xt_run").fetchone()[0])
    region = config["benchmark_region"]
    first, last = config["window_start"][:7].replace("-", ""), config["report_date"][:7].replace("-", "")
    tables, staged = {}, {}
    for table, clauses in staged_predicates(region).items():
        if "event_month" in sources[table]:
            clauses = clauses + [f"event_month BETWEEN {quote(first)} AND {quote(last)}"]
        where = " AND ".join(clauses) or "TRUE"
        tables[table], staged[table] = connection.execute(
            f"SELECT count(*), count(*) FILTER (WHERE {where}) FROM {table}").fetchone()
    status_rows, keys = connection.execute(f"""SELECT count(*), count(DISTINCT engagement_registry_key) FROM ext_engagement_status_events
        WHERE region_partition = {quote(region)} AND event_month BETWEEN {quote(first)} AND {quote(last)}""").fetchone()
    cohorts = connection.execute(f"""SELECT e.household_cohort, count(*), count(DISTINCT s.engagement_registry_key)
        FROM ext_engagement_status_events s JOIN xt_engagements e USING (engagement_registry_key)
        WHERE s.region_partition = {quote(region)} GROUP BY 1 ORDER BY 1""").fetchall()
    observed = connection.execute(f"""SELECT
        (SELECT count(*) FILTER (WHERE relationship_type = 'purchase')::DOUBLE / nullif(count(*), 0)
           FROM ext_engagement_capacity_history WHERE is_current AND region_partition = {quote(region)}),
        (SELECT max(n)::DOUBLE / sum(n) FROM (SELECT count(*) AS n FROM ext_entity_registry WHERE region_partition = {quote(region)} GROUP BY account_id)),
        (SELECT max(n)::DOUBLE / sum(n) FROM (SELECT count(*) AS n FROM ext_engagement_capacity_history
           WHERE is_current AND region_partition = {quote(region)} GROUP BY customer_path)),
        (SELECT count(*)::DOUBLE / nullif(count(DISTINCT registry_key), 0) FROM ext_entity_registry WHERE region_partition = {quote(region)}),
        (SELECT corr(reported_units, allocated_units) FROM ext_engagement_capacity_history WHERE is_current AND region_partition = {quote(region)}),
        (SELECT corr(parent_capacity, parent_limit) FROM ext_customer_profile_history WHERE is_current AND region_partition = {quote(region)}),
        (SELECT count(store_eligibility)::DOUBLE / nullif(count(*), 0) FROM ext_engagement_channel_history WHERE is_current AND region_partition = {quote(region)}),
        (SELECT count(web_eligibility)::DOUBLE / nullif(count(*), 0) FROM ext_engagement_channel_history WHERE is_current AND region_partition = {quote(region)}),
        (SELECT quantile_disc(n, 0.99) FROM (SELECT count(*) AS n FROM ext_entity_registry WHERE region_partition = {quote(region)} GROUP BY registry_key)),
        (SELECT max(n) FROM (SELECT count(*) AS n FROM ext_entity_registry WHERE region_partition = {quote(region)} GROUP BY registry_key)),
        (SELECT 1 - (SELECT count(DISTINCT engagement_path) FROM ext_engagement_capacity_history WHERE is_current AND region_partition = {quote(region)})::DOUBLE
                    / nullif(count(DISTINCT entity_path), 0)
           FROM ext_entity_registry WHERE entity_type = 'engagements' AND region_partition = {quote(region)}),
        (SELECT count(*)::DOUBLE / nullif((SELECT count(DISTINCT customer_path) FROM ext_engagement_capacity_history
                                           WHERE is_current AND region_partition = {quote(region)}), 0)
           FROM ext_customer_policy_history WHERE is_current AND region_partition = {quote(region)})
        """).fetchone()
    measured = {"status_events_per_engagement_collection_key": status_rows / keys if keys else None,
                "customer_status_to_engagement_status_rows": staged["ext_customer_status_events"] / staged["ext_engagement_status_events"] if staged["ext_engagement_status_events"] else None,
                "purchase_usage_to_engagement_status_rows": staged["ext_purchase_usage_events"] / staged["ext_engagement_status_events"] if staged["ext_engagement_status_events"] else None,
                "receipt_to_purchase_usage_rows": staged["ext_purchase_receipt_events"] / staged["ext_purchase_usage_events"] if staged["ext_purchase_usage_events"] else None,
                "secondary_observation_to_status_rows": staged["ext_engagement_observation_events"] / staged["ext_engagement_status_events"] if staged["ext_engagement_status_events"] else None,
                "purchase_relationship_metadata_fraction": observed[0],
                "largest_account_share": observed[1], "largest_container_share": observed[2],
                "registry_rows_per_key": observed[3],
                "engagement_reported_allocated_units_pearson_r": observed[4],
                "parent_capacity_limit_pearson_r": observed[5],
                "channel_assessment_nonnull_fraction": observed[6],
                "third_channel_assessment_nonnull_fraction": observed[7],
                "raw_registry_fanout_p99": observed[8], "raw_registry_fanout_max": observed[9],
                "capacity_fallback_fraction": observed[10], "policy_rows_per_container": observed[11]}
    # Parallel float aggregation (corr) varies in the last bits; report 9 digits.
    measured = {metric: (round(value, 9) if math.isfinite(value) else None) if isinstance(value, float) else value
                for metric, value in measured.items()}
    # Achieved owner concentration of benchmark-region customers: the only
    # distribution that skew changes. Containers are reported for comparison.
    owners = connection.execute(f"""SELECT count(*), sum(n), max(n), sum(n) FILTER (WHERE r <= 5), sum(n) FILTER (WHERE r <= 10)
        FROM (SELECT n, row_number() OVER (ORDER BY n DESC) AS r FROM
              (SELECT count(*) AS n FROM xt_customers WHERE region = {quote(region)} GROUP BY account_id))""").fetchone()
    containers = connection.execute(f"""SELECT max(n)::DOUBLE / sum(n) FROM
        (SELECT count(*) AS n FROM xt_engagements WHERE region = {quote(region)} GROUP BY container)""").fetchone()[0]
    ownership = {"owners_with_customers": owners[0], "customers": owners[1],
                 "top1_owner_customer_share": round(owners[2] / owners[1], 9) if owners[1] else None,
                 "top5_owner_customer_share": round(owners[3] / owners[1], 9) if owners[1] else None,
                 "top10_owner_customer_share": round(owners[4] / owners[1], 9) if owners[1] else None,
                 "largest_container_engagement_share": round(containers, 9) if containers is not None else None,
                 "orphan_account_rank": config["orphan_account_rank"]}
    # Achieved event-to-load lags and daily load sizes, benchmark region.
    keyed_time = lambda prefix: f"strptime({prefix}_date_key, '%Y%m%d') + INTERVAL 1 SECOND * {prefix}_second_key::BIGINT"
    loads = {}
    for table, event, column in (("ext_engagement_status_events", keyed_time("event"), "region_partition"),
                                 ("ext_customer_status_events", keyed_time("event"), "region_partition"),
                                 ("ext_purchase_usage_events", keyed_time("purchase"), "region_partition"),
                                 ("ext_purchase_receipt_events", "receipt_time", "region"),
                                 ("ext_engagement_observation_events", "observation_time", "region")):
        lags = connection.execute(f"""SELECT quantile_disc(lag, [0.1, 0.5, 0.9, 0.99]), min(lag) FROM
            (SELECT date_diff('second', {event}, load_time) AS lag FROM {table} WHERE {column} = {quote(region)})""").fetchone()
        daily = dict(connection.execute(f"""SELECT date_diff('day', load_time, TIMESTAMP {quote(config['timeline_end'])} - INTERVAL 1 SECOND) AS age, count(*)
            FROM {table} WHERE {column} = {quote(region)} GROUP BY age HAVING age < 14""").fetchall())
        loads[table] = {"lag_seconds": dict(zip(("p10", "p50", "p90", "p99"), lags[0] or [None] * 4)), "min_lag_seconds": lags[1],
                        "target_median_lag_seconds": targets()["arrivals"]["lag_seconds"][table][0],
                        "last_14_refreshes_rows": [daily.get(age, 0) for age in range(13, -1, -1)]}
    references = json.loads((HERE / "profiles.json").read_text())["measured_reference_targets"]
    calibration = {entry["metric"]: {"target": entry["value"], "observed": measured.get(entry["metric"]),
                                     "reference_population": entry["population"]} for entry in references}
    return {"extension_rows": tables, "staged_rows": staged,
            "staging_selectivity": {table: staged[table] / tables[table] if tables[table] else None for table in tables},
            "calibration": calibration, "arrivals": {"schedule": config["arrivals"], "feeds": loads}, "skew": config["skew"], "ownership": ownership, "scale": config["scale"],
            "status_event_rows": status_rows, "status_registry_keys": keys,
            "status_events_per_registry_key": status_rows / keys if keys else None,
            "cohorts": [{"cohort": c, "events": n, "registry_keys": k} for c, n, k in cohorts]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-db", required=True, type=Path)
    parser.add_argument("--output-db", required=True, type=Path)
    parser.add_argument("--skew", choices=SKEWS, default="normal")
    parser.add_argument("--arrivals", choices=ARRIVALS, default="uniform")
    parser.add_argument("--history-changes", choices=HISTORY_CHANGES, default="observed")
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--report-date", type=date.fromisoformat)
    parser.add_argument("--history-months", type=int, default=12)
    parser.add_argument("--base-scale-factor", type=float, help="record the scale used to generate the input")
    parser.add_argument("--base-generator", help="record the input generator and version; unknown if omitted")
    args = parser.parse_args()
    if not args.input_db.is_file() or args.output_db.exists():
        parser.error("input database must exist and output database must be a new path")
    with duckdb.connect(str(args.output_db)) as connection:
        connection.execute("ATTACH " + quote(args.input_db.resolve()) + " AS raw (READ_ONLY)")
        connection.execute("BEGIN")
        try:
            config = prepare(connection, "raw.main", args.seed, args.report_date, args.history_months, args.skew, args.arrivals, history_changes=args.history_changes,
                             base_scale_factor=args.base_scale_factor, base_generator=args.base_generator)
            achieved = statistics(connection)
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
    artifact = {"configuration": config, "achieved": achieved}
    args.output_db.with_suffix(".generation.json").write_text(json.dumps(artifact, indent=2) + "\n")
    print(json.dumps(artifact, indent=2))


if __name__ == "__main__":
    main()
