# IVM-DS workload

IVM-DS combines TPC-DS retail data with generated metadata and a
materialized analytical pipeline patterned after Insights. It is an experimental
IVM workload derived from TPC-DS, with its own queries, data profiles and update
streams. Its results are not comparable to officially published TPC-DS results.

IVM-DS was previously called Fabric-DS. Experiments set `"workload": "ivm-ds"`
with options under `ivm_ds`. The `extended-tpcds` key, the `extended_tpcds` options
block and the internal module paths are still accepted. Results recorded before
the arrival-time batches and maintenance-only timing (December 2026) are not
comparable with current runs.

**Generator version 5 (December 2026).** Source data is sized and shaped from
production measurements of November 28 to December 26, 2026; see
[Production-calibrated generation](#production-calibrated-generation-generator-version-5)
for what was measured and what was chosen. The generation options are `skew`,
`history_changes` and `arrivals`. Results of earlier generator versions are not comparable.

**Refresh batches.** The default is the initial load plus one daily refresh.
`batches` sets the number of snapshots, and each refresh is either `daily` or a
percentage. Insertion and mixed batches are the next slice of one generated event
timeline: `daily` cuts it at midnight, and the last refresh closes the report date.
Every source with arrivals is cut at the same instants:
event feeds append, registry entries are born, and attribute histories receive
new versions. Percentage cutoffs are cumulative-share quantiles of the arrival
times of in-window, benchmark-region events, so `100/1` gives batch 2 about 1% of
that event volume. One daily refresh is about 0.3-0.6% of each event feed. Arrivals only insert: a new history
version is inserted current (`is_current=TRUE`) with its original physical ID,
and its predecessor is not updated. The nine history staging models keep the
latest current version of each key (`ROW_NUMBER()` by `effective_start`, then
`_source_row_id`), as dbt-insights derives current state from append-only feeds.
`history_changes` sets how many new history rows change an existing key.
Updates stay in place: an update changes a key's latest current version.
Deletes are retention: each delete batch drops the oldest whole months of the
five event feeds and never touches histories, the registry or static sources.

**Timing.** `duration_s` is maintenance time only:

| Engine kind | What `duration_s` measures |
| --- | --- |
| Lazy (Spark, Fabric, Databricks, DuckDB) | Model refreshes |
| Paused streaming (Feldera, DBSP.NET) | Resume until drained |
| Eager (RisingWave, Materialize) | Source writes plus completion fences |

`source_apply_s` and `source_guard_s` report source replay and integrity checks
separately. `eligibility_preflight_s` reports the strict eligibility check that
Spark OpenIVM and Fabric OpenIVM run on every model before the first initial
creation, and the removal of the stubs. `classification_probe_s` reports DuckDB OpenIVM asking how
each new view was classified. Row counts and validation are excluded.

**Cross-engine validation.** Same-engine validation compares incremental output
with a full recomputation on that engine. Local Spark engines also compare every
output with a DuckDB rebuild of the untranslated model SQL (`cross_engine` in the
validation result).

### Batch profiling

`feature_flags.openivm_profile_refresh` enables IVM-DS telemetry on every
engine path. Collection runs on the workload's own sessions before independent
validation and outside the reported source/model batch timer. Instrumentation
inside the engine remains part of measured command time; container CPU counters
also include collection before the HTTP batch request returns.

DuckDB OpenIVM, Spark OpenIVM and Fabric OpenIVM export native refresh steps as
CSV, with separate batch JSON metadata. Refresh IDs already present before the
batch and profiles from other schemas are excluded. Photon query-history exports
retain exact statement IDs and separate source/observer queries from maintenance;
Enzyme also exports updates for the isolated workload schema and current batch.
Feldera and DBSP.NET retain cumulative pipeline-statistics snapshots, and Feldera
support bundles are saved separately per batch. Plain Spark reports complete
recompute command times and command counts per model. With the existing
`feature_flags.spark_metrics_capture` flag enabled, the Spark event-log export
also attributes task input, shuffle, spill and other execution metrics to the
measured model commands and batches. Validation executions stay outside those
windows. Plain DuckDB and Fabric retain per-model command times.

Artifacts are saved before validation, including when validation fails. Disabled,
partial, unsupported and failed profiling are distinguished. Enabled profiling
that returns no fresh OpenIVM steps, or fails to reach the container, fails the
engine attempt after saving diagnostics; other engines still continue. Profile
step totals can overlap and must not be added to complete-command times.
The existing OpenIVM profile JSON also summarizes statement counts and times by
kind and refresh ID alongside the recorded strategy and command span. Statement
times are contained within command spans. They do not measure affected rows.

### Validation budget and Spark maintenance eligibility

`extended_tpcds.validation_timeout_s` defaults to 14,400 seconds per CLI/Livy
validation statement, independently of the measured workload's
`statement_timeout_s`. Changing only this validation budget does not invalidate
the source cache. Failed reference queries preserve their original error;
abandoned SQL reference schemas are removed by engine teardown.

Spark-family SQL uses compiler-compatible `FIRST_VALUE(value, true)` and
two-argument `INSTR` forms. The canonical workload queries, data, window frames
and output cardinalities are unchanged. With `fallback_policy: strict`, Spark
OpenIVM and Fabric OpenIVM run `EXPLAIN CREATE MATERIALIZED VIEW` before each
initial creation and retain its verdict. Source-dependent full-refresh verdicts
fail rather than becoming an overwrite cascade; source-free metadata is labelled
static. These eligibility checks are harness work, not model maintenance: their
seconds are reported as `eligibility_preflight_s` and are not part of
`duration_s` or the per-model times.
The pinned EXPLAIN registers an empty cold-DAG table; initialization removes its
owned stub before creating the real MV in the fresh experiment namespace.

The IVM-DS presets set `spark_tunables.refresh_adaptive_broadcast: false`.
This disables AQE broadcast promotion inside the engine's existing heavy-refresh
scopes. It preserves plan-time broadcasts for small affected-key DELETE MERGEs;
the session-wide 100 MiB threshold is unchanged. The optional knob leaves other
workloads' default policy intact.

### SF100 all-engine run

`experiments/ivm-ds-sf100.json` runs all eleven engines serially, one
repetition, one daily insertion refresh and 256 Spark shuffle partitions, as two
experiments over the same prepared sources: the nine other engines with
validation ON, then DuckDB and DuckDB-OpenIVM with validation OFF. DuckDB
validation rebuilds every model in memory and is only run up to SF10; above that
it exceeds the four-hour statement limit. SF100 is the TPC-DS scale factor; the IVM-DS sources follow from it
(about 1.2 billion raw rows, see
[sizes](#production-calibrated-generation-generator-version-5)). Shared source
preparation runs once; each engine replays the same immutable plan and retains
its state across the refreshes.

Engine setup, execution and validation errors are recorded and the next engine
still runs. Shared OpenIVM build failures skip only engines that need that
artifact; independent engines continue. The experiment reports failure after all
requested engines have been attempted if any failed. A shared source-preparation
failure still aborts because no engine can execute the requested dataset.

DBSP.NET's IVM-DS-only Compose overlay enables spilling with 12 workers,
262,144-row chunks, a 1,024 MiB block cache and a host-mounted scratch directory.
No explicit heap or memory-pressure limit, alternate GC or snapshots are set.
Spill files stay outside uploaded artifacts and are removed by per-experiment
cleanup. Other workloads retain their existing DBSP.NET defaults.

Native profile exports resolve internal MV IDs through `openivm_views` before
matching model names. Fabric runs need `IMDS_RELAY_TEMPORARY_SAS_URL` in the CI
environment; the readiness check reports it missing without exposing the signed
URL. Engine revisions are pinned in the engine Dockerfiles and Compose files.

## Production-calibrated generation (generator version 5)

The generator reproduces the production dbt-insights predicate slices. TPC-DS
supplies the vocabulary (customer and item identifiers, the calendar and the
price catalog) and the scale. Every population is its production SF100 count
times `f = L(SF) / L(100)`, where `L` counts store, catalog and web sales lines
and `L(100) = 503,995,326`. There is no other size knob: the TPC-DS scale factor
is the IVM-DS scale factor. Targets live in the `generation` section of
[profiles.json](../src/workloads/extended-tpcds/profiles.json).

**Sizes.** At SF100 the sources hold about 1.2 billion raw rows and 120 million
staged rows, extrapolated from an SF1 generation. Small scale factors keep structural minimums in the benchmark
region (for example 30 engagements, 3 purchase relationships and one billed
engagement), so tiny fixtures still reach every model.

**Region selectivity.** Rows carry a region: `r00` is the benchmark region and
`r01`..`r39` are filler regions holding 97.5% of the raw rows, with geometrically
decaying weights. The 14 regionized staging models keep `region_partition =
'__REGION__'` (or `region` for receipts and secondary observations), rendered by
`pipeline.render_model` from `benchmark_region` in the source configuration, as
production keeps one region. Filler entities have their own identifiers and
paths and never join into benchmark rows. Within the benchmark region, events
before the 365-day window and superseded history versions are generated for
real, so staging keeps about 1–2.5% of most regionized sources. Account tables
have no region and are staged whole. Two dimension whitelists widen to the
retail renames of production's `valid_editions()` (7 tiers) and
`valid_versions()` (V1–V10).

**Entities.** Container customers (7,234 at SF100) host every engagement, and an
engagement inherits its container's account and household cohort. Quotas are exact
counts, not Bernoulli draws: 40,620 of 514,782 live engagements are purchase
relationships and 12,966 are billed at SF100. Production marks only a few thousand
of these engagements as live, so the benchmark uses the latest-known keys. All draws
are MD5-seeded, so the dataset is identical across DuckDB versions and input order.

**Households.** Several tenants (`loyalty_household_id`) belong to one household
(`household_id`), and most accounts share one of two IDs, as in production:

| Accounts at SF100 | Target | Source |
| --- | ---: | --- |
| household -1, unmanaged | 55.72% | August 2026 profile |
| household 0 | 9.15% | August 2026 profile |
| other households | 5,230,243 IDs | December 2026; an upper bound, because production's customer list also reads other sources |
| tenants | 18,415,149 IDs | December 2026 |

The numbered households have about equal sizes; their distribution was not measured.
Every accepted account change to an unmanaged account therefore touches the window
partition that holds more than half of the account table. Each account that owns
engagements keeps a numbered household; the share of unmanaged owners was not measured.
Earlier generator versions gave every tenant its own household (18.4 million) and never
produced -1. Name and membership null rates and distinct counts follow the same profile.

**Billing.** A billed engagement has 80 usage events on average, very unevenly
distributed: the calibration curve has a median of 6, a 99th percentile of 2,906
and a maximum of 8,620. Each usage event has 1.30 receipts.

**Histories.** The first version of a key arrives when the key is born. New history
rows per day follow the measured totals: 0.94% of engagement keys, 0.145% of
customer keys and 0.104% of accounts. `history_changes` sets which of them are new
versions of existing keys, during the last 28 days:

| History | Observed: rows on existing keys / new rows | Share |
| --- | ---: | ---: |
| activity, service | 56 / 28,386 | 0.20% |
| channel | 8 / 28,338 | 0.03% |
| capacity, product | 2,010 / 31,217 | 6.4% |
| customer profile | 92 / 14,076 | 0.65% |
| customer preference | 90 / 14,074 | 0.64% |
| customer policy | 0 / 1 | 0% |
| account profile | 193,380 / 359,132 | 53.8% |

`observed` (default) uses these shares. They cover six refresh intervals, 7.1 days in
total, that still had their files in late December 2026 (policy: five intervals, 6.1
days, one row). They count the benchmark region, except accounts, which cover all
regions and which production replaces in place. The sample is short and must not be
extrapolated to other feeds. `sensitivity` puts 25% of every history's new rows on
existing keys and 75% on new keys. It is a chosen comparison point, not a measurement.
Capacity and product histories also hold older versions (3.2 rows per key on average).

**Skew.** `skew` sets how concentrated ownership is:

| `skew` | Largest owner-account share in the benchmark region |
| --- | --- |
| `normal` (default) | 25% (Zipf); production measured 23.6% over all regions |
| `skewed` | 83.4%, as measured in production's benchmark region |

Skew changes only which owner account each customer draws. With the same seed
and scale, both modes have the same containers (Zipf, top share 24.27%), the same
orphan account (the last owner rank), the same accounts and account profiles, and
the same row count in every source. Engagement paths embed the owning account, so
the registry, engagement histories and event feeds still differ in content.
Generation records the achieved owner shares (`ownership`: top-1, top-5 and
top-10 owner shares of benchmark-region customers) next to the calibration
metrics. Before December 22, 2026, `skewed` also used explicit top-six container
shares and owner rank 47 as the orphan; those datasets carry no `skew_scope` and
have different cache identities. `normal` datasets are unchanged.

**Arrivals.** Event times, payloads, identifiers and keys are generated once.
`arrivals` changes only `load_time`, the moment a row reaches the sources. No model
reads that column.

| `arrivals` | Behaviour |
| --- | --- |
| `uniform` (default) | Rows load continuously during the day |
| `bursty` | Daily feeds, histories and the registry load once a day; receipts load three times a day and observations every two hours |

Every timestamp uses one benchmark clock, UTC minus 10 hours, so production's 10:00
UTC refresh falls at midnight. An event precedes its bursty load by a lag drawn per
feed (medians from 2.6 hours for observations to 51 hours for customer status). Under
`uniform` the same event loads at another time of the same day, so its lag differs.
Under `bursty`, one daily load in nine lands before the previous refresh, as on 3 of 27
production days. That refresh takes two days and the next has no daily load. The last
14 refreshes hold two such pairs; the last 3 are ordinary days.

Both schedules have the same rows before the first refresh and after the last one, and
the same model outputs then. The planner rejects a number of bursty refreshes that
would break this (4, 13, 22, ...). `bursty` needs `daily` insertion batches. Preparation
records the achieved lags and the rows of the last 14 refreshes per feed (`arrivals`).

**Empty models.** Status events load about two days after they happen, so none that has arrived is
dated on the current report date. The five models `int_pit_active_daily`, `int_pit_unpivoted_daily`,
`fact_engagement_status_active_daily`, `fact_engagement_status_evaluated_daily` and
`fact_engagement_status_channel_eligibility_daily` are therefore always empty, 5 of 98;
`fact_engagement_status_evaluated_7d_rolling` can be empty at SF1. This follows from the
measured lag. It cannot be compared with production, whose current pipeline no longer
has these models. Report them separately: they cost an engine almost nothing.
`mutations.plan` slices the timeline as described under
[Mutation modes](#mutation-modes-and-batch-replay).

**Refresh rates.** Updates default to 0.056% per refresh, the measured daily rate of
in-place account changes. Applying that rate to the other updatable sources is a stress
test, not a measurement. Deletes default to `monthly`: the oldest month expires once per
30 refreshes, the last one included, and histories are never deleted. A percentage
instead drops at least one whole month in every batch.

Removed options: `profile` (`native`, `calibrated`, `jcc_stress`) and
`source_size_gb`. Experiments that still set them are rejected with an error;
charts of historical results ignore them. The preparation version (14) is part of
every cache key, so caches built with earlier generators or batch semantics are
not reused.

### Local SF10 check of generator version 4

This check has not been repeated for version 5, so its sizes and shares describe the
old calibration. It ran on DuckDB 2.0.1 with TPC-DS SF10, seed 17 and insertion
`100/1/0.01`. Batch counts are raw, with the benchmark-region share in parentheses;
batches no longer issue the retire updates.

| Source | Raw b1 | Staged b1 | Selectivity | Batch 2 insert / retire | Batch 3 insert / retire |
| --- | ---: | ---: | ---: | ---: | ---: |
| customer status events | 64,211,845 | 1,043,706 | 1.63% | 429,200 (10,667) | 4,303 (109) |
| customer profile history | 13,005,237 | 160,319 | 1.23% | 98,385 / 66,468 (2,397 / 1,685) | 826 / 564 |
| customer preference history | 13,004,126 | 160,319 | 1.23% | 98,436 / 66,514 | 853 / 591 |
| entity registry | 8,214,553 | 205,400 | 2.50% | 20,112 (462) | 155 (1) |
| secondary observations | 8,206,893 | 147,920 | 1.80% | 49,289 (1,254) | 430 (10) |
| account profile | 3,779,741 | 1,883,290 | current only | 4,926 / 4,926 | 44 / 44 |
| engagement status events | 2,654,899 | 51,810 | 1.95% | 18,659 (429) | 196 (6) |
| account household | 1,883,290 | 1,883,290 | 100% | 0 | 0 |
| purchase usage events | 1,582,337 | 15,661 | 0.99% | 5,675 (134) | 0 |
| purchase receipt events | 1,488,997 | 14,742 | 0.99% | 5,357 (127) | 37 (1) |
| each engagement history (5) | ~1,143,000 | 13,810 | 1.21% | ~15,250 / ~14,300 (~370 / ~350) | ~135 / ~130 |
| customer policy history | 9,840 | 125 | 1.27% | 141 / 141 (4 / 4) | 0 |
| calendar / price catalog | 73,049 / 1,436 | same | 100% | 0 | 0 |

Staged rows match the production slice times `f` within 1.5% for every source.
The observed reference metrics in the benchmark region were 3.76 status events
per registry key (target 3.74), 20.1 customer-status rows per engagement-status
row (20.3), 1.06% purchase relationships (1.06%), a 24.1% largest container
(24.3%) and 1.004 registry rows per key (1.004).

Replaying the plan and recomputing all 98 models after each batch, batch 2
changed 63 models and batch 3 changed 25 (row-level `EXCEPT ALL` both ways). The
daily point-in-time models are empty after batch 1 and gain their first row in
batch 2. `skewed` produced the same staged source rows and the same 63/25 changed
models; its effect is on amplification and account-keyed facts:

| Model (SF10) | b1 `normal` | b1 `skewed` | b2 change `normal` | b2 change `skewed` |
| --- | ---: | ---: | ---: | ---: |
| int_target_engagements | 146 | 146 | 0 | 0 |
| int_hist_eligible_status | 527 | 534 | +1 | +1 |
| int_hist_active_candidates_28d | 13,965 | 14,161 | +1 | +1 |
| int_engagement_effective_units | 13,801 | 13,801 | +5,500 / −5,491 | +12,698 / −12,689 |
| int_engagement_status_transaction | 51,375 | 51,375 | +21,006 / −20,577 | +47,568 / −47,139 |
| int_customer_status_transaction | 1,032,930 | 1,032,930 | +11,183 / −516 | +11,183 / −516 |
| fact_engagement_status_monthly_snapshot | 1,077 | 389 | +104 / −96 | +61 / −57 |
| fact_customer_status_monthly_snapshot | 35,469 | 18,139 | +32,834 / −32,688 | +1,686 / −1,603 |
| fact_engagement_status_channel_eligibility_28d_rolling_hist_12m | 23,187 | 12,746 | +3 | +3 |
| fact_channel_eligible_units_hist_12m | 2,014 | 347 | 0 | 0 |
| fact_purchase_quantity_monthly_snapshot | 442 | 442 | +31 / −31 | +31 / −31 |
| dim_household | 821,500 | 821,500 | +2,622 / −2,622 | +2,611 / −2,611 |

`int_engagement_effective_units` and `int_engagement_status_transaction` rewrite
40% (`normal`) and 92% (`skewed`) of their rows for a 1% batch: one container's
re-stamp re-enriches every engagement it hosts. This amplification is in the
unchanged production SQL.

A regeneration after the final correlation tuning reproduced every raw, staged and
batch row count above exactly. It measured a parent capacity/limit correlation of
0.977 (target 0.977), a capacity fallback fraction of 7.2e-5 (8.0e-5), 1.106
policy rows per container (1.106), and registry fanout p99 of 1 and maximum of 94
(1 and 94). The reported/allocated units correlation is −0.61 against −0.39.
The expected value at this coupling is −0.39, but at SF10 the correlation rests on
about 134 purchase engagements, of which only about two have non-default
allocated units, so it is noisy.


## Run the standalone workload

Use Python 3.10 or newer and the pinned DuckDB package:

```bash
python3 -m venv /tmp/extended-tpcds-env
/tmp/extended-tpcds-env/bin/pip install -r src/workloads/extended-tpcds/requirements.txt
```

First generate an ordinary TPC-DS database. For example, using that environment's
Python interpreter, create `base.duckdb` with DuckDB's TPC-DS extension:

```python
import duckdb

with duckdb.connect("base.duckdb") as connection:
    connection.execute("INSTALL tpcds")
    connection.execute("LOAD tpcds")
    connection.execute("CALL dsdgen(sf=0.01)")
```

Extension installation requires network access. An existing database with the
seven required TPC-DS tables can also be used: the three sales tables, `customer`,
`item`, `date_dim` and `time_dim`. Record its actual generator and scale explicitly;
omitted provenance fields are reported as unknown, rather than inferred from size.

```bash
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/generate.py \
  --input-db base.duckdb --output-db extended.duckdb \
  --skew normal --seed 17 --report-date 2002-12-31 \
  --base-scale-factor 0.01 --base-generator 'DuckDB tpcds extension 2.0.1'
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/pipeline.py \
  --database extended.duckdb --all-models
```

The output path must be new. Preparation attaches the input read-only and stores
the generator's entity tables (`xt_*`), the 18 extension sources and the
configuration in the new database. Without `--report-date`, the window ends on
the date of the last TPC-DS sale. A sibling `.generation.json` records the
populations, input row counts/checksums, raw and staged rows per source, staging
selectivity and the observed value of every reference target. Model execution writes
a sibling `.all.pipeline.json` with per-model row counts, build durations and
validation results. Row-count scans run outside the recorded build durations;
these local durations are diagnostic, not a controlled engine comparison.

Omit `--all-models` to run the dependency closure of the 28-day historical channel
eligibility fact and monthly quantity fact. Add `--cohort hot` or `--cohort cold`
for paired bindings. The binding filters `int_target_engagements` and its consumers;
monthly purchase quantity remains an all-purchases control. Each run replaces
materialized model tables, so save artifacts for each binding and run sequentially
on a given database. The point-in-time and historical windows end at
`stg_report_date`, the last loaded day. `xt_run.report_date` is the date after the last refresh.

The tests require no downloads and exercise small TPC-DS-shaped inputs:

```bash
/tmp/extended-tpcds-env/bin/python -m unittest discover \
  -s src/workloads/extended-tpcds -p 'test_*.py' -v
```

## Mutation modes and batch replay

Generate an immutable plan once and replay it for each engine and query binding.
Planning reads the generated database without modifying it. Initial loading and
each batch use typed Parquet row images, checksums and a JSON manifest. The source
pool is prepared outside measured model execution. The report date advances
with the arrival-time batches of the insertion and mixed modes and stays fixed in the others.

OAT preparation represents the 19 wide sources as typed views over shared
entity/event tables. Insert-only planning streams initial images from those
views. Full initial images then provide immutable refresh pools; partial
loads retain complete original pools. Update/delete modes retain mutable working
tables and use the same frozen original-pool contract. After export,
preparation removes its three scratch databases before starting an engine; the
Parquet plan, checksums, source statistics and configuration remain available.
Shared preparation tables use integer account/item keys and reconstruct long
paths in views. Engagement ranking sorts binary hashes and integer row handles;
hash collisions use the original full-path tie-breaker. Exact identity checks
compare adjacent sorted binary keys instead of allocating a global distinct set.
Parquet images use Zstandard level 1 compression and retain the same typed
columns and source values. Initial images of every source with an arrival time
are written in arrival order (then physical ID), so engine files, and the month
partitions of the event feeds, follow time; static sources and refresh images
have no prescribed physical order. Model results never depend on file order.
Source size is set by the TPC-DS scale factor alone.

| Mode | Changes after initial construction |
| --- | --- |
| `insertion` | The next arrival-time slice of every timeline source arrives with its original physical IDs; batches only insert |
| `updates` | Adversarial stress test: randomly selected existing rows change quantity, assessment, parent state, capacity, channel status or offer attributes in place |
| `deletes` | Retention: the oldest whole `event_month` partitions of the five event feeds are dropped; the cutoff advances every batch |
| `repeated_insertions` | The same selected payloads are inserted each round with new physical IDs; business keys and timestamps repeat |
| `mixed` | Retention of the oldest event months, then in-place updates, then the next arrival slice is inserted |

Construct a three-batch mixed-DML run and check all 98 models after each batch:

```bash
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/mutations.py \
  --database extended.duckdb --output-dir /tmp/xt-mixed-plan \
  --mode mixed --batches 3 --initial-pct 100 \
  --insert-pct 1 --update-pct 1 --delete-pct 1
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/benchmark.py \
  --manifest /tmp/xt-mixed-plan/manifest.json --output-dir /tmp/xt-mixed-run
```

Both output directories must be new. `--batches` includes initial construction and
can exceed three. The former `days` mode was removed; `insertion` replays the
same timeline at arrival-time cutoffs. Experiments that request it are rejected.

**Retention deletes.** Real sources, such as the dbt-insights feeds this workload
is calibrated to, are append-only and apply retention by deleting old time
partitions; random in-place deletes are not realistic. A delete batch therefore
drops the oldest months of the five event feeds, by `event_month` (`YYYYMM`;
every feed carries it). `delete_pct` is the share of the current event rows,
summed over the five feeds, to drop, rounded to whole months: months are taken
oldest first and the number kept is the one whose cumulative rows come closest
to that share, never fewer than one month when `delete_pct > 0` (ties keep fewer
months). Rows of every month up to and including the cutoff are deleted in all
regions and cohorts, so a partition is never split. The cutoff is recorded per
batch (`retention_through`, and on each delete operation) and always moves
forward. Attribute histories, the entity registry and static sources get no
retention, so `mixed` never deletes a history version. About a third of the
event rows predate the twelve-month staging window. Until the dropped months
add up to that third, retention removes
only rows older than the window and model results do not change, as with
production retention; larger shares reach into the window.

**Updates** remain the adversarial stress test: seeded hash buckets select
existing rows anywhere in the timeline and rewrite them in place, which real
append-only sources do not do. They touch every file that holds a selected row.

**Partitioned Delta sources.** The Delta engines (local Spark and Spark-OpenIVM,
Fabric and Databricks) create the five event feeds `PARTITIONED BY (event_month)`
and apply a retention delete as `DELETE ... WHERE event_month <= 'YYYYMM'`, a
predicate on the partition column only, so Delta removes whole files and
rewrites none. The integrity guard compares the retained partitions with the
plan's before image. Other sources stay unpartitioned, and DuckDB, PostgreSQL,
RisingWave, Materialize and the streaming engines apply the same before images
by physical ID. This deliberately differs from dbt-insights, whose loader
requires unpartitioned sources.

For repeated insertions, use `--mode repeated_insertions --batches 10 --insert-pct 1`.
Repeated insertions are declared synthetic copies of generated feed rows. They
test multiplicity and deduplication. Ordinary insertions withhold the end of each
feed's timeline, so no row is duplicated. Original TPC-DS remains unchanged. Repeated source-image delivery with the same physical
IDs is a retry scenario and is rejected, rather than counted as another insertion.

Every generated row of an event feed, the registry or an attribute history has a
`load_time`. For
insertion and mixed plans with percentages the cutoffs are the quantiles, at cumulative share
(initial + inserted so far) / (initial + all inserts), of the arrival times of
the in-window, benchmark-region rows of the five event feeds. Every timeline
source is cut at those instants. The initial image holds every row that arrived
by the first cutoff, with `is_current` as of that cutoff: one current version per
key. Each batch then inserts its arrivals with `is_current=TRUE` and does not
update their predecessors. Replaying every batch reproduces the generated final
rows exactly, except that superseded versions stay current; the latest current
version of each key is the generated current row, so staging sees the generated
final state. With a mutation cohort, only that cohort's
rows arrive later; other households load their final state initially. Repeated
insertions instead take a hash-bucket fraction of the frozen event-feed pool. Update percentages sample existing rows in nine mutable sources.
Metadata histories are sampled by the latest current version of each key, and an
update changes that version. Delete percentages are retention shares (above).
Actual affected row counts are recorded per source and operation, and each delete also
records the deleted fraction and the partitions dropped. `source_input_rows` telemetry
reports the physical rows and files written and whether deletion vectors were used. Update and
delete percentages must still sum to at most 100. Fractional percentages are supported.

The `ivm-ds-sf1-update-sweep.json` preset compares one 0.25% refresh,
one 1% refresh, and four 0.25% refreshes on the same initial snapshot.
Update-only plans cut a fixed seeded sequence of hash buckets at cumulative
percentage boundaries. One 1% refresh and four 0.25% refreshes therefore update
the same physical rows to the same final values. A sweep past 100% cycles back
to the first bucket. Actual counts are recorded per table, including updates
that leave row counts unchanged. Mixed-DML plans still select rows per batch.

Updates preserve physical IDs and business identities. Purchase/secondary/receipt
quantities increase by one; engagement assessment keys change; parent state,
store eligibility and account offer toggle; engagement capacity increases by one;
parent capacity/limit increase by one/two. Feeds change independently, modeling
asynchronous observations rather than a coordinated update to an original sale.
Retention deletes remove only event rows, so current metadata is never missing because of a delete.

`--experiment experiment.json` accepts one existing ivm-bench experiment object
or a file containing one `experiments` entry. It honors `batch_1_pct`, `batch_N_pct`
(and `batch_N_insert_pct`), `batch_N_update_pct` and `batch_N_delete_pct`. Generate
the base database at the desired `scale_factor` first; a known mismatch between
that input and the experiment is rejected. Use `mixed` for a mixed-DML experiment.
This imports batch settings for standalone replay. The OAT integration below
uses the same settings and row-image contract directly.

**Single-key change probes.** `mutations.py --change-target hot|cold|pNN` (OAT option
`change_target`, default `default`) keeps the initial snapshot, seed, report date
and SQL of the default plan with the same one-batch schedule
(`paired_default_plan_id`), and replaces batch 2 with exactly one new
`ext_account_profile` version. Fanout is the number of benchmark-region customers
the latest entity registry assigns to an account. `hot` takes the largest fanout,
`cold` the smallest nonzero one, and `pNN` the fanout nearest the NN-th percentile
of active accounts; ties break by `account_id`. Every target changes `usage_type`
from the usage category of the largest-fanout account to the most common other
category, at one second after the latest profile version, so the new version is
the latest and no `dim_account_usage` key is renumbered. Unlike
`--mutation-cohort`, the target does not change which rows a query selects. The
batch manifest records the account, fanout, achieved percentile rank, affected
event rows, transition and initial snapshot digest. Probes need `batches: 2`.

Mutation binding (`mutations.py --mutation-cohort hot|cold`) and query binding
(`benchmark.py --cohort hot|cold`) are independent. A plan records its skew,
source configuration, schedule, seed and mutation binding. Updates carry
before/after images, deletions carry before images, and insertions carry after
images. Adapters must honor batch ordering and the order within a batch (retention deletes, updates, then inserts);
DuckDB uses actual SQL `UPDATE`, `DELETE` and `INSERT`. Integrity failures roll back
the batch. Replaying a committed batch or using another plan is rejected.

The standalone benchmark defaults to all 98 models; `--pilot` limits execution to
the two pilot facts and their ancestry. Validation compares every selected model
against a fresh source replay and full recomputation using `EXCEPT ALL`, preserving
duplicates, nulls and surrogate keys. The reference reverses physical input order
to detect ambiguous winner selection. Independent temporal/quantity checks run
too. Validation is enabled by default; `--no-validate` disables it explicitly.
`results.json` and `work.duckdb` retain each run's evidence and final state.
Source-replay wall time includes integrity guards and is labeled as such. Model
SQL durations and `duration_s` exclude source replay, row counts and reference
validation. These are diagnostic
full-recomputation runs, rather than incremental-engine timings.

Small-input tests cover all 98 models for every mode after every batch, exact
final-state replay of arrival plans, plus atomicity and cohort isolation.

## OAT integration

Run the checked-in [smoke experiment](../src/containers/benchmark-server/experiments/ivm-ds-smoke.json)
(SF 0.01, DuckDB and DuckDB OpenIVM, mixed DML, validation on) through the
existing entry point:

```bash
export BENCHMARK_EXPERIMENTS_FILE="$PWD/src/containers/benchmark-server/experiments/ivm-ds-smoke.json"
bash src/.scripts/benchmark.sh
```

On a laptop, `HOST_CORES=4 HOST_MEMORY=5 bash src/.scripts/benchmark.sh` gives
each serial engine container four CPUs and 5 GiB. The other
`experiments/ivm-ds-*.json` presets cover the SF1, SF25 and SF100 runs, the
single-engine Databricks, Materialize and RisingWave runs, and the update sweep.

Experiments set `"workload": "ivm-ds"` with options under `ivm_ds`:

| Option | Default | Meaning |
| --- | --- | --- |
| `skew` | `normal` | Owner-account concentration, `normal` or `skewed` (see above) |
| `history_changes` | `observed` | `observed`, or `sensitivity` for 25% of new history rows on existing keys |
| `arrivals` | `uniform` | `uniform`, or `bursty` for whole-day loads; needs `daily` insertion batches |
| `mode` | `mixed` | `insertion`, `updates`, `deletes`, `repeated_insertions` or `mixed` |
| `seed` | 17 | Generation and mutation seed |
| `report_date` | `2002-12-31` | Report date after the last refresh; it is one day earlier for each daily refresh before that |
| `history_months` | 12 | History window |
| `batches` | 2 | Snapshots including initial construction; later batches repeat the `batch_3_*` percentages |
| `query_cohort`, `mutation_cohort` | `all` | `all`, `hot` or `cold` |
| `change_target` | `default` | `hot`, `cold` or `pNN` single-key probe; needs `batches: 2` |
| `fallback_policy` | `table` | `strict` rejects a refused `CREATE MATERIALIZED VIEW` instead of using a labelled table |
| `statement_timeout_s` | 300 | Per measured SQL statement |
| `validation_timeout_s` | 14,400 | Per validation statement |
| `databricks_require_serverless` | false | Verify through the API that the SQL endpoint is a serverless warehouse |

Batch sizes use the existing `batch_N_pct`, `batch_N_update_pct` and
`batch_N_delete_pct` names. `batch_N_pct` is `daily` (the default for insertions) or a
percentage; one plan cannot mix the two. `batch_N_delete_pct` is `monthly` or a
percentage. Scale factors may be fractional; TPC-DI still
requires integers. Unsupported engines are rejected before preparation.

**Preparation.** One container generates TPC-DS at the requested scale, the
metadata extension and one immutable mutation plan, cached under
`mount/raw/<SF>/extended-tpcds/<cache key>`. The cache key covers workload,
scale, generation and mutation options, schedule and the preparation version;
validation settings are excluded. Every engine mounts the same plan read-only.
`EXTENDED_TPCDS_PREPARE_MEMORY_LIMIT` (default 128GB),
`EXTENDED_TPCDS_PREPARE_THREADS` (16) and `EXTENDED_TPCDS_PREPARE_SPILL_LIMIT`
(64GB) bound preparation, separately from the timed engines' resources.
`EXTENDED_TPCDS_MAX_TEMP_DIRECTORY_SIZE` (64GB) bounds spill files in the CLI
engines and their reference checks.

**DuckDB and DuckDB OpenIVM.** DuckDB recomputes every materialized model in
dependency order. OpenIVM creates materialized views on initial construction
and calls its refresh API in the same order after each mutation batch.
Classification uses the public `refresh_status` API, including actual strategy
names such as `window_partition` and `group_recompute`: an incremental
classification can therefore include affected partition/group recomputation.
Unknown strategies remain unknown. A rejected `CREATE MATERIALIZED VIEW` can
become an explicitly labeled table fallback under `fallback_policy: "table"`;
`strict` rejects it. Refresh errors and output mismatches always fail rather
than being converted into fallback passes.

**Validation.** Validation uses a fresh source replay and a full recomputed DAG
in another catalog, compares all 98 models with `EXCEPT ALL`, retains
keys/nulls/duplicate multiplicity, and rounds FLOAT/DOUBLE to ten decimal places
using the existing engine verifier. It runs after the batch timer. Result JSON
and CSV include the workload, plan ID, skew/mode/bindings and model
classification counts. Source/model definitions and query binding are frozen for
the run; changing them requires new engine state.

**Spark and Spark OpenIVM** run up to eight ready models per batch. Set
`spark_tunables.dbt_threads: 1` in an experiment (or `SPARK_DBT_THREADS=1` on
the dbt server) for a serial run of the same model path; values above eight are
capped at eight. Both images build the same Livy patch: only `IVM_DS_PARALLEL`
SQL uses its eight-thread pool, with separate Spark SQL sessions on one driver
and one catalog. Source replay, observers and validation stay serial. A model is
released only after its parents commit; on failure, active workers drain and the
checkpoint stays dirty. Strict eligibility checks run on the same pool, all of
them before the first model is built: a check that shared the workers with the
builds would delay them, and that wait could not be taken out of the
maintenance time afterwards. `eligibility_preflight_s` is the wall time of that
pass, not the sum of the individual checks.

**Fabric and Fabric OpenIVM** follow the same rules with the same setting and
default of eight. Fabric's Livy cannot be patched and runs one statement at a
time, so a small Scala program in the driver runs the model SQL on its own
threads, each worker with a new Spark session. Python sends SQL and collects
results through a temporary SQL function, so the program is compiled once per
Livy session and every batch reuses it with new threads. These statements also
appear in Spark's SQL history. A run stays one Livy session and one Spark
application, because OpenIVM accepts one writer. The program runs each statement
once even when Livy loses a reply. `duration_s` of a statement includes the
wait for Livy; `driver_duration_s` in the SQL log does not. Both engines use
`spark.scheduler.mode=FAIR`. Earlier Fabric results ran models one by one
(`model_concurrency: 1`) and are not comparable; `dbt_threads: 1` gives a serial
run of the new path.

**Databricks.** Both Databricks engines release a model once the models it reads
have committed and run ready models on `databricks_dbt_threads` workers (8
unless the experiment overrides it), each with its own SQL session; the batch
records that count as `model_concurrency` and rejects a change between batches.
Sessions use UTC, matching the source timestamps and report dates.
Databricks OpenIVM uses the compiler bridge; it does not create Enzyme
materialized views. Enzyme honors `databricks_refresh_policy` (the presets use
AUTO, or FULL in `-enzyme-full`). Batch artifacts record warehouse size,
Photon/serverless flags, scaling bounds and channel, and configuration changes
between batches fail the attempt. Serverless pipeline workers cannot be equated
to warehouse size, so this compares two product execution paths, not equal
cores. CI serializes Databricks runs against the shared SQL warehouse.

**Spark and Spark OpenIVM** share task slots fairly between concurrently building
models (`spark.scheduler.mode=FAIR`), so a large model does not hold back small
ones. Both engines use the same setting, for TPC-DI as well. Earlier Spark results
used first-in, first-out scheduling and are not comparable.

**DuckDB and DuckDB OpenIVM** keep sources and models in DuckLake, set up as for
TPC-DI: a SQLite catalog, Parquet data files and no inlined rows. OpenIVM keeps its
own metadata in a local DuckDB file and publishes views through DuckLake snapshots.
Results recorded before this change used native DuckDB tables and are not comparable.

**Materialize and RisingWave** create native source tables once and maintain
native materialized views; there is no model-table fallback. Initial Materialize
ingestion uses bounded COPY chunks; RisingWave uses bounded INSERT groups.
Updates apply the typed after images and check both images against the source;
RisingWave has no temporary tables or `EXCEPT ALL`, so the check joins the
unique physical IDs with null-safe column equality. RisingWave uses a six-hour
minimum SST retention window for IVM-DS so backfills can commit when
initialization exceeds the base 30-minute watermark. Refresh completion uses
strict-serializable reads of every Materialize output, or a RisingWave `FLUSH`
followed by output reads. Native per-model refresh-step timings are unavailable
and reported as unsupported.

**Feldera and DBSP.NET** share typed Delta row-image replay, retain their
deployed circuit across batches and write all 98 observable outputs.
Unsupported target SQL is a compile failure, never a silently removed model or a
recomputation fallback. Per-model SQL timings are unavailable for these
whole-program engines. Validation and source guards read outputs through
DuckDB's Delta reader, which honors deletion vectors.

**Tests.** CI runs `tools/scripts/github/run-unit-tests.sh`. To run the same
tests locally, install `src/workloads/extended-tpcds/requirements-test.txt`,
then use `python -m unittest discover -s DIRECTORY -v` for
`src/containers/benchmark-server/tests`, `src/containers/dbt-server/tests`, and
`src/workloads/extended-tpcds`.

## Workload structure

Retain the 96 materialized model roles and add two: 19 staging models, 44
intermediates, 11 dimensions, 23 facts and one metadata model in total. Preserve the dependency graph,
shared intermediates and roughly ten model levels, counting staging as level one.
The checked-in SQL dependency graph matches the model mapping; the metadata
model retains its four logical ordering dependencies even though its SQL is constant.

The 23 facts comprise three measures (active, evaluated and channel eligibility)
at three window widths (1, 7 and 28 days), both at one report date and over a
12-month history; four monthly snapshots; and a wide summary of the three
windows. Shared results remain materialized rather than being expanded into
independent queries. The ingestion metadata model follows the four monthly
facts, matching the original dependencies.

The complete [model mapping](../src/workloads/extended-tpcds/model-mapping.csv)
records each original role, retail model name, dependencies, grain, cardinality
rule and committed seed row count. Seed counts describe the original small run
only; they are not scaled production predictions. `int_engagement_channel_assessment`
is retained as a standalone output even though no original model consumes it.

```mermaid
flowchart LR
    B[TPC-DS tables] --> E[Generated metadata and observations]
    E --> S[19 staging models]
    S --> L[Account and customer lookups]
    S --> R[Raw engagement observations]
    L --> A[Eligible observations]
    R --> A
    D[Report dates and window offsets] --> C[Window candidates]
    A --> C
    C --> K[Latest observation per engagement and report date]
    L --> K
    K --> F[Active and evaluated facts]
    K --> U[Three channel assessment rows]
    U --> Q[Channel eligibility facts]
```

**Moving report date.** Production's windows end at the current date. Here
`ext_report_date` gets one row when a day closes, and `stg_report_date` keeps the
latest, so each daily refresh advances the date by one day. The calendar spine, the raw
status history and the three point-in-time models join it with a date-range predicate.
The point-in-time models also rank by the date last. It is the same on every row, but
strict incremental engines require an ordering that no two different rows can tie on.
Rows therefore leave a window without any change to their own source, and every row of
the nine point-in-time facts changes because it carries the date. Three things keep the
date after the last refresh as a literal: the month-grained retention filters in
staging, the 365-day filters of the monthly models, which staging already bounds, and
the constant metadata timestamps. With percentage batches the date is the last day
that a cutoff closes, so a small batch may not advance it.

**Wide union.** `int_customer_universe` collects customer paths from 14 models and a
constant sentinel in a 15-way `UNION ALL` under `DISTINCT`, the shape of production's
customer list. It is an added output that no other model reads.

**Other deviations from the production SQL.** Nine staging models rank the versions of a
key, because sources are append-only and several versions can be marked current.
`int_hist_report_window_dates` uses an equality join with the result of production's cross
join. `fact_engagement_status_evaluated_daily_hist_12m` adds a running aggregate. All
other models have the operator counts of the reference revision.

## Retail entities and ownership

Use a customer-item engagement as the repeatedly observed entity. Each engagement
receives repeated status events and observations over time (3.74 status events
per keyed engagement at production density). This makes the ranking operations
substantive; ranking by a unique sales line would not.

Keep business engagement IDs distinct from registry keys. A registry key identifies
a registration incarnation; several registry keys may refer to the same business
engagement. Historical snapshot ranking partitions by registry key, while monthly
status ranking partitions by business engagement ID. Physical registry history
rows have their own unique row IDs and may repeat a registry key before staging
deduplication. The cardinality utility takes registry keys as its entity identity.
The current generator creates one registration incarnation per engagement, mostly
with one physical registry version (production's 1.003 rows per key). Multiple incarnations remain a future
scenario; the separate identity columns retain that distinction in the queries.

| Insights role | Retail interpretation | Origin and identity |
| --- | --- | --- |
| Instance | Customer-item engagement | Path from the owning account, `i_item_id`, region and replica |
| Machine | Customer profile; container customers host engagements | TPC-DS `c_customer_id`, region and replica |
| Subscription | Purchasing or loyalty account | Generated account; customers draw an owner from the `skew` distribution |
| Tenant | Loyalty household | Generated household with several accounts |
| Customer reporting identity | Household reporting identity | Generated household identifier |
| Meter | Product price catalog entry | TPC-DS item business ID and generated price metadata |
| Databases attached to instance | Order lines attached to engagement | Generated registry children (164,809 at SF100) |
| Three migration targets | Store, catalog and web eligibility | Generated, nullable channel assessments |

Households are explicit extension records. TPC-DS `household_demographics`
describes demographic categories, not individual households, and must not be
used as a household identity. Accounts and households also prevent the ownership
fallback queries from collapsing into repeated joins on the same customer key.

Generator version 4 no longer normalizes the sales tables into purchase events.
Sales lines set the scale (`f`); customer and item business IDs name customers
and engagements; the calendar and price catalog come from `date_dim` and
`item`. Paths carry the region and a replica number when a population exceeds
the TPC-DS vocabulary.

Raw TPC-DS remains reproducible and separately addressable; the `normal` and
`skewed` datasets have different cache identities.
TPC-DS inventory can be used in later scenarios, but its weekly observations and
small warehouse dimension do not drive this engagement pipeline.

## Metadata extension sources

The 19 staging roles read these source relations. Source preparation, including
the TPC-DS projections, is outside the 98-model analytical DAG. The benchmark must
report preparation separately from initial pipeline construction and maintenance.

| Extension source | Purpose |
| --- | --- |
| `ext_entity_registry` | Versioned customer, engagement and order-line identities; parsed parent-child paths |
| `ext_price_catalog` | Product price and classification metadata, including deliberately missing catalog entries in configured scenarios |
| `ext_purchase_usage_events` | Normalized sale quantities and timestamps |
| `ext_account_profile` | Account ownership, household reporting identity, offer and usage attributes |
| `ext_calendar` | Projection of non-null TPC-DS dates; missing purchase dates are quarantined |
| `ext_customer_policy_history` | Nullable policy attributes with timestamps and multiple versions |
| `ext_engagement_service_history` | Engagement service role and effectivity |
| `ext_engagement_activity_history` | Observed, reported and unknown activity modes |
| `ext_engagement_capacity_history` | Relationship type, parent customer and reported/allocated units |
| `ext_engagement_channel_history` | Store/catalog/web eligibility, assessment key and observation timestamps |
| `ext_engagement_status_events` | Repeated observations of engagement state |
| `ext_engagement_product_history` | Product tier/version attributes for engagement lookups |
| `ext_customer_profile_history` | Parent capacity/limit measures, platform and channel flags |
| `ext_customer_preference_history` | Preference type and SKU-like category with normalization cases |
| `ext_customer_status_events` | Repeated parent state, including inactive states |
| `ext_purchase_receipt_events` | Timestamped JSON observations for parsed fallback data |
| `ext_engagement_observation_events` | Secondary observations, including string-encoded unit measures |
| `ext_account_household` | Account-household relationships for ownership matching |

All extension identities and payloads are generated from TPC-DS keys and a fixed
seed. Production rows and original seed CSVs are not inputs to the extension.

## Data profiles and join crossing correlations

[profiles.json](../src/workloads/extended-tpcds/profiles.json) holds the measured
production reference statistics and, in its `generation` section, every target
the generator uses. The `native`, `calibrated` and `jcc_stress` profiles of
generator versions 1–3 were removed; one generator now targets production, with
the `skew`, `history_changes` and `arrivals` options (above).

`generate.statistics` reports, for every reference metric, the observed value
in the benchmark region next to its target, plus raw rows, staged rows and
staging selectivity for each source. Metrics the generated data cannot express
(for example raw registry fanout tails) report `null` rather than a fabricated
value. Joint distributions that production does not identify remain
assumptions, among them uniform event times within the window, and the attribute-change probabilities.

Hot and cold household cohorts split households by parity of the household
number; engagements inherit their container's cohort. Under `skew: skewed` the
largest owner account carries 83.4% of the benchmark region's customers, so the
same cohort predicate selects very different downstream work.

JCC-H correlates hot foreign keys with predicates across joins and provides normal
and skewed bindings for the same query templates. Adopt that experimental pattern,
without claiming that the resulting workload reproduces production. For example:

1. Assign equally sized hot and cold household cohorts using a seeded permutation.
2. Concentrate ownership with `skew: skewed` (production's 83.4% largest-owner
   share) and compare with `normal` (25%). Generator versions 1–3 instead
   reassigned 25% of observations to five hot engagements (`jcc_stress`); that
   profile was removed.
3. Give the cohorts comparable household-row frequencies and report both
   household selectivity and observation selectivity. The same household predicate
   can then select very different amounts of downstream work.
4. Run the same templates with hot and cold cohort bindings, and record the
   resulting per-key candidate and aggregation distributions. A 25% input hot-key
   share alone is not sufficient evidence of join-crossing effects.

Metadata-only correlation is one valid scenario. Reassigning sales customers or
items is another, and must be declared as a working-data transformation. Reassign
customers per complete order, consistently across its lines and linked returns;
reassign items consistently with sales/returns keys and item effectivity dates.
Keep the lineage from each transformed row to its original source line. Changes
to row counts, dates, quantities or replication each need their own setting.

Construct hot-key ownership first, then assign events and metadata conditionally.
Drawing every field independently loses the correlations being tested. Preserve
unique physical primary keys and known functional dependencies; distinguish
multiple history versions from duplicate current rows. A tail maximum such as
94 does not specify how often that tail should occur.

Before timing a dataset, emit an achieved-statistics report: physical and business
key counts, rows per entity, full/staging row counts, predicate selectivity, missing
references, raw and post-deduplication fanout, versions per key, candidate expansion,
group counts and hot-key shares. Record the generator version, TPC-DS version,
base scale factor, extension seed, skew, bindings and every transformation.
Failed calibration must be visible, not reported as successful fidelity.

## Cardinality contracts

Separate exact counts on a generated dataset, structural bounds and estimates of
production behavior. Source profiles distinguish the full raw table, the staging
predicate slice and the sample population. Use the staging slice to calibrate
the analytical input and the full table only when modeling scans and pruning.

For eligible events at effective date `d`, let `m_W(d)` be the number of report
dates whose width-`W` window includes `d`. Then candidate rows are exactly
`sum_d N_eligible(d) * m_W(d)`, including duplicate event rows. For consecutive
report dates `m_W(d) <= W`, so candidate rows are at most `W * N_eligible`.

The SF 0.01 stress run below predates generator version 4 (it used the removed
`jcc_stress` profile) but still demonstrates why a single scale multiplier is
insufficient.
The same templates and metadata include 250 hot and 251 cold households, with
these measured counts at seed 17 and report date 2002-12-31:

| Historical 28-day stage | Hot binding | Cold binding |
| --- | ---: | ---: |
| Eligible observations | 3,684 | 2,090 |
| Window candidates | 93,978 | 54,910 |
| Selected engagement/report-date rows | 53,106 | 54,756 |
| Three-channel unpivot rows | 159,318 | 164,268 |
| Channel eligibility fact rows | 85,866 | 85,305 |

More hot observations expand the candidate relation, but ranking collapses their
concentrated repetitions. Selected rows can therefore be fewer even when candidate
rows are greater. The monthly quantity control has 6,595 rows under both bindings.
These are exact counts for this generated scenario, not production predictions.

Ranking reduces candidates to one row per `(report_date, engagement_registry_key)`.
Count the union of covered report dates per engagement rather than multiplying
an event count by a seed-derived reduction ratio. Left enrichment preserves this
count only when every lookup is unique on its actual join expression; measure
the enriched count separately. Unpivot produces exactly three rows per enriched
engagement snapshot. Final fact counts require distinct joint grouping tuples.

The [cardinality utility](../src/workloads/extended-tpcds/cardinality.py) calculates
candidate and selected counts from eligible event dates without materializing
every candidate. Its three-way unpivot count is the structural expectation before
any enrichment fanout. It also reports the report-date map size and amplification.
These are output relation counts, not physical bytes or engine auxiliary state.

For example, run the provided fixture:

```bash
python3 src/workloads/extended-tpcds/cardinality.py \
  --events src/workloads/extended-tpcds/fixtures/eligible-events.csv \
  --report-start 2002-01-02 --report-end 2002-01-04 --windows 1 2 3
```

Production-reference statistics do not identify all joint distributions. In
particular, eligibility among events is not the fraction of eligible dimension
rows, and the fraction of inactive historical parent events is not the fraction
of parents whose latest state is inactive. Unknown conditional distributions
remain explicit assumptions and are varied independently.

## SQL translation and maintenance semantics

Translate the shared macro families once and instantiate their window variants.
Keep inner, left, full and anti joins; union distinct versus union all; nullable
join normalization; entity-level deduplication; parent-level distinct sums; and
the original materialization boundaries. Column renaming alone is insufficient.

The monthly quantity fact groups by engagement and catalog entry even where those
identifiers are omitted from the final projection. Preserve that hidden grain and
bag semantics. Do not merge apparently identical output rows. Global row-number
surrogate keys are retained initially because a new ordered member can renumber
existing outputs. A stable-key variant is a separate experiment.

The report date is data, not a compiled literal, so its advance is ordinary view
maintenance. Define
inclusive day boundaries explicitly, including events on the report date with
non-midnight timestamps. Test the original point-in-time and historical branches
for differences before selecting their translated semantics.

Specify full tie-breaking orders for latest rows and explicit frames for
`FIRST_VALUE` with ignored nulls. A latest-non-null intent is not automatically
equivalent to an ordered window's default frame followed by `SELECT DISTINCT`.
Exercise leading nulls, equal timestamps and different channel status histories.
Any intentional correction to the original behavior is documented in the mapping.

The DuckDB translation uses an explicit full-partition frame for latest-non-null
channel values, date-inclusive point-in-time windows and hidden business IDs as
monthly quantity surrogate-key tie breakers. Equal-time fallback observations
choose the greatest non-null reported units; channel/assessment lookups use
explicit payload tie breakers. Preference normalization uses a
retail-oriented regex, and offer buckets use retail categories. Casts translated
from Spark use DuckDB `TRY_CAST` where the source's permissive cast returns null.
The monthly engagement snapshot casts each fractional effective-unit contribution
to `DECIMAL(28,10)` before summing, then rounds the exact sum half away from zero
before converting it to an integer. Ten fractional digits match the floating-point
comparison precision used by the benchmark; eighteen integer digits accommodate
the generated capacities. This explicit precision prevents parallel floating-point
reduction order from changing integer results at half-unit boundaries. It also
preserves half-away-from-zero rounding on engines whose integer casts truncate.
See [translation provenance](../src/workloads/extended-tpcds/translation.json).
Other original latest-row orderings remain intact: conflicting payloads with equal
ordering timestamps in additional metadata-arrival scenarios need an explicit tie
policy. Equal-time parent states use status descending, so inactive wins active
ties. Equal-valued effective-unit candidates prefer parent capacity, then engagement
units, then receipt units. This affects capacity division when tied source values
would otherwise select different fallback branches. These intentional choices
make the supported mutation schedules deterministic under changed input order.

Historical household joins use `IS NOT DISTINCT FROM` rather than an
equivalent equality/null `OR`, which planned as a nested-loop join. The
historical date-window model joins on day-of-month parity; both parity keys hold
all 28 lags, so each input row still produces 28 output rows.

Engine dialects keep these semantics. Feldera gets `POSITION(needle IN
haystack)`, an explicit precision 0 for unary `ROUND` (its unary decimal `ROUND`
rounds ties to even), and whole-partition `FIRST_VALUE IGNORE NULLS` lowered to
`FIRST_VALUE` with an `IS NULL` ordering prefix; prefix frames are rejected
rather than rewritten.

Generate an initial state and deterministic changes: new purchase/activity events,
late observations, metadata updates, parent activation changes, missing dimensions
arriving later and deletion of a winning latest row. Hot and cold update cohorts
must be reported separately from hot and cold query bindings. Each engine receives
the same ordered mutations and snapshot boundaries.

## References

- [TPC-DS specification](https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf),
  especially sales identities, inventory frequency and table scaling.
- [JCC-H paper](https://ir.cwi.nl/pub/27429/27429.pdf) and
  [generator](https://github.com/ldbc/dbgen.JCC-H). JCC-H motivates the paired
  bindings and cross-table correlations; it does not establish a production data model.
- [Insights source profile](https://github.com/mdrakiburrahman/dbt-insights/blob/54711257f95d561e00305be33272daba87988da1/docs/PROFILE.md),
  [methodology](https://github.com/mdrakiburrahman/dbt-insights/blob/54711257f95d561e00305be33272daba87988da1/docs/PROFILE-METHODOLOGY.md)
  and [seed output baseline](https://github.com/mdrakiburrahman/dbt-insights/blob/54711257f95d561e00305be33272daba87988da1/scripts/expected-output.json).
  The production profile was collected in August 2026; the reproducible seed
  project uses a frozen report date of 2025-11-03.
