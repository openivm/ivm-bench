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

**Generator version 4 (December 2026).** Source data is now sized and shaped
from the production dbt-insights predicate slices; see
[Production-calibrated generation](#production-calibrated-generation-generator-version-4).
The `profile` and `source_size_gb` options were removed and the only generation
knob is `skew`. Every result section below that is dated before December 2026
predates this redesign. Those sections are kept as history; their row counts,
source sizes and timings do not describe the current dataset.

**Refresh batches.** Insertion and mixed batches are the next slice of one
generated event timeline. Every source with arrivals is cut at the same instants:
event feeds append, registry entries are born, and attribute histories receive
new versions. The cutoffs are cumulative-share quantiles of the arrival times of
in-window, benchmark-region events, so `100/1/0.01` gives batch 2 about 1% and
batch 3 about 0.01% of that event volume. Arrivals only insert: a new history
version is inserted current (`is_current=TRUE`) with its original physical ID,
and its predecessor is not updated. The nine history staging models keep the
latest current version of each key (`ROW_NUMBER()` by `effective_start`, then
`_source_row_id`), as dbt-insights derives current state from append-only feeds.
Most new versions are re-stamps of unchanged attributes, as in production.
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
Spark OpenIVM and Fabric OpenIVM run before each initial creation, and the
removal of its stub. `classification_probe_s` reports DuckDB OpenIVM asking how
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
Older IVM-DS runs could record the flag as ON while bypassing profiling;
the flag alone is not evidence that those runs contain native profiles.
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

`experiments/ivm-ds-sf100.json` selects all ten engines serially, one
repetition, insertion `100/1/0.01`, validation ON and 256 Spark shuffle
partitions. SF100 is the TPC-DS scale factor; the IVM-DS sources follow from it
(about 1.07 billion raw rows, see
[sizes](#production-calibrated-generation-generator-version-4)). Shared source
preparation runs once; each engine replays the same immutable plan and retains
its state across the two refreshes. Engine-run notes later in this section that
are dated before December 2026 used the earlier generator.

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

This run updates native DuckDB OpenIVM to `f9a49cf1f648ecf8f696c683ee1c61248ae459ff`
with its DuckDB/CI-tools submodule revisions and DBSP.NET to upstream
`ffb54826f515f360808fa1b2ce9e9a0344df74ad` (including the validated spill fixes).
The compatible Spark/Fabric WF wrapper is `06177883` (which contains PR #62's
current head plus integration fixes), with its DuckDB 1.5.2 JNI build. It keeps
whole-window writes as DELETE/INSERT when downstream MVs need their CDF changes,
avoiding a replacement-triggered full-recompute cascade. Full-refresh writers
also use the engine's scoped broadcast protection. With profiling enabled,
strict runs reject runtime full refreshes of models classified as incremental
and retain their profiles for diagnosis.

Native profile exports resolve internal MV IDs through `openivm_views` before
matching model names. The three-batch local fixture validated all 96 models in
each batch and exported profiles for all 96; it is not SF100 acceptance.

Merged main's relay fix (#105) uses `IMDS_RELAY_TEMPORARY_SAS_URL` in the CI
environment. The readiness check follows this new contract and reports missing
configuration without exposing the signed URL. The earlier SF1 run on
2026-11-18 lacked the then-required relay credentials and did not execute Fabric;
acceptance of the replacement authentication path still requires a fresh run.

The successful SF25 DBSP.NET and Feldera runs each passed 288/288 comparisons;
their exact timings and source revisions are retained in the acceptance JSON.
Their runner log reports 32 host cores and 251 GiB, dynamically split into
27 cores / 210 GiB for the streaming engine and 5 cores / 41 GiB for dbt-server.
Compose defaults of 32 cores / 120 GiB were overridden and are not the measured
container allocations.

### Source-size contract and expansion audit (2026-11-10)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

The SF1/SF25/SF100 experiment files now set `extended_tpcds.source_size_gb` to
1/25/100 respectively. This targets the **complete initial extended source
export**, after generating metadata and histories, within 10%. GB is decimal;
the measured basis is the sum of Parquet column-chunk `total_uncompressed_size`,
before ZSTD compression but after Parquet encoding. It is not expanded string
payload size, RAM, engine storage or total materialized-model storage. Compressed
file bytes and rows are recorded separately for every initial table. Refresh
files, base/scratch databases and independent validation copies are excluded.
All engines receive exactly the same immutable source plan.

The base TPC-DS SF is selected from a small real export and corrected using
measured bytes, with at most four generation attempts. Each attempt regenerates
the whole relational dataset; individual tables are never independently trimmed.
The pinned [DuckDB generator](https://github.com/duckdb/duckdb/blob/v1.2.1/extension/tpcds/dsdgen/dsdgen-c/scaling.cpp)
uses whole-number row-count scales above SF1; estimates in that range are rounded
to avoid repeated truncation and unnecessary regeneration.
Out-of-tolerance candidates are discarded, and a plan is published only when it
meets the size contract. A failure to converge fails preparation before engines
start. The actual base SF, signatures, achieved counts, sizing attempts and byte
totals are retained in `preparation.json` and benchmark source-count artifacts.
Generator v3 is unchanged; preparation recipe v8 rejects older caches.

Without `source_size_gb`, `scale_factor` retains its previous meaning: the base
TPC-DS generator SF, with an unconstrained extension. When overriding an experiment,
set `source_size_gb` explicitly too; it does not inherit a `scale_factor` override.
Byte targeting requires a 100% initial snapshot and does not support days mode.
SQL templates, history length, calibrated predicates, static-reference handling,
physical-key checks, refresh percentages and independent validation are unchanged.
This changes the generated population and makes historical timings incomparable
to the newly sized experiments.

The [SF25 expansion audit](../src/workloads/extended-tpcds/validation/source-size-audit.json)
records 126,548,911 base rows across the seven used TPC-DS tables, but
**2,487,948,819 extended source rows** and **4,765,011,277 rows across 96
materialized models** in the prior calibrated run. There are 122,579,322 dated
purchases and 120,324,287 distinct engagement identities. Two metadata versions
across five histories, registry entries and 450,235,557 generated status events
then expand those entities. SF25 was never a 25 GB extended-input guarantee.
An existing real base-SF1 export measures 1.397 GB compressed and 12.776 GB in
uncompressed Parquet column chunks; multiplying that observation is only an
estimate, not an SF25 byte measurement.

This audit also compares all 18 staging populations to the pinned Fabric
predicate slices. For example, per engagement-status row:

| Staging population | Generated SF25 | Fabric predicate slice |
|---|---:|---:|
| Engagement activity | 0.26725 | 0.26769 |
| Purchase usage | 0.05436 | 0.30695 |
| Customer status | 0.05436 | 20.29350 |
| Account profile | 0.00155 | 36.50574 |

The reference slices are not complete raw source tables. A global size correction
does not repair these relative-volume differences or establish unknown production
window/final-group counts. The calibrated scenario matches four marginals; it
remains a Fabric-inspired workload, not a production-cardinality reproduction.

A real local 250 MB target achieved **247,730,531 uncompressed bytes (−0.91%)**,
25,511,726 compressed bytes and 1,978,819 initial rows. All 96 models passed
independent bag comparisons after initialization and both 1%/0.01% refreshes:
**288/288 checks, zero differences**. This verifies sizing/replay correctness,
not SF25 engine performance.

The real 25 GB source-size check achieved **25,440,545,552 uncompressed bytes
(+1.76%)**, **2,814,847,278 compressed bytes** and **201,620,651 initial rows**.
All 18 physical-ID/coverage checks and refresh planning completed. That is 12.34×
fewer source rows than the previous base-SF25 setup. This check used the initial
correction loop before whole-number scale rounding was added; its four attempts
took 946.9 s locally at four threads / 2 GB memory / 16 GB spill. It is not a
timing result for the final estimator. The smaller replay above and 51 workload /
116 benchmark-server tests passed at that revision.

The new size contract subsequently passed Spark OpenIVM in
[42997087685](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/42997087685):
all 288 model comparisons had zero differences. Initial / 1% / 0.01% measured
source-replay and model-command times were 1,378.36 / 983.88 / 905.47 seconds;
validation and post-build counts are excluded. Preparation took about four
minutes, and the entire job including validation took 2h12m.

The other eight-engine sweep
[43024951661](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43024951661)
failed twice during shared image preparation, before creating any experiment
results. Attempt 1 timed out contacting Launchpad; attempt 2 could not resolve
`archive.ubuntu.com` or `security.ubuntu.com` inside the classic Docker builder.
These are setup failures, not failures of the eight engines. The required image
builds now use the runner's host network through Compose `build.network`; runtime
network settings, engine/data pins, SQL and resource allocations are unchanged.
GCI records bounded host/default-bridge/build-host DNS probes before expensive
work, so another resolver failure is visible immediately. Dockerfiles and the
existing signed PPA setup are unchanged. The corrected sweep below completed
image preparation and attempted all eight engines.

### Validated SF25 results (2026-11-12)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

[43073736234](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43073736234)
passed DuckDB, DuckDB OpenIVM, Spark, Databricks Enzyme and Databricks OpenIVM.
Each passed all 288 model comparisons. Both Fabric engines subsequently passed
in [43200988469](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43200988469).
Together with the earlier Spark OpenIVM run, eight engines have complete
validated results. These are single observations
of harness source-replay plus model-command time, excluding preparation, counts
and validation. Totals sum the three measured batches, not experiment wall time.

| Engine | Initial | 1% refresh | 0.01% refresh | Total |
|---|---:|---:|---:|---:|
| DuckDB | 00:07:30 | 00:04:38 | 00:04:44 | 00:16:52 |
| DuckDB OpenIVM | 00:13:40 | 00:02:01 | 00:01:53 | 00:17:35 |
| Spark | 00:11:26 | 00:08:51 | 00:08:54 | 00:29:11 |
| Spark OpenIVM (earlier run) | 00:22:58 | 00:16:24 | 00:15:05 | 00:54:28 |
| Databricks Enzyme | 01:18:13 | 01:28:47 | 01:32:41 | 04:19:42 |
| Databricks OpenIVM | 00:13:42 | 00:19:39 | 00:23:24 | 00:56:45 |
| Fabric JVM 3.5 | 00:25:17 | 00:16:02 | 00:15:11 | 00:56:29 |
| Fabric OpenIVM JVM 3.5 | 00:30:46 | 00:19:18 | 00:19:35 | 01:09:40 |

All three contributing runs have identical plan `69589bd87ec0e895`, dataset
`c2724495535a6f94`, preparation recipe, source configuration (including base
checksums), all achieved statistics, and every initial/refresh table count.
There are 201,620,651 initial source rows. Spark tunables also match, including
256 shuffle partitions. Byte-identical Parquet files are not claimed. The
[machine-readable results](../src/workloads/extended-tpcds/validation/sf25-results-20261112.json)
retain exact seconds, provenance and the source-identity checks.

The overall sweep failed because both Fabric engines timed out through the
identity relay before initialization, and Feldera's pipeline UID could not
create its Delta output directories under the dbt-owned work directory. These
three had no valid performance results at that point. The streaming wrapper now creates an
accessible output parent while retaining checkpoint ownership; a restrictive
umask regression test and all 16 streaming tests pass. Fabric reruns include a
secret-free host-to-relay probe to distinguish host reachability from sidecar
connectivity. Authentication remains required. The remaining three engine
outcomes required reruns; the later Fabric runs passed. No upstream Feldera or
Enzyme code was changed.

Feldera follow-up [43200965698](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43200965698)
completed initialization after the permission fix, but only 92/96 comparisons
matched. Differences were `dim_household` (2), `stg_entity_registry` (1,149),
the monthly engagement snapshot (32,028), and 28-day eligibility history
(11,564). Refreshes did not execute, so it has no validated performance result.

The result reader also lacked support for Feldera's documented
[unindexed Delta CDC output](https://docs.feldera.com/connectors/sinks/delta/).
It now folds full-row insert/delete multiplicities, including duplicate and
NULL rows, rather than counting every change as a live row. Unkeyed `u` events,
negative multiplicities, incomplete CDC metadata and unexpected schema widths
fail explicitly. Ordinary Delta state tables retain their existing reader.
This changes observer/count/validation interpretation, not source data, queries
or upstream Feldera. Per-model encoding and bounded raw mismatch samples are
retained to diagnose any remaining failures. The existing full-bag correctness
gate is unchanged.

The next Feldera attempt,
[43235024115](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43235024115),
completed execution but the validator raised `Corrupted uncompressed string
segment: offset table overlaps the dictionary` inside the comparison query.
This is not a passing result or evidence identifying a Feldera SQL bug. The
validator now builds its independent reference DAG in a temporary disk-backed
database and materializes each observed output once before comparing both
directions. This avoids evaluating the CDC aggregation twice and compares a
single captured snapshot even if the external Delta table advances. Nineteen
streaming tests pass, including a changing-output snapshot test and preservation
of the failing model/stage after an exception. Partial progress also records the
DuckDB version and settings. Full 96-model bag comparison remains required;
the large SF25 case still requires all three batches to pass.

Follow-up [43328052708](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43328052708)
completed all 96 initialization comparisons with DuckDB 2.0.0 and confirmed
that every Feldera output uses CDC encoding. **95/96 models matched**: household,
registry and 28-day eligibility history now pass. Only
`fact_engagement_status_monthly_snapshot` differs (32,028 bag differences;
15,159,841 rows on both sides). The output Delta version remained 1 throughout
the comparison. Saved samples differ in the final integer units count.

Feldera's [decimal runtime](https://github.com/feldera/feldera/blob/3d952e22a221aff3ccff780db8f1e46c1b5beaae/crates/sqllib/src/decimal.rs#L290)
implements unary `ROUND(decimal)` with ties-to-even, whereas `ROUND(decimal, 0)`
uses [half-away-from-zero rounding](https://github.com/feldera/feldera/blob/3d952e22a221aff3ccff780db8f1e46c1b5beaae/crates/fxp/src/fixed.rs#L417).
Thus the unary call can produce 0 for 0.5 where DuckDB produces 1. The Feldera
SQL renderer now supplies explicit precision 0 for unary `ROUND`; existing
explicit precisions and other engines are unchanged. Twenty-one streaming tests
cover signed half ties, explicit precisions and the monthly snapshot after
latest-event deduplication. Follow-up
[43412683862](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43412683862)
confirmed that the explicit final `ROUND(..., 0)` alone does not fix the
32,028 monthly bag differences; refreshes did not execute.

The earlier conversion also matters: Feldera's
[DOUBLE-to-decimal conversion](https://github.com/feldera/feldera/blob/3d952e22a221aff3ccff780db8f1e46c1b5beaae/crates/fxp/src/fixed.rs#L911)
truncates to the requested scale, whereas DuckDB rounds. Three `1/6` units become
`0.4999999998` after truncation and summation, versus `0.5000000001` after
rounding, so the final integer counts differ. The shared monthly model now
makes ten-decimal rounding explicit **before** casting and summation.
An independent local replay of that cast behavior on 339,195 saved transactions
reproduces 370 bag differences; explicit rounding removes all 370. DuckDB's
165,616 monthly rows are identical before and after this clarification.
The regression fixture also exercises three fractional engagements in one
monthly group using a truncating decimal conversion. These local results are
not Feldera end-to-end acceptance. The eight successful engine timings above
precede this SQL clarification; source data, cardinalities, query structure,
validation tolerance and upstream engine code are unchanged. SF25 validation
of initialization and both refreshes remains required.

Run [43514997770](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43514997770)
reduced the monthly snapshot's symmetric bag differences from 32,028 to 14.
All 96 initialization models were checked and 95 matched; refreshes did not
execute. Remaining samples have eleven engagements and integer units of 1 in
Feldera versus 2 in the reference, with matching keys and row counts.

There is still a binary scaling boundary after floating-point rounding:
`ROUND(3/22, 10) * 1e10` evaluates to `1363636363.9999998`.
A truncating scaled cast loses the last decimal unit; eleven such values sum
below 1.5 instead of above it. A deterministic fixture reproduces both signs
of this eleven-row failure. The model now converts to `DECIMAL(38,20)` first,
rounds in decimal arithmetic, then narrows to `DECIMAL(28,10)` before summation.
This retains the original 18 integer digits and adds ten fractional guard
digits for the initial conversion. It removes the floating-point round-trip
at the target scale without changing the validation tolerance. The local
165,616-row snapshot is unchanged; full SF25 acceptance is pending.

The branch incorporates `main` at `fef6041`, including its shared SQL catalog,
CI/GCI entry points, cleanup isolation and default engine updates. IVM-DS
retains its standalone query catalog; its adapters select DuckDB or Spark SQL explicitly
when using the shared comparison templates. The Spark WF test pin is
still required until that feature is merged upstream. Local checks cover 151
benchmark-server tests, 305 dbt-server tests and 51 workload tests, plus catalog
generation, checks, parity and guard validation.

The early SF1/SF25 engine runs used the `native` control profile. They
preserve the translated query roles, but are **not a cardinality-calibrated
reproduction of the original Fabric workload**. Native generation assigns every
engagement a purchase relationship and about 75% non-null channel assessments;
the reference staging slices report about 1.06% matching relationship rows and
0.093–0.102% non-null assessments. At SF25, 120,324,287 generated engagements give
one current health row each, versus 138,099 instance-health staging rows in the
reference profile. These are different populations, not a production scale-factor
mapping. Neither source marginals nor the small referentially closed seed data
establish production intermediate, window-expansion or final-group cardinalities.
The SF1/SF25/SF100 experiment files now select `calibrated`, matching four measured
marginal targets instead of the native control's dense predicates. This is a
Fabric-inspired scenario, not a validated production-cardinality reproduction:
downstream counts and the remaining joint distributions still require measurement.
The generator/API default remains `native`; setting `extended_tpcds.profile` to
`native` selects that control with the same query templates and mutation settings.

### Calibrated-profile local check (2026-11-06)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

The experiment files now select the existing calibrated scenario. Generator v2
also removes the shared-rank coupling between purchase eligibility and the
optional fourth status observation. This changes source distributions; it is not
an engine optimization. Query templates, base TPC-DS rows, report date, refresh
percentages and resource limits remain the same between the controls below.

A sequential local SF0.1 comparison used DuckDB 1.2.1, four threads, 4 GB memory,
16 GB spill, seed 17, report date 2002-12-31, 12 history months and insertion
100/1/0.01. Base-table row counts and checksums matched. Each profile passed all
96 model bag comparisons after each of three batches (288 comparisons), plus
independent window-cardinality checks. The 28-day evaluated fact remained
nonempty in both profiles.

| Measurement | Native control | Calibrated |
|---|---:|---:|
| Initial logical extension-source rows | 8,800,797 | 10,101,373 |
| Preparation wall time | 16.04 s | 21.39 s |
| Retained source/metadata files | 255.31 MB | 290.14 MB |
| Initial target engagements | 430,625 | 4,560 |
| Initial 28-day selected entity/dates | 2,158,027 | 396,758 |
| Initial 28-day channel-unpivot rows | 6,474,081 | 1,190,274 |
| Initial 28-day channel-eligibility fact rows | 2,858,804 | 1,163,402 |
| Initial 28-day evaluated fact rows | 620,569 | 1,046 |
| Initial channel-eligibility fact SQL time | 4.49 s | 1.00 s |
| All-model SQL time, initial / refresh 1 / refresh 2 | 28.07 / 27.94 / 28.54 s | 15.94 / 15.64 / 15.55 s |

Achieved calibrated density was 3.74258 observations/key (target 3.74186),
purchase eligibility 1.05893% (target 1.05875%), and store/catalog/web non-null
assessments 0.08757% / 0.09530% / 0.09656% (targets 0.09269% / 0.09269% /
0.10210%). These are the generator's declared marginal populations, not measured
production downstream counts.

These are single observations on a shared 16 GiB laptop, with no statistical
speedup claim. Model timers cover full-recompute CTAS SQL within a shared
transaction; they exclude final commit, source replay, counts and validation.
They are not OpenIVM MV-command or incremental-refresh timings. Calibration
reduced analytical work here but increased preparation and retained bytes.
SF25 initialization/refresh performance and production joint-distribution
fidelity remain unvalidated. The initial 2 GB validation attempt exhausted memory;
both reported profiles were rerun with identical 4 GB limits.

### Follow-up: bounded raw identity validation (2026-11-10)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

Raw sales-line identity validation now sorts the exact fixed-width encoding of
(channel, order number, item surrogate key), using the same unsigned component
bounds as generator v3. This replaces a global string `COUNT(DISTINCT)` while
retaining duplicate and NULL rejection. It does not change source rows, schemas,
IDs, dataset/plan identities, cache recipe or any model SQL.

A two-million-row identity probe at a 64 MB DuckDB limit and one thread exhausted
memory with the original string-distinct query. The binary sort returned all
2,000,000 distinct keys in 1.10 s. This is an operator-level memory result, not
a claim that complete preparation fits 64 MB or is faster overall. The CI test
also checks two million keys plus duplicates and NULLs under the same budget.

All 47 workload tests pass. A fresh real SF0.1 plan matches all 28 prior-v3
initial/refresh images, totaling 10,139,543 complete rows including physical IDs,
with identical schemas, logical manifest metadata and achieved statistics.

In-place cached-column updates, encoded channel caches and narrower scratch
layouts were tested but not retained: current-session comparisons did not show
a reliable overall time/RSS improvement. No broader preparation speedup is
claimed for this follow-up.

### SF25 Spark OpenIVM: partial acceptance and tuning trial

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

[Run 42235802869](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/42235802869)
tested `af9d087`, calibrated SF25, Spark OpenIVM only, insertion 100/1/0.01 and
validation ON. It ran November 6–7 and failed in the second refresh. Preparation
completed with 16 threads, a 128 GB DuckDB limit and 64 GB spill: base generation
354.2 s, history/statistics 2,130.7 s and planning/export 1,512.2 s, totaling
3,997.1 s (66m37s). These inputs differ from the historical native-profile trial.

| Batch | Engine time, excluding validation | Model validation |
|---|---:|---|
| Initial | 7,848.5 s | 96/96, zero differences |
| First refresh, 1% | 6,252.6 s | 96/96, zero differences |
| Second refresh, 0.01% | Incomplete | Not performed |

The third batch completed 93 MV-refresh commands before the 28-day eligibility
fact hit the 3,600 s client timeout. The backend continued and finished that fact
in 5,970.9 s (99m31s), after which the queued failure-diagnostic `SHOW TABLES`
returned. The remaining two models and batch validation did not run. The dirty
checkpoint remains evidence of an incomplete batch; this is not SF25 acceptance.

The target fact used `GROUP_RECOMPUTE`. Its captured third-refresh span records
zero same-MV lock wait, 1 ms catalog time and 32 ms RocksDB writes. Archived logs
show no OOM/disk-full/fetch-failure marker for this operation. They do not yet
establish the cause of the longer computation. Initial and first-refresh counts
both include 296,521,890 unpivoted rows and 258,030,725 fact groups.

The recorded Spark configuration used 16 shuffle partitions. The SF25 experiment
now requests 256 through the existing shared Spark tunable; default parallelism,
CPU/RAM allocations, source generation, SQL, percentages, timeout and validation
are unchanged. This is an unproven tuning trial intended to reduce per-task
aggregation state. It must be validated and measured before claiming a speedup.

### Preparation pipeline, generator version 3 (2026-11-06)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

The four follow-up optimizations preserve the 96 SQL models and their dependency
shape, initial business rows, source cardinalities and calibrated distributions:

- With a complete initial snapshot, validate all 18 physical-ID sets from the
  exported Parquet files. Check both uniqueness/non-NULL IDs and full source-row
  coverage before constructing refreshes. Partial initial snapshots and days mode
  retain generation-time validation of the complete population.
- Use full initial Parquet images as immutable refresh pools, including during
  mixed updates/deletes. Partial initial snapshots and days mode retain the
  complete original pool, including rows withheld from the initial load.
- Cache assessment keys, channel assessments and other engagement attributes once
  per entity, then expand history versions. All inactive history rows remain.
- Give initial rows structured 32-character hexadecimal IDs: a 16-bit source
  namespace, 16-bit entity/channel family, 64-bit ordinal and 32-bit version or
  observation suffix. Unsigned casts reject overflow. Entity registry identities
  are validated independently once per entity; initial physical-ID validation is
  still exact. Insert copies retain the existing seeded per-batch MD5 identity.

This is **generator version 3 / preparation recipe 7**. Physical IDs, dataset/plan
IDs and seeded refresh selections change. Source schemas, business keys, initial
payload bags, timestamps, SQL ordering, full initial row counts and insertion
percentage semantics are preserved. The namespace map is recorded in source
configuration. Old preparation caches cannot be reused under the new recipe.

A fresh sequential local SF1 comparison against `f93e4e2`, using DuckDB 1.2.1,
four threads, 4 GB DuckDB memory, 16 GB spill, calibrated profile, seed 17,
2002-12-31, 12 history months and insertion 100/1/0.01, measured:

| Preparation measurement | Before | Generator v3 |
|---|---:|---:|
| Total wall time, including fresh base generation | 181.98 s | 110.73 s |
| All 18 physical-ID checks | 69.88 s | 11.06 s |
| Refresh export SQL | 19.44 s | 7.72 s |
| Retained source/metadata files | 2.889 GB | 1.411 GB |
| Peak process RSS | 4.309 GB | 5.027 GB |
| Initial logical source rows | 101,318,311 | 101,318,311 |

Preparation took **39.2% less time** and retained files were **51.1% smaller**.
Process memory increased with attribute caching; the DuckDB memory limit is not
an RSS cap. Component times are included in the total. These are single shared
laptop observations, not isolated/statistical estimates or an SF25 result. Base
signatures, every initial source count and all achieved calibration statistics
matched. SF1 inserted/resulting counts were 378,028 / 101,696,339 in batch 2 and
3,789 / 101,700,128 in batch 3. The version-2 selections were 376,758 and 3,798
insertions; changed physical IDs intentionally change the deterministic buckets.

A real SF0.1 three-batch replay passed **288/288 model bag comparisons**, plus
independent window-cardinality checks. All 96 initial model row counts matched
the prior generator. All 18 initial source bags (10,101,373 business rows,
excluding only the changed physical-ID column) matched exactly, including NULLs
and duplicate multiplicities. All 46 workload tests passed, including overflow,
business-key collisions, duplicate/NULL exported IDs, missing snapshot rows,
partial/daily validation routes and immutable pools across mixed mutations.

The Fabric comparison retains current-row filters, 365-day retention,
1/7/28-day windows, latest-row/non-NULL selection, three-channel expansion,
distinct aggregates and the shared DAG. Matching the remaining production input
volume ratios and unknown downstream/joint cardinalities is separate work; these
preparation changes do not claim to establish that match.

### Preparation cost reduction (2026-11-06)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

Historical comparison for `f93e4e2`, before generator version 3.


Calibrated status events are now stored internally as an integer entity reference,
observation number and timestamp. Views reconstruct the same event IDs, registry
keys, origin purchase IDs and source schemas. Export joins these events to the
entity dictionary by integer key, avoiding a second join on reconstructed hash
strings. A single exact cohort census computes event counts, distinct entity
counts and stress-reassignment share; calibrated census sorting uses the integer
entity reference after published status IDs have passed collision validation.
The 100% initial selection retains the original NULL behavior without computing
a redundant selection hash. Exact source-ID checks remain enabled for all 18
sources. Preparation recipe v6 invalidates the old scratch representation;
source configuration, dataset ID and logical mutation-plan identity are unchanged.

A sequential local SF1 comparison against `a8d9e2a` used the same calibrated
profile, DuckDB 1.2.1, four threads, 4 GB memory and 16 GB spill, seed 17,
report date 2002-12-31, 12 history months and insertion 100/1/0.01. Each variant
performed fresh base generation and prepared 101,318,311 initial logical source
rows, including 18,133,570 status observations.

| Preparation measurement | Before | After |
|---|---:|---:|
| Total wall time | 198.56 s | 170.85 s |
| Status-event construction | 21.59 s | 8.90 s |
| Status totals and cohort census | 20.31 s | 5.74 s |
| All 18 source-ID checks | 63.80 s | 63.95 s |
| Planning and exports | 50.7 s | 53.0 s |
| Peak process RSS | 4.65 GB | 4.39 GB |

Total preparation time fell 14.0% in this observation. Component timers are
included in the total. Export became slightly slower; source-ID checks and
export remain substantial costs. These are single observations on the shared
16 GiB laptop, not isolated or statistical performance estimates, and do not
establish an SF25 speedup. Exported files remain approximately 2.89 GB in both
variants, with small layout-dependent size differences; row order is unspecified.

All 28 initial/refresh images matched after sorting by their unique physical
IDs: 101,698,867 complete rows compared with identical Arrow schemas and values,
including NULLs and duplicate business rows. Logical manifest metadata (excluding
physical file checksums) and achieved counts/calibration statistics matched
exactly. All 42 workload tests passed, including independently reconstructed
calibrated IDs/timestamps and rejection of colliding published registry keys.

The standalone implementation generates 18 extension sources and materializes all
96 translated models in DuckDB. It reports intermediate row counts and checks
temporal cardinality and monthly quantity independently. The mutation planner and
standalone benchmark support insertion, updates, deletes, daily arrivals, repeated
insertions and mixed DML. The OAT harness now dispatches this workload to DuckDB
and DuckDB-OpenIVM. The standalone DuckDB runner measures full recomputation;
OpenIVM correctness failures remain visible and fail the OAT experiment.
The [recorded SF 0.01 validation](../src/workloads/extended-tpcds/validation/sf001.json)
contains source statistics and all 96 intermediate/output counts for each profile.

## Production-calibrated generation (generator version 4)

The generator reproduces the production dbt-insights predicate slices. TPC-DS
supplies the vocabulary (customer and item identifiers, the calendar and the
price catalog) and the scale. Every population is its production SF100 count
times `f = L(SF) / L(100)`, where `L` counts store, catalog and web sales lines
and `L(100) = 503,995,326`. There is no other size knob: the TPC-DS scale factor
is the IVM-DS scale factor. Targets live in the `generation` section of
[profiles.json](../src/workloads/extended-tpcds/profiles.json).

**Sizes.** At SF100 the sources hold about 1.07 billion raw rows (about 115 GB
uncompressed) and 56.5 million staged rows. SF1000 is about 10.7 billion raw rows
(about 1.15 TB). Small scale factors keep structural minimums in the benchmark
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
real, so staging keeps about 1–2.5% of each regionized source. Account tables
have no region and are staged whole. Two dimension whitelists widen to the
retail renames of production's `valid_editions()` (7 tiers) and
`valid_versions()` (V1–V10).

**Entities.** Container customers (1,128 at SF100) host every engagement, and an
engagement inherits its container's account and household cohort. Quotas are
exact counts, not Bernoulli draws: 1.06% of live engagements are purchase
relationships, 273 billed and 141 assessed at SF100. Attribute histories keep
two base versions per key (`metadata_versions = 2`); the registry is mostly one
version per key (0.4% two, one hot key with 94). Event densities, in-window
fractions, ingestion lag (median 17,000 s), lognormal usage weights (sigma 0.8),
the capacity correlation (about −0.39) and the Modern/Legacy account usage quotas
follow the production profile. All draws are MD5-seeded, so the dataset is
identical across DuckDB versions and input order.

**Skew.** `skew` is the only generation option:

| `skew` | Largest owner-account share in the benchmark region |
| --- | --- |
| `normal` (default) | 25% (Zipf) |
| `skewed` | 74.74%, as in production |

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

**Timeline and batches.** One event timeline is generated. Event feeds arrive
uniformly up to the end of the report day: ingestion time is the arrival and the
business event precedes it by the ingestion lag. Attribute histories churn at
production rates per day (1% for the five engagement histories, 0.4% customer
profile and preference, 1.2% policy, 0.1% account profile) during the last week,
and 98.5% of new versions are re-stamps of unchanged attributes. Registry entries
arrive at their birth. `mutations.plan` slices this timeline at common cutoffs, as
described under [Mutation modes](#mutation-modes-and-batch-replay).

Removed options: `profile` (`native`, `calibrated`, `jcc_stress`) and
`source_size_gb`. Experiments that still set them are rejected with an error;
charts of historical results ignore them. The preparation recipe is version 11
and generator version 4, so earlier source caches are not reused.

### Local SF10 check (December 2026)

One local run on DuckDB 2.0.1 (8 threads, 9 GB DuckDB memory) used TPC-DS SF10
(`f = 0.1000`), seed 17, the default report date (2003-01-13, the last sale)
and insertion `100/1/0.01`. Times are single laptop observations: generation
345 s, planning and Parquet export 257 s. The first cutoff fell 2.6 days and the
second 33 minutes before the end of the timeline. The table shows raw rows,
rows that pass the staging predicate, and the rows that batches 2 and 3 add.
Batch counts are raw, with the benchmark-region share in parentheses. This run
predates append-only histories: the retire counts were `is_current=FALSE`
updates that batches no longer issue; the insert counts are unchanged.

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
(24.3%) and 1.004 registry rows per key (1.004). The largest owner-account share
was 27.3% under `normal` and 74.3% under `skewed` (production 74.7%).

Replaying the plan and recomputing all 96 models after each batch, batch 2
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
  --base-scale-factor 0.01 --base-generator 'DuckDB tpcds extension 1.2.1'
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
on a given database. The pipeline uses the report date frozen in `xt_run`.

The tests require no downloads and exercise small TPC-DS-shaped inputs:

```bash
/tmp/extended-tpcds-env/bin/python -m unittest discover \
  -s src/workloads/extended-tpcds -p 'test_*.py' -v
```

## Mutation modes and batch replay

Generate an immutable plan once and replay it for each engine and query binding.
Planning reads the generated database without modifying it. Initial loading and
each batch use typed Parquet row images, checksums and a JSON manifest. The source
pool is prepared outside measured model execution. The report date stays fixed
in every mode.

OAT preparation represents the 18 wide sources as typed views over shared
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
have no prescribed physical order. Model results never depend on file order. Generator v3 changes the initial
physical-ID encoding and therefore seeded refresh selections, while preserving
initial business payloads, row counts, schemas and model SQL, as described above.
Source size is set by the TPC-DS scale factor alone; there is no separate
source-size target.

| Mode | Changes after initial construction |
| --- | --- |
| `insertion` | The next arrival-time slice of every timeline source arrives with its original physical IDs; batches only insert |
| `updates` | Adversarial stress test: randomly selected existing rows change quantity, assessment, parent state, capacity, channel status or offer attributes in place |
| `deletes` | Retention: the oldest whole `event_month` partitions of the five event feeds are dropped; the cutoff advances every batch |
| `repeated_insertions` | The same selected payloads are inserted each round with new physical IDs; business keys and timestamps repeat |
| `mixed` | Retention of the oldest event months, then in-place updates, then the next arrival slice is inserted |

Construct a three-batch mixed-DML run and check all 96 models after each batch:

```bash
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/mutations.py \
  --database extended.duckdb --output-dir /tmp/xt-mixed-plan \
  --mode mixed --batches 3 --initial-pct 100 \
  --insert-pct 1 --update-pct 1 --delete-pct 1
/tmp/extended-tpcds-env/bin/python src/workloads/extended-tpcds/benchmark.py \
  --manifest /tmp/xt-mixed-plan/manifest.json --output-dir /tmp/xt-mixed-run
```

Both output directories must be new. `--batches` includes initial construction and
can exceed three. The former `days` mode (one arrival day per batch) was removed:
no recipe used it, and `insertion` replays the same timeline at arrival-time
cutoffs. Experiments that request it are rejected.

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
add up to that third, which takes dozens of default 1% batches, retention removes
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

Every generated row has an arrival time: ingestion time for the two status
feeds, purchase time for usage, receipt time, observation time, and
`effective_start` for the registry and the nine attribute histories. For
insertion and mixed plans the cutoffs are the quantiles, at cumulative share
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
Actual affected row counts are recorded per source and operation. Update and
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

The standalone benchmark defaults to all 96 models; `--pilot` limits execution to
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

The [recorded mode validation](../src/workloads/extended-tpcds/validation/modes-sf001.json)
predates generator version 4 (eight SF 0.01 scenarios, 1,126 matching model
comparisons on the old profiles). Small-input tests cover all 96 models for every
mode after every batch, exact final-state replay of arrival plans, plus atomicity
and cohort isolation.

## OAT integration and current engine results

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

Use the checked-in [mixed-DML smoke experiment](../src/containers/benchmark-server/experiments/ivm-ds-smoke.json)
through the existing entry point:

```bash
export BENCHMARK_EXPERIMENTS_FILE="$PWD/src/containers/benchmark-server/experiments/ivm-ds-smoke.json"
bash src/.scripts/benchmark.sh
```

For execution on a laptop, use `HOST_CORES=4 HOST_MEMORY=5 bash src/.scripts/benchmark.sh`.
The serial engine containers then receive four CPUs and 5 GiB each, with a 4 GB
DuckDB query budget during execution; OpenIVM validation uses the harness's
existing smaller allocation. Preparation independently defaults to four CPUs,
a 5 GiB container, a 4 GB DuckDB query budget and 4 GB of spill files. Larger
preparation budgets can be set with `EXTENDED_TPCDS_CPUS`, `EXTENDED_TPCDS_MEM`,
`EXTENDED_TPCDS_MEM_LIMIT` and `EXTENDED_TPCDS_MAX_TEMP_DIRECTORY_SIZE`. The last
setting also bounds spill files in the CLI engines and their reference checks.
Image compilation uses the Docker builder's separate resource allocation.
The acceptance smoke requires materialized views (`fallback_policy: "strict"`).
The [mode/profile experiment file](../src/containers/benchmark-server/experiments/extended-tpcds-modes.json)
provides all six modes on the native profile and mixed DML on the calibrated and
stress profiles, using the same OAT entry point. Days and repeated insertions
include a fourth snapshot. Both query and mutation cohorts are `all` in these
acceptance scenarios.

The new `workload: "extended-tpcds"` selector keeps TPC-DI as the default. The
`extended_tpcds` object controls profile, mode, seed, report date, history length,
batches, independent query/mutation cohorts, statement timeout and fallback
policy. The default timeout is 300 seconds per SQL statement, including reference
validation. Fractional positive scale factors are accepted for Extended TPC-DS; TPC-DI
continues to require integer scales. Batch percentages retain the existing names.
For more than three batches, batch-three percentages repeat. Unsupported engines
are rejected before preparation; Spark and Feldera integration remains open.

A pinned DuckDB 1.2.1 preparation container generates TPC-DS at the requested scale,
the metadata extension and one immutable mutation plan. Cache identities include
workload, scale, profile, mode, seed, schedule and bindings. Both engine services
mount that plan read-only, and use the same DuckDB CLI build with native table
storage. This storage choice is recorded explicitly; per-relation storage
accounting for this workload is not integrated, and the smoke experiment disables
storage metrics. Existing TPC-DI DuckLake paths retain their original dispatcher.
Revision-matched JSON and ICU extensions are exported with the OpenIVM binary so
engine execution can run offline.

DuckDB recomputes every materialized model in dependency order. OpenIVM creates
materialized views on initial construction and calls its refresh API in the same
order after each mutation batch. Classification uses the public `refresh_status`
API, including actual strategy names such as `window_partition` and
`group_recompute`: an incremental classification can therefore include affected
partition/group recomputation. Unknown strategies remain unknown. A rejected
`CREATE MATERIALIZED VIEW` can become an explicitly labeled table fallback under
`fallback_policy: "table"`; `strict` rejects it. Refresh errors and output
mismatches always fail rather than being converted into fallback passes.

Source replay includes integrity guards. Model wall time includes CLI round trips,
catalog probes and row counts; each model also records its CLI SQL timer separately.
Validation uses a fresh replay and a full recomputed DAG in another catalog,
compares all 96 models with `EXCEPT ALL`, retains keys/nulls/duplicate multiplicity,
and rounds FLOAT/DOUBLE to ten decimal places using the existing engine verifier.
HTTP validation is a separate post-timer request, outside controlled CPU sampling.
Result JSON and CSV include the workload, plan ID, profile/mode/bindings and model
classification counts. Variable batch counts are preserved in the result model,
SQLite batch records and CSV. Source/model definitions and query binding are frozen
for the run; changing them requires new engine state.

The pinned OpenIVM revision `91ae4040438cb1b0cf11c04b9f68a20cfadf9c48`
passes native-profile SF 0.03 initial construction and two mixed-DML batches.
All 96 models match a fresh full-DAG recomputation after every snapshot: 288
comparisons, with all models classified incremental and no table fallbacks.
The [native CLI evidence](../src/workloads/extended-tpcds/validation/engines-native-sf003.json)
records the engine/generator revisions, plan identity, SQL identity, intermediate
counts, timings and validation results. This run used four threads, 4 GB of query
memory, a 300-second statement timeout and a 4 GB spill limit. An external laptop
watchdog limited combined RSS to 5 GiB and swap growth to 512 MiB.

Historical household joins use `IS NOT DISTINCT FROM` instead of an equivalent
equality/null OR expression. The latter chose a blockwise nested-loop join and
exceeded 300 seconds during SF 0.03 initial construction. The new form enables a
hash join; the complete checked run took about 254 seconds. A regression compares
all nine affected model bags against the original predicate with null and zero
identifiers and duplicate inputs.

The [SF 0.01 native CLI mode/profile matrix](../src/workloads/extended-tpcds/validation/engines-native-sf001-modes.json)
passes 2,784 model comparisons across 29 snapshots: all six modes on native data,
mixed DML on calibrated and stress data, and a paired DuckDB baseline for native
mixed DML. Days and repeated insertions each cover four snapshots. Every OpenIVM
snapshot classifies all 96 models as incremental. These checks use the actual
Flask batch/validation endpoints with local path injection. Peak combined RSS
was about 2.24 GiB, and system swap usage did not grow. The timings are diagnostic
correctness-run artifacts, rather than controlled performance comparisons.
The [preparation check](../src/workloads/extended-tpcds/validation/preparation-sf001.json)
also exercises the actual preparation function, with the official cached TPC-DS
extension, and verifies the query/thread/spill limits in all three connections.

Docker lifecycle and controlled CPU sampling have not been exercised on the
development laptop, where Docker is unavailable. The paired Docker/OAT smoke
passed in [GCI run 39282195577](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/39282195577)
for benchmark revision `99f1dc280b605da693597e901352c1577366f04d`.
The [Docker/OAT evidence](../src/workloads/extended-tpcds/validation/engines-docker-sf001.json)
records 576 passing model comparisons across three snapshots per engine; all
OpenIVM models remain incremental, and Docker CPU counters were captured.
The [earlier local engine evidence](../src/workloads/extended-tpcds/validation/engines-local.json)
retains historical failures from older builds, before the required OpenIVM fixes.

An [experimental standalone Spark probe](../src/workloads/extended-tpcds/validation/engines-spark-sf001.json)
uses OpenIVM Spark `54859a47`, Spark 4.1.0 and Delta 4.2.0 with Spark's native
compiler pin `8c5940a9`, built against matching DuckDB 1.5.4 headers/runtime.
This is separate from OAT integration. All 96 initial models match DuckDB at
native SF 0.01; 95 are classified incremental and the constant ingestion metadata
view uses full refresh. During the first mixed-DML batch, 47 models match before
`int_customer_status_transaction` loses 75 rows: 6,541 incremental rows versus
6,616 expected rows. A fresh Spark query over the already-validated parent bags
matches the reference exactly. SF 1 was not started after this correctness failure.
The run used four cores, a 4 GiB driver heap and 300-second statement timeouts;
peak combined RSS was about 3.82 GiB, without a resource-guard stop.

The Spark probe fixes both sessions to UTC, normalizes Parquet timestamp loading,
uses CalendarInterval compatibility and keeps Delta's automatic MERGE source
materialization. Forcing materialization off fails when OpenIVM supplies cached
delta inputs. A separate three-model reproduction passes all six initial/updated
comparisons with automatic materialization. The newer native compiler `91ae4040`
also requires Spark bridge support for its qualified/internal storage identifiers;
it was not used for the recorded Spark initial-load acceptance. Spark mutation
correctness and OAT integration remain open.

A later [SF1 precision probe](https://github.com/mdrakiburrahman/openivm-spark/actions/runs/39592027122)
isolated the monthly effective-unit snapshot and its 30 ancestors. All ancestors
matched independent DuckDB references. The original `DOUBLE` sum produced 4, 0,
0, 4 and 2 bag differences at Spark shuffle partition counts 1, 2, 3, 4 and 8;
DuckDB's original query also changed integer results with thread count. Casting
each contribution to `DECIMAL(28,10)` before summing gave zero differences for
the candidate materialized view and all five Spark query layouts. This is an
initial-snapshot diagnostic, not a complete SF1 or mutation-mode acceptance run.
The [recorded evidence](../src/workloads/extended-tpcds/validation/monthly-precision-sf1.json)
includes provenance and resource limits. Separate focused refresh regressions
pass on Spark 3.5 and 4.1 in both CDF and intercept modes, including mixed DML and
an empty refresh; see [run 39585653273](https://github.com/mdrakiburrahman/openivm-spark/actions/runs/39585653273).

CI installs the test dependencies and runs all three test directories. To run the
same tests locally, install `src/workloads/extended-tpcds/requirements-test.txt`,
then use `python -m unittest discover -s DIRECTORY -v` for
`src/containers/benchmark-server/tests`, `src/containers/dbt-server/tests`, and
`src/workloads/extended-tpcds`. The tests include actual PNG exports for one- and
five-snapshot reports; OAT timing tables and per-model plots retain later batches
and compare DuckDB-OpenIVM with the DuckDB baseline.

## Workload structure

Retain the 96 materialized model roles: 18 staging models, 43 intermediates,
11 dimensions, 23 facts and one metadata model. Preserve the dependency graph,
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
    E --> S[18 staging models]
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

The 18 staging roles read these source relations. Source preparation, including
the TPC-DS projections, is outside the 96-model analytical DAG. The benchmark must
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
generator versions 1–3 were removed; one generator now targets production, and
the `skew` option (above) is its only scenario knob.

`generate.statistics` reports, for every reference metric, the observed value
in the benchmark region next to its target, plus raw rows, staged rows and
staging selectivity for each source. Metrics the generated data cannot express
(for example raw registry fanout tails) report `null` rather than a fabricated
value. Joint distributions that production does not identify remain
assumptions; the most important ones are listed in the calibration spec:
uniform event times within the window except for one usage burst month, a
1.5% attribute-change probability for new versions, and re-stamped account
profiles.

Hot and cold household cohorts split households by parity of the household
number; engagements inherit their container's cohort. Under `skew: skewed` the
largest owner account carries 74.7% of the benchmark region's customers, so the
same cohort predicate selects very different downstream work.

JCC-H correlates hot foreign keys with predicates across joins and provides normal
and skewed bindings for the same query templates. Adopt that experimental pattern,
without claiming that the resulting workload reproduces production. For example:

1. Assign equally sized hot and cold household cohorts using a seeded permutation.
2. Concentrate ownership with `skew: skewed` (production's 74.7% largest-owner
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

Use a fixed report date during DML experiments. Advancing time is a separate
scenario with an explicit clock relation or declared rebuild behavior; changing
a compiled date literal must not masquerade as ordinary IVM maintenance. Define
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

Generate an initial state and deterministic changes: new purchase/activity events,
late observations, metadata updates, parent activation changes, missing dimensions
arriving later and deletion of a winning latest row. Hot and cold update cohorts
must be reported separately from hot and cold query bindings. Each engine receives
the same ordered mutations and snapshot boundaries.

## Implementation milestones and acceptance

Milestones 1–3 have a standalone DuckDB implementation. Full runs over real
TPC-DS SF 0.01 succeeded for native, calibrated and stress profiles: all 96 model
tables materialized and all ten independent count/quantity checks passed. The
small-input suite also checks leading nulls, report-day observations, winner
deletion, stable generation and hidden monthly grain. The mode tests compare all
96 models after every batch, including empty initial state, complete deletion and
repeated insertions. Native CLI acceptance now covers all six modes at SF 0.01 and
mixed DML at SF 0.03, and the paired Docker/OAT smoke passed for the revision
recorded above. Other engines and controlled performance/storage sweeps remain
open.

1. Implement TPC-DS normalization and the extension sources, with immutable raw
   data, stable lineage and achieved-statistics output. Resolve unsupported or
   missing source references without silent row loss.
2. Translate the full ancestry of the 28-day historical channel-eligibility branch
   and the monthly quantity fact. Compare measured candidate and selected counts
   with the cardinality utility and verify the true aggregation grain.
3. Expand the shared templates to all 96 roles and compare the compiled dependency
   graph and materializations with the model mapping. Produce full-refresh output
   baselines for the new retail data, rather than reusing original seed digests.
4. Validate every observable model after each mutation against full recomputation,
   including multiplicity, nulls and numeric tolerances. Count/profile validation
   runs outside timed maintenance windows.
5. Add a workload selector to ivm-bench at the experiment, source-loader and dbt
   project boundaries. Compiler locks/caches, source caches, output paths and
   metrics identities include workload, profile and bindings. Translation reuses
   existing dialect tooling where semantics can be preserved; unsupported SQL and
   full-refresh fallbacks remain visible.
6. Run native, calibrated and hot/cold stress cases on the same engines and report
   initial construction, maintenance time, source preparation and durable/auxiliary
   storage separately. Describe native TPC-DS scale and added extension rows/bytes
   separately, so the combined dataset size is unambiguous.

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

## All-engine integration work (2026-10-30)

> **Predates generator version 4.** Kept as history: the dataset, sizes and timings below come from the earlier `profile`/`source_size_gb` generator and do not describe current runs.

### Separate Databricks benchmarks

`src/containers/benchmark-server/experiments/ivm-ds-sf1-databricks-enzyme.json`
and `ivm-ds-sf1-databricks-openivm.json` are independent single-engine
benchmarks, each with its own CI run and one initialization plus two refreshes.
Both execute the same complete workload in dependency order on
`databricks_dbt_threads` model workers (8 unless the experiment overrides it,
as on TPC-DI), with independent state, the same immutable sources, validation
and profiling enabled, and the same configured SQL endpoint. The
`ivm-ds-sf100-databricks-openivm.json`, `-enzyme-auto.json` and
`-enzyme-full.json` presets run the same three configurations at SF100 with
validation off. Each preset requires API verification that this
endpoint is a serverless SQL warehouse. It does not resize a shared warehouse.

Batch artifacts record warehouse size, Photon/serverless flags, scaling bounds
and channel. Configuration changes between batches fail the attempt. Enzyme
pipeline artifacts separately record their exposed serverless/Photon/channel
settings; missing metadata remains unavailable. Serverless pipeline worker
allocations cannot be equated to warehouse size, so this remains a comparison
of the two product execution paths, not an equal-core engine experiment.

Enzyme now honors the existing `databricks_refresh_policy` setting instead of
always using AUTO. The Enzyme preset retains AUTO, including its real refresh
decisions in the pipeline events. `INCREMENTAL STRICT` can be used separately
to test support; it can reject the workload's unpartitioned windows. It is not
silently substituted for AUTO to manufacture a timing comparison.

Complete source/model times retain orchestration overhead. These separate runs
do not establish identical cache state, fixed resources or statistical
significance. There is no combined engine pass or reversed-order experiment.
CI serializes these two configuration files against the shared SQL warehouse
without cancelling the active run. Dispatch each file independently; no extra
queue input is required.

### Materialize Emulator and RisingWave SF1 acceptance

The single-engine `ivm-ds-sf1-materialize-emulator.json` and
`ivm-ds-sf1-risingwave.json` presets retain all 96 models and the shared
100/1/0.01 source plan, with validation enabled. PostgreSQL-wire execution
creates native source tables once and maintains native materialized views;
there is no model-table fallback. Initial Materialize ingestion uses bounded
COPY chunks; RisingWave uses bounded INSERT groups to respect parser limits.
UUID source identities retain their canonical textual form for replay guards.
RisingWave and Materialize apply updates using the typed after images and check
both images against the source. RisingWave has no temporary tables or EXCEPT ALL,
so the check joins the unique physical IDs with null-safe column equality. A Materialize
batch can use multiple autocommitted statements before the completion fence.
RisingWave uses a six-hour minimum SST retention window for IVM-DS so
backfill objects can still commit when initialization exceeds the base
configuration's 30-minute watermark. Older SSTs can occupy disk for longer.

The shared historical date-window model uses an equality join on day-of-month
parity. Both parity keys contain all 28 lags, so each input row still produces
28 output rows. Every engine uses this model. Runs before the rewrite used a
different join shape for this model.

Refresh completion uses strict-serializable reads of every Materialize output
or a RisingWave FLUSH followed by output reads. Source insertion, MV creation
and completion fences are measured; row counts and independent validation are
excluded. Native per-model refresh-step timings are unavailable and explicitly
reported as unsupported. Validation replays sources independently into DuckDB,
rebuilds the complete DAG, and compares complete output bags with the existing
float normalization. Unsupported SQL fails the engine with its model query;
the SQL rendering checks alone do not establish native engine acceptance.

PR #84 now includes the current benchmark harness, including repeated TPC-DI
refreshes and the Databricks OpenIVM compiler bridge. Existing TPC-DI selectors
remain `standard` and `databricks`; `extended-tpcds` selects this workload.
Native OpenIVM is pinned to main revision `19762672440969f318aca61d7971166759349838`.
The Spark/Fabric builder uses integration revision
`061778834ed7cf88feb025ae70f62d672c316db5` on
`fix/fabricds-cdf-cascade-20261119`, based on the
`bench/extended-tpcds-wf-20261030` wrapper, combining WF revision `41e97c48` with
the TPC-DS refresh fixes from Spark PR #85 (`abff19f9`) and the formatted
timestamp shim from merged Spark PR #92 and interval-cast fix from merged
Spark PR #94 (`b5193724`). Running-window state,
grouped-window state and classification caching are enabled. PR #85 is merged
as `243d13f5`; **WF PR #62 is still unmerged. Do not merge this benchmark PR
until its WF dependency lands and the integration pin is replaced.**
The combined source passes 125 rewriter tests, 142 dialect tests, four compiler
identity checks and Spark 3.5 extension compilation locally. These checks do not
replace remote engine acceptance, which must establish compatibility before
large runs.

A shared SQL-engine replay path is under development for Spark, Fabric and
Databricks. It checks row-image checksums and before-images, preserves table
identity, rejects replay and dirty checkpoints, and validates against independent
source replay and full DAG recomputation. Databricks OpenIVM uses the existing
compiler bridge; it does not create Enzyme materialized views. Remote engine
acceptance is pending. All registered engines can now be selected for acceptance.
Feldera and DBSP.NET share typed Delta row-image replay, retain their deployed
circuit across batches and write all 96 observable outputs. Unsupported target
SQL is a compile failure, never a silently removed model or a recomputation
fallback. Per-model SQL timings are unavailable for these whole-program engines.

The PR's GCI selection is the existing small DuckDB-family mixed-DML acceptance
experiment. Serial Extended TPC-DS runs retain failed engine results and continue
with the next engine, including after a validation failure. The experiment still
fails if any engine fails.
No SF100 run is authorized to start until all requested engine integrations have
been completed and checked on small data. The eventual run is one repetition,
initial 100%, then insertion-only 1% and 0.01%, with engines run one at a time.

The small local Spark 3.5.7 initial-snapshot SQL check passes all 96 models
against DuckDB 1.2.1 with zero bag differences. Its inputs and source hashes are
recorded in `validation/spark-sql-fixture-20261030.json`. This does not establish
OpenIVM refresh, Delta replay or remote engine acceptance. The translation fixes
cover null-on-error timestamp parsing and literal/dynamic interval expressions.

CI now installs explicit test dependencies for the Fabric adapter and Delta replay,
and runs the workload tests as well as the two server suites. Real Delta replay
checks preserve table IDs and verify insertions, updates, deletions, invalid
before-images and checksums. Serial engine execution continues after failures;
the OAT sweep stops after the failed experiment, so later experiments cannot
advance to SF100. Shared data-preparation failure stops the experiment before
any engines start. The preparation container defaults to a 32 GB DuckDB memory
limit and 64 GB spill limit, configurable through
`EXTENDED_TPCDS_PREPARE_MEMORY_LIMIT` and `EXTENDED_TPCDS_PREPARE_SPILL_LIMIT`;
`EXTENDED_TPCDS_PREPARE_THREADS` defaults to four. These are
preparation limits, separate from the timed engines' resource allocations.

`experiments/ivm-ds-sf100.json` records the requested final ten-engine run.
It is a prepared configuration, not a completed or launched benchmark. Small
remote acceptance remains required, including target SQL compilation on each
streaming engine and refresh correctness on the pinned Spark WF implementation.

The reproducible `verify_spark.py --mode mixed --output <new-file>` check also
passes all 96 queries after initial loading and two mixed DML batches: **288 bag
comparisons, zero differences**, with Spark 3.5.7, DuckDB 2.0.0 and sqlglot
30.25.0. This run has 96/61/60 nonempty models across the three snapshots. Exact
versions, source hashes and per-model rows/SQL hashes are retained in
`validation/spark-sql-mixed-fixture-20261030.json`. It is a local SQL translation
check; it does not establish OpenIVM or remote engine acceptance.

Local `spark` and `spark-openivm` run up to eight ready models per batch.
Set `spark_tunables.dbt_threads: 1` in an experiment (or `SPARK_DBT_THREADS=1`
on the dbt server) for a serial run of the same model path. The default is
eight for local IVM-DS, and values above eight are capped at eight.
Both images build the same Livy patch: only `IVM_DS_PARALLEL` SQL uses its
eight-thread pool, with separate Spark SQL sessions on one driver and one
catalog. Rebuild both images before running. Source replay, observers and
validation stay serial. A model is released only after its parents commit;
on failure, active workers drain and the checkpoint stays dirty. Strict
eligibility checks can overlap: `eligibility_preflight_s` excludes only wall
time spent checking without any model maintenance in flight, not the sum
of the individual checks. Fabric stays serial (`model_concurrency: 1`).
The two Databricks engines release a model once the models it reads
have committed and run ready models on `databricks_dbt_threads` workers, each
with its own SQL session; the batch records that count as `model_concurrency`
and rejects a change between batches. Sessions explicitly use UTC, matching the
source timestamps and frozen report clock.


### Compatibility fixes and local DBSP.NET acceptance (2026-11-02)

The first completed SF1 all-engine attempt, Actions run `41297031179`, passed
DuckDB, native OpenIVM and Spark: 288/288 model comparisons per engine. All ten
engines were attempted. Seven failed; this remains incomplete remote acceptance.

The shared SQL replay now normalizes inferred Parquet TIMESTAMP_NTZ columns to
TIMESTAMP_LTZ under UTC. Profile loading parses YAML before rendering individual
values with dbt native types: Fabric's nested JSON remains a string and Feldera's
integer options remain integers. The Spark timestamp shim is separate from WF in
[upstream PR #92](https://github.com/mdrakiburrahman/openivm-spark/pull/92).

DBSP.NET is temporarily pinned through `ila/dbsp-net` to
`e256f5c435dcc8bb5ed5ea088137a3234234c51f`, based on upstream main. It depends on
[upstream PR #1](https://github.com/clast-project/dbsp-net/pull/1); repin to the
merged source before landing. It adds null-on-error casts, compact date parsing,
JSON member extraction, and whole-partition null-skipping FIRST/LAST windows.
The SQL bridge lowers constant relations through one immutable singleton input,
retaining all 96 observable model outputs. Timestamp strings omit insignificant
fractional zeros so generated hash keys agree with the reference.

A tiny real HTTP-server/Delta-connector acceptance test retains one circuit
across initial loading and two mixed batches (20% insertion, 30% update,
20% deletion). All **288/288 model bag comparisons pass**, with floats rounded
to ten decimal places. The current engine passes 2,151 SQL tests after consolidating
five duplicate overflow cases; the mixed replay was collected on `c43626e`. Evidence and source
hashes are in `validation/dbspnet-sql-mixed-fixture-20261102.json`. These are
correctness checks, not SF1 acceptance or performance results.

Streaming validation and source guards use DuckDB's Delta reader, including
output deletion vectors. Reading active Parquet files directly includes
logically deleted rows and gives false validation failures. The Delta extension
is installed in the dbt image. Cloud compatibility fixes still require remote
acceptance; no SF100 run has started.

### Current SF1 acceptance and remaining fixes (2026-11-04)

Run [41705650350](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/41705650350)
validated Fabric, Fabric OpenIVM and Enzyme: **288/288 comparisons per engine**
across all three batches. Eight engines now have confirmed SF1 passes: DuckDB,
DuckDB OpenIVM, Spark, Spark OpenIVM, Databricks OpenIVM, Fabric, Fabric OpenIVM
and Enzyme. Databricks OpenIVM passed in
[41653390398](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/41653390398);
Spark OpenIVM passed in
[41620221812](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/41620221812).
Feldera alone still requires acceptance: its compiler progressed past the window
rewrite and rejected the DuckDB-specific `STRPOS` spelling. The renderer now uses
Feldera's documented `POSITION(needle IN haystack)` form, preserving argument
order, Unicode indexing, missing-match zero and NULL behavior. Scalar and complete
order-line-model differential tests pass. Feldera engine code is unchanged.
DBSP.NET's SF1 initial-load memory failure is tracked separately in
[issue #2](https://github.com/clast-project/dbsp-net/issues/2), with pinned
reproduction steps and telemetry. DBSP.NET remains excluded from this follow-up.

- Fabric's 96 initial outputs all matched, but its Livy adapter returned count
  cells as strings. Treat validation, before-image and duplicate counts as
  integers: `"0"` must pass, while nonzero counts still fail. Row-count artifacts
  also retain numeric values. All three batches now pass validation.
- Fabric OpenIVM now sets the existing managed-table root to the compute
  lakehouse's `Tables/<workload-schema>` path and enables the catalog's existing
  case-preservation setting. This aligns named CTAS, registration and Delta
  identity checks; it does not ignore duplicate-object errors or drop outputs.
- Feldera's unsupported whole-partition `FIRST_VALUE IGNORE NULLS` is lowered to
  ordinary `FIRST_VALUE` with an `IS NULL` ordering prefix. Original ordering is
  retained among nonnull rows and all-null groups still produce NULL. Null order
  is explicit. Prefix frames are rejected rather than rewritten incorrectly.
  This preserves window semantics, but the distinct per-channel orders may
  require separate window operators and their costs remain part of the engine's
  measured work. Mixed insert/update/delete differential tests cover all three
  channel windows. Feldera itself is unchanged.
- Enzyme's SQL timeline proves its early staging MVs were created successfully,
  then disappeared from the catalog: in this run the absent objects were all
  older than roughly 21 minutes. The benchmark now closes independent DB-API
  cursors after every statement, matching the working Databricks OpenIVM
  executor, while retaining the borrowed Livy connection wrapper. The cursor
  resource leak is fixed, and all 96 MVs remained available through three batches
  and 288 passing comparisons. Failed Enzyme builds still query this namespace's recent creation/deletion
  audit records; missing audit privileges cannot replace the original error.
  Enzyme itself is unchanged.

Local checks: 253 dbt-server tests pass, including statement cleanup, numeric
count guards, denied-audit handling and differential window tests. The latest
Feldera position fix passes all 15 streaming tests, including two new regressions.
Its remaining SF1 rerun must establish remote acceptance; SF100 has not started.
