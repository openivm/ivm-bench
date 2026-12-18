# IVM Bench dashboard producer

The [dashboard](https://openivm.org/benchmark/) is maintained in the openivm-site repository. From `tools/`, run `npm ci`, `npm run fixture`, and `npm test` to validate this repository's producer and its synthetic Parquet fixtures.

## Parquet v1

[`dashboard-contract.json`](dashboard-contract.json) defines the producer's column catalog and must remain compatible with the site's reader. A file can contain one published commit or a retained history. Publication is independent of the site: only structurally complete benchmark runs with a passing engine coverage verdict enter the dataset. On pull requests `commit_sha` is the head commit, not the merge commit. Manual GCI runs and pushes to `main` record the executed branch commit.

- Use Snappy compression and dictionary encoding where it reduces size. Store `ivmbench.schema_version` (`1.0`), `dataset` (`synthetic` or `ci`), `generated_at` (ISO 8601 UTC), `retention_days` (integer), `workload` (stable workload ID), and `section_rows` (JSON map from section to row count) as file key/value metadata.
- Put exactly one section in each row group. Emit min/max statistics for `section`, `committed_at`, and `commit_sha` (untruncated). Put eager sections first, with newer engine-batch groups first, and cluster detail sections by commit time. The reader skips groups when statistics exclude them, then checks decoded rows. A group can hold multiple commits to limit footer size.
- `run` and `engine_batch` are required; other sections are optional. A compatible empty file can preserve the required schema with zero rows. Unknown major versions are rejected; extra columns are allowed.
- Strings are `BYTE_ARRAY` annotated `STRING` or `UTF8`; timestamps are `INT64` annotated UTC millisecond timestamp. Nullable out-of-section or unavailable measurements are null, not zero. Byte and row counts use `INT64`. Durations are in seconds, memory in MB, percentage fields in percentage points, and ratios are unitless. `compute_cpu_time_s` is not wall time.
- Use one run row per commit (engine and batch null), engine-batch rows keyed by commit/engine/batch, and one model row per batch and model. Lineage uses one row per node with null `depends_on`, then one row per upstream dependency. Curated logs are capped at 60 sanitized entries per engine/commit and 300 characters per entry. Derived signals are never stored.

| Section | Benchmark source |
|---|---|
| `run` | GitHub PR head metadata and OAT `exp-000/outputs.json` |
| `engine_batch` | OAT `exp-000/outputs.json` wall time, compute and storage facts; sampled container resources |
| `model` | dbt-server `run-<engine>-batch<N>.json`; full-refresh classification when recorded |
| `operator` | dbt-server `OperatorCounts` from compiled SQL |
| `lineage` | dbt-server `LineageGraph` |
| `resource` | `mount/stats/<sf>/<engine>/container_stats.jsonl`, bucketed within the batch interval |
| `log` | Allowlisted messages in the OAT benchmark-server log; no raw exception details or payloads are exported |

The fixture's batch duration, CPU, and storage baselines use the successful SF10 benchmark artifact from [run 44259810551](https://github.com/openivm/ivm-bench/actions/runs/44259810551). Individual rows, commit identities, timings beyond the baseline, engine-version stories, and log messages are synthetic. Hyparquet also decoded Snappy/dictionary output from that artifact's DuckDB-produced `metrics_by_model.parquet`.

The optional `run.batch_insert_pct_json` column is a JSON object keyed by batch number, e.g. `{"1":100,"2":1,"3":2}`. Values are percentages (not fractions), and describe the actual insert workload for that commit. Missing, null, or invalid entries show as unavailable; older v1 files need no migration. The Overview plots `engine_batch.duration_s` independently for each batch on the same chronological commit axis.

## Parquet 1.1 (additive)

Version 1.1 adds nullable columns only, so 1.0 readers and files keep working. Every run-owned row carries an `execution_id`, and the run row adds the tested source and benchmark commits, repositories, runner labels, job URL, actual hardware and OS, source and native pins, input and config identity, validation mode and status, and artifact hashes. A column the producer cannot observe stays null; nothing is filled from today's pins.

- An ordinary snapshot is one execution, `<run>.<attempt>.sf<scale>`, with `comparison_id`, `comparison_role` and `execution_order` null.
- A paired snapshot (`tools/dashboard-paired-convert.mjs`, driven by [`paired-benchmark.sh`](../docs/PAIRED_BENCHMARK.md)) has exactly two `spark-openivm` executions, `<run>.<attempt>.main` and `<run>.<attempt>.pr`, and never carries copied baselines. Rows pair by `model_id`, `batch` and `execution_id`; `model_name` is display only.
- Ordinary files hold several engines, so `run.engine_runtime_json` records each engine's observed `versions`, `artifact_hashes`, applicable `config` and `validation` under its engine id. The flat single-engine columns stay null there. `run.workflow`, `job_url` and `runner_labels_json` come from the real workflow run.
- Public metadata passes field-specific allowlists in [`dashboard-metadata.mjs`](dashboard-metadata.mjs): bounded strings and patterns, no environment dumps, credentials, addresses, cloud resource ids, SQL or arbitrary error text. Host facts come from [`scripts/host-metadata.sh`](scripts/host-metadata.sh); the CPU model is kept as the OS names it, including any `@ <frequency>` suffix.
- `input_id` and `config_id` are `sha256:` digests of the canonical JSON text (sorted keys, compact separators, integers only).

`node dashboard-paired-fixture.mjs <out.parquet | out-dir> [--same-sha]` writes a synthetic paired snapshot (`dataset=synthetic`) and its `paired-manifest.json` for consumers' tests. The authoritative 49-model per-batch inventory is [`spark-openivm-model-inventory.json`](spark-openivm-model-inventory.json); the paired converter rejects an execution whose models differ from it. E2E is the sum of `engine_batch.duration_s`, the same definition the site uses.

The fixture pairs the Spark OpenIVM refresh regression with compaction and spill retries, DuckDB OpenIVM's coverage drop with planner fallbacks, RisingWave's memory and initial-load shift with connector pressure, and Feldera's storage amplification with deferred compaction. Synthetic `ERROR` excerpts show recovered operations within successful runs.

A remote Parquet source needs `HEAD`, `GET`, byte ranges, and a strong ETag. Cross-origin hosts must accept `Range` and `If-Match` and expose `Content-Range`, `Content-Length` and `ETag`. A change to the object mid-read fails rather than mixing revisions.

## Publishing

Full same-repository GCI runs and CI's fixed post-merge profile invoke `tools/dashboard-ci.sh`
after coverage passes. Ordinary PRs retain affected-engine SF10 selection. Main pushes
publish SF10 with eight local engines and SF100 with exactly
`spark,spark-openivm,duckdb,duckdb-openivm,feldera`, as independent jobs.
Default manual GCI dispatches also run eight engines at SF10. SF100 skips OpenIVM correctness validation unless a GCI dispatch
opts in with `-f sf100_openivm_validate=true`; SF10 always validates. The other three engines are excluded from SF100, not
exported as failures. Recorded crashes in the selected engines are accepted at
both scales; PRs use the same recorded-failure policy. Missing requested engines,
setup/build failures, enabled validation failures, missing/invalid output and publication
errors still fail the run.

`ivmbench/parquet-ivm-bench` accepts this repository's [container SAS](../docs/benchmark-storage/README.md).
The paired publisher uses `openivm-spark`'s separate grant, never Bench's.

SF10 keeps `_server.parquet` and `<sha>.parquet` at the container root. SF100 uses
`sf100/_server.parquet` and `sf100/<sha>.parquet`. Each prefix has its
own 365-day history and ETag-guarded publication/retention. Retries replace the same
SHA snapshot without duplicating history; an older run/attempt cannot overwrite a newer one.
The publisher never merges or deletes another scale's snapshots.

The optional UTF8 `engine_batch.error_message` contains a bounded (300-character)
allowlisted cause and execution stage. No raw logs, SQL, URLs or arbitrary error
payloads enter it. Unrecognized or unsafe diagnostics produce an explicit
`diagnostic withheld (unclassified cause)` message, preserving healthy-engine data.
Missing or corrupt diagnostic records remain invalid.
Legacy v1 files without this column remain readable. Successful batches remain
`status=succeeded`; a crash is `status=failed`, `duration_s=null`, with its error.
Completed batches before a crash keep their timings. A startup/health failure marks
the first batch failed; later unattempted batches are `status=not_run`, null duration
and null error, not additional failures. Single-repetition runs are required for
this policy so failed attempts cannot be averaged into fictitious measurements.

Full same-repository PR runs publish SF10 before merge; affected-engine subsets
do not publish. To publish the post-merge SF10 and SF100 profile before merge, run
`gh workflow run ci.yaml --ref <trusted-branch> -f post_merge_profile=true`.
Manual pre-merge GCI dispatches also require an explicit trust flag:

```bash
gh workflow run gci.yaml --ref <trusted-branch> -f trusted_branch=true
```

Add `-f sf100_only=true` to run and publish only the five SF100 engines without
rerunning or changing SF10, and `-f sf100_openivm_validate=true` to validate SF100.

`commit_sha` stays the commit the history is keyed by (the pull request head), while `benchmark_commit_sha` records the checkout the run actually executed, even when the branch later advances. The Materialize Emulator and Databricks OpenIVM validation status is read from each batch's recorded verdict rather than from a validation file.
Unrecorded engine versions and incrementalization measurements remain null; an
empty log section means no matching safe messages were captured.

The dashboard producer workflow checks fixtures and tests on pull requests. [CORS maintenance](../docs/benchmark-storage/README.md#cors) is separate from publication.
