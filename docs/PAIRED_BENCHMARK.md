# Paired Spark OpenIVM benchmark

[Back to README](../README.md)

---

`src/.scripts/paired-benchmark.sh` measures two commits of
[openivm-spark](https://github.com/openivm/openivm-spark), `main` and a pull request head, one after the
other on the same machine, and writes one Parquet snapshot containing exactly those two measured
Spark OpenIVM runs. It exists so a pull request can be compared with `main` on the same benchmark,
hardware and inputs. Timing differences never change the exit code; reporting them is the caller's job.

The host needs bash, Docker, curl, git and jq. Everything else runs in containers, and the harness must be
started from a clean checkout of ivm-bench.

## What is measured

| | |
|---|---|
| Engine | Spark OpenIVM on Spark 4.1 only (Spark 4.1.0, Scala 2.13.17, JDK 21, Delta 4.2.0) |
| Workload | Standard TPC-DI, batch mix 100/1/2, `dbt_threads=4` |
| Scale factor | 100 (`PAIRED_SCALE_FACTOR` lowers it for qualification only) |
| Order | vanilla `spark` B1-B3 as an unmeasured warm-up, then `main` B1-B3, then the PR B1-B3 |
| Repetitions | none; one measured pass per commit |
| E2E | the sum of `engine_batch.duration_s` over the three batches, not CI elapsed time |
| Pins | each commit builds with the OpenIVM, LPTS and DuckDB pins of its own `spark-ext/dev/pins.env` |
| Validation | not run at SF100; the Parquet records `validation_mode=disabled`, `validation_status=not_run` |

Each leg starts from fresh mutable engine state and reads the same verified, read-only TPC-DI inputs, which are
generated once per run. Both runtime bundles are built before any timed work, and their hashes are checked again
immediately before each leg.

## Run

```bash
PAIRED_MAIN_SHA=<40 hex> PAIRED_PR_SHA=<40 hex> \
PAIRED_RUN_ID=$GITHUB_RUN_ID PAIRED_RUN_ATTEMPT=$GITHUB_RUN_ATTEMPT \
  bash src/.scripts/paired-benchmark.sh
```

Optional variables: `PAIRED_SOURCE_REPO` (default `openivm/openivm-spark`), `PAIRED_BENCHMARK_REPO`,
`PAIRED_PR_NUMBER`, `PAIRED_PR_TITLE`, `PAIRED_PR_BRANCH`, `PAIRED_MAIN_BRANCH`, `PAIRED_WORKFLOW_NAME`,
`PAIRED_WORKFLOW_JOB`, `PAIRED_JOB_URL`, `PAIRED_RUNNER_LABELS`, `PAIRED_RENDERER_SHA`, `PAIRED_OUTPUT_DIR` and
`PAIRED_SCALE_FACTOR`. The script does not read `.env`.

`PAIRED_RENDERER_SHA` is stored as `run.renderer_commit_sha`. It records the renderer revision chosen before
the measurement and is not evidence of which build serves a page.

The run fails at the `build` stage when the ivm-bench checkout has uncommitted changes, because the recorded
benchmark commit would not describe what ran, or when the benchmark repository cannot be determined.

## Output

`$PAIRED_OUTPUT_DIR` defaults to `mount/paired/<run>.<attempt>/`.

| File | Written |
|---|---|
| `<PAIRED_PR_SHA>.parquet` | after both measured legs completed |
| `paired-manifest.json` | with the Parquet: comparison, execution ids, E2E and per-batch seconds, input and config ids, Parquet SHA-256 |
| `paired-result.json` | always: `{schema, status, failure_stage, comparison_id}` |

`failure_stage` is one of `build`, `inputs`, `warmup`, `main`, `pr`, `verify` or `convert`, never free text.
A failed run exits non-zero and writes no Parquet. `work/` next to the output holds the plan, per-commit runtime
bundles and captured leg artifacts for diagnosis and is not part of what is published.

## Cleanup

`paired-benchmark.sh cleanup` needs only `PAIRED_RUN_ID` and `PAIRED_RUN_ATTEMPT`. The run writes `mount/.paired-owner`
naming the attempt that owns the mutable `mount/` data and its Docker resources. Cleanup removes those compose
projects (by their run label, never with a daemon-wide prune), the runtime images the attempt built and the mutable
mount data, then the marker. It does nothing for a marker owned by another attempt and never touches the output
directory. The run installs the same cleanup on exit, interrupt and termination, and a new run first reclaims
the leftovers of a stale marker.

## Parquet contract

The snapshot follows the additive 1.1 dashboard contract in [`tools/dashboard-contract.json`](../tools/dashboard-contract.json);
see the [dashboard producer notes](../tools/dashboard-README.md). Every run-owned row carries an `execution_id`
(`<run>.<attempt>.main` and `<run>.<attempt>.pr`) so two runs of the same Spark commit stay distinct, and the two
roles are paired per model by exact `model_id`, `batch` and `execution_id`.

## Publishing

`tools/dashboard-paired-publish.sh <file> <blob-name>` uploads to the `parquet-openivm-spark` container with the
shared storage key (`BASE64_ENV` or the three `BENCHMARK_STORAGE_ACCOUNT_*` variables). Blobs carry the metadata
`producer=openivm_spark_sf100`, `run_id` and `run_attempt`. Only canonical names are accepted:
`<sha>.parquet`, `<sha>.manifest.json` and `<sha>.<run>.<attempt>.(main|pr|comparison).png`. An older run or
attempt never overwrites a newer one (exit 3), an unowned blob is never replaced (exit 4), and
`dashboard-paired-publish.sh cleanup [--days 30] [--dry-run]` deletes only owned canonical blobs older than the
limit. The ordinary `parquet` container publisher and its 365-day history are unchanged.
