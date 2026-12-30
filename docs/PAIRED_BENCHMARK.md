# Paired Spark OpenIVM benchmark

[Back to README](../README.md)

---

`src/.scripts/paired-benchmark.sh` measures two commits of
[openivm-spark](https://github.com/openivm/openivm-spark), `main` and a pull request head, one after the
other on the same machine, and writes one Parquet snapshot containing exactly those two measured
Spark OpenIVM runs. It exists so a pull request can be compared with `main` on the same benchmark,
hardware and inputs. Timing differences never change the exit code; reporting them is the caller's job.

The host needs bash, Docker, curl, git, jq and flock (util-linux). Everything else runs in containers, and the harness must be
started from a clean checkout of ivm-bench.

## What is measured

| | |
|---|---|
| Engine | Spark OpenIVM on Spark 4.1 only (Spark 4.1.0, Scala 2.13.17, JDK 21, Delta 4.2.0) |
| Workload | Standard TPC-DI, batch mix 100/1/2, `dbt_threads=4` by default (`DBT_THREADS` sets another positive integer, up to 999, recorded as `engine_config_json.dbt_threads`) |
| Scale factor | 100 (`PAIRED_SCALE_FACTOR` lowers it for qualification only) |
| Batches | B1-B3 by default; `PAIRED_BATCHES=1,2` skips B3 on the warm-up and both measured legs (see [Skipping batch 3](#skipping-batch-3)) |
| Order | vanilla `spark` as an unmeasured warm-up, then `main`, then the PR, each over the same batches |
| Repetitions | none; one measured pass per commit |
| E2E | the sum of `engine_batch.duration_s` over the executed batches (all three by default), not CI elapsed time |
| Pins | each commit builds with the OpenIVM, LPTS and DuckDB pins of its own `spark-ext/dev/pins.env` |
| Validation | not run at SF100; the Parquet records `validation_mode=disabled`, `validation_status=not_run` (`PAIRED_VALIDATION=digest` is qualification-only and exits 2 at SF100) |

Each leg starts from fresh mutable engine state and reads the same verified, read-only TPC-DI inputs, which are
generated once per run. The inputs are identified by the path, size and SHA-256 of every file under the Delta source
directory (`staging*` excluded), not by names and sizes alone, and that identity is checked again before each leg.
Both runtime bundles are built before any timed work, and their hashes are checked again immediately before each leg. The
runtime images are built and identified once; the timed legs reuse them, and the engine image identity is verified before every
leg, so nothing is rebuilt inside a timed region.

## Runtime and per-commit build

The Spark and Spark OpenIVM images are public and need no registry secret: Spark 4.1.0's Hadoop 3 distribution
is copied from the digest-pinned `apache/spark:4.1.0` image, avoiding archive downloads on cold runners.
They retain JDK 21, Scala 2.13.17, Delta 4.2.0 and Apache Livy at the commit pinned by `LIVY_COMMIT` in
`src/containers/spark/Dockerfile`. The shared TPC-DI Delta writer and batch loader use the same Spark, Scala and
Delta versions. The TPC-DI generator is pinned to a `shannon-barrow/databricks-tpc-di` commit; the generator writes
its revision next to the data (`.ivmbench-generator-revision`) and it is recorded as `source_pins_json.tpcdi_generator`.

Livy's Maven dependencies use a BuildKit cache mount; the pinned source is still compiled on a cold cache.
Each paired runtime Compose build has a two-hour timeout, outside the timed benchmark legs.

`docker/docker-compose.spark-openivm-build.yml` builds the openivm-spark extension and its native bundle for one
commit. The paired harness passes it the pins and target of that commit's `spark-ext/dev/pins.env` and
`spark-ext/dev/targets/spark-4.1.env`: `OPENIVM_*`, `LPTS_*`, `DUCKDB_*`, `VCPKG_*`, `EXTENSION_CI_TOOLS_COMMIT`, the
Spark target, JDK, Scala binary version and sbt. The image tag is a hash of the Dockerfile, toolchain and
those revisions, so two commits with different pins never share an image or an output directory. The builder
writes `BUILD-INFO.json` (requested and actual revisions and the SHA-256 of each artifact) last, and the run fails
before any timed work if an actual revision differs from the pin or if the recorded SHA-256 of the JAR, the DuckDB
binary, the OpenIVM extension or the bundled `libstdc++`/`libgcc_s` differs from the exported file. The
`native_bundle` hash covers all of those files. Each leg mounts only its own bundle read-only, and
the bundle hashes are verified immediately before the leg starts. The builder serves Spark, Fabric JVM 3.5 and
Databricks OpenIVM, so its artifacts are selected per target rather than replacing a shared JAR. An ordinary run of
the local `spark-openivm` engine builds its Spark 4.1 bundle (Scala 2.13, JDK 21) into `mount/bin/spark-openivm-4.1/`,
because the local image runs Spark 4.1; the default `mount/bin/spark-openivm/` stays the Spark 3.5 bundle for the Fabric
and Databricks engines. The builder also receives the pinned `SBT_VERSION` and `SBT_SHA256`.

The batch loader is one image (`BATCH_LOADER_IMAGE`, default `ivm-bench/spark-batch-loader:spark-4.1`) shared by its init,
build and per-engine Compose projects. The runtime image identity covers every service of an engine's Compose model,
built or pulled (`docker compose pull --ignore-buildable` runs after the build), so an image-only service such as the MSSQL metastore is
recorded too.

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

`PAIRED_VALIDATION=digest` (default `disabled`) is for qualification at a small scale factor. It runs the per-model
digest validator after every batch, outside the timed region, and the run fails if any model differs from a recompute
of its definition. The Parquet then records `validation_mode=digest`, `validation_status=passed` only when every
batch of both legs passed. SF100 keeps `disabled`: the run rejects `digest` with `PAIRED_SCALE_FACTOR=100` (exit 2).

## Delta MERGE settings

Delta 4.2 refuses a MERGE whose source plan contains a cached relation while `materializeSource=none`
(`MergeIntoCommandBase.checkSourcePlanIsNotCached`, `failSourceCachedAfterMaterialization`). The check is static: it
only looks for a cached relation in the plan, because a cache does not pin Delta table versions. OpenIVM caches
its own per-refresh scratch views, uncaches them in the same refresh, and its MERGE source reads only those
views, never the target, so the concern does not apply. `spark-defaults.conf.tmpl` therefore sets
`materializeSource=none` (as before, to keep the multi-GiB scratch table that hits the 8 GiB broadcast cap away) and
`failSourceCachedAfterMaterialization=false`. `failIfSourceChanged` stays off because both scans of a cached source
read the same cache, so it could not detect staleness.

Each leg reports the effective values from Spark itself. The `verify` stage fails if a role did not report them or the
two roles differ, and records them as `delta_merge_materialize_source` and `delta_merge_fail_source_cached` in
`engine_config_json`.

`PAIRED_RENDERER_SHA` is stored as `run.renderer_commit_sha`. It records the renderer revision chosen before
the measurement and is not evidence of which build serves a page.

The run fails at the `build` stage when the ivm-bench checkout has uncommitted changes, because the recorded
benchmark commit would not describe what ran, or when the benchmark repository cannot be determined.

## Output

`$PAIRED_OUTPUT_DIR` defaults to `mount/paired/<run>.<attempt>/`. Cleanup deletes everything in `mount/` except
`benchmark-state/`, `oat-state/`, `paired/` and the owner marker, and removes this attempt's `paired/<run>.<attempt>/work/`,
so the run refuses (exit 2, before writing anything) an output directory that is `mount/` or contains it, that is inside
`mount/` but not strictly below `mount/paired/`, or that is a `work/` directory. A directory outside `mount/` is the
usual choice in CI. The output directory is validated by its resolved path, and `mount` itself must be the real
`<repo>/mount`: a `mount` that is a symlink or points outside the checkout is refused (exit 2) by both `run` and `cleanup`.
`engine_versions_json` is read from the labels of the runtime image that ran, not from build arguments. A preflight failure
(dirty checkout, unknown benchmark repository) removes any Parquet, manifest or result left in a reused output directory
before reporting the failure. A run that exits non-zero for any reason, including an interrupt or termination during
`convert`, also removes this head's Parquet and manifest, so a failed result never sits beside a publishable-looking snapshot.

| File | Written |
|---|---|
| `<PAIRED_PR_SHA>.parquet` | after both measured legs completed |
| `paired-manifest.json` | with the Parquet: comparison, execution ids, executed `batches`, E2E and per-batch seconds, input and config ids, Parquet SHA-256 |
| `paired-result.json` | always: `{schema, status, failure_stage, comparison_id}` |

`failure_stage` is one of `build`, `inputs`, `warmup`, `main`, `pr`, `verify` or `convert`, never free text.
A failed run exits non-zero and writes no Parquet. `mount/paired/<run>.<attempt>/work/` holds the plan, per-commit runtime
bundles and captured leg artifacts for diagnosis and is not part of what is published.

## Cleanup

`paired-benchmark.sh cleanup` needs only `PAIRED_RUN_ID` and `PAIRED_RUN_ATTEMPT`. The run writes `mount/.paired-owner`
naming the attempt that owns the mutable `mount/` data and its Docker resources, and holds an exclusive `flock` on
`mount/paired/.lock` for as long as it runs. A second run on the same checkout fails at once with exit 75 without
writing or cleaning anything. Because the holder owns the lock, a marker found by a run that has the lock belongs to an
exited process, and the run first reclaims its leftovers. Cleanup removes those compose
projects (by their run label, never with a daemon-wide prune), the runtime images the attempt built and the mutable
mount data, then the marker. It takes the lock before it reads the marker, does nothing for a marker owned by another attempt, waits up to two minutes for the
lock of its own attempt and refuses to clean up under a live run, and never touches the output
directory. The run installs the same cleanup on exit, interrupt and termination.

## Parquet contract

The snapshot follows the additive 1.1 dashboard contract in [`tools/dashboard-contract.json`](../tools/dashboard-contract.json);
see the [dashboard producer notes](../tools/dashboard-README.md). Every run-owned row carries an `execution_id`
(`<run>.<attempt>.main` and `<run>.<attempt>.pr`) so two runs of the same Spark commit stay distinct, and the two
roles are paired per model by exact `model_id`, `batch` and `execution_id`.

### Skipping batch 3

`PAIRED_BATCHES=1,2` runs only B1 and B2 on the warm-up and both measured legs; the default `1,2,3` (also when unset or
empty) is unchanged, and any other value is rejected with exit 2 before anything is built. Datagen still stages all
three batches, so the verified source inputs (`manifest_sha256`) are identical either way. What the files record:

| Where | Default | `PAIRED_BATCHES=1,2` |
|---|---|---|
| `engine_config_json.batches` (always written; the only list-valued config key) | `[1,2,3]` | `[1,2]` |
| `batch_insert_pct_json` and `input_manifest_json.batch_insert_pct` (executed batches only) | `{"1":100,"2":1,"3":2}` | `{"1":100,"2":1}` |
| `engine_batch` rows per execution | 3 | 2 |
| `model` rows per execution | 3 x 49 | 2 x 49 |
| `paired-manifest.json` `batches`; `executions[].batch_s` aligned to it | `[1,2,3]` | `[1,2]` |
| `executions[].e2e_s` | sum of 3 batches | sum of 2 batches |

A skipped batch emits no `engine_batch` or `model` row, so the intent is read from `batches`, never from missing rows.
The converter requires exactly the requested set (every requested batch present and succeeded, none outside it) and
the publisher cross-checks the manifest against the Parquet. `input_id` and `config_id` differ between the two
variants because the batch set is part of both. Parquet written before this field existed means `[1,2,3]`.

## Publishing

`openivm-spark` invokes its pinned `tools/dashboard-paired-publish.sh <file> <blob-name>` with **Spark's**
`BASE64_ENV` or exported `BENCHMARK_STORAGE_ACCOUNT_NAME`, `BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC`
and `BENCHMARK_STORAGE_CONTAINER_SAS_URL`. Only the `ivmbench/parquet-openivm-spark` [container SAS](benchmark-storage/README.md)
is accepted. Supply `PAIRED_RUN_ID` and `PAIRED_RUN_ATTEMPT` separately. The upload receipt contains
`status`, the unsigned public `url`, `etag` and `blob`. Blobs carry the metadata
`producer=openivm_spark_sf100`, `run_id` and `run_attempt`. Only canonical names are accepted:
`<sha>.parquet`, `<sha>.manifest.json` and `<sha>.<run>.<attempt>.(main|pr|comparison).png`. An older run or
attempt never overwrites a newer one (exit 3), an unowned blob is never replaced (exit 4), only the SF100 workload
(`scale_factor=100`, `tpc-di/standard/sf100`) is accepted, and a manifest is accepted only if its hash, size, executions,
`input_id`, `config_id`, validation fields and benchmark commit match the Parquet beside it.
`dashboard-paired-publish.sh cleanup [--days 30] [--dry-run]` deletes only owned canonical blobs older than the
limit and rejects any other argument before deleting anything. Bench publishes its separate 365-day history to `parquet-ivm-bench`.
