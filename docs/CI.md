# Manual cloud CI

Cloud CI is opt-in. GCI gates PRs using the affected local engines; only CI
runs after a merge to `main`, benchmarking eight local engines at SF10 and five at SF100 (see
[affected engines](CI_VS_GCI.md#affected-engines)). Cloud engines never run in
GCI. To reproduce a GCI subset, dispatch CI with the GCI preset and
`-f experiments_engines=<engine>[,<engine>...]`. In
[privy hub](http://127.0.0.1:7748/ui/relay-sas), mint an HTTPS sender URL
with enough TTL for the run (for example, six hours). Paste the full URL at
the secret prompt, never into command history. A repository admin creates the
`manual-run` environment once.

```bash
repo=mdrakiburrahman/ivm-bench
branch='<branch>'
gh api --method PUT "repos/$repo/environments/manual-run" --silent # admin, once
gh secret set IMDS_RELAY_TEMPORARY_SAS_URL --env manual-run --repo "$repo"
gh workflow run ci.yaml --repo "$repo" --ref "$branch" \
  -f engines=fabric-jvm-35 -f scale_factor=3 \
  -f batch_1_pct=1 -f batch_2_pct=0.001 -f batch_3_pct=0.002 \
  -f timeout_minutes=90
gh run list --repo "$repo" --workflow ci.yaml --branch "$branch" --event workflow_dispatch --limit 1
gh run watch <run-id> --repo "$repo" --exit-status
```

Alternatively, feed the URL file to `gh secret set` via stdin. Renew the secret
before it expires; the router cannot renew it. Other cloud credentials stay in
`BASE64_ENV`; the temporary URL is injected separately and takes precedence over
`.env`. See [CI inputs and experiment presets](CI_VS_GCI.md) for larger runs.

## Benchmark runner pool

CI uses any available Linux x64 self-hosted runner with the `ivm-bench-azure`
label. Omit `runner` when dispatching CI; individual machines cannot be selected.
CI sets `BENCHMARK_SERVER_HOST_PORT=0` so Docker assigns an available host port
to each run. `benchmark.sh` prints the URL it uses for health and progress.
Local runs still publish port 9000 by default.

Use `schedule=parallel` for parallel engine execution. Experiment files still
accept the legacy `parallel` setting.

## Build the Spark and Fabric image locally

The benchmark harness reuses the tagged Ubuntu 22.04/GCC 13 toolchain image for
DuckDB and Spark/Fabric, and builds it on a fresh machine. To build the
Spark/Fabric image directly with Docker Compose, prepare the same toolchain first.

```bash
docker compose -f docker/docker-compose.duckdb-openivm-build.yml build duckdb-openivm-toolchain
docker compose -f docker/docker-compose.spark-openivm-build.yml build
```

That command builds the default Spark 3.5 / Scala 2.12 / JDK 17 bundle used by the Fabric and Databricks engines. The
local Spark OpenIVM engine runs Spark 4.1, so the harness builds its bundle with
`SPARK_OPENIVM_TARGET=spark-4.1 SCALA_BINARY_VERSION=2.13 JDK_VERSION=21` into `mount/bin/spark-openivm-4.1/`
(`SPARK_OPENIVM_OUT_DIR`); mixing the two bundles fails at class loading.

## Databricks refresh metrics

In a manual CI run, the optional top-level `databricks_metrics_runs` list
in the experiments JSON requests a read-only lookup for completed SF100 runs.
For example, see [the mixed AUTO preset](../src/containers/benchmark-server/experiments/paper-sf100-mixed-databricks-auto.json).
Reporting downloads the selected benchmark artifacts, then issues one SQL
warehouse query after the timed benchmark. It requires read access to
`system.access.table_lineage` and `system.query.history`. Missing permissions
produce a warning without invalidating the benchmark. Remove that list to
run only the experiment. No historical job or MV is rerun.

The artifact includes `ci-results/refresh-metrics.csv` with coverage by
repetition and batch. Only results retained in each archive are checked.
An update can have several pipeline statements. Repeated lineage records for the
same statement count once. The warehouse command requesting a refresh is excluded.
A blank byte count means that at least one update or statement could not be
accounted for unambiguously. A measured zero is recorded as `0`.
