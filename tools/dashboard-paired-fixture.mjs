import { createHash } from 'node:crypto';
import { cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { engine, inventory, writePairedSnapshot } from './dashboard-paired-convert.mjs';

const hex = seed => createHash('sha1').update(seed).digest('hex');
const sha256 = seed => `sha256:${createHash('sha256').update(seed).digest('hex')}`;
const layers = { bronze: 0, silver: 1, gold: 2 };

const mix = { 1: 100, 2: 1, 3: 2 };

function writeLeg(root, role, sha, scale, factor, executed, threads) {
  const dir = join(root, 'legs', role);
  mkdirSync(join(dir, 'dbt-server'), { recursive: true });
  const start = Date.parse(role === 'main' ? '2026-05-01T10:00:00Z' : '2026-05-01T11:00:00Z');
  const batches = executed.map(n => ({
    batch_num: n, status: 'completed', duration_s: Number((((n === 1 ? 900 : 60 * n) * factor) + (sha.charCodeAt(0) % 7)).toFixed(3)),
    extra: { wall_window_start_ms: start + n * 1_200_000, wall_window_end_ms: start + n * 1_200_000 + 1_000_000 },
  }));
  writeFileSync(join(dir, 'experiment.json'), JSON.stringify({
    status: 'completed', scale_factor: scale, started_at: new Date(start).toISOString(), ended_at: new Date(start + 4_000_000).toISOString(),
    inputs: { workload: 'standard', batch_1_pct: '100', batch_2_pct: '1', batch_3_pct: '2', spark_tunables: { dbt_threads: threads } },
    engines: { [engine]: { status: 'completed', batches } },
  }));
  writeFileSync(join(dir, 'dbt-server', `lineage-${engine}.json`), JSON.stringify({
    nodes: inventory.models.map(model => ({ unique_id: model.model_id, name: model.model_name, schema: model.layer, resource_type: 'model', role: 'model' })),
    edges: [],
  }));
  for (const n of executed) {
    writeFileSync(join(dir, 'dbt-server', `run-${engine}-batch${n}.json`), JSON.stringify({
      full_refresh: false,
      nodes: inventory.models.map((model, index) => ({
        unique_id: model.model_id, name: model.model_name, resource_type: 'model', status: 'success',
        execution_time_s: Number((((layers[model.layer] + 1) * (index % 9 + 1) * 0.5 + n) * factor).toFixed(3)), rows_affected: 1000 * n + index,
      })),
    }));
  }
  const verified = {
    manifest_sha256: sha256(`inputs-${scale}`),
    artifact_hashes: { spark_openivm_jar: sha256(`jar-${sha}`), native_bundle: sha256(`native-${sha}`), runtime_image: sha256('runtime') },
  };
  writeFileSync(join(dir, 'leg.json'), JSON.stringify({ schema: 'ivmbench.paired-leg/1', role, verified, started_at: new Date(start).toISOString() }));
}

// Writes a synthetic but fully valid paired input tree into `root`.
export function writeFixtureTree(root, { sameSha = false, scale = 100, batches = [1, 2, 3], dbtThreads = 4 } = {}) {
  mkdirSync(root, { recursive: true });
  const main = hex('main-tip'), pr = sameSha ? main : hex('pr-head');
  const pins = sha => ({ openivm: hex(`openivm-${sha}`), lpts: hex(`lpts-${sha}`), duckdb: hex(`duckdb-${sha}`),
    extension_ci_tools: hex(`ci-tools-${sha}`), vcpkg: hex('vcpkg'), livy: hex('livy'), tpcdi_generator: hex('generator') });
  const pin_repos = { openivm: 'openivm/openivm', lpts: 'cwida/lpts', duckdb: 'duckdb/duckdb',
    extension_ci_tools: 'duckdb/extension-ci-tools', vcpkg: 'microsoft/vcpkg', livy: 'apache/livy', tpcdi_generator: 'shannon-barrow/databricks-tpc-di' };
  const versions = { spark: '4.1.0', scala: '2.13.17', java: '21.0.5', delta: '4.2.0', livy: '0.9.0', dbt: '1.10.0', dbt_adapter: '1.9.0', python: '3.12.3' };
  const context = {
    schema: 'ivmbench.paired-context/1', comparison_id: '1234567890.1',
    benchmark: { repo: 'openivm/ivm-bench', commit_sha: hex('benchmark') }, source_repo: 'openivm/openivm-spark',
    workflow: { name: 'Spark OpenIVM performance', job: 'sf100-paired', run_id: '1234567890', run_attempt: 1,
      job_url: 'https://github.com/openivm/openivm-spark/actions/runs/1234567890/job/9876543210',
      run_url: 'https://github.com/openivm/openivm-spark/actions/runs/1234567890' },
    runner: { name: 'synthetic-runner', labels: ['self-hosted', 'linux', 'x64', 'sf100'], os: 'Linux', arch: 'X64' },
    host: { vm_size: 'Standard_D32ds_v5', vm_region: 'westus3', cpu_model: 'Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz',
      cpu_logical_count: 32, host_memory_bytes: 128 * 2 ** 30, os_description: 'Ubuntu 24.04.1 LTS', kernel_release: '6.8.0-1017-azure', docker_version: '27.5.1' },
    renderer_commit_sha: hex('renderer'),
    validation: { mode: 'disabled', status: 'not_run' },
    input_manifest: { workload: 'standard', scale_factor: scale, generator: 'digen', generator_revision: hex('generator'),
      batch_insert_pct: Object.fromEntries(batches.map(n => [n, mix[n]])), delta_table_count: 20, manifest_sha256: sha256(`inputs-${scale}`) },
    engine_config: { dbt_threads: dbtThreads, batches, schedule: 'batch', spark_driver_memory: '24g', spark_driver_cores: 8, openivm_validate: false,
      openivm_profile_refresh: false, openivm_query_log: false, storage_metrics: true, spark_metrics_capture: true,
      delta_merge_materialize_source: 'none', delta_merge_fail_source_cached: false },
    protocol: { warmup_duration_s: 1980.5 },
    roles: {
      main: { commit_sha: main, committed_at: '2026-04-30T09:00:00Z', branch: 'main', subject: 'Synthetic main tip', author: 'synthetic-author',
        pins: pins('main'), pin_repos, engine_versions: versions },
      pr: { commit_sha: pr, committed_at: '2026-05-01T08:00:00Z', branch: 'synthetic-branch', pr_number: 42, pr_title: 'Synthetic pull request',
        subject: 'Synthetic head commit', author: 'synthetic-contributor', pins: pins('pr'), pin_repos, engine_versions: versions },
    },
  };
  writeFileSync(join(root, 'paired-context.json'), JSON.stringify(context));
  writeLeg(root, 'main', main, scale, 1, batches, dbtThreads);
  writeLeg(root, 'pr', pr, scale, 0.93, batches, dbtThreads);
  return { context, main, pr };
}

// Converts a synthetic tree with the real paired converter; `output` is a .parquet path or a directory.
export function buildFixture(output, options = {}) {
  const root = mkdtempSync(join(tmpdir(), 'paired-fixture-'));
  try {
    const { pr } = writeFixtureTree(root, options);
    const requested = resolve(output);
    const target = requested.endsWith('.parquet') ? requested : join(requested, `${pr}.parquet`);
    const staged = join(root, basename(target));
    const manifest = writePairedSnapshot(root, { dataset: 'synthetic', generatedAt: '2026-05-01T12:00:00.000Z', output: staged });
    mkdirSync(dirname(target), { recursive: true });
    cpSync(staged, target);
    writeFileSync(join(dirname(target), 'paired-manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
    return manifest;
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [output, ...flags] = process.argv.slice(2);
  const known = ['--same-sha', '--skip-batch-3'];
  if (!output || flags.some(flag => !known.includes(flag))) {
    throw new Error('Usage: dashboard-paired-fixture.mjs <out.parquet|out-dir> [--same-sha] [--skip-batch-3]');
  }
  console.log(JSON.stringify(buildFixture(output, { sameSha: flags.includes('--same-sha'), batches: flags.includes('--skip-batch-3') ? [1, 2] : [1, 2, 3] })));
}
