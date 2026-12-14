import { readFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import contract from './dashboard-contract.json' with { type: 'json' };
import { engineConfig, engineRuntime, host as publicHost, jobName, jobUrl, mergeConfig, repo, runnerLabels, runnerName } from './dashboard-metadata.mjs';
import { sections, writeDashboard } from './dashboard-parquet.mjs';

export function read(root, path, optional = false) {
  try { return readFileSync(join(root, path), 'utf8'); }
  catch (error) {
    if (!optional || error.code !== 'ENOENT') throw error;
    return undefined;
  }
}
export function json(root, path, optional) {
  const text = read(root, path, optional);
  return text === undefined ? undefined : JSON.parse(text);
}
export const number = value => typeof value === 'number' && Number.isFinite(value) ? value : null;
const integer64 = value => Number.isSafeInteger(value) ? BigInt(value) : null;
export const date = value => typeof value === 'string' && Number.isFinite(Date.parse(value)) ? new Date(value) : null;
const text = value => typeof value === 'string' ? value : null;

const logTemplates = [
  [/^Failed to capture storage metrics for ([a-z0-9-]+) batch \d+:/, 'storage-metrics', 'Failed to capture batch storage metrics.'],
  [/^Failed to fetch lineage for ([a-z0-9-]+):/, 'lineage-fetch', 'Failed to fetch lineage.'],
  [/^Failed to fetch sql analysis for ([a-z0-9-]+):/, 'sql-analysis-fetch', 'Failed to fetch SQL analysis.'],
  [/^SSE stream error for ([a-z0-9-]+):/, 'sse-stream', 'Run event stream reported an error.'],
  [/^Failed to check run result for ([a-z0-9-]+) \(poll\):/, 'run-poll', 'Failed to poll run result.'],
  [/^Engine ([a-z0-9-]+) cleanup [a-z_]+ failed:/, 'engine-cleanup', 'Engine cleanup step failed.'],
  [/^Engine ([a-z0-9-]+) failed$/, 'engine-failed', 'Engine execution failed.'],
];

export function curatedLogs(content, engines) {
  const grouped = new Map();
  for (const line of content.split(/\r?\n/)) {
    const record = /^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) \[(WARNING|ERROR)\] services\.engine_runner: (.*)$/.exec(line);
    if (!record) continue;
    const logged_at = date(`${record[1].replace(' ', 'T').replace(',', '.')}Z`);
    if (!logged_at) continue;
    for (const [pattern, fingerprint, message] of logTemplates) {
      const engine = pattern.exec(record[3])?.[1];
      if (!engines.has(engine)) continue;
      const level = record[2] === 'WARNING' ? 'WARN' : 'ERROR';
      const key = `${engine}:${level}:${fingerprint}`;
      const prior = grouped.get(key);
      grouped.set(key, { engine, logged_at, level, source: 'benchmark-server', fingerprint, message,
        collapsed_count: (prior?.collapsed_count ?? 0) + 1 });
      break;
    }
  }
  return [...Map.groupBy(grouped.values(), row => row.engine).values()].flatMap(rows =>
    rows.sort((a, b) => a.level.localeCompare(b.level) || b.logged_at - a.logged_at).slice(0, 60));
}

function selectSamples(samples, batch) {
  const start = batch.extra?.wall_window_start_ms;
  const end = batch.extra?.wall_window_end_ms;
  if (!Number.isFinite(start) || !Number.isFinite(end)) return [];
  return samples.filter(sample => sample.timestamp_s * 1000 >= start && sample.timestamp_s * 1000 <= end);
}

function resourceSummary(samples) {
  const first = new Map(), last = new Map();
  const peaks = Object.fromEntries(['cpu_pct', 'mem_mb'].map(field => {
    const values = samples.map(sample => number(sample[field])).filter(v => v !== null);
    return [field, values.length ? Math.max(...values) : null];
  }));
  for (const sample of samples) {
    if (!Number.isFinite(sample.cpu_throttled_time_ns)) continue;
    if (!first.has(sample.container)) first.set(sample.container, sample.cpu_throttled_time_ns);
    last.set(sample.container, sample.cpu_throttled_time_ns);
  }
  const throttled = [...last].flatMap(([container, value]) => value >= first.get(container) ? [value - first.get(container)] : []);
  return { ...peaks, throttled_s: throttled.length ? throttled.reduce((sum, n) => sum + n, 0) / 1e9 : null };
}

export function publicError(error, stage) {
  if (!['startup', 'health', 'batch'].includes(stage) || typeof error !== 'string' || !error.trim()) {
    throw new Error('Failed engine is missing execution-stage diagnostics.');
  }
  // Export only recognized causes, never arbitrary exception text, SQL, URLs or logs.
  const causes = [
    [/\bout.of.memory\b|\boom(?:killed)?\b|memory limit|cannot allocate memory|java heap space/i, 'Out of memory'],
    [/\b(?:timed? ?out|timeout)\b|not healthy within|did not reach terminal status/i, 'Engine operation timed out'],
    [/connection refused/i, 'Connection refused'],
    [/connection reset|remote end closed|remote disconnected|connection aborted/i, 'Engine connection closed unexpectedly'],
    [/no space left on device/i, 'No space left on device'],
    [/segmentation fault|sigsegv/i, 'Engine segmentation fault'],
    [/failed to bind|address already in use|port is already allocated/i, 'Engine port unavailable'],
    [/dbt run failed/i, 'dbt reported a failed run'],
  ].filter(([pattern]) => pattern.test(error)).map(([, cause]) => cause);
  const exit = /\b(?:exit(?:ed)?(?: with)?(?: exit)? (?:code|status)|exitcode)[=: ]+(\d{1,3})\b/i.exec(error);
  if (exit) causes.push(`Process exited with code ${Number(exit[1])}`);
  if (!causes.length) return `${stage}: Engine failed; diagnostic withheld (unclassified cause).`;
  return `${stage}: ${causes.join('; ')}.`.slice(0, 300);
}

// Emits the lineage, operator, model, resource and engine_batch rows of one engine result.
// `source` supplies the engine's already-collected files: lineage(), sqlAnalysis(), stats(), run(batch).
export function engineRows({ engine, result, allowFailure, source, add }) {
  const lineage = source.lineage();
  const layer = new Map(lineage?.nodes?.map(node => [node.unique_id, node.schema]));
  const edges = Map.groupBy(lineage?.edges ?? [], edge => edge.to);
  for (const node of lineage?.nodes ?? []) {
    const values = { model_id: node.unique_id, model_name: node.name, layer: node.schema, resource_type: node.resource_type, role: node.role };
    add('lineage', values, engine);
    for (const edge of edges.get(node.unique_id) ?? []) add('lineage', { ...values, depends_on: edge.from }, engine);
  }
  for (const model of source.sqlAnalysis()?.models ?? []) {
    if (!model.operators || model.parse_error) continue;
    const counts = Object.fromEntries(Object.keys(contract.sections.operator).filter(k => k !== 'model_id')
      .map(k => [k, number(model.operators[k])]));
    add('operator', { model_id: model.unique_id, ...counts }, engine);
  }
  const samples = source.stats()?.split(/\r?\n/).filter(Boolean).map(line => JSON.parse(line)) ?? [];
  let failed = false;
  for (const [index, batch] of result.batches.entries()) {
    const n = batch.batch_num;
    if (n !== index + 1) throw new Error('Invalid batch sequence.');
    if (batch.status !== 'completed') {
      if (!allowFailure || result.status !== 'failed' || result.extra?.failure_kind !== 'engine'
          || batch.duration_s !== null) throw new Error('Invalid recorded engine failure.');
      if (batch.status === 'failed' && !failed) {
        failed = true;
        add('engine_batch', { status: 'failed', duration_s: null,
          error_message: publicError(batch.error, result.extra.failure_stage) }, engine, n);
      } else if (batch.status === 'not_run' && failed && !batch.error) {
        add('engine_batch', { status: 'not_run', duration_s: null, error_message: null }, engine, n);
      } else throw new Error('Invalid unattempted batch sequence.');
      continue;
    }
    if (failed || number(batch.duration_s) === null || batch.duration_s < 0) {
      throw new Error('Invalid batch in a coverage-passing experiment.');
    }
    const dbtRun = source.run(n);
    const models = dbtRun?.nodes?.filter(node => node.resource_type === 'model');
    for (const model of models ?? []) {
      add('model', {
        model_id: model.unique_id, model_name: model.name, layer: layer.get(model.unique_id), resource_type: model.resource_type,
        status: model.status, execution_time_s: number(model.execution_time_s), rows_affected: integer64(model.rows_affected),
        incremental: dbtRun.full_refresh === true ? false : null,
        incremental_reason: dbtRun.full_refresh === true ? 'Run used dbt full refresh' : null,
      }, engine, n);
    }
    const batchSamples = selectSamples(samples, batch);
    const summary = resourceSummary(batchSamples);
    for (const [container, points] of Map.groupBy(batchSamples, sample => sample.container)) {
      if (!/^[a-z0-9_.-]+$/i.test(container)) continue;
      const buckets = Math.min(points.length, 30);
      for (let i = 0; i < buckets; i++) {
        const sample = points[Math.round(i * (points.length - 1) / Math.max(1, buckets - 1))];
        const base = points[0].cpu_throttled_time_ns;
        add('resource', {
          sample_at: new Date(sample.timestamp_s * 1000), sample_index: i, container,
          cpu_pct: number(sample.cpu_pct), memory_mb: number(sample.mem_mb),
          throttled_s: Number.isFinite(base) && sample.cpu_throttled_time_ns >= base ? (sample.cpu_throttled_time_ns - base) / 1e9 : null,
        }, engine, n);
      }
    }
    const compute = batch.extra?.compute_metrics, storage = batch.extra?.storage;
    add('engine_batch', {
      status: 'succeeded', duration_s: batch.duration_s, compute_cpu_time_s: number(compute?.cpu_time_s),
      compute_cpu_stddev_s: number(compute?.cpu_time_stddev_s), compute_repetition_count: number(compute?.repetition_count),
      ...Object.fromEntries(['visible_output_bytes', 'helper_data_bytes', 'metadata_bytes', 'source_bytes', 'total_bytes', 'physical_state_bytes']
        .map(k => [k, integer64(storage?.[k])])),
      helper_over_visible: number(storage?.overhead_ratio_helper_to_visible),
      peak_memory_mb: summary.mem_mb, cpu_pct: summary.cpu_pct, throttled_s: summary.throttled_s,
      models_total: models?.length ?? null, models_incremental: models && dbtRun.full_refresh === true ? 0 : null,
      models_failed: models?.filter(m => ['error', 'fail'].includes(m.status)).length ?? null,
      models_skipped: models?.filter(m => m.status === 'skipped').length ?? null,
    }, engine, n);
  }
  if ((result.status === 'failed') !== failed) throw new Error('Engine status does not match its batches.');
}

const validatedEngines = { 'duckdb-openivm': 'exact', 'spark-openivm': 'digest', 'fabric-openivm-jvm-35': 'digest' };
// These engines validate inside the run and keep the verdict on each batch result instead of in a validation file.
const recordedValidation = {
  'materialize-emulator': { mode: 'exact', flagged: false, verdict: extra => extra?.correctness_validation?.status === 'passed' },
  'databricks-openivm': { mode: 'exact', flagged: true, verdict: extra => extra?.openivm_validation?.status === 'ok' },
};
const sparkTuned = /^(spark|fabric)/;

// Telemetry files can be absent or damaged without invalidating the benchmark itself.
function optionalJson(root, path) {
  try { return json(root, path, true) ?? null; } catch { return null; }
}

// What each engine ran with. The server persists observed images/artifacts; flags come from the experiment inputs.
function runtimeFor(engine, inputs, batchCount, readRuntime, readValidation, readSettings) {
  const flags = inputs.feature_flags ?? {};
  const mode = validatedEngines[engine];
  const recorded = recordedValidation[engine];
  const validationMode = mode ?? recorded?.mode;
  const batches = Array.from({ length: batchCount }, (_, i) => readValidation(i + 1));
  const validation = !validationMode ? { mode: 'not_applicable', status: 'not_applicable' }
    : (recorded ? recorded.flagged : true) && flags.openivm_validate !== true ? { mode: 'disabled', status: 'not_run' }
    : { mode: validationMode, status: batches.some(batch => batch && batch.status !== 'passed') ? 'failed'
      : batches.every(batch => batch?.status === 'passed') ? 'passed' : 'not_run' };
  const observed = readRuntime();
  return {
    versions: observed?.versions, artifact_hashes: observed?.artifact_hashes, validation,
    config: engineConfig({
      schedule: inputs.schedule, storage_metrics: flags.storage_metrics,
      ...(sparkTuned.test(engine) ? { dbt_threads: inputs.spark_tunables?.dbt_threads } : {}),
      ...(/^spark/.test(engine) ? { spark_metrics_capture: flags.spark_metrics_capture } : {}),
      ...(mode ? { openivm_validate: flags.openivm_validate, openivm_profile_refresh: flags.openivm_profile_refresh } : {}),
      ...(mode && mode !== 'exact' ? { openivm_query_log: flags.openivm_query_log, ...mergeConfig(readSettings()) } : {}),
    }),
  };
}

export function convert(root, identity) {
  const coverage = json(root, 'ci-results/engine-coverage.json');
  if (coverage.passed !== true || coverage.experiments?.length !== 1) throw new Error('Dashboard publication requires one coverage-passing experiment.');
  const base = 'mount/oat-state/latest';
  const overall = json(root, `${base}/outputs.json`);
  const experiment = json(root, `${base}/exp-000/outputs.json`);
  if (experiment.status !== 'completed') throw new Error('Benchmark experiment did not complete.');
  const { commit_sha, committed_at } = identity;
  if (!/^[0-9a-f]{40}$/.test(commit_sha) || !date(committed_at)) throw new Error('Missing benchmark commit identity.');
  // The row history stays keyed by the head commit; the benchmark revision is the checkout that actually ran.
  const executed_sha = identity.executed_sha ?? commit_sha;
  if (!/^[0-9a-f]{40}$/.test(executed_sha)) throw new Error('Missing executed benchmark revision.');
  const scale = experiment.scale_factor;
  const inputs = experiment.inputs;
  if (!Number.isInteger(scale) || scale < 1 || typeof inputs?.workload !== 'string') throw new Error('Missing workload or scale factor.');
  const workload = `tpc-di/${inputs.workload}/sf${scale}`;
  const covered = coverage.experiments[0];
  if (scale !== covered.params?.scale_factor || inputs.workload !== covered.params?.workload) {
    throw new Error('Experiment workload or scale does not match coverage.');
  }
  const expected = Object.keys(covered.engines ?? {});
  if (!expected.length || expected.some(engine => !Object.hasOwn(experiment.engines, engine))
      || Object.keys(experiment.engines).some(engine => !expected.includes(engine))) {
    throw new Error('Experiment engines do not match coverage.');
  }
  const percentages = Object.fromEntries([1, 2, 3].flatMap(n => {
    const raw = inputs[`batch_${n}_pct`];
    const pct = typeof raw === 'string' && /^\d+(?:\.\d+)?$/.test(raw) ? Number(raw) : number(raw);
    return pct === null || pct < 0 || pct > 100 ? [] : [[n, pct]];
  }));
  const execution_id = /^\d{1,20}$/.test(identity.run_id ?? '') && Number.isInteger(identity.run_attempt) && identity.run_attempt > 0
    ? `${identity.run_id}.${identity.run_attempt}.sf${scale}` : null;
  const rows = Object.fromEntries(sections.map(section => [section, []]));
  const add = (section, values, engine = null, batch = null) => rows[section].push({
    ...values, section, engine, batch, commit_sha, committed_at: new Date(committed_at), execution_id, comparison_role: null,
  });
  const machine = publicHost({ ...identity.host, runner_os: identity.runner_os, runner_arch: identity.runner_arch });
  const repository = repo(identity.repository);
  add('run', {
    ...machine,
    ...Object.fromEntries(['subject', 'author', 'branch', 'pr_title', 'run_id', 'run_url'].map(k => [k, text(identity[k])])),
    runner: runnerName(identity.runner) ?? machine.runner,
    pr_number: number(identity.pr_number), run_attempt: number(identity.run_attempt),
    started_at: date(experiment.started_at), finished_at: date(experiment.ended_at),
    workflow: jobName(identity.workflow), mode: 'gci', experiments_file: overall.experiments_file ? basename(overall.experiments_file) : null,
    scale_factor: scale, workload, batch_insert_pct_json: JSON.stringify(percentages),
    source_repo: repository, benchmark_repo: repository, benchmark_commit_sha: executed_sha,
    workflow_job: jobName(identity.workflow_job), job_url: jobUrl(identity.job_url),
    runner_labels_json: runnerLabels(identity.runner_labels),
  });
  const dbt = `mount/results/${scale}/dbt-server`;
  const runtime = {};
  const log = read(root, `${base}/benchmark-server.log`, true);
  if (log) for (const { engine, ...entry } of curatedLogs(log, new Set(Object.keys(experiment.engines)))) add('log', entry, engine);
  for (const [engine, result] of Object.entries(experiment.engines)) {
    const verdict = covered.engines[engine];
    const allowFailure = covered.allow_engine_failures === true && inputs.feature_flags?.allow_engine_failures === true;
    if (!/^[a-z0-9-]+$/.test(engine) || !(verdict.passed === true || (allowFailure && verdict.accepted === true))) {
      throw new Error('Result contains an engine that did not pass coverage policy.');
    }
    if (!Array.isArray(result.batches) || result.batches.length !== covered.batch_count) {
      throw new Error('Result batch count does not match coverage.');
    }
    if (result.status !== verdict.status
        || !Array.isArray(verdict.batch_statuses) || !Array.isArray(verdict.durations_s)
        || verdict.batch_statuses.length !== result.batches.length
        || verdict.durations_s.length !== result.batches.length
        || result.batches.some((batch, index) => batch.status !== verdict.batch_statuses[index]
          || batch.duration_s !== verdict.durations_s[index])) {
      throw new Error('Engine outcomes do not match coverage.');
    }
    engineRows({
      engine, result, allowFailure, add,
      source: {
        lineage: () => json(root, `${dbt}/lineage-${engine}.json`, true),
        sqlAnalysis: () => json(root, `${dbt}/sql-analysis-${engine}.json`, true),
        stats: () => read(root, `${base}/exp-000/compute/${engine}-container_stats.jsonl`, true)
          ?? read(root, `mount/stats/${scale}/${engine}/container_stats.jsonl`, true),
        run: n => json(root, `${dbt}/run-${engine}-batch${n}.json`, true),
      },
    });
    runtime[engine] = runtimeFor(engine, inputs, covered.batch_count, () => {
      const observed = optionalJson(root, `${dbt}/runtime-${engine}.json`);
      return observed?.schema === 'ivmbench.engine-runtime/1' && observed.engine === engine ? observed : null;
    }, n => {
      const recorded = recordedValidation[engine];
      if (!recorded) return optionalJson(root, `${dbt}/validation-${engine}-batch${n}.json`);
      const extra = result.batches[n - 1]?.extra;
      return extra && (extra.correctness_validation || extra.openivm_validation)
        ? { status: recorded.verdict(extra) ? 'passed' : 'failed' } : null;
    },
    () => optionalJson(root, `${dbt}/${engine}-profile-export-batch1.json`)?.runtime_sql_settings);
  }
  if (!rows.engine_batch.length) throw new Error('No engine measurements were found.');
  rows.run[0].engine_runtime_json = engineRuntime(runtime);
  return { rows, workload, scale };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [root, identityPath, output] = process.argv.slice(2);
  if (!root || !identityPath || !output) throw new Error('Usage: dashboard-convert.mjs <artifact root> <identity JSON> <output.parquet>');
  const { rows, workload } = convert(root, JSON.parse(readFileSync(identityPath, 'utf8')));
  console.log(writeDashboard(output, [rows], { dataset: 'ci', workload, generatedAt: new Date().toISOString() }));
}
