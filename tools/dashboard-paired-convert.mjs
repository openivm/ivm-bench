import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { curatedLogs, date, engineRows, json, number, read } from './dashboard-convert.mjs';
import * as meta from './dashboard-metadata.mjs';
import { pairedRetentionDays, sections, writeDashboard } from './dashboard-parquet.mjs';

export const engine = 'spark-openivm';
export const roles = ['main', 'pr'];
export const inventory = JSON.parse(readFileSync(new URL('./spark-openivm-model-inventory.json', import.meta.url), 'utf8'));
const expected = new Map(inventory.models.map(model => [model.model_id, model]));
if (inventory.schema !== 'ivmbench.model-inventory/1' || inventory.engine !== engine
    || expected.size !== inventory.models.length || inventory.models_per_batch !== expected.size) {
  throw new Error('Model inventory is invalid.');
}

function fail(message) { throw new Error(`Paired snapshot rejected: ${message}`); }
const check = (condition, message) => { if (!condition) fail(message); };
const json1 = value => value === null || value === undefined ? null : meta.canonical(value);

function roleRows(dir, role, context, manifest, validated) {
  const spec = context.roles?.[role] ?? fail(`missing ${role} role.`);
  const commit_sha = meta.sha(spec.commit_sha);
  const committed_at = date(spec.committed_at);
  check(commit_sha && committed_at, `${role} commit identity is invalid.`);
  const folder = `legs/${role}`;
  const leg = json(dir, `${folder}/leg.json`);
  check(leg.schema === 'ivmbench.paired-leg/1' && leg.role === role, `${role} leg record is invalid.`);
  check(leg.verified?.manifest_sha256 === manifest.manifest_sha256, `${role} ran against unverified source inputs.`);
  const artifacts = meta.artifactHashes(leg.verified?.artifact_hashes);
  check(artifacts && meta.artifactKeys.every(key => artifacts[key]), `${role} artifact hashes are incomplete.`);

  const experiment = json(dir, `${folder}/experiment.json`);
  const result = experiment.engines?.[engine];
  check(experiment.status === 'completed' && Object.keys(experiment.engines ?? {}).join() === engine, `${role} experiment is incomplete.`);
  check(result?.status === 'completed' && result.batches?.length === validated.batches.length,
    `${role} engine did not complete every requested batch.`);
  check(experiment.scale_factor === manifest.scale_factor && experiment.inputs?.workload === manifest.workload, `${role} workload does not match the inputs.`);
  check(experiment.inputs?.spark_tunables?.dbt_threads === context.engine_config?.dbt_threads,
    `${role} ran with a different dbt thread count than the recorded configuration.`);
  for (const n of validated.batches) {
    check(Number(experiment.inputs?.[`batch_${n}_pct`]) === manifest.batch_insert_pct[n], `${role} batch mix does not match the inputs.`);
  }

  const execution_id = `${context.comparison_id}.${role}`;
  const rows = Object.fromEntries(sections.map(section => [section, []]));
  const add = (section, values, name = null, batch = null) => rows[section].push({
    ...values, section, engine: name, batch, commit_sha, committed_at, execution_id, comparison_role: role,
  });
  const log = read(dir, `${folder}/benchmark-server.log`, true);
  if (log) for (const { engine: name, ...entry } of curatedLogs(log, new Set([engine]))) add('log', entry, name);
  engineRows({
    engine, result, allowFailure: false, add,
    source: {
      lineage: () => json(dir, `${folder}/dbt-server/lineage-${engine}.json`, true),
      sqlAnalysis: () => json(dir, `${folder}/dbt-server/sql-analysis-${engine}.json`, true),
      stats: () => read(dir, `${folder}/container_stats.jsonl`, true),
      run: n => json(dir, `${folder}/dbt-server/run-${engine}-batch${n}.json`, true),
    },
  });

  check(rows.engine_batch.length === validated.batches.length, `${role} must have exactly the requested engine batches.`);
  for (const n of validated.batches) {
    const batch = rows.engine_batch.find(row => row.batch === n);
    check(batch && batch.status === 'succeeded' && number(batch.duration_s) !== null && batch.models_total === expected.size
      && batch.models_failed === 0 && batch.models_skipped === 0, `${role} batch ${n} did not run every model successfully.`);
    const models = rows.model.filter(row => row.batch === n);
    const ids = new Set(models.map(row => row.model_id));
    check(models.length === expected.size && ids.size === expected.size && [...ids].every(id => expected.has(id)),
      `${role} batch ${n} models differ from the expected inventory.`);
    check(models.every(row => row.status === 'success' && number(row.execution_time_s) !== null && row.execution_time_s >= 0),
      `${role} batch ${n} has a model without a successful timing.`);
    for (const row of models) row.layer ??= expected.get(row.model_id).layer;
  }

  const windows = result.batches.flatMap(batch => [batch.extra?.wall_window_start_ms, batch.extra?.wall_window_end_ms]).filter(Number.isFinite);
  const text = (value, max) => meta.text(value, max);
  const machine = meta.host({ ...context.host, runner_name: context.runner?.name, runner_os: context.runner?.os, runner_arch: context.runner?.arch });
  const pins = meta.pins({ ...spec.pins, openivm_spark: commit_sha });
  check(pins?.openivm_spark === commit_sha, `${role} source pins are invalid.`);
  const pinRepos = meta.pinRepos({ ...spec.pin_repos, openivm_spark: validated.source_repo });
  const prNumber = meta.integer(spec.pr_number, 1, 2 ** 31 - 1);
  add('run', {
    subject: text(spec.subject), author: text(spec.author, 100), branch: text(spec.branch), pr_number: role === 'pr' ? prNumber : null,
    pr_title: role === 'pr' ? text(spec.pr_title) : null,
    run_id: validated.run_id, run_attempt: validated.run_attempt, run_url: meta.runUrl(context.workflow?.run_url),
    started_at: windows.length ? new Date(Math.min(...windows)) : date(experiment.started_at),
    finished_at: windows.length ? new Date(Math.max(...windows)) : date(experiment.ended_at),
    workflow: meta.jobName(context.workflow?.name), mode: 'paired', experiments_file: null,
    scale_factor: manifest.scale_factor, workload: validated.workload, batch_insert_pct_json: JSON.stringify(manifest.batch_insert_pct),
    engine_versions_json: json1(meta.engineVersions(spec.engine_versions)),
    comparison_id: context.comparison_id, execution_order: roles.indexOf(role) + 1,
    source_repo: validated.source_repo, benchmark_repo: validated.benchmark_repo, benchmark_commit_sha: validated.benchmark_commit_sha,
    workflow_job: meta.jobName(context.workflow?.job), job_url: meta.jobUrl(context.workflow?.job_url),
    runner_labels_json: meta.runnerLabels(context.runner?.labels),
    ...machine,
    source_pins_json: json1(pins), source_pin_repos_json: json1(pinRepos), artifact_hashes_json: json1(artifacts),
    engine_config_json: validated.config_text, input_manifest_json: validated.input_text,
    input_id: validated.input_id, config_id: validated.config_id,
    validation_mode: validated.validation_mode, validation_status: validated.validation_status,
    protocol_json: validated.protocol_text, renderer_commit_sha: meta.sha(context.renderer_commit_sha),
  });
  return rows;
}

export function convertPaired(dir) {
  const context = json(dir, 'paired-context.json');
  check(context.schema === 'ivmbench.paired-context/1', 'unsupported context.');
  const run_id = typeof context.workflow?.run_id === 'string' && /^\d{1,20}$/.test(context.workflow.run_id) ? context.workflow.run_id : null;
  const run_attempt = meta.integer(context.workflow?.run_attempt, 1, 1000);
  check(run_id && run_attempt && context.comparison_id === `${run_id}.${run_attempt}`, 'run identity is invalid.');
  const manifest = meta.inputManifest(context.input_manifest);
  const config = meta.engineConfig(context.engine_config);
  check(Number.isSafeInteger(config?.dbt_threads) && config.dbt_threads >= 1 && config.dbt_threads <= 999,
    'engine configuration is missing or unsupported.');
  check(config.batches && Object.keys(manifest.batch_insert_pct).join() === config.batches.join(),
    'the executed batches do not match the batch mix.');
  const validation_mode = context.validation?.mode;
  const validation_status = context.validation?.status;
  check(['disabled', 'digest', 'exact'].includes(validation_mode)
    && validation_status === (validation_mode === 'disabled' ? 'not_run' : 'passed'), 'validation record is invalid.');
  const input_text = meta.canonical(manifest);
  const config_text = meta.canonical(config);
  const validated = {
    run_id, run_attempt, workload: `tpc-di/${manifest.workload}/sf${manifest.scale_factor}`, batches: config.batches,
    source_repo: meta.repo(context.source_repo), benchmark_repo: meta.repo(context.benchmark?.repo),
    benchmark_commit_sha: meta.sha(context.benchmark?.commit_sha),
    input_text, input_id: meta.digest(input_text), config_text, config_id: meta.digest(config_text),
    validation_mode, validation_status, protocol_text: JSON.stringify(meta.protocol(context.protocol?.warmup_duration_s)),
  };
  check(validated.source_repo && validated.benchmark_repo && validated.benchmark_commit_sha, 'repository identity is invalid.');
  const snapshots = roles.map(role => roleRows(dir, role, context, manifest, validated));
  return { snapshots, workload: validated.workload, comparison_id: context.comparison_id, ...validated };
}

export function writePairedSnapshot(dir, { dataset = 'ci', generatedAt = new Date().toISOString(), output, outputDir = dir } = {}) {
  const paired = convertPaired(dir);
  const file = output ?? join(outputDir, `${paired.snapshots[1].run[0].commit_sha}.parquet`);
  writeDashboard(file, paired.snapshots, {
    dataset, generatedAt, workload: paired.workload, retention: pairedRetentionDays,
    kind: 'paired-comparison', comparisonId: paired.comparison_id,
  });
  const bytes = readFileSync(file);
  const manifest = {
    schema: 'ivmbench.paired-manifest/1', comparison_id: paired.comparison_id, parquet: basename(file),
    parquet_sha256: `sha256:${createHash('sha256').update(bytes).digest('hex')}`, parquet_bytes: bytes.length, batches: paired.batches,
    executions: paired.snapshots.map(rows => {
      const batch_s = paired.batches.map(n => rows.engine_batch.find(row => row.batch === n).duration_s);
      const [{ comparison_role: role, execution_id, commit_sha }] = rows.run;
      return { role, execution_id, commit_sha, e2e_s: batch_s.reduce((sum, value) => sum + value, 0), batch_s };
    }),
    input_id: paired.input_id, config_id: paired.config_id,
    validation_mode: paired.validation_mode, validation_status: paired.validation_status,
    benchmark_commit_sha: paired.benchmark_commit_sha,
  };
  writeFileSync(join(dirname(file), 'paired-manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
  return manifest;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const [dir, outputDir] = process.argv.slice(2);
    if (!dir) throw new Error('Usage: dashboard-paired-convert.mjs <paired work dir> [output dir]');
    console.log(JSON.stringify(writePairedSnapshot(dir, { outputDir: outputDir ?? dir })));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
