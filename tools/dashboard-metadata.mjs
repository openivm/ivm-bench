import { createHash } from 'node:crypto';

const hex40 = /^[0-9a-f]{40}$/;
const sha256 = /^sha256:[0-9a-f]{64}$/;
const repository = /^[A-Za-z0-9._-]{1,64}\/[A-Za-z0-9._-]{1,100}$/;
const word = /^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$/;
const configString = /^[A-Za-z0-9._:-]{1,64}$/;

export const pinKeys = ['openivm_spark', 'openivm', 'lpts', 'lpts_ducklake', 'extension_ci_tools', 'duckdb', 'vcpkg', 'livy', 'tpcdi_generator'];
export const artifactKeys = ['spark_openivm_jar', 'native_bundle', 'runtime_image'];
export const versionKeys = ['spark', 'scala', 'java', 'delta', 'livy', 'dbt', 'dbt_adapter', 'python'];
export const configKeys = ['dbt_threads', 'schedule', 'spark_driver_memory', 'spark_driver_cores', 'container_cpu_limit',
  'container_memory_limit_gb', 'openivm_validate', 'openivm_profile_refresh', 'openivm_query_log', 'storage_metrics', 'spark_metrics_capture',
  'delta_merge_materialize_source', 'delta_merge_fail_source_cached'];
// Batch 3 may be skipped, so the executed batches are recorded explicitly rather than inferred from row counts.
export const batchSets = [[1, 2, 3], [1, 2]];
export const batchList = value => Array.isArray(value) && batchSets.some(set => set.length === value.length && set.every((n, i) => value[i] === n))
  ? [...value] : null;
// Spark's own report of how the Delta MERGE source is treated, mapped to the configuration keys above.
const mergeSettingKeys = {
  'spark.databricks.delta.merge.materializeSource': 'delta_merge_materialize_source',
  'spark.databricks.delta.merge.failSourceCachedAfterMaterialization': 'delta_merge_fail_source_cached',
};

// Identity digests hash this exact text, so Python can reproduce it with
// json.dumps(x, sort_keys=True, separators=(',', ':'), ensure_ascii=False). Floats are excluded on purpose.
export function canonical(value) {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return JSON.stringify(value);
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new Error('Canonical JSON only supports integers.');
    return String(value);
  }
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object') {
    const keys = Object.keys(value).sort();
    if (keys.some(key => !/^[\x20-\x7e]*$/.test(key))) throw new Error('Canonical JSON only supports ASCII keys.');
    return `{${keys.map(key => `${JSON.stringify(key)}:${canonical(value[key])}`).join(',')}}`;
  }
  throw new Error('Canonical JSON does not support this value.');
}
export const digest = text => `sha256:${createHash('sha256').update(text, 'utf8').digest('hex')}`;

const match = (value, pattern) => typeof value === 'string' && pattern.test(value) ? value : null;
const plain = value => value && typeof value === 'object' && !Array.isArray(value) ? value : {};
const pick = (value, keys, valid) => Object.fromEntries(keys.flatMap(key => {
  const entry = valid(plain(value)[key]);
  return entry === null || entry === undefined ? [] : [[key, entry]];
}));
const nonEmpty = object => Object.keys(object).length ? object : null;

export const sha = value => match(value, hex40);
export const repo = value => match(value, repository);

export function text(value, max = 200) {
  if (typeof value !== 'string') return null;
  const clean = value.replace(/[\u0000-\u001f\u007f]+/g, ' ').trim();
  return clean ? clean.slice(0, max) : null;
}

export function integer(value, min, max) {
  const n = typeof value === 'string' && /^\d{1,16}$/.test(value) ? Number(value) : value;
  return Number.isSafeInteger(n) && n >= min && n <= max ? n : null;
}

export const runnerName = value => match(value, /^[A-Za-z0-9._-]{1,64}$/);

export function host(raw) {
  const source = plain(raw);
  const model = typeof source.cpu_model === 'string' ? source.cpu_model.replace(/\s+/g, ' ').trim() : null;
  const memory = integer(source.host_memory_bytes, 1, 2 ** 50);
  return {
    runner: runnerName(source.runner_name),
    runner_os: ['Linux', 'Windows', 'macOS'].includes(source.runner_os) ? source.runner_os : null,
    runner_arch: ['X64', 'ARM64', 'X86', 'ARM'].includes(source.runner_arch) ? source.runner_arch : null,
    vm_size: match(source.vm_size, /^[A-Za-z0-9_]{1,64}$/),
    vm_region: match(source.vm_region, /^[a-z0-9]{1,32}$/),
    cpu_model: match(model, /^[A-Za-z0-9 ()@.,_/+-]{1,120}$/) && !/(?:\d{1,3}\.){3}\d{1,3}/.test(model) ? model : null,
    cpu_logical_count: integer(source.cpu_logical_count, 1, 65536),
    host_memory_bytes: memory === null ? null : BigInt(memory),
    os_description: match(source.os_description, /^[A-Za-z0-9 ._()/+-]{1,80}$/),
    kernel_release: match(source.kernel_release, /^[A-Za-z0-9._+-]{1,80}$/),
    docker_version: match(source.docker_version, /^[0-9][A-Za-z0-9._+-]{0,31}$/),
  };
}

export const runnerLabels = value => {
  const labels = Array.isArray(value) ? value.filter(label => match(label, /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/)).slice(0, 16) : [];
  return labels.length ? JSON.stringify(labels) : null;
};
export const jobName = value => match(value, /^[A-Za-z0-9 ._()/:-]{1,100}$/);
export const jobUrl = value => match(value, /^https:\/\/github\.com\/[A-Za-z0-9._-]{1,64}\/[A-Za-z0-9._-]{1,100}\/actions\/runs\/\d{1,20}\/job\/\d{1,20}$/);
export const runUrl = value => match(value, /^https:\/\/github\.com\/[A-Za-z0-9._-]{1,64}\/[A-Za-z0-9._-]{1,100}\/actions\/runs\/\d{1,20}$/);

export const pins = value => nonEmpty(pick(value, pinKeys, sha));
export const pinRepos = value => nonEmpty(pick(value, pinKeys, repo));
export const artifactHashes = value => nonEmpty(pick(value, artifactKeys, entry => match(entry, sha256)));
export const engineVersions = value => nonEmpty(pick(value, versionKeys, entry => match(entry, word)));
export const engineConfig = value => nonEmpty({
  ...pick(value, configKeys, entry => typeof entry === 'boolean' || Number.isSafeInteger(entry) ? entry : match(entry, configString)),
  ...pick(value, ['batches'], batchList),
});
export const mergeConfig = settings => Object.fromEntries(Object.entries(mergeSettingKeys).flatMap(([key, name]) => {
  const value = settings?.[key];
  return typeof value === 'string' && configString.test(value) ? [[name, value === 'true' || value === 'false' ? value === 'true' : value]] : [];
}));

export const validationStates = {
  disabled: ['not_run'], digest: ['passed', 'failed', 'not_run'], exact: ['passed', 'failed', 'not_run'],
  not_applicable: ['not_applicable'],
};

// Ordinary files hold several engines per run, so what was observed for each engine is kept under its own id.
export function engineRuntime(value) {
  const entries = Object.entries(plain(value)).sort(([a], [b]) => a.localeCompare(b)).flatMap(([engine, raw]) => {
    if (!/^[a-z0-9-]{1,64}$/.test(engine)) return [];
    const validation = plain(raw?.validation);
    const entry = {
      versions: engineVersions(raw?.versions), artifact_hashes: artifactHashes(raw?.artifact_hashes),
      config: engineConfig(raw?.config),
      validation: validationStates[validation.mode]?.includes(validation.status)
        ? { mode: validation.mode, status: validation.status } : null,
    };
    const present = Object.fromEntries(Object.entries(entry).filter(([, v]) => v));
    return Object.keys(present).length ? [[engine, present]] : [];
  });
  return entries.length ? canonical(Object.fromEntries(entries)) : null;
}

export function inputManifest(value) {
  const source = plain(value);
  const percentages = plain(source.batch_insert_pct);
  const listed = Object.keys(percentages).sort();
  const executed = batchSets.some(set => set.join(',') === listed.join(',')) ? listed : [];
  const batches = Object.fromEntries(executed.map(batch => [batch, integer(percentages[batch], 0, 100)]));
  const manifest = {
    workload: source.workload === 'standard' ? 'standard' : null,
    scale_factor: integer(source.scale_factor, 1, 100000),
    generator: source.generator === 'digen' ? 'digen' : null,
    generator_revision: sha(source.generator_revision),
    batch_insert_pct: batches,
    delta_table_count: integer(source.delta_table_count, 1, 10000),
    manifest_sha256: match(source.manifest_sha256, sha256),
  };
  if (!executed.length || Object.values(batches).includes(null) || Object.entries(manifest).some(([key, entry]) => key !== 'batch_insert_pct' && entry === null)) {
    throw new Error('Input manifest is incomplete or invalid.');
  }
  return manifest;
}

export function protocol(warmupSeconds) {
  const duration = typeof warmupSeconds === 'number' && Number.isFinite(warmupSeconds) && warmupSeconds >= 0
    ? Math.round(warmupSeconds * 1000) / 1000 : null;
  return { warmup: { performed: true, engine: 'spark', measured: false, duration_s: duration }, measured_passes: 1,
    order: ['main', 'pr'], same_machine: true, state: 'fresh_per_execution' };
}
