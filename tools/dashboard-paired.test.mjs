import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { ContainerClient } from '@azure/storage-blob';
import { openDataset } from './dashboard-data.ts';
import { convert } from './dashboard-convert.mjs';
import { canonical, digest, host } from './dashboard-metadata.mjs';
import { convertPaired, writePairedSnapshot } from './dashboard-paired-convert.mjs';
import { buildFixture, writeFixtureTree } from './dashboard-paired-fixture.mjs';
import { canonicalName, cleanupPaired, pairedCli, parseCleanupArgs, producer, storageSettings, uploadPaired } from './dashboard-paired-publish.mjs';
import { dashboardStorage, PublishError } from './dashboard-storage.mjs';

const temp = t => {
  const dir = mkdtempSync(join(tmpdir(), 'dashboard-paired-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
};

test('paired snapshot has two executions keyed by execution id, even for one commit', async t => {
  for (const sameSha of [false, true]) {
    const dir = temp(t);
    const manifest = buildFixture(dir, { sameSha });
    const file = join(dir, manifest.parquet);
    const source = await openDataset(new File([readFileSync(file)], manifest.parquet));
    assert.equal(source.report.kind, 'paired-comparison');
    const runs = await source.read('run');
    assert.deepEqual(runs.map(run => [run.execution_id, run.comparison_role, run.execution_order]),
      [['1234567890.1.main', 'main', 1], ['1234567890.1.pr', 'pr', 2]]);
    assert.equal(runs[0].commit_sha === runs[1].commit_sha, sameSha);
    for (const section of ['engine_batch', 'model']) {
      const rows = await source.read(section);
      assert.ok(rows.every(row => ['1234567890.1.main', '1234567890.1.pr'].includes(row.execution_id)));
    }
    const batches = await source.read('engine_batch');
    assert.equal(batches.length, 6);
    assert.equal((await source.read('model')).length, 2 * 3 * 49);
    assert.deepEqual(manifest.executions.map(execution => execution.e2e_s),
      ['main', 'pr'].map(role => batches.filter(row => row.comparison_role === role).reduce((sum, row) => sum + row.duration_s, 0)));
    assert.equal(manifest.parquet_sha256, `sha256:${createHash('sha256').update(readFileSync(file)).digest('hex')}`);
    assert.equal(runs[0].input_id, runs[1].input_id);
    assert.equal(runs[0].input_id, digest(runs[0].input_manifest_json));
    assert.equal(runs[0].config_id, digest(runs[0].engine_config_json));
    assert.deepEqual([runs[0].validation_mode, runs[0].validation_status], ['disabled', 'not_run']);
    assert.equal(runs[0].artifact_hashes_json === runs[1].artifact_hashes_json, sameSha);
  }
});

test('rejects incomplete, unverified or mismatched comparisons instead of producing a file', t => {
  const mutate = (change, pattern) => {
    const dir = temp(t);
    writeFixtureTree(dir);
    change(dir);
    assert.throws(() => convertPaired(dir), pattern);
  };
  const edit = (dir, path, update) => {
    const file = join(dir, path);
    const value = JSON.parse(readFileSync(file, 'utf8'));
    update(value);
    writeFileSync(file, JSON.stringify(value));
  };
  mutate(dir => edit(dir, 'legs/pr/leg.json', leg => { leg.verified.manifest_sha256 = `sha256:${'0'.repeat(64)}`; }), /unverified source inputs/);
  mutate(dir => edit(dir, 'legs/main/dbt-server/run-spark-openivm-batch2.json', run => run.nodes.pop()), /did not run every model/);
  mutate(dir => edit(dir, 'legs/main/dbt-server/run-spark-openivm-batch1.json', run => { run.nodes[0].status = 'error'; }), /did not run every model/);
  mutate(dir => edit(dir, 'legs/pr/experiment.json', run => { run.inputs.batch_2_pct = '5'; }), /batch mix/);
  mutate(dir => edit(dir, 'legs/pr/experiment.json', run => { run.engines.spark = run.engines['spark-openivm']; }), /experiment is incomplete/);
  mutate(dir => edit(dir, 'paired-context.json', context => { context.validation.status = 'passed'; }), /validation record/);
  mutate(dir => edit(dir, 'paired-context.json', context => { context.engine_config.dbt_threads = 0; }), /engine configuration/);
  mutate(dir => edit(dir, 'legs/pr/experiment.json', run => { run.inputs.spark_tunables.dbt_threads = 8; }), /different dbt thread count/);
  const single = temp(t);
  writeFixtureTree(single, { dbtThreads: 1 });
  assert.equal(JSON.parse(convertPaired(single).snapshots[0].run[0].engine_config_json).dbt_threads, 1);
  mutate(dir => edit(dir, 'paired-context.json', context => { context.engine_config.batches = [1, 2]; }), /executed batches/);
  mutate(dir => edit(dir, 'paired-context.json', context => {
    context.engine_config.batches = [1, 2];
    delete context.input_manifest.batch_insert_pct[3];
  }), /every requested batch/);
});

test('public metadata is allowlisted and canonical digests exclude floats', () => {
  const clean = host({ cpu_model: 'Intel(R) Xeon(R) CPU @ 2.80GHz', vm_size: 'Standard_D32ds_v5', vm_region: 'westus3', host_memory_bytes: 1024,
    runner_os: 'Linux', runner_name: 'runner-1', docker_version: '27.5.1' });
  assert.equal(clean.cpu_model, 'Intel(R) Xeon(R) CPU @ 2.80GHz');
  assert.equal(clean.host_memory_bytes, 1024n);
  for (const hostile of [{ cpu_model: 'CPU 10.0.0.4' }, { vm_size: '/subscriptions/x' }, { runner_os: 'Plan9' }, { docker_version: '27 $(id)' }]) {
    assert.deepEqual(Object.values(host(hostile)).filter(value => value !== null), []);
  }
  assert.equal(canonical({ b: 1, a: [true, 'x'] }), '{"a":[true,"x"],"b":1}');
  assert.throws(() => canonical({ a: 0.5 }), /integers/);
});

test('ordinary conversion stamps execution identity and sanitized host facts', t => {
  const root = temp(t);
  const write = (name, value) => {
    mkdirSync(dirname(join(root, name)), { recursive: true });
    writeFileSync(join(root, name), JSON.stringify(value));
  };
  write('ci-results/engine-coverage.json', { passed: true, experiments: [{ batch_count: 1, params: { scale_factor: 10, workload: 'test' },
    engines: { spark: { passed: true, status: 'completed', durations_s: [2], batch_statuses: ['completed'] } } }] });
  write('mount/oat-state/latest/outputs.json', {});
  write('mount/oat-state/latest/exp-000/outputs.json', { status: 'completed', scale_factor: 10, inputs: { workload: 'test' },
    engines: { spark: { status: 'completed', batches: [{ batch_num: 1, duration_s: 2, status: 'completed' }] } } });
  const { rows } = convert(root, { commit_sha: 'a'.repeat(40), committed_at: '2026-03-01T08:00:00Z', run_id: '77', run_attempt: 2,
    repository: 'openivm/ivm-bench', runner_os: 'Linux', host: { cpu_model: 'CPU 10.0.0.4', cpu_logical_count: 8, runner_name: 'r-1' } });
  const [run] = rows.run;
  assert.deepEqual([run.execution_id, run.comparison_role, run.benchmark_commit_sha, run.cpu_logical_count, run.cpu_model, run.runner],
    ['77.2.sf10', null, 'a'.repeat(40), 8, null, 'r-1']);
  assert.ok(rows.engine_batch.every(row => row.execution_id === '77.2.sf10'));
});

function fakeContainer(initial = {}) {
  const blobs = new Map(Object.entries(initial));
  let revision = 0;
  const http = statusCode => Object.assign(new Error('storage'), { statusCode });
  const client = name => ({
    async getProperties() {
      if (!blobs.has(name)) throw http(404);
      return { etag: blobs.get(name).etag, metadata: blobs.get(name).metadata };
    },
    async uploadFile(path, { conditions, metadata, blobHTTPHeaders }) {
      const old = blobs.get(name);
      if ((conditions.ifNoneMatch && old) || (conditions.ifMatch && old?.etag !== conditions.ifMatch)) throw http(412);
      blobs.set(name, { etag: String(++revision), metadata, headers: blobHTTPHeaders, data: readFileSync(path), lastModified: new Date() });
      return { etag: String(revision) };
    },
    async deleteIfExists() { return { succeeded: blobs.delete(name) }; },
  });
  return { blobs, getBlockBlobClient: client, getBlobClient: client,
    async *listBlobsFlat() {
      for (const [name, blob] of [...blobs]) yield { name, metadata: blob.metadata, properties: { etag: blob.etag, lastModified: blob.lastModified } };
    } };
}

test('paired publisher only writes owned, newer-or-equal runs under canonical names', async t => {
  const dir = temp(t);
  const synthetic = buildFixture(join(dir, 'synthetic'));
  const run = { run_id: '1234567890', run_attempt: '1' };
  const png = join(dir, 'image.png');
  writeFileSync(png, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0]));
  const sha = synthetic.parquet.slice(0, 40);
  const container = fakeContainer();
  // Only a real CI dataset may be published, never the synthetic fixture.
  await assert.rejects(() => uploadPaired(container, join(dir, 'synthetic', synthetic.parquet), synthetic.parquet, run), /not the paired snapshot/);
  assert.equal(container.blobs.size, 0);
  // A qualification run at another scale shares the dataset and SHA-keyed names, so it must never reach the SF100 container.
  const small = join(dir, 'small');
  writeFixtureTree(small, { scale: 10 });
  const smallResult = writePairedSnapshot(small, { dataset: 'ci' });
  await assert.rejects(() => uploadPaired(container, join(small, smallResult.parquet), smallResult.parquet, run), /Only the tpc-di\/standard\/sf100 workload/);
  await assert.rejects(() => uploadPaired(container, join(small, 'paired-manifest.json'), `${smallResult.parquet.slice(0, 40)}.manifest.json`, run), /Only the tpc-di\/standard\/sf100 workload/);
  assert.equal(container.blobs.size, 0);
  const tree = join(dir, 'tree');
  writeFixtureTree(tree);
  const real = writePairedSnapshot(tree, { dataset: 'ci' });
  assert.equal((await uploadPaired(container, join(tree, real.parquet), real.parquet, run)).status, 'uploaded');
  assert.equal(container.blobs.get(real.parquet).headers.blobContentType, 'application/vnd.apache.parquet');
  assert.equal((await uploadPaired(container, join(tree, 'paired-manifest.json'), `${sha}.manifest.json`, run)).status, 'uploaded');
  // A manifest that disagrees with the Parquet beside it is not publishable as trusted metadata.
  const manifestFile = join(tree, 'paired-manifest.json');
  const good = JSON.parse(readFileSync(manifestFile, 'utf8'));
  const tamper = change => {
    writeFileSync(manifestFile, JSON.stringify(change(structuredClone(good))));
    return assert.rejects(() => uploadPaired(fakeContainer(), manifestFile, `${sha}.manifest.json`, run));
  };
  await tamper(m => ({ ...m, parquet_sha256: `sha256:${'0'.repeat(64)}` }));
  await tamper(m => ({ ...m, parquet_bytes: m.parquet_bytes + 1 }));
  await tamper(m => { m.executions[1].e2e_s += 1; return m; });
  await tamper(m => { m.executions[0].batch_s[1] += 1; return m; });
  await tamper(m => { m.executions[0].execution_id = m.executions[1].execution_id; return m; });
  await tamper(m => ({ ...m, executions: m.executions.slice(0, 1) }));
  await tamper(m => ({ ...m, input_id: `sha256:${'1'.repeat(64)}` }));
  await tamper(m => ({ ...m, config_id: undefined }));
  await tamper(m => ({ ...m, validation_status: 'passed' }));
  await tamper(m => ({ ...m, benchmark_commit_sha: 'f'.repeat(40) }));
  writeFileSync(manifestFile, JSON.stringify(good));
  const parquetBytes = readFileSync(join(tree, real.parquet));
  rmSync(join(tree, real.parquet));
  await assert.rejects(() => uploadPaired(fakeContainer(), manifestFile, `${sha}.manifest.json`, run), /not beside the manifest/);
  writeFileSync(join(tree, real.parquet), parquetBytes);
  await assert.rejects(() => uploadPaired(container, join(tree, real.parquet), real.parquet, { run_id: '1234567890', run_attempt: '2' }), /not the paired snapshot/);
  const image = `${sha}.1234567890.1.pr.png`;
  assert.deepEqual((await uploadPaired(container, png, image, run)).status, 'uploaded');
  assert.deepEqual(container.blobs.get(image).metadata, { producer, run_id: '1234567890', run_attempt: '1' });
  assert.equal(container.blobs.get(image).headers.blobContentType, 'image/png');
  await assert.rejects(() => uploadPaired(container, png, image, { run_id: '1234567890', run_attempt: '2' }), /does not match the run and attempt/);
  await assert.rejects(() => uploadPaired(container, png, 'latest.png', run), /canonical/);
  container.blobs.get(image).metadata = { producer, run_id: '1234567891', run_attempt: '1' };
  assert.equal((await uploadPaired(container, png, image, run)).status, 'stale');
  container.blobs.get(image).metadata = { producer, run_id: '1234567890', run_attempt: '3' };
  assert.equal((await uploadPaired(container, png, `${sha}.1234567890.1.pr.png`, run)).status, 'stale');
  container.blobs.get(image).metadata = {};
  assert.equal((await uploadPaired(container, png, image, run)).status, 'foreign');
});

test('a skipped batch 3 is recorded as the executed batch set instead of being inferred from missing rows', async t => {
  const dir = temp(t);
  const manifest = buildFixture(dir, { batches: [1, 2] });
  const source = await openDataset(new File([readFileSync(join(dir, manifest.parquet))], manifest.parquet));
  for (const run of await source.read('run')) {
    assert.deepEqual(JSON.parse(run.engine_config_json).batches, [1, 2]);
    assert.deepEqual(JSON.parse(run.batch_insert_pct_json), { 1: 100, 2: 1 });
  }
  const batches = await source.read('engine_batch');
  assert.deepEqual(batches.map(row => row.batch).sort(), [1, 1, 2, 2]);
  const models = await source.read('model');
  assert.equal(models.length, 2 * 2 * 49);
  assert.ok(models.every(row => row.batch <= 2));
  assert.deepEqual(manifest.batches, [1, 2]);
  assert.deepEqual(manifest.executions.map(execution => execution.batch_s.length), [2, 2]);
  assert.deepEqual(manifest.executions.map(execution => execution.e2e_s),
    manifest.executions.map(execution => execution.batch_s[0] + execution.batch_s[1]));

  const tree = join(dir, 'tree');
  writeFixtureTree(tree, { batches: [1, 2] });
  const real = writePairedSnapshot(tree, { dataset: 'ci' });
  const file = join(tree, 'paired-manifest.json');
  const name = `${real.parquet.slice(0, 40)}.manifest.json`;
  const run = { run_id: '1234567890', run_attempt: '1' };
  assert.equal((await uploadPaired(fakeContainer(), file, name, run)).status, 'uploaded');
  writeFileSync(file, JSON.stringify({ ...real, batches: [1, 2, 3] }));
  await assert.rejects(() => uploadPaired(fakeContainer(), file, name, run), /batches/);
});

test('a fixture written to a custom file name records that name in its manifest', t => {
  const dir = temp(t);
  const manifest = buildFixture(join(dir, 'sample.parquet'));
  assert.equal(manifest.parquet, 'sample.parquet');
  assert.equal(JSON.parse(readFileSync(join(dir, 'paired-manifest.json'), 'utf8')).parquet, 'sample.parquet');
});

test('cleanup removes only expired blobs this producer owns under canonical names', async () => {
  const old = new Date(Date.now() - 40 * 86_400_000), recent = new Date();
  const sha = 'a'.repeat(40);
  const owner = { producer, run_id: '1', run_attempt: '1' };
  const entry = (metadata, lastModified) => ({ etag: 'e', metadata, lastModified });
  const container = fakeContainer({
    [`${sha}.parquet`]: entry(owner, old), [`${sha}.manifest.json`]: entry(owner, recent),
    [`${sha}.1.1.main.png`]: entry(owner, old), [`images/${sha}/1-1/pr.png`]: entry(owner, old),
    'notes.txt': entry(owner, old), [`${'b'.repeat(40)}.parquet`]: entry({}, old),
    [`${'c'.repeat(40)}.parquet`]: entry({ producer: 'someone_else' }, old),
  });
  const dry = await cleanupPaired(container, { dryRun: true });
  assert.equal(dry.count, 3);
  assert.equal(container.blobs.size, 7);
  const cleaned = await cleanupPaired(container);
  assert.deepEqual(cleaned.blobs.sort(), [`${sha}.1.1.main.png`, `${sha}.parquet`, `images/${sha}/1-1/pr.png`].sort());
  assert.deepEqual([...container.blobs.keys()].sort(), [`${'b'.repeat(40)}.parquet`, `${'c'.repeat(40)}.parquet`, `${sha}.manifest.json`, 'notes.txt'].sort());
  const racing = fakeContainer({ [`${sha}.parquet`]: entry(owner, old) });
  const list = racing.listBlobsFlat.bind(racing);
  racing.listBlobsFlat = async function* () { for await (const item of list()) { racing.blobs.clear(); yield item; } };
  assert.deepEqual(await cleanupPaired(racing), { status: 'cleaned', days: 30, count: 0, blobs: [] });
  assert.equal(canonicalName('a.parquet'), null);
  assert.deepEqual(parseCleanupArgs([]), { days: 30, dryRun: false });
  assert.deepEqual(parseCleanupArgs(['--dry-run', '--days', '7']), { days: 7, dryRun: true });
  for (const bad of [['--dryrun'], ['--days'], ['--days', '0'], ['--days', 'x'], ['--days', '7', '--days', '8'], ['--dry-run', 'extra']]) {
    assert.throws(() => parseCleanupArgs(bad), /Unsupported paired-cleanup argument/, bad.join(' '));
  }
});

function grant(container, overrides = {}) {
  const query = new URLSearchParams({
    sv: '2023-11-03', sr: 'c', spr: 'https', sp: 'rwdl', se: new Date(Date.now() + 3600000).toISOString(),
    sig: Buffer.alloc(32, 251).toString('base64'), ...overrides,
  });
  return {
    BENCHMARK_STORAGE_ACCOUNT_NAME: 'ivmbench', BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC: container,
    BENCHMARK_STORAGE_CONTAINER_SAS_URL: `https://ivmbench.blob.core.windows.net/${container}?${query}`,
  };
}

test('publishers preserve encoded signatures and reject cross-container grants, even through BASE64_ENV', () => {
  const bench = grant('parquet-ivm-bench'), spark = grant('parquet-openivm-spark');
  const ids = { PAIRED_RUN_ID: '9', PAIRED_RUN_ATTEMPT: '2' };
  const encoded = env => Buffer.from(Object.entries(env).map(([k, v]) => `export ${k}='${v}'`).join('\r\n')).toString('base64');
  const check = (storage, env, name) => {
    const [url, query] = env.BENCHMARK_STORAGE_CONTAINER_SAS_URL.split('?');
    assert.equal(storage.client().getBlobClient(name).url, `${url}/${name}?${query}`);
    assert.equal(storage.publicUrl, url);
    assert.ok(!JSON.stringify(storage).includes('?'));
  };
  check(dashboardStorage(bench), bench, 'sf100/_server.parquet');
  check(dashboardStorage({ BASE64_ENV: encoded(bench) }), bench, '_server.parquet');
  check(storageSettings({ ...ids, BASE64_ENV: encoded(spark) }), spark, `${'a'.repeat(40)}.parquet`);
  assert.throws(() => dashboardStorage(spark), PublishError);
  assert.throws(() => storageSettings({ ...spark, ...ids, BASE64_ENV: encoded(bench) }), PublishError);
  assert.throws(() => storageSettings({ ...spark, ...ids, PAIRED_RUN_ID: 'x' }), /decimal/);
});

test('rejects wrong endpoints, ambiguous or over-privileged grants, and invalid SAS lifetimes before Azure', () => {
  const container = 'parquet-ivm-bench';
  const env = grant(container), url = env.BENCHMARK_STORAGE_CONTAINER_SAS_URL;
  const reject = value => assert.throws(() => dashboardStorage(value),
    error => error instanceof PublishError && !error.message.includes('?'));
  reject({ ...env, BENCHMARK_STORAGE_ACCOUNT_NAME: 'other' });
  reject({ ...env, BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC: 'parquet' });
  for (const invalid of [undefined, url.replace('https:', 'http:'), url.replace('ivmbench.', 'other.'),
    url.replace(container, 'parquet-openivm-spark'), url.replace(container, `${container}/nested`),
    url.replace(container, `other/../${container}`), `${url}#fragment`, `${url}&sp=rwdl`]) {
    reject({ ...env, BENCHMARK_STORAGE_CONTAINER_SAS_URL: invalid });
  }
  const time = days => new Date(Date.now() + days * 86400000).toISOString();
  for (const invalid of [{ sr: 'b' }, { spr: 'https,http' }, { sp: 'rwd' }, { sp: 'racwdl' },
    { ss: 'b', srt: 'co' }, { skoid: 'other' }, { sv: '' }, { sig: '' }, { se: 'invalid' },
    { se: time(-1) }, { st: time(1), se: time(2) }, { se: time(367) }, { st: time(-364), se: time(10) }]) {
    reject(grant(container, invalid));
  }
});

test('paired CLI returns an unsigned upload receipt and never echoes a failed signed request', async t => {
  const env = { ...grant('parquet-openivm-spark'), PAIRED_RUN_ID: '1234567890', PAIRED_RUN_ATTEMPT: '1' };
  const dir = temp(t);
  writeFixtureTree(dir);
  const { parquet } = writePairedSnapshot(dir, { dataset: 'ci' });
  const stdout = t.mock.method(console, 'log', () => {});
  const stderr = t.mock.method(console, 'error', () => {});
  t.mock.method(ContainerClient.prototype, 'getBlockBlobClient', fakeContainer().getBlockBlobClient);
  assert.equal(await pairedCli(['paired', join(dir, parquet), parquet], env), 0);
  assert.deepEqual(JSON.parse(stdout.mock.calls[0].arguments[0]), {
    status: 'uploaded', blob: parquet, etag: '1', url: `https://ivmbench.blob.core.windows.net/parquet-openivm-spark/${parquet}`,
  });
  t.mock.method(ContainerClient.prototype, 'listBlobsFlat', async function* () { throw new Error(this.url); });
  assert.equal(await pairedCli(['paired-cleanup', '--dry-run'], env), 1);
  assert.equal(stdout.mock.callCount(), 1);
  assert.match(stderr.mock.calls[0].arguments[0], /Paired publish failed/);
  assert.doesNotMatch(JSON.stringify(stderr.mock.calls.map(call => call.arguments)), /https:|sig=|%2B/);
});
