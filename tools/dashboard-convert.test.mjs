import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { convert, publicError } from './dashboard-convert.mjs';

test('emits one sanitized row per engine and log fingerprint across a multi-engine run', t => {
  const root = mkdtempSync(join(tmpdir(), 'dashboard-convert-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (name, value) => {
    const path = join(root, name);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, typeof value === 'string' ? value : JSON.stringify(value));
  };
  const localEngines = ['spark', 'duckdb'];
  const engines = Object.fromEntries(localEngines.map(engine => [engine, {
    status: 'completed',
    batches: [{ batch_num: 1, duration_s: 2, status: 'completed' }],
  }]));
  write('ci-results/engine-coverage.json', { passed: true, experiments: [{
    batch_count: 1, params: { scale_factor: 10, workload: 'test' },
    engines: Object.fromEntries(localEngines.map(engine => [engine, {
      passed: true, status: 'completed', durations_s: [2], batch_statuses: ['completed'],
    }])),
  }] });
  const oat = 'mount/oat-state/latest';
  write(`${oat}/outputs.json`, {});
  write(`${oat}/exp-000/outputs.json`, { status: 'completed', scale_factor: 10, inputs: { workload: 'test' }, engines });
  const warning = engine => `2026-03-01 09:00:00,000 [WARNING] services.engine_runner: Failed to fetch lineage for ${engine}: private details`;
  write(`${oat}/benchmark-server.log`, ['spark', 'duckdb', 'spark', 'untested'].map(warning).join('\n'));
  const { rows } = convert(root, { commit_sha: 'a'.repeat(40), committed_at: '2026-03-01T08:00:00Z' });
  assert.deepEqual(rows.log.map(({ engine, fingerprint, message, collapsed_count }) =>
    [engine, fingerprint, message, collapsed_count]), [
    ['spark', 'lineage-fetch', 'Failed to fetch lineage.', 2],
    ['duckdb', 'lineage-fetch', 'Failed to fetch lineage.', 1],
  ]);
});

test('exports real failure causes without secrets, and keeps prior successful batches at both scales', t => {
  const root = mkdtempSync(join(tmpdir(), 'dashboard-failure-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (name, value) => {
    const path = join(root, name);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, JSON.stringify(value));
  };
  const identity = { commit_sha: 'b'.repeat(40), committed_at: '2026-11-01T08:00:00Z' };
  for (const scale of [10, 100]) {
    const experiment = {
      status: 'completed', scale_factor: scale,
      inputs: { workload: 'standard', feature_flags: { allow_engine_failures: true } },
      engines: {
        duckdb: { status: 'failed', extra: { failure_kind: 'engine', failure_stage: 'batch' }, batches: [
          { batch_num: 1, status: 'completed', duration_s: 2 },
          { batch_num: 2, status: 'failed', duration_s: null,
            error: 'out of memory; exited with code 137; https://private/?sig=SECRET password=SECRET\nSQL: SECRET' },
          { batch_num: 3, status: 'not_run', duration_s: null },
        ] },
        spark: { status: 'completed', batches: [1, 2, 3].map(batch_num => ({ batch_num, status: 'completed', duration_s: 5 })) },
      },
    };
    write('ci-results/engine-coverage.json', { passed: true, experiments: [{
      batch_count: 3, allow_engine_failures: true, params: { scale_factor: scale, workload: 'standard' }, engines: {
        duckdb: { passed: false, accepted: true, status: 'failed',
          durations_s: [2, null, null], batch_statuses: ['completed', 'failed', 'not_run'] },
        spark: { passed: true, accepted: true, status: 'completed',
          durations_s: [5, 5, 5], batch_statuses: ['completed', 'completed', 'completed'] },
      },
    }] });
    write('mount/oat-state/latest/outputs.json', {});
    const output = 'mount/oat-state/latest/exp-000/outputs.json';
    write(output, experiment);
    const { rows } = convert(root, identity);
    assert.equal(rows.run[0].scale_factor, scale);
    assert.deepEqual(rows.engine_batch.slice(0, 3).map(row => [row.status, row.duration_s]), [
      ['succeeded', 2], ['failed', null], ['not_run', null],
    ]);
    assert.equal(rows.engine_batch[1].error_message, 'batch: Out of memory; Process exited with code 137.');
    assert.ok(!JSON.stringify(rows).includes('SECRET'));
    experiment.engines.duckdb.batches[1].error = 'Catalog epoch advanced while committing; SQL SECRET https://private/?token=SECRET';
    write(output, experiment);
    const uncommon = convert(root, identity).rows;
    assert.equal(uncommon.engine_batch[1].error_message, 'batch: Engine failed; diagnostic withheld (unclassified cause).');
    assert.equal(uncommon.engine_batch.filter(row => row.engine === 'spark' && row.status === 'succeeded').length, 3);
    assert.ok(!JSON.stringify(uncommon).includes('SECRET'));
    for (const corrupt of [
      changed => { changed.scale_factor = scale === 100 ? 10 : 100; },
      changed => { changed.engines.spark.batches[0].duration_s = 99; },
      changed => { changed.engines.duckdb = structuredClone(changed.engines.spark); },
      changed => { changed.engines.spark = structuredClone(changed.engines.duckdb); },
      changed => { changed.engines.duckdb.batches[2].status = 'failed'; },
    ]) {
      const changed = structuredClone(experiment);
      corrupt(changed);
      write(output, changed);
      assert.throws(() => convert(root, identity), /match coverage/);
    }
    delete experiment.engines.spark;
    write(output, experiment);
    assert.throws(() => convert(root, identity), /match coverage/);
  }
  assert.equal(publicError('unknown SECRET', 'batch'), 'batch: Engine failed; diagnostic withheld (unclassified cause).');
  assert.throws(() => publicError('', 'batch'), /execution-stage/);
  assert.throws(() => publicError('out of memory', 'build'), /execution-stage/);
  assert.equal(publicError('Connection refused https://private/?sig=SECRET', 'startup'), 'startup: Connection refused.');
});
