import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { openDataset } from './dashboard-data.ts';
import { sections } from './dashboard-parquet.mjs';
import { publishSnapshots } from './dashboard-publish.mjs';

test('scale-isolated history survives conflicts, retries, and legacy snapshots', async () => {
  const files = new Map();
  let revision = 0, conflict = true;
  const http = statusCode => Object.assign(new Error('test storage conflict'), { statusCode });
  const client = name => ({
    async getProperties() {
      if (!files.has(name)) throw http(404);
      return { etag: files.get(name).etag };
    },
    async downloadToBuffer(_start, _end, { conditions }) {
      if (files.get(name)?.etag !== conditions.ifMatch) throw http(412);
      return files.get(name).data;
    },
    async uploadFile(path, { conditions }) {
      if (conflict && name === 'sf100/_server.parquet') {
        conflict = false;
        throw http(412);
      }
      const old = files.get(name);
      if ((conditions.ifNoneMatch && old) || (conditions.ifMatch && old?.etag !== conditions.ifMatch)) throw http(412);
      files.set(name, { data: await readFile(path), etag: String(++revision) });
    },
    async deleteIfExists() { throw new Error('No in-window snapshot should be deleted'); },
  });
  const blobs = {
    getBlockBlobClient: client, getBlobClient: client,
    async *listBlobsFlat({ prefix }) {
      for (const [name, { etag }] of files) {
        if (name.startsWith(prefix)) yield { name, properties: { etag } };
      }
    },
  };
  const read = async (name, section) => (await openDataset(new File([files.get(name).data], name))).read(section);
  const publish = async (scale, sha, attempt = 1, failed = false) => {
    const commit_sha = sha.repeat(40), committed_at = new Date();
    const identity = { commit_sha, run_id: '100', run_attempt: attempt };
    const rows = Object.fromEntries(sections.map(section => [section, []]));
    rows.run.push({ section: 'run', commit_sha, committed_at, scale_factor: scale, ...identity });
    rows.engine_batch.push({ section: 'engine_batch', commit_sha, committed_at, engine: 'duckdb', batch: 1,
      status: failed ? 'failed' : 'succeeded', duration_s: failed ? null : attempt,
      ...(failed ? { error_message: 'batch: Out of memory.' } : {}) });
    await publishSnapshots(blobs, rows, `tpc-di/standard/sf${scale}`, scale, identity);
  };
  await publish(10, 'a');
  const sf10 = Buffer.from(files.get('_server.parquet').data);
  await publish(100, 'b', 1, true);
  assert.deepEqual(files.get('_server.parquet').data, sf10);
  assert.equal((await read('sf100/_server.parquet', 'engine_batch'))[0].error_message, 'batch: Out of memory.');
  await publish(100, 'b', 2);
  await publish(100, 'c');
  assert.equal((await read('sf100/_server.parquet', 'run')).length, 2);
  assert.equal((await read('sf100/_server.parquet', 'engine_batch')).find(row => row.commit_sha === 'b'.repeat(40)).duration_s, 2);
  await assert.rejects(() => publish(100, 'b', 1), /newer run or retry/);
  await publish(10, 'd');
  assert.deepEqual((await read('_server.parquet', 'run')).map(row => row.commit_sha).sort(), ['a'.repeat(40), 'd'.repeat(40)]);
  assert.equal((await read('sf100/_server.parquet', 'run')).length, 2);
});
