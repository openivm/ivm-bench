import { createHash } from 'node:crypto';
import { readFile, stat } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { setTimeout } from 'node:timers/promises';
import { openDataset } from './dashboard-data.ts';
import { batchSets } from './dashboard-metadata.mjs';
import { pairedRetentionDays } from './dashboard-parquet.mjs';

export const producer = 'openivm_spark_sf100';
export const pairedContainer = 'parquet-openivm-spark';
const decimal = /^[1-9]\d{0,19}$/;
const attemptPattern = /^[1-9]\d{0,3}$/;
const limits = { parquet: 256 << 20, image: 20 << 20, manifest: 1 << 20 };
const contentTypes = { parquet: 'application/vnd.apache.parquet', image: 'image/png', manifest: 'application/json' };
const day = 86_400_000;
const sf100 = { scale_factor: 100, workload: 'tpc-di/standard/sf100' };

// Returns the canonical kind of a publishable blob name, or null. Cleanup and upload share this allowlist.
export function canonicalName(name) {
  let match = /^([0-9a-f]{40})\.(parquet|manifest\.json)$/.exec(name);
  if (match) return { kind: match[2] === 'parquet' ? 'parquet' : 'manifest', sha: match[1] };
  match = /^([0-9a-f]{40})\.([1-9]\d{0,19})\.([1-9]\d{0,3})\.(main|pr|comparison)\.png$/.exec(name)
    ?? /^images\/([0-9a-f]{40})\/([1-9]\d{0,19})-([1-9]\d{0,3})\/(main|pr|comparison)\.png$/.exec(name);
  return match ? { kind: 'image', sha: match[1], run_id: match[2], run_attempt: match[3], role: match[4] } : null;
}

function dotenv(text) {
  const values = {};
  for (const line of text.split(/\r?\n/)) {
    const match = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$/.exec(line);
    if (match) values[match[1]] = match[2].trim().replace(/^(["'])(.*)\1$/, '$2');
  }
  return values;
}

export function storageSettings(env = process.env) {
  const source = env.BASE64_ENV ? dotenv(Buffer.from(env.BASE64_ENV, 'base64').toString('utf8')) : env;
  const account = source.BENCHMARK_STORAGE_ACCOUNT_NAME;
  const key = source.BENCHMARK_STORAGE_ACCOUNT_KEY;
  const container = source.BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC;
  if (!/^[a-z0-9]{3,24}$/.test(account ?? '') || !key || /\s/.test(key) || container !== pairedContainer) {
    throw new Error(`Missing or invalid paired benchmark storage settings (container must be ${pairedContainer}).`);
  }
  const run_id = env.PAIRED_RUN_ID, run_attempt = env.PAIRED_RUN_ATTEMPT;
  if (!decimal.test(run_id ?? '') || !attemptPattern.test(run_attempt ?? '')) throw new Error('PAIRED_RUN_ID and PAIRED_RUN_ATTEMPT must be decimal.');
  return { account, key, container, run_id, run_attempt };
}

const retryable = error => [404, 409, 412].includes(error.statusCode);
const missing = error => {
  if (error.statusCode !== 404) throw error;
  return undefined;
};

// Opens a paired snapshot and checks it belongs to this run and head commit.
async function readPaired(data, name, sha, run) {
  const source = await openDataset(new File([data], name));
  const runs = await source.read('run');
  if (source.report.kind !== 'paired-comparison' || source.report.comparisonId !== `${run.run_id}.${run.run_attempt}`
      || runs.length !== 2 || runs[1].commit_sha !== sha || source.report.dataset !== 'ci') {
    throw new Error('Parquet is not the paired snapshot of this run and head commit.');
  }
  // Smaller qualification runs share the dataset and the SHA-keyed name, so they must not replace an SF100 measurement.
  if (runs.some(row => Number(row.scale_factor) !== sf100.scale_factor || row.workload !== sf100.workload)) {
    throw new Error(`Only the ${sf100.workload} workload may be published.`);
  }
  return { runs, batches: await source.read('engine_batch') };
}

// The manifest is published as trusted metadata, so it must describe the Parquet that sits beside it.
async function validateManifest(manifest, file, canonical, run) {
  const parquet = `${canonical.sha}.parquet`;
  const path = join(dirname(file), parquet);
  const { size } = await stat(path).catch(() => {
    throw new Error(`${parquet} is not beside the manifest.`);
  });
  if (!size || size > limits.parquet) throw new Error('Parquet size is outside the allowed range.');
  const data = await readFile(path);
  if (manifest.parquet_sha256 !== `sha256:${createHash('sha256').update(data).digest('hex')}` || manifest.parquet_bytes !== data.length) {
    throw new Error('Manifest hash or size does not match the Parquet.');
  }
  const { runs, batches } = await readPaired(data, parquet, canonical.sha, run);
  // The Parquet's own record of the executed batches decides which rows the manifest must cover.
  const requested = runs.map(row => JSON.parse(row.engine_config_json ?? '{}').batches ?? [1, 2, 3]);
  if (requested.some(list => list.join() !== requested[0].join()) || !batchSets.some(set => set.join() === requested[0].join())
      || !Array.isArray(manifest.batches) || manifest.batches.join() !== requested[0].join()
      || batches.length !== runs.length * requested[0].length || batches.some(item => !requested[0].includes(item.batch))) {
    throw new Error('Manifest batches do not match the Parquet.');
  }
  const expected = runs.map(row => {
    const batch_s = requested[0].map(batch => batches.find(item => item.execution_id === row.execution_id && item.batch === batch)?.duration_s);
    return { role: row.comparison_role, execution_id: row.execution_id, commit_sha: row.commit_sha, batch_s };
  });
  const same = (a, b) => a.length === b.length && a.every((value, index) => Number.isFinite(value) && Math.abs(value - b[index]) < 1e-9);
  const matches = Array.isArray(manifest.executions) && manifest.executions.length === expected.length
    && expected.every((want, index) => {
      const got = manifest.executions[index];
      return got?.role === want.role && got.execution_id === want.execution_id && got.commit_sha === want.commit_sha
        && Array.isArray(got.batch_s) && same(want.batch_s, got.batch_s)
        && same([want.batch_s.reduce((sum, value) => sum + value, 0)], [got.e2e_s]);
    });
  if (!matches) throw new Error('Manifest executions do not match the Parquet.');
  // Provenance the manifest advertises must be the identity both measured runs carry.
  const identity = ['input_id', 'config_id', 'validation_mode', 'validation_status', 'benchmark_commit_sha'];
  if (identity.some(key => !manifest[key] || runs.some(row => row[key] !== manifest[key]))) {
    throw new Error('Manifest identity does not match the Parquet.');
  }
}

async function validateContent(file, name, canonical, run) {
  const { size } = await stat(file);
  if (!size || size > limits[canonical.kind]) throw new Error('File size is outside the allowed range.');
  const data = await readFile(file);
  if (canonical.kind === 'image') {
    if (canonical.run_id !== run.run_id || canonical.run_attempt !== run.run_attempt) throw new Error('Image name does not match the run and attempt.');
    if (!data.subarray(0, 8).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]))) throw new Error('File is not a PNG.');
  } else if (canonical.kind === 'manifest') {
    const manifest = JSON.parse(data.toString('utf8'));
    if (manifest.schema !== 'ivmbench.paired-manifest/1' || manifest.comparison_id !== `${run.run_id}.${run.run_attempt}`
        || manifest.parquet !== `${canonical.sha}.parquet`) throw new Error('Manifest does not match this run.');
    await validateManifest(manifest, file, canonical, run);
  } else {
    await readPaired(data, name, canonical.sha, run);
  }
}

// Overwrites only blobs this producer owns, and never replaces a newer run or retry.
export async function uploadPaired(blobs, file, name, run) {
  const canonical = canonicalName(name);
  if (!canonical) throw new Error('Blob name is not a canonical paired benchmark name.');
  await validateContent(file, name, canonical, run);
  const blob = blobs.getBlockBlobClient(name);
  const metadata = { producer, run_id: run.run_id, run_attempt: run.run_attempt };
  const options = { blobHTTPHeaders: { blobContentType: contentTypes[canonical.kind], blobCacheControl: 'no-cache' }, metadata };
  for (let attempt = 0; attempt < 4; attempt++) {
    const current = await blob.getProperties().catch(missing);
    if (current) {
      const owner = current.metadata ?? {};
      if (owner.producer !== producer || !decimal.test(owner.run_id ?? '') || !attemptPattern.test(owner.run_attempt ?? '')) {
        return { status: 'foreign' };
      }
      const existing = BigInt(owner.run_id), requested = BigInt(run.run_id);
      if (existing > requested || (existing === requested && Number(owner.run_attempt) > Number(run.run_attempt))) {
        return { status: 'stale' };
      }
    }
    try {
      const result = await blob.uploadFile(file, { ...options, conditions: current ? { ifMatch: current.etag } : { ifNoneMatch: '*' } });
      return { status: 'uploaded', blob: name, etag: result?.etag ?? null };
    } catch (error) {
      if (!retryable(error) || attempt === 3) throw error;
      await setTimeout(250 * 2 ** attempt);
    }
  }
}

export async function cleanupPaired(blobs, { days = 30, dryRun = false, now = Date.now() } = {}) {
  if (!Number.isInteger(days) || days < 1) throw new Error('--days must be a positive integer.');
  const cutoff = now - days * day;
  const removed = [];
  for await (const item of blobs.listBlobsFlat({ includeMetadata: true })) {
    if (item.metadata?.producer !== producer || !canonicalName(item.name)) continue;
    if (!(+item.properties.lastModified < cutoff)) continue;
    if (!dryRun) {
      const deleted = await blobs.getBlobClient(item.name).deleteIfExists({ conditions: { ifMatch: item.properties.etag } })
        .then(result => result.succeeded === true, error => {
          if (error.statusCode !== 412) throw error;
          return false;
        });
      if (!deleted) continue;
    }
    removed.push(item.name);
  }
  return { status: dryRun ? 'dry-run' : 'cleaned', days, count: removed.length, blobs: removed };
}

// Accepts only `--dry-run` and `--days N`; any other argument must stop the run before a blob is deleted.
export function parseCleanupArgs(args) {
  const options = { days: pairedRetentionDays, dryRun: false };
  for (let index = 0; index < args.length; index++) {
    if (args[index] === '--dry-run' && !options.dryRun) options.dryRun = true;
    else if (args[index] === '--days' && /^[1-9]\d{0,3}$/.test(args[index + 1] ?? '') && !options.daysSet) {
      options.days = Number(args[++index]);
      options.daysSet = true;
    } else throw new Error(`Unsupported paired-cleanup argument: ${String(args[index]).slice(0, 40)}`);
  }
  return { days: options.days, dryRun: options.dryRun };
}

async function containerClient() {
  const { BlobServiceClient, StorageSharedKeyCredential } = await import('@azure/storage-blob');
  const settings = storageSettings();
  const service = new BlobServiceClient(`https://${settings.account}.blob.core.windows.net`,
    new StorageSharedKeyCredential(settings.account, settings.key));
  return { settings, blobs: service.getContainerClient(settings.container) };
}

// Exit codes: 0 uploaded/cleaned, 3 a newer run or retry owns the blob, 4 the blob is not owned by this producer, 1 any other failure.
export async function pairedCli(args) {
  try {
    const [mode, ...rest] = args;
    const { settings, blobs } = await containerClient();
    if (mode === 'paired') {
      const [file, name] = rest;
      if (!file || !name || rest.length !== 2) throw new Error('Usage: dashboard-publish.mjs paired <local-file> <blob-name>');
      const result = await uploadPaired(blobs, file, name, settings);
      if (result.status === 'uploaded') {
        console.log(JSON.stringify({ status: 'uploaded', url: `https://${settings.account}.blob.core.windows.net/${settings.container}/${name}`,
          etag: result.etag, blob: name }));
        return 0;
      }
      console.log(JSON.stringify({ status: result.status }));
      return result.status === 'stale' ? 3 : 4;
    }
    if (mode === 'paired-cleanup') {
      console.log(JSON.stringify(await cleanupPaired(blobs, parseCleanupArgs(rest))));
      return 0;
    }
    throw new Error('Usage: dashboard-publish.mjs paired <file> <blob> | paired-cleanup [--days N] [--dry-run]');
  } catch (error) {
    console.error(error.statusCode ? `Paired publish failed: Azure HTTP ${error.statusCode}.` : `Paired publish failed: ${error.message}`);
    return 1;
  }
}
