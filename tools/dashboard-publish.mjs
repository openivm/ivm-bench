import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setTimeout } from 'node:timers/promises';
import { openDataset } from './dashboard-data.ts';
import { BlobServiceClient, StorageSharedKeyCredential } from '@azure/storage-blob';
import { convert } from './dashboard-convert.mjs';
import { retentionDays, sections, writeDashboard } from './dashboard-parquet.mjs';

const account = process.env.BENCHMARK_STORAGE_ACCOUNT_NAME;
const key = process.env.BENCHMARK_STORAGE_ACCOUNT_KEY;
const container = process.env.BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC;
const exactName = /^[a-f0-9]{40}\.parquet$/;
const days = 86_400_000;

async function publish(root, identityPath) {
  if (!account || !/^[a-z0-9]{3,24}$/.test(account) || !key || container !== 'parquet') {
    throw new Error('Missing or invalid benchmark storage settings.');
  }
  const identity = JSON.parse(await readFile(identityPath, 'utf8'));
  const { rows, workload, scale } = convert(root, identity);
  const service = new BlobServiceClient(`https://${account}.blob.core.windows.net`, new StorageSharedKeyCredential(account, key));
  await publishSnapshots(service.getContainerClient(container), rows, workload, scale, identity);
}

export function scalePrefix(scale) {
  if (scale === 10) return '';
  if (scale === 100) return 'sf100/';
  throw new Error('Dashboard publication supports only SF10 and SF100.');
}

export async function publishSnapshots(blobs, rows, workload, scale, identity) {
  const prefix = scalePrefix(scale);
  const generatedAt = new Date().toISOString();
  const cutoff = Date.parse(generatedAt) - retentionDays * days;
  if (+rows.run[0].committed_at < cutoff) throw new Error('Commit is outside the retention window.');
  const server = blobs.getBlockBlobClient(`${prefix}_server.parquet`);
  const blobOptions = { blobHTTPHeaders: { blobContentType: 'application/vnd.apache.parquet', blobCacheControl: 'no-cache' } };
  const temp = await mkdtemp(join(tmpdir(), 'ivm-dashboard-'));
  try {
    const snapshot = join(temp, 'commit.parquet');
    const merged = join(temp, 'server.parquet');
    writeDashboard(snapshot, [rows], { dataset: 'ci', workload, generatedAt });
    const commit = blobs.getBlockBlobClient(`${prefix}${identity.commit_sha}.parquet`);
    for (let attempt = 0; attempt < 4; attempt++) {
      const current = await commit.getProperties().catch(error => {
        if (error.statusCode !== 404) throw error;
        return undefined;
      });
      try {
        if (current) {
          const data = await commit.downloadToBuffer(0, undefined, { conditions: { ifMatch: current.etag } });
          const source = await openDataset(new File([data], 'current.parquet'));
          const [prior] = await source.read('run');
          if (BigInt(prior.run_id ?? 0) > BigInt(identity.run_id)
              || (prior.run_id === identity.run_id && Number(prior.run_attempt) > identity.run_attempt)) {
            throw new Error('A newer run or retry already published this commit.');
          }
        }
        await commit.uploadFile(snapshot, { ...blobOptions,
          conditions: current ? { ifMatch: current.etag } : { ifNoneMatch: '*' } });
        break;
      } catch (error) {
        if (![404, 412].includes(error.statusCode) || attempt === 3) throw error;
        await setTimeout(250 * 2 ** attempt);
      }
    }
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        const current = await server.getProperties().catch(error => {
          if (error.statusCode !== 404) throw error;
          return undefined;
        });
        const kept = [], expired = [];
        for await (const item of blobs.listBlobsFlat({ prefix })) {
          const name = item.name.slice(prefix.length);
          if (!exactName.test(name)) continue;
          const blob = blobs.getBlobClient(item.name);
          const data = await blob.downloadToBuffer(0, undefined, { conditions: { ifMatch: item.properties.etag } });
          const source = await openDataset(new File([data], item.name));
          const runs = await source.read('run');
          if (source.report.dataset !== 'ci' || runs.length !== 1 || runs[0].commit_sha !== name.slice(0, 40)
              || runs[0].scale_factor !== scale) {
            throw new Error(`Invalid snapshot ${item.name}.`);
          }
          if (runs[0].committed_at < cutoff) expired.push({ blob, etag: item.properties.etag });
          else kept.push(Object.fromEntries(await Promise.all(sections.map(async section =>
            [section, section === 'run' ? runs : await source.read(section)]))));
        }
        if (!kept.some(snapshot => snapshot.run[0].commit_sha === identity.commit_sha)) throw new Error('New snapshot was not listed.');
        writeDashboard(merged, kept, { dataset: 'ci', workload, generatedAt });
        await server.uploadFile(merged, {
          ...blobOptions,
          conditions: current ? { ifMatch: current.etag } : { ifNoneMatch: '*' },
        });
        for (const { blob, etag } of expired) {
          await blob.deleteIfExists({ conditions: { ifMatch: etag } }).catch(error => {
            if (error.statusCode !== 412) throw error;
          });
        }
        console.log(`Published SF${scale} ${identity.commit_sha}. ${prefix}_server.parquet contains ${kept.length} snapshots.`);
        return;
      } catch (error) {
        if (![404, 412].includes(error.statusCode) || attempt === 3) throw error;
        await setTimeout(250 * 2 ** attempt);
      }
    }
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = process.argv.slice(2);
  if (['paired', 'paired-cleanup'].includes(args[0])) {
    process.exitCode = await (await import('./dashboard-paired-publish.mjs')).pairedCli(args);
  } else {
    try {
      const [root, identityPath] = args;
      if (!root || !identityPath) throw new Error('Usage: dashboard-publish.mjs <artifact root> <identity JSON>');
      await publish(root, identityPath);
    } catch (error) {
      console.error(error.statusCode ? `Dashboard publish failed: Azure HTTP ${error.statusCode}.`
        : `Dashboard publish failed: ${error.message}`);
      process.exitCode = 1;
    }
  }
}
