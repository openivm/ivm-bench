import { parseEnv } from 'node:util';
import { ContainerClient } from '@azure/storage-blob';

const account = 'ivmbench';
const fields = new Set(['sv', 'sr', 'sp', 'spr', 'st', 'se', 'sig']);

// Only publisher-authored diagnostics are safe to print. SDK errors can include the signed request URI.
export class PublishError extends Error {}

export function failureMessage(error) {
  if (error instanceof PublishError) return error.message;
  if (Number.isInteger(error?.statusCode)) return `Azure HTTP ${error.statusCode}.`;
  return 'Check the benchmark artifacts and Azure storage access.';
}

function utcTime(value) {
  if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d(?::\d\d(?:\.\d{1,7})?)?Z$/.test(value)) return NaN;
  const date = new Date(value);
  return Number.isFinite(+date) && date.toISOString().startsWith(value.slice(0, 16)) ? +date : NaN;
}

export function dashboardStorage(env = process.env, container = 'parquet-ivm-bench') {
  const source = env.BASE64_ENV ? parseEnv(Buffer.from(env.BASE64_ENV, 'base64').toString('utf8')) : env;
  const publicUrl = `https://${account}.blob.core.windows.net/${container}`;
  const sas = source.BENCHMARK_STORAGE_CONTAINER_SAS_URL;
  if (source.BENCHMARK_STORAGE_ACCOUNT_NAME !== account
      || source.BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC !== container
      || !sas?.startsWith(`${publicUrl}?`) || /[\s#]/.test(sas)) {
    throw new PublishError(`Expected BENCHMARK_STORAGE_CONTAINER_SAS_URL and matching settings for ${publicUrl}.`);
  }

  // Inspect a copy; never rebuild the query or decode the signature passed to Azure.
  const params = new URLSearchParams(sas.slice(publicUrl.length));
  if ([...params.keys()].some(key => !fields.has(key) || params.getAll(key).length !== 1)
      || params.get('sr') !== 'c' || params.get('spr') !== 'https' || params.get('sp') !== 'rwdl'
      || !Number.isFinite(utcTime(`${params.get('sv')}T00:00Z`))
      || !/^[A-Za-z0-9+/]{43}=$/.test(params.get('sig'))) {
    throw new PublishError('Expected an HTTPS-only container service SAS with exactly rwdl permissions.');
  }
  const now = Date.now();
  const start = params.has('st') ? utcTime(params.get('st')) : now;
  const expiry = utcTime(params.get('se'));
  const latest = new Date(start);
  latest.setUTCFullYear(latest.getUTCFullYear() + 1);
  if (!(start <= now && now < expiry && expiry <= latest)) {
    throw new PublishError('The container SAS must be valid now and expire within one year.');
  }
  return { account, container, publicUrl, client: () => new ContainerClient(sas) };
}
