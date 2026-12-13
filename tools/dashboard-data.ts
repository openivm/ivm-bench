import { parquetMetadataAsync, parquetReadObjects } from 'hyparquet';
import type { AsyncBuffer, FileMetaData, SchemaElement } from 'hyparquet';
import contract from './dashboard-contract.json' with { type: 'json' };

export type Section = keyof typeof contract.sections;
type Cell = string | number | boolean | bigint | Date | null;
export type Row = Record<string, Cell>;
export type Run = Row & { commit_sha: string; committed_at: number; subject: string; branch: string; workload: string };
export type Batch = Row & { commit_sha: string; committed_at: number; engine: string; batch: number; duration_s: number | null };
const sections = Object.keys(contract.sections) as Section[];
const eager: Section[] = ['run', 'engine_batch'];
const fields = (section: Section) => ({ ...contract.common, ...contract.sections[section] });
const optionalColumns: Partial<Record<Section, Record<string, string>>> = contract.optional;
const executionColumns: Record<string, string> = contract.execution;
const core = ['section', 'commit_sha', 'committed_at', 'engine', 'batch'];

export function epoch(value: unknown): number {
  const n = value instanceof Date ? value.getTime() : typeof value === 'number' || typeof value === 'bigint' ? Number(value) : NaN;
  return Number.isSafeInteger(n) && Math.abs(n) <= 8.64e15 ? n : NaN;
}

function matches(field: SchemaElement | undefined, type: string) {
  if (!field) return false;
  const logical = field.logical_type;
  if (type === 'STRING') return field.type === 'BYTE_ARRAY' && (logical?.type === 'STRING' || (!logical && field.converted_type === 'UTF8'));
  if (type === 'TIMESTAMP_MILLIS') return field.type === 'INT64' && (logical?.type === 'TIMESTAMP'
    ? logical.isAdjustedToUTC && logical.unit === 'MILLIS' : !logical && field.converted_type === 'TIMESTAMP_MILLIS');
  return field.type === type && (!logical || (logical.type === 'INTEGER' && logical.isSigned && `INT${logical.bitWidth}` === type))
    && (!field.converted_type || field.converted_type === `INT_${type.slice(3)}`);
}

export function validate(metadata: FileMetaData) {
  const kv = new Map(metadata.key_value_metadata?.map(({ key, value }) => [key, value]));
  const version = kv.get('ivmbench.schema_version');
  function mismatch(message: string): never { throw new Error(`Schema mismatch: ${message}`); }
  if (!version || !/^1(?:\.\d+)?$/.test(version)) mismatch(`expected Parquet contract v1; got ${version ?? 'no version'}.`);
  const dataset = kv.get('dataset');
  if (dataset !== 'synthetic' && dataset !== 'ci') mismatch('dataset must be synthetic or ci.');
  const generatedAt = Date.parse(kv.get('generated_at') ?? '');
  const retention = Number(kv.get('retention_days'));
  const workload = kv.get('workload');
  if (!Number.isFinite(generatedAt) || !Number.isSafeInteger(retention) || retention < 1 || !workload) mismatch('missing or invalid provenance.');
  let declared: unknown;
  try { declared = JSON.parse(kv.get('section_rows') ?? 'null'); } catch { mismatch('invalid section_rows metadata.'); }
  if (!declared || typeof declared !== 'object' || Array.isArray(declared)) mismatch('missing section_rows metadata.');
  const counts = new Map<string, number>();
  for (const [section, count] of Object.entries(declared as Record<string, unknown>)) {
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count < 0) throw new Error(`Schema mismatch: invalid count for ${section}.`);
    counts.set(section, count);
  }
  if (BigInt([...counts.values()].reduce((sum, n) => sum + n, 0)) !== metadata.num_rows) mismatch('section row counts do not match the footer total.');
  const schema = new Map(metadata.schema.slice(1).map(field => [field.name, field]));
  if (metadata.schema[0].num_children !== schema.size || metadata.schema.length !== schema.size + 1) mismatch('expected a flat table with unique column names.');
  const kind = kv.get('ivmbench.kind');
  const comparisonId = kv.get('ivmbench.comparison_id');
  if (kind === 'paired-comparison') {
    const invalid = Object.entries({ ...executionColumns, comparison_id: 'STRING', execution_order: 'INT32' })
      .find(([name, type]) => !matches(schema.get(name), type));
    if (invalid) mismatch(`paired comparisons require ${invalid[0]} as ${invalid[1]}.`);
    if (!comparisonId) mismatch('paired comparisons require comparison_id metadata.');
  }
  const panels = new Set<Section>();
  const unavailable = new Map<Section, string>();
  for (const section of sections) {
    const required = eager.includes(section);
    if (!required && !counts.get(section)) continue;
    const invalid = Object.entries(fields(section)).find(([name, type]) => !matches(schema.get(name), type));
    if (invalid && required) mismatch(`${section}.${invalid[0]} must be ${invalid[1]}.`);
    if (invalid) unavailable.set(section, `${invalid[0]} must be ${invalid[1]}`);
    else if (counts.get(section)) panels.add(section);
  }
  return { version, dataset, generatedAt, retention, workload, kind, comparisonId, counts, panels, unavailable };
}

export function planGroups(metadata: FileMetaData, section: Section, filter: { since?: number; at?: number; sha?: string } = {}) {
  let offset = 0;
  return metadata.row_groups.flatMap(group => {
    const start = offset;
    offset += Number(group.num_rows);
    function bounds(key: string) {
      const stat = group.columns.find(c => c.meta_data?.path_in_schema[0] === key)?.meta_data?.statistics;
      return [stat?.min_value, stat?.max_value];
    }
    const [a, b] = bounds('section');
    const [first, last] = bounds('committed_at').map(epoch);
    const [minSha, maxSha] = bounds('commit_sha');
    if ((typeof a === 'string' && section < a) || (typeof b === 'string' && section > b)) return [];
    if (filter.since !== undefined && last < filter.since) return [];
    if (filter.at !== undefined && (filter.at < first || filter.at > last)) return [];
    if (filter.sha && ((typeof minSha === 'string' && filter.sha < minSha) || (typeof maxSha === 'string' && filter.sha > maxSha))) return [];
    return [{ start, end: offset }];
  });
}

export async function openDataset(source: File) {
  const file: AsyncBuffer = { byteLength: source.size, slice: (start, end) => source.slice(start, end).arrayBuffer() };
  const metadata = await parquetMetadataAsync(file, { initialFetchSize: 64 * 1024 });
  const report = validate(metadata);
  const cached = new Map<string, Promise<Row[]>>();
  async function read(section: Section, filter: { since?: number; at?: number; sha?: string } = {}, selected?: string[]) {
    if (!report.panels.has(section)) return [];
    const present = (declared: Record<string, string>) => Object.entries(declared).filter(([name, type]) =>
      matches(metadata.schema.find(field => field.name === name), type)).map(([name]) => name);
    const execution = present(executionColumns);
    const columns = selected ? [...new Set([...core, ...execution, ...selected])]
      : [...Object.keys(fields(section)), ...execution, ...present(optionalColumns[section] ?? {})];
    const results: Row[] = [];
    const groups = planGroups(metadata, section, filter);
    for (let i = 0; i < groups.length; i += 4) {
      const blocks = await Promise.all(groups.slice(i, i + 4).map(({ start, end }) => {
        const key = `${start}:${columns.join(',')}`;
        let pending = cached.get(key);
        if (!pending) {
          pending = parquetReadObjects({ file, metadata, columns, rowStart: start, rowEnd: end });
          cached.set(key, pending);
          void pending.catch(() => cached.delete(key));
        }
        return pending;
      }));
      for (const row of blocks.flat()) {
        if (row.section !== section || (filter.sha && row.commit_sha !== filter.sha)) continue;
        const at = epoch(row.committed_at);
        if (!Number.isFinite(at) || typeof row.commit_sha !== 'string' || !/^[0-9a-f]{40,64}$/.test(row.commit_sha)) {
          throw new Error(`Schema mismatch: invalid commit identity in ${section}.`);
        }
        if ((filter.since !== undefined && at < filter.since) || (filter.at !== undefined && at !== filter.at)) continue;
        if (section === 'engine_batch' && (typeof row.engine !== 'string' || typeof row.batch !== 'number' || !Number.isInteger(row.batch) || row.batch < 1)) {
          throw new Error('Schema mismatch: batch rows require an engine and a positive batch number.');
        }
        results.push({ ...row, committed_at: at });
      }
    }
    return results;
  }
  return { read, report };
}
