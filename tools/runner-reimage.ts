// Reimages the GitHub self-hosted runners of one Azure VM scale set, one instance at a
// time and outside Terraform. Prints a verified plan by default; --execute runs it.
import { execFile } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';

const ARM = 'https://management.azure.com';
const GITHUB = 'https://api.github.com';
const COMPUTE_API = '2024-07-01';
// The REST API version that reports a runner's software version.
const RUNNER_VERSION_API = '2026-03-10';
const QUARANTINE_LABEL = 'runner-reimage-quarantine';
const RUN_COMMAND_PREFIX = 'runner-reimage-';
const TOOLS_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(TOOLS_DIR, '..');

const USAGE = `Usage: npm run runner:reimage -- --vmss <name> [options]

Reimages each instance of a scale set of GitHub self-hosted runners in turn: drain,
stop the runner on the instance, reimage, wait for first boot and stop any runner it
started, Docker smoke, install the current runner release, re-register with a registration
token minted only then, Docker smoke again, restore labels. Without --execute it only
prints the verified plan. Run one rollout per scale set at a time.

  --vmss <name>                VM scale set name (required)
  --subscription <id>          Default: AZURE_SUBSCRIPTION_ID, TF_SUBSCRIPTION_ID in .env, az default
  --resource-group <name>      Default: located by scale set name
  --repo <owner/name|url>      Default: GH_REPO (environment or .env), then this checkout's origin
  --instance-ids <0,2>         Only these instances (default: all)
  --labels <a,b>               Custom labels for runners that are unregistered or left quarantined
  --allow-unregistered         Also recover instances with no runner in the repository (needs --labels)
  --drain-timeout-minutes <n>  How long to wait for a busy runner (default 1440)
  --evidence <file>            JSONL evidence (default .logs/runner-reimage/<vmss>-<time>.jsonl)
  --execute                    Perform the rollout
`;

type Label = { name: string; type: string };
export type Runner = { id: number; name: string; os: string; status: string; busy: boolean; labels: Label[]; version?: string };
type RunnerRelease = { version: string; url: string; sha256: string };
export type Job = { id: number; run_id: number; name: string; status: string; runner_id: number | null; runner_name: string | null; started_at: string | null; html_url: string };
type Instance = { instanceId: string; computerName: string; provisioningState: string; latestModelApplied: boolean };
export type Target = { instance: Instance; runner?: Runner; restoreLabels: string[]; job?: Job };
export type VmReport = { fields: Record<string, string>; runner?: { agentId: number; agentName: string; gitHubUrl: string } };
type Options = {
  vmss: string; subscription?: string; resourceGroup?: string; repo?: string; instanceIds?: string[]; labels?: string[];
  allowUnregistered: boolean; drainTimeoutMinutes: number; evidence?: string; execute: boolean;
};
type Context = {
  subscription: string; vmssId: string; location: string; capacity: number; fingerprint: string; healthProbe: boolean;
  repo: string; repoUrl: string; release: RunnerRelease;
};
type Reply = { status: number; headers: Headers; body: any };
type Param = { name: string; value: string };
type ScriptResult = { name: string; deleted: boolean; state: string; exitCode: number; output: string; error: string };

class UsageError extends Error {}

const log = (message: string) => console.log(`[${new Date().toISOString().slice(11, 19)}Z] ${message}`);
const stop = new AbortController();
// An interrupt cuts waits short, except while Azure still runs an accepted run command or
// reimage, and once a failed recovery is restoring labels.
let restoring = false;
let shielded = 0;
const sleep = (seconds: number) => delay(seconds * 1000, undefined, restoring || shielded ? {} : { signal: stop.signal });
async function shield<T>(work: () => Promise<T>): Promise<T> {
  shielded++;
  try {
    return await work();
  } finally {
    shielded--;
  }
}
// Runs before every change, so nothing new starts after an interrupt.
function checkpoint() {
  if (stop.signal.aborted && !restoring) throw new Error('stopped by the operator');
}
const customLabels = (runner: Runner) => runner.labels.filter((label) => label.type === 'custom').map((label) => label.name);
const sameUrl = (a = '', b = '') => a.replace(/\/+$/, '').toLowerCase() === b.replace(/\/+$/, '').toLowerCase();
const list = (value?: string) => value?.split(',').map((item) => item.trim()).filter(Boolean);

let operationId = '';
let evidenceFile = '';
// Cleanup for run commands this rollout could not delete; a later plan refuses while they exist.
const leftovers: string[] = [];
// Instances with a run command whose outcome is unknown; nothing else is run on them.
const unsettledInstances = new Set<string>();
function evidence(event: string, data: Record<string, unknown> = {}) {
  if (evidenceFile) appendFileSync(evidenceFile, `${JSON.stringify({ at: new Date().toISOString(), operation: operationId, event, ...data })}\n`);
}

const execFileAsync = promisify(execFile);
async function cli(command: string, args: string[]): Promise<string> {
  const { stdout } = await execFileAsync(command, args, { shell: process.platform === 'win32', windowsHide: true, maxBuffer: 1 << 24 });
  return stdout.trim();
}

// Credentials stay in this process: the az and gh sessions of the operator, never argv or logs.
let armSubscription = '';
let armToken: { value: string; expiresAt: number } | undefined;
async function armAuth(): Promise<string> {
  if (!armToken || armToken.expiresAt - Date.now() < 5 * 60_000) {
    const token = JSON.parse(await cli('az', ['account', 'get-access-token', '--resource', `${ARM}/`, '--subscription', armSubscription, '--output', 'json']));
    armToken = { value: token.accessToken, expiresAt: token.expires_on ? Number(token.expires_on) * 1000 : Date.parse(token.expiresOn) };
  }
  return armToken.value;
}
let githubToken: string | undefined;
async function githubAuth(): Promise<string> {
  githubToken ??= process.env.GH_TOKEN || process.env.GITHUB_TOKEN || (await cli('gh', ['auth', 'token']));
  return githubToken;
}

// Retries throttling always, but transport and server errors only for idempotent calls,
// so a reimage or run command is never sent twice.
async function send(url: string, init: RequestInit, idempotent: boolean): Promise<Response> {
  for (let attempt = 1; ; attempt++) {
    const res = await fetch(url, { ...init, signal: AbortSignal.timeout(120_000) }).catch((err) => {
      if (!idempotent || attempt >= 5) throw err;
      return undefined;
    });
    if (res && (attempt >= 5 || !(res.status === 429 || (idempotent && res.status >= 500)))) return res;
    await sleep(Number(res?.headers.get('retry-after')) || 2 ** attempt * 2);
  }
}

async function parse(res: Response, what: string): Promise<Reply> {
  const text = await res.text();
  let body: any;
  try {
    body = text ? JSON.parse(text) : undefined;
  } catch {
    body = undefined;
  }
  if (!res.ok) throw new Error(`${what} failed with ${res.status}: ${body?.error?.message ?? body?.message ?? text.slice(0, 300)}`);
  return { status: res.status, headers: res.headers, body };
}

async function arm(method: string, path: string, body?: unknown): Promise<Reply> {
  const url = path.startsWith('https://') ? path : `${ARM}${path}`;
  const init = { method, headers: { authorization: `Bearer ${await armAuth()}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) };
  return parse(await send(url, init, method === 'GET' || method === 'DELETE'), `Azure ${method} ${url.replace(/\?.*/, '')}`);
}

async function armList(path: string): Promise<any[]> {
  const items: any[] = [];
  for (let next: string | undefined = path; next; ) {
    const { body } = await arm('GET', next);
    items.push(...(body.value ?? []));
    next = body.nextLink;
  }
  return items;
}

async function armOperation(reply: Reply, what: string, timeoutMinutes: number): Promise<string | undefined> {
  const url = reply.headers.get('azure-asyncoperation') ?? reply.headers.get('location');
  if (!url) return undefined;
  const id = new URL(url).pathname.split('/').pop();
  const deadline = Date.now() + timeoutMinutes * 60_000;
  for (;;) {
    const { status, body } = await arm('GET', url);
    const state = body?.status ?? (status === 202 ? 'InProgress' : 'Succeeded');
    if (state === 'Succeeded') return id;
    if (state === 'Failed' || state === 'Canceled') throw new Error(`${what} ${state}: ${body?.error?.message ?? 'no detail'} (operation ${id})`);
    if (Date.now() > deadline) throw new Error(`${what} still ${state} after ${timeoutMinutes} min (operation ${id})`);
    await sleep(15);
  }
}

async function github(method: string, path: string, body?: unknown, apiVersion = '2022-11-28'): Promise<Reply> {
  const url = path.startsWith('https://') ? path : `${GITHUB}${path}`;
  const headers = { authorization: `Bearer ${await githubAuth()}`, accept: 'application/vnd.github+json', 'x-github-api-version': apiVersion };
  const init = { method, headers, body: body === undefined ? undefined : JSON.stringify(body) };
  return parse(await send(url, init, method !== 'POST'), `GitHub ${method} ${url.replace(GITHUB, '').replace(/\?.*/, '')}`);
}

async function githubList<T>(path: string, key: string, apiVersion?: string): Promise<T[]> {
  const items: T[] = [];
  for (let next: string | undefined = path; next; ) {
    const { headers, body } = await github('GET', next, undefined, apiVersion);
    items.push(...body[key]);
    next = headers.get('link')?.match(/<([^>]+)>;\s*rel="next"/)?.[1];
  }
  return items;
}

export function parseRepo(value: string): string {
  const match = value.trim().replace(/\.git$/, '').replace(/\/+$/, '').match(/^(?:https:\/\/github\.com\/|git@github\.com:)?([\w.-]+)\/([\w.-]+)$/);
  if (!match) throw new UsageError(`cannot parse repository "${value}"`);
  return `${match[1]}/${match[2]}`;
}

// Same .env as src/.scripts/deploy-gh-runner.sh, but only the two keys this needs.
function dotEnv(): Record<string, string> {
  const file = join(REPO_ROOT, '.env');
  const values: Record<string, string> = {};
  if (!existsSync(file)) return values;
  for (const line of readFileSync(file, 'utf8').split(/\r?\n/)) {
    const match = line.match(/^\s*(?:export\s+)?(GH_REPO|TF_SUBSCRIPTION_ID)\s*=\s*(.*?)\s*$/);
    if (match) values[match[1]] = match[2].replace(/^(['"])(.*)\1$/, '$2');
  }
  return values;
}

function stable(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(stable);
  if (value && typeof value === 'object') return Object.fromEntries(Object.keys(value).sort().map((key) => [key, stable((value as any)[key])]));
  return value;
}

// The scale set settings a per-instance reimage must never change.
function vmssFingerprint(vmss: any): string {
  const properties = vmss.properties ?? {};
  const profile = properties.virtualMachineProfile ?? {};
  const kept = {
    sku: vmss.sku, zones: vmss.zones, tags: vmss.tags,
    identity: vmss.identity && { type: vmss.identity.type, userAssigned: Object.keys(vmss.identity.userAssignedIdentities ?? {}).sort() },
    orchestrationMode: properties.orchestrationMode, upgradePolicy: properties.upgradePolicy,
    network: profile.networkProfile, image: profile.storageProfile?.imageReference, osDisk: profile.storageProfile?.osDisk,
    extensions: (profile.extensionProfile?.extensions ?? []).map((extension: any) => extension.name).sort(),
  };
  return createHash('sha256').update(JSON.stringify(stable(kept))).digest('hex').slice(0, 16);
}

export function orderTargets(targets: Target[]): Target[] {
  const busy = (target: Target) => (target.runner?.busy || target.job ? 1 : 0);
  return [...targets].sort((a, b) =>
    busy(a) - busy(b) ||
    (a.job?.started_at ?? '').localeCompare(b.job?.started_at ?? '') ||
    Number(a.instance.instanceId) - Number(b.instance.instanceId));
}

export function parseVmReport(output: string): VmReport {
  const report: VmReport = { fields: {} };
  for (const line of output.split('\n')) {
    if (!line.startsWith('REPORT ')) continue;
    const body = line.slice('REPORT '.length).trim();
    if (body.startsWith('runner_json=')) {
      try {
        report.runner = JSON.parse(body.slice('runner_json='.length));
      } catch {
        report.runner = undefined;
      }
      continue;
    }
    for (const [, key, value] of body.matchAll(/(\w+)=(\S*)/g)) report.fields[key] = value;
  }
  return report;
}

export type Phase = 'prepare' | 'register';
export function reportProblems(report: VmReport, phase: Phase, expected: { computerName: string; repoUrl: string; runnerVersion: string }): string[] {
  const problems: string[] = [];
  const codes = phase === 'prepare' ? ['pre_smoke_rc', 'post_smoke_host_rc', 'post_smoke_default_rc'] : ['bootstrap_rc'];
  for (const key of codes) {
    if (report.fields[key] !== '0') problems.push(`${key}=${report.fields[key] ?? 'missing'}`);
  }
  if (phase === 'prepare') {
    if (report.fields.runner_version !== expected.runnerVersion) problems.push(`runner_version=${report.fields.runner_version ?? 'missing'}, expected ${expected.runnerVersion}`);
    return problems;
  }
  if (report.fields.token_scrubbed !== 'yes') problems.push(`token_scrubbed=${report.fields.token_scrubbed ?? 'missing'}`);
  if (report.fields.runner_service !== 'active') problems.push(`runner_service=${report.fields.runner_service ?? 'missing'}`);
  if (report.runner?.agentName !== expected.computerName) problems.push(`registered as ${report.runner?.agentName ?? 'nothing'}, expected ${expected.computerName}`);
  if (!sameUrl(report.runner?.gitHubUrl, expected.repoUrl)) problems.push(`registered to ${report.runner?.gitHubUrl ?? 'nothing'}, expected ${expected.repoUrl}`);
  return problems;
}

function options(argv: string[]): Options | undefined {
  let values;
  try {
    ({ values } = parseArgs({
      args: argv,
      strict: true,
      options: {
        vmss: { type: 'string' }, subscription: { type: 'string' }, 'resource-group': { type: 'string' }, repo: { type: 'string' },
        'instance-ids': { type: 'string' }, labels: { type: 'string' }, 'allow-unregistered': { type: 'boolean', default: false },
        'drain-timeout-minutes': { type: 'string', default: '1440' }, evidence: { type: 'string' },
        execute: { type: 'boolean', default: false }, help: { type: 'boolean', short: 'h', default: false },
      },
    }));
  } catch (err) {
    throw new UsageError(`${(err as Error).message}\n\n${USAGE}`);
  }
  if (values.help) return undefined;
  if (!values.vmss) throw new UsageError(`--vmss is required\n\n${USAGE}`);
  const drainTimeoutMinutes = Number(values['drain-timeout-minutes']);
  if (!(drainTimeoutMinutes > 0)) throw new UsageError('--drain-timeout-minutes must be a positive number');
  return {
    vmss: values.vmss, subscription: values.subscription, resourceGroup: values['resource-group'], repo: values.repo,
    instanceIds: list(values['instance-ids']), labels: list(values.labels), allowUnregistered: values['allow-unregistered'],
    drainTimeoutMinutes, evidence: values.evidence, execute: values.execute,
  };
}

async function resolveContext(opts: Options, env: Record<string, string>): Promise<Context> {
  armSubscription = opts.subscription || process.env.AZURE_SUBSCRIPTION_ID || env.TF_SUBSCRIPTION_ID || JSON.parse(await cli('az', ['account', 'show', '--output', 'json'])).id;
  const subscription = (await arm('GET', `/subscriptions/${armSubscription}?api-version=2022-12-01`)).body;
  const named = (await armList(`/subscriptions/${armSubscription}/providers/Microsoft.Compute/virtualMachineScaleSets?api-version=${COMPUTE_API}`))
    .filter((vmss) => vmss.name.toLowerCase() === opts.vmss.toLowerCase())
    .filter((vmss) => !opts.resourceGroup || vmss.id.split('/')[4].toLowerCase() === opts.resourceGroup.toLowerCase());
  if (named.length !== 1) {
    throw new UsageError(`expected one scale set named ${opts.vmss} in subscription ${subscription.displayName} (${armSubscription}), found ${named.length}: ${named.map((vmss) => vmss.id).join(', ') || 'none'}`);
  }
  const vmss = (await arm('GET', `${named[0].id}?api-version=${COMPUTE_API}`)).body;
  const properties = vmss.properties;
  if ((properties.orchestrationMode ?? 'Uniform') !== 'Uniform') throw new UsageError(`${vmss.id} uses ${properties.orchestrationMode} orchestration; only Uniform scale sets are supported`);
  if (!properties.virtualMachineProfile?.osProfile?.linuxConfiguration) throw new UsageError(`${vmss.id} is not a Linux scale set`);
  if (properties.provisioningState !== 'Succeeded') throw new UsageError(`${vmss.id} is ${properties.provisioningState}; wait for it to settle`);

  const requested = parseRepo(opts.repo || process.env.GH_REPO || env.GH_REPO || (await cli('gh', ['repo', 'view', '--json', 'nameWithOwner', '--jq', '.nameWithOwner'])));
  const repo = (await github('GET', `/repos/${requested}`)).body;
  if (repo.permissions && !repo.permissions.admin) throw new UsageError(`the GitHub credential is not an admin of ${repo.full_name}; managing runners requires it`);
  if (repo.full_name.toLowerCase() !== requested.toLowerCase()) log(`Repository ${requested} redirects to ${repo.full_name}; tokens and registration use the canonical one.`);
  const release = await runnerRelease(repo.full_name);

  // With an Application Health extension, a reimaged instance counts as ready only once healthy.
  const healthProbe = (properties.virtualMachineProfile.extensionProfile?.extensions ?? []).some((extension: any) =>
    extension.properties?.publisher === 'Microsoft.ManagedServices' && /^ApplicationHealth(Linux|Windows)$/.test(extension.properties?.type ?? ''));
  const context = {
    subscription: armSubscription, vmssId: vmss.id, location: vmss.location, capacity: vmss.sku.capacity,
    fingerprint: vmssFingerprint(vmss), healthProbe, repo: repo.full_name, repoUrl: repo.html_url, release,
  };
  log(`Subscription  ${subscription.displayName} (${armSubscription})`);
  log(`Scale set     ${vmss.id}`);
  log(`              ${vmss.location}, ${vmss.sku.name} x ${vmss.sku.capacity}, upgrade ${properties.upgradePolicy?.mode}, fingerprint ${context.fingerprint}, ${healthProbe ? 'health probe' : 'no health probe'}`);
  log(`Repository    ${repo.full_name} (${repo.html_url}, id ${repo.id})`);
  log(`Runner        ${release.version}, the release the repository offers (sha256 ${release.sha256.slice(0, 12)}...)`);
  evidence('context', { ...context, subscriptionName: subscription.displayName, repoId: repo.id });
  return context;
}

// A reimage reinstalls the runner version pinned in the scale set model. GitHub stops
// queuing jobs to runners that miss a release by 30 days, and auto-update only runs
// when a job arrives, so each instance gets the current release before it registers.
async function runnerRelease(repo: string): Promise<RunnerRelease> {
  const downloads: any[] = (await github('GET', `/repos/${repo}/actions/runners/downloads`)).body;
  const linux = downloads.find((download) => download.os === 'linux' && download.architecture === 'x64');
  const version = linux?.filename?.match(/^actions-runner-linux-x64-(\d+\.\d+\.\d+)\.tar\.gz$/)?.[1];
  // The entry can carry a temporary download token, so errors name the field, never its value.
  const bad = !linux ? 'no linux-x64 entry' : !version ? 'filename' :
    linux.download_url !== `https://github.com/actions/runner/releases/download/v${version}/${linux.filename}` ? 'download_url' :
    !/^[0-9a-f]{64}$/.test(linux.sha256_checksum ?? '') ? 'sha256_checksum' : undefined;
  if (bad) throw new Error(`unexpected linux-x64 runner download from ${repo}: ${bad}`);
  return { version, url: linux.download_url, sha256: linux.sha256_checksum };
}

async function activeJobs(repo: string): Promise<Job[]> {
  const jobs: Job[] = [];
  for (const status of ['in_progress', 'queued']) {
    for (const run of await githubList<{ id: number }>(`/repos/${repo}/actions/runs?status=${status}&per_page=100`, 'workflow_runs')) {
      const runJobs = await githubList<Job>(`/repos/${repo}/actions/runs/${run.id}/jobs?filter=latest&per_page=100`, 'jobs');
      jobs.push(...runJobs.filter((job) => job.status !== 'completed' && job.runner_id));
    }
  }
  return jobs;
}

async function listRunners(ctx: Context): Promise<Runner[]> {
  return githubList<Runner>(`/repos/${ctx.repo}/actions/runners?per_page=100`, 'runners', RUNNER_VERSION_API);
}

async function runnerNamed(ctx: Context, name: string): Promise<Runner | undefined> {
  const matches = (await listRunners(ctx)).filter((runner) => runner.name === name);
  if (matches.length > 1) throw new Error(`${matches.length} runners are named ${name} in ${ctx.repo}`);
  return matches[0];
}

const ownCommand = () => `${RUN_COMMAND_PREFIX}${operationId.slice(0, 8)}-`;

// There is no lock between operators, so this only refuses when another rollout has left a
// trace: a quarantined runner outside this rollout, or another rollout's run command.
async function assertAlone(ctx: Context, names: Set<string>, runners?: Runner[]) {
  const stray = (runners ?? (await listRunners(ctx))).filter((runner) => customLabels(runner).includes(QUARANTINE_LABEL) && !names.has(runner.name));
  if (stray.length) throw new UsageError(`${stray.map((runner) => runner.name).join(', ')} still carry ${QUARANTINE_LABEL}; another rollout is running or left them quarantined`);
  for (const vm of await armList(`${ctx.vmssId}/virtualMachines?api-version=${COMPUTE_API}`)) {
    const foreign = (await armList(`${ctx.vmssId}/virtualMachines/${vm.instanceId}/runCommands?api-version=${COMPUTE_API}`))
      .filter((command) => command.name.startsWith(RUN_COMMAND_PREFIX) && !command.name.startsWith(ownCommand()));
    if (foreign.length) {
      throw new UsageError(`instance ${vm.instanceId} has run command ${foreign.map((c) => c.name).join(', ')} from another rollout, which may still be running; once it is not, remove it with: ${foreign.map((c) => cleanupCommand(ctx, vm.instanceId, c.name)).join(' && ')}`);
    }
  }
}

function cleanupCommand(ctx: Context, instanceId: string, name: string) {
  const [, , subscription, , resourceGroup, , , , vmss] = ctx.vmssId.split('/');
  return `az vmss run-command delete --subscription ${subscription} -g ${resourceGroup} --vmss-name ${vmss} --instance-id ${instanceId} --name ${name} --yes`;
}

async function plan(ctx: Context, opts: Options): Promise<Target[]> {
  const instances: Instance[] = (await armList(`${ctx.vmssId}/virtualMachines?api-version=${COMPUTE_API}`)).map((vm) => ({
    instanceId: vm.instanceId, computerName: vm.properties.osProfile.computerName,
    provisioningState: vm.properties.provisioningState, latestModelApplied: vm.properties.latestModelApplied,
  }));
  if (instances.length !== ctx.capacity) throw new UsageError(`the scale set has ${instances.length} instances for capacity ${ctx.capacity}; wait for scaling to settle`);
  const unsettled = instances.filter((instance) => instance.provisioningState !== 'Succeeded');
  if (unsettled.length) throw new UsageError(`instances not settled: ${unsettled.map((i) => `${i.instanceId}=${i.provisioningState}`).join(', ')}`);
  const wanted = opts.instanceIds ?? instances.map((instance) => instance.instanceId);
  const unknown = wanted.filter((id) => !instances.some((instance) => instance.instanceId === id));
  if (unknown.length) throw new UsageError(`unknown instance ids: ${unknown.join(', ')}`);
  const selected = instances.filter((instance) => wanted.includes(instance.instanceId));

  const runners = await listRunners(ctx);
  const names = new Set(selected.map((instance) => instance.computerName));
  await assertAlone(ctx, names, runners);
  const jobs = await activeJobs(ctx.repo);

  const targets: Target[] = [];
  for (const instance of selected) {
    const matches = runners.filter((runner) => runner.name === instance.computerName);
    if (matches.length > 1) throw new UsageError(`${matches.length} runners are named ${instance.computerName}`);
    const runner = matches[0];
    if (!runner && !opts.allowUnregistered) {
      throw new UsageError(`instance ${instance.instanceId} (${instance.computerName}) has no runner in ${ctx.repo}; check --repo, or pass --allow-unregistered --labels <labels>`);
    }
    if (runner && runner.os.toLowerCase() !== 'linux') throw new UsageError(`runner ${runner.name} reports ${runner.os}, not Linux`);
    const current = runner ? customLabels(runner) : [];
    const restoreLabels = !runner || current.includes(QUARANTINE_LABEL) ? opts.labels : current;
    if (!restoreLabels) throw new UsageError(`${instance.computerName} is ${runner ? 'quarantined by an earlier rollout' : 'unregistered'}; pass --labels with the labels it should get`);
    targets.push({ instance, runner, restoreLabels, job: runner && jobs.find((job) => job.runner_id === runner.id) });
  }

  const ordered = orderTargets(targets);
  log('Plan (serial; stops at the first failure):');
  for (const [index, { instance, runner, restoreLabels, job }] of ordered.entries()) {
    const state = runner ? `runner ${runner.id} v${runner.version ?? '?'} ${runner.status}${runner.busy ? ' busy' : ''}` : 'no runner';
    const work = job ? `, waits for job ${job.id} (started ${job.started_at})` : '';
    log(`  ${index + 1}. instance ${instance.instanceId} ${instance.computerName}: ${state}, labels after [${restoreLabels.join(', ')}]${work}`);
  }
  evidence('plan', {
    execute: opts.execute,
    targets: ordered.map((t) => ({ instanceId: t.instance.instanceId, computerName: t.instance.computerName, runnerId: t.runner?.id, version: t.runner?.version, status: t.runner?.status, busy: t.runner?.busy, labels: t.runner && customLabels(t.runner), restoreLabels: t.restoreLabels, jobId: t.job?.id })),
  });
  return ordered;
}

async function setLabels(ctx: Context, runnerId: number, labels: string[]) {
  await github('PUT', `/repos/${ctx.repo}/actions/runners/${runnerId}/labels`, { labels });
}

async function assertUnchanged(ctx: Context, instance: Instance) {
  const vmss = (await arm('GET', `${ctx.vmssId}?api-version=${COMPUTE_API}`)).body;
  const fingerprint = vmssFingerprint(vmss);
  if (fingerprint !== ctx.fingerprint) throw new Error(`the scale set configuration changed during the rollout (fingerprint ${ctx.fingerprint} -> ${fingerprint})`);
  if (vmss.properties.provisioningState !== 'Succeeded') throw new Error(`the scale set is ${vmss.properties.provisioningState}`);
  const vm = (await arm('GET', `${ctx.vmssId}/virtualMachines/${instance.instanceId}?api-version=${COMPUTE_API}`)).body;
  if (vm.properties.osProfile.computerName !== instance.computerName) throw new Error(`instance ${instance.instanceId} is now ${vm.properties.osProfile.computerName}`);
}

// busy=false alone races job assignment, so the runner must also hold no queued or running
// job across a full minute, starting a minute after its routing labels were removed.
async function waitIdle(ctx: Context, runner: Runner, opts: Options) {
  const deadline = Date.now() + opts.drainTimeoutMinutes * 60_000;
  let quietSince: number | undefined;
  let lastJob: number | undefined;
  await sleep(60);
  for (;;) {
    const now = (await github('GET', `/repos/${ctx.repo}/actions/runners/${runner.id}`)).body as Runner;
    const jobs = (await activeJobs(ctx.repo)).filter((job) => job.runner_id === runner.id || job.runner_name === runner.name);
    if (!now.busy && jobs.length === 0) {
      quietSince ??= Date.now();
      if (Date.now() - quietSince >= 60_000) return;
    } else {
      quietSince = undefined;
      const job = jobs[0];
      if (job && job.id !== lastJob) {
        lastJob = job.id;
        log(`Waiting for job ${job.id} "${job.name}" on ${runner.name}: ${job.html_url}`);
        evidence('waiting-for-job', { runnerId: runner.id, jobId: job.id, runId: job.run_id, jobName: job.name });
      }
    }
    if (Date.now() > deadline) throw new Error(`${runner.name} is still busy after ${opts.drainTimeoutMinutes} min`);
    await sleep(30);
  }
}

async function waitReady(ctx: Context, vmPath: string, timeoutMinutes: number) {
  const deadline = Date.now() + timeoutMinutes * 60_000;
  for (;;) {
    const view = (await arm('GET', `${vmPath}/instanceView?api-version=${COMPUTE_API}`)).body;
    const codes: string[] = (view.statuses ?? []).map((status: any) => status.code);
    const health: string | undefined = view.vmHealth?.status?.code;
    const healthy = ctx.healthProbe ? health === 'HealthState/healthy' : !health || health === 'HealthState/healthy';
    if (codes.includes('ProvisioningState/succeeded') && codes.includes('PowerState/running') && healthy) return { statuses: codes, health };
    if (Date.now() > deadline) throw new Error(`instance not ready after ${timeoutMinutes} min: ${codes.join(', ')} ${health ?? 'no health status'}`);
    await sleep(20);
  }
}

// Once Azure has accepted a run command, an interrupt no longer cuts the wait short: the
// script runs to its end and is deleted before anything acts on the interrupt.
async function runScript(ctx: Context, instanceId: string, suffix: string, file: string, timeoutMinutes: number,
  parameters: Param[] = [], protectedParameters: Param[] = []): Promise<ScriptResult> {
  checkpoint();
  const name = `${ownCommand()}${suffix}`;
  const path = `${ctx.vmssId}/virtualMachines/${instanceId}/runCommands/${name}?api-version=${COMPUTE_API}`;
  const cleanup = cleanupCommand(ctx, instanceId, name);
  const script = readFileSync(join(TOOLS_DIR, file), 'utf8').replace(/\r\n/g, '\n');
  return shield(async () => {
    try {
      await arm('PUT', path, {
        location: ctx.location,
        properties: {
          source: { script }, parameters, protectedParameters,
          asyncExecution: false, timeoutInSeconds: timeoutMinutes * 60, treatFailureAsDeploymentFailure: false,
        },
      });
    } catch (err) {
      leftovers.push(cleanup);
      unsettledInstances.add(instanceId);
      throw err;
    }
    evidence('run-command-submitted', { instanceId, runCommand: name, script: file });
    const deadline = Date.now() + (timeoutMinutes + 10) * 60_000;
    let view: any;
    for (;;) {
      view = await arm('GET', `${path}&$expand=instanceView`).then((reply) => reply.body.properties.instanceView ?? {}, (err) => {
        log(`warning: could not read run command ${name}: ${err.message}`);
        return {};
      });
      if (['Succeeded', 'Failed', 'TimedOut', 'Canceled'].includes(view.executionState)) break;
      if (Date.now() > deadline) {
        leftovers.push(cleanup);
        unsettledInstances.add(instanceId);
        throw new Error(`run command ${name} still ${view.executionState ?? 'unreadable'} after ${timeoutMinutes + 10} min; left in place for inspection`);
      }
      await sleep(15);
    }
    const deleted = await arm('DELETE', path).then((reply) => armOperation(reply, `deleting run command ${name}`, 10)).then(() => true, (err) => {
      log(`warning: run command ${name} was not deleted: ${err.message}`);
      leftovers.push(cleanup);
      return false;
    });
    return { name, deleted, state: view.executionState, exitCode: view.exitCode, output: view.output ?? '', error: view.error ?? '' };
  });
}

const settled = (result: ScriptResult) => result.exitCode === 0 && parseVmReport(result.output).fields.state === 'offline';

// Custom labels cannot cover the built-in self-hosted/Linux/X64 selectors, so the runner
// application is stopped on the instance, which takes it offline for every workflow. The
// script refuses while a job runs; a runner registered meanwhile is drained first. After a
// reimage (firstBoot) it waits for first boot, which registers the runner if the token in
// the scale set model is still valid.
async function takeOffline(ctx: Context, instance: Instance, opts: Options, firstBoot: boolean): Promise<Runner | undefined> {
  const { instanceId, computerName } = instance;
  for (let attempt = 1; ; attempt++) {
    const result = await runScript(ctx, instanceId, firstBoot ? 'settle' : 'offline', 'runner-reimage-offline.sh', firstBoot ? 60 : 10,
      firstBoot ? [{ name: 'WAIT_FIRST_BOOT', value: '1' }] : []);
    const { fields } = parseVmReport(result.output);
    const runner = await runnerNamed(ctx, computerName);
    evidence('take-offline', { instanceId, computerName, firstBoot, attempt, runnerId: runner?.id, state: result.state, exitCode: result.exitCode, report: fields, deleted: result.deleted });
    if (!result.deleted) throw new Error(`run command ${result.name} must be removed before the instance is reimaged or registered`);
    if (settled(result)) {
      const late = (await activeJobs(ctx.repo)).filter((job) => job.runner_name === computerName || (runner && job.runner_id === runner.id));
      if (late.length) throw new Error(`job ${late[0].id} was assigned to ${computerName} while it was taken offline: ${late[0].html_url}`);
      return runner;
    }
    if (attempt >= 5 || !['busy', 'unknown'].includes(fields.state)) {
      throw new Error(`could not take ${computerName} offline: run command ${result.state} with exit ${result.exitCode}\n${result.output}${result.error}`);
    }
    if (!runner) {
      if (fields.state === 'busy') throw new Error(`${computerName} runs a job, but no runner of that name is registered in ${ctx.repo}`);
      await sleep(30);
      continue;
    }
    if (!customLabels(runner).includes(QUARANTINE_LABEL)) {
      checkpoint();
      await setLabels(ctx, runner.id, [QUARANTINE_LABEL]);
      evidence('drained', { instanceId, computerName, runnerId: runner.id, previousLabels: customLabels(runner) });
    }
    log(`Runner ${runner.id} reported ${fields.state} when taken offline; waiting until it is idle again.`);
    await waitIdle(ctx, runner, opts);
  }
}

function checkReport(result: ScriptResult, phase: Phase, ctx: Context, instance: Instance): VmReport {
  const report = parseVmReport(result.output);
  evidence(`${phase}-finished`, { instanceId: instance.instanceId, computerName: instance.computerName, runCommand: result.name, state: result.state, exitCode: result.exitCode, report: report.fields, runner: report.runner, deleted: result.deleted });
  for (const line of result.output.split('\n').filter((l) => l.startsWith('REPORT '))) log(`  ${line.slice(7)}`);
  const problems = reportProblems(report, phase, { computerName: instance.computerName, repoUrl: ctx.repoUrl, runnerVersion: ctx.release.version });
  if (result.state !== 'Succeeded' || result.exitCode !== 0) problems.unshift(`run command ${result.state} with exit ${result.exitCode}`);
  if (problems.length) throw new Error(`${phase}: ${problems.join('; ')}\n${result.output}${result.error}`);
  return report;
}

// Docker is smoked, the runner release installed and Docker smoked again first, because the
// quarantine label does not hide a registered runner from jobs that ask only for built-in
// labels. Only then is the registration token minted (one hour, registration only) and
// handed to the instance as a protected run command parameter, which Azure encrypts and
// never returns.
async function reregister(ctx: Context, instance: Instance): Promise<VmReport> {
  const release = [
    { name: 'RUNNER_VERSION', value: ctx.release.version }, { name: 'RUNNER_URL', value: ctx.release.url }, { name: 'RUNNER_SHA256', value: ctx.release.sha256 },
  ];
  log(`Preparing ${instance.computerName}: Docker smokes and runner ${ctx.release.version}...`);
  const prepared = await runScript(ctx, instance.instanceId, 'prepare', 'runner-reimage-vm.sh', 30, [{ name: 'PHASE', value: 'prepare' }, ...release]);
  checkReport(prepared, 'prepare', ctx, instance);
  checkpoint();
  const { token } = (await github('POST', `/repos/${ctx.repo}/actions/runners/registration-token`)).body;
  log(`Registering ${instance.computerName} with a registration token minted just now...`);
  const registered = await runScript(ctx, instance.instanceId, 'register', 'runner-reimage-vm.sh', 40, [
    { name: 'PHASE', value: 'register' }, { name: 'GH_REPO_URL', value: ctx.repoUrl }, { name: 'RUNNER_LABELS', value: QUARANTINE_LABEL }, release[0],
  ], [{ name: 'GH_RUNNER_TOKEN', value: token }]);
  return checkReport(registered, 'register', ctx, instance);
}

const sameLabels = (a: string[], b: string[]) => [...a].sort().join(',') === [...b].sort().join(',');

// A failed or interrupted recovery hands the runner its labels back once it is verified
// offline. Once a stop has been attempted, the instance is stopped again first; a reimaged
// one after first boot, which may have registered it. A runner that was not reimaged and
// still runs a job is as it was before the rollout and gets its labels back too. Otherwise
// it keeps only the quarantine label, so the repository's workflows do not route to it.
async function restoreAfterFailure(ctx: Context, instance: Instance, labels: string[], reimaged: boolean, fenced: boolean): Promise<boolean> {
  restoring = true;
  const { instanceId, computerName } = instance;
  let safe = !reimaged && !fenced;
  let stillBusy = false;
  if (unsettledInstances.has(instanceId)) {
    log(`ERROR: a run command on ${computerName} has an unknown outcome, so it is not stopped again.`);
    safe = false;
  } else if (reimaged || fenced) {
    try {
      const result = await runScript(ctx, instanceId, 'restore', 'runner-reimage-offline.sh', reimaged ? 60 : 10,
        reimaged ? [{ name: 'WAIT_FIRST_BOOT', value: '1' }] : []);
      const { fields } = parseVmReport(result.output);
      evidence('restore-offline', { instanceId, computerName, reimaged, state: result.state, exitCode: result.exitCode, report: fields, deleted: result.deleted });
      stillBusy = !reimaged && result.exitCode === 3 && fields.state === 'busy';
      safe = settled(result) || stillBusy;
      if (!safe) log(`ERROR: could not take ${computerName} offline after the failure: run command ${result.state} with exit ${result.exitCode}\n${result.output}${result.error}`);
    } catch (err) {
      log(`ERROR: could not take ${computerName} offline after the failure: ${(err as Error).message}`);
    }
  }
  const runner = await runnerNamed(ctx, computerName);
  if (!runner) {
    log(`No runner named ${computerName} is registered, so there are no labels to restore.`);
    return false;
  }
  const wanted = safe ? labels : [QUARANTINE_LABEL];
  await setLabels(ctx, runner.id, wanted);
  const now = customLabels((await github('GET', `/repos/${ctx.repo}/actions/runners/${runner.id}`)).body as Runner);
  if (!sameLabels(now, wanted)) throw new Error(`runner ${runner.id} has labels [${now.join(', ')}] after setting [${wanted.join(', ')}]`);
  evidence('labels-after-failure', { instanceId, computerName, runnerId: runner.id, labels: now, safe, stillBusy });
  if (!safe) {
    log(`ERROR: ${computerName} may be running, so runner ${runner.id} keeps only ${QUARANTINE_LABEL}; jobs that select only self-hosted, Linux or X64 can still reach it.`);
    return false;
  }
  const state = stillBusy ? '; it was not stopped and still runs a job' : reimaged || fenced ? '; it stays offline until a rerun recovers it' : '';
  log(`Restored labels [${labels.join(', ')}] on runner ${runner.id}${state}.`);
  return true;
}

async function waitRegistered(ctx: Context, name: string): Promise<Runner> {
  const deadline = Date.now() + 5 * 60_000;
  for (;;) {
    const runner = await runnerNamed(ctx, name);
    if (runner?.status === 'online' && runner.version === ctx.release.version) return runner;
    if (Date.now() > deadline) throw new Error(`${name} is ${runner?.status ?? 'missing'} on runner ${runner?.version ?? '?'} in ${ctx.repo} five minutes after registering, expected online on ${ctx.release.version}`);
    await sleep(15);
  }
}

async function recover(ctx: Context, target: Target, opts: Options, names: Set<string>) {
  const { instance } = target;
  const { instanceId, computerName } = instance;
  const vmPath = `${ctx.vmssId}/virtualMachines/${instanceId}`;
  const record = (event: string, data: Record<string, unknown> = {}) => evidence(event, { instanceId, computerName, ...data });
  await assertAlone(ctx, names);
  // The plan may be hours old: the runner is looked up by name again before anything changes.
  let runner = await runnerNamed(ctx, computerName);
  if (target.runner && runner?.id !== target.runner.id) {
    throw new Error(`${computerName} was planned as runner ${target.runner.id} but is now ${runner ? `runner ${runner.id}` : 'unregistered'}; rerun the plan`);
  }
  const previousLabels = runner ? customLabels(runner) : [];
  const restoreLabels = target.runner && !previousLabels.includes(QUARANTINE_LABEL) ? previousLabels : target.restoreLabels;
  let reimaging = false;
  let fenced = false;
  try {
    await assertUnchanged(ctx, instance);
    if (runner) {
      checkpoint();
      await setLabels(ctx, runner.id, [QUARANTINE_LABEL]);
      record('drained', { runnerId: runner.id, previousLabels, restoreLabels });
      log(`Drained runner ${runner.id}: labels [${previousLabels.join(', ')}] replaced by ${QUARANTINE_LABEL}.`);
      await waitIdle(ctx, runner, opts);
    }
    fenced = true;
    runner = await takeOffline(ctx, instance, opts, false);
    record('offline', { runnerId: runner?.id });
    log(`${computerName} is offline: no runner process is left on it and it holds no job.`);
    await assertUnchanged(ctx, instance);

    checkpoint();
    reimaging = true;
    const accepted = await arm('POST', `${vmPath}/reimage?api-version=${COMPUTE_API}`, {});
    log(`Reimaging instance ${instanceId}...`);
    const operation = await shield(() => armOperation(accepted, `reimage of instance ${instanceId}`, 60));
    record('reimaged', { operation });
    record('azure-ready', await waitReady(ctx, vmPath, 30));

    log(`Waiting for first boot of ${computerName}, then stopping any runner it registered...`);
    const booted = await takeOffline(ctx, instance, opts, true);
    if (booted && !sameLabels(customLabels(booted), [QUARANTINE_LABEL])) {
      checkpoint();
      await setLabels(ctx, booted.id, [QUARANTINE_LABEL]);
    }
    record('settled', { runnerId: booted?.id, status: booted?.status });

    const report = await reregister(ctx, instance);
    const registered = await waitRegistered(ctx, computerName);
    if (registered.id !== report.runner?.agentId) throw new Error(`GitHub lists ${computerName} as runner ${registered.id}, the instance as ${report.runner?.agentId}`);
    if (!sameLabels(customLabels(registered), [QUARANTINE_LABEL])) throw new Error(`${computerName} registered with [${customLabels(registered).join(', ')}]`);
    await assertUnchanged(ctx, instance);
    const azure = await waitReady(ctx, vmPath, 5);

    checkpoint();
    await setLabels(ctx, registered.id, restoreLabels);
    const final = (await github('GET', `/repos/${ctx.repo}/actions/runners/${registered.id}`, undefined, RUNNER_VERSION_API)).body as Runner;
    const labels = final.labels.map((label) => label.name);
    if (final.status !== 'online' || !sameLabels(customLabels(final), restoreLabels)) throw new Error(`${computerName} ended ${final.status} with labels [${labels.join(', ')}]`);
    if (final.version !== ctx.release.version) throw new Error(`GitHub reports ${computerName} on runner ${final.version}, expected ${ctx.release.version}`);
    record('recovered', { runnerId: final.id, status: final.status, version: final.version, labels, azure });
    log(`Instance ${instanceId} recovered: runner ${final.id} v${final.version} ${final.status} [${labels.join(', ')}], ${azure.health ?? 'no health probe'}.`);
  } catch (err) {
    const labelsRestored = await restoreAfterFailure(ctx, instance, restoreLabels, reimaging, fenced).catch((restoreErr) => {
      log(`ERROR: could not restore labels on ${computerName}: ${restoreErr.message}`);
      return false;
    });
    if (reimaging || fenced || !labelsRestored) {
      log(`Instance ${instanceId}${reimaging ? '' : ' was not reimaged'}. Once fixed, rerun with --instance-ids ${instanceId}${labelsRestored ? '' : ` --allow-unregistered --labels ${restoreLabels.join(',')}`}.`);
    }
    record(reimaging ? 'failed' : 'aborted-before-reimage', { error: String(err), restoreLabels, labelsRestored, fenced });
    throw err;
  }
}

async function main(argv: string[]): Promise<number> {
  const opts = options(argv);
  if (!opts) {
    console.log(USAGE);
    return 0;
  }
  operationId = randomUUID();
  evidenceFile = resolve(opts.evidence ?? join(REPO_ROOT, '.logs', 'runner-reimage', `${opts.vmss}-${new Date().toISOString().replace(/[-:]|\.\d+/g, '')}.jsonl`));
  mkdirSync(dirname(evidenceFile), { recursive: true });
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signal, () => {
      if (stop.signal.aborted) process.exit(130);
      log(`${signal}: stopping at the next safe point and restoring labels; send it again to exit at once without restoring them.`);
      stop.abort();
    });
  }
  log(`Operation ${operationId}; evidence ${evidenceFile}`);
  const ctx = await resolveContext(opts, dotEnv());
  const targets = await plan(ctx, opts);
  if (!opts.execute) {
    log('Preview only; nothing changed. Add --execute to run this plan.');
    return 0;
  }
  const names = new Set(targets.map((target) => target.instance.computerName));
  try {
    for (const [index, target] of targets.entries()) {
      log(`=== ${index + 1}/${targets.length}: instance ${target.instance.instanceId} (${target.instance.computerName}) ===`);
      await recover(ctx, target, opts, names);
    }
  } finally {
    for (const command of leftovers) log(`ERROR: a run command may be left on the instance, and a rerun refuses while it exists; remove it with: ${command}`);
    if (leftovers.length) evidence('leftover-run-commands', { commands: leftovers });
  }
  evidence('rollout-complete', { instances: targets.map((target) => target.instance.instanceId), leftovers: leftovers.length });
  log(`All ${targets.length} instance(s) recovered${leftovers.length ? `, but ${leftovers.length} run command(s) above must be removed` : ''}. Evidence: ${evidenceFile}`);
  return leftovers.length ? 1 : 0;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).then(
    (code) => {
      process.exitCode = code;
    },
    (err) => {
      console.error(`ERROR: ${err instanceof Error ? err.message : err}`);
      evidence('error', { error: String(err) });
      process.exitCode = err instanceof UsageError ? 2 : 1;
    },
  );
}
