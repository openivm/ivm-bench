import assert from 'node:assert/strict';
import { test } from 'node:test';
import { orderTargets, parseVmReport, reportProblems } from './runner-reimage.ts';
import type { Job, Runner, Target } from './runner-reimage.ts';

const repoUrl = 'https://github.com/openivm/ivm-bench';
const expected = { computerName: 'ivm-bench-vmss-runner000002', repoUrl: `${repoUrl}/`, runnerVersion: '2.338.2' };
const prepared = [
  'REPORT host=ivm-bench-vmss-runner000002 boot=2026-12-03T01:02:03',
  'REPORT pre_smoke_rc=0 pre_smoke_s=1',
  'REPORT runner_version_before=2.331.0',
  'REPORT runner_version=2.338.2',
  'REPORT post_smoke_host_rc=0 post_smoke_host_s=0',
  'REPORT post_smoke_default_rc=0 post_smoke_default_s=1',
].join('\n');
const registered = [
  'REPORT token_scrubbed=yes',
  'REPORT bootstrap_rc=0 bootstrap_state=inactive marker=yes',
  `REPORT runner_json={"agentId":31,"agentName":"ivm-bench-vmss-runner000002","gitHubUrl":"${repoUrl}"}`,
  'REPORT runner_service=active',
].join('\n');

test('accepts a prepared instance whose Docker smokes passed and a registered runner', () => {
  assert.deepEqual(reportProblems(parseVmReport(`noise\n${prepared}\n`), 'prepare', expected), []);
  const report = parseVmReport(`noise\n${registered}\n`);
  assert.equal(report.runner?.agentId, 31);
  assert.deepEqual(reportProblems(report, 'register', expected), []);
});

test('rejects a Docker timeout, a stale runner version, an unscrubbed token and a registration to the wrong runner or repository', () => {
  const stale = parseVmReport(prepared
    .replace('pre_smoke_rc=0', 'pre_smoke_rc=124')
    .replace('runner_version=2.338.2', 'runner_version=2.331.0')
    .replace('post_smoke_default_rc=0', 'post_smoke_default_rc=125'));
  assert.deepEqual(reportProblems(stale, 'prepare', expected), ['pre_smoke_rc=124', 'post_smoke_default_rc=125', 'runner_version=2.331.0, expected 2.338.2']);
  const wrong = parseVmReport(registered
    .replace('token_scrubbed=yes', 'token_scrubbed=no')
    .replace('"agentName":"ivm-bench-vmss-runner000002"', '"agentName":"other"')
    .replace(repoUrl, 'https://github.com/old-owner/ivm-bench'));
  assert.deepEqual(reportProblems(wrong, 'register', expected), [
    'token_scrubbed=no',
    'registered as other, expected ivm-bench-vmss-runner000002',
    `registered to https://github.com/old-owner/ivm-bench, expected ${repoUrl}/`,
  ]);
});

test('orders idle runners first, then the longest-running jobs', () => {
  const target = (instanceId: string, busy: boolean, startedAt?: string): Target => ({
    instance: { instanceId, computerName: `runner${instanceId}`, provisioningState: 'Succeeded', latestModelApplied: true },
    runner: { busy } as Runner,
    job: startedAt ? ({ started_at: startedAt } as Job) : undefined,
    restoreLabels: [],
  });
  const ordered = orderTargets([
    target('0', true, '2026-12-02T22:44:56Z'),
    target('1', true, '2026-12-02T20:06:09Z'),
    target('3', false),
    target('2', false),
  ]);
  assert.deepEqual(ordered.map((t) => t.instance.instanceId), ['2', '3', '1', '0']);
});
