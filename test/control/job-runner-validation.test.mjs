import assert from 'node:assert/strict';
import test from 'node:test';
import { SyncJobRunner } from '../../dist/control-plane/job-runner.js';
import { maximumJobConcurrency } from '../../dist/control-plane/job-limits.js';

test('validates worker limits and retry policies before starting', async () => {
  for (const concurrency of [0, -1, 1.5, maximumJobConcurrency + 1, NaN]) {
    assert.throws(() => new SyncJobRunner({}, {}, concurrency), /Job concurrency/u);
  }
  for (const timeout of [0, -1, 0.5, Infinity]) {
    assert.throws(() => new SyncJobRunner({}, {}, 1, undefined, timeout), /Job timeout/u);
  }
  assert.throws(() => new SyncJobRunner({}, {}, 1, undefined, 1, 'yes'), /allowPrivateWebhookTargets/u);
  for (const [policy, message] of [
    [{ maxCompleteFailures: 0 }, /maxCompleteFailures/u],
    [{ maxPartialFailures: 1.5 }, /maxPartialFailures/u],
    [{ completeFailureBackoffMs: [-1] }, /non-negative safe integer/u],
    [{ completeFailureBackoffMs: [NaN] }, /non-negative safe integer/u],
    [{ completeFailureBackoffMs: [Number.MAX_SAFE_INTEGER] }, /supported date range/u],
  ]) assert.throws(() => new SyncJobRunner({}, {}, 1, policy), message);

  const runner = new SyncJobRunner({}, {}, maximumJobConcurrency, {
    maxCompleteFailures: 1, maxPartialFailures: 1, completeFailureBackoffMs: [0],
  }, 1, true);
  await runner.close();
});

test('cancelling a queued job reschedules only work that has started or was scheduled', async () => {
  for (const [triggeredBy, startedAt, reschedules] of [
    ['manual', undefined, 0], ['manual', '2026-01-01T00:00:00Z', 1], ['schedule', undefined, 1],
  ]) {
    let job = { jobId: 'job', connectionId: 'connection', status: 'incomplete',
      nextAttemptAt: '2026-01-02T00:00:00Z', triggeredBy, ...(startedAt ? { startedAt } : {}) };
    const calls = [];
    const runner = new SyncJobRunner({
      getJob() { return job; },
      cancelQueuedJob() { job = { ...job, status: 'cancelled' }; return true; },
      rescheduleConnection(...args) { calls.push(args); },
    }, {});
    try {
      assert.equal((await runner.cancelJob('job')).status, 'cancelled');
      assert.equal((await runner.cancelJob('job')).status, 'cancelled');
      assert.equal(calls.length, reschedules);
    } finally { await runner.close(); }
  }
});

test('cancellation reports jobs that disappear or finish during a request', async () => {
  for (const [current, status] of [[undefined, 404], [{ status: 'succeeded' }, 409]]) {
    let reads = 0;
    const runner = new SyncJobRunner({
      getJob() { return ++reads === 1 ? { jobId: 'job', status: 'pending' } : current; },
      cancelQueuedJob() { return false; },
    }, {});
    try { await assert.rejects(runner.cancelJob('job'), (error) => error.statusCode === status); }
    finally { await runner.close(); }
  }
  for (const [current, status] of [[undefined, 404], [{ status: 'succeeded' }, 409], [{ status: 'running' }, 409]]) {
    let reads = 0;
    const runner = new SyncJobRunner({
      getJob() { return ++reads === 1 ? { jobId: 'job', status: 'running' } : current; },
      requestJobCancellation() { return false; },
    }, {});
    try { await assert.rejects(runner.cancelJob('job'), (error) => error.statusCode === status); }
    finally { await runner.close(); }
  }
});
