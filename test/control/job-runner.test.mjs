import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import Database from 'better-sqlite3';
import { SyncJobRunner } from '../../dist/control-plane/job-runner.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

async function within(promise) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('Worker did not stop')), 3000); }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function repository(claimNextJob, calls) {
  return {
    acquireWorkerOwnership: () => true,
    releaseWorkerOwnership: () => calls.push('release ownership'),
    recoverWebhookDeliveries() {},
    recoverRunningJobs: () => calls.push('recover'),
    claimDueSchedules: () => [],
    claimWebhookDeliveries: () => [],
    claimNextJob,
    returnUnstartedJob: (claim) => calls.push(['return', claim]),
    releaseJobClaim: (id) => calls.push(['release', id]),
  };
}

function createConnections(store, names) {
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const source = store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  return names.map((name) => store.createConnection({ name, workspaceId,
    sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } }));
}

test('reports a cancellation conflict when the running job changed', async () => {
  const job = { jobId: 'job-1', connectionId: 'connection-1', status: 'running' };
  const store = { getJob: () => job, requestJobCancellation: () => false };
  const runner = new SyncJobRunner(store, {}, 1);
  await assert.rejects(runner.cancelJob(job.jobId), (error) => error.statusCode === 409);
  job.cancelRequestedAt = new Date().toISOString();
  assert.equal((await runner.cancelJob(job.jobId)).cancelRequestedAt, job.cancelRequestedAt);
  await runner.close();
});

test('a finalization failure does not mark a successful sync as a connector failure', async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const released = deferred();
  const calls = [];
  let claimed = false;
  const job = { jobId: 'job-1', connectionId: 'connection-1', status: 'running' };
  const store = repository(() => {
    if (claimed) return undefined;
    claimed = true;
    return { job, retryState: { completeFailures: 0, partialFailures: 0, successiveCompleteFailures: 0 } };
  }, calls);
  store.startJobAttempt = () => ({ startedAt: new Date().toISOString() });
  store.finishJobAttempt = (...args) => calls.push(['finish', ...args]);
  store.failJob = () => calls.push('fail');
  store.scheduleJobRetry = () => calls.push('retry');
  store.completeJob = () => { throw new Error('completion unavailable'); };
  store.releaseJobClaim = () => released.resolve();
  const runner = new SyncJobRunner(store, { async runSync() {
    const now = new Date().toISOString();
    return { status: 'SUCCEEDED', startedAt: now, completedAt: now, recordsRead: 1,
      recordsPassedToDestination: 1, recordsCommitted: 1, recordsRejected: 0, checkpointsCommitted: 1 };
  } }, 1);
  try {
    await runner.start();
    await within(released.promise);
    assert.equal(calls.some((entry) => entry === 'fail' || entry === 'retry' || Array.isArray(entry) && entry[0] === 'finish'), false);
  } finally {
    await within(runner.close());
  }
});

test('keeps checkpoint-based totals when a later attempt uses STDIO', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const [connection] = createConnections(store, ['Connection']);
  const job = store.createJob(connection.connectionId);
  const claim = store.claimNextJob();
  assert.equal(claim.job.jobId, job.jobId);
  store.startJobAttempt(job.jobId, 1);
  const progress = { recordsRead: 2, recordsPassedToDestination: 2, recordsCommitted: 2,
    recordsRejected: 0, checkpointsCommitted: 1, recordCountsScope: 'checkpointed' };
  store.scheduleJobRetry(job.jobId, { completeFailures: 0, partialFailures: 1,
    successiveCompleteFailures: 0 }, new Date(0).toISOString(), 'Retry', 1, { attemptNumber: 1, progress });
  store.releaseJobClaim(job.jobId);
  const runner = new SyncJobRunner(store, { async runSync() {
    const now = new Date().toISOString();
    return { status: 'SUCCEEDED', startedAt: now, completedAt: now, recordsRead: 1,
      recordsPassedToDestination: 1, recordsCommitted: 1, recordsRejected: 0, checkpointsCommitted: 1 };
  } }, 1);
  try {
    await runner.start();
    const deadline = Date.now() + 5000;
    while (store.getJob(job.jobId).status !== 'succeeded' && Date.now() < deadline) await delay(20);
    const completed = store.getJob(job.jobId);
    assert.equal(completed.status, 'succeeded');
    assert.equal(completed.result.recordsCommitted, 3);
    assert.equal(completed.result.recordCountsScope, 'checkpointed');
    assert.equal(completed.attempts[0].recordCountsScope, 'checkpointed');
    assert.equal(completed.attempts[1].recordCountsScope, undefined);
  } finally {
    await runner.close();
    store.close();
  }
});

test('reschedules failed and cancelled jobs from their completion time', async () => {
  for (const outcome of ['failed', 'cancelled']) {
    const entered = deferred();
    const resume = deferred();
    const rescheduled = deferred();
    const calls = [];
    let claimed = false;
    let status = 'running';
    const job = { jobId: 'job-1', connectionId: 'connection-1', jobType: 'sync', status };
    const store = repository(() => {
      if (claimed) return undefined;
      claimed = true;
      return { job, retryState: { completeFailures: 0, partialFailures: 0, successiveCompleteFailures: 0 } };
    }, calls);
    store.startJobAttempt = () => ({ startedAt: new Date().toISOString() });
    store.finishJobAttempt = () => {};
    store.failJob = () => { status = 'failed'; };
    store.cancelJob = () => { status = 'cancelled'; };
    store.getJob = () => ({ ...job, status });
    store.rescheduleConnection = (_id, date) => { rescheduled.resolve(date); };
    const runner = new SyncJobRunner(store, { async runSync(_job, signal) {
      entered.resolve();
      if (outcome === 'cancelled') {
        await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }));
      } else {
        await resume.promise;
        throw new Error('fixture failure');
      }
    } }, 1, { maxCompleteFailures: 1 });
    try {
      await runner.start();
      await within(entered.promise);
      await delay(30);
      const finishingAt = Date.now();
      const cancelling = outcome === 'cancelled' ? runner.cancelJob(job.jobId) : undefined;
      resume.resolve();
      const date = await within(rescheduled.promise);
      await cancelling;
      assert.ok(date.getTime() >= finishingAt, `${outcome} was rescheduled before it finished`);
      assert.equal(status, outcome);
    } finally {
      resume.resolve();
      await within(runner.close());
    }
  }
});

test('shutdown returns a claim that finishes after shutdown begins', async () => {
  const claim = deferred();
  const calls = [];
  const runner = new SyncJobRunner(repository(() => claim.promise, calls), {
    runSync: () => { throw new Error('Unstarted job must not run'); },
  }, 1);
  await runner.start();
  const closing = runner.close();
  const claimed = { job: { jobId: 'job-1' }, previous: { status: 'pending' } };
  claim.resolve(claimed);
  await within(closing);
  assert.deepEqual(calls, ['recover', ['return', claimed], ['release', 'job-1'],
    'recover', 'release ownership']);
});

test('shutdown completes when an in-flight claim finds no job', async () => {
  const claim = deferred();
  const calls = [];
  const runner = new SyncJobRunner(repository(() => claim.promise, calls), {}, 1);
  await runner.start();
  const closing = runner.close();
  claim.resolve(undefined);
  await within(closing);
  assert.deepEqual(calls, ['recover', 'recover', 'release ownership']);
});

test('a notification during an in-flight empty claim causes another claim', async () => {
  const first = deferred();
  const second = deferred();
  const retried = deferred();
  const calls = [];
  let count = 0;
  const runner = new SyncJobRunner(repository(() => {
    count += 1;
    if (count === 1) return first.promise;
    retried.resolve();
    return second.promise;
  }, calls), {}, 1);
  await runner.start();
  runner.notify();
  first.resolve(undefined);
  await within(retried.promise);
  const closing = runner.close();
  second.resolve(undefined);
  await within(closing);
  assert.equal(count, 2);
});

test('retries recovery after a synchronous repository error', async (t) => {
  const writes = t.mock.method(process.stderr, 'write', () => true);
  let calls = 0;
  const runner = new SyncJobRunner({ recoverOrphanedJobs() {
    if (++calls === 1) throw new Error('database busy');
  } }, {}, 1);
  await runner.recoverOrphanedJobs();
  await runner.recoverOrphanedJobs();
  assert.equal(calls, 2);
  assert.match(writes.mock.calls[0].arguments[0], /database busy/u);
  await runner.close();
});

test('shutdown waits for every webhook when another outcome write fails', async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const secondStarted = deferred();
  const secondResponse = deferred();
  const firstFailed = deferred();
  t.mock.method(globalThis, 'fetch', async (url) => {
    if (url === 'https://example.com/first') throw new Error('network failure');
    secondStarted.resolve();
    return secondResponse.promise;
  });
  const calls = [];
  const store = repository(() => undefined, calls);
  store.recoverWebhookDeliveries = () => {};
  let claimed = false;
  store.claimWebhookDeliveries = () => {
    if (claimed) return [];
    claimed = true;
    return ['first', 'second'].map((id) => ({ deliveryId: id, url: 'https://example.com/' + id,
      payload: {}, attemptCount: 1 }));
  };
  store.retryWebhookDelivery = () => { firstFailed.resolve(); throw new Error('database unavailable'); };
  store.completeWebhookDelivery = (id) => calls.push(['completed', id]);
  const runner = new SyncJobRunner(store, {}, 1, undefined, undefined, true);
  await runner.start();
  await within(Promise.all([secondStarted.promise, firstFailed.promise]));
  const closing = runner.close();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls.includes('release ownership'), false);
  } finally {
    secondResponse.resolve(new Response(null, { status: 200 }));
    await within(closing);
  }
  const completed = calls.findIndex((entry) => Array.isArray(entry) && entry[0] === 'completed');
  assert.ok(completed >= 0 && completed < calls.indexOf('release ownership'));
});

test('shutdown waits for startup and releases ownership without starting workers', async () => {
  for (const stage of ['ownership', 'recovery']) {
    const entered = deferred();
    const resume = deferred();
    const calls = [];
    const store = repository(() => { calls.push('claim'); return undefined; }, calls);
    if (stage === 'ownership') {
      store.acquireWorkerOwnership = async () => { entered.resolve(); await resume.promise; return true; };
    } else {
      store.recoverRunningJobs = async () => { calls.push('recover'); entered.resolve(); await resume.promise; };
    }
    const runner = new SyncJobRunner(store, {}, 1);
    const starting = runner.start();
    const started = starting.then(() => 'started', (error) => error.message);
    await within(entered.promise);
    let closed = false;
    const closing = runner.close().then(() => { closed = true; });
    await Promise.resolve();
    const closedBeforeStartup = closed;
    resume.resolve();
    await within(closing);
    assert.equal(closedBeforeStartup, false);
    assert.match(await started, /stopped during startup/u);
    assert.equal(calls.includes('claim'), false);
    assert.equal(calls.filter((entry) => entry === 'release ownership').length, 1);
  }
});

test('rejects overlapping starts and starting after shutdown', async () => {
  const entered = deferred();
  const resume = deferred();
  const calls = [];
  const store = repository(() => undefined, calls);
  let acquisitions = 0;
  store.acquireWorkerOwnership = async () => {
    acquisitions++;
    if (acquisitions === 1) { entered.resolve(); await resume.promise; }
    return true;
  };
  const runner = new SyncJobRunner(store, {}, 1);
  const starting = runner.start();
  await within(entered.promise);
  try {
    await assert.rejects(runner.start(), /already started/u);
  } finally {
    resume.resolve();
    await starting;
    await within(runner.close());
  }
  await assert.rejects(runner.start(), /already started|stopped/u);
});

test('shutdown waits for an in-flight schedule dispatch before releasing ownership', async () => {
  const entered = deferred();
  const resume = deferred();
  const calls = [];
  const store = repository(() => undefined, calls);
  store.claimDueSchedules = async () => {
    entered.resolve();
    await resume.promise;
    calls.push('schedule finished');
    return [];
  };
  const runner = new SyncJobRunner(store, {}, 1);
  await runner.start();
  await within(entered.promise);
  const closing = runner.close();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls.includes('release ownership'), false);
  } finally {
    resume.resolve();
    await within(closing);
  }
  assert.ok(calls.indexOf('schedule finished') < calls.indexOf('release ownership'));
});

test('shutdown waits for an in-flight cancellation check', async () => {
  const running = deferred();
  const checking = deferred();
  const resume = deferred();
  const calls = [];
  let claimed = false;
  const store = repository(() => {
    if (claimed) return undefined;
    claimed = true;
    return { job: { jobId: 'job-1', connectionId: 'connection-1', jobType: 'sync' },
      retryState: { completeFailures: 0, partialFailures: 0, successiveCompleteFailures: 0 } };
  }, calls);
  store.startJobAttempt = () => ({ startedAt: new Date().toISOString() });
  store.finishJobAttempt = () => {};
  let initialCheck = true;
  store.getRequestedCancellationJobIds = async () => {
    if (initialCheck) { initialCheck = false; return []; }
    checking.resolve();
    await resume.promise;
    calls.push('cancellation checked');
    return [];
  };
  const runner = new SyncJobRunner(store, {
    async runSync(_job, signal) {
      running.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      throw signal.reason;
    },
  }, 1);
  await runner.start();
  await within(running.promise);
  await within(checking.promise);
  const closing = runner.close();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls.includes('release ownership'), false);
  } finally {
    resume.resolve();
    await within(closing);
  }
  assert.ok(calls.indexOf('cancellation checked') < calls.indexOf('release ownership'));
});

test('shutdown after losing ownership does not recover another worker’s jobs', async () => {
  const reacquiring = deferred();
  const calls = [];
  let owned = false;
  let acquisitions = 0;
  const store = repository(() => undefined, calls);
  store.acquireWorkerOwnership = () => {
    acquisitions++;
    if (acquisitions === 1) { owned = true; return true; }
    reacquiring.resolve();
    return false;
  };
  store.verifyWorkerOwnership = () => { owned = false; return false; };
  store.recoverRunningJobs = () => {
    if (!owned) throw new Error('Ownership was lost');
    calls.push('recover');
  };
  const runner = new SyncJobRunner(store, {}, 1);
  await runner.start();
  try {
    await within(reacquiring.promise);
  } finally {
    await within(runner.close());
  }
  assert.deepEqual(calls, ['recover']);
});

test('pauses schedules and webhooks while worker ownership is lost', async () => {
  const calls = [];
  const store = repository(() => undefined, calls);
  let acquisitions = 0;
  store.acquireWorkerOwnership = () => ++acquisitions === 1;
  store.verifyWorkerOwnership = () => false;
  store.claimDueSchedules = () => { calls.push('schedule'); return []; };
  store.claimWebhookDeliveries = () => { calls.push('webhook'); return []; };
  const runner = new SyncJobRunner(store, {}, 1);
  try {
    await runner.start();
    await new Promise((resolve) => setImmediate(resolve));
    await runner.performWorkerOwnershipCheck();
    const before = calls.length;
    runner.enqueueDueSchedules();
    runner.dispatchWebhookDeliveries();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls.length, before);
  } finally {
    await runner.close();
  }
});

test('shutdown releases ownership acquired by an in-flight recovery', async () => {
  const reacquiring = deferred();
  const resume = deferred();
  const calls = [];
  let acquisitions = 0;
  const store = repository(() => undefined, calls);
  store.acquireWorkerOwnership = async () => {
    acquisitions++;
    if (acquisitions === 2) {
      reacquiring.resolve();
      await resume.promise;
    }
    return true;
  };
  store.verifyWorkerOwnership = () => false;
  const runner = new SyncJobRunner(store, {}, 1);
  await runner.start();
  await within(reacquiring.promise);
  const closing = runner.close();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls.includes('release ownership'), false);
  } finally {
    resume.resolve();
    await within(closing);
  }
  assert.deepEqual(calls, ['recover', 'recover', 'release ownership']);
});

test('SQLite restores pending and retry state when returning unstarted claims', () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const connection = store.createConnection({ name: 'Connection', workspaceId,
      sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    const job = store.createJob(connection.connectionId);
    const first = store.claimNextJob();
    assert.equal(first.job.jobId, job.jobId);
    store.returnUnstartedJob(first);
    assert.equal(store.getJob(job.jobId).status, 'pending');
    assert.equal(store.getJob(job.jobId).startedAt, undefined);

    const second = store.claimNextJob();
    store.startJobAttempt(job.jobId, 1);
    assert.throws(() => store.returnUnstartedJob(second), /no longer available/);
    const progress = { recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0,
      recordsRejected: 0, checkpointsCommitted: 0 };
    store.finishJobAttempt(job.jobId, 1, 'failed', progress, 'Retry');
    const retryAt = new Date(0).toISOString();
    store.scheduleJobRetry(job.jobId, { completeFailures: 1, partialFailures: 0,
      successiveCompleteFailures: 1 }, retryAt, 'Retry', 1);
    const before = store.getJob(job.jobId);
    const retry = store.claimNextJob();
    store.returnUnstartedJob(retry);
    const after = store.getJob(job.jobId);
    assert.equal(after.status, 'incomplete');
    assert.equal(after.startedAt, before.startedAt);
    assert.equal(after.nextAttemptAt, retryAt);
    assert.equal(after.attempts.length, 1);
    store.releaseJobClaim(job.jobId);
    const cancelled = store.claimNextJob();
    store.returnUnstartedJob(cancelled, true);
    const cancelledJob = store.getJob(job.jobId);
    assert.equal(cancelledJob.status, 'cancelled');
    assert.ok(cancelledJob.endedAt);
    assert.equal(cancelledJob.nextAttemptAt, undefined);
  } finally {
    store.close();
  }
});

test('SQLite recovers abandoned claims without interrupting active jobs', () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    assert.equal(store.acquireWorkerOwnership('worker'), true);
    const connections = createConnections(store, ['Active', 'Abandoned']);
    const jobs = connections.map((connection) => store.createJob(connection.connectionId));
    const claims = [store.claimNextJob(), store.claimNextJob()];
    const active = claims.find((claim) => claim.job.jobId === jobs[0].jobId);
    const abandoned = claims.find((claim) => claim.job.jobId === jobs[1].jobId);
    assert.ok(active && abandoned);
    store.startJobAttempt(active.job.jobId, 1);
    store.releaseJobClaim(abandoned.job.jobId);
    store.recoverOrphanedJobs();
    assert.equal(store.getJob(active.job.jobId).status, 'running');
    assert.equal(store.getJob(abandoned.job.jobId).status, 'incomplete');
    const recovery = store.claimNextJob();
    assert.equal(recovery.job.connectionId, abandoned.job.connectionId);
    assert.equal(recovery.job.triggeredBy, 'recovery');
    store.releaseJobClaim(recovery.job.jobId);
    store.releaseJobClaim(active.job.jobId);
  } finally {
    store.releaseWorkerOwnership('worker');
    store.close();
  }
});

test('SQLite records startup failures without changing existing attempts', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-startup-failure-'));
  const path = join(directory, 'metadata.db');
  const store = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  const database = new Database(path);
  try {
    const [connection] = createConnections(store, ['Connection']);
    const job = store.createJob(connection.connectionId);
    assert.equal(store.claimNextJob().job.jobId, job.jobId);
    const retryState = { completeFailures: 1, partialFailures: 0, successiveCompleteFailures: 1 };
    const failure = { message: 'Startup failed', retryState, nextAttemptAt: new Date(0).toISOString() };
    store.recordUnstartedJobFailure(job.jobId, failure);
    store.releaseJobClaim(job.jobId);
    const retry = store.claimNextJob();
    assert.equal(retry.retryState.completeFailures, 1);
    assert.equal(retry.job.attempts.length, 0);
    assert.equal(store.listJobEvents(job.jobId, 10, 0).data[0].attemptNumber, undefined);
    store.startJobAttempt(job.jobId, 1);
    assert.throws(() => store.recordUnstartedJobFailure(job.jobId, failure), /already be running/u);
    const progress = { recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0,
      recordsRejected: 0, checkpointsCommitted: 0 };
    store.finishJobAttempt(job.jobId, 1, 'failed', progress, 'Connector failed');
    store.scheduleJobRetry(job.jobId, retryState, failure.nextAttemptAt, 'Connector failed', 1);
    store.releaseJobClaim(job.jobId);
    store.claimNextJob();
    store.requestJobCancellation(job.jobId);
    store.recordUnstartedJobFailure(job.jobId, failure);
    store.releaseJobClaim(job.jobId);
    const cancelled = store.getJob(job.jobId);
    assert.equal(cancelled.status, 'cancelled');
    assert.equal(cancelled.attempts[0].status, 'failed');

    const workspace = store.getDefaultWorkspace();
    store.updateWorkspace({ ...workspace, notifications: { failure: { webhook: {
      enabled: true, url: 'https://example.com/webhook',
    } } } });
    const terminal = store.createJob(connection.connectionId);
    store.claimNextJob();
    const terminalFailure = { message: 'Startup limit reached', retryState };
    database.exec(`CREATE TRIGGER fail_webhook_insert BEFORE INSERT ON webhook_deliveries
      BEGIN SELECT RAISE(FAIL, 'delivery unavailable'); END`);
    assert.throws(() => store.recordUnstartedJobFailure(terminal.jobId, terminalFailure), /delivery unavailable/u);
    assert.equal(store.getJob(terminal.jobId).status, 'running');
    assert.equal(database.prepare('SELECT complete_failures FROM jobs WHERE job_id = ?').get(terminal.jobId).complete_failures, 0);
    database.exec('DROP TRIGGER fail_webhook_insert');
    store.recordUnstartedJobFailure(terminal.jobId, terminalFailure);
    store.releaseJobClaim(terminal.jobId);
    assert.equal(store.getJob(terminal.jobId).status, 'failed');
    const [delivery] = store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.equal(delivery.payload.notificationType, 'failure');
    assert.equal(delivery.payload.data.jobId, terminal.jobId);
    assert.equal(delivery.payload.data.error, 'Startup limit reached');
    store.completeWebhookDelivery(delivery.deliveryId);
  } finally {
    database.close();
    store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('SQLite retries an unstarted attempt on the same job', { timeout: 15000 }, async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const [connection] = createConnections(store, ['Connection']);
  const job = store.createJob(connection.connectionId);
  const startAttempt = store.startJobAttempt.bind(store);
  const recordFailure = store.recordUnstartedJobFailure.bind(store);
  let first = true;
  let recoveredId;
  let failedAt;
  let scheduled;
  store.recordUnstartedJobFailure = (...args) => {
    recordFailure(...args);
    scheduled = store.getJob(job.jobId);
  };
  store.startJobAttempt = (...args) => {
    if (first) { first = false; failedAt = performance.now(); throw new Error('temporary database failure'); }
    assert.ok(performance.now() - failedAt >= 90);
    return startAttempt(...args);
  };
  const runner = new SyncJobRunner(store, { async runSync(recovered) {
    recoveredId = recovered.jobId;
    const now = new Date().toISOString();
    return { status: 'SUCCEEDED', startedAt: now, completedAt: now, recordsRead: 0,
      recordsPassedToDestination: 0, recordsCommitted: 0, recordsRejected: 0, checkpointsCommitted: 0 };
  } }, 1, { completeFailureBackoffMs: [100] });
  try {
    await runner.start();
    const deadline = Date.now() + 12000;
    while ((!recoveredId || store.getJob(recoveredId).status !== 'succeeded') && Date.now() < deadline) await delay(25);
    assert.ok(recoveredId);
    assert.equal(recoveredId, job.jobId);
    assert.equal(scheduled.status, 'incomplete');
    assert.ok(scheduled.nextAttemptAt);
    assert.equal(scheduled.attempts.length, 0);
    assert.equal(store.getJob(job.jobId).status, 'succeeded');
    assert.equal(store.getJob(job.jobId).attempts.length, 1);
    assert.equal(store.listJobs({}, 10, 0).total, 1);
  } finally {
    await runner.close();
    store.close();
  }
});

test('repeated startup failures reach the configured retry limit', { timeout: 15000 }, async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const [connection] = createConnections(store, ['Connection']);
  const job = store.createJob(connection.connectionId);
  const finished = deferred();
  const releaseClaim = store.releaseJobClaim.bind(store);
  const claimNextJob = store.claimNextJob.bind(store);
  const retryStates = [];
  let starts = 0;
  store.claimNextJob = () => {
    const claim = claimNextJob();
    if (claim) retryStates.push(claim.retryState.completeFailures);
    return claim;
  };
  store.startJobAttempt = () => { starts += 1; throw new Error('database unavailable'); };
  store.releaseJobClaim = (id) => {
    releaseClaim(id);
    if (store.getJob(id)?.status === 'failed') finished.resolve();
  };
  const runner = new SyncJobRunner(store, { runSync() { throw new Error('Unexpected connector execution'); } }, 1,
    { maxCompleteFailures: 2, completeFailureBackoffMs: [0] });
  try {
    await runner.start();
    await within(finished.promise);
    const failed = store.getJob(job.jobId);
    assert.equal(failed.status, 'failed');
    assert.match(failed.errorMessage, /database unavailable/u);
    assert.equal(failed.attempts.length, 0);
    assert.equal(failed.nextAttemptAt, undefined);
    assert.equal(starts, 2);
    assert.deepEqual(retryStates, [0, 1]);
    assert.equal(store.listJobs({}, 10, 0).total, 1);
  } finally {
    await runner.close();
    store.close();
  }
});

test('an uncertain attempt write is left for orphan recovery', { timeout: 15000 }, async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const [connection] = createConnections(store, ['Connection']);
  const job = store.createJob(connection.connectionId);
  const startAttempt = store.startJobAttempt.bind(store);
  const releaseClaim = store.releaseJobClaim.bind(store);
  const released = deferred();
  let first = true;
  store.startJobAttempt = (...args) => {
    const attempt = startAttempt(...args);
    if (first) { first = false; throw new Error('commit response lost'); }
    return attempt;
  };
  store.releaseJobClaim = (id) => { releaseClaim(id); if (id === job.jobId) released.resolve(); };
  let recoveredId;
  const runner = new SyncJobRunner(store, { async runSync(recovered) {
    recoveredId = recovered.jobId;
    const now = new Date().toISOString();
    return { status: 'SUCCEEDED', startedAt: now, completedAt: now, recordsRead: 0,
      recordsPassedToDestination: 0, recordsCommitted: 0, recordsRejected: 0, checkpointsCommitted: 0 };
  } }, 1);
  try {
    await runner.start();
    await within(released.promise);
    assert.equal(store.getJob(job.jobId).status, 'running');
    assert.equal(store.getJob(job.jobId).attempts[0].status, 'running');
    assert.equal(recoveredId, undefined);
    store.recoverOrphanedJobs();
    runner.notify();
    const deadline = Date.now() + 12000;
    while ((!recoveredId || store.getJob(recoveredId).status !== 'succeeded') && Date.now() < deadline) await delay(25);
    assert.ok(recoveredId && recoveredId !== job.jobId);
    assert.equal(store.getJob(job.jobId).attempts[0].status, 'failed');
    assert.equal(store.getJob(recoveredId).status, 'succeeded');
  } finally {
    await runner.close();
    store.close();
  }
});

for (const stop of ['cancel', 'shutdown']) {
  test(`${stop} interrupts an unstarted attempt retry`, { timeout: 15000 }, async (t) => {
    t.mock.method(process.stderr, 'write', () => true);
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    const [connection] = createConnections(store, ['Connection']);
    const job = store.createJob(connection.connectionId);
    const failed = deferred();
    const resume = deferred();
    const released = deferred();
    const releaseClaim = store.releaseJobClaim.bind(store);
    store.startJobAttempt = async () => {
      failed.resolve();
      await resume.promise;
      throw new Error('temporary database failure');
    };
    store.releaseJobClaim = (id) => { releaseClaim(id); if (id === job.jobId) released.resolve(); };
    const runner = new SyncJobRunner(store, { runSync() { throw new Error('Unexpected connector execution'); } }, 1);
    try {
      await runner.start();
      await within(failed.promise);
      let closing;
      if (stop === 'cancel') await runner.cancelJob(job.jobId);
      else closing = runner.close();
      resume.resolve();
      await closing;
      await within(released.promise);
      const after = store.getJob(job.jobId);
      assert.equal(after.status, stop === 'cancel' ? 'cancelled' : 'pending');
      assert.equal(after.attempts.length, 0);
      assert.equal(store.listJobs({}, 10, 0).total, 1);
      if (stop === 'cancel') assert.ok(after.endedAt);
    } finally {
      await runner.close();
      store.close();
    }
  });
}

test('SQLite retries abandoned webhooks without reclaiming active deliveries', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-webhook-recovery-'));
  const path = join(directory, 'metadata.db');
  const store = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  const database = new Database(path);
  try {
    assert.equal(store.acquireWorkerOwnership('worker'), true);
    const workspace = store.getDefaultWorkspace();
    store.updateWorkspace({ ...workspace, notifications: { success: { webhook: {
      enabled: true, url: 'https://example.com/webhook',
    } } } });
    const connections = createConnections(store, ['First', 'Second']);
    for (const connection of connections) {
      const job = store.createJob(connection.connectionId);
      assert.equal(store.claimNextJob().job.jobId, job.jobId);
      const now = new Date().toISOString();
      store.completeJob(job.jobId, { status: 'SUCCEEDED', startedAt: now, completedAt: now,
        recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0, recordsRejected: 0, checkpointsCommitted: 0 });
      store.releaseJobClaim(job.jobId);
    }
    const [active, abandoned] = store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.ok(active && abandoned);
    database.exec(`CREATE TRIGGER fail_outcome BEFORE UPDATE ON webhook_deliveries
      WHEN OLD.status = 'sending' BEGIN SELECT RAISE(FAIL, 'outcome unavailable'); END`);
    assert.throws(() => store.completeWebhookDelivery(abandoned.deliveryId), /outcome unavailable/u);
    assert.throws(() => store.retryWebhookDelivery(abandoned.deliveryId, new Date().toISOString(), 'failed', false), /outcome unavailable/u);
    database.exec('DROP TRIGGER fail_outcome');
    store.recoverOrphanedJobs();
    const retries = store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.deepEqual(retries.map((entry) => entry.deliveryId), [abandoned.deliveryId]);
    assert.equal(retries[0].attemptCount, 2);
    store.completeWebhookDelivery(active.deliveryId);
    store.completeWebhookDelivery(abandoned.deliveryId);
  } finally {
    database.close();
    store.releaseWorkerOwnership('worker');
    store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
