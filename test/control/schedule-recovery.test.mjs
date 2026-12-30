import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { nextScheduledRun } from '../../dist/control-plane/scheduling.js';

async function exercise(store) {
  assert.equal(await store.acquireWorkerOwnership('schedule-test'), true);
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  for (const schedule of [
    { scheduleType: 'basic', basicTiming: 'EVERY1HOUR' },
    { scheduleType: 'cron', cronExpression: '0 * * * *' },
  ]) {
    const connection = await store.createConnection({ name: schedule.scheduleType, workspaceId,
      sourceId: source.sourceId, destinationId: destination.destinationId, schedule, nextRunAt: new Date(0).toISOString() });
    const now = new Date().toISOString();
    const [scheduled] = await store.claimDueSchedules(now, 10);
    assert.equal(scheduled.connectionId, connection.connectionId);
    assert.equal((await store.getConnection(connection.connectionId)).nextRunAt, undefined);
    assert.deepEqual(await store.claimDueSchedules(now, 10), []);
    const claim = await store.claimNextJob();
    assert.equal(claim.job.jobId, scheduled.jobId);
    assert.deepEqual(await store.claimDueSchedules(now, 10), []);
    await store.failJob(scheduled.jobId, 'fixture failure');
    await store.releaseJobClaim?.(scheduled.jobId);
    const completed = await store.getJob(scheduled.jobId);
    assert.ok(completed.endedAt);
    assert.equal((await store.getConnection(connection.connectionId)).nextRunAt, undefined);
    const recovered = await Promise.all([store.claimDueSchedules(now, 10), store.claimDueSchedules(now, 10)]);
    assert.deepEqual(recovered.flat(), []);
    const expected = nextScheduledRun(schedule, new Date(completed.endedAt));
    assert.equal((await store.getConnection(connection.connectionId)).nextRunAt, expected);
    const due = await store.claimDueSchedules(new Date(Date.parse(expected) + 1).toISOString(), 10);
    assert.equal(due.length, 1);
    assert.equal(due[0].connectionId, connection.connectionId);
    const retryClaim = await store.claimNextJob();
    assert.equal(retryClaim.job.jobId, due[0].jobId);
    await store.startJobAttempt(due[0].jobId, 1);
    await store.finishJobAttempt(due[0].jobId, 1, 'failed', {
      recordsRead: 0, recordsPassedToDestination: 0, recordsCommitted: 0, recordsRejected: 0, checkpointsCommitted: 0,
    }, 'Retry');
    await store.scheduleJobRetry(due[0].jobId, { completeFailures: 1, partialFailures: 0,
      successiveCompleteFailures: 1 }, new Date(Date.now() + 3600000).toISOString(), 'Retry', 1);
    await store.releaseJobClaim?.(due[0].jobId);
    assert.deepEqual(await store.claimDueSchedules(now, 10), []);
    assert.equal((await store.getConnection(connection.connectionId)).nextRunAt, undefined);
    assert.equal(await store.cancelQueuedJob(due[0].jobId), true);
    await store.claimDueSchedules(now, 10);
    assert.ok((await store.getConnection(connection.connectionId)).nextRunAt);
  }
  const manual = await store.createConnection({ name: 'Manual', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
  await store.setNextRunAt(manual.connectionId, new Date(0).toISOString());
  assert.deepEqual(await store.claimDueSchedules(new Date().toISOString(), 10), []);
  await store.rescheduleConnection(manual.connectionId, new Date());
  assert.equal((await store.getConnection(manual.connectionId)).nextRunAt, undefined);
  const changed = await store.updateConnection({ ...manual, schedule: { scheduleType: 'cron', cronExpression: '0 12 * * *' } });
  const completedAt = new Date('2025-01-01T09:00:00.000Z');
  await store.rescheduleConnection(changed.connectionId, completedAt);
  assert.equal((await store.getConnection(changed.connectionId)).nextRunAt, '2025-01-01T12:00:00.000Z');
  await store.updateConnection({ ...changed, status: 'inactive' });
  await store.rescheduleConnection(changed.connectionId, completedAt);
  assert.equal((await store.getConnection(changed.connectionId)).nextRunAt, undefined);

  const zonedSchedule = { scheduleType: 'cron', cronExpression: '0 0 9 * * ?', timeZone: 'Europe/Berlin' };
  const zoned = await store.createConnection({ name: 'Zoned', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: zonedSchedule, nextRunAt: new Date(0).toISOString() });
  const [zonedJob] = await store.claimDueSchedules(new Date().toISOString(), 10);
  assert.equal(zonedJob.connectionId, zoned.connectionId);
  const zonedClaim = await store.claimNextJob();
  assert.equal(zonedClaim.job.jobId, zonedJob.jobId);
  await store.failJob(zonedJob.jobId, 'Fixture failure');
  await store.releaseJobClaim(zonedJob.jobId);
  const ended = (await store.getJob(zonedJob.jobId)).endedAt;
  await store.claimDueSchedules(new Date().toISOString(), 10);
  const recovered = await store.getConnection(zoned.connectionId);
  assert.deepEqual(recovered.schedule, zonedSchedule);
  assert.equal(recovered.nextRunAt, nextScheduledRun(zonedSchedule, new Date(ended)));

  const finiteSchedule = { scheduleType: 'cron', cronExpression: '0 0 0 1 JAN ? 1970', cronDialect: 'quartz' };
  const finite = await store.createConnection({ name: 'Finite', workspaceId, sourceId: source.sourceId,
    destinationId: destination.destinationId, schedule: finiteSchedule, nextRunAt: new Date(0).toISOString() });
  const [finiteJob] = await store.claimDueSchedules(new Date().toISOString(), 10);
  assert.equal(finiteJob.connectionId, finite.connectionId);
  const finiteClaim = await store.claimNextJob();
  assert.equal(finiteClaim.job.jobId, finiteJob.jobId);
  await store.failJob(finiteJob.jobId, 'Fixture failure');
  await store.releaseJobClaim(finiteJob.jobId);
  assert.deepEqual(await store.claimDueSchedules(new Date().toISOString(), 10), []);
  assert.equal((await store.getConnection(finite.connectionId)).nextRunAt, undefined);
  await store.rescheduleConnection(finite.connectionId, new Date('2025-01-01T00:00:00Z'));
  const finiteUpdated = await store.getConnection(finite.connectionId);
  await store.updateConnection({ ...finiteUpdated, schedule: { ...finiteSchedule, cronExpression: '0 0 0 1 JAN ? 2099' },
    nextRunAt: '2099-01-01T00:00:00.000Z' });
  assert.equal((await store.getConnection(finite.connectionId)).nextRunAt, '2099-01-01T00:00:00.000Z');
}

test('SQLite restores scheduled runs after a terminal job loses its reschedule', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try { await exercise(store); } finally { await store.releaseWorkerOwnership('schedule-test'); store.close(); }
});

test('PostgreSQL restores scheduled runs after a terminal job loses its reschedule', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_schedule_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exercise(store);
  } finally {
    await store?.releaseWorkerOwnership('schedule-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});

async function exerciseInvalidSchedules(store, setSchedule) {
  assert.equal(await store.acquireWorkerOwnership('invalid-schedule-test'), true);
  const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
  const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
    configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
  const schedule = { scheduleType: 'basic', basicTiming: 'EVERY1HOUR' };
  async function create(name) {
    return store.createConnection({ name, workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule, nextRunAt: new Date(0).toISOString() });
  }
  const connections = [];
  for (let index = 0; index < 3; index++) connections.push(await create('Connection ' + index));
  connections.sort((a, b) => a.connectionId < b.connectionId ? -1 : 1);
  const now = new Date().toISOString();
  const jobs = await store.claimDueSchedules(now, 10);
  assert.equal(jobs.length, 3);
  for (let index = 0; index < jobs.length; index++) {
    const claim = await store.claimNextJob();
    await store.failJob(claim.job.jobId, 'Fixture failure');
    await store.releaseJobClaim?.(claim.job.jobId);
  }
  await setSchedule(connections[0].connectionId, '{');
  await setSchedule(connections[1].connectionId, JSON.stringify({ scheduleType: 'basic', basicTiming: 'INVALID' }));
  const due = await create('Due');
  const claimed = await store.claimDueSchedules(now, 1);
  assert.deepEqual(claimed.map((job) => job.connectionId), [due.connectionId]);
  assert.ok((await store.getConnection(connections[2].connectionId)).nextRunAt);
  for (const connection of connections.slice(0, 2)) {
    await setSchedule(connection.connectionId, JSON.stringify(schedule));
    assert.equal((await store.getConnection(connection.connectionId)).nextRunAt, undefined);
  }
  await store.claimDueSchedules(now, 10);
  for (const connection of connections) assert.ok((await store.getConnection(connection.connectionId)).nextRunAt);
}

test('SQLite isolates invalid schedules while restoring and dispatching other connections', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    await exerciseInvalidSchedules(store, (id, json) => {
      store.database.prepare('UPDATE connections SET schedule_json = ? WHERE connection_id = ?').run(json, id);
    });
  } finally { await store.releaseWorkerOwnership('invalid-schedule-test'); store.close(); }
});

test('PostgreSQL isolates invalid schedules while restoring and dispatching other connections', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL,
}, async () => {
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_schedule_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, secretsKey: 'a'.repeat(32) });
    await exerciseInvalidSchedules(store, (id, json) =>
      pool.query('UPDATE connections SET schedule_json = $1 WHERE connection_id = $2', [json, id]));
  } finally {
    await store?.releaseWorkerOwnership('invalid-schedule-test');
    await store?.close();
    await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
