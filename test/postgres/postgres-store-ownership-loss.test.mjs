import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL recovers a cancelled job after losing its ownership connection', {
  skip: !connectionString, timeout: 30000,
}, async (t) => {
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_owner_' + suffix;
  const applicationName = 'ab_owner_' + suffix;
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, application_name: applicationName, options: '-c search_path=' + schema });
  const warnings = [];
  t.mock.method(process, 'emitWarning', (warning) => { warnings.push(String(warning)); });
  let store, job;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
    assert.equal(await store.verifyWorkerOwnership(), false);
    assert.equal(await store.acquireWorkerOwnership('worker'), true);
    assert.equal(await store.acquireWorkerOwnership('another-worker'), false);
    const workspaceId = (await store.getDefaultWorkspace()).workspaceId;
    const source = await store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = await store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    job = await store.createJob(connection.connectionId);

    await pool.query(`CREATE FUNCTION reject_claim() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'claim unavailable'; END $$`);
    await pool.query("CREATE TRIGGER reject_claim BEFORE UPDATE ON jobs FOR EACH ROW WHEN (NEW.status = 'running') EXECUTE FUNCTION reject_claim()");
    await assert.rejects(store.claimNextJob(), /claim unavailable/u);
    await pool.query('DROP TRIGGER reject_claim ON jobs');
    const claim = await store.claimNextJob();
    assert.equal(claim.job.jobId, job.jobId);
    await store.startJobAttempt(job.jobId, 1);
    assert.equal(await store.requestJobCancellation(job.jobId), true);
    await assert.rejects(store.close(), /ownership operations or claims are active/u);

    let resolveLost;
    const lost = new Promise((resolve) => { resolveLost = resolve; });
    const unsubscribe = store.onWorkerOwnershipLost(() => { throw new Error('listener failed'); });
    store.onWorkerOwnershipLost(resolveLost);
    const sessions = await admin.query("SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'SELECT pg_try_advisory_lock%'", [applicationName]);
    assert.equal(sessions.rowCount, 1);
    await admin.query('SELECT pg_terminate_backend($1)', [sessions.rows[0].pid]);
    await lost;
    unsubscribe();
    assert.ok(warnings.some((warning) => warning.includes('listener failed')));
    assert.equal(await store.verifyWorkerOwnership(), false);
    assert.equal(await store.acquireWorkerOwnership('replacement'), true);
    await store.recoverOrphanedJobs();
    const recovered = await store.getJob(job.jobId);
    assert.equal(recovered.status, 'cancelled');
    assert.equal(recovered.attempts[0].status, 'cancelled');
    await store.releaseWorkerOwnership('replacement');
  } finally {
    if (store) {
      if (job) await store.releaseJobClaim(job.jobId).catch(() => {});
      await store.releaseWorkerOwnership('worker').catch(() => {});
      await store.releaseWorkerOwnership('replacement').catch(() => {});
      await store.close();
    } else await pool.end().catch(() => {});
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
    finally { await admin.end(); }
  }
});

test('PostgreSQL requires a usable key and at least two worker connections', {
  skip: !connectionString,
}, async () => {
  const pool = new pg.Pool({ connectionString, max: 1 });
  let store;
  try {
    assert.throws(() => new PostgresControlPlaneStore({ pool, secretsKey: 'short' }), /at least 32/u);
    assert.throws(() => new PostgresControlPlaneStore({ secretsKey: 'a'.repeat(32) }), /connectionString or pool/u);
    store = new PostgresControlPlaneStore({ pool, secretsKey: 'a'.repeat(32) });
    await assert.rejects(store.acquireWorkerOwnership('worker'), /pool size of at least 2/u);
  } finally {
    await store?.close();
    await pool.end();
  }
});
