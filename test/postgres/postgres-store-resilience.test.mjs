import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL preserves updates, reports corrupt secrets and releases invalid deliveries', {
  skip: !connectionString,
}, async () => {
  const schema = 'airbyte_test_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
    const workspace = await store.getDefaultWorkspace();
    await store.updateWorkspace({ ...workspace, notifications: {
      connection_update: { webhook: { enabled: true, url: 'https://example.com/events' } },
    } });
    const workspaceId = workspace.workspaceId;
    const source = await store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: { token: 'first' }, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = await store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    assert.deepEqual((await store.updateSourceConfiguration(source.sourceId, { token: 'second' })).configuration, { token: 'second' });
    assert.deepEqual((await store.updateDestinationConfiguration(destination.destinationId, { token: 'third' })).configuration, { token: 'third' });
    assert.equal((await store.updateDestination({ ...destination, name: 'Renamed' })).name, 'Renamed');
    await assert.rejects(store.updateSourceConfiguration('missing', {}), /disappeared during configuration update/u);
    await assert.rejects(store.updateDestinationConfiguration('missing', {}), /disappeared during configuration update/u);
    await assert.rejects(store.updateDestination({ ...destination, destinationId: 'missing' }), /disappeared during update/u);
    const stored = (await pool.query('SELECT configuration_json FROM sources WHERE source_id = $1', [source.sourceId])).rows[0];
    assert.ok(!stored.configuration_json.includes('second'));
    for (const [value, error] of [
      ['{', /not valid JSON/u], ['[]', /must be an object/u],
      [JSON.stringify({ __airbyte_typescript_encrypted_configuration_v1: 1 }), /encrypted connector configuration is invalid/u],
      [JSON.stringify({ __airbyte_typescript_encrypted_configuration_v1: 1, iv: 'AA==', tag: 'AA==', data: 'AA==' }), /Could not decrypt/u],
    ]) {
      await pool.query('UPDATE sources SET configuration_json = $1 WHERE source_id = $2', [value, source.sourceId]);
      await assert.rejects(store.getSource(source.sourceId), error);
    }
    await pool.query('UPDATE sources SET configuration_json = $1 WHERE source_id = $2', [stored.configuration_json, source.sourceId]);
    const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    assert.equal(await store.acquireWorkerOwnership('worker'), true);
    await store.updateConnectionWithNotification(connection, 'connection_update', { status: 'changed' });
    await pool.query('UPDATE webhook_deliveries SET delivery_json = $1', [JSON.stringify({ url: 1, payload: {} })]);
    assert.deepEqual(await store.claimWebhookDeliveries(new Date().toISOString(), 10), []);
    const invalid = (await pool.query('SELECT status, last_error FROM webhook_deliveries')).rows[0];
    assert.deepEqual(invalid, { status: 'failed', last_error: 'Stored webhook delivery is invalid' });
    await store.updateConnectionWithNotification(connection, 'connection_update', { status: 'again' });
    const [delivery] = await store.claimWebhookDeliveries(new Date().toISOString(), 10);
    await assert.rejects(store.releaseWorkerOwnership('worker'), /while jobs or webhook deliveries are active/u);
    await store.retryWebhookDelivery(delivery.deliveryId, new Date().toISOString(), 'Unavailable', true);
    const job = await store.createJob(connection.connectionId);
    await store.claimNextJob();
    await store.startJobAttempt(job.jobId, 1);
    const log = { type: 'LOG', log: { level: 'INFO', message: 'Started' } };
    await store.appendJobEvent(job.jobId, log, 1);
    await store.appendJobEvent(job.jobId, { ...log, log: { level: 'WARN', message: 'Stopped' } });
    const events = await store.listJobEvents(job.jobId, 10, 0);
    assert.equal(events.total, 2);
    assert.deepEqual(events.data[0].message, log);
    assert.equal(events.data[0].attemptNumber, 1);
    assert.equal(events.data[1].attemptNumber, undefined);
    await store.failJob(job.jobId, 'Stopped');
    await store.releaseJobClaim(job.jobId);
    await store.releaseWorkerOwnership('worker');
    await assert.rejects(store.claimNextJob(), /does not own a worker slot/u);
  } finally {
    if (store) await store.close();
    else await pool.end().catch(() => {});
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
    finally { await admin.end(); }
  }
});
