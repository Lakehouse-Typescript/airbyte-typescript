import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL rolls back corrupt webhook claims and recovers abandoned deliveries', {
  skip: !connectionString,
}, async () => {
  const schema = 'airbyte_webhook_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
    assert.equal(await store.acquireWorkerOwnership('webhook-test'), true);
    const workspace = await store.createWorkspace('Notifications', {
      connection_update: { webhook: { enabled: true, url: 'https://example.com/events' } },
    });
    const workspaceId = workspace.workspaceId;
    const source = await store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    await store.updateConnectionWithNotification(connection, 'connection_update', { index: 1 });
    await store.updateConnectionWithNotification(connection, 'connection_update', { index: 2 });
    const { rows: deliveries } = await pool.query('SELECT delivery_id, delivery_json FROM webhook_deliveries ORDER BY delivery_id');
    assert.equal(deliveries.length, 2);
    const corrupt = deliveries[1];
    await pool.query('UPDATE webhook_deliveries SET delivery_json = $1 WHERE delivery_id = $2', ['{', corrupt.delivery_id]);
    await assert.rejects(store.claimWebhookDeliveries(new Date().toISOString(), 10), /not valid JSON/u);
    assert.deepEqual((await pool.query('SELECT status, attempt_count FROM webhook_deliveries')).rows,
      [{ status: 'pending', attempt_count: 0 }, { status: 'pending', attempt_count: 0 }]);
    await pool.query('UPDATE webhook_deliveries SET delivery_json = $1 WHERE delivery_id = $2',
      [corrupt.delivery_json, corrupt.delivery_id]);
    const [active, abandoned] = await store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.ok(active && abandoned);
    await store.retryWebhookDelivery(abandoned.deliveryId, new Date().toISOString(), 'Retry', false);
    await pool.query('UPDATE webhook_deliveries SET status = $1 WHERE delivery_id = $2', ['sending', abandoned.deliveryId]);
    await store.recoverWebhookDeliveries();
    const statuses = (await pool.query('SELECT delivery_id, status FROM webhook_deliveries')).rows;
    assert.equal(statuses.find((row) => row.delivery_id === active.deliveryId).status, 'sending');
    assert.equal(statuses.find((row) => row.delivery_id === abandoned.deliveryId).status, 'pending');
    await store.completeWebhookDelivery(active.deliveryId);
    const [retried] = await store.claimWebhookDeliveries(new Date().toISOString(), 10);
    assert.equal(retried.deliveryId, abandoned.deliveryId);
    await store.completeWebhookDelivery(retried.deliveryId);

    assert.deepEqual(await store.getRequestedCancellationJobIds([]), []);
    const job = await store.createJob(connection.connectionId);
    await store.claimNextJob();
    await store.requestJobCancellation(job.jobId);
    assert.deepEqual(await store.getRequestedCancellationJobIds([job.jobId, 'missing']), [job.jobId]);
    await store.cancelJob(job.jobId);
    await store.releaseJobClaim(job.jobId);
    await store.releaseWorkerOwnership('webhook-test');
  } finally {
    if (store) await store.close();
    else await pool.end();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); } finally { await admin.end(); }
  }
});
