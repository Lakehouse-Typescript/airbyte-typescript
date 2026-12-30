import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
const manifest = { type: 'DeclarativeSource', spec: { type: 'Spec', connection_specification: { type: 'object' } },
  check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
    json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }] };
const code = (status) => (error) => error instanceof ControlPlaneError && error.statusCode === status;

test('PostgreSQL stores definitions, encrypted credentials and webhook deliveries', { skip: !connectionString }, async () => {
  const schema = 'airbyte_test_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
  let store;
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
    const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: '0' });
    const workspace = await store.createWorkspace('Metadata', { connection_update: {
      webhook: { enabled: true, url: 'https://example.com/events' },
    } });
    const workspaceId = workspace.workspaceId;

    const applications = await Promise.all([store.createApplication('First'), store.createApplication('Second')]);
    const app = applications.find(Boolean);
    assert.equal(applications.filter(Boolean).length, 1);
    assert.equal((await store.getApplicationByClientId(app.clientId)).id, app.id);
    assert.equal((await store.getApplicationCredentials(app.clientId)).clientSecret, app.clientSecret);
    assert.equal((await store.deleteApplication(app.id)).id, app.id);
    assert.equal(await store.getApplicationCredentials(app.clientId), undefined);

    await store.setWorkspaceOAuthCredentials(workspaceId, 'source', 'fixture', { secret: 'one' });
    await store.setWorkspaceOAuthCredentials(workspaceId, 'source', 'fixture', { secret: 'two' });
    assert.deepEqual(await store.getWorkspaceOAuthCredentials(workspaceId, 'source', 'fixture'), { secret: 'two' });
    assert.equal(await store.getWorkspaceOAuthCredentials(workspaceId, 'destination', 'fixture'), undefined);
    await store.createOAuthRequest(workspaceId, 'state', { secret: 'context' }, new Date(Date.now() + 60000).toISOString());
    assert.deepEqual(await store.consumeOAuthRequest('state'), { secret: 'context' });
    assert.equal(await store.consumeOAuthRequest('state'), undefined);
    await store.createOAuthRequest(workspaceId, 'expired', {}, new Date(0).toISOString());
    assert.equal(await store.consumeOAuthRequest('expired'), undefined);
    const first = await store.createSecret(workspaceId, 'first');
    const rotated = await Promise.all([store.createSecret(workspaceId, 'second', first),
      store.createSecret(workspaceId, 'third', first)]);
    assert.notEqual(rotated[0], rotated[1]);
    assert.equal(await store.getSecret(workspaceId, first), 'first');
    assert.equal(await store.getSecret('other', first), undefined);
    await store.deleteSecret(first);
    assert.equal(await store.getSecret(workspaceId, first), undefined);

    for (const role of ['source', 'destination']) {
      const input = { name: 'Custom', dockerRepository: 'example/' + role, dockerImageTag: '1' };
      const definition = await service.createConnectorDefinition(workspaceId, role, input);
      await assert.rejects(service.createConnectorDefinition(workspaceId, role, input), code(409));
      assert.equal((await service.listConnectorDefinitions(workspaceId, role, 10, 0)).total, 1);
      assert.equal((await service.updateConnectorDefinition(workspaceId, role, definition.id,
        { name: 'Updated', dockerImageTag: '2' })).dockerImageTag, '2');
      await service.deleteConnectorDefinition(workspaceId, role, definition.id);
      assert.equal(await store.deleteConnectorDefinition(workspaceId, role, definition.id), 'missing');
    }
    const definition = await service.createDeclarativeSourceDefinition(workspaceId, { name: 'Manifest', manifest });
    await assert.rejects(service.createDeclarativeSourceDefinition(workspaceId, { name: 'Manifest', manifest }), code(409));
    assert.equal((await service.listDeclarativeSourceDefinitions(workspaceId, 10, 0)).total, 1);
    const updated = await service.updateDeclarativeSourceDefinition(workspaceId, definition.id, { manifest });
    assert.equal(updated.version, definition.version + 1);
    const source = await store.createSource({ name: 'Source', sourceType: 'manifest', workspaceId,
      configuration: {}, connector: { kind: 'declarative', definitionId: definition.id } });
    await assert.rejects(service.deleteDeclarativeSourceDefinition(workspaceId, definition.id), code(409));
    const destination = await store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const connection = await store.createConnection({ name: 'Connection', workspaceId, sourceId: source.sourceId,
      destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    await store.updateConnectionWithNotification(connection, 'connection_update', { changed: true });
    assert.equal(await store.acquireWorkerOwnership('metadata-worker'), true);
    const now = new Date().toISOString();
    const [delivery] = await store.claimWebhookDeliveries(now, 10);
    assert.equal(delivery.url, 'https://example.com/events');
    assert.equal(delivery.payload.notificationType, 'connection_update');
    assert.equal(delivery.attemptCount, 1);
    await store.recoverWebhookDeliveries();
    await store.retryWebhookDelivery(delivery.deliveryId, now, 'temporary', false);
    const [retried] = await store.claimWebhookDeliveries(now, 10);
    assert.equal(retried.attemptCount, 2);
    await store.completeWebhookDelivery(retried.deliveryId);
    assert.deepEqual(await store.claimWebhookDeliveries(now, 10), []);
    await assert.rejects(store.completeWebhookDelivery(retried.deliveryId), /claim was lost/u);
    assert.equal((await store.deleteWorkspace(workspaceId)).status, 'deleted');
  } finally {
    if (store) await store.close();
    else await pool.end().catch(() => {});
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
    finally { await admin.end(); }
  }
});
