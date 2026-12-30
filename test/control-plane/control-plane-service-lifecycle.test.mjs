import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresControlPlaneStore } from '../../dist/control-plane/postgres-store.js';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const stream = { name: 'items', json_schema: { type: 'object', properties: {
  id: { type: 'integer' }, detail: { type: 'object', properties: { name: { type: 'string' } } },
} }, supported_sync_modes: ['full_refresh', 'incremental'], source_defined_cursor: true,
default_cursor_field: ['id'], source_defined_primary_key: [['id']] };
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object',
  properties: { token: { type: 'string', airbyte_secret: true }, region: { type: 'string' } } },
supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'] });
const status = (config) => ({ status: 'SUCCEEDED', message: 'Checked ' + (config.token ?? 'anonymous') });
const source = { spec, check: status, discover: () => ({ streams: [stream] }) };
const destination = { spec, check: status, discover: () => ({ operations: [] }) };
const code = (expected) => (error) => error instanceof ControlPlaneError && error.statusCode === expected;

async function fixture(backend) {
  let store;
  let cleanup;
  if (backend === 'PostgreSQL') {
    const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
    const schema = 'airbyte_test_' + randomUUID().replaceAll('-', '');
    const admin = new pg.Pool({ connectionString });
    const pool = new pg.Pool({ connectionString, options: '-c search_path=' + schema });
    try {
      await admin.query('CREATE SCHEMA ' + schema);
      store = await PostgresControlPlaneStore.connect({ pool, closePool: true, secretsKey: 'a'.repeat(32) });
    } catch (error) {
      await pool.end().catch(() => {});
      await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE').catch(() => {});
      await admin.end();
      throw error;
    }
    cleanup = async () => {
      try { await store.close(); }
      finally {
        try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
        finally { await admin.end(); }
      }
    };
  } else {
    store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    cleanup = () => store.close();
  }
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm',
    sourceConnectors: { fixture: source }, destinationConnectors: { fixture: destination },
    connectorRegistryUrl: 'disabled' });
  return { store, service, workspaceId: (await store.getDefaultWorkspace()).workspaceId, cleanup };
}

for (const backend of ['SQLite', 'PostgreSQL']) {
const lifecycleTest = (name, fn) => test(backend + ' ' + name,
  { skip: backend === 'PostgreSQL' && !process.env.AIRBYTE_TEST_POSTGRES_URL }, fn);

lifecycleTest('applications, workspaces, notifications and tags follow their lifecycle', async () => {
  const { store, service, workspaceId, cleanup } = await fixture(backend);
  try {
    assert.equal(await service.hasApplications(), false);
    const app = await service.createApplication({ name: 'Integration' });
    assert.equal((await service.getApplication(app.id)).name, 'Integration');
    assert.equal((await service.getApplicationAuthentication(app.clientId)).clientSecret, app.clientSecret);
    assert.equal((await service.listApplications()).length, 1);
    await assert.rejects(service.createApplication({ name: 'Other' }), code(409));
    assert.equal((await service.deleteApplication(app.id)).id, app.id);
    assert.equal(await service.getApplicationAuthentication(app.clientId), undefined);
    await assert.rejects(service.getApplication(app.id), code(404));
    await assert.rejects(service.deleteApplication(app.id), code(404));

    await assert.rejects(service.deleteWorkspace(workspaceId), code(409));
    for (const webhook of [{ enabled: true }, { enabled: 'yes' }, { url: 12 },
      { url: 'ftp://example.com' }, { url: 'https://user:pass@example.com' }]) {
      await assert.rejects(service.createWorkspace({ name: 'Invalid', notifications: { failure: { webhook } } }), code(400));
    }
    const other = await service.createWorkspace({ name: 'Other', notifications: {
      failure: { webhook: { enabled: true, url: ' https://example.com/hook ' } },
    } });
    assert.equal(other.notifications.failure.webhook.url, 'https://example.com/hook');
    const renamed = await service.patchWorkspace(other.workspaceId, { name: 'Renamed' });
    assert.equal(renamed.name, 'Renamed');
    assert.equal((await service.listWorkspaces([other.workspaceId], 10, 0)).data.length, 1);
    await assert.rejects(service.setWorkspaceOAuthCredentials(workspaceId, { actorType: 'invalid' }), code(400));
    await service.setWorkspaceOAuthCredentials(workspaceId, { actorType: 'source', name: 'fixture',
      configuration: { client_id: 'client', client_secret: 'secret' } });
    assert.equal((await store.getWorkspaceOAuthCredentials(workspaceId, 'source', 'fixture')).client_id, 'client');

    const tag = await service.createTag({ workspaceId, name: 'Production', color: '#12ab34' });
    assert.equal(tag.color, '12AB34');
    await assert.rejects(service.createTag({ workspaceId, name: 'Production', color: '123456' }), code(409));
    await assert.rejects(service.createTag({ workspaceId, name: 'x'.repeat(31), color: '123456' }), code(400));
    await assert.rejects(service.createTag({ workspaceId, name: 'Bad', color: 'red' }), code(400));
    const second = await service.createTag({ workspaceId, name: 'Staging', color: 'abcdef' });
    await assert.rejects(service.updateTag(second.tagId, { name: 'Production', color: 'abcdef' }), code(409));
    assert.equal((await service.updateTag(second.tagId, { name: 'Preview', color: '#ffffff' })).name, 'Preview');
    assert.equal((await service.listTags([workspaceId])).length, 2);
    await service.deleteTag(second.tagId);
    await assert.rejects(service.getTag(second.tagId), code(404));
    await assert.rejects(service.deleteTag(second.tagId), code(404));
    await service.deleteWorkspace(other.workspaceId);
    await assert.rejects(service.getWorkspace(other.workspaceId), code(404));
  } finally { await cleanup(); }
});

lifecycleTest('sources and destinations preserve secrets through updates and discover cached streams', async () => {
  const { store, service, workspaceId, cleanup } = await fixture(backend);
  try {
    const s = await service.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: { token: 'source-secret', region: 'eu' } });
    const d = await service.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: { token: 'destination-secret', region: 'us' } });
    assert.equal(s.configuration.token, '**********');
    assert.equal(d.configuration.token, '**********');
    assert.equal((await service.getSource(s.sourceId)).configuration.token, 'source-secret');
    assert.equal((await service.getDestination(d.destinationId)).configuration.token, 'destination-secret');
    assert.equal((await service.getSourceForApi(s.sourceId)).configuration.token, '**********');
    assert.equal((await service.getDestinationForApi(d.destinationId)).configuration.token, '**********');
    await service.patchSource(s.sourceId, { name: 'Renamed', configuration: { token: '**********', region: 'us' } });
    await service.patchDestination(d.destinationId, { configuration: { token: '**********', region: 'eu' } });
    assert.deepEqual((await service.getSource(s.sourceId)).configuration, { token: 'source-secret', region: 'us' });
    assert.deepEqual((await service.getDestination(d.destinationId)).configuration, { token: 'destination-secret', region: 'eu' });
    await service.replaceSource(s.sourceId, { name: 'Replacement', configuration: { token: '**********' } });
    await service.replaceDestination(d.destinationId, { name: 'Replacement', configuration: { token: 'new-secret' } });
    assert.deepEqual((await service.getSource(s.sourceId)).configuration, { token: 'source-secret' });
    assert.deepEqual((await service.getDestination(d.destinationId)).configuration, { token: 'new-secret' });
    assert.equal((await service.checkSource(s.sourceId)).message, 'Checked **********');
    assert.equal((await service.checkDestination(d.destinationId)).message, 'Checked **********');
    assert.deepEqual(await service.discoverDestinationCatalog(d.destinationId), { operations: [] });
    assert.equal((await service.getSourceSpecification(s.sourceId)).protocol_version, '0.19.0');
    assert.equal((await service.getDestinationSpecification(d.destinationId)).protocol_version, '0.19.0');
    const streams = await service.getStreamProperties(s.sourceId, d.destinationId);
    assert.equal(streams.streams[0].streamName, 'items');
    assert.ok(streams.streams[0].propertyFields.some((path) => JSON.stringify(path) === '["detail","name"]'));
    assert.strictEqual(await service.getStreamProperties(s.sourceId, d.destinationId), streams);
    assert.notStrictEqual(await service.getStreamProperties(s.sourceId, d.destinationId, true), streams);
    assert.equal((await service.getStreamProperties(s.sourceId)).streams[0].destinationSyncModes[0], 'append');
    assert.equal((await service.listSources([workspaceId], 10, 0)).data.length, 1);
    assert.equal((await service.listDestinations([workspaceId], 10, 0)).data.length, 1);
    await service.deleteSource(s.sourceId);
    await service.deleteDestination(d.destinationId);
    await assert.rejects(service.getSource(s.sourceId), code(404));
    await assert.rejects(service.getDestination(d.destinationId), code(404));
  } finally { await cleanup(); }
});

lifecycleTest('connections validate workspace tags, schedule, configuration and job requests', async () => {
  const { store, service, workspaceId, cleanup } = await fixture(backend);
  try {
    const s = await service.createSource({ name: 'Source', sourceType: 'fixture', configuration: {} });
    const d = await service.createDestination({ name: 'Destination', destinationType: 'fixture', configuration: {} });
    const other = await service.createWorkspace({ name: 'Other' });
    const foreign = await service.createTag({ workspaceId: other.workspaceId, name: 'Other', color: '000000' });
    const tag = await service.createTag({ workspaceId, name: 'Active', color: '00ff00' });
    const input = { sourceId: s.sourceId, destinationId: d.destinationId, tagIds: [tag.tagId],
      configurations: { streams: [{ name: 'items', syncMode: 'incremental_append' }] } };
    await assert.rejects(service.createConnection({ ...input, tagIds: [foreign.tagId] }), code(400));
    await assert.rejects(service.createConnection({ ...input, tagIds: [tag.tagId, tag.tagId] }), code(400));
    await assert.rejects(service.createConnection({ ...input, scheduleType: 'invalid' }), code(400));
    await assert.rejects(service.createConnection({ ...input, catalog: {} }), code(400));
    const connection = await service.createConnection({ ...input, name: 'Connection',
      schedule: { scheduleType: 'cron', cronExpression: '0 * * * *', timeZone: 'UTC' } });
    assert.equal(connection.tags[0].tagId, tag.tagId);
    assert.ok(connection.nextRunAt);
    assert.ok(await service.nextRunAt(connection.connectionId, new Date('2026-01-01T00:00:00Z')));
    const inactive = await service.updateConnection(connection.connectionId, { status: 'inactive', tagIds: [], prefix: 'raw_' });
    assert.equal(inactive.nextRunAt, undefined);
    assert.equal(await service.nextRunAt(connection.connectionId, new Date()), undefined);
    const active = await service.updateConnection(connection.connectionId, { status: 'active',
      schedule: { scheduleType: 'manual' }, configurations: input.configurations });
    assert.equal(active.schedule.scheduleType, 'manual');
    assert.equal((await service.getConnectionForApi(connection.connectionId)).prefix, 'raw_');
    assert.equal((await service.listConnections([workspaceId], 10, 0)).data.length, 1);
    for (const request of [
      { jobType: 'unknown' }, { jobType: 'sync', streamDescriptors: [{ name: 'items' }] },
      { jobType: 'clear', streamDescriptors: [{ name: 'missing' }] },
      { jobType: 'clear', refreshMode: 'remove_records' },
      { jobType: 'refresh', refreshMode: 'invalid' },
      { jobType: 'reset', streamDescriptors: [{ name: 'items' }, { name: 'items' }] },
    ]) await assert.rejects(service.createJob({ connectionId: connection.connectionId, ...request }), code(400));
    const job = await service.createJob({ connectionId: connection.connectionId, jobType: 'clear',
      streamDescriptors: [{ name: 'items' }] });
    assert.equal((await service.getJobForApi(job.jobId)).id, job.jobId);
    assert.equal((await service.listJobsForApi({ connectionId: connection.connectionId }, 10, 0)).data.length, 1);
    assert.ok(await service.listJobEvents(job.jobId, 10, 0));
    assert.deepEqual(await service.listJobAttempts(job.jobId), []);
    await assert.rejects(service.deleteConnection(connection.connectionId), code(409));
    assert.equal(await store.cancelQueuedJob(job.jobId), true);
    await service.deleteConnection(connection.connectionId);
    await assert.rejects(service.getConnection(connection.connectionId), code(404));
    await assert.rejects(service.getJob(randomUUID()), code(404));
  } finally { await cleanup(); }
});
}
