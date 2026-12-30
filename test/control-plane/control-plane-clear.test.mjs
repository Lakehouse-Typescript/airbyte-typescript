import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const streams = ['first', 'second'].map((name) => ({ name, namespace: 'sales',
  json_schema: { type: 'object', properties: { id: { type: 'integer' } } }, supported_sync_modes: ['full_refresh'] }));
const state = (name) => ({ type: 'STREAM', stream: { stream_descriptor: { name, namespace: 'sales' }, stream_state: { id: 1 } } });
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append', 'overwrite'] });
const check = () => ({ status: 'SUCCEEDED' });

async function fixture(destinationActor) {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId, configuration: {},
    connector: { kind: 'registered', name: 'fixture' } });
  const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId, configuration: {},
    connector: { kind: 'registered', name: 'fixture' } });
  const service = new ControlPlaneService(store, { dataDirectory: '/nonexistent-airbyte-test',
    sourceConnectors: { fixture: { spec, check, discover: () => ({ streams }), async *read() {} } },
    destinationConnectors: { fixture: { spec, check, ...destinationActor } }, connectorRegistryUrl: 'disabled' });
  try {
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      namespaceDefinition: 'source', schedule: { scheduleType: 'manual' }, catalog: { streams: streams.map((stream) => ({
        stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
      })) } });
    store.saveConnectionState(connection.connectionId, [state('first'), state('second')]);
    const job = await service.createJob({ connectionId: connection.connectionId, jobType: 'clear',
      streamDescriptors: [{ name: 'first', namespace: 'sales' }] });
    return { store, service, connection, job, destination };
  } catch (error) { store.close(); throw error; }
}

test('clears selected streams through overwrite and persists the reset first', async () => {
  let fixtureState;
  const destination = { async *write(_config, catalog, messages, onMessage) {
    assert.deepEqual(fixtureState.store.getConnectionState(fixtureState.connection.connectionId), [state('second')]);
    assert.deepEqual(catalog.streams.map(({ stream, sync_mode, destination_sync_mode }) =>
      [stream.name, stream.namespace, sync_mode, destination_sync_mode]), [['first', 'sales', 'full_refresh', 'overwrite']]);
    for await (const _ of messages) assert.fail('clear must send no records');
    await onMessage({ type: 'LOG', log: { level: 'INFO', message: 'Cleared' } });
  } };
  fixtureState = await fixture(destination);
  try {
    const result = await fixtureState.service.runClear(fixtureState.job);
    assert.equal(result.status, 'SUCCEEDED');
    assert.equal(result.recordsRead, 0);
  } finally { fixtureState.store.close(); }
});

test('keeps the reset when an overwrite clear emits an unexpected checkpoint', async () => {
  const f = await fixture({ async *write() { yield state('first'); } });
  try {
    await assert.rejects(f.service.runClear(f.job), /state without a source checkpoint/u);
    assert.deepEqual(f.store.getConnectionState(f.connection.connectionId), [state('second')]);
  } finally { f.store.close(); }
});

test('persists destination configuration updates during a clear', async () => {
  const f = await fixture({ async clear(_config, catalog, onMessage) {
    assert.equal(catalog.streams[0].stream.name, 'first');
    await onMessage({ type: 'CONTROL', control: { type: 'CONNECTOR_CONFIG', emitted_at: 1,
      connectorConfig: { config: { token: 'updated' } } } });
  } });
  try {
    assert.equal((await f.service.runClear(f.job)).status, 'SUCCEEDED');
    assert.deepEqual(f.store.getDestination(f.destination.destinationId).configuration, { token: 'updated' });
  } finally { f.store.close(); }
});

for (const failure of [false, true]) {
  test('redacts clear configuration updates' + (failure ? ' when persistence fails' : ''), async () => {
    const f = await fixture({
      spec: () => ({ ...spec(), connectionSpecification: { type: 'object',
        properties: { token: { type: 'string', airbyte_secret: true } } } }),
      async clear(_config, _catalog, onMessage) {
        await onMessage({ type: 'CONTROL', control: { type: 'CONNECTOR_CONFIG', emitted_at: 1,
          connectorConfig: { config: { token: 'rotated-secret' } } } });
        await onMessage({ type: 'LOG', log: { level: 'INFO', message: 'Token rotated-secret' } });
      },
    });
    try {
      f.store.updateDestinationConfiguration(f.destination.destinationId, { token: 'original-secret' });
      if (failure) {
        f.store.updateDestinationConfiguration = () => { throw new Error('Cannot save original-secret'); };
        await assert.rejects(f.service.runClear(f.job), /configuration update could not be saved/u);
        assert.equal(f.store.getDestination(f.destination.destinationId).configuration.token, 'original-secret');
      } else {
        assert.equal((await f.service.runClear(f.job)).status, 'SUCCEEDED');
        assert.equal(f.store.getDestination(f.destination.destinationId).configuration.token, 'rotated-secret');
      }
      const events = JSON.stringify(f.store.listJobEvents(f.job.jobId, 100, 0).data);
      assert.doesNotMatch(events, /original-secret|rotated-secret/u);
      assert.match(events, /\*{10}/u);
    } finally { f.store.close(); }
  });
}

test('rejects unexpected destination messages during clear', async () => {
  const f = await fixture({ async clear(_config, _catalog, onMessage) {
    await onMessage({ type: 'RECORD', record: { stream: 'first', data: {}, emitted_at: 1 } });
  } });
  try {
    await assert.rejects(f.service.runClear(f.job), /Destination emitted RECORD during clear/u);
  } finally { f.store.close(); }
});

test('keeps state intact when clear is unsupported or cancelled', async () => {
  const f = await fixture({ spec: () => ({ ...spec(), supported_destination_sync_modes: ['append'] }), async *write() {} });
  try {
    await assert.rejects(f.service.runClear(f.job), /must provide clear\(\) or support overwrite/u);
    const controller = new AbortController();
    const reason = new Error('Cancelled');
    controller.abort(reason);
    await assert.rejects(f.service.runClear(f.job, controller.signal), (error) => error === reason);
    assert.deepEqual(f.store.getConnectionState(f.connection.connectionId), [state('first'), state('second')]);
  } finally { f.store.close(); }
});

test('requires a full reset for legacy state', async () => {
  const f = await fixture({ async clear() {} });
  try {
    const legacy = [{ type: 'LEGACY', data: { cursor: 1 } }];
    f.store.saveConnectionState(f.connection.connectionId, legacy);
    await assert.rejects(f.service.runClear(f.job), /Selected stream reset requires per-stream state/u);
    assert.deepEqual(f.store.getConnectionState(f.connection.connectionId), legacy);
  } finally { f.store.close(); }
});

test('clears selected GLOBAL stream state while preserving other namespaces', async () => {
  const f = await fixture({ async clear() {} });
  try {
    const entries = [
      state('first').stream,
      state('second').stream,
      { stream_descriptor: { name: 'first', namespace: 'archive' }, stream_state: { id: 2 } },
    ];
    const global = { type: 'GLOBAL', global: { stream_states: entries } };
    f.store.saveConnectionState(f.connection.connectionId, [global]);
    assert.equal((await f.service.runClear(f.job)).status, 'SUCCEEDED');
    assert.deepEqual(f.store.getConnectionState(f.connection.connectionId), [
      { type: 'GLOBAL', global: { stream_states: entries.slice(1) } },
    ]);

    const shared = { type: 'GLOBAL', global: { shared_state: { cursor: 1 }, stream_states: entries } };
    f.store.saveConnectionState(f.connection.connectionId, [shared]);
    await assert.rejects(f.service.runClear(f.job), /without shared GLOBAL state/u);
    assert.deepEqual(f.store.getConnectionState(f.connection.connectionId), [shared]);
  } finally { f.store.close(); }
});
