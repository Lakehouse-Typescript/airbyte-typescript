import assert from 'node:assert/strict';
import test from 'node:test';
import { buildConnectionConfiguration, compileFieldSelectionTransform, StreamConfigurationError }
  from '../../dist/control-plane/stream-config.js';
import { compileStreamMappers, StreamMapperError } from '../../dist/control-plane/stream-mappers.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { ControlPlaneService } from '../../dist/control-plane/service.js';

const stream = (namespace) => ({ name: 'items', ...(namespace === undefined ? {} : { namespace }),
  json_schema: { type: 'object', properties: { name: { type: 'string' }, private: { type: 'string' } } },
  supported_sync_modes: ['full_refresh'] });
const configured = (namespace) => ({ stream: stream(namespace), sync_mode: 'full_refresh', destination_sync_mode: 'append' });
const mapper = { name: 'field-renaming', config: { originalFieldName: 'name', newFieldName: 'label' } };
const record = (namespace) => ({ stream: 'items', ...(namespace === undefined ? {} : { namespace }),
  emitted_at: 1, data: { name: 'one', private: 'hidden' } });

test('field selection and mappers resolve an omitted namespace for a unique stream', () => {
  const configurations = { streams: [{ name: 'items', selectedFields: [['name']], mappers: [mapper] }] };
  const { catalog } = buildConnectionConfiguration(configurations, { streams: [stream('sales')] },
    { connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] });
  const select = compileFieldSelectionTransform(catalog, configurations);
  assert.deepEqual(select(record('sales')).data, { name: 'one' });
  // Saved catalogs may predate the mapper configuration.
  const plan = compileStreamMappers({ streams: [configured('sales')] }, configurations);
  assert.deepEqual(plan.transformRecord(record('sales')).data, { label: 'one', private: 'hidden' });
  assert.ok(plan.destinationCatalog.streams[0].stream.json_schema.properties.label);
});

test('unqualified ambiguous configurations fail and explicit null selects the unnamespaced stream', () => {
  const catalog = { streams: [configured(), configured('sales')] };
  const ambiguous = { streams: [{ name: 'items', selectedFields: [['name']], mappers: [mapper] }] };
  assert.throws(() => compileFieldSelectionTransform(catalog, ambiguous), StreamConfigurationError);
  assert.throws(() => compileStreamMappers(catalog, ambiguous), StreamMapperError);
  const explicit = { streams: [{ name: 'items', namespace: null, selectedFields: [['name']], mappers: [mapper] }] };
  const select = compileFieldSelectionTransform(catalog, explicit);
  const plan = compileStreamMappers(catalog, explicit);
  assert.deepEqual(select(record()).data, { name: 'one' });
  assert.deepEqual(select(record('sales')).data, record('sales').data);
  assert.deepEqual(plan.transformRecord(record()).data, { label: 'one', private: 'hidden' });
  assert.deepEqual(plan.transformRecord(record('sales')).data, record('sales').data);
});

test('field selection preserves special JSON property names at every depth', () => {
  const schema = JSON.parse('{"type":"object","properties":{"__proto__":{"type":"string"},'
    + '"nested":{"type":"object","properties":{"__proto__":{"type":"integer"},"hidden":{"type":"string"}}}}}');
  const configurations = { streams: [{ name: 'items', selectedFields: [['__proto__'], ['nested', '__proto__']] }] };
  const { catalog } = buildConnectionConfiguration(configurations, { streams: [{ ...stream(), json_schema: schema }] },
    { connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] });
  const data = JSON.parse('{"__proto__":"value","nested":{"__proto__":7,"hidden":"omit"}}');
  const selected = compileFieldSelectionTransform(catalog, configurations)({ ...record(), data }).data;
  assert.deepEqual(selected, JSON.parse('{"__proto__":"value","nested":{"__proto__":7}}'));
  assert.equal(Object.getPrototypeOf(selected), Object.prototype);
  assert.ok(Object.hasOwn(catalog.streams[0].stream.json_schema.properties, '__proto__'));
  assert.ok(Object.hasOwn(catalog.streams[0].stream.json_schema.properties.nested.properties, '__proto__'));
});

test('field selection retains cursor and key fields when the sync mode requires them', () => {
  const sourceStream = { ...stream(), supported_sync_modes: ['full_refresh', 'incremental'],
    source_defined_cursor: true, default_cursor_field: ['private'], source_defined_primary_key: [['name']] };
  const build = (syncMode, selectedFields) => buildConnectionConfiguration({
    streams: [{ name: 'items', syncMode, selectedFields }],
  }, { streams: [sourceStream] }, { connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append', 'append_dedup'] });
  assert.throws(() => build('incremental_append', [['name']]), /include cursor field private/u);
  assert.doesNotThrow(() => build('incremental_append', [['private']]));
  assert.throws(() => build('incremental_deduped_history', [['private']]), /include primary key name/u);
  assert.doesNotThrow(() => build('incremental_deduped_history', [['name'], ['private']]));
  assert.doesNotThrow(() => build('full_refresh_append', [['name']]));
});

test('connection sync applies selection and mapping to a uniquely named stream', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
    const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
      supported_destination_sync_modes: ['append'] });
    const check = () => ({ status: 'SUCCEEDED' });
    const sourceActor = { spec, check, discover: () => ({ streams: [stream('sales')] }),
      async *read() { yield { type: 'RECORD', record: record('sales') }; } };
    const received = [];
    const destinationActor = { spec, check, async *write(_config, catalog, messages) {
      assert.ok(catalog.streams[0].stream.json_schema.properties.label);
      for await (const message of messages) if (message.type === 'RECORD') received.push(message.record.data);
    } };
    const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm',
      sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      schedule: { scheduleType: 'manual' },
      configurations: { streams: [{ name: 'items', selectedFields: [['name']], mappers: [mapper] }] } });
    store.createJob(connection.connectionId);
    const { job } = store.claimNextJob();
    store.startJobAttempt(job.jobId, 1);
    await service.runSync(job, undefined, 1);
    assert.deepEqual(received, [{ label: 'one' }]);
  } finally { store.close(); }
});
