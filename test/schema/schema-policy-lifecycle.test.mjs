import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { mergeSourceCatalogChanges } from '../../dist/control-plane/stream-config.js';

const base = () => ({ name: 'items', namespace: 'sales', supported_sync_modes: ['full_refresh', 'incremental'],
  source_defined_cursor: false, default_cursor_field: ['updated'], source_defined_primary_key: [['id']],
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, updated: { type: 'string', format: 'date-time' },
    alternate: { type: 'string' }, other: { type: 'integer' } }, required: ['id', 'updated'] } });
const config = (options = {}) => ({ streams: [{ name: 'items', namespace: 'sales', ...options }] });
const catalog = (stream) => ({ streams: [stream] });

test('reports breaking cursor and key changes for the configured sync mode', () => {
  const scenarios = [
    [{ source_defined_cursor: true }, { source_defined_cursor: false }, { syncMode: 'incremental_append' }, /Cursor management/u],
    [{ source_defined_cursor: true }, { default_cursor_field: ['alternate'] }, { syncMode: 'incremental_append' }, /Source cursor field/u],
    [{}, { remove: 'updated' }, { syncMode: 'incremental_append', cursorField: ['updated'] }, /Selected cursor field.*removed/u],
    [{}, { type: ['updated', 'integer'] }, { syncMode: 'incremental_append', cursorField: ['updated'] }, /Selected cursor field.*changed type/u],
    [{}, { required: ['id'] }, { syncMode: 'incremental_append', cursorField: ['updated'] }, /Cursor field.*no longer required/u],
    [{}, { source_defined_primary_key: [['other']] }, { syncMode: 'full_refresh_overwrite_deduped' }, /Source primary key/u],
    [{}, { remove: 'other' }, { syncMode: 'full_refresh_overwrite_deduped', primaryKey: [['other']] }, /Selected key field.*removed/u],
    [{}, { type: ['other', 'string'] }, { syncMode: 'full_refresh_overwrite_deduped', primaryKey: [['other']] }, /Selected key field.*changed type/u],
    [{}, { required: ['updated'] }, { syncMode: 'full_refresh_overwrite_deduped', primaryKey: [['id']] }, /Key field.*no longer required/u],
  ];
  for (const [before, change, options, expected] of scenarios) {
    const previous = { ...base(), ...before };
    const next = structuredClone(previous);
    if (change.remove) delete next.json_schema.properties[change.remove];
    if (change.type) next.json_schema.properties[change.type[0]] = { type: change.type[1] };
    if (change.required) next.json_schema.required = change.required;
    for (const key of ['source_defined_cursor', 'default_cursor_field', 'source_defined_primary_key']) {
      if (change[key] !== undefined) next[key] = change[key];
    }
    const result = mergeSourceCatalogChanges(config(options), catalog(previous), catalog(next));
    assert.match(result.breakingChanges[0] ?? '', expected, JSON.stringify([before, change, options]));
    assert.deepEqual(mergeSourceCatalogChanges(config({ ...options, selected: false }), catalog(previous), catalog(next)).breakingChanges, []);
  }
});

async function fixture(policy, selectFields = true) {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  let current = catalog(base());
  const reads = [];
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append'] });
  const check = () => ({ status: 'SUCCEEDED' });
  const sourceActor = { spec, check, discover: () => current, async *read(_config, selected) { reads.push(selected); } };
  const destinationActor = { spec, check, async *write(_config, _catalog, messages) { for await (const _ of messages) {} } };
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: sourceActor }, destinationConnectors: { fixture: destinationActor } });
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId, configuration: {},
      connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId, configuration: {},
      connector: { kind: 'registered', name: 'fixture' } });
    const connection = await service.createConnection({ sourceId: source.sourceId, destinationId: destination.destinationId,
      schedule: { scheduleType: 'manual' }, namespaceDefinition: 'source', schemaChangePolicy: policy,
      configurations: config({ syncMode: 'incremental_append', cursorField: ['updated'],
        ...(selectFields ? { selectedFields: [['id'], ['updated']] } : {}) }) });
    return { store, service, connection, reads, setCatalog(value) { current = value; }, start() {
      const job = store.createJob(connection.connectionId);
      assert.equal(store.claimNextJob().job.jobId, job.jobId);
      store.startJobAttempt(job.jobId, 1);
      return job;
    } };
  } catch (error) { store.close(); throw error; }
}

for (const policy of ['approve_changes', 'propagate_fields', 'propagate_all', 'stop_on_change']) {
  test(`applies field and stream additions under ${policy}`, async () => {
    const f = await fixture(policy);
    try {
      const next = base();
      next.json_schema.properties.note = { type: 'string' };
      const extra = { ...base(), name: 'events' };
      const discovered = { streams: [next, extra] };
      f.setCatalog(discovered);
      const job = f.start();
      if (policy === 'stop_on_change') {
        await assert.rejects(f.service.runSync(job, undefined, 1), /schema change policy/u);
        assert.equal(f.reads.length, 0);
      } else {
        await f.service.runSync(job, undefined, 1);
        assert.deepEqual(f.reads[0].streams.map((entry) => entry.stream.name), policy === 'propagate_all' ? ['items', 'events'] : ['items']);
      }
      const api = await f.service.getConnectionForApi(f.connection.connectionId);
      assert.equal(api.schemaChangesPending, policy === 'approve_changes' || policy === 'stop_on_change');
      if (api.schemaChangesPending) {
        assert.deepEqual(api.schemaChangeSummary.addedFields, ['sales.items.note']);
        assert.deepEqual(api.schemaChangeSummary.addedStreams, ['sales.events']);
        const updated = await f.service.updateConnection(f.connection.connectionId, { status: 'active',
          configurations: config({ syncMode: 'incremental_append', cursorField: ['updated'], selectedFields: [['id'], ['updated']] }) });
        assert.equal(updated.schemaChangesPending, false);
        assert.ok(updated.configurations.streams[0].selectedFields.some((path) => path[0] === 'note'));
      }
    } finally { f.store.close(); }
  });
}

test('pauses on a breaking cursor change and resumes after selecting a different cursor', async () => {
  const f = await fixture('propagate_all', false);
  try {
    const next = base();
    next.json_schema.properties.updated = { type: 'integer' };
    f.setCatalog(catalog(next));
    const job = f.start();
    await assert.rejects(f.service.runSync(job, undefined, 1), /breaking source schema change.*cursor field/iu);
    const paused = await f.service.getConnectionForApi(f.connection.connectionId);
    assert.equal(paused.status, 'inactive');
    assert.match(paused.schemaChangeSummary.breakingChanges[0], /changed type/u);
    await assert.rejects(f.service.updateConnection(f.connection.connectionId, { configurations: config({
      syncMode: 'incremental_append', cursorField: ['updated'],
    }) }), /changed type/u);
    const resumed = await f.service.updateConnection(f.connection.connectionId, { status: 'active', configurations: config({
      syncMode: 'incremental_append', cursorField: ['alternate'],
    }) });
    assert.equal(resumed.status, 'active');
    assert.equal(resumed.schemaChangesPending, false);
    f.store.failJob(job.jobId, 'Source schema changed');
    f.store.releaseJobClaim(job.jobId);
    const nextJob = f.start();
    await f.service.runSync(nextJob, undefined, 1);
    assert.deepEqual(f.reads[0].streams[0].cursor_field, ['alternate']);
  } finally { f.store.close(); }
});
