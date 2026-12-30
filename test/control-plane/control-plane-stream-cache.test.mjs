import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const specification = () => ({
  protocol_version: '0.19.0',
  connectionSpecification: { type: 'object', properties: { region: { type: 'string' } } },
  supported_destination_sync_modes: ['append'],
});

function fixture() {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const discoveries = [];
  const actor = {
    spec: specification,
    discover(config) {
      discoveries.push(config.region);
      return { streams: [{ name: config.region, json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] }] };
    },
  };
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    sourceConnectors: { fixture: actor }, destinationConnectors: { fixture: actor } });
  const source = (region) => store.createSource({ name: region, sourceType: 'fixture', workspaceId,
    configuration: { region }, connector: { kind: 'registered', name: 'fixture' } });
  const destination = () => store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
    configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
  return { store, service, source, destination, discoveries };
}

test('stream discovery evicts the least recently used result and refreshes expired entries', async (t) => {
  const f = fixture();
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  try {
    const sources = Array.from({ length: 513 }, (_, index) => f.source('region_' + index));
    const discover = (index) => f.service.getStreamProperties(sources[index].sourceId);
    for (let index = 0; index < 512; index++) await discover(index);
    await discover(0);
    await discover(512);
    await discover(0);
    assert.equal(f.discoveries.length, 513);
    await discover(1);
    assert.equal(f.discoveries.length, 514);
    assert.equal(f.discoveries.at(-1), 'region_1');
    now += 60_001;
    await discover(0);
    await discover(1);
    assert.deepEqual(f.discoveries.slice(-2), ['region_0', 'region_1']);
  } finally { f.store.close(); }
});

test('source and destination updates invalidate their matching discovery results', async () => {
  const f = fixture();
  try {
    const source = f.source('east');
    const destination = f.destination();
    const discover = (withDestination) => f.service.getStreamProperties(
      source.sourceId, withDestination ? destination.destinationId : undefined,
    );
    await discover(false);
    await discover(true);
    await f.service.patchDestination(destination.destinationId, { configuration: { region: 'west' } });
    await discover(false);
    await discover(true);
    assert.deepEqual(f.discoveries, ['east', 'east', 'east']);
    await f.service.patchSource(source.sourceId, { configuration: { region: 'north' } });
    assert.equal((await discover(false)).streams[0].streamName, 'north');
    assert.equal((await discover(true)).streams[0].streamName, 'north');
    assert.deepEqual(f.discoveries.slice(-2), ['north', 'north']);
    await f.service.getStreamProperties(source.sourceId, destination.destinationId, true);
    assert.equal(f.discoveries.length, 6);
  } finally { f.store.close(); }
});
