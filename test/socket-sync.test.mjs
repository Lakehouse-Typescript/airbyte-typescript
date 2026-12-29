import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { ControlPlaneService } from '../dist/control-plane/service.js';
import { runLocalSync } from '../dist/engine/sync.js';
import { SqliteControlPlaneStore } from '../dist/control-plane/sqlite-store.js';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../dist/runtime/process-actor.js';

const fixture = fileURLToPath(new URL('./fixtures/socket-connector.mjs', import.meta.url));
const spec = {
  protocol_version: '0.19.0',
  connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'],
};
const ipc = { dataChannel: {
  version: '1', supportedSerialization: ['JSONL'], supportedTransport: ['STDIO', 'SOCKET'],
} };

test('socket checkpoints distinguish an omitted count from an explicit zero', async () => {
  const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
  const actor = { spec: () => spec, check: () => ({ status: 'SUCCEEDED' }), connectorIPCOptions: ipc };
  for (const [sourceStats, destinationStats, expected] of [
    [undefined, { recordCount: 2 }, 2],
    [undefined, { rejectedRecordCount: 1 }, 0],
    [{ recordCount: 2 }, undefined, 2],
    [{ recordCount: 2 }, { recordCount: 2, rejectedRecordCount: 1 }, 1],
    [{ recordCount: 0 }, { recordCount: 0 }, 0],
    [{ recordCount: 0 }, { recordCount: 1 }, /destinationStats.recordCount/u],
    [{ recordCount: 2 }, { recordCount: 1 }, /destinationStats.recordCount/u],
    [{ recordCount: 0.5 }, undefined, /sourceStats.recordCount/u],
    [undefined, { recordCount: 2, rejectedRecordCount: 3 }, /destinationStats.rejectedRecordCount/u],
  ]) {
    const source = { ...actor, discover: () => ({ streams: [stream] }),
      async *read(_config, _catalog, _states, _signal, channel) {
        assert.equal(channel.medium, 'SOCKET');
        yield { type: 'STATE', state: { type: 'STREAM', stream: {
          stream_descriptor: { name: 'items' }, stream_state: { offset: 2 },
        }, ...(sourceStats && { sourceStats }) } };
      } };
    const destination = { ...actor, async *write(_config, _catalog, messages) {
      for await (const message of messages) yield { ...message.state, ...(destinationStats && { destinationStats }) };
    } };
    const saved = [];
    const sync = runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
      stateStore: { load: async () => undefined, save: async (states) => saved.push(states) } });
    if (expected instanceof RegExp) {
      await assert.rejects(sync, expected);
      assert.deepEqual(saved, []);
    } else {
      const result = await sync;
      assert.equal(result.recordsCommitted, expected);
      assert.equal(result.recordsRejected, destinationStats?.rejectedRecordCount ?? 0);
      assert.equal(saved.length, 1);
    }
  }
});

test('partial selection reports when a shared STDIO channel is unavailable', async () => {
  const streams = ['items', 'other'].map((name) => ({
    name, json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'],
  }));
  const socketOnly = { dataChannel: {
    version: '1', supportedSerialization: ['JSONL'], supportedTransport: ['SOCKET'],
  } };
  const check = () => ({ status: 'SUCCEEDED' });
  const source = { spec: () => spec, check, connectorIPCOptions: socketOnly,
    discover: () => ({ streams }), async *read() { throw new Error('Unexpected read'); } };
  const destination = { spec: () => spec, check, connectorIPCOptions: socketOnly,
    async *write() { throw new Error('Unexpected write'); } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
    catalog: { streams: [{ stream: streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append' }] },
  }), /Partial stream selection requires a shared STDIO JSONL data channel/u);
});

for (const scenario of [
  { name: 'unchanged streams use sockets', options: {}, medium: 'SOCKET', stream: 'items', fields: ['id', 'name'] },
  { name: 'renamed streams use STDIO', options: { prefix: 'out_' }, medium: 'STDIO', stream: 'out_items', fields: ['id', 'name'] },
  { name: 'unchanged namespaces use sockets', namespace: 'sales', options: {}, medium: 'SOCKET',
    stream: 'items', outputNamespace: 'sales', fields: ['id', 'name'] },
  { name: 'changed namespaces use STDIO', namespace: 'sales', options: { namespaceDefinition: 'destination' },
    medium: 'STDIO', stream: 'items', outputNamespace: null, fields: ['id', 'name'] },
  { name: 'socket checkpoints can omit source statistics', env: { FIXTURE_OMIT_SOURCE_STATS: '1' },
    options: {}, medium: 'SOCKET', stream: 'items', fields: ['id', 'name'], read: 0, passed: 0 },
  { name: 'socket syncs can finish without checkpoints', env: { FIXTURE_OMIT_STATE: '1' },
    options: {}, medium: 'SOCKET', stream: 'items', fields: ['id', 'name'], read: 0, passed: 0, committed: 0, checkpoints: 0 },
  { name: 'selected fields use STDIO', options: { configurations: {
    streams: [{ name: 'items', selectedFields: [['id']] }],
  } }, medium: 'STDIO', stream: 'items', fields: ['id'] },
  { name: 'partial selections filter unexpected records through STDIO', env: { FIXTURE_EXTRA_STREAM: '1' },
    options: { configurations: { streams: [{ name: 'items' }, { name: 'other', selected: false }] } },
    medium: 'STDIO', stream: 'items', fields: ['id', 'name'], read: 3 },
]) {
  test(scenario.name, { timeout: 20_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-socket-test-'));
    const output = join(directory, 'received.json');
    const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
    try {
      const workspaceId = store.getDefaultWorkspace().workspaceId;
      const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
        configuration: {}, connector: { kind: 'registered', name: 'fixture' } });
      const command = { command: process.execPath, args: [fixture],
        env: { FIXTURE_OUTPUT: output, ...scenario.env,
          ...(scenario.namespace ? { FIXTURE_NAMESPACE: scenario.namespace } : {}) } };
      const service = new ControlPlaneService(store, {
        dataDirectory: directory, socketCount: 2,
        sourceConnectors: { fixture: new ProcessAirbyteSource(command, spec, ipc) },
        destinationConnectors: { fixture: new ProcessAirbyteDestination(command, spec, ipc) },
      });
      const connection = await service.createConnection({
        sourceId: source.sourceId, destinationId: destination.destinationId,
        schedule: { scheduleType: 'manual' }, namespaceDefinition: 'source', ...scenario.options,
      });
      store.createJob(connection.connectionId);
      const { job } = store.claimNextJob();
      store.startJobAttempt(job.jobId, 1);
      const result = await service.runSync(job, undefined, 1);
      const received = JSON.parse(await readFile(output, 'utf8'));
      assert.equal(received.medium, scenario.medium);
      assert.equal(received.records.length, 2);
      for (const record of received.records) {
        assert.equal(record.stream, scenario.stream);
        assert.equal(record.namespace ?? null, scenario.outputNamespace ?? null);
        assert.deepEqual(Object.keys(record.data).sort(), [...scenario.fields].sort());
      }
      assert.equal(result.recordsRead, scenario.read ?? 2);
      assert.equal(result.recordsPassedToDestination, scenario.passed ?? 2);
      assert.equal(result.recordsCommitted, scenario.committed ?? 2);
      assert.equal(result.checkpointsCommitted, scenario.checkpoints ?? 1);
      assert.equal(result.recordCountsScope, scenario.medium === 'SOCKET' ? 'checkpointed' : undefined);
      if (scenario.checkpoints !== 0) {
        assert.equal(store.getConnectionState(connection.connectionId)[0].stream.stream_state.offset, 2);
      }
    } finally {
      store.close();
      await rm(directory, { recursive: true, force: true });
    }
  });
}
