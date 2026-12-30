import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { JsonlFileDestination, JsonlFileSource } from '../../dist/connectors/jsonl-file.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';
import { ConfigurationError } from '../../dist/core/errors.js';
import { runLocalSync, SyncAttemptError, validateConfiguredCatalog } from '../../dist/engine/sync.js';
import { isAirbyteMessage } from '../../dist/protocol/messages.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';

const stream = {
  name: 'items',
  json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
  supported_sync_modes: ['full_refresh'],
};
const spec = () => ({
  protocol_version: '0.19.0',
  connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'],
});
const check = () => ({ status: 'SUCCEEDED' });
const record = (id) => ({
  type: 'RECORD',
  record: { stream: 'items', data: { id }, emitted_at: 1 },
});
const state = (offset) => ({
  type: 'STATE',
  state: {
    type: 'STREAM',
    stream: { stream_descriptor: { name: 'items' }, stream_state: { offset } },
  },
});
const streamStatus = (stream_descriptor, status) => ({
  type: 'TRACE', trace: { type: 'STREAM_STATUS', emitted_at: 1, stream_status: { stream_descriptor, status } },
});
function source(messages) {
  return {
    spec,
    check,
    discover: () => ({ streams: [stream] }),
    async *read() { yield* messages; },
  };
}
function destination(write) {
  return { spec, check, write };
}
const options = (source, destination) => ({
  source, destination, sourceConfig: {}, destinationConfig: {},
});

test('counts a record as passed when the destination fails on that record', async () => {
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'RECORD') throw new Error('write failed');
    }
  });
  await assert.rejects(runLocalSync(options(source([record(1)]), target)), (error) => {
    assert.ok(error instanceof SyncAttemptError);
    assert.equal(error.progress.recordsRead, 1);
    assert.equal(error.progress.recordsPassedToDestination, 1);
    assert.equal(error.progress.recordsCommitted, 0);
    return true;
  });
});

test('signals early termination before asking a source to close', async () => {
  let aborted;
  const input = source([]);
  input.read = async function* (_config, _catalog, _state, signal) {
    try {
      yield record(1);
    } finally {
      aborted = signal.aborted;
    }
  };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'RECORD') {
        throw new Error('sink closed');
      }
    }
  });
  await assert.rejects(runLocalSync(options(input, target)), /sink closed/u);
  assert.equal(aborted, true);
});

test('persists only checkpoints acknowledged by the destination', async () => {
  const saved = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'STATE') {
        if (message.state.stream.stream_state.offset === 2) throw new Error('write failed');
        yield message.state;
      }
    }
  });
  await assert.rejects(runLocalSync({
    ...options(source([record(1), state(1), record(2), state(2)]), target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(structuredClone(states)) },
  }), SyncAttemptError);
  assert.equal(saved.length, 1);
  assert.equal(saved[0][0].stream.stream_state.offset, 1);
});

test('rejects mixed or incomplete saved states before starting a sync', async () => {
  let started = false;
  const actor = { ...source([]), async *read() { started = true; } };
  const target = destination(async function* () { started = true; });
  const global = { type: 'GLOBAL', global: { stream_states: [] } };
  const legacy = { type: 'LEGACY', data: { offset: 2 } };
  for (const states of [[state(1).state, global], [legacy, state(1).state], [{ type: 'GLOBAL' }]]) {
    let saved = false;
    await assert.rejects(runLocalSync({ ...options(actor, target),
      stateStore: { load: async () => states, save: async () => { saved = true; } },
    }), /Saved state/u);
    assert.equal(started, false);
    assert.equal(saved, false);
  }
});

test('preserves saved checkpoints when a source changes checkpoint types', async () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const other = { ...incremental, name: 'other' };
  const catalog = { streams: [incremental, other].map((stream) => ({ stream,
    sync_mode: 'incremental', destination_sync_mode: 'append' })) };
  const streamStates = [state(1).state, { type: 'STREAM', stream: {
    stream_descriptor: { name: 'other' }, stream_state: { offset: 2 },
  } }];
  const global = { type: 'GLOBAL', global: { shared_state: { cursor: 3 },
    stream_states: streamStates.map((entry) => entry.stream) } };
  const legacy = { type: 'LEGACY', data: { cursor: 4 } };
  const snapshots = [streamStates, [global], [legacy]];
  const nextStates = [state(5).state, global, legacy];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  });
  for (const [index, snapshot] of snapshots.entries()) {
    for (const [nextIndex, next] of nextStates.entries()) {
      if (index === nextIndex) continue;
      const saved = [];
      const actor = { ...source([{ type: 'STATE', state: next }]), discover: () => ({ streams: [incremental, other] }) };
      await assert.rejects(runLocalSync({ ...options(actor, target), catalog,
        stateStore: { load: async () => snapshot, save: async (states) => saved.push(states) },
      }), (error) => error instanceof SyncAttemptError && error.failureType === 'config_error'
        && /Reset all connection state/u.test(error.message));
      assert.deepEqual(saved, []);
    }
  }

  const saved = [];
  const actor = { ...source([state(5)]), discover: () => ({ streams: [incremental, other] }) };
  await runLocalSync({ ...options(actor, target), catalog,
    stateResetStreams: [{ name: 'items' }, { name: 'other' }],
    stateStore: { load: async () => [global], save: async (states) => saved.push(states) },
  });
  assert.deepEqual(saved, [[], [state(5).state]]);
});

test('starts without saved state when checkpoints contain no data', async () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [{ stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const actor = { ...source([]), discover: () => ({ streams: [incremental] }),
    async *read(_config, _catalog, states) {
      assert.equal(states, undefined);
      yield record(1);
      yield state(1);
    } };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  });
  for (const empty of [{ type: 'LEGACY' }, { type: 'LEGACY', data: null }, {},
    { type: 'GLOBAL', global: { shared_state: null, stream_states: [] } },
    { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: null } }]) {
    const saved = [];
    const result = await runLocalSync({ ...options(actor, target), catalog,
      stateStore: { load: async () => [empty], save: async (states) => saved.push(states) },
    });
    assert.equal(result.recordsCommitted, 1);
    assert.deepEqual(saved, [[state(1).state]]);
  }
});

test('resets shared global state only when every stream is selected', async () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const other = { ...incremental, name: 'other' };
  const catalog = { streams: [incremental, other].map((stream) => ({ stream,
    sync_mode: 'incremental', destination_sync_mode: 'append' })) };
  const global = { type: 'GLOBAL', global: { shared_state: { cursor: 10 }, stream_states: [
    { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } },
    { stream_descriptor: { name: 'other' }, stream_state: { offset: 2 } },
  ] } };
  let received;
  const actor = { spec, check, discover: () => ({ streams: [incremental, other] }),
    async *read(_config, _catalog, states) { received = states; } };
  const target = destination(async function* (_config, _catalog, messages) { for await (const _ of messages) {} });
  const saved = [];
  const syncOptions = { ...options(actor, target), catalog,
    stateStore: { load: async () => [global], save: async (states) => saved.push(states) } };
  await assert.rejects(runLocalSync({ ...syncOptions, stateResetStreams: [{ name: 'items' }] }),
    /shared GLOBAL state/u);
  assert.deepEqual(saved, []);
  await runLocalSync({ ...syncOptions, stateResetStreams: [{ name: 'items' }, { name: 'other' }] });
  assert.equal(received, undefined);
  assert.deepEqual(saved, [[]]);
  const withoutShared = { ...global, global: { stream_states: global.global.stream_states } };
  await runLocalSync({ ...syncOptions, stateResetStreams: [{ name: 'items' }],
    stateStore: { load: async () => [withoutShared], save: async (states) => saved.push(states) } });
  assert.equal(received[0].global.stream_states[0].stream_state, null);
  assert.deepEqual(received[0].global.stream_states[1].stream_state, { offset: 2 });
});

test('a selected refresh cannot reset shared state for an unselected full-refresh stream', async () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const other = { ...stream, name: 'other', is_resumable: true };
  const catalog = { streams: [
    { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
    { stream: other, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
  ] };
  let started = false;
  const actor = { ...source([]), discover: () => ({ streams: [incremental, other] }),
    async *read() { started = true; } };
  const target = destination(async function* () { started = true; });
  for (const checkpoint of [
    { type: 'GLOBAL', global: { shared_state: { cursor: 10 }, stream_states: [] } },
    { type: 'LEGACY', data: { cursor: 10 } },
  ]) {
    await assert.rejects(runLocalSync({ ...options(actor, target), catalog, stateResetStreams: [{ name: 'items' }],
      stateStore: { load: async () => [checkpoint], save: async () => { throw new Error('Unexpected state reset'); } },
    }), /shared GLOBAL state|Selected stream (refresh|reset) requires/u);
  }
  assert.equal(started, false);
});

test('ignores records and checkpoints for unselected streams', async () => {
  const otherRecord = { type: 'RECORD', record: { stream: 'other', data: { id: 9 }, emitted_at: 1 } };
  const otherState = { type: 'STATE', state: { type: 'STREAM',
    stream: { stream_descriptor: { name: 'other' }, stream_state: { offset: 9 } } } };
  const received = [];
  const saved = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      received.push(message);
      if (message.type === 'STATE') yield message.state;
    }
  });
  const result = await runLocalSync({ ...options(source([otherRecord, otherState, record(1), state(1)]), target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(structuredClone(states)) } });
  assert.deepEqual(received.map((message) => message.type), ['RECORD', 'STATE']);
  assert.equal(saved.length, 1);
  assert.equal(saved[0][0].stream.stream_descriptor.name, 'items');
  assert.equal(result.recordsRead, 2);
  assert.equal(result.recordsCommitted, 1);
});

test('rejects changed or reordered acknowledgements', async () => {
  for (const replacement of [state(2).state, state(99).state]) {
    const target = destination(async function* (_config, _catalog, messages) {
      for await (const message of messages) {
        if (message.type === 'STATE') yield replacement;
      }
    });
    await assert.rejects(runLocalSync(options(source([record(1), state(1), state(2)]), target)), SyncAttemptError);
  }
});

test('rejects acknowledgements that mutate the source checkpoint in place', async () => {
  const saved = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'STATE') {
        message.state.stream.stream_state.offset = 999;
        yield message.state;
      }
    }
  });
  await assert.rejects(runLocalSync({
    ...options(source([record(1), state(1)]), target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
  }), /Destination returned a state different from the source checkpoint/u);
  assert.deepEqual(saved, []);
});

test('protects checkpoints from source message observers', async () => {
  const saved = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'STATE') yield message.state;
    }
  });
  await runLocalSync({
    ...options(source([record(1), state(1)]), target),
    onMessage: ({ actor, message }) => {
      if (actor === 'source' && message.type === 'STATE') message.state.stream.stream_state.offset = 999;
    },
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
  });
  assert.equal(saved[0][0].stream.stream_state.offset, 1);
});

test('keeps source records isolated from message observers', async () => {
  const input = record(1);
  const received = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'RECORD') received.push(message.record.data.id);
  });
  await runLocalSync({ ...options(source([input]), target),
    onMessage: ({ message }) => {
      if (message.type === 'RECORD') message.record.data.id = 999;
    },
  });
  assert.deepEqual(received, [1]);
  assert.equal(input.record.data.id, 1);
});

test('preserves records when a source reuses its message object', async () => {
  const actor = { ...source([]), async *read() {
    const message = record(1);
    yield message;
    message.record.data.id = 2;
    yield message;
    message.record.data.id = 3;
    yield state(2);
  } };
  const buffered = [];
  const target = destination(async function* (_config, _catalog, messages) {
    let checkpoint;
    for await (const message of messages) {
      if (message.type === 'RECORD') buffered.push(message.record);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    if (checkpoint) yield checkpoint;
  });
  await runLocalSync(options(actor, target));
  assert.deepEqual(buffered.map((entry) => entry.data.id), [1, 2]);
});

test('tracks source checkpoints when a transform changes record identity in place', async () => {
  const input = record(1);
  const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const destinationCatalog = { streams: [{ ...catalog.streams[0], stream: { ...stream, name: 'out_items' } }] };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'RECORD') assert.equal(message.record.stream, 'out_items');
      if (message.type === 'STATE') {
        yield message.state;
        throw new Error('Stopped after checkpoint');
      }
    }
  });
  await assert.rejects(runLocalSync({ ...options(source([input, state(1)]), target), catalog, destinationCatalog,
    transformRecord: (record) => { record.stream = 'out_items'; record.data.id = 2; return record; },
  }), (error) => error instanceof SyncAttemptError && error.progress.recordsCommitted === 1);
  assert.deepEqual(input, record(1));
});

test('an incomplete source stops at the last acknowledged checkpoint even if an observer edits the trace', async () => {
  const saved = [];
  const observed = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  });
  const input = [record(1), state(1), record(2), streamStatus({ name: 'items', namespace: null }, 'INCOMPLETE'), state(2)];
  await assert.rejects(runLocalSync({ ...options(source(input), target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
    onMessage: ({ actor, message }) => {
      if (message.type !== 'TRACE') return;
      observed.push([actor, message.trace.stream_status.status]);
      message.trace.stream_status.status = 'COMPLETE';
    },
  }), (error) => error instanceof SyncAttemptError && /Source.*INCOMPLETE.*items/u.test(error.message)
    && error.progress.checkpointsCommitted === 1 && error.progress.recordsCommitted === 1);
  assert.deepEqual(observed, [['source', 'INCOMPLETE']]);
  assert.deepEqual(saved, [[state(1).state]]);
});

test('destination INCOMPLETE uses the routed name and namespace and blocks later acknowledgements', async () => {
  const saved = [];
  const output = { ...stream, name: 'out_items', namespace: 'target' };
  const destinationCatalog = { streams: [{ stream: output, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const target = destination(async function* (_config, _catalog, messages, onMessage) {
    for await (const message of messages) {
      if (message.type !== 'STATE') continue;
      await onMessage(streamStatus({ name: 'out_items', namespace: 'other' }, 'INCOMPLETE'));
      await onMessage(streamStatus(message.state.stream.stream_descriptor, 'INCOMPLETE'));
      yield message.state;
    }
  });
  await assert.rejects(runLocalSync({ ...options(source([record(1), state(1)]), target), destinationCatalog,
    transformRecord: (record) => ({ ...record, stream: output.name, namespace: output.namespace }),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
  }), /Destination.*INCOMPLETE.*target.*out_items/u);
  assert.deepEqual(saved, []);
});

test('a destination cannot swallow a failed stream status and then commit or finish successfully', async () => {
  for (const acknowledge of [true, false]) {
    const saved = [];
    const target = destination(async function* (_config, _catalog, messages, onMessage) {
      for await (const _ of messages) {}
      await onMessage(streamStatus({ name: 'items' }, 'INCOMPLETE')).catch(() => {});
      if (acknowledge) yield state(1).state;
    });
    await assert.rejects(runLocalSync({
      ...options(source(acknowledge ? [record(1), state(1)] : []), target),
      stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
    }), /Destination.*INCOMPLETE.*items/u);
    assert.deepEqual(saved, []);
  }
});

test('normal progress and an incomplete deselected namespace remain observable without failing a sync', async () => {
  const statuses = ['STARTED', 'RUNNING', 'COMPLETE'].map((status) => streamStatus({ name: 'items' }, status));
  statuses.push(streamStatus({ name: 'items', namespace: 'other' }, 'INCOMPLETE'));
  const actor = { ...source(statuses), discover: () => ({ streams: [stream, { ...stream, namespace: 'other' }] }) };
  const target = destination(async function* (_config, _catalog, messages, onMessage) {
    for await (const _ of messages) {}
    for (const status of statuses) await onMessage(status);
  });
  const observed = [];
  const result = await runLocalSync({ ...options(actor, target),
    catalog: { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] },
    onMessage: ({ message }) => observed.push(message),
  });
  assert.equal(result.status, 'SUCCEEDED');
  assert.deepEqual(observed, [...statuses, ...statuses]);
});

test('keeps error traces authoritative when observers modify messages', async () => {
  const trace = { type: 'TRACE', trace: { type: 'ERROR', emitted_at: 1, error: { message: 'source failed' } } };
  const target = destination(async function* (_config, _catalog, messages) { for await (const _ of messages) {} });
  await assert.rejects(runLocalSync({ ...options(source([trace]), target),
    onMessage: ({ message }) => {
      if (message.type === 'TRACE') message.trace.type = 'ANALYTICS';
    },
  }), /source failed/u);

  const failingTarget = destination(async function* (_config, _catalog, messages, onMessage) {
    for await (const _ of messages) {}
    await onMessage(trace);
  });
  await assert.rejects(runLocalSync({ ...options(source([]), failingTarget),
    onMessage: ({ message }) => {
      if (message.type === 'TRACE') message.trace.type = 'ANALYTICS';
    },
  }), /source failed/u);
});

test('isolates connector configuration updates from observers', async () => {
  const control = (config) => ({ type: 'CONTROL', control: { type: 'CONNECTOR_CONFIG', emitted_at: 1,
    connectorConfig: { config } } });
  const updates = [];
  const target = destination(async function* (_config, _catalog, messages, onMessage) {
    for await (const _ of messages) {}
    await onMessage(control({ first: 1 }));
    await onMessage(control({ second: 2 }));
  });
  await runLocalSync({ ...options(source([control({ first: 1 }), control({ second: 2 })]), target),
    onMessage: ({ message }) => {
      if (message.type === 'CONTROL') message.control.connectorConfig.config.first = 999;
    },
    onControlMessage: ({ actor, configuration }) => {
      updates.push({ actor, configuration: structuredClone(configuration) });
      configuration.first = 888;
    },
  });
  assert.deepEqual(updates, [
    { actor: 'source', configuration: { first: 1 } },
    { actor: 'source', configuration: { first: 1, second: 2 } },
    { actor: 'destination', configuration: { first: 1 } },
    { actor: 'destination', configuration: { first: 1, second: 2 } },
  ]);
});

test('isolates deferred destination checkpoints from reused source objects', async () => {
  const actor = { ...source([]), async *read() {
    const message = state(1);
    yield message;
    message.state.stream.stream_state.offset = 2;
    yield message;
    message.state.stream.stream_state.offset = 3;
  } };
  const target = destination(async function* (_config, _catalog, messages) {
    const deferred = [];
    for await (const message of messages) if (message.type === 'STATE') deferred.push(message.state);
    yield* deferred;
  });
  const saved = [];
  await runLocalSync({ ...options(actor, target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(structuredClone(states)) },
  });
  assert.deepEqual(saved.map((states) => states[0].stream.stream_state.offset), [1, 2]);
});

test('keeps acknowledged checkpoints isolated from destination observers', async () => {
  const other = { ...stream, name: 'other' };
  const otherState = { type: 'STATE', state: { type: 'STREAM',
    stream: { stream_descriptor: { name: 'other' }, stream_state: { offset: 2 } } } };
  const actor = { ...source([state(1), otherState]), discover: () => ({ streams: [stream, other] }) };
  const saved = [];
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  });
  await runLocalSync({
    ...options(actor, target),
    onMessage: ({ actor, message }) => {
      if (actor === 'destination' && message.type === 'STATE' && message.state.stream.stream_descriptor.name === 'items') {
        message.state.stream.stream_state.offset = 999;
      }
    },
    stateStore: { load: async () => undefined, save: async (states) => saved.push(structuredClone(states)) },
  });
  assert.equal(saved[1].find((entry) => entry.stream.stream_descriptor.name === 'items').stream.stream_state.offset, 1);
});

test('checkpoint progress includes a successful save even when its observer fails', async () => {
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  });
  for (const failSave of [false, true]) {
    const saved = [];
    await assert.rejects(runLocalSync({ ...options(source([record(1), state(1)]), target),
      stateStore: { load: async () => undefined, save: async (states) => {
        if (failSave) throw new Error('save failed');
        saved.push(states);
      } },
      onMessage: ({ actor }) => { if (actor === 'destination') throw new Error('observer failed'); },
    }), (error) => error instanceof SyncAttemptError && error.message === (failSave ? 'save failed' : 'observer failed')
      && error.progress.checkpointsCommitted === saved.length);
    assert.deepEqual(saved, failSave ? [] : [[state(1).state]]);
  }
});

test('accepts destination statistics on an unchanged checkpoint', async () => {
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'STATE') yield { ...message.state, destinationStats: { recordCount: 1 } };
    }
  });
  const saved = [];
  const result = await runLocalSync({
    ...options(source([record(1), state(1)]), target),
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
  });
  assert.equal(result.recordsCommitted, 1);
  assert.equal(saved[0][0].destinationStats.recordCount, 1);
});

test('a short acknowledgement leaves the previous incremental checkpoint ready for replay', async () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const actor = { ...source([]), discover: () => ({ streams: [incremental] }),
    async *read(_config, _catalog, states) {
      const offset = states?.[0].stream.stream_state.offset ?? 0;
      for (let id = offset + 1; id <= 3; id++) {
        yield record(id);
        if (id === 1 || id === 3) yield state(id);
      }
    } };
  let saved;
  const stateStore = { load: async () => saved, save: async (states) => { saved = states; } };
  const deliveries = [];
  const target = destination(async function* (_config, _catalog, messages) {
    const ids = [];
    deliveries.push(ids);
    let count = 0;
    for await (const message of messages) {
      if (message.type === 'RECORD') {
        if (deliveries.length === 1 && message.record.data.id === 3) continue;
        ids.push(message.record.data.id);
        count++;
      } else if (message.type === 'STATE') {
        yield { ...message.state, destinationStats: { recordCount: count } };
        count = 0;
      }
    }
  });
  const sync = { ...options(actor, target), stateStore };
  await assert.rejects(runLocalSync(sync), (error) => error instanceof SyncAttemptError
    && /destinationStats.recordCount.*1.*expected 2/u.test(error.message)
    && error.progress.recordsCommitted === 1 && error.progress.recordsRejected === 0
    && error.progress.checkpointsCommitted === 1);
  assert.equal(saved[0].stream.stream_state.offset, 1);
  const result = await runLocalSync({ ...sync, attemptNumber: 2 });
  assert.deepEqual(deliveries, [[1, 2], [2, 3]]);
  assert.equal(result.recordsCommitted, 2);
  assert.equal(saved[0].stream.stream_state.offset, 3);
});

test('checks destination counts before saving stream, global and legacy checkpoints', async () => {
  for (const checkpoint of [state(1).state, { type: 'GLOBAL', global: { stream_states: [] } },
    { type: 'LEGACY', data: { offset: 1 } }]) {
    for (const stats of [
      { recordCount: 2 }, { recordCount: -1 }, { recordCount: 0.5 }, { recordCount: 2 ** 53 },
      { rejectedRecordCount: -1 }, { rejectedRecordCount: 0.5 }, { rejectedRecordCount: 2 },
      { recordCount: 1, rejectedRecordCount: 2 },
    ]) {
      const target = destination(async function* (_config, _catalog, messages) {
        for await (const message of messages) {
          if (message.type === 'STATE') yield { ...message.state, destinationStats: stats };
        }
      });
      const saved = [];
      await assert.rejects(runLocalSync({
        ...options(source([record(1), { type: 'STATE', state: checkpoint }]), target),
        stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
      }), (error) => error instanceof SyncAttemptError && /destinationStats/u.test(error.message)
        && error.progress.recordsCommitted === 0 && error.progress.recordsRejected === 0);
      assert.deepEqual(saved, []);
    }
  }
});

test('subtracts rejected records from reported and inferred checkpoint counts', async () => {
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type !== 'STATE') continue;
      const stats = message.state.stream.stream_state.offset === 3
        ? { recordCount: 3, rejectedRecordCount: 1 }
        : { rejectedRecordCount: 1 };
      yield { ...message.state, destinationStats: stats };
    }
  });
  const result = await runLocalSync({
    ...options(source([record(1), record(2), record(3), state(3),
      record(4), record(5), record(6), state(6)]), target),
  });
  assert.equal(result.recordsRead, 6);
  assert.equal(result.recordsPassedToDestination, 6);
  assert.equal(result.recordsCommitted, 4);
  assert.equal(result.recordsRejected, 2);
});

test('counts records after transforms when the source reports its original count', async () => {
  const checkpoint = state(2);
  checkpoint.state.sourceStats = { recordCount: 2 };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'STATE') yield message.state;
    }
  });
  const result = await runLocalSync({
    ...options(source([record(1), record(2), checkpoint]), target),
    transformRecord: (record) => record.data.id === 2 ? undefined : record,
  });
  assert.equal(result.recordsRead, 2);
  assert.equal(result.recordsPassedToDestination, 1);
  assert.equal(result.recordsCommitted, 1);
});

test('validates sync modes against discovery rather than the supplied catalog', () => {
  const configured = {
    stream: { ...stream, supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental',
    destination_sync_mode: 'append',
  };
  assert.throws(() => validateConfiguredCatalog({ streams: [configured] }, [stream], spec()), ConfigurationError);
});

test('resets full-refresh state for a new job and preserves incremental state', async () => {
  const incremental = {
    ...stream, name: 'changes', supported_sync_modes: ['incremental'], source_defined_cursor: true,
  };
  const checkpoint = state(10).state;
  const changes = {
    type: 'STREAM',
    stream: { stream_descriptor: { name: 'changes' }, stream_state: { offset: 20 } },
  };
  let received;
  const actor = {
    spec, check,
    discover: () => ({ streams: [stream, incremental] }),
    async *read(_config, _catalog, states) { received = states; },
  };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const _message of messages) { /* Drain the source. */ }
  });
  const saved = [];
  await runLocalSync({
    ...options(actor, target),
    catalog: {
      streams: [
        { stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
        { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
      ],
    },
    stateStore: {
      load: async () => [checkpoint, changes],
      save: async (states) => saved.push(structuredClone(states)),
    },
  });
  assert.deepEqual(received, [changes]);
  assert.deepEqual(saved, [[changes]]);
});

test('rejects shared cursors that cannot reset a resumable full refresh independently', async () => {
  const full = { ...stream, is_resumable: true };
  const incremental = { ...stream, name: 'changes', supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [
    { stream: full, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
    { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
  ] };
  for (const saved of [
    { type: 'LEGACY', data: { offset: 10 } },
    { type: 'GLOBAL', global: { shared_state: { offset: 10 }, stream_states: [
      { stream_descriptor: { name: 'items' }, stream_state: { offset: 10 } },
      { stream_descriptor: { name: 'changes' }, stream_state: { offset: 10 } },
    ] } },
  ]) {
    let started = false;
    const writes = [];
    const actor = { spec, check, discover: () => ({ streams: [full, incremental] }),
      async *read() { started = true; } };
    const target = destination(async function* (_config, _catalog, messages) {
      for await (const _message of messages) {}
    });
    await assert.rejects(runLocalSync({ ...options(actor, target), catalog,
      stateStore: { load: async () => [saved], save: async (states) => writes.push(states) },
    }), /shared state.*resumable full.refresh/iu);
    assert.equal(started, false);
    assert.deepEqual(writes, []);
  }
});

test('allows nonresumable full refresh alongside incremental streams with shared state', async () => {
  const full = { ...stream, is_resumable: false };
  const incremental = { ...stream, name: 'changes', supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [
    { stream: full, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
    { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
  ] };
  for (const saved of [
    { type: 'LEGACY', data: { offset: 10 } },
    { type: 'GLOBAL', global: { shared_state: { offset: 10 }, stream_states: [
      { stream_descriptor: { name: 'items' }, stream_state: { offset: 10 } },
      { stream_descriptor: { name: 'changes' }, stream_state: { offset: 10 } },
    ] } },
  ]) {
    let received;
    const actor = { spec, check, discover: () => ({ streams: [full, incremental] }),
      async *read(_config, _catalog, states) {
        received = states;
        yield record(1);
      } };
    const target = destination(async function* (_config, _catalog, messages) {
      for await (const _message of messages) {}
    });
    const result = await runLocalSync({ ...options(actor, target), catalog,
      stateStore: { load: async () => [saved], save: async () => {} },
    });
    assert.equal(result.recordsCommitted, 1);
    if (saved.type === 'LEGACY') assert.deepEqual(received, [saved]);
    else {
      assert.deepEqual(received[0].global.shared_state, { offset: 10 });
      assert.equal(received[0].global.stream_states[0].stream_state, null);
      assert.deepEqual(received[0].global.stream_states[1].stream_state, { offset: 10 });
    }
  }
});

test('retries a nonresumable replacement with shared incremental state', async () => {
  const full = { ...stream, is_resumable: false };
  const incremental = { ...stream, name: 'changes', supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [
    { stream: full, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' },
    { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
  ] };
  for (const saved of [
    { type: 'LEGACY', data: { offset: 10 } },
    { type: 'GLOBAL', global: { shared_state: { offset: 10 }, stream_states: [
      { stream_descriptor: { name: 'items' }, stream_state: { offset: 10 } },
      { stream_descriptor: { name: 'changes' }, stream_state: { offset: 10 } },
    ] } },
  ]) {
    let received;
    const actor = { spec, check, discover: () => ({ streams: [full, incremental] }),
      async *read(_config, _catalog, states) { received = states; } };
    const target = { ...destination(async function* (_config, _catalog, messages) {
      for await (const _message of messages) {}
    }), spec: () => ({ ...spec(), supported_destination_sync_modes: ['append', 'overwrite'] }) };
    await runLocalSync({ ...options(actor, target), catalog, attemptNumber: 2,
      stateStore: { load: async () => [saved], save: async () => {} },
    });
    if (saved.type === 'LEGACY') assert.deepEqual(received, [saved]);
    else {
      assert.equal(received[0].global.stream_states[0].stream_state, null);
      assert.deepEqual(received[0].global.stream_states[1].stream_state, { offset: 10 });
    }
  }
});

test('resumes a resumable full-refresh stream on a later attempt', async () => {
  const resumable = { ...stream, is_resumable: true };
  const checkpoint = state(10).state;
  let received;
  const actor = {
    spec, check,
    discover: () => ({ streams: [resumable] }),
    async *read(_config, _catalog, states) { received = states; },
  };
  const target = destination(async function* (_config, _catalog, messages) {
    for await (const _message of messages) { /* Drain the source. */ }
  });
  await runLocalSync({
    ...options(actor, target),
    attemptNumber: 2,
    stateStore: { load: async () => [checkpoint], save: async () => {} },
  });
  assert.deepEqual(received, [checkpoint]);
});

test('initializes full-refresh state when an earlier attempt stopped before initialization', async () => {
  const resumable = { ...stream, is_resumable: true };
  const events = [];
  const actor = { spec, check, discover: () => ({ streams: [resumable] }),
    async *read(_config, _catalog, states) { events.push(['read', states]); } };
  const target = destination(async function* (_config, _catalog, messages) { for await (const _ of messages) {} });
  const syncOptions = { ...options(actor, target), attemptNumber: 2, resumeFromCheckpoint: false,
    stateStore: { load: async () => [state(10).state], save: async (states) => events.push(['save', states]) },
    onInitialStateReady: async () => { events.push(['ready']); } };
  await runLocalSync(syncOptions);
  assert.deepEqual(events, [['save', []], ['ready'], ['read', undefined]]);

  events.length = 0;
  await assert.rejects(runLocalSync({ ...syncOptions, onInitialStateReady: async () => {
    throw new Error('Initialization could not be saved');
  } }), /Initialization could not be saved/u);
  assert.deepEqual(events, [['save', []]]);
});

test('restarts a resumable full refresh when the destination replaces its table', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-refresh-retry-'));
  const path = join(directory, 'destination.db');
  const resumable = { ...stream, is_resumable: true };
  let saved;
  let fail = true;
  const actor = {
    spec, check, discover: () => ({ streams: [resumable] }),
    async *read(_config, _catalog, states) {
      const offset = states?.[0]?.stream?.stream_state?.offset ?? 0;
      for (let id = offset + 1; id <= 2; id++) {
        yield record(id);
        yield state(id);
      }
    },
  };
  const syncOptions = {
    ...options(actor, new SqliteDestination()),
    destinationConfig: { path },
    catalog: { streams: [{ stream: resumable, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] },
    stateStore: {
      load: async () => saved,
      save: async (states) => {
        if (fail && states[0]?.stream?.stream_state?.offset === 2) throw new Error('state write failed');
        saved = structuredClone(states);
      },
    },
  };
  try {
    await assert.rejects(runLocalSync(syncOptions), /state write failed/u);
    assert.equal(saved[0].stream.stream_state.offset, 1);
    fail = false;
    await runLocalSync({ ...syncOptions, attemptNumber: 2 });
    const db = new Database(path, { readonly: true });
    try {
      assert.deepEqual(db.prepare('SELECT id FROM items ORDER BY id').all(), [{ id: 1 }, { id: 2 }]);
    } finally { db.close(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('restarts routed replacement streams while resuming other streams', async () => {
  for (const replacementMode of ['overwrite', 'append_dedup']) {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-routed-retry-'));
    const path = join(directory, 'destination.db');
    const streams = ['appended', 'changes', 'replaced'].map((name) => ({
      ...stream, name, is_resumable: true, source_defined_primary_key: [['id']],
      supported_sync_modes: ['full_refresh', 'incremental'], source_defined_cursor: true,
    }));
    const catalog = { streams: streams.map((entry, index) => ({
      stream: entry, sync_mode: index === 1 ? 'incremental' : 'full_refresh',
      destination_sync_mode: index === 2 ? replacementMode : 'append',
    })) };
    const destinationCatalog = { streams: catalog.streams.map((entry) => ({
      ...entry, stream: { ...entry.stream, name: 'out_' + entry.stream.name },
    })) };
    let saved;
    let fail = true;
    const receivedOffsets = [];
    const actor = {
      spec, check, discover: () => ({ streams }),
      async *read(_config, _catalog, states) {
        const offsets = new Map((states ?? []).map((entry) => [
          entry.stream.stream_descriptor.name, entry.stream.stream_state.offset,
        ]));
        receivedOffsets.push(streams.map((entry) => offsets.get(entry.name) ?? 0));
        for (const entry of streams) {
          for (let id = (offsets.get(entry.name) ?? 0) + 1; id <= 2; id++) {
            yield { type: 'RECORD', record: { stream: entry.name, data: { id }, emitted_at: 1 } };
            yield { type: 'STATE', state: { type: 'STREAM',
              stream: { stream_descriptor: { name: entry.name }, stream_state: { offset: id } } } };
          }
        }
      },
    };
    const syncOptions = {
      ...options(actor, new SqliteDestination()), destinationConfig: { path }, catalog, destinationCatalog,
      transformRecord: (record) => ({ ...record, stream: 'out_' + record.stream }),
      stateStore: {
        load: async () => saved,
        save: async (states) => {
          const last = states.find((entry) => entry.stream?.stream_descriptor.name === 'replaced');
          if (fail && last?.stream.stream_state.offset === 2) throw new Error('state write failed');
          saved = structuredClone(states);
        },
      },
    };
    try {
      await assert.rejects(runLocalSync(syncOptions), /state write failed/u);
      fail = false;
      await runLocalSync({ ...syncOptions, attemptNumber: 2 });
      assert.deepEqual(receivedOffsets, [[0, 0, 0], [2, 2, 0]]);
      const db = new Database(path, { readonly: true });
      try {
        for (const entry of streams) {
          assert.deepEqual(db.prepare(`SELECT id FROM out_${entry.name} ORDER BY id`).all(), [{ id: 1 }, { id: 2 }]);
        }
      } finally { db.close(); }
    } finally { await rm(directory, { recursive: true, force: true }); }
  }
});

test('handles shared checkpoints when replacement streams restart', async () => {
  const replacement = { ...stream, is_resumable: true };
  const incremental = { ...stream, name: 'changes', supported_sync_modes: ['incremental'], source_defined_cursor: true };
  const catalog = { streams: [
    { stream: replacement, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' },
    { stream: incremental, sync_mode: 'incremental', destination_sync_mode: 'append' },
  ] };
  const global = { type: 'GLOBAL', global: { stream_states: [
    { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } },
    { stream_descriptor: { name: 'changes' }, stream_state: { offset: 2 } },
  ] } };
  let received;
  let started = false;
  const actor = { spec, check, discover: () => ({ streams: [replacement, incremental] }),
    async *read(_config, _catalog, states) { started = true; received = states; } };
  const target = { ...destination(async function* (_config, _catalog, messages) { for await (const _ of messages) {} }),
    spec: () => ({ ...spec(), supported_destination_sync_modes: ['append', 'overwrite'] }) };
  const syncOptions = { ...options(actor, target), catalog, attemptNumber: 2 };
  const store = (state) => ({ load: async () => [state], save: async () => {} });
  await runLocalSync({ ...syncOptions, stateStore: store(global) });
  assert.equal(received[0].global.stream_states[0].stream_state, null);
  assert.deepEqual(received[0].global.stream_states[1].stream_state, { offset: 2 });
  started = false;
  const shared = { ...global, global: { ...global.global, shared_state: { cursor: 3 } } };
  for (const state of [shared, { type: 'LEGACY', data: { offset: 3 } }]) {
    await assert.rejects(runLocalSync({ ...syncOptions, stateStore: store(state) }), /shared state/u);
    assert.equal(started, false);
  }
});

test('validates protocol URI fields', () => {
  assert.equal(isAirbyteMessage({ type: 'SPEC', spec: { ...spec(), documentationUrl: 'https://example.com/docs' } }), true);
  assert.equal(isAirbyteMessage({ type: 'SPEC', spec: { ...spec(), documentationUrl: 'not a URI' } }), false);
});

test('keeps the previous SQLite table and checkpoint when an overwrite fails', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-overwrite-test-'));
  try {
    const path = join(directory, 'destination.db');
    const database = new Database(path);
    database.exec('CREATE TABLE items (id INTEGER); INSERT INTO items VALUES (42)');
    database.close();
    const actor = {
      spec, check,
      discover: () => ({ streams: [stream] }),
      async *read() {
        yield record(1);
        yield state(1);
        throw new Error('source failed');
      },
    };
    const saved = [];
    await assert.rejects(runLocalSync({
      ...options(actor, new SqliteDestination()),
      destinationConfig: { path },
      catalog: { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] },
      stateStore: { load: async () => undefined, save: async (states) => saved.push(states) },
    }), SyncAttemptError);
    const result = new Database(path, { readonly: true });
    try {
      assert.deepEqual(result.prepare('SELECT id FROM items').all(), [{ id: 42 }]);
    } finally {
      result.close();
    }
    assert.deepEqual(saved, []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('resumes an incremental file sync from the acknowledged offset', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sync-test-'));
  try {
    const input = join(directory, 'input.jsonl');
    const output = join(directory, 'output.jsonl');
    const statePath = join(directory, 'state.jsonl');
    await writeFile(input, '{"id":1}\n{"id":2}\n');
    const source = new JsonlFileSource();
    const config = { path: input, checkpoint_interval: 1 };
    const discovered = await source.discover(config);
    const catalog = {
      streams: discovered.streams.map((stream) => ({
        stream, sync_mode: 'incremental', destination_sync_mode: 'append',
      })),
    };
    const syncOptions = {
      source, destination: new JsonlFileDestination(),
      sourceConfig: config, destinationConfig: { path: output },
      catalog, stateStore: new FileStateStore(statePath),
    };
    const first = await runLocalSync(syncOptions);
    assert.equal(first.recordsCommitted, 2);
    await appendFile(input, '{"id":3}\n');
    const second = await runLocalSync(syncOptions);
    assert.equal(second.recordsCommitted, 1);
    const records = (await readFile(output, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(records.map((entry) => entry.data.id), [1, 2, 3]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
