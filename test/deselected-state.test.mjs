import assert from 'node:assert/strict';
import test from 'node:test';
import { runLocalSync, SyncAttemptError } from '../dist/engine/sync.js';

const streams = ['sales', 'finance'].map((namespace) => ({
  name: 'items', namespace, json_schema: { type: 'object' },
  supported_sync_modes: ['incremental'], source_defined_cursor: true,
}));
const configured = (selected) => ({ streams: streams.filter((s) => selected.includes(s.namespace)).map((stream) => ({
  stream, sync_mode: 'incremental', destination_sync_mode: 'append',
})) });
const part = (namespace, offset) => ({
  stream_descriptor: { name: 'items', namespace }, stream_state: { offset },
});
const perStream = (namespace, offset) => ({ type: 'STREAM', stream: part(namespace, offset) });
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'] });
const check = () => ({ status: 'SUCCEEDED' });
const destination = { spec, check, async *write(_config, _catalog, messages) {
  for await (const message of messages) if (message.type === 'STATE') yield message.state;
} };

test('mutating a resume cursor cannot commit it with another stream or skip records on retry', async () => {
  let saved = [perStream('sales', 1), perStream('finance', 2)];
  const source = { spec, check, discover: () => ({ streams }), async *read(_config, _catalog, states) {
    states[0].stream.stream_state.offset = 1000;
    yield { type: 'STATE', state: perStream('finance', 3) };
    throw new Error('interrupted');
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {},
    stateStore: { load: async () => saved, save: async (states) => { saved = states; } } };
  await assert.rejects(runLocalSync(options), /interrupted/u);
  assert.deepEqual(saved, [perStream('sales', 1), perStream('finance', 3)]);
  await runLocalSync({ ...options, attemptNumber: 2, source: { ...source,
    async *read(_config, _catalog, states) {
      assert.deepEqual(states, [perStream('sales', 1), perStream('finance', 3)]);
    },
  } });
});

for (const kind of ['GLOBAL', 'LEGACY']) {
  test(`advancing a ${kind} cursor in place still protects deselected streams`, async () => {
    let saved = [kind === 'GLOBAL'
      ? { type: kind, global: { shared_state: { offset: 1 }, stream_states: [] } }
      : { type: kind, data: { offset: 1 } }];
    const source = { spec, check, discover: () => ({ streams }), async *read(_config, _catalog, [state]) {
      const cursor = kind === 'GLOBAL' ? state.global.shared_state : state.data;
      cursor.offset += 1;
      yield { type: 'STATE', state };
    } };
    const options = { source, destination, sourceConfig: {}, destinationConfig: {},
      stateStore: { load: async () => saved, save: async (states) => { saved = states; } } };
    await runLocalSync({ ...options, catalog: configured(['sales']) });
    await assert.rejects(runLocalSync({ ...options, catalog: configured(['sales', 'finance']) }),
      /reselected stream shares a cursor/u);
  });
}

for (const kind of ['STREAM', 'GLOBAL']) {
  test(`deselected ${kind} checkpoints are retained and withheld until reselected`, async () => {
    const global = (states) => ({ type: 'GLOBAL', global: { shared_state: { token: 'shared' }, stream_states: states } });
    let saved = kind === 'STREAM' ? [perStream('sales', 1), perStream('finance', 2)]
      : [global([part('sales', 1), part('finance', 2)])];
    const received = [];
    const source = { spec, check, discover: () => ({ streams }),
      async *read(_config, _catalog, states) {
        received.push(structuredClone(states));
        yield { type: 'STATE', state: kind === 'STREAM' ? perStream('sales', 3) : global([part('sales', 3)]) };
      },
    };
    const options = { source, destination, sourceConfig: {}, destinationConfig: {},
      stateStore: { load: async () => structuredClone(saved), save: async (states) => { saved = structuredClone(states); } } };
    await runLocalSync({ ...options, catalog: configured(['sales']) });
    assert.deepEqual(received[0], kind === 'STREAM' ? [perStream('sales', 1)] : [global([part('sales', 1)])]);
    assert.deepEqual(saved, kind === 'STREAM' ? [perStream('sales', 3), perStream('finance', 2)]
      : [global([part('sales', 3), part('finance', 2)])]);
    await runLocalSync({ ...options, catalog: configured(['sales', 'finance']) });
    assert.deepEqual(received[1], kind === 'STREAM' ? [perStream('sales', 3), perStream('finance', 2)]
      : [global([part('sales', 3), part('finance', 2)])]);
  });
}

test('a checkpoint type change cannot erase a deselected stream checkpoint', async () => {
  const saved = [perStream('finance', 2)];
  const writes = [];
  const source = { spec, check, discover: () => ({ streams }), async *read() {
    yield { type: 'STATE', state: { type: 'GLOBAL', global: { stream_states: [part('sales', 3)] } } };
  } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
    catalog: configured(['sales']), stateStore: { load: async () => saved, save: async (s) => writes.push(s) },
  }), (error) => error instanceof SyncAttemptError && /Reset all connection state/u.test(error.message));
  assert.deepEqual(writes, []);
});

test('a full refresh cannot erase deselected checkpoints sharing global state', async () => {
  const fullRefresh = { ...streams[0], supported_sync_modes: ['full_refresh'] };
  const saved = [{ type: 'GLOBAL', global: {
    shared_state: { token: 'shared' }, stream_states: [part('sales', 1), part('finance', 2)],
  } }];
  let started = false;
  const writes = [];
  const source = { spec, check, discover: () => ({ streams: [fullRefresh, streams[1]] }),
    async *read() { started = true; } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
    catalog: { streams: [{ stream: fullRefresh, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] },
    stateStore: { load: async () => saved, save: async (s) => writes.push(s) },
  }), /shared GLOBAL state.*deselected streams/u);
  assert.equal(started, false);
  assert.deepEqual(writes, []);
});

test('advancing a shared cursor requires a reset before a deselected stream can return', async () => {
  let saved = [{ type: 'GLOBAL', global: {
    shared_state: { offset: 1 }, stream_states: [part('sales', 1), part('finance', 2)],
  } }];
  const received = [];
  const source = { spec, check, discover: () => ({ streams }), async *read(_config, _catalog, states) {
    received.push(states);
    yield { type: 'STATE', state: { type: 'GLOBAL', global: {
      shared_state: { offset: 3 }, stream_states: [part('sales', 3)],
    } } };
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {},
    stateStore: { load: async () => structuredClone(saved), save: async (s) => { saved = structuredClone(s); } } };
  await runLocalSync({ ...options, catalog: configured(['sales']) });
  assert.deepEqual(received[0], [{ type: 'GLOBAL', global: {
    shared_state: { offset: 1 }, stream_states: [part('sales', 1)],
  } }]);
  await runLocalSync({ ...options, catalog: configured(['sales']) });
  assert.deepEqual(received[1], [{ type: 'GLOBAL', global: {
    shared_state: { offset: 3 }, stream_states: [part('sales', 3)],
  } }]);
  await assert.rejects(runLocalSync({ ...options, catalog: configured(['sales', 'finance']) }),
    /reselected stream shares a cursor.*Reset all connection state/u);
  assert.equal(received.length, 2);
  saved = [];
  await runLocalSync({ ...options, catalog: configured(['sales', 'finance']) });
  assert.equal(received[2], undefined);
});

test('legacy cursors require a reset after advancing with a deselected stream', async () => {
  let saved = [{ data: { offset: 1 } }];
  const received = [];
  const source = { spec, check, discover: () => ({ streams }), async *read(_config, _catalog, states) {
    received.push(states);
    yield { type: 'STATE', state: { type: 'LEGACY', data: { offset: 2 } } };
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {},
    stateStore: { load: async () => structuredClone(saved), save: async (s) => { saved = structuredClone(s); } } };
  await runLocalSync({ ...options, catalog: configured(['sales']) });
  await runLocalSync({ ...options, catalog: configured(['sales']) });
  assert.deepEqual(received, [[{ data: { offset: 1 } }], [{ type: 'LEGACY', data: { offset: 2 } }]]);
  await assert.rejects(runLocalSync({ ...options, catalog: configured(['sales', 'finance']) }),
    /reselected stream shares a cursor.*Reset all connection state/u);
});

test('selected resets preserve legacy checkpoints for other streams', async () => {
  const fullRefresh = { ...streams[0], supported_sync_modes: ['full_refresh'] };
  const writes = [];
  const source = { spec, check, discover: () => ({ streams: [fullRefresh, streams[1]] }), async *read() {
    throw new Error('Unexpected read');
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {},
    catalog: { streams: [{ stream: fullRefresh, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] },
    stateStore: { load: async () => [{ type: 'LEGACY', data: { offset: 1 } }], save: async (s) => writes.push(s) } };
  await assert.rejects(runLocalSync(options), /LEGACY state while streams are deselected/u);
  await assert.rejects(runLocalSync({ ...options, stateResetStreams: [{ name: 'items', namespace: 'sales' }] }),
    /LEGACY state while streams are deselected/u);
  assert.deepEqual(writes, []);
});
