import assert from 'node:assert/strict';
import test from 'node:test';
import { checkpointDestination, runLocalSync, SyncAttemptError } from 'airbyte-typescript/engine';

const stream = {
  name: 'orders', namespace: 'shop', source_defined_cursor: true, supported_sync_modes: ['incremental'],
  json_schema: { type: 'object', properties: { id: { type: 'string' } }, additionalProperties: false },
};
const record = (id) => ({ type: 'RECORD', record: {
  stream: stream.name, namespace: stream.namespace, emitted_at: 1, data: { id: String(id), private: true },
} });
const state = (offset) => ({ type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: stream.name, namespace: stream.namespace }, stream_state: { offset },
} } });
const options = (read, write) => ({
  sourceConfig: {}, destinationConfig: {},
  source: {
    spec: () => ({ connectionSpecification: { type: 'object' } }),
    check: () => ({ status: 'SUCCEEDED' }),
    discover: () => ({ streams: [stream] }),
    read,
  },
  destination: checkpointDestination(write),
});

test('streams a projected interval, persists its state, then pulls the next interval', async () => {
  const events = [];
  const result = await runLocalSync({
    ...options(async function* () {
      yield state(0);
      yield record('9223372036854775807');
      events.push('pull 2');
      yield record(2);
      yield state(2);
      events.push('pull 3');
      yield record(3);
    }, async (records, signal) => {
      signal.throwIfAborted();
      for await (const item of records) {
        assert.deepEqual(item, { stream: 'orders', namespace: 'shop', emitted_at: 1, data: { id: item.data.id } });
        events.push('write ' + item.data.id);
      }
      events.push('commit');
    }),
    stateStore: {
      load: async () => undefined,
      save: async ([saved]) => { events.push('save ' + saved.stream.stream_state.offset); },
    },
  });
  assert.deepEqual(events, [
    'save 0', 'write 9223372036854775807', 'pull 2', 'write 2', 'commit', 'save 2', 'pull 3', 'write 3', 'commit',
  ]);
  assert.equal(result.recordsCommitted, 3);
  assert.equal(result.checkpointsCommitted, 2);
});

test('commit failure leaves the prior cursor for replay, including a state-only interval', async () => {
  let saved;
  let fail = true;
  const batches = [];
  const job = {
    ...options(async function* (_config, _catalog, states) {
      const start = states?.[0].stream.stream_state.offset ?? 0;
      for (let offset = start + 1; offset <= 3; offset++) {
        if (offset !== 2) {
          yield record(offset);
        }
        yield state(offset);
      }
    }, async (records) => {
      const ids = (await Array.fromAsync(records)).map((item) => item.data.id);
      batches.push(ids);
      if (fail && ids[0] === '3') {
        throw new Error('commit refused');
      }
    }),
    stateStore: { load: async () => saved, save: async (states) => { saved = states; } },
  };
  await assert.rejects(runLocalSync(job), (error) => {
    assert.ok(error instanceof SyncAttemptError);
    assert.match(error.message, /commit refused/u);
    assert.equal(error.progress.recordsCommitted, 1);
    assert.equal(error.progress.checkpointsCommitted, 2);
    return true;
  });
  assert.deepEqual(saved, [state(2).state]);
  fail = false;
  assert.equal((await runLocalSync(job)).recordsRead, 1);
  assert.deepEqual(saved, [state(3).state]);
  assert.deepEqual(batches, [['1'], ['3'], ['3']]);
});

test('a cancelled or partial consumer cannot acknowledge a checkpoint or keep pulling', async () => {
  for (const mode of ['early', 'cancel', 'source failure']) {
    const controller = new AbortController();
    let saved = false;
    let closed = false;
    let leaked;
    await assert.rejects(runLocalSync({
      ...options(async function* () {
        try {
          yield record(1);
          if (mode === 'source failure') {
            throw new Error('read failed');
          }
          yield state(1);
        } finally {
          closed = true;
        }
      }, async (records, signal) => {
        leaked = records;
        if (mode === 'early') {
          await records.next();
        } else if (mode === 'cancel') {
          await Array.fromAsync(records);
          controller.abort(new Error('cancelled'));
          assert.equal(signal.aborted, true);
        } else {
          await assert.rejects(Array.fromAsync(records), /read failed/u);
        }
      }),
      signal: controller.signal,
      stateStore: { load: async () => undefined, save: async () => { saved = true; } },
    }), mode === 'cancel' ? /cancelled/u : /before consuming all records/u);
    assert.equal(closed, true);
    assert.equal(saved, false);
    assert.equal((await leaked.next()).done, true);
  }
});

test('direct writers forward diagnostics and keep global and legacy state intact', async () => {
  const catalog = { streams: [{ stream, destination_sync_mode: 'append' }] };
  const log = { type: 'LOG', log: { level: 'INFO', message: 'ready' } };
  const traces = [];
  const target = checkpointDestination(async (records) => {
    assert.equal((await Array.fromAsync(records)).length, 1);
  });
  for (const checkpoint of [
    { data: { id: '00023' } },
    { type: 'GLOBAL', global: { shared_state: { tick: 1 }, stream_states: [state(1).state.stream] } },
  ]) {
    const messages = (async function* () { yield record(1); yield log; yield { type: 'STATE', state: checkpoint }; })();
    const acks = await Array.fromAsync(target.write({}, catalog, messages, (message) => traces.push(message)));
    assert.deepEqual(acks, [checkpoint]);
  }
  assert.deepEqual(traces, [log, log]);
  assert.throws(() => checkpointDestination(null), /checkpoint writer/u);
  const unexpected = (async function* () { yield { ...record(1), record: { ...record(1).record, namespace: 'other' } }; })();
  await assert.rejects(Array.fromAsync(target.write({}, catalog, unexpected)), /Unexpected checkpoint stream/u);
  catalog.streams[0].destination_sync_mode = 'overwrite';
  await assert.rejects(Array.fromAsync(target.write({}, catalog, unexpected)), /append mode/u);
});

test('interleaved streams share a transaction and advance separate cursors', async () => {
  const other = { ...stream, namespace: 'store' };
  const first = state(1);
  const second = state(2);
  second.state.stream.stream_descriptor.namespace = other.namespace;
  const item = record(1);
  item.record.namespace = other.namespace;
  const commits = [];
  const saved = [];
  const job = options(
    () => [record(1), item, first, second],
    async (records) => {
      commits.push((await Array.fromAsync(records)).map((row) => row.namespace));
    },
  );
  job.source.discover = () => ({ streams: [stream, other] });
  const result = await runLocalSync({
    ...job,
    stateStore: { load: async () => undefined, save: async (snapshot) => saved.push(snapshot) },
  });
  assert.deepEqual(commits, [['shop', 'store']]);
  assert.deepEqual(saved, [[first.state], [first.state, second.state]]);
  assert.equal(result.recordsCommitted, 2);
  assert.equal(result.checkpointsCommitted, 2);
});
