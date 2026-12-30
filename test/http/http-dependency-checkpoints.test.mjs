import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

function fixture(options, concurrencyLevel, shouldFail = () => false) {
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
    ...options,
    async *partitionProvider() {
      yield { dependencyState: { version: 1 } };
      yield { partition: { tenant: 'a' } };
      yield { partition: { tenant: 'b' } };
      yield { dependencyState: { version: 2 } };
    },
    url: () => 'https://example.com/items',
    async *customReadRecords({ streamSlice, streamState }) {
      const seq = streamSlice.tenant === 'a' ? 10 : 2;
      if (streamSlice.tenant === 'b' && shouldFail()) throw new Error('Partition unavailable');
      if (seq > (streamState.seq ?? 0)) yield { tenant: streamSlice.tenant, seq };
    },
  });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } },
    streams: [stream], client: new HttpClient(), concurrencyLevel });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  return { source, catalog };
}

for (const [name, options, concurrency] of [
  ['partitioned', {}, 1],
  ['parallel', {}, 2],
  ['shared', { statePartitioned: false }, 1],
  ['global', { globalSubstreamCursor: true }, 1],
]) {
  test(`dependency-only slices preserve the final checkpoint with ${name} cursors`, async () => {
    const { source, catalog } = fixture(options, concurrency);
    const messages = [];
    for await (const message of source.read({}, catalog)) messages.push(message);
    assert.deepEqual(messages.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.tenant).sort(), ['a', 'b']);
    const states = messages.filter((message) => message.type === 'STATE')
      .map((message) => message.state.stream.stream_state);
    assert.deepEqual(states.at(-1).parent_state, { version: 2 });
    if (name === 'partitioned' || name === 'parallel') {
      assert.deepEqual(states[0], { parent_state: { version: 1 }, use_global_cursor: false, states: [] });
      assert.deepEqual(states.at(-1).states.map(({ partition, cursor }) => [partition.tenant, cursor.seq]).sort(),
        [['a', 10], ['b', 2]]);
    }
  });
}

for (const concurrency of [1, 2]) {
  test(`a failed partition leaves its parent checkpoint resumable with concurrency ${concurrency}`, async () => {
    let fail = true;
    const { source, catalog } = fixture({}, concurrency, () => fail);
    const first = [];
    await assert.rejects(async () => {
      for await (const message of source.read({}, catalog)) first.push(message);
    }, /Partition unavailable/u);
    const states = first.filter((message) => message.type === 'STATE');
    assert.ok(states.length > 0);
    assert.ok(states.every((message) => message.state.stream.stream_state.parent_state?.version !== 2));
    fail = false;
    const resumed = [];
    for await (const message of source.read({}, catalog, [states.at(-1).state])) resumed.push(message);
    const tenants = [...first, ...resumed].filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.tenant);
    assert.deepEqual([...new Set(tenants)].sort(), ['a', 'b']);
    assert.deepEqual(resumed.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.parent_state,
      { version: 2 });
  });
}
