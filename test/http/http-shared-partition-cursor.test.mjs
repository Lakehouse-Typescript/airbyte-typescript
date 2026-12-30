import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

const partitions = [{ tenant: 'a' }, { tenant: 'b' }];
const rows = { a: [{ id: 1, seq: 10 }], b: [{ id: 2, seq: 2 }, { id: 3, seq: 3 }] };
const checkpoint = (seq) => ({ type: 'STREAM', stream: {
  stream_descriptor: { name: 'items' }, stream_state: { seq },
} });

for (const provider of [false, true]) for (const ordered of [false, true]) for (const global of [false, true]) {
  test(`shared cursor waits for all partitions (provider=${provider}, ordered=${ordered}, global=${global})`, async () => {
    let fail = true;
    const requests = [];
    const stream = new HttpStream({
      name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
      statePartitioned: false, globalSubstreamCursor: global, checkpointOnSliceComplete: !ordered,
      ...(provider ? { async *partitionProvider() { for (const partition of partitions) yield { partition }; } }
        : { partitions }),
      url: () => 'https://example.com/items',
      requestParams: ({ streamPartition, streamState }) => ({ tenant: streamPartition.tenant, since: streamState.seq ?? 0 }),
      recordsPath: ['rows'],
    });
    const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
      const query = new URL(url).searchParams;
      const tenant = query.get('tenant');
      const since = Number(query.get('since'));
      requests.push([tenant, since]);
      if (tenant === 'b' && fail) return Response.json({}, { status: 400 });
      return Response.json({ rows: rows[tenant].filter((row) => row.seq > since) });
    } });
    const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } },
      streams: [stream], client, concurrencyLevel: 2 });
    const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['seq'] }] };
    let saved = global ? { ...checkpoint(0), stream: { ...checkpoint(0).stream,
      stream_state: { state: { seq: 0 }, lookback_window: 2 } } } : checkpoint(0);
    const cursor = () => global ? saved.stream.stream_state.state.seq : saved.stream.stream_state.seq;
    await assert.rejects(async () => {
      for await (const message of source.read({}, catalog, [saved])) {
        if (message.type === 'STATE') saved = message.state;
      }
    }, /400/u);
    assert.equal(cursor(), 0);
    fail = false;
    requests.length = 0;
    const ids = [];
    for await (const message of source.read({}, catalog, [saved])) {
      if (message.type === 'RECORD') ids.push(message.record.data.id);
      if (message.type === 'STATE') saved = message.state;
    }
    assert.deepEqual(ids, [1, 2, 3]);
    assert.deepEqual(requests, [['a', 0], ['b', 0]]);
    assert.equal(cursor(), 10);
  });
}
