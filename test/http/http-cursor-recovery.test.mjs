import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

function source(options, fetcher) {
  const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'],
    url: () => 'https://example.com/items', recordsPath: ['rows'], ...options });
  return new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } }, streams: [stream],
    client: new HttpClient({ maxRetries: 0, fetcher }) });
}

async function read(reader, streamState = {}) {
  const configured = { streams: [{ stream: reader.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: streamState } }];
  const messages = [];
  for await (const message of reader.read({}, configured, state)) messages.push(message);
  return messages;
}

test('migrates a global cursor from the most recent usable partition state', async () => {
  const requested = [];
  const reader = source({ globalSubstreamCursor: true, partitions: [{ tenant: 'a' }, { tenant: 'b' }],
    compareCursorValues: (a, b) => BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0,
    requestParams: ({ streamState, streamPartition }) => {
      requested.push([streamPartition.tenant, streamState.seq]);
      return {};
    },
  }, async () => Response.json({ rows: [] }));
  const messages = await read(reader, { states: [null, {}, { cursor: null }, { cursor: { old: true } },
    { cursor: { seq: '2' } }, { cursor: { seq: '10' } }, { cursor: { seq: '9' } }], lookback_window: 2 });
  assert.deepEqual(requested, [['a', '10'], ['b', '10']]);
  assert.deepEqual(messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.state, { seq: '10' });
});

test('rejects invalid global cursor lookback windows before requesting data', async () => {
  const reader = source({ globalSubstreamCursor: true, partitions: [{}] }, async () => assert.fail('Unexpected request'));
  for (const lookback_window of [-1, 1.5, '2', Number.MAX_SAFE_INTEGER]) {
    await assert.rejects(read(reader, { state: { seq: 1 }, lookback_window }), /lookback_window/u);
  }
});

test('requires a progressing cursor record when a pagination reset splits a slice', async () => {
  const errorHandler = { maxRetries: 0, maxTimeMs: 0, resolve: ({ response }) => ({
    action: response?.status === 400 ? 'RESET_PAGINATION' : 'SUCCESS', message: 'Page too large',
  }) };
  const options = { errorHandler, async *partitionProvider() {
    yield { partition: {}, cursorRange: { start: 0, end: 10 } };
  }, nextPageToken: (_body, _response, { pageNumber }) => pageNumber === 0 ? { page: 1 } : undefined,
  paginationReset: { action: 'SPLIT_USING_CURSOR', reduceSlice: (slice) => slice } };
  for (const rows of [[], [{ seq: 1 }]]) {
    const reader = source(options, async () => rows.length === 0
      ? Response.json({}, { status: 400 })
      : Response.json({ rows }));
    if (rows.length === 0) {
      await assert.rejects(read(reader), /without a cursor record/u);
    } else {
      let calls = 0;
      const paginated = source(options, async () => ++calls === 1
        ? Response.json({ rows }) : Response.json({}, { status: 400 }));
      await assert.rejects(read(paginated), /did not advance/u);
      assert.equal(calls, 2);
    }
  }
});
