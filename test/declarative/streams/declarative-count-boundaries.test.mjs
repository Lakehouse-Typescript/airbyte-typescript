import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(rows, custom, start = '0') {
  class Rows {
    async *readRecords() { yield* rows; }
  }
  const retriever = custom
    ? { type: 'CustomRetriever', class_name: 'Rows',
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } }
    : { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } };
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever,
      incremental_sync: { type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: start } }],
  }, { customRetrieverClasses: new Map([['Rows', Rows]]),
    client: new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows }) }) });
}

async function read(reader, saved, mode = 'incremental') {
  const catalog = await reader.discover({});
  const state = saved === undefined ? undefined : [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: { seq: saved },
  } }];
  const messages = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: mode, destination_sync_mode: 'append', ...(mode === 'incremental' ? { cursor_field: ['seq'] } : {}),
  }] }, state)) messages.push(message);
  return messages;
}

for (const custom of [false, true]) {
  const label = custom ? 'custom retriever' : 'HTTP retriever';
  test(`${label} includes the initial count and excludes the saved count`, async () => {
    const rows = ['-1', '0', '2', '10', '9007199254740993'].map((seq) => ({ seq }));
    const reader = source(rows, custom);
    const records = (messages) => messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.seq);
    const first = await read(reader);
    assert.deepEqual(records(first), ['0', '2', '10', '9007199254740993']);
    assert.equal(first.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.seq, '9007199254740993');
    assert.deepEqual(records(await read(reader, '2')), ['10', '9007199254740993']);
    assert.deepEqual(records(await read(reader, '9007199254740993')), []);
    assert.deepEqual(records(await read(reader, undefined, 'full_refresh')), rows.map((row) => row.seq));
  });

  test(`${label} reports missing and invalid count values`, async () => {
    await assert.rejects(read(source([{ id: 'missing' }], custom)), /missing incrementing cursor field seq/u);
    await assert.rejects(read(source([{ seq: '1.5' }], custom)), /integer strings/u);
    await assert.rejects(read(source([{ seq: 1.5 }], custom)), /safe integers/u);
  });
}
