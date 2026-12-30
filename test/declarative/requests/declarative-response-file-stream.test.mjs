import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function chunked(bytes, contentType = 'text/csv; charset=utf-8') {
  return new Response(new ReadableStream({ start(controller) {
    for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
    controller.close();
  } }), { headers: { 'content-type': contentType } });
}

async function read(response, preserveNaValues = false, buffered = false) {
  class Filter {
    filterRecords(records) { return records.filter((record) => record.id !== '0'); }
  }
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object', ...(buffered ? {
      properties: { id: { type: 'integer' }, name: { type: 'string' } },
    } : {}) }, retriever: {
      type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'ResponseToFileExtractor',
        preserve_na_values: preserveNaValues }, ...(buffered ? {
        record_filter: { type: 'CustomRecordFilter', class_name: 'Filter' }, schema_normalization: 'Default',
      } : {}) },
    } }],
  }, { customRecordFilterClasses: new Map([['Filter', Filter]]),
    client: new HttpClient({ maxRetries: 0, fetcher: async () => response() }) });
  const catalog = await source.discover({});
  const records = [];
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('streams quoted CSV fields and headers across byte boundaries', async () => {
  const bytes = Buffer.from('\uFEFFid,name,name,,note\r\n1,"User01 ""A""",NA,,"line 1\r\nline 2"\r\n2,User17,NULL,,tail');
  const expected = [
    { id: '1', name: 'User01 "A"', 'name.1': null, 'Unnamed: 3': null, note: 'line 1\r\nline 2' },
    { id: '2', name: 'User17', 'name.1': null, 'Unnamed: 3': null, note: 'tail' },
  ];
  assert.deepEqual(await read(() => chunked(bytes)), expected);
  expected[0]['name.1'] = 'NA';
  expected[1]['name.1'] = 'NULL';
  assert.deepEqual(await read(() => chunked(bytes), true), expected);
});

test('buffers CSV rows when filtering and normalizing the complete response', async () => {
  const bytes = Buffer.from('id,name\r\n0,skip\r\n1,User01\r\n2,User17\r\n');
  assert.deepEqual(await read(() => chunked(bytes), false, true), [{ id: 1, name: 'User01' }, { id: 2, name: 'User17' }]);
  await assert.rejects(read(() => chunked(Buffer.from('id,name\n1,"unfinished')), false, true), /unclosed quoted field/u);
});

test('honors CSV response charsets and reports malformed rows', async () => {
  const bytes = Buffer.from([0x6e, 0x61, 0x6d, 0x65, 0x0a, 0x63, 0x61, 0x66, 0xe9]);
  assert.deepEqual(await read(() => chunked(bytes, 'text/csv; charset="windows-1252"')), [{ name: 'café' }]);
  await assert.rejects(read(() => chunked(bytes, 'text/csv; charset=unknown-encoding')), /encoding.*not supported/u);
  await assert.rejects(read(() => chunked(Buffer.from('id\n1,2\n'))), /more values than its header/u);
  await assert.rejects(read(() => chunked(Buffer.from('id\n"unfinished'))), /unclosed quoted field/u);
});
