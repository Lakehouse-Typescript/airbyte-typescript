import assert from 'node:assert/strict';
import test from 'node:test';
import { strToU8, zipSync } from 'fflate';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

async function read(decoder, response) {
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', decoder,
        requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async () => response() }) });
  const catalog = await source.discover({});
  const records = [];
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('reports invalid decoder configurations and malformed CSV responses', async () => {
  for (const [decoder, body, expected] of [
    [{ type: 'GzipDecoder' }, '', /requires a decoder/u],
    [{ type: 'ZipfileDecoder', decoder: { type: 'IterableDecoder' } }, '', /decoder type.*not supported/u],
    [{ type: 'CsvDecoder', delimiter: '::' }, '', /delimiter must be one character/u],
    [{ type: 'CsvDecoder', encoding: 'unknown-encoding' }, '', /CSV response could not be decoded/u],
    [{ type: 'CsvDecoder' }, 'id,name\n1,A,extra\n', /more values than its header/u],
    [{ type: 'UnknownDecoder' }, '', /not supported/u],
  ]) {
    await assert.rejects(read(decoder, () => new Response(body)), expected);
  }
  assert.deepEqual(await read({ type: 'CsvDecoder' }, () => new Response('')), []);
});

test('rejects unsafe archive names and identifies the file that failed to decode', async () => {
  const files = Object.create(null);
  files.__proto__ = strToU8('{}');
  const unsafe = zipSync(files);
  const decoder = { type: 'ZipfileDecoder', decoder: { type: 'JsonDecoder' } };
  await assert.rejects(read(decoder, () => new Response(unsafe)), /unsupported entry name/u);
  const malformed = zipSync({ 'broken.json': strToU8('{bad}') });
  await assert.rejects(read(decoder, () => new Response(malformed)), /could not decode broken\.json/u);
  const values = zipSync({ 'empty.json': strToU8('null'), 'one.json': strToU8('{"id":1}') });
  assert.deepEqual(await read(decoder, () => new Response(values)), [{ id: 1 }]);
});

test('validates nested JSON item paths and bytes in archived files', async () => {
  const archive = (bytes) => zipSync({ 'items.json': bytes });
  const body = strToU8('{"rows":[{"items":[{"id":1},{"id":2}]}]}');
  const decoder = (items_path) => ({ type: 'ZipfileDecoder', decoder: { type: 'JsonItemsDecoder', items_path } });
  assert.deepEqual(await read(decoder('rows.0.items'), () => new Response(archive(body))), [{ id: 1 }, { id: 2 }]);
  for (const [path, bytes, expected] of [
    ['rows.01.items', body, /did not resolve/u],
    ['rows.2.items', body, /did not resolve/u],
    ['rows.0.missing', body, /did not resolve/u],
    ['rows.0', body, /must resolve to an array/u],
    ['rows', new Uint8Array([0xff]), /could not decode response bytes/u],
    ['rows', strToU8('{bad}'), /not valid JSON/u],
    ['rows', strToU8('{"rows":[9007199254740993]}'), /precision|represented/iu],
  ]) {
    await assert.rejects(read(decoder(path), () => new Response(archive(bytes))), (error) => {
      assert.match(error.message, /could not decode items\.json/u);
      assert.match(error.cause.message, expected);
      return true;
    });
  }
});
