import assert from 'node:assert/strict';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import { strToU8, zipSync } from 'fflate';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(decoder, fetcher, { path = [], options = {} } = {}) {
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object', additionalProperties: true }, retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items' }, decoder,
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: path } },
      } }] }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}
async function read(reader, config = {}) {
  const catalog = await reader.discover(config);
  const records = [];
  for await (const m of await reader.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) if (m.type === 'RECORD') records.push(m.record.data);
  return records;
}
function chunks(text, size = 3) {
  const bytes = Buffer.from(text);
  return new Response(new ReadableStream({ start(controller) {
    for (let i = 0; i < bytes.length; i += size) controller.enqueue(bytes.subarray(i, i + size));
    controller.close();
  } }));
}

test('decodes XML attributes and streams JSON items across byte boundaries', async () => {
  const xml = source({ type: 'XmlDecoder' }, async () => new Response('<root><item id="001">Grüße</item><item id="002">B</item></root>'),
    { path: ['root', 'item'] });
  assert.deepEqual(await read(xml), [{ '#text': 'Grüße', '@id': '001' }, { '#text': 'B', '@id': '002' }]);
  const invalidXml = source({ type: 'XmlDecoder' }, async () => new Response('<root>'), { path: ['root'] });
  assert.deepEqual(await read(invalidXml), []);
  const json = source({ type: 'JsonItemsDecoder', items_path: 'data.rows' }, async () => chunks(
    '{"meta":1,"data":{"rows":[{"id":1,"name":"Grüße"},{"id":2}]}}'));
  assert.deepEqual(await read(json), [{ id: 1, name: 'Grüße' }, { id: 2 }]);
  await assert.rejects(read(source({ type: 'JsonItemsDecoder', items_path: 'data.rows' },
    async () => chunks('{"data":{"rows":[{"id":9007199254740993}]}}'))), /precision|represented/iu);
});

test('streams line decoders through split CRLF and gzip boundaries', async () => {
  const lines = source({ type: 'IterableDecoder' }, async () => chunks('one\r\nGrüße\rthree\n\nfour', 1));
  assert.deepEqual(await read(lines), [{ record: 'one' }, { record: 'Grüße' }, { record: 'three' }, { record: '' }, { record: 'four' }]);
  const gzip = source({ type: 'GzipDecoder', decoder: { type: 'IterableDecoder' } },
    async () => new Response(gzipSync('first\r\nsecond\n')));
  assert.deepEqual(await read(gzip), [{ record: 'first' }, { record: 'second' }]);
  const jsonl = source({ type: 'JsonlDecoder' }, async () => new Response('{"id":1}\n\n{"id":2}\n'));
  assert.deepEqual(await read(jsonl), [{ id: 1 }, { id: 2 }]);
  await assert.rejects(read(source({ type: 'JsonlDecoder' }, async () => new Response('{bad}\n'))), /line 1/iu);
});

test('decodes zipped files and enforces the total expanded size', async () => {
  const archive = zipSync({ 'a.csv': strToU8('id;name\n1;A\n'), 'b.csv': strToU8('id;name\n2;B\n'),
    'folder/': new Uint8Array() });
  const decoder = { type: 'ZipfileDecoder', max_uncompressed_size_bytes: 100,
    decoder: { type: 'CsvDecoder', delimiter: ';' } };
  assert.deepEqual(await read(source(decoder, async () => new Response(archive))), [{ id: '1', name: 'A' }, { id: '2', name: 'B' }]);
  await assert.rejects(read(source({ ...decoder, max_uncompressed_size_bytes: 5 }, async () => new Response(archive))), /exceeds max_uncompressed/iu);
  await assert.rejects(read(source(decoder, async () => new Response('broken'))), /could not be unpacked/iu);
  const itemsArchive = zipSync({ 'a.json': strToU8('{"rows":[{"id":1}]}'), 'b.json': strToU8('{"rows":[{"id":2}]}') });
  const items = { type: 'ZipfileDecoder', decoder: { type: 'JsonItemsDecoder', items_path: 'rows' } };
  assert.deepEqual(await read(source(items, async () => new Response(itemsArchive))), [{ id: 1 }, { id: 2 }]);
});

test('custom decoders support buffered and streaming iterables', async () => {
  class Buffered {
    constructor({ parameters, configuration, streamName }) { this.prefix = parameters.prefix + configuration.suffix; this.name = streamName; }
    async decode(response) { return [{ value: this.prefix + await response.text(), stream: this.name }]; }
  }
  class Streaming {
    isStreamResponse() { return true; }
    async *decode(response) { for (const word of (await response.text()).split(',')) yield { word }; }
  }
  const options = { customDecoderClasses: new Map([['Buffered', Buffered], ['Streaming', Streaming]]) };
  const buffered = source({ type: 'CustomDecoder', class_name: 'Buffered', $parameters: { prefix: '{{ config.prefix }}' } },
    async () => new Response('text'), { options });
  assert.deepEqual(await read(buffered, { prefix: 'a', suffix: ':' }), [{ value: 'a:text', stream: 'items' }]);
  const streamed = source({ type: 'CustomDecoder', class_name: 'Streaming' }, async () => new Response('a,b'), { options });
  assert.deepEqual(await read(streamed), [{ word: 'a' }, { word: 'b' }]);
  await assert.rejects(read(source({ type: 'CustomDecoder', class_name: 'Missing' }, async () => new Response(), { options })), /not loaded/iu);
});

test('validates custom decoder contracts and supported JSON encodings', async () => {
  class NoDecode {}
  class InvalidStream { isStreamResponse() { return 'yes'; } decode() { return []; } }
  class InvalidResult { decode() { return 42; } }
  const options = { customDecoderClasses: new Map([['NoDecode', NoDecode], ['InvalidStream', InvalidStream],
    ['InvalidResult', InvalidResult]]) };
  for (const [decoder, error] of [
    [{ type: 'CustomDecoder', class_name: 'NoDecode' }, /must implement decode/u],
    [{ type: 'CustomDecoder', class_name: 'InvalidStream' }, /isStreamResponse must return a boolean/u],
    [{ type: 'CustomDecoder', class_name: 'InvalidResult' }, /must return|iterable/u],
    [{ type: 'JsonItemsDecoder', items_path: 'rows', encoding: 'unknown-encoding' }, /encoding.*not supported/u],
  ]) {
    await assert.rejects(read(source(decoder, async () => Response.json({ rows: [] }), { options })), error);
  }
  assert.deepEqual(await read(source({ type: 'XmlDecoder' }, async () => new Response('  '),
    { path: ['root', 'item'] })), []);
  await assert.rejects(read(source({ type: 'JsonlDecoder' },
    async () => new Response('{"id":9007199254740993}\n'))), /precision|represented/u);
});
