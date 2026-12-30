import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';
import { readJsonResponse } from '../../dist/connectors/json-response.js';

const invalid = (prefix, suffix) => Buffer.concat([Buffer.from(prefix), Buffer.from([0xff]), Buffer.from(suffix)]);

test('JSON API responses reject invalid UTF-8 and preserve split characters', async () => {
  await assert.rejects(readJsonResponse(new Response(invalid('{"name":"', '"}')), 'Example API'), /invalid UTF-8/iu);
  const bytes = Buffer.from('{"name":"Grüße"}');
  const body = new ReadableStream({ start(controller) {
    for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
    controller.close();
  } });
  assert.deepEqual(await readJsonResponse(new Response(body), 'Example API'), { name: 'Grüße' });
});

test('the default HTTP reader rejects invalid UTF-8 before checkpointing', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => new Response(invalid('{"rows":[{"name":"', '"}]}')) });
  const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' },
    url: () => 'https://example.com/items', recordsPath: ['rows'] });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } }, streams: [stream], client });
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read({}, { streams: [{ stream: source.discover({}).streams[0],
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) messages.push(message);
  }, /invalid UTF-8/iu);
  assert.deepEqual(messages, []);
});

test('declarative JSON decoders reject invalid UTF-8', async () => {
  for (const [decoder, body] of [
    [{ type: 'JsonDecoder' }, invalid('{"rows":[{"name":"', '"}]}')],
    [{ type: 'JsonlDecoder' }, invalid('{"name":"', '"}\n')],
    [{ type: 'JsonItemsDecoder', items_path: 'rows' }, invalid('{"rows":[{"name":"', '"}]}')],
  ]) {
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => new Response(body) });
    const source = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['items'] },
      streams: [{ type: 'DeclarativeStream', name: 'items',
        schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
        retriever: { type: 'SimpleRetriever', decoder,
          requester: { type: 'HttpRequester', url_base: 'https://example.com/', path: 'items' },
          record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor',
            field_path: decoder.type === 'JsonDecoder' ? ['rows'] : [] } },
        },
      }],
    }, { client });
    const catalog = await source.discover({});
    await assert.rejects(async () => {
      for await (const _message of await source.read({}, { streams: [{ stream: catalog.streams[0],
        sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
    }, /UTF-8|decode|stream/iu, decoder.type);
  }
});
