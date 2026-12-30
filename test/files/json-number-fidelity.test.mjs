import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import { readAirbyteMessages } from '../../dist/protocol/jsonl.js';
import { JsonlFileSource } from '../../dist/connectors/jsonl-file.js';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';
import { parseAirbyteStateFile } from '../../dist/state/state-file.js';

test('protocol messages reject numbers that change when serialized', async () => {
  for (const number of ['9007199254740993', '-9007199254740993', '1.0000000000000001', '1e400', '1e-400']) {
    const line = `{"type":"RECORD","record":{"stream":"items","emitted_at":1,"data":{"id":${number}}}}\n`;
    await assert.rejects(async () => {
      for await (const _message of readAirbyteMessages(Readable.from([line]))) {}
    }, /number.*precision|number.*represent/iu);
  }
  const line = '{"type":"RECORD","record":{"stream":"items","emitted_at":1,"data":{"a":1.2300,"b":1.25e-7,"c":"9007199254740993"}}}\n';
  const messages = [];
  for await (const message of readAirbyteMessages(Readable.from([line]))) messages.push(message);
  assert.deepEqual(messages[0].record.data, { a: 1.23, b: 1.25e-7, c: '9007199254740993' });
});

test('JSONL files and state files reject rounded numbers', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-number-'));
  const path = join(directory, 'input.jsonl');
  try {
    await writeFile(path, '{"id":9007199254740993}\n');
    const source = new JsonlFileSource();
    const stream = (await source.discover({ path })).streams[0];
    await assert.rejects(async () => {
      for await (const _message of source.read({ path }, { streams: [{
        stream, sync_mode: 'incremental', destination_sync_mode: 'append',
      }] })) {}
    }, /line 1.*number.*precision|line 1.*number.*represent/iu);
    assert.throws(() => parseAirbyteStateFile('{"type":"LEGACY","data":{"offset":9007199254740993}}', path),
      /line 1.*number.*precision|line 1.*number.*represent/iu);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('HTTP JSON responses reject numbers that would be rounded', async () => {
  const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' },
    url: () => 'https://example.com/items', recordsPath: ['rows'] });
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => new Response('{"rows":[{"id":9007199254740993}]}') });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } }, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] };
  await assert.rejects(async () => {
    for await (const _message of source.read({}, catalog)) {}
  }, /number.*precision|number.*represent/iu);
});

test('streaming JSON validates selected numbers before assembly', async () => {
  const { FileBasedSource } = await import('../../dist/connectors/file-based.js');
  let contents = '{"ignored":9007199254740993,"rows":[{"id":1.2300},{"id":9007199254740993}]}';
  const file = { uri: 'memory://items', name: 'items', relativePath: 'items',
    modifiedAt: '2026-01-01T00:00:00.000Z', version: '1' };
  const reader = {
    async *listFiles() { yield file; },
    async *openFile() {
      for (let i = 0; i < contents.length; i += 7) yield Buffer.from(contents.slice(i, i + 7));
    },
  };
  const source = new FileBasedSource({ reader });
  const config = { streams: [{ name: 'items', format: 'json', globs: ['*'],
    reader_options: { items_path: 'rows' }, user_schema: { id: 'number' } }] };
  const catalog = { streams: [{ stream: { name: 'items' }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  await assert.rejects(async () => {
    for await (const _message of source.read(config, catalog)) {}
  }, /number.*precision/iu);
  contents = '{"ignored":9007199254740993,"rows":[{"id":1.2300}]}';
  const records = [];
  for await (const message of source.read(config, catalog)) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(records.map((record) => record.id), [1.23]);
});

test('JSON number checking handles equivalent decimal forms and deep structures', async () => {
  const { parseJsonWithNumberFidelity } = await import('../../dist/core/json.js');
  const value = parseJsonWithNumberFidelity(
    '{"quoted\\\"123":"\\\"9007199254740993","values":[1.00,100e-2,1e-7,-0,0e999999,1000000000000000100]}');
  assert.deepEqual(value.values, [1, 1, 1e-7, -0, 0, 1000000000000000100]);
  const depth = 5000;
  assert.doesNotThrow(() => parseJsonWithNumberFidelity('['.repeat(depth) + '1' + ']'.repeat(depth)));
  assert.throws(() => parseJsonWithNumberFidelity('['.repeat(depth) + '9007199254740993' + ']'.repeat(depth)), /precision/u);
});

test('declarative JSON decoders reject lossy response numbers', async () => {
  const { DeclarativeManifestSource } = await import('../../dist/connectors/declarative.js');
  for (const [decoder, body] of [
    [{ type: 'JsonDecoder' }, '{"rows":[{"id":9007199254740993}]}'],
    [{ type: 'JsonlDecoder' }, '{"id":9007199254740993}\n'],
    [{ type: 'JsonItemsDecoder', items_path: 'rows' }, '{"rows":[{"id":9007199254740993}]}'],
  ]) {
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => new Response(body) });
    const source = new DeclarativeManifestSource({
      spec: { type: 'Spec', connection_specification: { type: 'object' } },
      check: { type: 'CheckStream', stream_names: ['items'] },
      streams: [{
        type: 'DeclarativeStream', name: 'items',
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
      for await (const _message of await source.read({}, { streams: [{
        stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
      }] })) {}
    }, /number.*precision/iu, decoder.type);
  }
});

test('actor configuration rejects rounded numbers before calling the source', async () => {
  const { Writable } = await import('node:stream');
  const { runSourceActor } = await import('../../dist/runtime/actor.js');
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-number-config-'));
  try {
    const config = join(directory, 'config.json');
    await writeFile(config, '{"id":9007199254740993}');
    let checked = false;
    let errors = '';
    const source = {
      spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      async check() { checked = true; return { status: 'SUCCEEDED' }; },
    };
    const io = { input: Readable.from([]), output: new Writable({ write(_c, _e, cb) { cb(); } }),
      error: new Writable({ write(c, _e, cb) { errors += c; cb(); } }) };
    assert.equal(await runSourceActor(source, ['check', '--config', config], io), 1);
    assert.equal(checked, false);
    assert.match(errors, /number.*precision/iu);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('control plane returns a client error for lossy JSON numbers', async () => {
  const { once } = await import('node:events');
  const { createControlPlaneHttpServer } = await import('../../dist/control-plane/http-server.js');
  let created = false;
  const service = { async hasApplications() { return false; },
    async createWorkspace() { created = true; return {}; } };
  const server = createControlPlaneHttpServer({ service, jobRunner: {}, authenticationDisabled: true });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const response = await fetch(`http://127.0.0.1:${server.address().port}/api/public/v1/workspaces`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"id":9007199254740993}',
    });
    assert.equal(response.status, 400);
    assert.match(await response.text(), /number.*precision/iu);
    assert.equal(created, false);
    const invalidUtf8 = await fetch(`http://127.0.0.1:${server.address().port}/api/public/v1/workspaces`, {
      method: 'POST', body: Buffer.from([0x7b, 0x22, 0xff, 0x22, 0x3a, 0x31, 0x7d]),
    });
    assert.equal(invalidUtf8.status, 400);
    assert.match(await invalidUtf8.text(), /UTF-8/u);
    assert.equal(created, false);
  } finally {
    server.close();
    await once(server, 'close');
  }
});
