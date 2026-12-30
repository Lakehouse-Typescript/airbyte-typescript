import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const extractor = (field) => ({ type: 'DpathExtractor', field_path: [field] });
function fixture(uploader, response = () => new Response('%PDF-1.7\ncontents', {
  headers: { 'content-type': 'application/pdf' },
})) {
  const calls = [];
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['documents'] },
    streams: [{ type: 'DeclarativeStream', name: 'documents',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object', properties: {
        name: { type: 'string' }, url: { type: 'string' },
      } } },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/list' },
        record_selector: { type: 'RecordSelector', extractor: extractor('rows') } },
      file_uploader: { type: 'FileUploader', requester: { type: 'HttpRequester',
        url: 'https://example.com/download/{{ download_target }}' },
      download_target_extractor: extractor('url'), filename_extractor: '{{ record.name }}', ...uploader },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    return path === '/list' ? Response.json({ rows: [{ name: 'nested/doc.pdf', url: 'doc' }] }) : response();
  } }) });
  return { source, calls };
}

async function read(source, directory, includeFiles = true) {
  const catalog = await source.discover({});
  const messages = [];
  const transfer = directory === undefined ? undefined : { directory, stagingDirectory: directory };
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append', include_files: includeFiles }] },
  undefined, undefined, undefined, transfer)) messages.push(message);
  return messages.filter((message) => message.type === 'RECORD').map((message) => message.record);
}

test('Declarative file uploads stage validated bytes and can omit file downloads', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'declarative-upload-'));
  const { source, calls } = fixture({ allowed_extensions: ['.PDF'], allowed_content_types: ['application/pdf'],
    max_file_size_bytes: '100' });
  try {
    assert.equal((await source.discover({})).streams[0].is_file_based, true);
    await assert.rejects(read(source), /staging directory/u);
    const [record] = await read(source, directory);
    assert.deepEqual(record.data, { name: 'nested/doc.pdf', url: 'doc' });
    assert.equal(record.file_reference.source_file_relative_path, 'documents/nested/doc.pdf');
    assert.equal(await readFile(record.file_reference.staging_file_url, 'utf8'), '%PDF-1.7\ncontents');
    assert.deepEqual(calls, ['/list', '/download/doc']);
    const [metadata] = await read(source, undefined, false);
    assert.equal(metadata.file_reference, undefined);
    assert.deepEqual(calls, ['/list', '/download/doc', '/list']);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('Declarative file uploads extract JSON content and reject invalid downloads', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'declarative-extract-'));
  try {
    const good = fixture({ file_extractor: extractor('content') }, () => Response.json({ content: 'hello' }));
    const [record] = await read(good.source, directory);
    assert.equal(await readFile(record.file_reference.staging_file_url, 'utf8'), 'hello');
    await rm(join(directory, 'documents'), { recursive: true });
    for (const [options, response, message] of [
      [{ file_extractor: extractor('content') }, () => new Response('{broken', {
        headers: { 'content-type': 'application/json' } }), /decoded as JSON/u],
      [{ file_extractor: extractor('content') }, () => Response.json({ content: 3 }), /string or byte array/u],
      [{ download_target_extractor: extractor('missing') }, () => new Response('unused'), /URL string/u],
      [{ filename_extractor: '{{ record.missing }}' }, () => new Response('unused'), /relative path/u],
      [{ filename_extractor: '../escape.pdf' }, () => new Response('unused'), /staging directory/u],
      [{ allowed_extensions: ['pdf'] }, () => new Response('wrong'), /file bytes/u],
      [{ allowed_content_types: ['application/pdf'] }, () => new Response('wrong'), /Content-Type/u],
      [{ max_file_size_bytes: 3 }, () => new Response('longer'), /download limit/u],
    ]) {
      const { source } = fixture(options, response);
      await assert.rejects(read(source, directory), message);
    }
    assert.deepEqual(await readdir(directory), ['documents']);
    assert.deepEqual(await readdir(join(directory, 'documents')), ['nested']);
    assert.deepEqual(await readdir(join(directory, 'documents', 'nested')), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
