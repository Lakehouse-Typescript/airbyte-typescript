import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { DeclarativeManifestSource, loadDeclarativeSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const spec = { type: 'Spec', connection_specification: { type: 'object' } };
const schema_loader = { type: 'InlineSchemaLoader', schema: { type: 'object' } };
const record_selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };

test('joins declarative paths to the complete base URL', async () => {
  const paths = ['/', '', '{{ config.empty }}', '/child', 'child', '///child', 'https://other.example/item'];
  const streams = paths.map((path, index) => ({ type: 'DeclarativeStream', name: 'items' + index, schema_loader,
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url_base: 'https://example.com/api/graphql', path },
      record_selector } }));
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    calls.push(String(url));
    return Response.json({ rows: [] });
  } });
  const source = new DeclarativeManifestSource({ spec, check: { type: 'CheckStream', stream_names: ['items0'] }, streams }, { client });
  const catalog = await source.discover({ empty: '' });
  for (const stream of catalog.streams) {
    for await (const _message of await source.read({ empty: '' }, { streams: [{
      stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    }] })) {}
  }
  assert.deepEqual(calls, [
    'https://example.com/api/graphql', 'https://example.com/api/graphql', 'https://example.com/api/graphql',
    'https://example.com/api/graphql/child', 'https://example.com/api/graphql/child', 'https://example.com/api/graphql/child',
    'https://other.example/item',
  ]);
});

test('joins asynchronous requester paths to the complete base URL', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    calls.push(String(url));
    return new Response('failed', { status: 400 });
  } });
  const source = new DeclarativeManifestSource({ spec, check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', schema_loader,
      retriever: { type: 'AsyncRetriever',
        creation_requester: { type: 'HttpRequester', url_base: 'https://example.com/api', path: '/create', http_method: 'POST' },
        polling_requester: { type: 'HttpRequester', url_base: 'https://example.com/api', path: '/poll' },
        download_requester: { type: 'HttpRequester', url_base: 'https://example.com/api', path: '/download' },
        status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
        status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'] },
        record_selector,
      },
    }],
  }, { client });
  const catalog = await source.discover({});
  await assert.rejects(async () => {
    for await (const _message of await source.read({}, { streams: [{
      stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
    }] })) {}
  }, /400|failed/u);
  assert.deepEqual(calls, Array(3).fill('https://example.com/api/create'));
});

test('sends bundled Linear requests to the GraphQL endpoint', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    calls.push({ url: String(url), method: init.method, body: JSON.parse(init.body) });
    return Response.json({ data: { issues: { nodes: [{ id: 'issue' }], pageInfo: { hasNextPage: false } } } });
  } });
  const source = await loadDeclarativeSource(fileURLToPath(new URL('../../../dist/connectors/linear/manifest.yaml', import.meta.url)), { client });
  const config = { credentials: { auth_type: 'API Key', api_key: 'local' } };
  const catalog = await source.discover(config);
  const records = [];
  for await (const message of await source.read(config, { streams: [{
    stream: catalog.streams.find((stream) => stream.name === 'issues'), sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) if (message.type === 'RECORD') records.push(message.record.data.id);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'https://api.linear.app/graphql');
  assert.equal(calls[0].method, 'POST');
  assert.match(calls[0].body.query, /^query Issues/u);
  assert.deepEqual(records, ['issue']);
});
