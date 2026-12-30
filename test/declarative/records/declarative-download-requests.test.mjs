import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const extractor = (field) => ({ type: 'DpathExtractor', field_path: [field] });

function source(requester, fetcher, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['documents'] },
    streams: [{ type: 'DeclarativeStream', name: 'documents', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/list' },
        record_selector: { type: 'RecordSelector', extractor: extractor('rows') } },
      file_uploader: { type: 'FileUploader', requester, download_target_extractor: extractor('url'),
        filename_extractor: '{{ record.name }}' },
    }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    if (new URL(url).pathname === '/list') return Response.json({ rows: [{ name: 'document.txt', url: 'document' }] });
    return fetcher(url, init);
  } }), ...options });
}

async function read(reader, directory) {
  const catalog = await reader.discover({ token: 'secret' });
  const records = [];
  for await (const message of await reader.read({ token: 'secret' }, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append', include_files: true }] },
  undefined, undefined, undefined, { directory, stagingDirectory: directory })) {
    if (message.type === 'RECORD') records.push(message.record);
  }
  return records;
}

test('downloads files with rendered parameters and authentication in each request location', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-download-'));
  try {
    for (const location of ['header', 'request_parameter', 'body_data', 'body_json']) {
      const option = { type: 'RequestOption', inject_into: location,
        ...(location === 'body_json' ? { field_path: ['auth', 'credential'] } : { field_name: 'credential' }) };
      const requester = { type: 'HttpRequester', url_base: 'https://example.com/',
        path: 'download/{{ download_target }}', http_method: 'POST',
        request_parameters: { format: ['text', 'plain'] }, request_headers: { 'X-Format': 'text' },
        authenticator: { type: 'SessionTokenAuthenticator',
          login_requester: { type: 'HttpRequester', url: 'https://example.com/login' },
          session_token_path: ['token'], request_authentication: {
            type: 'ApiKey', api_token: '{{ session_token }}', inject_into: option,
          } },
        ...(location === 'body_data' ? { request_body_data: { tags: ['one', 'two'] } } : {}),
        ...(location === 'body_json' ? { request_body_json: { filter: { active: true } } } : {}),
      };
      let calls = 0;
      const reader = source(requester, async (url, init) => {
        const parsed = new URL(url), headers = new Headers(init.headers);
        if (parsed.pathname === '/login') return Response.json({ token: 'secret' });
        calls++;
        assert.equal(parsed.pathname, '/download/document');
        assert.deepEqual(parsed.searchParams.getAll('format'), ['text', 'plain']);
        assert.equal(headers.get('x-format'), 'text');
        assert.equal(init.method, 'POST');
        if (location === 'header') assert.equal(headers.get('credential'), 'secret');
        if (location === 'request_parameter') assert.equal(parsed.searchParams.get('credential'), 'secret');
        if (location === 'body_data') {
          const body = new URLSearchParams(init.body);
          assert.deepEqual(body.getAll('tags'), ['one', 'two']);
          assert.equal(body.get('credential'), 'secret');
          assert.equal(headers.get('content-type'), 'application/x-www-form-urlencoded');
        }
        if (location === 'body_json') {
          assert.deepEqual(JSON.parse(init.body), { filter: { active: true }, auth: { credential: 'secret' } });
          assert.equal(headers.get('content-type'), 'application/json');
        }
        return new Response('document contents', { headers: { 'content-type': 'text/plain' } });
      });
      const directory = join(root, location);
      await mkdir(directory);
      const [record] = await read(reader, directory);
      assert.equal(calls, 1);
      assert.equal(await readFile(record.file_reference.staging_file_url, 'utf8'), 'document contents');
    }
  } finally { await rm(root, { recursive: true, force: true }); }
});

test('reports ignored downloads and conflicting custom authorization', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-download-'));
  try {
    const ignored = source({ type: 'HttpRequester', url: 'https://example.com/download', error_handler: {
      type: 'DefaultErrorHandler', response_filters: [{ type: 'HttpResponseFilter', action: 'IGNORE', http_codes: [404] }],
    } }, async () => new Response('missing', { status: 404 }));
    await assert.rejects(read(ignored, root), /response was ignored/u);
    class Request {
      getUrl() { return 'https://example.com/download'; }
      getRequestHeaders() { return { Authorization: 'custom' }; }
    }
    const conflicting = source({ type: 'CustomRequester', class_name: 'Request', authenticator: {
      type: 'BearerAuthenticator', api_token: '{{ config.token }}',
    } }, async () => assert.fail('Conflicting request must not be sent'), { customRequesterClasses: new Map([['Request', Request]]) });
    await assert.rejects(read(conflicting, root), /headers conflict with authentication/u);
  } finally { await rm(root, { recursive: true, force: true }); }
});
