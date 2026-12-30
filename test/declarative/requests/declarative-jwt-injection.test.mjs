import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(option, requester, fetcher) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        authenticator: { type: 'JwtAuthenticator', algorithm: 'HS256', secret_key: '{{ config.key }}',
          base64_encode_secret_key: true, request_option: { type: 'RequestOption', ...option } }, ...requester },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
}

function verify(token) {
  const [header, payload, signature] = token.split('.');
  assert.deepEqual(JSON.parse(Buffer.from(header, 'base64url')), { typ: 'JWT', alg: 'HS256' });
  assert.ok(Number.isInteger(JSON.parse(Buffer.from(payload, 'base64url')).exp));
  assert.equal(signature, createHmac('sha256', Buffer.from('key').toString('base64'))
    .update(`${header}.${payload}`).digest('base64url'));
}

test('injects signed JWTs into query, form and nested JSON requests', async () => {
  for (const [option, requester, extract] of [
    [{ inject_into: 'request_parameter', field_name: 'token' }, {}, (url) => new URL(url).searchParams.get('token')],
    [{ inject_into: 'body_data', field_name: 'token' }, { http_method: 'POST', request_body_data: { query: 'items' } },
      (_url, init) => { assert.equal(init.body.get('query'), 'items'); return init.body.get('token'); }],
    [{ inject_into: 'body_json', field_name: 'token' }, { http_method: 'POST', request_body_json: { query: 'items' } },
      (_url, init) => { const body = JSON.parse(init.body); assert.equal(body.query, 'items'); return body.token; }],
    [{ inject_into: 'body_json', field_path: ['auth', 'token'] },
      { http_method: 'POST', request_body_json: { auth: 'previous', query: 'items' } },
      (_url, init) => { const body = JSON.parse(init.body); assert.equal(body.query, 'items'); return body.auth.token; }],
  ]) {
    let requests = 0;
    const reader = source(option, requester, async (url, init) => {
      requests++;
      verify(extract(url, init));
      return Response.json({ rows: [{ id: 1 }] });
    });
    const stream = (await reader.discover({ key: 'key' })).streams[0];
    const rows = [];
    for await (const message of await reader.read({ key: 'key' }, { streams: [{ stream,
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
      if (message.type === 'RECORD') rows.push(message.record.data);
    }
    assert.deepEqual(rows, [{ id: 1 }]);
    assert.equal(requests, 1);
  }
});
