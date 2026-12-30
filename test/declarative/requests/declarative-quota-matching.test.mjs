import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const matcher = {
  method: 'post', url_base: 'https://api.example.com', url_path_pattern: '^/items$',
  params: { kind: 'active' }, headers: { 'X-Kind': 'active' },
};

function source(request, match = matcher) {
  const authenticator = {
    type: 'RateLimitedMultipleTokenAuthenticator', tokens: ['a', 'b'],
    budget_reserve_fraction: 0, budget_min_reserve: 0,
    quota_status_source: { type: 'QuotaStatusSource', url: 'https://api.example.com/quota' },
    quotas: [
      { type: 'TokenQuota', name: 'default', remaining_path: ['default'], reset_path: ['reset'] },
      { type: 'TokenQuota', name: 'special', remaining_path: ['special'], reset_path: ['reset'], matchers: [match] },
    ],
  };
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    const authorization = new Headers(init.headers).get('authorization');
    if (url.pathname === '/quota') {
      const first = authorization === 'Bearer a';
      return Response.json({ default: first ? 2 : 0, special: first ? 0 : 2, reset: Date.now() + 3600_000 });
    }
    return Response.json({ rows: [{ authorization }] });
  } });
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', ...request, authenticator },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client });
}

async function read(reader) {
  const catalog = await reader.discover({});
  const rows = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') rows.push(message.record.data);
  }
  return rows;
}

test('quota matchers select a pool by method, origin, path, query and headers', async () => {
  const request = { url: 'https://api.example.com/items/?kind=active', http_method: 'POST',
    request_headers: { 'X-Kind': 'active' } };
  const cases = [
    [request, 'Bearer b'],
    [{ ...request, http_method: 'GET' }, 'Bearer a'],
    [{ ...request, url: 'https://other.example.com/items/?kind=active' }, 'Bearer a'],
    [{ ...request, url: 'https://api.example.com/other/?kind=active' }, 'Bearer a'],
    [{ ...request, url: 'https://api.example.com/items/?kind=other' }, 'Bearer a'],
    [{ ...request, request_headers: { 'X-Kind': 'other' } }, 'Bearer a'],
  ];
  for (const [candidate, authorization] of cases) {
    assert.deepEqual(await read(source(candidate)), [{ authorization }]);
  }
});

test('quota matchers report invalid regular expressions', async () => {
  await assert.rejects(read(source({ url: 'https://api.example.com/items' },
    { ...matcher, url_path_pattern: '[' })), /url_path_pattern must be a valid regular expression/u);
});
