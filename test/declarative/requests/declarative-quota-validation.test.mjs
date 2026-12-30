import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const quota = { type: 'TokenQuota', name: 'default', remaining_path: ['remaining'], reset_path: ['reset'] };
const status = { type: 'QuotaStatusSource', url: 'https://example.com/quota' };
const auth = { type: 'RateLimitedMultipleTokenAuthenticator', tokens: ' one | two ', token_delimiter: '|',
  quota_status_source: status, quotas: [quota], budget_reserve_fraction: 0, budget_min_reserve: 0 };

function source(authenticator, fetcher) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items', authenticator },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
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

test('validates quota authenticator settings before sending requests', async () => {
  const never = async () => assert.fail('Invalid settings must not send requests');
  for (const [settings, expected] of [
    [{ tokens: null }, /tokens must be a string or array/u],
    [{ tokens: ' | ' }, /at least one token/u],
    [{ token_delimiter: '' }, /token_delimiter/u],
    [{ quota_status_source: { ...status, http_method: 'DELETE' } }, /http_method must be GET or POST/u],
    [{ quota_status_source: { ...status, unavailable_status_codes: ['bad'] } }, /unavailable_status_codes/u],
    [{ quotas: [] }, /at least one quota pool/u],
    [{ quotas: [quota, quota] }, /duplicated/u],
    [{ quotas: [{ ...quota, matchers: {} }] }, /matchers must be an array/u],
    [{ quotas: [{ ...quota, remaining_path: [] }] }, /remaining_path and reset_path/u],
    [{ max_wait_time: 'P1M' }, /fixed-length/u],
    [{ budget_reserve_fraction: -1 }, /budget_reserve_fraction/u],
    [{ budget_min_reserve: -1 }, /budget_min_reserve/u],
  ]) await assert.rejects(read(source({ ...auth, ...settings }, never)), expected, JSON.stringify(settings));
});

test('accepts delimited tokens and a configured quota request header', async () => {
  const calls = [];
  const reader = source({ ...auth, header: 'X-Token', auth_method: 'Token',
    quota_status_source: { ...status, http_method: 'POST', request_headers: { 'X-Client': 'fixture' } } },
  async (input, init) => {
    const url = new URL(input);
    const headers = new Headers(init.headers);
    calls.push([url.pathname, init.method, headers.get('x-token')]);
    if (url.pathname === '/quota') {
      assert.equal(headers.get('x-client'), 'fixture');
      return Response.json({ remaining: '2', reset: new Date(Date.now() + 3600_000).toISOString() });
    }
    return Response.json({ rows: [{ ok: true }] });
  });
  assert.deepEqual(await read(reader), [{ ok: true }]);
  assert.deepEqual(calls, [['/quota', 'POST', 'Token one'], ['/quota', 'POST', 'Token two'],
    ['/items', 'GET', 'Token one']]);
});
