import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(fetcher, overrides = {}) {
  const authenticator = {
    type: 'RateLimitedMultipleTokenAuthenticator', tokens: ['one'],
    header: 'X-Token', max_wait_time: 'PT0.05S', budget_reserve_fraction: 0, budget_min_reserve: 0,
    quota_status_source: { type: 'QuotaStatusSource', url: 'https://example.com/quota',
      http_method: 'POST', request_headers: { 'X-Client': 'fixture' }, unavailable_status_codes: [403] },
    quotas: [{ type: 'TokenQuota', name: 'default', remaining_path: ['remaining'], reset_path: ['reset'],
      limit_path: ['limit'], remaining_header: 'X-Remaining', reset_header: 'X-Reset',
      limit_header: 'X-Limit', exhaustion_status_codes: [429] }],
    ...overrides,
  };
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', authenticator },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
}

async function read(reader) {
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('refreshes exhausted quotas when the reset is within the wait budget', async () => {
  let quotaCalls = 0;
  const reader = source(async (url, init) => {
    const headers = new Headers(init.headers);
    assert.equal(headers.get('x-token'), 'Bearer one');
    if (new URL(url).pathname === '/quota') {
      assert.equal(init.method, 'POST');
      assert.equal(headers.get('x-client'), 'fixture');
      quotaCalls += 1;
      return Response.json({ remaining: quotaCalls === 1 ? '0' : '2', limit: '2',
        reset: quotaCalls === 1 ? new Date(Date.now() - 1000).toISOString() : Date.now() + 3600000 });
    }
    return Response.json({ rows: [{ ok: true }] });
  });
  assert.deepEqual(await read(reader), [{ ok: true }]);
  assert.equal(quotaCalls, 2);
});

test('reports an exhausted quota whose reset exceeds the wait budget', async () => {
  let requests = 0;
  const reader = source(async (url) => {
    requests += 1;
    assert.equal(new URL(url).pathname, '/quota');
    return Response.json({ remaining: 0, limit: 2, reset: Math.floor(Date.now() / 1000) + 3600 });
  });
  await assert.rejects(read(reader), /next reset exceeds max_wait_time/u);
  assert.equal(requests, 1);
});

test('continues with an untracked token when quota status is unavailable', async () => {
  const calls = [];
  const reader = source(async (url, init) => {
    calls.push(new URL(url).pathname);
    assert.equal(new Headers(init.headers).get('x-token'), 'Bearer one');
    return new URL(url).pathname === '/quota'
      ? new Response(null, { status: 403 })
      : Response.json({ rows: [{ ok: true }] });
  });
  assert.deepEqual(await read(reader), [{ ok: true }]);
  assert.deepEqual(calls, ['/quota', '/items']);
});

test('reports malformed quota responses with the affected field', async () => {
  for (const [response, error] of [
    [() => new Response('{'), /valid JSON/u],
    [() => Response.json([]), /JSON object/u],
    [() => Response.json({ reset: 1 }), /remaining path/u],
    [() => Response.json({ remaining: 'many', reset: 1 }), /remaining.*integer/u],
    [() => Response.json({ remaining: 1, reset: 'never' }), /reset.*epoch timestamp/u],
    [() => Response.json({ remaining: 1, reset: 1 }), /limit path/u],
    [() => new Response(null, { status: 500 }), /HTTP 500/u],
  ]) await assert.rejects(read(source(async () => response())), error);
});
