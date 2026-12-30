import assert from 'node:assert/strict';
import test from 'node:test';
import { JWT, OAuth2Client } from 'google-auth-library';
import { GoogleSearchConsoleSource } from '../../dist/connectors/google-search-console.js';

const config = {
  authorization: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' },
  site_urls: ['https://example.com/'], start_date: '2025-01-01', end_date: '2025-01-01',
  requests_per_minute: 1200,
};

function accelerateWaits(t) {
  const original = globalThis.setTimeout;
  const waits = [];
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    waits.push(milliseconds);
    return original(callback, Math.min(milliseconds, 2), ...args);
  });
  return waits;
}

function errorResponse(status, message, headers) {
  return Response.json({ error: { message } }, { status, headers });
}

test('Search Console refreshes credentials and waits for both quota types', async (t) => {
  const waits = accelerateWaits(t);
  const clients = [];
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    clients.push(this);
    return new Headers({ authorization: 'Bearer fixture' });
  });
  let requests = 0;
  const source = new GoogleSearchConsoleSource({ fetcher: async (_url, init) => {
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer fixture');
    switch (++requests) {
      case 1: return errorResponse(401, 'expired');
      case 2: return errorResponse(429, 'Search Analytics QPS quota exceeded', { 'retry-after': '1' });
      case 3: return errorResponse(403, 'Search Analytics load quota exceeded');
      default: return Response.json({ permissionLevel: 'siteOwner' });
    }
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  assert.equal(requests, 4);
  assert.notEqual(clients[0], clients[1]);
  assert.equal(clients[1], clients[2]);
  assert.equal(clients[2], clients[3]);
  assert.ok(waits.includes(1000));
  assert.ok(waits.includes(900_000));
});

test('Search Console handles retry dates and exhausted quota and network retries', async (t) => {
  const waits = accelerateWaits(t);
  const now = Date.parse('2025-01-01T00:00:00Z');
  t.mock.method(Date, 'now', () => now);
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  let requests = 0;
  const source = new GoogleSearchConsoleSource({ fetcher: async () => {
    requests += 1;
    return errorResponse(429, 'quota', { 'retry-after': new Date(now + 5000).toUTCString() });
  } });
  const quota = await source.check(config);
  assert.equal(quota.status, 'FAILED');
  assert.match(quota.message, /qps quota remained exceeded/u);
  assert.equal(requests, 6);
  assert.equal(waits.filter((delay) => delay === 5000).length, 5);

  requests = 0;
  const network = new GoogleSearchConsoleSource({ fetcher: async () => {
    requests += 1;
    throw new Error('offline');
  } });
  const failure = await network.check(config);
  assert.match(failure.message, /request failed after retrying/u);
  assert.equal(requests, 6);
  for (const delay of [1000, 2000, 4000, 8000, 16_000]) assert.ok(waits.includes(delay));
});

test('Search Console cancels a pending retry and reports terminal responses', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  const controller = new AbortController();
  const reason = new Error('cancelled');
  let requests = 0;
  const source = new GoogleSearchConsoleSource({ fetcher: async () => {
    requests += 1;
    setImmediate(() => controller.abort(reason));
    return errorResponse(429, 'quota');
  } });
  await assert.rejects(source.check(config, controller.signal), (error) => error === reason);
  assert.equal(requests, 1);

  for (const [status, expected] of [
    [401, /rejected.*credentials/u], [403, /could not be verified or accessed/u],
    [404, /could not find/u], [500, /HTTP 500/u],
  ]) {
    const failing = new GoogleSearchConsoleSource({ fetcher: async () => errorResponse(status, 'failure') });
    const waits = accelerateWaits(t);
    const result = await failing.check(config);
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, expected);
    if (status === 401) assert.ok(waits.length >= 5);
    t.mock.restoreAll();
    t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  }
});

test('Search Console creates a service account with the property scope', async (t) => {
  const auth = t.mock.method(JWT.prototype, 'getRequestHeaders', async function () {
    assert.equal(this.email, 'service@example.com');
    assert.equal(this.subject, 'owner@example.com');
    assert.deepEqual(this.scopes, ['https://www.googleapis.com/auth/webmasters.readonly']);
    return new Headers({ authorization: 'Bearer service' });
  });
  const source = new GoogleSearchConsoleSource({ fetcher: async () => Response.json({ permissionLevel: 'siteOwner' }) });
  const authorization = { auth_type: 'Service', email: 'owner@example.com',
    service_account_info: JSON.stringify({ type: 'service_account', client_email: 'service@example.com', private_key: 'fixture' }) };
  assert.equal((await source.check({ ...config, authorization })).status, 'SUCCEEDED');
  assert.equal(auth.mock.callCount(), 1);
  assert.equal((await source.check({ ...config, authorization: { ...authorization, service_account_info: '{}' } })).status, 'FAILED');
  assert.equal((await source.check({ ...config, authorization: { auth_type: 'Other' } })).status, 'FAILED');
});
