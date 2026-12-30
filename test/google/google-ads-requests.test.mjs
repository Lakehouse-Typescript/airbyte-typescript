import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { GoogleAdsSource } from '../../dist/connectors/google-ads.js';

const customer = '1234567890';
const config = { credentials: { auth_type: 'AccessToken', access_token: 'token' }, customer_id: customer };
const account = () => Response.json({ results: [{ customer: { id: customer, manager: false } }] });

test('Google Ads retries throttled and failed requests without retaining abort listeners', async (t) => {
  const controller = new AbortController();
  const originalTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, duration, ...args) => originalTimeout(callback, duration === 500 ? 1 : duration, ...args));
  let calls = 0;
  const source = new GoogleAdsSource({ fetcher: async () => {
    calls += 1;
    if (calls === 1) throw new Error('connection reset');
    if (calls === 2) return Response.json({ error: { message: 'limited' } }, { status: 429, headers: { 'retry-after': '0.01' } });
    if (calls === 3) return Response.json({}, { status: 503, headers: { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' } });
    return account();
  } });
  assert.deepEqual(await source.check(config, controller.signal), { status: 'SUCCEEDED' });
  assert.equal(calls, 4);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
});

test('Google Ads cancels a retry delay and preserves the abort reason', async () => {
  const controller = new AbortController();
  const reason = new Error('cancelled by caller');
  let calls = 0;
  const source = new GoogleAdsSource({ fetcher: async () => {
    calls += 1;
    setTimeout(() => controller.abort(reason), 5);
    return Response.json({}, { status: 429, headers: { 'retry-after': '60' } });
  } });
  await assert.rejects(source.check(config, controller.signal), (error) => error === reason);
  assert.equal(calls, 1);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  assert.throws(() => source.discover(config, controller.signal), (error) => error === reason);
});

test('Google Ads reports structured API errors and malformed account responses', async () => {
  for (const [response, expected] of [
    [() => Response.json({ error: { details: [{ errors: [{ message: 'first' }, {}, { message: 'second' }] }] } }, { status: 403 }), /HTTP 403: first; second/u],
    [() => Response.json({ error: { status: 'PERMISSION_DENIED' } }, { status: 403 }), /PERMISSION_DENIED/u],
    [() => new Response('denied', { status: 403 }), /HTTP 403: denied/u],
    [() => Response.json({ results: [] }), /could not be read/u],
    [() => Response.json({ results: 'bad' }), /invalid search response/u],
    [() => new Response('{', { status: 200 }), /invalid JSON/u],
  ]) {
    const source = new GoogleAdsSource({ fetcher: async () => response() });
    const result = await source.check(config);
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, expected);
  }
  for (const [response, expected] of [
    [() => Response.json({ resourceNames: 'bad' }), /invalid accessible customers/u],
    [() => Response.json({ resourceNames: [] }), /No Google Ads customer accounts/u],
  ]) {
    const source = new GoogleAdsSource({ fetcher: async () => response() });
    const result = await source.check({ credentials: config.credentials });
    assert.match(result.message, expected);
  }
});

test('Google Ads waits for OAuth token persistence before making requests', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    this.emit('tokens', { access_token: 'fresh', refresh_token: 'rotated', expiry_date: 123 });
    return new Headers({ authorization: 'Bearer fresh' });
  });
  let persisted = false;
  const updates = [];
  const source = new GoogleAdsSource({
    onOAuthTokenUpdated: async (update) => {
      updates.push(update);
      await new Promise((resolve) => setTimeout(resolve, 1));
      persisted = true;
    },
    fetcher: async (_url, init) => {
      assert.equal(persisted, true);
      assert.equal(new Headers(init.headers).get('authorization'), 'Bearer fresh');
      return account();
    },
  });
  const result = await source.check({ credentials: { client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' }, customer_id: customer });
  assert.equal(result.status, 'SUCCEEDED');
  assert.deepEqual(updates, [{ accessToken: 'fresh', refreshToken: 'rotated', expiresAt: 123 }]);
});

test('Google Ads validates custom queries, primary keys and account settings', () => {
  const source = new GoogleAdsSource();
  for (const custom of [
    {}, { name: 'bad-name', query: 'SELECT a FROM b' }, { name: 'name', query: 'DELETE FROM b' },
    { name: 'name', query: 'SELECT a FROM b; SELECT x FROM y' },
    { name: 'name', query: 'SELECT {{a}} FROM b' }, { name: 'name', query: 'SELECT a' },
    { name: 'name', query: 'SELECT a + b FROM c' }, { name: 'name', query: 'SELECT a FROM b', primary_key: [[]] },
    { name: 'customer', query: 'SELECT a FROM b' },
  ]) {
    assert.throws(() => source.discover({ ...config, custom_queries_array: [custom] }));
  }
  for (const change of [
    { customer_id: 123 }, { customer_ids: [1] }, { login_customer_id: 'bad' },
    { start_date: 'bad' }, { conversion_window_days: 91 }, { customer_status_filter: [1] },
    { custom_queries: '{}' }, { custom_queries_array: 'bad' },
  ]) assert.throws(() => source.discover({ ...config, ...change }));
  const custom = source.discover({ ...config, custom_queries: JSON.stringify([
    { name: 'custom', custom_query: 'SELECT customer.id FROM customer;', primary_key: [['customer_id']] },
  ]) }).streams.find((stream) => stream.name === 'custom');
  assert.deepEqual(custom.source_defined_primary_key, [['customer_id']]);
});
