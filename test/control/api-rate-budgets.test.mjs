import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { HubSpotSource } from '../../dist/connectors/hubspot.js';
import { ShopifySource } from '../../dist/connectors/shopify.js';

function captureBudget(t) {
  let budget;
  const setApiBudget = HttpClient.prototype.setApiBudget;
  t.mock.method(HttpClient.prototype, 'setApiBudget', function (configuration, value) {
    budget = value;
    return setApiBudget.call(this, configuration, value);
  });
  return () => {
    assert.ok(budget, 'the source attaches a request budget');
    return budget;
  };
}

test('HubSpot budgets honor rate limits and cancel pending requests', async (t) => {
  const getBudget = captureBudget(t);
  const source = new HubSpotSource({ fetcher: async () => Response.json({ results: [] }) });
  assert.equal((await source.check({ access_token: 'token', call_rate_limit_per_second: 100 })).status, 'SUCCEEDED');
  const budget = getBudget();
  const url = 'https://api.hubapi.com/crm/objects/contacts';
  for (const headers of [
    { 'retry-after': '2' },
    { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' },
    { 'retry-after': 'invalid' },
  ]) {
    await budget.updateFromResponse(url, {}, new Response('', { status: 429, headers }));
    const controller = new AbortController();
    const pending = budget.acquireCall(url, {}, controller.signal);
    const reason = new Error('cancelled');
    controller.abort(reason);
    await assert.rejects(pending, (error) => error === reason);
  }
  const reason = new Error('already cancelled');
  await assert.rejects(budget.acquireCall(url, {}, AbortSignal.abort(reason)), (error) => error === reason);
});

test('HubSpot retries temporary responses and reports permanent failures', async (t) => {
  const waits = [];
  const setTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    if (milliseconds >= 250 && milliseconds <= 60000) {
      waits.push(milliseconds);
      return setTimeout(callback, 0, ...args);
    }
    return setTimeout(callback, milliseconds, ...args);
  });
  const config = { access_token: 'token', call_rate_limit_per_second: 100 };
  for (const [status, headers, minimumWait] of [
    [429, { 'retry-after': '0' }, 250], [429, { 'retry-after': 'invalid' }, 1000],
    [423, {}, 5000], [477, {}, 5000], [503, {}, 5000],
  ]) {
    let calls = 0;
    const start = waits.length;
    const source = new HubSpotSource({ fetcher: async () => ++calls === 1
      ? new Response('temporary', { status, headers }) : Response.json({ results: [] }) });
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    assert.equal(calls, 2);
    assert.ok(waits.slice(start).some((wait) => wait >= minimumWait), `${status}: ${waits.slice(start)}`);
  }
  const denied = new HubSpotSource({ fetcher: async () => new Response('denied', { status: 401 }) });
  assert.equal((await denied.check(config)).status, 'FAILED');
});

test('Shopify budgets apply reported costs and cancel waits for restored capacity', async (t) => {
  const getBudget = captureBudget(t);
  const source = new ShopifySource({ fetcher: async () => Response.json({ data: { shop: { id: 'shop' } } }) });
  assert.equal((await source.check({ shop: 'example.myshopify.com', access_token: 'token' })).status, 'SUCCEEDED');
  const budget = getBudget();
  const url = 'https://example.myshopify.com/admin/api/2026-10/graphql.json';
  const cost = (throttleStatus) => Response.json({ extensions: { cost: { throttleStatus } } });
  await budget.updateFromResponse(url, {}, cost({ maximumAvailable: 500, currentlyAvailable: 0, restoreRate: 1 }));
  const controller = new AbortController();
  const pending = budget.acquireCall(url, {}, controller.signal);
  const reason = new Error('cancelled');
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  await assert.rejects(budget.acquireCall(url, {}, AbortSignal.abort(reason)), (error) => error === reason);
  await budget.updateFromResponse(url, {}, cost({ maximumAvailable: 50, currentlyAvailable: 500, restoreRate: 100 }));
  await budget.acquireCall(url, {});
  await budget.updateFromResponse(url, {}, new Response('invalid JSON'));
  await budget.acquireCall(url, {});
});
