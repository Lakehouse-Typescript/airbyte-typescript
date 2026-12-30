import assert from 'node:assert/strict';
import test from 'node:test';
import { ShopifySource } from '../../dist/connectors/shopify.js';

const config = {
  shop: 'example.myshopify.com', access_token: 'token', start_date: '2024-01-01T00:00:00Z',
  page_size: 2, lookback_window_minutes: 5,
};
async function collect(iterator) { const result = []; for await (const value of iterator) result.push(value); return result; }
function configured(catalog, name, syncMode = 'full_refresh') {
  return { streams: [{ stream: catalog.streams.find((stream) => stream.name === name),
    sync_mode: syncMode, destination_sync_mode: 'append' }] };
}
const records = (messages) => messages.filter((message) => message.type === 'RECORD').map(({ record }) => record.data);

test('Shopify reads GraphQL shop and paginated incremental connections', async () => {
  const requests = [];
  const source = new ShopifySource({ fetcher: async (input, init) => {
    const url = new URL(input);
    const body = JSON.parse(init.body);
    requests.push({ url, body });
    assert.equal(new Headers(init.headers).get('X-Shopify-Access-Token'), 'token');
    assert.equal(init.method, 'POST');
    if (body.query.includes('ShopifyShop')) return Response.json({ data: { shop: { id: 'shop', name: 'Store' } } });
    assert.match(body.query, /orders: orders/u);
    assert.match(body.query, /sortKey: UPDATED_AT/u);
    if (body.variables.after === 'next') {
      return Response.json({ data: { orders: { edges: [{ node: { id: '2', updatedAt: '2024-02-02T00:00:00Z' } }],
        pageInfo: { hasNextPage: false } } } });
    }
    return Response.json({ data: { orders: { edges: [{ node: { id: '1', updatedAt: '2024-02-01T00:00:00Z' } }],
      pageInfo: { hasNextPage: true, endCursor: 'next' } } },
      extensions: { cost: { throttleStatus: { maximumAvailable: 1000, currentlyAvailable: 900, restoreRate: 50 } } } });
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = source.discover(config);
  assert.ok(catalog.streams.length >= 15);
  const saved = { type: 'STREAM', stream: { stream_descriptor: { name: 'orders' },
    stream_state: { updatedAt: '2024-01-15T00:00:00Z' } } };
  const result = await collect(source.read(config, configured(catalog, 'orders', 'incremental'), [saved]));
  assert.deepEqual(records(result).map(({ id }) => id), ['1', '2']);
  assert.equal(result.at(-1).state.stream.stream_state.updatedAt, '2024-02-02T00:00:00Z');
  assert.equal(requests[1].body.variables.search, 'updated_at:>=2024-01-14T23:55:00.000Z');
  assert.equal(requests[2].body.variables.after, 'next');
});

test('Shopify REST follows link cursors and keeps numeric and date cursors separate', async () => {
  const requests = [];
  const source = new ShopifySource({ fetcher: async (input, init) => {
    const url = new URL(input);
    requests.push(url);
    assert.equal(init.method, 'GET');
    if (url.pathname.endsWith('/collects.json')) {
      if (url.searchParams.has('page_info')) return Response.json({ collects: [{ id: 11 }] });
      return Response.json({ collects: [{ id: 9 }, { id: 10 }, null] }, {
        headers: { link: '<https://example.myshopify.com/admin/api/2026-10/collects.json?page_info=next&limit=2>; rel="next"' },
      });
    }
    if (url.pathname.endsWith('/checkouts.json')) return Response.json({ checkouts: [{ id: 'checkout', updated_at: '2024-02-01T00:00:00Z' }] });
    throw new Error('Unexpected Shopify request ' + url);
  } });
  const catalog = source.discover(config);
  const saved = { type: 'STREAM', stream: { stream_descriptor: { name: 'collects' }, stream_state: { id: 8 } } };
  const result = await collect(source.read(config, configured(catalog, 'collects', 'incremental'), [saved]));
  assert.deepEqual(records(result).map(({ id }) => id), [9, 10, 11]);
  assert.equal(result.at(-1).state.stream.stream_state.id, 11);
  assert.equal(requests[0].searchParams.get('since_id'), '8');
  assert.equal(requests[1].searchParams.get('page_info'), 'next');
  const checkouts = await collect(source.read(config, configured(catalog, 'abandoned_checkouts', 'incremental')));
  assert.equal(records(checkouts)[0].id, 'checkout');
  assert.equal(requests[2].searchParams.get('updated_at_min'), config.start_date);
  assert.equal(requests[2].searchParams.get('status'), 'any');
});

for (const [body, message] of [
  [{ errors: [{ message: 'Access denied' }] }, /Access denied/u],
  [{ data: {} }, /missing data.orders/u],
  [{ data: { orders: { edges: [null] } } }, /without a node/u],
  [{ data: { orders: { edges: [], pageInfo: { hasNextPage: true } } } }, /endCursor/u],
]) {
  test('Shopify reports a malformed GraphQL response ' + message, async () => {
    const source = new ShopifySource({ fetcher: async () => Response.json(body) });
    await assert.rejects(collect(source.read(config, configured(source.discover(config), 'orders'))), message);
  });
}

test('Shopify validates store, API version, page size and incremental dates', async () => {
  const source = new ShopifySource({ fetcher: async () => { throw new Error('Unexpected request'); } });
  const catalog = source.discover(config);
  for (const [settings, message] of [
    [{ shop: 'example.com' }, /store domain/u],
    [{ api_version: '2026-02' }, /quarterly/u],
    [{ page_size: 251 }, /page_size/u],
    [{ start_date: 'bad' }, /ISO 8601/u],
    [{ lookback_window_minutes: -1 }, /lookback/u],
  ]) {
    await assert.rejects(collect(source.read({ ...config, ...settings }, configured(catalog, 'orders', 'incremental'))), message);
  }
});

test('Shopify waits for throttled requests using Retry-After or a default', async (t) => {
  const waits = [];
  const originalTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, duration, ...args) => {
    if (duration >= 500 && duration <= 5_000) {
      waits.push(duration);
      return originalTimeout(callback, 0, ...args);
    }
    return originalTimeout(callback, duration, ...args);
  });
  for (const [headers, expected] of [
    [{}, 1_000], [{ 'retry-after': 'invalid' }, 1_000], [{ 'retry-after': '2.5' }, 2_500],
  ]) {
    let calls = 0;
    const source = new ShopifySource({ fetcher: async () => {
      calls += 1;
      return calls === 1 ? Response.json({}, { status: 429, headers })
        : Response.json({ data: { shop: { id: 'shop' } } });
    } });
    const messages = await collect(source.read(config, configured(source.discover(config), 'shop')));
    assert.equal(records(messages)[0].id, 'shop');
    assert.equal(calls, 2);
    assert.equal(waits.at(-1), expected);
  }
});
