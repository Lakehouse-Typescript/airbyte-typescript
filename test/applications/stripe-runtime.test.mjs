import assert from 'node:assert/strict';
import test from 'node:test';
import { StripeSource } from '../../dist/connectors/stripe.js';

const config = { api_key: 'restricted-key', start_date: '2025-01-01T00:00:00Z', page_size: 2,
  call_rate_limit_per_second: 100, lookback_window_days: 2, account_id: 'acct_1', stripe_api_version: '2024-06-20' };
async function read(source, name, mode = 'full_refresh', state = []) {
  const stream = source.discover(config).streams.find((s) => s.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const m of source.read(config, { streams: [{ stream, sync_mode: mode,
    destination_sync_mode: 'append' }] }, state)) messages.push(m);
  return messages;
}
const rows = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);

test('Stripe reads account and paginated resources with account headers and incremental lookback', async () => {
  const calls = [];
  const source = new StripeSource({ fetcher: async (input, init) => {
    const url = new URL(input), headers = new Headers(init.headers);
    calls.push(url);
    assert.equal(headers.get('authorization'), 'Bearer restricted-key');
    assert.equal(headers.get('stripe-account'), 'acct_1');
    assert.equal(headers.get('stripe-version'), '2024-06-20');
    if (url.pathname.endsWith('/account')) return Response.json({ id: 'acct_1', object: 'account' });
    assert.equal(url.searchParams.get('limit'), '2');
    if (url.searchParams.has('starting_after')) return Response.json({ data: [{ id: 'c', created: 1736000000 }], has_more: false });
    return Response.json({ data: [{ id: 'a', created: 1735900000 }, { id: 'b', created: 1735950000 }], has_more: true });
  } });
  assert.deepEqual(rows(await read(source, 'account')), [{ id: 'acct_1', object: 'account' }]);
  const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'charges' }, stream_state: { created: 1735800000 } } }];
  const messages = await read(source, 'charges', 'incremental', state);
  assert.deepEqual(rows(messages).map((r) => r.id), ['a', 'b', 'c']);
  assert.equal(messages.at(-1).state.stream.stream_state.created, 1736000000);
  assert.equal(calls[1].searchParams.get('created[gte]'), String(1735800000 - 2 * 86400));
  assert.equal(calls[2].searchParams.get('starting_after'), 'b');
  await read(source, 'subscriptions');
  assert.equal(calls.at(-2).searchParams.get('status'), 'all');
});

test('Stripe retries rate limits and rejects malformed responses and settings', async () => {
  let calls = 0;
  const source = new StripeSource({ fetcher: async () => ++calls === 1
    ? Response.json({ error: { message: 'Rate limited' } }, { status: 429, headers: { 'retry-after': '0' } })
    : Response.json({ data: [{ id: 'ok', created: 1 }], has_more: false }) });
  assert.equal(rows(await read(source, 'customers'))[0].id, 'ok');
  assert.equal(calls, 2);
  for (const [name, body, pattern] of [
    ['account', {}, /object with an ID/u], ['charges', {}, /data array/u],
    ['charges', { data: [null] }, /non-object/u], ['charges', { data: [], has_more: true }, /no final record ID/u],
  ]) {
    const invalid = new StripeSource({ fetcher: async () => Response.json(body) });
    await assert.rejects(read(invalid, name), pattern);
  }
  const stream = source.discover(config).streams.find((s) => s.name === 'charges');
  for (const invalid of [{ page_size: 0 }, { stripe_api_version: '' }, { call_rate_limit_per_second: 0 },
    { start_date: 'bad' }, { lookback_window_days: -1 }, { api_base_url: 'http://example.com' }]) {
    await assert.rejects(async () => { for await (const _ of source.read({ ...config, ...invalid }, { streams: [{
      stream, sync_mode: 'incremental', destination_sync_mode: 'append',
    }] })) {} });
  }
});

test('Stripe cancels a paginated read while waiting for its request budget', async () => {
  const controller = new AbortController();
  const reason = new Error('Sync cancelled');
  let calls = 0;
  let timer;
  const source = new StripeSource({ fetcher: async () => {
    calls++;
    timer = setTimeout(() => controller.abort(reason), 25);
    return Response.json({ data: [{ id: 'first', created: 1735689600 }], has_more: true });
  } });
  const settings = { ...config, call_rate_limit_per_second: 1 };
  const stream = source.discover(settings).streams.find((entry) => entry.name === 'charges');
  try {
    await assert.rejects(async () => {
      for await (const _message of source.read(settings, { streams: [{ stream, sync_mode: 'full_refresh',
        destination_sync_mode: 'append' }] }, undefined, controller.signal)) {}
    }, (error) => error === reason || /cancel|abort/iu.test(error.message));
    assert.equal(calls, 1);
  } finally {
    clearTimeout(timer);
  }
});
