import assert from 'node:assert/strict';
import test from 'node:test';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';

const day = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
const config = { account_ids: ['123'], credentials: { access_token: 'token' }, api_version: 'v20.0',
  start_date: day(-2), end_date: day(-1), insights_job_timeout: 1 };

async function read(fetcher, settings = config, states = [], name = 'ads_insights') {
  const source = new FacebookMarketingSource({ fetcher });
  const stream = source.discover(settings).streams.find((item) => item.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'incremental',
    destination_sync_mode: 'append' }] }, states)) messages.push(message);
  return messages;
}

function accelerate(t) {
  const original = globalThis.setTimeout;
  const waits = [];
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    waits.push(milliseconds);
    return original(callback, Math.min(milliseconds, 2), ...args);
  });
  return waits;
}

test('Facebook Insights retries network, quota and server failures before paging', async (t) => {
  const waits = accelerate(t);
  const now = Math.floor(Date.now() / 1000) * 1000;
  t.mock.method(Date, 'now', () => now);
  const calls = [];
  let attempts = 0;
  const messages = await read(async (input, init) => {
    const url = new URL(input);
    calls.push(url);
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer token');
    if (url.pathname.endsWith('/act_123/insights')) {
      switch (++attempts) {
        case 1: throw new TypeError('offline');
        case 2: return Response.json({ error: { message: 'quota' } }, { status: 429, headers: { 'retry-after': '2' } });
        case 3: return Response.json({ error: { code: 17, message: 'quota' } }, { status: 400 });
        case 4: return Response.json({}, { status: 503, headers: { 'retry-after': new Date(now + 3000).toUTCString() } });
        default: return Response.json({ report_run_id: 'run', async_status: 'Job Completed' });
      }
    }
    if (url.pathname.endsWith('/run/insights')) return url.searchParams.has('after')
      ? Response.json({ data: [{ ad_id: 'b', date_start: day(-1) }] })
      : Response.json({ data: [{ ad_id: 'a', date_start: day(-2) }], paging: { next: 'https://example.com/?after=next' } });
    assert.fail('Unexpected request ' + url);
  });
  assert.equal(attempts, 5);
  assert.deepEqual(messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data.ad_id), ['a', 'b']);
  for (const delay of [500, 2000, 3000]) assert.ok(waits.includes(delay));
  assert.equal(calls.at(-1).searchParams.get('after'), 'next');
});

test('Facebook Insights reports failed and expired jobs without a checkpoint', async (t) => {
  accelerate(t);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  for (const outcome of ['failed', 'timeout']) {
    let polls = 0;
    await assert.rejects(read(async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/act_123/insights')) return Response.json({ report_run_id: 'run' });
      polls += 1;
      if (outcome === 'timeout') now += 60_000;
      return Response.json({ async_status: outcome === 'failed' ? 'Job Failed' : 'Job Running' });
    }), outcome === 'failed' ? /job run failed/iu : /exceeded its 1-minute timeout/u);
    assert.equal(polls, 1);
  }
});

test('Facebook Insights rejects malformed and repeated pages', async () => {
  for (const [body, expected] of [
    [{ unexpected: true }, /did not return an Insights job or data page/u],
    [{ data: [], paging: { next: 'invalid' } }, /invalid next URL/u],
    [{ data: [], paging: { cursors: { after: 'same' } } }, /repeated pagination cursor/u],
  ]) await assert.rejects(read(async () => Response.json(body)), expected);
});

test('Facebook resumes insights with the configured lookback and keeps the newest date', async () => {
  const settings = { ...config, start_date: day(-90), insights_lookback_window: 2 };
  const requests = [];
  const fetcher = async (input) => {
    requests.push(new URL(input));
    return Response.json({ data: [{ ad_id: 'a', date_start: day(-1) }, { ad_id: 'b', date_start: day(-3) }] });
  };
  const initial = await read(fetcher, settings);
  const states = initial.filter((message) => message.type === 'STATE').map((message) => message.state);
  assert.ok(states.length);
  await read(fetcher, settings, states);
  assert.deepEqual(JSON.parse(requests[1].searchParams.get('time_range')), { since: day(-3), until: day(-1) });
});

test('Facebook resets an entity cursor when its status filter changes', async () => {
  const requests = [];
  const fetcher = async (input) => {
    requests.push(new URL(input));
    return Response.json({ data: [{ id: 'ad', updated_time: `${day(-1)}T12:00:00Z` }] });
  };
  const settings = { ...config, ad_statuses: ['ACTIVE'] };
  const initial = await read(fetcher, settings, [], 'ads');
  const states = initial.filter((message) => message.type === 'STATE').map((message) => message.state);
  await read(fetcher, settings, states, 'ads');
  await read(fetcher, { ...settings, ad_statuses: ['PAUSED'] }, states, 'ads');
  const filters = requests.map((url) => JSON.parse(url.searchParams.get('filtering')));
  assert.ok(filters[1].some((filter) => filter.operator === 'GREATER_THAN'));
  assert.ok(filters[2].some((filter) => filter.operator === 'IN' && filter.value.includes('PAUSED')));
  assert.ok(!filters[2].some((filter) => filter.operator === 'GREATER_THAN'));
});

test('Facebook validates custom Insights definitions', () => {
  const source = new FacebookMarketingSource();
  for (const [report, error] of [
    [null, /must be an object/u], [{ name: ' ' }, /name is required/u],
    [{ name: 'ads_insights' }, /used more than once/u],
    [{ name: 'custom', fields: [1] }, /fields must be an array/u],
    [{ name: 'custom', action_report_time: 'other' }, /action_report_time/u],
    [{ name: 'custom', start_date: day(-1), end_date: day(-2) }, /end_date must be on or after/u],
    [{ name: 'custom', end_date: day(1) }, /cannot be in the future/u],
  ]) assert.throws(() => source.discover({ ...config, custom_insights: [report] }), error);
});
