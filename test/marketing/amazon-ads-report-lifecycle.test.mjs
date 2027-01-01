import assert from 'node:assert/strict';
import test from 'node:test';
import { AmazonAdsSource } from '../../dist/connectors/amazon-ads.js';
import { HttpClient } from '../../dist/connectors/http.js';

const config = { client_id: 'client', client_secret: 'secret', refresh_token: 'refresh', region: 'EU',
  marketplace_ids: ['market'], start_date: '2025-01-01', end_date: '2025-01-05', report_window_days: 2,
  report_timeout_minutes: 2 };

function fixture(respond) {
  const calls = [];
  const source = new AmazonAdsSource({ client: new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    const body = typeof init.body === 'string' && init.body.startsWith('{') ? JSON.parse(init.body) : undefined;
    calls.push({ url, body, headers: new Headers(init.headers) });
    if (url.pathname === '/auth/o2/token') return Response.json({ access_token: 'access', expires_in: 3600 });
    if (url.pathname === '/v2/profiles') return Response.json([
      { profileId: 123, marketplaceId: 'market' }, { profileId: 'other', marketplace: 'elsewhere' }, { countryCode: 'US' },
    ]);
    return respond(url, body, init);
  } }) });
  return { source, calls };
}

async function read(source, name, settings = config) {
  const catalog = await source.discover(settings);
  const stream = catalog.streams.find((item) => item.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) messages.push(message);
  return messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
}

test('Amazon Ads polls reports, splits date windows and accepts nested report IDs', async (t) => {
  const nativeTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (fn, ms, ...args) => nativeTimeout(fn, ms === 60_000 ? 0 : ms, ...args));
  const polls = new Map();
  let create = 0;
  const { source, calls } = fixture((url, body) => {
    if (url.pathname === '/reporting/reports') {
      create++;
      return Response.json({ detail: { report_id: 'r' + create } }, { status: 425 });
    }
    if (url.pathname.startsWith('/reporting/reports/')) {
      const id = url.pathname.split('/').at(-1);
      const count = (polls.get(id) ?? 0) + 1;
      polls.set(id, count);
      return Response.json(count === 1 ? { status: 'PROCESSING' } : { status: 'SUCCEEDED', downloadUrl: `https://download.test/${id}` });
    }
    if (url.hostname === 'download.test') return Response.json({ rows: [{ campaignId: url.pathname.slice(1) }] });
    throw new Error('Unexpected request ' + url);
  });
  const records = await read(source, 'sponsored_products_campaigns_report_stream_daily');
  assert.deepEqual(records.map(({ campaignId, date, profileId }) => [campaignId, date, profileId]), [
    ['r1', '2025-01-01', '123'], ['r2', '2025-01-03', '123'], ['r3', '2025-01-05', '123'],
  ]);
  assert.deepEqual(calls.filter((call) => call.url.pathname === '/reporting/reports')
    .map(({ body }) => [body.startDate, body.endDate]), [
    ['2025-01-01', '2025-01-02'], ['2025-01-03', '2025-01-04'], ['2025-01-05', '2025-01-05'],
  ]);
  assert.ok(calls.every(({ url }) => !url.hostname.includes('amazon') || url.hostname.includes('eu') || url.hostname === 'api.amazon.co.uk'));
  assert.deepEqual([...polls.values()], [2, 2, 2]);
});

test('Amazon Ads reports surface terminal, missing-download and corrupt-file failures', async () => {
  for (const [status, download, error] of [
    [{ status: 'FAILED', statusDetails: 'report failed' }, undefined, /report failed/u],
    [{ status: 'CANCELLED', message: 'cancelled' }, undefined, /cancelled/u],
    [{ status: 'COMPLETED' }, undefined, /without a download URL/u],
    [{ status: 'SUCCESS', location: 'https://download.test/file' }, new Response(Buffer.from([0x1f, 0x8b, 0x08])), /decompressed/u],
  ]) {
    const { source } = fixture((url) => {
      if (url.pathname === '/reporting/reports') return Response.json({ reportId: 'id' });
      if (url.pathname === '/reporting/reports/id') return Response.json(status);
      if (url.hostname === 'download.test') return download;
      throw new Error('Unexpected request ' + url);
    });
    await assert.rejects(read(source, 'sponsored_products_campaigns_report_stream'), error);
  }
});

test('Amazon Ads follows offset pages and rejects repeated attribution cursors', async () => {
  const offsets = [];
  const { source } = fixture((url, body) => {
    if (url.pathname === '/sd/campaigns') {
      const offset = Number(url.searchParams.get('startIndex'));
      offsets.push(offset);
      assert.equal(url.searchParams.get('stateFilter'), 'enabled');
      return Response.json({ campaigns: Array.from({ length: offset === 0 ? 100 : 1 }, (_, i) => ({ campaignId: offset + i })) });
    }
    if (url.pathname === '/attribution/report') return Response.json({ rows: [], metadata: { cursorId: 'repeat' } });
    throw new Error('Unexpected request ' + url);
  });
  const settings = { ...config, state_filter: ['enabled'] };
  const records = await read(source, 'sponsored_display_campaigns', settings);
  assert.equal(records.length, 101);
  assert.deepEqual(offsets, [0, 100]);
  await assert.rejects(read(source, 'attribution_report_products', settings), /repeated pagination cursor/u);
});

test('Amazon Ads without a start date resumes each profile from its checkpoint with lookback', async () => {
  const { source, calls } = fixture(url => {
    if (url.pathname === '/reporting/reports') return Response.json({ reportId: 'r' });
    if (url.pathname === '/reporting/reports/r') return Response.json({ status: 'SUCCEEDED', downloadUrl: 'https://download.test/r' });
    return Response.json([]);
  });
  const settings = { ...config, end_date: '2025-01-15', look_back_window: 3, report_window_days: 30 };
  delete settings.start_date;
  const name = 'sponsored_products_campaigns_report_stream_daily';
  const stream = (await source.discover(settings)).streams.find(entry => entry.name === name);
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name }, stream_state: {
    states: [{ partition: { profileId: '123' }, cursor: { date: '2025-01-10' } }],
  } } };
  for (const state of [[], [checkpoint]]) {
    for await (const _ of source.read(settings, catalog, state)) {}
  }
  assert.deepEqual(calls.filter(call => call.url.pathname === '/reporting/reports').map(call => call.body.startDate),
    ['2025-01-15', '2025-01-07']);
});
