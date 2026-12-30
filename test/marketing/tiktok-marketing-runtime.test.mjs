import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { TikTokMarketingSource } from '../../dist/connectors/tiktok-marketing.js';

const config = { credentials: { auth_type: 'oauth2.0', app_id: 'app', secret: 'secret',
  access_token: 'token', advertiser_id: 'adv' }, start_date: '2025-01-01', end_date: '2025-01-04',
  report_granularity: 4, page_size: 2, include_deleted: true, attribution_window: 1 };
const makeSource = (fetcher) => new TikTokMarketingSource({ client: new HttpClient({ maxRetries: 0, fetcher }) });
async function read(source, configuration, name, mode = 'full_refresh', state = []) {
  const stream = source.discover(configuration).streams.find((item) => item.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(configuration, { streams: [{ stream, sync_mode: mode,
    destination_sync_mode: 'append' }] }, state)) messages.push(message);
  return messages;
}
const rows = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);
const response = (list, total = 1) => Response.json({ code: 0, data: { list, page_info: { total_page: total } } });

test('TikTok resolves advertisers once and reads paginated entity partitions', async () => {
  const calls = [];
  const source = makeSource(async (input, init) => {
    const url = new URL(input);
    calls.push(url);
    assert.equal(new Headers(init.headers).get('access-token'), 'token');
    if (url.pathname.endsWith('/oauth2/advertiser/get/')) {
      assert.equal(url.searchParams.get('app_id'), 'app');
      assert.equal(url.searchParams.get('secret'), 'secret');
      return response([{ advertiser_id: 'a' }, { advertiser_id: 'b' }, { advertiser_id: 'a' }]);
    }
    if (url.pathname.endsWith('/advertiser/info/')) {
      assert.deepEqual(JSON.parse(url.searchParams.get('advertiser_ids')), ['a', 'b']);
      return response([{ advertiser_id: 'a' }, { advertiser_id: 'b' }]);
    }
    assert.ok(url.pathname.endsWith('/ad/get/'));
    assert.equal(JSON.parse(url.searchParams.get('filtering')).secondary_status, 'AD_STATUS_ALL');
    const advertiser = url.searchParams.get('advertiser_id');
    const page = url.searchParams.get('page');
    return response([{ ad_id: `${advertiser}-${page}`, modify_time: '2025-01-02 00:00:00' }], 2);
  });
  const credentials = { ...config.credentials };
  delete credentials.advertiser_id;
  const dynamic = { ...config, credentials };
  assert.deepEqual(rows(await read(source, dynamic, 'advertisers')).map((r) => r.advertiser_id), ['a', 'b']);
  assert.deepEqual(rows(await read(source, dynamic, 'ads', 'incremental')).map((r) => r.ad_id).sort(),
    ['a-1', 'a-2', 'b-1', 'b-2']);
  assert.equal(calls.filter((u) => u.pathname.endsWith('/oauth2/advertiser/get/')).length, 1);
});

test('TikTok splits oversized daily reports and normalizes dimensions and metrics', async () => {
  const ranges = [];
  const source = makeSource(async (input) => {
    const url = new URL(input);
    const q = url.searchParams;
    assert.ok(url.pathname.endsWith('/report/integrated/get/'));
    assert.deepEqual(JSON.parse(q.get('dimensions')), ['adgroup_id', 'stat_time_day', 'country_code']);
    assert.equal(q.get('data_level'), 'AUCTION_ADGROUP');
    const start = q.get('start_date');
    const end = q.get('end_date');
    ranges.push([start, end]);
    if (start === '2025-01-01' && end === '2025-01-04') return Response.json({ code: 40067, message: 'Too large' });
    return response([{ dimensions: JSON.stringify({ adgroup_id: 'group', stat_time_day: start, country_code: 'DE' }),
      metrics: { clicks: '3', spend: '-' } }]);
  });
  const records = rows(await read(source, config, 'ad_groups_reports_by_country_daily'));
  assert.deepEqual(ranges, [['2025-01-01', '2025-01-04'], ['2025-01-01', '2025-01-02'], ['2025-01-03', '2025-01-04']]);
  assert.deepEqual(records.map((r) => r.stat_time_day), ['2025-01-01', '2025-01-03']);
  assert.ok(records.every((r) => r.country_code === 'DE' && r.metrics.spend === null && r.metrics.clicks === '3'));
});

test('TikTok handles report lookback, lifetime, sandbox and permission errors', async () => {
  const calls = [];
  const source = makeSource(async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (url.pathname.endsWith('/adgroup/get/')) return Response.json({ code: 40001, message: 'Forbidden' });
    if (url.searchParams.get('query_lifetime') === 'true') return response([{ dimensions: { ad_id: 'ad' }, metrics: { spend: '1' } }]);
    return response([{ dimensions: { ad_id: 'ad', stat_time_day: '2025-01-03' }, metrics: { spend: '2' } }]);
  });
  const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'ads_reports_daily' }, stream_state: {
    use_global_cursor: false, states: [{ partition: { advertiser_id: 'adv' }, cursor: { stat_time_day: '2025-01-04' } }],
  } } }];
  assert.equal(rows(await read(source, config, 'ads_reports_daily', 'incremental', state))[0].ad_id, 'ad');
  assert.equal(calls[0].searchParams.get('start_date'), '2025-01-03');
  assert.equal(rows(await read(source, config, 'ads_reports_lifetime'))[0].metrics.spend, '1');
  const sandbox = { ...config, credentials: { auth_type: 'sandbox_access_token', advertiser_id: 'adv', access_token: 'token' } };
  assert.equal(source.discover(sandbox).streams.some((s) => s.name === 'advertisers_reports_daily'), false);
  await assert.rejects(read(source, sandbox, 'ad_groups'), /permission error.*Forbidden/u);
  assert.equal(calls.at(-1).hostname, 'sandbox-ads.tiktok.com');
});

test('TikTok reports missing advertisers and unsplittable windows', async () => {
  const empty = makeSource(async () => response([]));
  const credentials = { ...config.credentials };
  delete credentials.advertiser_id;
  await assert.rejects(read(empty, { ...config, credentials }, 'ads'), /no advertisers/u);
  const oversized = makeSource(async () => Response.json({ code: 40067, message: 'Too large' }));
  await assert.rejects(read(oversized, { ...config, end_date: config.start_date }, 'ads_reports_daily'), /daily report as too large/u);
});
