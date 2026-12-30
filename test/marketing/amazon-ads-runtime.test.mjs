import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { AmazonAdsSource } from '../../dist/connectors/amazon-ads.js';
import { HttpClient } from '../../dist/connectors/http.js';

async function collect(input) {
  const result = [];
  for await (const message of input) result.push(message);
  return result;
}

function configured(catalog, name, mode = 'full_refresh') {
  const stream = catalog.streams.find((item) => item.name === name);
  assert.ok(stream, name);
  return { stream, sync_mode: mode, destination_sync_mode: 'append' };
}

function fixture() {
  const calls = [];
  const fetcher = async (input, init) => {
    const url = new URL(input);
    const headers = new Headers(init.headers);
    const body = typeof init.body === 'string' && init.body.startsWith('{') ? JSON.parse(init.body) : undefined;
    calls.push({ url, headers, body, method: init.method });
    if (url.pathname === '/auth/o2/token') return Response.json({ access_token: 'access', expires_in: 3600 });
    if (url.hostname === 'reports.example.com') {
      return new Response(gzipSync(JSON.stringify([{ campaignId: 'c1', clicks: 3, date: '20250101' }])));
    }
    assert.equal(headers.get('authorization'), 'Bearer access');
    assert.equal(headers.get('amazon-advertising-api-clientid'), 'client');
    if (url.pathname === '/v2/profiles') return Response.json([
      { profileId: '123', countryCode: 'US' }, { profileId: '456', countryCode: 'GB' },
    ]);
    assert.equal(headers.get('amazon-advertising-api-scope'), '123');
    if (url.pathname === '/sp/campaigns/list') return Response.json(body?.nextToken
      ? { campaigns: [{ campaignId: 'c2' }] }
      : { campaigns: [{ campaignId: 'c1' }], nextToken: 'next' });
    if (url.pathname === '/sp/adGroups/list') return Response.json({ adGroups: [{ adGroupId: 'a1', campaignId: 'c1' }] });
    if (url.pathname.includes('/recommendations')) return Response.json({ recommendations: [{ value: 'suggestion' }] });
    if (url.pathname === '/attribution/report') return Response.json(body.cursorId
      ? { rows: [{ campaignId: 'c2' }] }
      : { rows: [{ campaignId: 'c1' }], cursorId: 'next' });
    if (url.pathname === '/reporting/reports' && init.method === 'POST') return Response.json({ reportId: 'report-1' });
    if (url.pathname === '/reporting/reports/report-1') return Response.json({ status: 'COMPLETED', url: 'https://reports.example.com/data.gz' });
    throw new Error(`Unexpected request ${url}`);
  };
  return { calls, fetcher };
}

test('Amazon Ads reads scoped entities, recommendations, attribution and compressed reports', async () => {
  const { calls, fetcher } = fixture();
  const source = new AmazonAdsSource({ client: new HttpClient({ fetcher, maxRetries: 0 }) });
  const config = { client_id: 'client', client_secret: 'secret', refresh_token: 'refresh', region: 'NA',
    profiles: ['123'], start_date: '2025-01-01', end_date: '2025-01-01', state_filter: ['enabled'] };
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = await source.discover(config);
  const streams = ['profiles', 'sponsored_product_campaigns', 'sponsored_product_ad_group_bid_recommendations',
    'attribution_report_products', 'sponsored_products_campaigns_report_stream', 'sponsored_products_campaigns_report_stream_daily'];
  const result = await collect(source.read(config, { streams: streams.map((name) => configured(catalog, name)) }));
  const rows = result.filter((entry) => entry.type === 'RECORD');
  assert.equal(rows.filter((entry) => entry.record.stream === 'profiles').length, 1);
  assert.deepEqual(rows.filter((entry) => entry.record.stream === 'sponsored_product_campaigns').map((entry) => entry.record.data.campaignId), ['c1', 'c2']);
  assert.ok(rows.some((entry) => entry.record.stream === 'sponsored_product_ad_group_bid_recommendations' && entry.record.data.adGroupId === 'a1'));
  assert.equal(rows.filter((entry) => entry.record.stream === 'attribution_report_products').length, 2);
  assert.ok(rows.some((entry) => entry.record.stream.endsWith('_daily') && entry.record.data.date === '2025-01-01'));
  assert.ok(calls.some((call) => call.body?.nextToken === 'next'));
  assert.ok(calls.some((call) => call.body?.stateFilter?.[0] === 'ENABLED'));
  assert.equal(calls.filter((call) => call.url.pathname === '/auth/o2/token').length, 1);
});

test('Amazon Ads handles malformed report responses and unavailable attribution', async () => {
  const { fetcher } = fixture();
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.pathname === '/reporting/reports') return Response.json({});
    if (url.pathname === '/attribution/report') return Response.json({ message: 'not authorized to use Amazon Attribution' }, { status: 403 });
    return fetcher(input, init);
  } });
  const source = new AmazonAdsSource({ client });
  const config = { client_id: 'client', client_secret: 'secret', refresh_token: 'refresh', region: 'NA',
    profiles: ['123'], start_date: '2025-01-01', end_date: '2025-01-01' };
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read(config, { streams: [configured(catalog, 'sponsored_products_campaigns_report_stream')] })), /report ID/u);
  const result = await collect(source.read(config, { streams: [configured(catalog, 'attribution_report_products')] }));
  assert.equal(result.filter((entry) => entry.type === 'RECORD').length, 0);
});
