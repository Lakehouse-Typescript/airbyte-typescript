import assert from 'node:assert/strict';
import test from 'node:test';
import { AmazonAdsSource } from '../../dist/connectors/amazon-ads.js';
import { HttpClient } from '../../dist/connectors/http.js';

const config = {
  client_id: 'client', client_secret: 'secret', refresh_token: 'refresh', region: 'NA',
  profiles: ['123'], start_date: '2025-01-01', end_date: '2025-03-15', report_timeout_minutes: 2,
};

function fixture(respond) {
  const calls = [];
  const source = new AmazonAdsSource({ client: new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.pathname === '/auth/o2/token') return Response.json({ access_token: 'access', expires_in: 3600 });
    if (url.pathname === '/v2/profiles') return Response.json([{ profileId: '123' }, { profileId: '456' }]);
    const body = typeof init.body === 'string' ? JSON.parse(init.body) : undefined;
    const call = { url, body, headers: new Headers(init.headers) };
    calls.push(call);
    return respond(call);
  } }) });
  return { source, calls };
}

async function read(source, name, settings = config) {
  const catalog = await source.discover(settings);
  const stream = catalog.streams.find((entry) => entry.name === name);
  assert.ok(stream, name);
  const rows = [];
  for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') rows.push(message.record.data);
  }
  return rows;
}

function fastPolling(t) {
  const timeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) => timeout(callback, ms === 60_000 ? 0 : ms, ...args));
}

test('Amazon Ads bounds duplicate report creation and report polling', async (t) => {
  fastPolling(t);
  const duplicates = fixture(() => Response.json({}, { status: 425 }));
  await assert.rejects(read(duplicates.source, 'sponsored_products_campaigns_report_stream'), /after duplicate requests/u);
  assert.equal(duplicates.calls.length, 4);

  const pending = fixture(({ url }) => {
    if (url.pathname === '/reporting/reports') return Response.json({ reportId: 'r' });
    if (url.pathname === '/reporting/reports/r') return Response.json({ status: 'PROCESSING' });
    assert.fail(String(url));
  });
  await assert.rejects(read(pending.source, 'sponsored_products_campaigns_report_stream'), /exceeded the 2-minute report timeout/u);
  assert.equal(pending.calls.filter(({ url }) => url.pathname === '/reporting/reports/r').length, 2);
});

test('Amazon Ads waits for a newly created report to become available', async (t) => {
  fastPolling(t);
  let polls = 0;
  const { source } = fixture(({ url }) => {
    if (url.pathname === '/reporting/reports') return Response.json({ reportId: 'r' });
    if (url.pathname === '/reporting/reports/r') {
      polls += 1;
      return polls === 1 ? new Response('not ready', { status: 404 })
        : Response.json({ status: 'COMPLETED', url: 'https://download.test/report' });
    }
    if (url.hostname === 'download.test') return Response.json([{ campaignId: 'c1' }]);
    assert.fail(String(url));
  });
  const rows = await read(source, 'sponsored_products_campaigns_report_stream', { ...config, start_date: config.end_date });
  assert.deepEqual(rows, [{ campaignId: 'c1', profileId: '123', reportDate: '2025-03-15' }]);
  assert.equal(polls, 2);
});

test('Amazon Ads stops polling reports that remain unavailable', async (t) => {
  fastPolling(t);
  let polls = 0;
  const { source } = fixture(({ url }) => {
    if (url.pathname === '/reporting/reports') return Response.json({ reportId: 'r' });
    if (url.pathname === '/reporting/reports/r') {
      polls += 1;
      return new Response('not ready', { status: 404 });
    }
    assert.fail(String(url));
  });
  await assert.rejects(read(source, 'sponsored_products_campaigns_report_stream'), /exceeded the 2-minute report timeout/u);
  assert.equal(polls, 2);
});

test('Amazon Ads splits attribution windows and follows nested cursors', async () => {
  const { source, calls } = fixture(({ url, body, headers }) => {
    assert.equal(url.pathname, '/attribution/report');
    assert.equal(headers.get('amazon-advertising-api-scope'), '123');
    assert.equal(body.reportType, 'PERFORMANCE');
    assert.equal(body.groupBy, 'CAMPAIGN');
    if (body.startDate === '20250101' && body.cursorId === '') {
      return Response.json({ rows: [{ campaignId: 'first' }], metadata: { cursorId: 'next' } });
    }
    return Response.json({ rows: [{ campaignId: body.startDate }] });
  });
  const rows = await read(source, 'attribution_report_performance_campaign');
  assert.deepEqual(rows.map(({ campaignId, profileId }) => [campaignId, profileId]), [
    ['first', '123'], ['20250101', '123'], ['20250131', '123'], ['20250302', '123'],
  ]);
  assert.deepEqual(calls.map(({ body }) => [body.startDate, body.endDate, body.cursorId]), [
    ['20250101', '20250130', ''], ['20250101', '20250130', 'next'],
    ['20250131', '20250301', ''], ['20250302', '20250315', ''],
  ]);
});

test('Amazon Ads recommendations skip unavailable groups and retain group context', async () => {
  const { source, calls } = fixture(({ url, body }) => {
    if (url.pathname === '/sp/adGroups/list') return Response.json({ adGroups: [
      { campaignId: 'missing' }, { adGroupId: 'unavailable' }, { adGroupId: 'a1', campaignId: 'c1' }, { adGroupId: 'a2' },
    ] });
    assert.equal(url.pathname, '/sp/targets/keywords/recommendations');
    assert.equal(body.maxResults, 100);
    if (body.adGroupId === 'unavailable') return new Response('unavailable', { status: 422 });
    return Response.json({ keywordRecommendations: [{ keywordText: 'coffee' }] });
  });
  const rows = await read(source, 'sponsored_product_ad_group_suggested_keywords');
  assert.deepEqual(rows, [
    { keywordText: 'coffee', profileId: '123', adGroupId: 'a1', campaignId: 'c1' },
    { keywordText: 'coffee', profileId: '123', adGroupId: 'a2' },
  ]);
  assert.equal(calls.filter(({ url }) => url.pathname === '/sp/targets/keywords/recommendations').length, 3);
});
