import assert from 'node:assert/strict';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { GoogleAdsSource } from '../../dist/connectors/google-ads.js';
import { GoogleSearchConsoleSource } from '../../dist/connectors/google-search-console.js';

async function collect(iterable) {
  const messages = [];
  for await (const message of iterable) messages.push(message);
  return messages;
}

function configured(catalog, name, syncMode = 'full_refresh') {
  const stream = catalog.streams.find((entry) => entry.name === name);
  assert.ok(stream, name);
  return { stream, sync_mode: syncMode, destination_sync_mode: 'append' };
}

function records(messages) {
  return messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
}

const date = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);

function adsFixture() {
  const requests = [];
  const fetcher = async (input, init) => {
    const url = String(input);
    const headers = new Headers(init.headers);
    assert.equal(headers.get('authorization'), 'Bearer local-token');
    const body = init.body ? JSON.parse(init.body) : {};
    const query = body.query ?? '';
    requests.push({ url, query, headers, page: body.pageToken });
    if (url.endsWith('customers:listAccessibleCustomers')) {
      return Response.json({ resourceNames: ['customers/1111111111', 'customers/1111111111', 'ignored'] });
    }
    const customerId = url.match(/customers\/(\d+)\/googleAds:search/u)?.[1];
    assert.ok(customerId, url);
    if (query.includes('FROM customer LIMIT 1')) {
      return Response.json({ results: [{ customer: {
        id: customerId, manager: customerId === '1111111111', timeZone: 'UTC', status: customerId === '1111111111' ? 'SUSPENDED' : 'ENABLED',
      } }] });
    }
    if (query.includes('FROM customer_client')) {
      return Response.json({ results: [
        { customerClient: { clientCustomer: 'customers/2222222222', status: 'ENABLED' } },
        { customerClient: { clientCustomer: 'customers/3333333333', status: 'CANCELED' } },
        { customerClient: { clientCustomer: 'invalid' } }, {},
      ] });
    }
    assert.equal(customerId, '2222222222');
    assert.equal(headers.get('login-customer-id'), '1111111111');
    if (query.includes('FROM change_status')) {
      return Response.json({ results: [
        { changeStatus: { campaignCriterion: 'customers/2222222222/campaignCriteria/10~20', lastChangeDateTime: '2026-01-01 00:00:00', resourceStatus: 'UPDATED' } },
        { changeStatus: { campaignCriterion: 'customers/2222222222/campaignCriteria/10~21', lastChangeDateTime: '2026-01-01 00:00:00', resourceStatus: 'REMOVED' } },
        { changeStatus: { campaignCriterion: 'bad', lastChangeDateTime: '2026-01-01 00:00:00' } },
      ] });
    }
    if (query.includes('FROM campaign_criterion')) {
      return Response.json({ results: [{ campaignCriterion: {
        criterionId: '20', resourceName: 'customers/2222222222/campaignCriteria/10~20', status: 'ENABLED',
      } }] });
    }
    if (query.includes('FROM campaign')) {
      return Response.json(body.pageToken
        ? { results: [{ campaign: { id: '2' }, segments: { date: date(-1) } }] }
        : { results: [{ campaign: { id: '1' }, segments: { date: date(-1) } }, null], nextPageToken: 'next' });
    }
    return Response.json({ results: [{ customer: { id: customerId } }] });
  };
  return { requests, fetcher };
}

test('Google Ads traverses managers, pages reports, and checkpoints criterion changes', async () => {
  const { requests, fetcher } = adsFixture();
  const source = new GoogleAdsSource({ fetcher });
  const config = {
    credentials: { auth_type: 'AccessToken', access_token: 'local-token' },
    customer_status_filter: ['ENABLED'], start_date: date(-2), end_date: date(-1),
    custom_queries_array: [{ name: 'custom_labels', query: 'SELECT label.id, label.name FROM label', primary_key: [['label', 'id']] }],
  };
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = await source.discover(config);
  assert.ok(catalog.streams.some((stream) => stream.name === 'custom_labels'));
  const report = await collect(source.read(config, { streams: [configured(catalog, 'campaign', 'incremental')] }));
  assert.deepEqual(records(report).map((record) => record.campaign.id), ['1', '2']);
  assert.equal(report.at(-1).state.stream.stream_state.customer_dates['2222222222'], date(-1));
  assert.ok(requests.some((request) => request.page === 'next'));

  const stream = configured(catalog, 'campaign_criterion', 'incremental');
  const initial = await collect(source.read(config, { streams: [stream] }));
  assert.equal(records(initial)[0]._ab_cdc_deleted_at, null);
  const state = initial.filter((message) => message.type === 'STATE').map((message) => message.state);
  const changed = await collect(source.read(config, { streams: [stream] }, state));
  const rows = records(changed);
  assert.equal(rows[0]._ab_cdc_deleted_at, null);
  assert.equal(rows[1].campaignCriterion.status, 'REMOVED');
  assert.equal(rows[1].campaign.id, '10');
  assert.ok(rows[1]._ab_cdc_deleted_at);
  assert.ok(changed.at(-1).state.stream.stream_state.customer_change_timestamps['2222222222']);
});

test('Google Ads resumes both current and older nested date checkpoints', async () => {
  const { requests, fetcher } = adsFixture();
  const source = new GoogleAdsSource({ fetcher });
  const config = {
    credentials: { auth_type: 'AccessToken', access_token: 'local-token' },
    customer_status_filter: ['ENABLED'], start_date: date(-30), end_date: date(-1), conversion_window_days: 2,
  };
  const catalog = await source.discover(config);
  const stream = configured(catalog, 'campaign', 'incremental');
  for (const dates of [{ '2222222222': date(-5) }, { customer_dates: { '2222222222': date(-5) } }]) {
    requests.length = 0;
    const state = [{ type: 'STREAM', stream: {
      stream_descriptor: { name: 'campaign' }, stream_state: { customer_dates: dates },
    } }];
    const result = await collect(source.read(config, { streams: [stream] }, state));
    const query = requests.find((entry) => entry.query.includes('FROM campaign'))?.query;
    assert.ok(query.includes(`BETWEEN '${date(-6)}' AND '${date(-1)}'`));
    assert.equal(result.at(-1).state.stream.stream_state.customer_dates['2222222222'], date(-1));
  }
});

test('Google Ads validates configuration and detects broken API pagination', async () => {
  assert.throws(() => new GoogleAdsSource({ apiVersion: 'latest' }), /version/u);
  const { fetcher } = adsFixture();
  const source = new GoogleAdsSource({ fetcher });
  const credentials = { auth_type: 'AccessToken', access_token: 'local-token' };
  for (const config of [
    {}, { credentials: { auth_type: 'bad' } }, { credentials, customer_id: 'invalid' },
    { credentials, start_date: '2025-02-30' }, { credentials, custom_queries: '{' },
    { credentials, custom_queries_array: [{ name: 'missing_query' }] },
  ]) {
    assert.equal((await source.check(config)).status, 'FAILED');
  }
  const config = { credentials, customer_id: '2222222222', start_date: date(-2), end_date: date(-1) };
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read(config, { streams: [{ stream: { name: 'unknown' }, sync_mode: 'full_refresh' }] })), /not available/u);
  await assert.rejects(collect(source.read(config, { streams: [configured(catalog, 'label', 'incremental')] })), /full refresh only/u);
  const repeating = new GoogleAdsSource({ fetcher: async (input, init) => {
    const query = JSON.parse(init.body).query;
    if (query.includes('FROM customer LIMIT 1')) return Response.json({ results: [{ customer: { manager: false } }] });
    return Response.json({ results: [{ id: '1' }], nextPageToken: 'repeat' });
  } });
  await assert.rejects(collect(repeating.read(config, { streams: [configured(catalog, 'label')] })), /repeated search page token/u);
});

test('Search Console reads properties, sitemaps, analytics and appearance reports', async (t) => {
  const auth = t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    this.emit('tokens', { access_token: 'fresh', expiry_date: Date.now() + 3600_000 });
    return new Headers({ authorization: 'Bearer local' });
  });
  const updates = [];
  const requests = [];
  const source = new GoogleSearchConsoleSource({
    onOAuthTokenUpdated: async (update) => updates.push(update),
    fetcher: async (input, init) => {
      const url = String(input);
      assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local');
      const body = init.body ? JSON.parse(init.body) : undefined;
      requests.push({ url, body });
      if (url.endsWith('/sitemaps')) return Response.json({ sitemap: [{ path: 'https://example.com/sitemap.xml' }] });
      if (url.endsWith('/searchAnalytics/query')) {
        if (body.dimensions.length === 1 && body.dimensions[0] === 'searchAppearance') {
          return Response.json({ rows: [{ keys: ['RICH_RESULT'] }, { keys: ['RICH_RESULT'] }, { keys: [] }] });
        }
        return Response.json({ rows: [{ keys: body.dimensions.map((dimension) => dimension === 'date' ? '2025-01-01' : dimension), clicks: 2, impressions: 5, ctr: 0.4, position: 2.5 }] });
      }
      return Response.json({ permissionLevel: 'siteOwner' });
    },
  });
  const config = {
    authorization: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' },
    site_urls: ['https://example.com/'], start_date: '2025-01-01', end_date: '2025-01-01',
    requests_per_minute: 1200, custom_reports: '[{"name":"my_report","dimensions":["query"]}]',
  };
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = await source.discover(config);
  const messages = await collect(source.read(config, { streams: [
    configured(catalog, 'sites'), configured(catalog, 'sitemaps'),
    configured(catalog, 'my_report', 'incremental'), configured(catalog, 'search_analytics_keyword_page_report'),
  ] }));
  assert.equal(records(messages)[0].siteUrl, 'https://example.com/');
  assert.equal(records(messages)[1].site_url, 'https://example.com/');
  assert.ok(records(messages).some((row) => row.search_appearance === 'RICH_RESULT'));
  assert.ok(messages.some((message) => message.type === 'STATE' && message.state.stream.stream_state.date === '2025-01-01'));
  assert.ok(requests.some((request) => request.body?.dimensionFilterGroups));
  assert.ok(updates.length > 0);
  assert.ok(auth.mock.callCount() > 0);
});

test('Search Console validates reports and reports denied or malformed responses', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  const config = {
    authorization: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' },
    site_urls: ['https://example.com/'], start_date: '2025-01-01', end_date: '2025-01-01', requests_per_minute: 1200,
  };
  const source = new GoogleSearchConsoleSource({ fetcher: async () => Response.json({ error: { message: 'denied' } }, { status: 403 }) });
  for (const change of [
    { authorization: {} }, { site_urls: [] }, { site_urls: ['same', 'same'] },
    { start_date: '2025-02-30' }, { end_date: '2024-01-01' }, { data_state: 'draft' },
    { requests_per_minute: 0 }, { custom_reports: '{' },
    { custom_reports_array: [{ name: 'custom', dimensions: ['bad'] }] },
  ]) {
    assert.equal((await source.check({ ...config, ...change })).status, 'FAILED');
  }
  assert.match((await source.check(config)).message, /could not be verified or accessed/u);
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read(config, { streams: [configured(catalog, 'sites', 'incremental')] })), /full_refresh/u);
  const bad = new GoogleSearchConsoleSource({ fetcher: async () => Response.json({ rows: 'bad' }) });
  await assert.rejects(collect(bad.read(config, { streams: [configured(catalog, 'search_analytics_by_date')] })), /invalid Search Analytics response/u);
  assert.equal((await source.check({ ...config, authorization: { auth_type: 'Service', service_account_info: '{', email: 'a@example.com' } })).status, 'FAILED');
});
