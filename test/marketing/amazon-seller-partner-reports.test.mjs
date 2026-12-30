import assert from 'node:assert/strict';
import test from 'node:test';
import { AmazonSellerPartnerSource } from '../../dist/connectors/amazon-seller-partner.js';
import { HttpClient } from '../../dist/connectors/http.js';

const day = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
const config = { aws_environment: 'PRODUCTION', region: 'US', account_type: 'Seller',
  lwa_app_id: 'id', lwa_client_secret: 'secret', refresh_token: 'refresh',
  replication_start_date: `${day(-2)}T03:00:00Z`, replication_end_date: `${day(-2)}T20:00:00Z` };

function fixture(handle) {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.hostname === 'api.amazon.com') return Response.json({ access_token: 'token', expires_in: 3600 });
    calls.push({ url, init });
    return handle(url, init);
  } });
  return { source: new AmazonSellerPartnerSource({ client }), calls };
}

async function read(source, settings, name, syncMode = 'full_refresh', state = []) {
  const stream = source.discover(settings).streams.find((entry) => entry.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(settings, { streams: [{ stream, sync_mode: syncMode,
    destination_sync_mode: 'append' }] }, state)) messages.push(message);
  return messages;
}

const rows = (messages) => messages.filter((message) => message.type === 'RECORD').map(({ record }) => record.data);

test('Amazon only reuses reports with matching requested options', async () => {
  const vendor = { ...config, account_type: 'Vendor', max_done_report_age_hours: 2 };
  for (const [options, reuse] of [[undefined, false], [{ sellingProgram: 'RETAIL' }, false], [{ sellingProgram: 'FRESH' }, true]]) {
    let created = 0;
    const { source } = fixture((url, init) => {
      if (url.hostname === 'download.example') return Response.json({ forecastByAsin: [{ asin: 'A' }] });
      if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
      if (url.pathname.endsWith('/reports/existing') || url.pathname.endsWith('/reports/new')) {
        return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
      }
      if (url.pathname.endsWith('/reports') && init.method === 'POST') {
        created += 1;
        assert.deepEqual(JSON.parse(init.body).reportOptions, { sellingProgram: 'FRESH' });
        return Response.json({ reportId: 'new' });
      }
      if (url.pathname.endsWith('/reports')) return Response.json({ reports: [{ reportId: 'existing',
        reportType: 'GET_VENDOR_FORECASTING_REPORT', processingStatus: 'DONE', createdTime: new Date().toISOString(),
        ...(options === undefined ? {} : { reportOptions: options }) }] });
      assert.fail(String(url));
    });
    assert.equal(rows(await read(source, vendor, 'GET_VENDOR_FORECASTING_FRESH_REPORT'))[0].asin, 'A');
    assert.equal(created, reuse ? 0 : 1);
  }
});

test('Amazon creates calendar windows and applies configured report options', async () => {
  const created = [];
  const { source } = fixture((url, init) => {
    if (url.hostname === 'download.example') return Response.json({ salesAndTrafficByAsin: [{ asin: 'A' }] });
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.split('/').at(-2) === 'reports') return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (init.method === 'POST') {
      created.push(JSON.parse(init.body));
      return Response.json({ reportId: 'r' });
    }
    return Response.json({ reports: [] });
  });
  const settings = { ...config, replication_start_date: `${day(-2)}T00:00:00Z`,
    replication_end_date: `${day(-1)}T23:59:59Z`, sales_and_traffic_report_asin_granularity: 'SKU' };
  const messages = await read(source, settings, 'GET_SALES_AND_TRAFFIC_REPORT_BY_DATE');
  assert.equal(rows(messages).length, 2);
  assert.deepEqual(created.map((body) => body.dataStartTime), [`${day(-2)}T00:00:00Z`, `${day(-1)}T00:00:00Z`]);
  assert.ok(rows(messages).every((row) => row.queryEndDate));

  const previousMonth = new Date(Date.UTC(new Date().getUTCFullYear(), new Date().getUTCMonth() - 1, 15));
  const monthStart = new Date(Date.UTC(previousMonth.getUTCFullYear(), previousMonth.getUTCMonth(), 1)).toISOString().slice(0, 10);
  const monthSettings = { ...settings, replication_start_date: previousMonth.toISOString(), replication_end_date: previousMonth.toISOString() };
  const monthly = await read(source, monthSettings, 'GET_SALES_AND_TRAFFIC_REPORT_BY_MONTH');
  assert.equal(rows(monthly).length, 1);
  assert.equal(created.at(-1).dataStartTime, `${monthStart}T00:00:00Z`);
  assert.deepEqual(created.at(-1).reportOptions, { dateGranularity: 'MONTH', asinGranularity: 'SKU' });
});

test('Amazon applies report option lists and legacy values to ledger reports', async () => {
  let body;
  const { source } = fixture((url, init) => {
    if (url.hostname === 'download.example') return new Response('Date\tAmount\n2026-01-01\t5\n');
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.split('/').at(-2) === 'reports') return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (init.method === 'POST') { body = JSON.parse(init.body); return Response.json({ reportId: 'r' }); }
    return Response.json({ reports: [] });
  });
  const settings = { ...config, report_options_list: [{ stream_name: 'GET_LEDGER_DETAIL_VIEW_DATA',
    options_list: [{ option_name: 'aggregateByLocation', option_value: 'COUNTRY' }, { option_name: 'ignored' }] }],
    report_options: { GET_LEDGER_DETAIL_VIEW_DATA: { eventType: 'Receipts', numeric: 1 } } };
  const result = rows(await read(source, settings, 'GET_LEDGER_DETAIL_VIEW_DATA'));
  assert.deepEqual(body.reportOptions, { aggregateByLocation: 'COUNTRY', eventType: 'Receipts', numeric: 1 });
  assert.equal(result[0].Date, '2026-01-01');
});

test('Amazon reports missing IDs, documents, unexpected statuses and download failures', async () => {
  for (const [stage, expected] of [
    ['create', /did not return a report ID/u], ['document-id', /without a report document/u],
    ['status', /unexpected report status/u], ['url', /did not return a download URL/u],
    ['download', /download returned HTTP 400/u], ['gzip', /could not be decompressed/u],
    ['xml', /unsupported UTF-32/u],
  ]) {
    const { source } = fixture((url, init) => {
      if (url.hostname === 'download.example') {
        if (stage === 'download') return new Response('bad', { status: 400 });
        if (stage === 'gzip') return new Response('bad gzip');
        if (stage === 'xml') return new Response(Buffer.from([0xff, 0xfe, 0, 0, 0x3c, 0, 0, 0]));
        assert.fail(stage);
      }
      if (url.pathname.endsWith('/documents/doc')) return Response.json(stage === 'url' ? {} : {
        url: 'https://download.example/report', ...(stage === 'gzip' ? { compressionAlgorithm: 'GZIP' } : {}) });
      if (url.pathname.split('/').at(-2) === 'reports') return Response.json(stage === 'status' ? { processingStatus: 'UNKNOWN' }
        : { processingStatus: 'DONE', ...(stage === 'document-id' ? {} : { reportDocumentId: 'doc' }) });
      if (init.method === 'POST') return Response.json(stage === 'create' ? {} : { reportId: 'r' });
      return Response.json({ reports: [] });
    });
    await assert.rejects(read(source, config, stage === 'xml' ? 'GET_XML_BROWSE_TREE_DATA' : 'GET_MERCHANT_LISTINGS_DATA'), expected);
  }
});

test('Amazon polls reports and enforces the report timeout', async (t) => {
  const originalTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) => originalTimeout(callback, ms === 5_000 ? 0 : ms, ...args));
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  for (const timeout of [false, true]) {
    let polls = 0;
    const { source } = fixture((url, init) => {
      if (url.hostname === 'download.example') return new Response('id\tname\n1\titem\n');
      if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
      if (url.pathname.split('/').at(-2) === 'reports') {
        polls += 1;
        if (timeout) now += 61_000;
        return Response.json(polls === 1 || timeout ? { processingStatus: 'IN_PROGRESS' }
          : { processingStatus: 'DONE', reportDocumentId: 'doc' });
      }
      if (init.method === 'POST') return Response.json({ reportId: 'r' });
      return Response.json({ reports: [] });
    });
    const operation = read(source, { ...config, report_timeout_minutes: 1 }, 'GET_MERCHANT_LISTINGS_DATA');
    if (timeout) await assert.rejects(operation, /exceeded the 1-minute report timeout/u);
    else assert.equal(rows(await operation)[0].name, 'item');
    assert.equal(polls, timeout ? 1 : 2);
  }
});

test('Amazon processes paginated settlement reports and ignores incomplete ones', async (t) => {
  const originalTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) => originalTimeout(callback, ms === 5_000 ? 0 : ms, ...args));
  const { source, calls } = fixture((url) => {
    if (url.hostname === 'download.example') return new Response('amount\tcurrency\n5\tUSD\n');
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.split('/').at(-2) === 'reports') return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (url.searchParams.has('nextToken')) return Response.json({ reports: [] });
    return Response.json({ reports: [{}, { reportId: 'cancelled', processingStatus: 'CANCELLED' },
      { reportId: 'no-doc', processingStatus: 'DONE' },
      { reportId: 'pending', processingStatus: 'IN_QUEUE', createdTime: config.replication_end_date }], nextToken: 'next' });
  });
  const result = rows(await read(source, config, 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2'));
  assert.equal(result.length, 1);
  assert.equal(result[0].amount, '5');
  assert.equal(result[0].dataEndTime, config.replication_end_date);
  assert.ok(calls.some(({ url }) => url.searchParams.get('nextToken') === 'next'));
});

test('Amazon resumes report windows with bounded lookback and contiguous requests', async () => {
  const created = [];
  const { source } = fixture((url, init) => {
    if (url.hostname === 'download.example') return new Response('Date\tAmount\n2026-01-01\t5\n');
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.endsWith('/reports/r')) return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (init.method === 'POST') {
      created.push(JSON.parse(init.body));
      return Response.json({ reportId: 'r' });
    }
    return Response.json({ reports: [] });
  });
  const settings = { ...config, replication_start_date: `${day(-10)}T00:00:00Z`,
    replication_end_date: `${day(-1)}T23:59:59Z`, period_in_days: 2,
    report_stream_lookback_window_in_hours: 48 };
  const saved = (date) => [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'GET_LEDGER_DETAIL_VIEW_DATA' }, stream_state: {
      states: [{ partition: { marketplace_id: 'ATVPDKIKX0DER' }, cursor: { Date: date } }],
    },
  } }];
  const result = await read(source, settings, 'GET_LEDGER_DETAIL_VIEW_DATA', 'incremental', saved(`${day(-3)}T12:00:00Z`));
  assert.equal(rows(result).length, 3);
  assert.deepEqual(created.map(({ dataStartTime, dataEndTime }) => [dataStartTime, dataEndTime]), [
    [`${day(-5)}T12:00:00Z`, `${day(-3)}T11:59:59Z`],
    [`${day(-3)}T12:00:00Z`, `${day(-1)}T11:59:59Z`],
    [`${day(-1)}T12:00:00Z`, `${day(-1)}T23:59:59Z`],
  ]);
  created.length = 0;
  await read(source, settings, 'GET_LEDGER_DETAIL_VIEW_DATA', 'incremental', saved(`${day(-20)}T00:00:00Z`));
  assert.equal(created[0].dataStartTime, settings.replication_start_date);
  created.length = 0;
  assert.deepEqual(rows(await read(source, settings, 'GET_LEDGER_DETAIL_VIEW_DATA', 'incremental', saved(`${day(3)}T00:00:00Z`))), []);
  assert.equal(created.length, 0);
  await assert.rejects(read(source, { ...settings, replication_end_date: 'invalid' }, 'GET_LEDGER_DETAIL_VIEW_DATA'), /invalid date/u);
});

test('Amazon keeps vendor sales windows on calendar days without applying lookback', async () => {
  const created = [];
  const { source } = fixture((url, init) => {
    if (url.hostname === 'download.example') return Response.json({ salesByAsin: [{ asin: 'A' }] });
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.endsWith('/reports/r')) return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (init.method === 'POST') {
      created.push(JSON.parse(init.body));
      return Response.json({ reportId: 'r' });
    }
    return Response.json({ reports: [] });
  });
  const settings = { ...config, account_type: 'Vendor', replication_start_date: `${day(-7)}T06:00:00Z`,
    replication_end_date: `${day(-1)}T15:00:00Z`, report_stream_lookback_window_in_hours: 72 };
  const state = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'GET_VENDOR_SALES_REPORT' },
    stream_state: { states: [{ partition: { marketplace_id: 'ATVPDKIKX0DER' }, cursor: { endDate: day(-3) } }] } } }];
  const result = await read(source, settings, 'GET_VENDOR_SALES_REPORT', 'incremental', state);
  assert.deepEqual(created.map(({ dataStartTime, dataEndTime }) => [dataStartTime, dataEndTime]), [
    day(-3), day(-2), day(-1),
  ].map((start) => [`${start}T00:00:00Z`, `${start}T23:59:59Z`]));
  assert.deepEqual(rows(result).map((row) => row.endDate), [day(-3), day(-2), day(-1)]);
});
