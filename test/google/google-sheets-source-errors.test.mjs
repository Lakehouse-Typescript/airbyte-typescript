import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import { GoogleSheetsSource } from '../../dist/connectors/google-sheets.js';

const credentials = { auth_type: 'Client', client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' };
const config = { credentials, spreadsheet_id: 'abcdefghijk' };
const properties = { title: 'Data', sheetType: 'GRID', gridProperties: { rowCount: 3, columnCount: 4 } };
const catalogFor = (stream, syncMode = 'full_refresh') => ({ streams: [{ stream, sync_mode: syncMode, destination_sync_mode: 'append' }] });
async function collect(iterator) {
  const messages = [];
  for await (const message of iterator) messages.push(message);
  return messages;
}

function fastRequests(t) {
  const original = globalThis.setTimeout;
  const delays = [];
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    delays.push(delay);
    return original(callback, 0, ...args);
  });
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  return delays;
}

test('Sheets retries transient responses and replaces rejected credentials', async (t) => {
  const delays = fastRequests(t);
  const clients = [];
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    clients.push(this);
    return new Headers();
  });
  let attempt = 0;
  const source = new GoogleSheetsSource({ fetcher: async () => {
    attempt += 1;
    if (attempt === 1) return new Response('expired', { status: 401 });
    if (attempt === 2) return new Response('busy', { status: 429, headers: { 'retry-after': '2' } });
    if (attempt === 3) throw new Error('connection reset');
    if (attempt === 4) return new Response('gateway', { status: 502 });
    return Response.json({ sheets: [] });
  } });
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  assert.equal(attempt, 5);
  assert.notEqual(clients[0], clients[1]);
  assert.equal(clients[1], clients[4]);
  assert.ok(delays.includes(2000));
  assert.ok(delays.includes(4000));
  assert.ok(delays.includes(8000));
});

test('Sheets reports exhausted retries and readable API errors', async (t) => {
  fastRequests(t);
  let calls = 0;
  let response = () => { calls += 1; throw new Error('offline'); };
  const source = new GoogleSheetsSource({ fetcher: async () => response() });
  assert.match((await source.check(config)).message, /request failed after retrying/u);
  assert.equal(calls, 6);
  for (const [status, message] of [[400, /HTTP 400.*bad request/u], [403, /denied access.*bad request/u],
    [404, /could not find.*bad request/u], [401, /rejected the credentials.*bad request/u], [418, /HTTP 418.*bad request/u]]) {
    response = () => Response.json({ error: { message: 'bad request' } }, { status });
    assert.match((await source.check(config)).message, message);
  }
  response = () => new Response('upstream unavailable', { status: 503 });
  assert.match((await source.check(config)).message, /HTTP 503.*upstream unavailable/u);
});

test('Sheets validates metadata, headers, overrides and record ranges', async (t) => {
  fastRequests(t);
  let metadata = { sheets: [{ properties }, null, { properties: { ...properties, title: 'Chart', sheetType: 'OBJECT' } },
    { properties: { ...properties, title: 'No rows', gridProperties: { rowCount: 0, columnCount: 2 } } }] };
  let headers = { valueRanges: [{ values: [['Café 2Words', '', 'Café 2Words', 42]] }] };
  let values = { values: [['one', '', 'two', 42], [''], [null, 'x']] };
  const source = new GoogleSheetsSource({ fetcher: async (input) => {
    const url = new URL(input);
    if (url.pathname.endsWith('/values:batchGet')) return Response.json(headers);
    if (url.pathname.includes('/values/')) return Response.json(values);
    return Response.json(metadata);
  } });
  const settings = { ...config, names_conversion: true, read_empty_header_columns: true,
    stream_name_overrides: [{ source_stream_name: 'Data', custom_stream_name: 'renamed' }] };
  const catalog = await source.discover(settings);
  assert.deepEqual(Object.keys(catalog.streams[0].json_schema.properties), ['cafe_2_words_A1', 'column_b', 'cafe_2_words_C1', '_42']);
  const messages = await collect(source.read(settings, catalogFor(catalog.streams[0])));
  assert.deepEqual(messages.map(({ record }) => record.data), [
    { cafe_2_words_A1: 'one', column_b: '', cafe_2_words_C1: 'two', _42: '42' },
    { cafe_2_words_A1: null, column_b: 'x', cafe_2_words_C1: null, _42: null },
  ]);
  await assert.rejects(collect(source.read(settings, catalogFor(catalog.streams[0], 'incremental'))), /full_refresh/u);
  await assert.rejects(collect(source.read(settings, catalogFor({ name: 'missing' }))), /not available/u);
  await assert.rejects(collect(source.read({ ...settings, num_workers: 11 }, catalogFor(catalog.streams[0]))), /num_workers/u);
  for (const overrides of [null, [null], [{ source_stream_name: 'Data', custom_stream_name: '\0' }],
    [{ source_stream_name: 'Data', custom_stream_name: 'a' }, { source_stream_name: 'Data', custom_stream_name: 'b' }]]) {
    assert.equal((await source.check({ ...settings, stream_name_overrides: overrides })).status, 'FAILED');
  }
  values = { values: 'invalid' };
  await assert.rejects(collect(source.read(settings, catalogFor(catalog.streams[0]))), /row array/u);
  values = null;
  await assert.rejects(collect(source.read(settings, catalogFor(catalog.streams[0]))), /values response/u);
  headers = {};
  assert.match((await source.check(settings)).message, /valueRanges/u);
  metadata = null;
  assert.match((await source.check(settings)).message, /sheets array/u);
});

test('Sheets accepts service accounts and rejects malformed credentials and links', async (t) => {
  fastRequests(t);
  t.mock.method(console, 'warn', () => {});
  let serviceCalls = 0;
  t.mock.method(GoogleAuth.prototype, 'getClient', async () => {
    serviceCalls += 1;
    return { getRequestHeaders: async () => new Headers() };
  });
  const source = new GoogleSheetsSource({ fetcher: async () => Response.json({ sheets: [] }) });
  const service = { auth_type: 'Service', service_account_info: JSON.stringify({
    type: 'service_account', client_email: 'local@example.com', private_key: 'local-key',
  }) };
  assert.deepEqual(await source.check({ ...config, credentials: service, spreadsheet_id: 'https://sheets.googleapis.com/v4/spreadsheets/abcdefghijk' }), { status: 'SUCCEEDED' });
  assert.equal(serviceCalls, 1);
  for (const [settings, message] of [
    [{ ...config, credentials: null }, /credentials.*object/u],
    [{ ...config, credentials: { auth_type: 'Other' } }, /auth_type/u],
    [{ ...config, credentials: { ...service, service_account_info: '{' } }, /valid JSON/u],
    [{ ...config, credentials: { ...service, service_account_info: '{}' } }, /service-account/u],
    [{ ...config, spreadsheet_id: 'bad' }, /spreadsheet_id/u],
    [{ ...config, spreadsheet_id: 'https://example.com/no-sheet' }, /spreadsheet ID/u],
  ]) assert.match((await source.check(settings)).message, message);
  const controller = new AbortController();
  controller.abort(new Error('stopped'));
  await assert.rejects(source.check(config, controller.signal), /stopped/u);
});
