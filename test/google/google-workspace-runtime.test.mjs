import assert from 'node:assert/strict';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { GoogleCalendarSource } from '../../dist/connectors/google-calendar.js';
import { GoogleSheetsSource } from '../../dist/connectors/google-sheets.js';
import { GoogleTasksSource } from '../../dist/connectors/google-tasks.js';

const credentials = { auth_type: 'manual', client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' };
const config = { credentials, start_date: '2024-01-01T00:00:00Z' };
function mockAuth(t) {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers({ authorization: 'Bearer local' }));
}
async function collect(iterator) { const result = []; for await (const message of iterator) result.push(message); return result; }
const configured = (catalog, names, syncMode = 'full_refresh') => ({ streams: names.map((name) => ({
  stream: catalog.streams.find((stream) => stream.name === name), sync_mode: syncMode, destination_sync_mode: 'append',
})) });

test('Calendar lists, filters and paginates calendars, events, ACLs and free/busy', async (t) => {
  mockAuth(t);
  const calls = [];
  const now = Date.now();
  const recent = new Date(now - 86400000).toISOString();
  const source = new GoogleCalendarSource({ fetcher: async (input, init) => {
    const url = new URL(input);
    const path = decodeURIComponent(url.pathname.replace('/calendar/v3/', ''));
    calls.push({ path, url, init });
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local');
    if (path === 'users/me/calendarList') {
      if (url.searchParams.has('pageToken')) return Response.json({ items: [
        { id: 'reader', accessRole: 'reader' }, { id: 'free', accessRole: 'freeBusyReader' },
        { id: 'deleted', deleted: true }, {},
      ] });
      return Response.json({ items: [{ id: 'owner', accessRole: 'owner', primary: true }], nextPageToken: 'two' });
    }
    if (path === 'colors') return Response.json({ kind: 'calendar#colors', calendar: {}, event: {} });
    if (path === 'users/me/settings') return Response.json({ items: [{ id: 'timezone', value: 'UTC' }] });
    if (path === 'calendars/reader' || path === 'calendars/free') return new Response('unavailable', { status: 404 });
    if (path === 'calendars/owner') return Response.json({ id: 'owner', summary: 'Owner' });
    if (path === 'calendars/owner/acl') return Response.json({ items: [{ id: 'rule', role: 'reader' }] });
    if (path === 'calendars/owner/events') {
      if (url.searchParams.has('pageToken')) return Response.json({ items: [{ id: 'second', updated: new Date(now).toISOString() }], nextSyncToken: 'sync' });
      return Response.json({ items: [
        { id: 'first', updated: recent }, { id: 'cancelled', status: 'cancelled' }, { missing: true },
        { id: 'old', updated: '2023-01-01T00:00:00Z' },
      ], nextPageToken: 'two' });
    }
    if (path === 'calendars/reader/events') return new Response('unavailable', { status: 404 });
    if (path === 'freeBusy') {
      const body = JSON.parse(init.body);
      assert.equal(init.method, 'POST');
      assert.equal(body.calendarExpansionMax, 50);
      return Response.json({ calendars: {
        owner: { busy: [{ start: recent, end: new Date(now).toISOString() }, { invalid: true }] },
        reader: { errors: [{ reason: 'notFound' }] },
      } });
    }
    throw new Error('Unexpected calendar request ' + path);
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = await source.discover(config);
  assert.equal(catalog.streams.length, 7);
  const result = await collect(source.read(config, configured(catalog, ['colors', 'settings', 'calendarlist', 'calendars', 'acl', 'freebusy'])));
  const records = result.filter((entry) => entry.type === 'RECORD').map((entry) => entry.record);
  assert.ok(records.some(({ stream, data }) => stream === 'acl' && data.calendar_id === 'owner'));
  assert.ok(records.some(({ stream, data }) => stream === 'freebusy' && data.calendar_id === 'owner'));
  assert.equal(records.filter(({ stream }) => stream === 'calendars').length, 1);
  const previous = { type: 'STREAM', stream: { stream_descriptor: { name: 'events' }, stream_state: { updated: recent } } };
  const events = await collect(source.read(config, configured(catalog, ['events'], 'incremental'), [previous]));
  assert.deepEqual(events.filter((entry) => entry.type === 'RECORD').map(({ record }) => record.data.id), ['first', 'cancelled', 'second']);
  assert.equal(events.at(-1).state.stream.stream_state.updated, new Date(now).toISOString());
  const request = calls.find(({ path }) => path === 'calendars/owner/events');
  assert.equal(request.url.searchParams.get('updatedMin'), recent);
  assert.equal(request.url.searchParams.get('showDeleted'), 'true');
  assert.equal((await source.check({ credentials: {} })).status, 'FAILED');
});

test('Calendar rejects repeated pagination and handles selected calendars', async (t) => {
  mockAuth(t);
  const source = new GoogleCalendarSource({ fetcher: async (input) => {
    const url = new URL(input);
    if (url.pathname.endsWith('/calendarList')) return Response.json({ items: [{ id: 'actual', primary: true, accessRole: 'reader' }] });
    return Response.json({ items: [], nextPageToken: 'same' });
  } });
  const selected = { ...config, calendarid: 'primary' };
  assert.equal((await source.check(selected)).status, 'SUCCEEDED');
  const catalog = await source.discover(selected);
  assert.deepEqual(await collect(source.read(selected, configured(catalog, ['acl']))), []);
  await assert.rejects(collect(source.read(selected, configured(catalog, ['events']))), /repeated events page token/u);
  await assert.rejects(collect(source.read({ ...selected, start_date: 'bad' }, configured(catalog, ['events']))), /start_date/u);
});

test('Tasks reads parent lists and incremental tasks across pages', async (t) => {
  mockAuth(t);
  const config = { credentials: { auth_type: 'Client', client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' },
    start_date: '2024-01-01T00:00:00Z' };
  const calls = [];
  const source = new GoogleTasksSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (url.pathname.endsWith('/lists')) {
      if (url.searchParams.has('pageToken')) return Response.json({ items: [{ id: 'b', updated: '2024-02-01T00:00:00Z' }] });
      return Response.json({ items: [{ id: 'a', updated: '2024-01-02T00:00:00Z' }, {}], nextPageToken: 'next' });
    }
    if (url.pathname.endsWith('/a/tasks')) {
      if (url.searchParams.has('pageToken')) return Response.json({ items: [{ id: 'a2', updated: '2024-03-01T00:00:00Z' }] });
      return Response.json({ items: [{ id: 'old', updated: '2023-12-01T00:00:00Z' }, { id: 'a1', updated: '2024-02-01T00:00:00Z' }], nextPageToken: 'next' });
    }
    if (url.pathname.endsWith('/b/tasks')) return Response.json({ items: [{ id: 'b1', updated: '2024-02-02T00:00:00Z' }] });
    throw new Error('Unexpected tasks request ' + url);
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const catalog = await source.discover(config);
  const lists = await collect(source.read(config, configured(catalog, ['tasks'], 'incremental')));
  assert.deepEqual(lists.filter((entry) => entry.type === 'RECORD').map(({ record }) => record.data.id), ['a', 'b']);
  const tasks = await collect(source.read(config, configured(catalog, ['lists_tasks'], 'incremental')));
  assert.deepEqual(tasks.filter((entry) => entry.type === 'RECORD').map(({ record }) => record.data.id), ['a1', 'a2', 'b1']);
  assert.equal(tasks.at(-1).state.stream.stream_state.updated, '2024-03-01T00:00:00.000Z');
  assert.ok(calls.some((url) => url.searchParams.get('updatedMin') === '2024-01-01T00:00:00.000Z'));
  assert.equal((await source.check({ ...config, records_limit: '0' })).status, 'FAILED');
});

test('Sheets discovers grid tabs and reads batches with normalized, duplicate and empty headers', async (t) => {
  mockAuth(t);
  const calls = [];
  let unauthorized = true;
  const source = new GoogleSheetsSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (unauthorized) { unauthorized = false; return new Response('expired', { status: 401 }); }
    if (url.pathname.endsWith('/values:batchGet')) {
      assert.deepEqual(url.searchParams.getAll('ranges'), ["'Owner''s tab'!1:1", "'Empty'!1:1"]);
      return Response.json({ valueRanges: [{ values: [['ID', 'Full Name', 'Full Name', '']] }, { values: [['Name']] }] });
    }
    const range = decodeURIComponent(url.pathname.split('/values/')[1] ?? '');
    if (range.includes('!A2:')) return Response.json({ values: [[1, 'User01', 'A', 'x'], [], [2, 'User17', 'L']] });
    if (range.includes('!A5:')) return Response.json({ values: [[3, 'User23', 'S']] });
    if (url.pathname.endsWith('/values/' + encodeURIComponent(range))) return Response.json({ values: [] });
    return Response.json({ sheets: [
      { properties: { title: "Owner's tab", sheetType: 'GRID', gridProperties: { rowCount: 5, columnCount: 4 } } },
      { properties: { title: 'Empty', sheetType: 'GRID', gridProperties: { rowCount: 1, columnCount: 1 } } },
      { properties: { title: 'Chart', sheetType: 'OBJECT' } },
    ] });
  } });
  const settings = { credentials: { auth_type: 'Client', client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' },
    spreadsheet_id: 'https://docs.google.com/spreadsheets/d/abcdefghijk/edit', batch_size: 3, num_workers: 2,
    names_conversion: true, read_empty_header_columns: true };
  assert.equal((await source.check(settings)).status, 'SUCCEEDED');
  const catalog = await source.discover(settings);
  assert.equal(catalog.streams.length, 2);
  assert.deepEqual(Object.keys(catalog.streams[0].json_schema.properties), ['id', 'full_name_B1', 'full_name_C1', 'column_d']);
  const messages = await collect(source.read(settings, configured(catalog, ["Owner's tab", 'Empty'])));
  assert.equal(messages.length, 3);
  assert.deepEqual(messages[0].record.data, { id: '1', full_name_B1: 'User01', full_name_C1: 'A', column_d: 'x' });
  assert.ok(calls.some((url) => decodeURIComponent(url.pathname).includes('!A5:')));
  assert.equal((await source.check({ ...settings, spreadsheet_id: 'http://docs.google.com/spreadsheets/d/abc' })).status, 'FAILED');
  await assert.rejects(collect(source.read({ ...settings, batch_size: 0 }, configured(catalog, ["Owner's tab"]))), /batch_size/u);
});

test('Google Calendar and Tasks retry rate limits and cancel pending delays', async (t) => {
  mockAuth(t);
  const tasksConfig = { credentials: { auth_type: 'AccessToken', access_token: 'local' }, start_date: '2024-01-01T00:00:00Z' };
  const cases = [
    [GoogleTasksSource, tasksConfig, 'tasks'],
    [GoogleCalendarSource, config, 'colors'],
  ];
  for (const [Source, settings, name] of cases) {
    const catalog = { streams: [{ stream: { name }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
    let attempts = 0;
    const source = new Source({ fetcher: async () => {
      attempts++;
      if (attempts === 1) return new Response('busy', { status: 429, headers: { 'retry-after': '0' } });
      if (attempts === 2) return new Response('rateLimitExceeded', { status: 403,
        headers: { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' } });
      if (attempts === 3) return new Response('busy', { status: 503, headers: { 'retry-after': 'invalid' } });
      return Response.json({ items: [] });
    } });
    await collect(source.read(settings, catalog));
    assert.equal(attempts, 4, name);

    const controller = new AbortController();
    const reason = new Error('Cancelled during retry');
    const cancelled = new Source({ fetcher: async () => {
      setTimeout(() => controller.abort(reason), 20);
      return new Response('busy', { status: 429, headers: { 'retry-after': '60' } });
    } });
    await assert.rejects(collect(cancelled.read(settings, catalog, [], controller.signal)), (error) => error === reason);

    let failures = 0;
    const exhausted = new Source({ fetcher: async () => {
      failures++;
      return new Response('busy', { status: 429, headers: { 'retry-after': '0' } });
    } });
    await assert.rejects(collect(exhausted.read(settings, catalog)), /HTTP 429/u);
    assert.equal(failures, 6, name);
  }
});
