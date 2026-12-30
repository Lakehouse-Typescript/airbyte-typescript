import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import { GoogleSheetsDestination } from '../../dist/connectors/google-sheets-destination.js';

const credentials = { auth_type: 'Client', client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' };
const config = { spreadsheet_id: 'https://docs.google.com/spreadsheets/d/abcdefghijk/edit', credentials };
const stream = (name) => ({ stream: { name, json_schema: { type: 'object', properties: { id: { type: 'string' } } } },
  sync_mode: 'full_refresh', destination_sync_mode: 'append' });

test('Google Sheets refreshes rejected credentials and clears only existing worksheets', async (t) => {
  const clients = [];
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    clients.push(this);
    return new Headers({ authorization: 'Bearer local' });
  });
  const calls = [];
  let unauthorized = true;
  const destination = new GoogleSheetsDestination({ fetcher: async (input, init) => {
    const url = new URL(input);
    calls.push({ path: decodeURIComponent(url.pathname), method: init.method });
    assert.equal(init.headers.get('authorization'), 'Bearer local');
    if (unauthorized) {
      unauthorized = false;
      return Response.json({ error: { message: 'expired' } }, { status: 401 });
    }
    if (url.pathname.endsWith('/abcdefghijk')) {
      return Response.json({ sheets: [{ properties: { sheetId: 7, title: 'items' } }] });
    }
    assert.match(decodeURIComponent(url.pathname), /'items':clear$/u);
    return new Response(null, { status: 204 });
  } });
  assert.deepEqual(await destination.check(config), { status: 'SUCCEEDED' });
  assert.notEqual(clients[0], clients[1]);
  await destination.clear(config, { streams: [stream('items'), stream('missing')] });
  assert.equal(calls.filter(({ method }) => method === 'POST').length, 1);
  assert.equal(clients.at(-1), clients[1]);
});

test('Google Sheets validates credentials, links, responses and cancellation', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  let response = () => Response.json({ error: { message: 'permission denied' } }, { status: 403 });
  const destination = new GoogleSheetsDestination({ fetcher: async () => response() });
  for (const [settings, message] of [
    [{ ...config, spreadsheet_id: 'invalid' }, /spreadsheet_id/u],
    [{ ...config, spreadsheet_id: 'http://docs.google.com/spreadsheets/d/abcdefghijk' }, /HTTPS/u],
    [{ ...config, spreadsheet_id: 'https://example.com/no-sheet' }, /spreadsheet ID/u],
    [{ ...config, credentials: null }, /credentials.*object/u],
    [{ ...config, credentials: { auth_type: 'Other' } }, /auth_type/u],
    [{ ...config, credentials: { auth_type: 'Service', service_account_info: '{' } }, /valid JSON/u],
    [{ ...config, credentials: { auth_type: 'Service', service_account_info: '{}' } }, /service-account/u],
    [config, /denied access.*permission denied/u],
  ]) {
    const status = await destination.check(settings);
    assert.equal(status.status, 'FAILED');
    assert.match(status.message, message);
  }
  response = () => Response.json({ sheets: null });
  assert.match((await destination.check(config)).message, /sheets array/u);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(destination.check(config, controller.signal), /cancelled/u);
  await assert.rejects(destination.clear(config, { streams: [] }, undefined, controller.signal), /cancelled/u);
});

test('Google Sheets retries throttled reads using Retry-After', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => new Headers());
  const waits = [];
  const setTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    if (milliseconds >= 250 && milliseconds <= 10000) {
      waits.push(milliseconds);
      return setTimeout(callback, 0, ...args);
    }
    return setTimeout(callback, milliseconds, ...args);
  });
  for (const [header, expected] of [
    ['0', 250], ['2', 2000], ['Thu, 01 Jan 1970 00:00:00 GMT', 250], ['invalid', 1000],
  ]) {
    let calls = 0;
    const destination = new GoogleSheetsDestination({ fetcher: async () => ++calls === 1
      ? Response.json({ error: { message: 'limited' } }, { status: 429, headers: { 'retry-after': header } })
      : Response.json({ sheets: [] }) });
    assert.deepEqual(await destination.check(config), { status: 'SUCCEEDED' });
    assert.equal(calls, 2);
    assert.ok(waits.includes(expected));
  }
});

test('Google Sheets uses a service account for destination requests', async (t) => {
  let clients = 0;
  t.mock.method(GoogleAuth.prototype, 'getClient', async function () {
    clients++;
    return { getRequestHeaders: async () => new Headers({ authorization: 'Bearer service' }) };
  });
  const destination = new GoogleSheetsDestination({ fetcher: async (_url, init) => {
    assert.equal(init.headers.get('authorization'), 'Bearer service');
    return Response.json({ sheets: [] });
  } });
  const service = { type: 'service_account', client_email: 'service@example.com', private_key: 'fixture' };
  const settings = { ...config, credentials: { auth_type: 'Service', service_account_info: JSON.stringify(service) } };
  assert.deepEqual(await destination.check(settings), { status: 'SUCCEEDED' });
  assert.equal(clients, 1);
});
