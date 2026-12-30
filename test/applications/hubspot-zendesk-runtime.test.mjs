import assert from 'node:assert/strict';
import test from 'node:test';
import { HubSpotSource } from '../../dist/connectors/hubspot.js';
import { ZendeskSource } from '../../dist/connectors/zendesk.js';

const state = (name, streamState) => ({ type: 'STREAM', stream: {
  stream_descriptor: { name }, stream_state: streamState,
} });
async function read(source, config, name, mode = 'full_refresh', states = []) {
  const catalog = await source.discover(config);
  const stream = catalog.streams.find((entry) => entry.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(config, { streams: [{
    stream, sync_mode: mode, destination_sync_mode: 'append',
  }] }, states)) messages.push(message);
  return messages;
}
const records = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);
const checkpoint = (messages) => messages.filter((m) => m.type === 'STATE').at(-1)?.state.stream.stream_state;
const date = (day) => `2024-01-${String(day).padStart(2, '0')}T00:00:00.000Z`;

test('HubSpot initial and resumed incremental reads use the appropriate endpoints', async () => {
  const calls = [];
  const config = { access_token: 'token', start_date: date(2), api_base_url: 'https://hub.example/',
    api_version: '2024-01', page_size: 2, call_rate_limit_per_second: 100,
    lookback_window_minutes: 5, properties: { contacts: ['email', 'email', 'firstname'] } };
  const source = new HubSpotSource({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    calls.push({ url: parsed, method: init.method, headers: new Headers(init.headers), body: init.body });
    if (parsed.pathname.endsWith('/owners')) return Response.json({ results: [{ id: 'owner' }] });
    if (parsed.pathname.endsWith('/search')) return Response.json({ results: [{ id: 'c3', updatedAt: date(3) }] });
    if (parsed.searchParams.has('after')) return Response.json({ results: [{ id: 'c2', updatedAt: date(2) }] });
    return Response.json({ results: [{ id: 'old', updatedAt: date(1) }], paging: { next: { after: 'next' } } });
  } });
  const initial = await read(source, config, 'contacts', 'incremental');
  assert.deepEqual(records(initial).map((row) => row.id), ['c2']);
  assert.equal(checkpoint(initial).updatedAt, date(2));
  assert.equal(calls[0].method, 'GET');
  assert.equal(calls[0].headers.get('authorization'), 'Bearer token');
  assert.equal(calls[0].url.pathname, '/crm/objects/2024-01/contacts');
  assert.deepEqual(calls[0].url.searchParams.getAll('properties'), ['email', 'firstname']);
  assert.equal(calls[1].url.searchParams.get('after'), 'next');
  const resumed = await read(source, config, 'contacts', 'incremental', [state('contacts', { updatedAt: date(2) })]);
  assert.equal(records(resumed)[0].id, 'c3');
  const search = calls.at(-1);
  assert.equal(search.method, 'POST');
  const body = JSON.parse(search.body);
  assert.equal(body.filterGroups[0].filters[0].value, String(Date.parse(date(2)) - 300_000));
  assert.deepEqual(body.sorts, [{ propertyName: 'lastmodifieddate', direction: 'ASCENDING' }]);
  assert.equal(records(await read(source, config, 'owners'))[0].id, 'owner');
});

test('HubSpot supports all CRM streams and validates malformed pages', async () => {
  const config = { access_token: 'token', call_rate_limit_per_second: 100 };
  for (const name of ['companies', 'deals', 'tickets']) {
    let body;
    const source = new HubSpotSource({ fetcher: async (_url, init) => {
      body = JSON.parse(init.body);
      return Response.json({ results: [{ id: name, updatedAt: date(3) }] });
    } });
    const result = await read(source, config, name, 'incremental', [state(name, { updatedAt: date(2) })]);
    assert.equal(records(result)[0].id, name);
    assert.equal(body.filterGroups[0].filters[0].propertyName, 'hs_lastmodifieddate');
  }
  for (const page of [{ wrong: [] }, { results: [null] }, { results: [], paging: { next: {} } }]) {
    const source = new HubSpotSource({ fetcher: async () => Response.json(page) });
    await assert.rejects(read(source, config, 'contacts'), /HubSpot/u);
  }
  const source = new HubSpotSource({ fetcher: async () => Response.json({ results: [{}] }) });
  await assert.rejects(read(source, config, 'contacts', 'incremental'), /updatedAt/u);
  await assert.rejects(read(source, { ...config, api_base_url: 'http://example.com' }, 'contacts'));
});

test('Zendesk cursor and time exports resume from their saved checkpoints', async () => {
  const calls = [];
  const config = { auth_type: 'ApiToken', email: 'me@example.com', api_token: 'secret', subdomain: 'test',
    api_base_url: 'https://zendesk.example/api/v2/', start_date: date(2), page_size: 2 };
  const source = new ZendeskSource({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    calls.push({ url: parsed, authorization: new Headers(init.headers).get('authorization') });
    const name = parsed.pathname.split('/')[3];
    if (name === 'incremental') {
      const collection = parsed.pathname.split('/')[4];
      if (collection === 'organizations') return Response.json({ organizations: [{ id: 5, updated_at: date(3) }],
        end_of_stream: true, end_time: 1704240000 });
      if (parsed.searchParams.has('cursor')) return Response.json({ [collection]: [{ id: 2, updated_at: date(3) }],
        end_of_stream: true, after_cursor: 'saved' });
      return Response.json({ [collection]: [{ id: 0, updated_at: date(1) }, { id: 1, updated_at: date(2) }],
        end_of_stream: false, after_cursor: 'page2' });
    }
    if (name === 'groups') {
      if (parsed.searchParams.has('page[after]')) return Response.json({ groups: [{ id: 4 }], meta: { has_more: false } });
      return Response.json({ groups: [{ id: 3 }], meta: { has_more: true, after_cursor: 'next' } });
    }
    throw new Error('Unexpected ' + parsed.pathname);
  } });
  const initial = await read(source, config, 'tickets', 'incremental');
  assert.deepEqual(records(initial).map((r) => r.id), [1, 2]);
  assert.equal(checkpoint(initial).cursor, 'saved');
  assert.equal(calls[0].url.searchParams.get('start_time'), String(Date.parse(date(2)) / 1000));
  assert.equal(calls[1].url.searchParams.get('cursor'), 'page2');
  assert.equal(calls[0].authorization, 'Basic ' + Buffer.from('me@example.com/token:secret').toString('base64'));
  const resumed = await read(source, config, 'users', 'incremental', [state('users', { cursor: 'previous' })]);
  assert.equal(checkpoint(resumed).cursor, 'saved');
  assert.equal(calls.at(-1).url.searchParams.get('cursor'), 'previous');
  const orgs = await read(source, config, 'organizations', 'incremental', [state('organizations', { start_time: 1704153600 })]);
  assert.equal(checkpoint(orgs).start_time, 1704240000);
  assert.equal(calls.at(-1).url.searchParams.get('start_time'), '1704153600');
  assert.deepEqual(records(await read(source, config, 'groups')).map((r) => r.id), [3, 4]);
});

test('Zendesk refreshes OAuth on rejection and persists a rotated refresh token', async () => {
  const calls = [];
  const updates = [];
  const source = new ZendeskSource({ onRefreshTokenUpdated: (token) => updates.push(token),
    fetcher: async (url, init) => {
      const path = new URL(url).pathname;
      const authorization = new Headers(init.headers).get('authorization');
      calls.push({ path, authorization, body: init.body });
      if (path === '/oauth/tokens') {
        const form = new URLSearchParams(init.body);
        assert.equal(form.get('refresh_token'), calls.filter((c) => c.path === '/oauth/tokens').length === 1 ? 'refresh' : 'rotated');
        return Response.json({ access_token: 'access' + updates.length, refresh_token: 'rotated', expires_in: 3600 });
      }
      if (authorization === 'Bearer access0') return Response.json({}, { status: 401 });
      return Response.json({ groups: [{ id: 1 }], meta: { has_more: false } });
    } });
  const config = { auth_type: 'OAuth', api_base_url: 'https://zendesk.example/api/v2/', subdomain: 'test',
    start_date: date(1), client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' };
  assert.equal(records(await read(source, config, 'groups'))[0].id, 1);
  assert.equal(calls.filter((c) => c.path === '/oauth/tokens').length, 2);
  assert.deepEqual(updates, ['rotated', 'rotated']);
  assert.equal(calls.at(-1).authorization, 'Bearer access1');
});

test('Zendesk validates pagination and reports API-token failures', async () => {
  const config = { auth_type: 'ApiToken', email: 'me', api_token: 'secret', subdomain: 'test', start_date: date(1) };
  const denied = new ZendeskSource({ fetcher: async () => Response.json({}, { status: 401 }) });
  assert.equal((await denied.check(config)).status, 'FAILED');
  for (const page of [{ tickets: [], end_of_stream: false }, { tickets: [], end_of_stream: 'false' },
    { tickets: [null], end_of_stream: true, after_cursor: 'x' }]) {
    const source = new ZendeskSource({ fetcher: async () => Response.json(page) });
    await assert.rejects(read(source, config, 'tickets', 'incremental'));
  }
});

test('Zendesk follows pagination links and validates incomplete pages', async () => {
  const config = { auth_type: 'ApiToken', email: 'me', api_token: 'secret', subdomain: 'test',
    api_base_url: 'https://zendesk.example/api/v2/', start_date: date(1) };
  const calls = [];
  const source = new ZendeskSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (calls.length === 1) return Response.json({ groups: [{ id: 1 }], links: { next: 'https://zendesk.example/?page%5Bafter%5D=one' } });
    if (calls.length === 2) return Response.json({ groups: [{ id: 2 }], links: { next: 'https://zendesk.example/?cursor=two' } });
    return Response.json({ groups: [{ id: 3 }], meta: { has_more: false } });
  } });
  assert.deepEqual(records(await read(source, config, 'groups')).map((row) => row.id), [1, 2, 3]);
  assert.equal(calls[1].searchParams.get('page[after]'), 'one');
  assert.equal(calls[2].searchParams.get('page[after]'), 'two');
  const missing = new ZendeskSource({ fetcher: async () => Response.json({ groups: [], meta: { has_more: true },
    links: { next: 'invalid URL' } }) });
  await assert.rejects(read(missing, config, 'groups'), /more pages.*after cursor/u);
  const badTime = new ZendeskSource({ fetcher: async () => Response.json({ organizations: [], end_of_stream: true, end_time: -1 }) });
  await assert.rejects(read(badTime, config, 'organizations', 'incremental'), /valid end_time/u);
});

test('Zendesk retries rate limits using the available response headers', async () => {
  const config = { auth_type: 'ApiToken', email: 'me', api_token: 'secret', subdomain: 'test', start_date: date(1) };
  const headers = [
    { 'retry-after': '0' },
    { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' },
    { 'retry-after': 'invalid', 'ratelimit-reset': '0' },
    { 'ratelimit-reset': 'invalid' },
  ];
  let attempts = 0;
  const source = new ZendeskSource({ fetcher: async () => {
    const current = headers[attempts++];
    return current ? new Response('busy', { status: 429, headers: current }) : Response.json({ groups: [{ id: 1 }] });
  } });
  assert.deepEqual(records(await read(source, config, 'groups')), [{ id: 1 }]);
  assert.equal(attempts, 5);
});
