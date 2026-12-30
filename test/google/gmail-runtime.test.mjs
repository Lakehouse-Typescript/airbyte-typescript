import assert from 'node:assert/strict';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { GmailSource } from '../../dist/connectors/gmail.js';

const config = { credentials: { client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' },
  start_date: '2024-01-01T00:00:00Z', include_spam_and_trash: true, user_agent: 'fixture/1' };
const time = (day) => Date.parse(`2024-01-${String(day).padStart(2, '0')}T00:00:00Z`);
const state = (cursor) => ({ type: 'STREAM', stream: { stream_descriptor: { name: 'messages_details' },
  stream_state: { internalDate: String(cursor) } } });
async function read(source, names, states = []) {
  const catalog = await source.discover(config);
  const streams = names.map(([name, mode]) => ({ stream: catalog.streams.find((s) => s.name === name),
    sync_mode: mode ?? 'full_refresh', destination_sync_mode: 'append' }));
  const messages = [];
  for await (const message of source.read(config, { streams }, states)) messages.push(message);
  return messages;
}
const records = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record);

test('Gmail reads mailbox streams, follows pages and retrieves details', async (t) => {
  let authCalls = 0;
  const updates = [];
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    authCalls++;
    if (authCalls === 1) this.emit('tokens', { access_token: 'local', refresh_token: 'rotated', expiry_date: 123 });
    return { authorization: 'Bearer local' };
  });
  const calls = [];
  const source = new GmailSource({ onOAuthTokenUpdated: (update) => updates.push(update), fetcher: async (url, init) => {
    const parsed = new URL(url);
    const path = parsed.pathname.replace('/gmail/v1/users/me/', '');
    calls.push({ path, query: new URLSearchParams(parsed.search) });
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local');
    assert.equal(new Headers(init.headers).get('user-agent'), 'fixture/1');
    assert.equal(init.redirect, 'error');
    if (path === 'profile') return Response.json({ emailAddress: 'me@example.com' });
    if (path === 'labels') return Response.json({ labels: [{ id: 'L1', name: 'Inbox' }] });
    if (path === 'labels/L1') return Response.json({ id: 'L1', name: 'Inbox', type: 'system' });
    if (path === 'drafts') return Response.json({ drafts: [{ id: 'draft' }] });
    if (path === 'threads') return parsed.searchParams.has('pageToken')
      ? Response.json({ threads: [{ id: 't2' }] })
      : Response.json({ threads: [{ id: 't1' }], nextPageToken: 'next' });
    if (path.startsWith('threads/')) return Response.json({ id: path.split('/')[1], messages: [] });
    if (path === 'messages') return parsed.searchParams.has('pageToken')
      ? Response.json({ messages: [{ id: 'm2' }, { id: 'old' }] })
      : Response.json({ messages: [{ id: 'm1' }], nextPageToken: 'next' });
    if (path.startsWith('messages/')) return Response.json({ id: path.split('/')[1],
      internalDate: String(path.endsWith('old') ? time(1) - 1000 : time(path.endsWith('m1') ? 2 : 3)) });
    throw new Error('Unexpected ' + path);
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const result = await read(source, [['profile'], ['labels'], ['labels_details'], ['drafts'], ['messages'],
    ['messages_details', 'incremental'], ['threads'], ['threads_details']], [state(time(2))]);
  const rows = records(result);
  assert.deepEqual(rows.filter((r) => r.stream === 'messages_details').map((r) => r.data.id), ['m1', 'm2']);
  assert.deepEqual(rows.filter((r) => r.stream === 'threads_details').map((r) => r.data.id), ['t1', 't2']);
  const checkpoint = result.findLast((m) => m.type === 'STATE').state.stream.stream_state;
  assert.equal(checkpoint.internalDate, String(time(3)));
  assert.ok(calls.filter((c) => c.path === 'messages').every((c) => c.query.get('includeSpamTrash') === 'true'));
  assert.ok(calls.some((c) => c.path === 'messages/m1' && c.query.get('format') === 'full'));
  assert.deepEqual(updates, [{ accessToken: 'local', refreshToken: 'rotated', expiresAt: 123 }]);
});

test('Gmail retries rate limits and detects repeated pagination tokens', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  let calls = 0;
  const source = new GmailSource({ fetcher: async () => {
    if (++calls === 1) return new Response('rateLimitExceeded', { status: 403, headers: { 'retry-after': '0' } });
    return Response.json({ messages: [], nextPageToken: 'repeat' });
  } });
  await assert.rejects(read(source, [['messages']]), /repeated page token/u);
  assert.equal(calls, 3);
  const denied = new GmailSource({ fetcher: async () => new Response('denied', { status: 401 }) });
  assert.match((await denied.check(config)).message, /HTTP 401/u);
  const invalid = new GmailSource({ fetcher: async () => Response.json([]) });
  assert.match((await invalid.check(config)).message, /JSON object/u);
  await assert.rejects(source.discover({ ...config, start_date: 'bad' }), /start_date/u);
  await assert.rejects(source.discover({ ...config, include_spam_and_trash: 'yes' }), /include_spam/u);
  await assert.rejects(source.discover({ ...config, credentials: {} }), /client_id/u);
});

test('Gmail rejects invalid stream modes and unsafe user agents', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const source = new GmailSource({ fetcher: async () => Response.json({}) });
  await assert.rejects(read(source, [['profile', 'incremental']]), /does not support incremental/u);
  const status = await source.check({ ...config, user_agent: 'bad\nheader' });
  assert.equal(status.status, 'FAILED');
  assert.match(status.message, /user_agent/u);
});
