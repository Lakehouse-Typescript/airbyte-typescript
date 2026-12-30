import assert from 'node:assert/strict';
import test from 'node:test';
import { JWT, OAuth2Client } from 'google-auth-library';
import { GoogleDriveSource, GoogleDriveStreamReader } from '../../dist/connectors/google-drive.js';

const config = {
  folder_url: 'https://drive.google.com/drive/folders/root',
  credentials: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'token' },
  delivery_method: { delivery_type: 'use_file_transfer' },
  streams: [{ name: 'files', format: 'text' }],
};
const listed = { id: 'doc', name: 'Document', mimeType: 'application/vnd.google-apps.document', version: '1' };
const catalog = { streams: [{ stream: { name: 'files' }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };

async function collect(source, settings, transfer) {
  const messages = [];
  for await (const message of await source.read(settings, catalog, undefined, undefined, undefined, transfer)) {
    messages.push(message);
  }
  return messages;
}

test('Drive waits for refreshed tokens to be saved before making a request', async (t) => {
  const events = [];
  let refreshed = false;
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    if (!refreshed) {
      refreshed = true;
      this.emit('tokens', { access_token: 'access', refresh_token: 'new-refresh', expiry_date: 123 });
    }
    return { authorization: 'Bearer access' };
  });
  const source = new GoogleDriveSource({
    async onOAuthTokenUpdated(tokens) {
      await Promise.resolve();
      events.push(tokens);
    },
    async fetcher(_url, options) {
      assert.deepEqual(events, [{ accessToken: 'access', refreshToken: 'new-refresh', expiresAt: 123 }]);
      assert.equal(options.headers.get('authorization'), 'Bearer access');
      return Response.json({ files: [listed] });
    },
  });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
});

test('Drive validates service account endpoints and uses service credentials', async (t) => {
  t.mock.method(JWT.prototype, 'getRequestHeaders', async function () {
    assert.equal(this.email, 'service@example.com');
    assert.ok(this.scopes.includes('https://www.googleapis.com/auth/drive.readonly'));
    return { authorization: 'Bearer service' };
  });
  const info = { type: 'service_account', client_email: 'service@example.com', private_key: 'unused' };
  const source = new GoogleDriveSource({ fetcher: async (_url, options) => {
    assert.equal(options.headers.get('authorization'), 'Bearer service');
    return Response.json({ files: [listed] });
  } });
  const service = (value) => ({ ...config, credentials: { auth_type: 'Service', service_account_info: JSON.stringify(value) } });
  assert.equal((await source.check(service(info))).status, 'SUCCEEDED');
  for (const extra of [
    { token_uri: 'https://example.com/token' },
    { universe_domain: 'example.com' },
  ]) {
    const result = await source.check(service({ ...info, ...extra }));
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, /token_uri|universe_domain/u);
  }
  assert.match((await source.check(service({ type: 'service_account' }))).message, /client_email/u);
});

test('Drive retries rate limits and server errors and honors cancellation while waiting', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const requests = [];
  const source = new GoogleDriveSource({ fetcher: async (_url, options) => {
    requests.push(options);
    if (requests.length === 1) return new Response('limited', { status: 429, headers: { 'retry-after': '0' } });
    if (requests.length === 2) return new Response('unavailable', {
      status: 503, headers: { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' },
    });
    return Response.json({ files: [listed] });
  } });
  assert.equal((await source.check({ ...config, user_agent: 'sync-client' })).status, 'SUCCEEDED');
  assert.equal(requests.length, 3);
  assert.equal(requests[0].headers.get('user-agent'), 'sync-client');
  assert.equal(requests[0].redirect, 'error');

  const controller = new AbortController();
  const cancelled = new Error('stop waiting');
  const waiting = new GoogleDriveSource({ fetcher: async () => {
    setImmediate(() => controller.abort(cancelled));
    return new Response('limited', { status: 429, headers: { 'retry-after': '10' } });
  } });
  await assert.rejects(waiting.check(config, controller.signal), (error) => error === cancelled);
});

test('Drive exports native text and reports malformed UTF-8', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  let content = new TextEncoder().encode('hello from Drive');
  const requests = [];
  const source = new GoogleDriveSource({ fetcher: async (url) => {
    const parsed = new URL(url);
    requests.push(parsed);
    if (parsed.searchParams.has('q')) return Response.json({ files: [listed] });
    if (parsed.pathname.endsWith('/export')) return new Response(content);
    if (parsed.searchParams.get('fields') === 'version') return Response.json({ version: '1' });
    throw new Error('Unexpected request ' + parsed);
  } });
  const settings = { ...config, delivery_method: { delivery_type: 'use_records_transfer' },
    streams: [{ name: 'files', format: 'text', user_schema: { text: 'string' } }] };
  const records = (await collect(source, settings)).filter((message) => message.type === 'RECORD');
  assert.equal(records[0].record.data.text, 'hello from Drive');
  assert.equal(requests.find((url) => url.pathname.endsWith('/export')).searchParams.get('mimeType'), 'text/plain');
  content = new Uint8Array([0xff]);
  await assert.rejects(collect(source, settings), /not valid UTF-8/u);
});

test('Drive detects duplicate raw paths and invalid transfer settings', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const source = new GoogleDriveSource({ fetcher: async () => Response.json({ files: [
    listed, { ...listed, id: 'another' },
  ] }) });
  await assert.rejects(collect(source, config), /same raw-file path/u);
  await assert.rejects(source.discover({ ...config, streams: [config.streams[0], config.streams[0]] }), /must be unique/u);
  await assert.rejects(source.discover({ ...config, streams: [{ name: 'files', format: 'unknown' }] }), /unsupported/u);
  await assert.rejects(collect(source, { ...config, start_date: 'yesterday' }), /valid datetime/u);
  assert.equal((await source.check({ ...config, user_agent: 'bad\nagent' })).status, 'FAILED');
});

test('Drive rejects repeated permission and directory pages', async () => {
  const reader = new GoogleDriveStreamReader();
  reader.requestJson = async () => ({ nextPageToken: 'again', permissions: [], users: [], groups: [] });
  const file = { uri: 'drive:doc', name: 'doc', relativePath: 'doc', modifiedAt: '2025-01-01',
    version: JSON.stringify({ id: 'doc', name: 'doc', mimeType: 'text/plain', webViewLink: 'https://drive.google.com/doc' }) };
  await assert.rejects(reader.getFilePermissions(config, file), /repeated permission page token/u);
  await assert.rejects(async () => {
    for await (const _identity of reader.listIdentities(config)) {}
  }, /repeated users page token/u);
});
