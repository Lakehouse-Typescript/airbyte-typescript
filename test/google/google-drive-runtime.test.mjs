import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { GoogleDriveSource, GoogleDriveStreamReader } from '../../dist/connectors/google-drive.js';

const config = { folder_url: 'https://drive.google.com/drive/folders/root-id',
  credentials: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'refresh' },
  streams: [{ name: 'records', format: 'jsonl', globs: ['*', '**/*'], user_schema: { id: 'integer', value: 'string' } }] };
const file = (id, name, mimeType = 'application/json') => ({ id, name, mimeType, version: '1', size: '24',
  modifiedTime: '2025-01-01T00:00:00Z', createdTime: '2024-01-01T00:00:00Z' });
function api() {
  const calls = [];
  const fetcher = async (url, init) => {
    const parsed = new URL(url);
    calls.push({ url: parsed, init });
    if (parsed.pathname.endsWith('/files')) {
      const query = parsed.searchParams.get('q');
      if (query.includes('root-id')) return parsed.searchParams.has('pageToken')
        ? Response.json({ files: [file('root', 'root.jsonl')] })
        : Response.json({ files: [file('folder', 'nested', 'application/vnd.google-apps.folder')], nextPageToken: 'next' });
      if (query.includes("'folder'")) return Response.json({ files: [file('child', 'child.jsonl')] });
    }
    if (parsed.pathname.endsWith('/permissions')) return Response.json({ permissions: [{ type: 'domain', domain: 'Example.com' }] });
    if (parsed.pathname.includes('/admin/directory/')) {
      if (parsed.pathname.endsWith('/users')) return Response.json({ users: [{ primaryEmail: 'a@example.com',
        name: { fullName: 'A' }, emails: [{ address: 'alias@example.com' }] }] });
      if (parsed.pathname.endsWith('/members')) return Response.json({ members: [{ email: 'a@example.com' }] });
      if (parsed.pathname.endsWith('/groups')) return Response.json({ groups: [{ id: 'g', email: 'g@example.com', name: 'G' }] });
    }
    if (parsed.searchParams.get('alt') === 'media') return new Response('{"id":' + (parsed.pathname.endsWith('/root') ? 1 : 2) + ',"value":"ok"}\n',
      { headers: { 'content-type': 'application/json' } });
    if (parsed.searchParams.get('fields') === 'version') return Response.json({ version: '1' });
    throw new Error('Unexpected ' + parsed);
  };
  return { calls, fetcher };
}
async function read(source, configuration, streams, states, transfer) {
  const messages = [];
  for await (const message of await source.read(configuration, { streams }, states, undefined, undefined, transfer)) messages.push(message);
  return messages;
}
const rows = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record);
const states = (messages) => messages.filter((m) => m.type === 'STATE').map((m) => m.state);
const stream = (name, mode = 'incremental', extra = {}) => ({ stream: { name }, sync_mode: mode, destination_sync_mode: 'append', ...extra });

test('Drive lists nested files, downloads records and skips unchanged versions', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const { calls, fetcher } = api();
  const source = new GoogleDriveSource({ fetcher });
  const catalog = await source.discover(config);
  assert.equal(catalog.streams[0].name, 'records');
  const first = await read(source, config, [stream('records')]);
  assert.deepEqual(rows(first).map((r) => r.data.id).sort(), [1, 2]);
  assert.ok(states(first).length > 0);
  const downloads = calls.filter((c) => c.url.searchParams.get('alt') === 'media').length;
  const second = await read(source, config, [stream('records')], states(first));
  assert.deepEqual(rows(second), []);
  assert.equal(calls.filter((c) => c.url.searchParams.get('alt') === 'media').length, downloads);
  assert.ok(calls.some((c) => c.url.searchParams.get('pageToken') === 'next'));
  assert.ok(calls.some((c) => c.url.searchParams.get('q')?.includes("'folder'")));
  assert.ok(calls.every((c) => new Headers(c.init.headers).get('authorization') === 'Bearer local'));
});

test('Drive stages raw files and exports native documents', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const directory = await mkdtemp(join(tmpdir(), 'drive-stage-'));
  const rawConfig = { ...config, delivery_method: { delivery_type: 'use_file_transfer', preserve_directory_structure: true } };
  const requests = [];
  const source = new GoogleDriveSource({ fetcher: async (url) => {
    const parsed = new URL(url);
    requests.push(parsed);
    if (parsed.pathname.endsWith('/files')) return Response.json({ files: [
      file('doc', 'Document', 'application/vnd.google-apps.document'),
    ] });
    if (parsed.pathname.endsWith('/export')) return new Response('document bytes');
    if (parsed.searchParams.get('fields') === 'version') return Response.json({ version: '1' });
    throw new Error('Unexpected ' + parsed);
  } });
  try {
    const catalog = await source.discover(rawConfig);
    assert.equal(catalog.streams[0].is_file_based, true);
    const result = await read(source, rawConfig, [stream('records')], undefined,
      { directory, stagingDirectory: directory });
    const record = rows(result)[0];
    assert.equal(record.data.file_name, 'Document.docx');
    assert.equal(record.data.bytes, 14);
    assert.equal(await readFile(record.file_reference.staging_file_url, 'utf8'), 'document bytes');
    assert.match(requests.find((url) => url.pathname.endsWith('/export')).searchParams.get('mimeType'), /wordprocessingml/u);
    const metadataOnly = await read(source, rawConfig, [stream('records', 'full_refresh', { include_files: false })]);
    assert.equal(rows(metadataOnly)[0].file_reference, undefined);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('Drive exports permissions and directory identities from real API responses', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  const { fetcher } = api();
  const source = new GoogleDriveSource({ fetcher });
  const permissions = { ...config, delivery_method: { delivery_type: 'use_permissions_transfer',
    include_identities_stream: true, domain: 'example.com' } };
  assert.equal((await source.check(permissions)).status, 'SUCCEEDED');
  const catalog = await source.discover(permissions);
  assert.deepEqual(catalog.streams.map((s) => s.name), ['records', 'identities']);
  const messages = await read(source, permissions, [stream('identities', 'full_refresh'), stream('records')]);
  const data = rows(messages);
  assert.equal(data[0].stream, 'records');
  assert.deepEqual(data[0].data.allowed_identity_remote_ids, ['domain:example.com']);
  assert.deepEqual(data.filter((r) => r.stream === 'identities').map((r) => r.data.remote_id),
    ['a@example.com', 'g@example.com', 'domain:example.com']);
});

test('Drive rejects incomplete listings, repeated tokens and invalid credentials', async (t) => {
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async () => ({ authorization: 'Bearer local' }));
  for (const page of [{ incompleteSearch: true }, { files: [], nextPageToken: 'same' }]) {
    const reader = new GoogleDriveStreamReader({ fetcher: async () => Response.json(page) });
    await assert.rejects(async () => { for await (const _file of reader.listFiles(config, config.streams[0])) {} },
      /incomplete|repeated/u);
  }
  const source = new GoogleDriveSource({ fetcher: async () => Response.json({ files: [] }) });
  assert.equal((await source.check({ ...config, folder_url: 'https://example.com/folders/id' })).status, 'FAILED');
  assert.equal((await source.check({ ...config, credentials: { auth_type: 'Service', service_account_info: '{' } })).status, 'FAILED');
  await assert.rejects(source.discover({ ...config, delivery_method: { delivery_type: 'use_file_transfer' } }), /No files matched/u);
});
