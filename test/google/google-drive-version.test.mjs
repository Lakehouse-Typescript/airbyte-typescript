import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';
import { GoogleDriveStreamReader } from '../../dist/connectors/google-drive.js';

const config = {
  folder_url: 'https://drive.google.com/drive/folders/folder',
  credentials: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'token' },
  streams: [{ name: 'records', format: 'jsonl', globs: ['*'], user_schema: { id: 'integer' } }],
};

function fixture(mimeType = 'application/json') {
  const reader = new GoogleDriveStreamReader();
  const requests = [];
  let version = '42';
  reader.requestJson = async (_config, url) => {
    requests.push(url);
    if (url.searchParams.has('q')) return { files: [{ id: 'one', name: 'one', mimeType,
      modifiedTime: '2025-01-01T00:00:00Z', version: '42' }] };
    return { version };
  };
  reader.request = async (_config, url) => {
    requests.push(url);
    return new Response('{"id":1}\n', { headers: { 'content-type': 'application/json' } });
  };
  return { reader, requests, change: () => { version = '43'; } };
}

test('Drive downloads verify the listed version after streaming', async () => {
  for (const mimeType of ['application/json', 'application/vnd.google-apps.document']) {
    const { reader, requests, change } = fixture(mimeType);
    const files = [];
    for await (const file of reader.listFiles(config, { format: 'jsonl', globs: ['*'] })) files.push(file);
    assert.match(requests[0].searchParams.get('fields'), /version/u);
    const response = await reader.getFileResponse({}, files[0], 'use_file_transfer');
    assert.equal(requests.length, 2);
    assert.equal(await response.text(), '{"id":1}\n');
    assert.equal(requests[2].searchParams.get('fields'), 'version');
    change();
    const changed = await reader.getFileResponse({}, files[0], 'use_records_transfer');
    await assert.rejects(changed.text(), /changed during the sync/u);
  }
});

test('a changed Drive download never produces a file checkpoint', async () => {
  const { reader, change } = fixture();
  change();
  const source = new FileBasedSource({ reader });
  const catalog = { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const states = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog)) if (message.type === 'STATE') states.push(message);
  }, /changed during the sync/u);
  assert.deepEqual(states, []);
});

test('Drive verifies fallback metadata when a version is unavailable', async () => {
  const { reader } = fixture();
  const file = { uri: 'https://drive.google.com/open?id=one', relativePath: 'one', name: 'one',
    modifiedAt: '2025-01-01T00:00:00.000Z', version: JSON.stringify({ id: 'one', name: 'one',
      mimeType: 'application/json', webViewLink: 'https://drive.google.com/open?id=one', md5Checksum: 'abc' }) };
  reader.requestJson = async (_config, url) => {
    assert.equal(url.searchParams.get('fields'), 'modifiedTime,md5Checksum');
    return { modifiedTime: '2025-01-01T00:00:00Z', md5Checksum: 'different' };
  };
  const response = await reader.getFileResponse(config, file, 'use_records_transfer');
  await assert.rejects(response.text(), /changed during the sync/u);
  const unversioned = { ...file, modifiedAtReliable: false, version: JSON.stringify({ id: 'one', name: 'one',
    mimeType: 'application/json', webViewLink: file.uri }) };
  const unversionedResponse = await reader.getFileResponse(config, unversioned, 'use_records_transfer');
  assert.equal(await unversionedResponse.text(), '{"id":1}\n');
});

test('Drive rereads files without version metadata on each incremental sync', async () => {
  const { reader } = fixture();
  let content = '{"id":1}\n';
  reader.requestJson = async () => ({ files: [{ id: 'one', name: 'one', mimeType: 'application/json' }] });
  reader.request = async () => new Response(content);
  const source = new FileBasedSource({ reader });
  const catalog = { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  async function read(states) {
    const records = [];
    let state;
    for await (const message of source.read(config, catalog, states)) {
      if (message.type === 'RECORD') records.push(message.record.data);
      if (message.type === 'STATE') state = message.state;
    }
    return { records, state };
  }
  const first = await read();
  content = '{"id":2}\n';
  const second = await read([first.state]);
  assert.deepEqual(first.records.map(({ id }) => id), [1]);
  assert.deepEqual(second.records.map(({ id }) => id), [2]);
  assert.deepEqual((await read([second.state])).records.map(({ id }) => id), [2]);
});
