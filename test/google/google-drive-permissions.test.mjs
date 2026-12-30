import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleDriveSource, GoogleDriveStreamReader } from '../../dist/connectors/google-drive.js';

const config = {
  folder_url: 'https://drive.google.com/drive/folders/folder',
  credentials: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'token' },
  delivery_method: { delivery_type: 'use_permissions_transfer' },
  streams: [{ name: 'records', format: 'jsonl', globs: ['*'] }],
};
const file = { uri: 'https://drive.google.com/open?id=one', name: 'one', relativePath: 'folder/one',
  modifiedAt: '2025-01-01T00:00:00.000Z', version: JSON.stringify({ id: 'one', name: 'one', mimeType: 'text/plain',
    webViewLink: 'https://drive.google.com/open?id=one' }) };

test('Drive permissions distinguish public, domain, and individual access across pages', async () => {
  const reader = new GoogleDriveStreamReader();
  const requests = [];
  reader.requestJson = async (_config, url) => {
    requests.push(url);
    return url.searchParams.has('pageToken') ? { permissions: [
      { type: 'user', emailAddress: 'user@example.com' }, { type: 'anyone', deleted: true },
    ] } : { nextPageToken: 'next', permissions: [
      { id: 'domainCanFind', type: 'domain', domain: 'Example.COM' },
      { type: 'group', emailAddress: 'group@example.com' },
    ] };
  };
  assert.deepEqual(await reader.getFilePermissions(config, file), {
    allowedIdentityRemoteIds: ['domain:example.com', 'group@example.com', 'user@example.com'], publiclyAccessible: false,
  });
  assert.equal(requests.length, 2);
  assert.match(requests[0].searchParams.get('fields'), /domain/u);
  reader.requestJson = async () => ({ permissions: [{ type: 'anyone' }] });
  assert.equal((await reader.getFilePermissions(config, file)).publiclyAccessible, true);
  reader.requestJson = async () => ({ permissions: [{ type: 'domain' }] });
  await assert.rejects(reader.getFilePermissions(config, file), /incomplete permission/u);
});

test('Drive exports domain groups using directory members', async () => {
  const reader = new GoogleDriveStreamReader();
  reader.listDirectoryItems = async function* (_config, _resource, key) {
    if (key === 'users') {
      yield { primaryEmail: 'b@example.com' };
      yield { primaryEmail: 'a@example.com' };
      yield { primaryEmail: 'c@other.com' };
    }
  };
  const identities = [];
  for await (const identity of reader.listIdentities(config, undefined, new Set(['external.com']))) identities.push(identity);
  assert.deepEqual(identities.find((entry) => entry.remote_id === 'domain:example.com').member_email_addresses,
    ['a@example.com', 'b@example.com']);
  assert.deepEqual(identities.find((entry) => entry.remote_id === 'domain:external.com').member_email_addresses, []);
});

test('Drive detects inherited permission changes with unchanged file metadata', async () => {
  const source = new GoogleDriveSource();
  let permissions = { allowedIdentityRemoteIds: ['domain:example.com'], publiclyAccessible: false };
  let reads = 0;
  let domains;
  source.reader = {
    async *listFiles() { yield { ...file, modifiedAtReliable: false, versionReliable: false }; },
    async getFilePermissions() { reads += 1; return permissions; },
    async *listIdentities(_config, _signal, found) { domains = [...found]; yield { remote_id: 'domain:example.com' }; },
  };
  const discovered = await source.discover(config);
  const stream = discovered.streams.find((entry) => entry.name === 'records');
  assert.deepEqual(stream.source_defined_primary_key, [['id']]);
  assert.ok(stream.json_schema.properties[stream.default_cursor_field[0]]);
  const catalog = { streams: ['identities', 'records'].map((name) => ({ stream: { name },
    sync_mode: 'incremental', destination_sync_mode: 'append' })) };
  async function run(states) {
    const messages = [];
    for await (const message of source.read(config, catalog, states)) messages.push(message);
    return { records: messages.filter((message) => message.type === 'RECORD'),
      states: messages.filter((message) => message.type === 'STATE').map((message) => message.state) };
  }
  const first = await run();
  assert.deepEqual(first.records.map((message) => message.record.stream), ['records', 'identities']);
  assert.ok(Number.isFinite(Date.parse(first.records[0].record.data[stream.default_cursor_field[0]])));
  assert.deepEqual(domains, ['example.com']);
  const second = await run(first.states);
  assert.deepEqual(second.records.map((message) => message.record.stream), ['identities']);
  permissions = { allowedIdentityRemoteIds: ['user@example.com'], publiclyAccessible: true };
  const third = await run(second.states);
  assert.equal(third.records[0].record.data.publicly_accessible, true);
  assert.deepEqual(third.records[0].record.data.allowed_identity_remote_ids, ['user@example.com']);
  assert.equal(reads, 3);
});

test('Drive revokes exported access when a file leaves the selected listing', async () => {
  const source = new GoogleDriveSource();
  let listed = [file];
  source.reader = {
    async *listFiles() { yield* listed; },
    async getFilePermissions() { return { allowedIdentityRemoteIds: ['user@example.com'], publiclyAccessible: true }; },
  };
  const catalog = { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  async function run(states) {
    const messages = [];
    for await (const message of source.read(config, catalog, states)) messages.push(message);
    return { records: messages.filter((message) => message.type === 'RECORD'),
      state: messages.findLast((message) => message.type === 'STATE')?.state };
  }
  const first = await run();
  listed = [];
  const removed = await run([first.state]);
  assert.equal(removed.records.length, 1);
  assert.deepEqual(removed.records[0].record.data.allowed_identity_remote_ids, []);
  assert.equal(removed.records[0].record.data.publicly_accessible, false);
  assert.equal(removed.records[0].record.data.file_path, 'folder/one');
  assert.deepEqual(removed.state.stream.stream_state.files, {});
  assert.equal((await run([removed.state])).records.length, 0);
});

test('Drive rejects incomplete listings before permission reconciliation', async () => {
  const reader = new GoogleDriveStreamReader();
  reader.requestJson = async () => ({ incompleteSearch: true, files: [] });
  await assert.rejects(async () => {
    for await (const _file of reader.listFiles(config, config.streams[0])) {}
  }, /incomplete file listing/u);
});
