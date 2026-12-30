import assert from 'node:assert/strict';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('Google source checks persist rotated tokens and keep external secrets', async (t) => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    externalSecretResolver: (coordinate) => {
      assert.equal(coordinate, 'client-secret');
      return 'resolved-secret';
    } });
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    this.emit('tokens', { refresh_token: 'ignored' });
    this.emit('tokens', { access_token: 'fresh', refresh_token: 'rotated', expiry_date: 1893500000000 });
    return { authorization: 'Bearer fresh' };
  });
  let connector;
  t.mock.method(globalThis, 'fetch', async (input, init) => {
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer fresh');
    const path = new URL(input).pathname;
    if (connector === 'google-ads' && path.endsWith('/googleAds:search')) {
      return Response.json({ results: [{ customer: { id: '1234567890', manager: false, timeZone: 'UTC' } }] });
    }
    if (connector === 'google-drive' && path.endsWith('/files')) return Response.json({ files: [{
      id: 'file', name: 'items.jsonl', mimeType: 'text/plain', modifiedTime: '2025-01-01T00:00:00Z',
    }] });
    if (connector === 'gmail' && path.endsWith('/profile')) return Response.json({ emailAddress: 'me@example.com' });
    if (connector === 'google-calendar' && path.endsWith('/calendars/primary')) return Response.json({ id: 'primary' });
    if (connector === 'google-tasks' && path.endsWith('/users/@me/lists')) return Response.json({ items: [] });
    throw new Error('Unexpected request for ' + connector + ' ' + path);
  });
  const credentials = { client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' };
  const fixtures = [
    ['google-ads', { credentials: { ...credentials, auth_type: 'Client' }, customer_id: '1234567890' }],
    ['google-drive', { credentials: { ...credentials, auth_type: 'Client' }, folder_url: 'https://drive.google.com/drive/folders/folder',
      delivery_method: { delivery_type: 'use_file_transfer' }, streams: [{ name: 'items', format: 'jsonl', globs: ['*'] }] }],
    ['gmail', { credentials }],
    ['google-calendar', { credentials: { ...credentials, auth_type: 'oauth2.0' }, calendarid: 'primary' }],
    ['google-tasks', { credentials: { ...credentials, auth_type: 'Client' }, start_date: '2025-01-01T00:00:00Z' }],
  ];
  try {
    const writes = t.mock.method(store, 'updateSourceConfiguration');
    for (const [name, configuration] of fixtures) {
      connector = name;
      const source = await service.createSource({ name, sourceType: name, workspaceId, configuration });
      for (let attempt = 0; attempt < 2; attempt++) {
        const result = await service.checkSource(source.sourceId);
        assert.equal(result.status, 'SUCCEEDED', name + ': ' + result.message);
      }
      assert.deepEqual((await service.getSource(source.sourceId)).configuration.credentials, {
        ...configuration.credentials, access_token: 'fresh', refresh_token: 'rotated',
        token_expiry_date: new Date(1893500000000).toISOString(),
      });
    }
    assert.equal(writes.mock.callCount(), fixtures.length);
  } finally { store.close(); }
});
