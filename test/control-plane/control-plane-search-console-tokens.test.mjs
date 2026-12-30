import assert from 'node:assert/strict';
import test from 'node:test';
import { OAuth2Client } from 'google-auth-library';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('Search Console saves rotated tokens and preserves external credentials', async (t) => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const service = new ControlPlaneService(store, {
    dataDirectory: '/dev/shm',
    connectorRegistryUrl: 'disabled',
    externalSecretResolver: (coordinate) => {
      assert.equal(coordinate, 'client-secret');
      return 'resolved-secret';
    },
  });
  const expiry = Date.parse('2030-01-01T12:00:00Z');
  let tokens = { access_token: 'fresh', refresh_token: 'rotated', expiry_date: expiry };
  t.mock.method(OAuth2Client.prototype, 'getRequestHeaders', async function () {
    this.emit('tokens', { refresh_token: 'ignored-without-access' });
    this.emit('tokens', tokens);
    return new Headers({ authorization: 'Bearer ' + tokens.access_token });
  });
  t.mock.method(globalThis, 'fetch', async (_url, init) => {
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer ' + tokens.access_token);
    return Response.json({ permissionLevel: 'siteOwner' });
  });
  const writes = t.mock.method(store, 'updateSourceConfiguration');
  try {
    const source = await service.createSource({
      name: 'Search Console', sourceType: 'google-search-console', workspaceId,
      configuration: {
        authorization: { auth_type: 'Client', client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' },
        site_urls: ['https://example.com/'], start_date: '2025-01-01',
      },
    });
    assert.equal((await service.checkSource(source.sourceId)).status, 'SUCCEEDED');
    const authorization = (await service.getSource(source.sourceId)).configuration.authorization;
    assert.equal(authorization.access_token, 'fresh');
    assert.equal(authorization.refresh_token, 'rotated');
    assert.equal(authorization.token_expiry_date, '2030-01-01T12:00:00.000Z');
    assert.equal(authorization.client_secret, 'secret_coordinate::client-secret');
    assert.equal(writes.mock.callCount(), 1);
    assert.equal((await service.checkSource(source.sourceId)).status, 'SUCCEEDED');
    assert.equal(writes.mock.callCount(), 1);
    tokens = { access_token: 'new-access' };
    assert.equal((await service.checkSource(source.sourceId)).status, 'SUCCEEDED');
    const saved = (await service.getSource(source.sourceId)).configuration.authorization;
    assert.equal(saved.access_token, 'new-access');
    assert.equal(saved.refresh_token, 'rotated');
    assert.equal(saved.token_expiry_date, authorization.token_expiry_date);
    assert.equal(writes.mock.callCount(), 2);
  } finally {
    store.close();
  }
});
