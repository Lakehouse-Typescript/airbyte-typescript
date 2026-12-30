import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('Rotated connector tokens are saved while unchanged external references remain intact', async (t) => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    externalSecretResolver: (coordinate, context) => {
      assert.equal(context.workspaceId, workspaceId);
      assert.equal(coordinate, 'client-secret');
      return 'resolved-secret';
    } });
  const calls = [];
  let connector;
  t.mock.method(globalThis, 'fetch', async (input, init) => {
    const url = new URL(input);
    calls.push({ connector, path: url.pathname, headers: new Headers(init?.headers) });
    if (url.pathname.endsWith('/token') || url.pathname === '/oauth/tokens') {
      return Response.json({ access_token: 'access', refresh_token: 'rotated', expires_in: 3600,
        instance_url: 'https://instance.example' });
    }
    if (connector === 'linear') return Response.json({ data: { issues: { nodes: [], pageInfo: { hasNextPage: false } } } });
    if (connector === 'zendesk') return Response.json({ groups: [], meta: { has_more: false } });
    if (connector === 'amazon-ads') return Response.json([]);
    return Response.json({ payload: { Orders: [] } });
  });
  const date = new Date(Date.now() - 2 * 86_400_000).toISOString().slice(0, 10);
  const fixtures = [
    ['salesforce', { client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' }],
    ['linear', { credentials: { auth_type: 'OAuth2.0', client_id: 'id',
      client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' } }],
    ['amazon-ads', { client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old',
      region: 'NA', start_date: date, end_date: date }],
    ['amazon-seller-partner', { aws_environment: 'PRODUCTION', region: 'US', account_type: 'Seller',
      lwa_app_id: 'id', lwa_client_secret: 'secret_coordinate::client-secret', refresh_token: 'old',
      replication_start_date: date + 'T00:00:00Z', replication_end_date: date + 'T23:59:59Z' }],
    ['zendesk', { auth_type: 'OAuth', subdomain: 'test', start_date: date,
      client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' }],
  ];
  try {
    for (const [name, configuration] of fixtures) {
      connector = name;
      const source = await service.createSource({ name, sourceType: name, workspaceId, configuration });
      const status = await service.checkSource(source.sourceId);
      assert.equal(status.status, 'SUCCEEDED', name + ': ' + status.message);
      const saved = (await service.getSource(source.sourceId)).configuration;
      const credentials = name === 'linear' ? saved.credentials : saved;
      assert.equal(credentials.refresh_token, 'rotated', name);
      assert.equal(credentials[name === 'amazon-seller-partner' ? 'lwa_client_secret' : 'client_secret'],
        'secret_coordinate::client-secret', name);
      if (name === 'linear') {
        assert.equal(credentials.access_token, 'access');
        assert.ok(Number.isFinite(Date.parse(credentials.token_expiry_date)));
      } else {
        assert.equal(credentials.access_token, undefined, name);
      }
      assert.ok(calls.some((call) => call.connector === name), name);
    }
  } finally { store.close(); }
});
