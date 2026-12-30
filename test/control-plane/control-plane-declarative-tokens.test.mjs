import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('declarative source checks persist OAuth rotations', async (t) => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm', connectorRegistryUrl: 'disabled',
    externalSecretResolver: (coordinate) => {
      assert.equal(coordinate, 'client-secret');
      return 'resolved-secret';
    } });
  let connector;
  const calls = [];
  t.mock.method(globalThis, 'fetch', async (input, init) => {
    const url = new URL(input);
    calls.push([connector, url.pathname]);
    if (init?.method === 'POST' && /token$/u.test(url.pathname)) {
      return Response.json({ access_token: 'fresh', refresh_token: 'rotated', expires_in: 3600 });
    }
    assert.equal(new Headers(init?.headers).get('authorization'), 'Bearer fresh');
    if (connector === 'asana') return Response.json({ data: [{ gid: 'workspace', name: 'Workspace' }] });
    if (connector === 'gitlab') return Response.json(url.pathname.endsWith('/groups')
      ? [{ id: 1, name: 'Group', full_path: 'group' }] : []);
    if (connector === 'jira') return Response.json({ values: [], isLast: true, total: 0 });
    if (connector === 'airtable') return Response.json(url.pathname.endsWith('/meta/bases')
      ? { bases: [{ id: 'app123', name: 'Base', permissionLevel: 'create' }] }
      : { tables: [], individualCollaborators: [], baseCollaborators: [] });
    throw new Error('Unexpected request ' + url.pathname);
  });
  const credentials = { client_id: 'id', client_secret: 'secret_coordinate::client-secret', refresh_token: 'old' };
  const fixtures = [
    ['asana', { credentials: { ...credentials, option_title: 'OAuth Credentials' } }],
    ['gitlab', { credentials: { ...credentials, auth_type: 'oauth2.0' }, api_url: 'gitlab.com' }],
    ['jira', { domain: 'example.atlassian.net', credentials: { ...credentials, auth_type: 'OAuth2.0', cloud_id: 'cloud' },
      start_date: '2024-01-01T00:00:00Z' }],
    ['airtable', { credentials: { ...credentials, auth_method: 'oauth2.0' } }],
  ];
  try {
    for (const [name, configuration] of fixtures) {
      connector = name;
      const source = await service.createSource({ name, sourceType: name, workspaceId, configuration });
      const result = await service.checkSource(source.sourceId);
      assert.equal(result.status, 'SUCCEEDED', name + ': ' + result.message);
      const saved = (await service.getSource(source.sourceId)).configuration.credentials;
      assert.equal(saved.access_token, 'fresh', name);
      assert.equal(saved.refresh_token, 'rotated', name);
      assert.equal(saved.client_secret, credentials.client_secret, name);
      assert.ok(Number.isFinite(Date.parse(saved.token_expiry_date)), name);
      assert.ok(calls.some(([connectorName, path]) => connectorName === name && /token$/u.test(path)), name);
    }
  } finally { store.close(); }
});
