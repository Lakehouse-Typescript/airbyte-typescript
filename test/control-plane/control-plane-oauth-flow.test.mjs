import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlPlaneError, ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const code = (expected) => (error) => error instanceof ControlPlaneError && error.statusCode === expected;
const spec = (overrides = {}) => ({
  protocol_version: '0.19.0', connectionSpecification: { type: 'object', properties: {
    credentials: { type: 'object', properties: { client_id: { type: 'string' },
      client_secret: { type: 'string', airbyte_secret: true }, refresh_token: { type: 'string', airbyte_secret: true } } },
  } },
  advanced_auth: { auth_flow_type: 'oauth2.0', oauth_config_specification: {
    oauth_user_input_from_connector_config_specification: { type: 'object', additionalProperties: false,
      required: ['account'], properties: { account: { type: 'string', path_in_connector_config: ['options', 'account'] } } },
    complete_oauth_server_input_specification: { type: 'object' },
    complete_oauth_server_output_specification: { type: 'object', additionalProperties: false,
      required: ['client_id', 'client_secret'], properties: {
        client_id: { type: 'string', path_in_connector_config: ['credentials', 'client_id'] },
        client_secret: { type: 'string', path_in_connector_config: ['credentials', 'client_secret'] },
      } },
    complete_oauth_output_specification: { type: 'object', required: ['refresh_token'], properties: {
      refresh_token: { type: 'string', path_in_oauth_response: ['tokens', 'refresh'],
        path_in_connector_config: ['credentials', 'refresh_token'] },
    } },
    oauth_connector_input_specification: {
      consent_url: 'https://identity.example/authorize?{{client_id_param}}&{{redirect_uri_param}}&{{state_param}}',
      access_token_url: 'https://identity.example/token',
      access_token_headers: { 'x-client': '{{client_id_value}}' },
      access_token_params: { code: '{{auth_code_value}}', client_id: '{{client_id_value}}',
        client_secret: '{{client_secret_value}}', redirect_uri: '{{redirect_uri_value}}' },
      extract_output: ['expires_in'], state: { min: 12, max: 20 },
    },
  } },
  ...overrides,
});
const actor = (specification = spec()) => ({ spec: () => specification, check: () => ({ status: 'SUCCEEDED' }),
  discover: () => ({ streams: [] }) });

function fixture(specification = spec()) {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const connector = actor(specification);
  const service = new ControlPlaneService(store, { dataDirectory: '/dev/shm',
    sourceConnectors: { fixture: connector }, destinationConnectors: { fixture: connector },
    connectorRegistryUrl: 'disabled' });
  const workspaceId = store.getDefaultWorkspace().workspaceId;
  return { store, service, workspaceId };
}

test('source and destination OAuth exchange credentials once and bind secrets to their workspace', async (t) => {
  const { store, service, workspaceId } = fixture();
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    const response = Response.json({ tokens: { refresh: 'refresh-secret' }, expires_in: 3600 });
    requests.push({ url, options, response });
    return response;
  });
  try {
    for (const role of ['source', 'destination']) {
      await service.setWorkspaceOAuthCredentials(workspaceId, { actorType: role, name: 'fixture',
        configuration: { client_id: 'client-id', client_secret: 'client-secret' } });
      const input = { workspaceId, [role + 'Type']: 'fixture', redirectUrl: 'https://app.example/done?from=sync',
        oAuthInputConfiguration: JSON.stringify({ account: 'tenant' }) };
      const initiate = role === 'source' ? service.initiateSourceOAuth.bind(service) : service.initiateDestinationOAuth.bind(service);
      const { redirect_url } = await initiate(input, 'https://server.example/oauth/callback');
      const consent = new URL(redirect_url);
      assert.equal(consent.searchParams.get('client_id'), 'client-id');
      assert.equal(consent.searchParams.get('redirect_uri'), 'https://server.example/oauth/callback');
      const state = consent.searchParams.get('state');
      assert.equal(state.length, 20);
      const callback = new URL(await service.completeOAuthCallback(new URLSearchParams({ code: 'code +/=', state })));
      assert.equal(callback.searchParams.get('from'), 'sync');
      const secretId = callback.searchParams.get('secret_id');
      assert.ok(secretId);
      assert.deepEqual(JSON.parse(store.getSecret(workspaceId, secretId)), {
        [role + 'Type']: 'fixture', configuration: { options: { account: 'tenant' },
          credentials: { client_id: 'client-id', client_secret: 'client-secret', refresh_token: 'refresh-secret' },
          expires_in: 3600 },
      });
      const create = role === 'source' ? service.createSource.bind(service) : service.createDestination.bind(service);
      const resource = await create({ name: role, workspaceId, [role + 'Type']: 'fixture', secretId });
      assert.equal(resource.configuration.credentials.client_secret, '**********');
      await assert.rejects(service.completeOAuthCallback(new URLSearchParams({ state, code: 'again' })), code(400));
      const request = requests.at(-1);
      assert.equal(request.response.body.locked, false);
      assert.equal(request.url, 'https://identity.example/token');
      assert.equal(request.options.redirect, 'error');
      assert.equal(request.options.headers['x-client'], 'client-id');
      assert.deepEqual(JSON.parse(request.options.body), { code: 'code +/=', client_id: 'client-id',
        client_secret: 'client-secret', redirect_uri: 'https://server.example/oauth/callback' });
    }
    assert.equal(requests.length, 2);
    const other = await service.createWorkspace({ name: 'Other' });
    const foreignSecret = store.createSecret(other.workspaceId, JSON.stringify({ sourceType: 'fixture', configuration: {} }));
    await assert.rejects(service.createSource({ name: 'Wrong', workspaceId, sourceType: 'fixture', secretId: foreignSecret }), code(400));
    const wrongType = store.createSecret(workspaceId, JSON.stringify({ sourceType: 'different', configuration: {} }));
    await assert.rejects(service.createSource({ name: 'Wrong', workspaceId, sourceType: 'fixture', secretId: wrongType }), code(400));
  } finally { store.close(); }
});

test('OAuth rejects invalid requests and handles provider failures without exposing secrets', async (t) => {
  const { store, service, workspaceId } = fixture();
  const input = { workspaceId, sourceType: 'fixture', redirectUrl: 'https://app.example/done',
    oAuthInputConfiguration: { account: 'tenant' } };
  t.mock.method(globalThis, 'fetch', async () => new Response('private provider details', { status: 401 }));
  try {
    await service.setWorkspaceOAuthCredentials(workspaceId, { actorType: 'source', name: 'fixture',
      configuration: { client_id: 'client', client_secret: 'secret' } });
    const initiate = () => service.initiateSourceOAuth(input, 'https://server.example/callback');
    for (const invalid of [
      { redirectUrl: 'http://app.example' }, { redirectUrl: 'https://user:password@app.example' },
      { oAuthInputConfiguration: '{' }, { oAuthInputConfiguration: {} },
      { oAuthInputConfiguration: { account: 3 } }, { oAuthInputConfiguration: { account: 'x', extra: true } },
    ]) await assert.rejects(service.initiateSourceOAuth({ ...input, ...invalid }, 'https://server.example/callback'), code(400));
    let state = new URL((await initiate()).redirect_url).searchParams.get('state');
    let result = new URL(await service.completeSourceOAuthCallback(new URLSearchParams({ state, error: '<unsafe>' })));
    assert.equal(result.searchParams.get('error'), 'oauth_failed');
    state = new URL((await initiate()).redirect_url).searchParams.get('state');
    result = new URL(await service.completeOAuthCallback(new URLSearchParams({ state, error: 'access_denied' })));
    assert.equal(result.searchParams.get('error'), 'access_denied');
    state = new URL((await initiate()).redirect_url).searchParams.get('state');
    result = new URL(await service.completeOAuthCallback(new URLSearchParams({ state, code: 'code' })));
    assert.equal(result.searchParams.get('error'), 'oauth_failed');
    state = new URL((await initiate()).redirect_url).searchParams.get('state');
    result = new URL(await service.completeOAuthCallback(new URLSearchParams({ state })));
    assert.equal(result.searchParams.get('error'), 'oauth_failed');
    store.createOAuthRequest(workspaceId, 'expired-state', { workspaceId }, new Date(0).toISOString());
    await assert.rejects(service.completeOAuthCallback(new URLSearchParams({ state: 'expired-state' })), code(400));
    await assert.rejects(service.completeOAuthCallback(new URLSearchParams({ state: 'unknown' })), code(400));
  } finally { store.close(); }
});

test('OAuth validates connector flow and template settings', async () => {
  for (const specification of [
    { protocol_version: '0.19.0', connectionSpecification: { type: 'object' } },
    spec({ advanced_auth: { auth_flow_type: 'api_key' } }),
    spec({ advanced_auth: { auth_flow_type: 'oauth2.0', oauth_config_specification: {
      oauth_connector_input_specification: { consent_url: 'http://identity.example', access_token_url: 'https://identity.example/token' },
    } } }),
  ]) {
    const { store, service, workspaceId } = fixture(specification);
    try {
      await assert.rejects(service.initiateSourceOAuth({ workspaceId, sourceType: 'fixture',
        redirectUrl: 'https://app.example/done' }, 'https://server.example/callback'), code(400));
    } finally { store.close(); }
  }
});

test('maps legacy and optional OAuth outputs and handles conflicting paths', async (t) => {
  let response;
  t.mock.method(globalThis, 'fetch', async () => Response.json(response));
  for (const [outputSpec, tokenResponse, expected] of [
    [{ type: 'object', required: ['refresh_token'] }, { refresh_token: 'refresh', expires_in: 60 },
      { refresh_token: 'refresh', expires_in: 60 }],
    [{ type: 'object', required: ['refresh_token'], properties: {
      refresh_token: { path_in_oauth_response: ['tokens', 'refresh'], path_in_connector_config: ['auth', 'refresh'] },
      optional: { path_in_oauth_response: ['missing'] },
    } }, { tokens: { refresh: 'refresh' } }, { auth: { refresh: 'refresh' } }],
    [{ type: 'object', required: ['refresh_token'] }, { expires_in: 60 }, undefined],
    [{ type: 'object', required: ['first', 'second'], properties: {
      first: { path_in_connector_config: ['auth'] }, second: { path_in_connector_config: ['auth', 'token'] },
    } }, { first: 'value', second: 'token' }, undefined],
    [{ type: 'object', required: ['refresh_token'], properties: {
      refresh_token: { path_in_connector_config: [] },
    } }, { refresh_token: 'refresh' }, undefined],
  ]) {
    const specification = spec();
    const oauth = specification.advanced_auth.oauth_config_specification;
    oauth.complete_oauth_output_specification = outputSpec;
    oauth.oauth_connector_input_specification.extract_output = ['expires_in', 'missing'];
    const { store, service, workspaceId } = fixture(specification);
    response = tokenResponse;
    try {
      await service.setWorkspaceOAuthCredentials(workspaceId, { actorType: 'source', name: 'fixture',
        configuration: { client_id: 'client', client_secret: 'secret' } });
      const start = await service.initiateSourceOAuth({ workspaceId, sourceType: 'fixture',
        redirectUrl: 'https://app.example/done', oAuthInputConfiguration: { account: 'tenant' } },
      'https://server.example/callback');
      const state = new URL(start.redirect_url).searchParams.get('state');
      const result = new URL(await service.completeOAuthCallback(new URLSearchParams({ state, code: 'code' })));
      if (expected === undefined) {
        assert.equal(result.searchParams.get('error'), 'oauth_failed');
      } else {
        const saved = JSON.parse(store.getSecret(workspaceId, result.searchParams.get('secret_id')));
        assert.deepEqual(saved.configuration, { options: { account: 'tenant' },
          credentials: { client_id: 'client', client_secret: 'secret' }, ...expected });
      }
    } finally { store.close(); }
  }
});
