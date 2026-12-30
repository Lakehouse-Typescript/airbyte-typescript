import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { startControlPlane } from '../../dist/control-plane/start.js';

test('HTTP application bootstrap, token formats and revocation follow the application lifecycle', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-auth-http-'));
  const names = ['AIRBYTE_SECRETS_KEY', 'AIRBYTE_API_CLIENT_ID', 'AIRBYTE_API_CLIENT_SECRET',
    'AIRBYTE_API_TOKEN_SIGNING_KEY'];
  const saved = names.map((name) => process.env[name]);
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  for (const name of names.slice(1)) delete process.env[name];
  let server;
  t.after(async () => {
    await server?.close();
    for (const [index, name] of names.entries()) {
      if (saved[index] === undefined) delete process.env[name];
      else process.env[name] = saved[index];
    }
    await rm(directory, { recursive: true, force: true });
  });
  server = await startControlPlane({ port: 0, dataDirectory: directory, databasePath: ':memory:',
    connectorRegistryUrl: '0' });

  async function request(method, path, { body, token, form = false, status = 200 } = {}) {
    const headers = {};
    if (token) headers.authorization = 'Bearer ' + token;
    if (body !== undefined) headers['content-type'] = form
      ? 'application/x-www-form-urlencoded' : 'application/json';
    const response = await fetch(server.url + path, {
      method, headers, ...(body === undefined ? {} : { body: form ? new URLSearchParams(body) : JSON.stringify(body) }),
    });
    const result = await response.json();
    assert.equal(response.status, status, method + ' ' + path + ': ' + JSON.stringify(result));
    assert.equal(response.headers.get('cache-control'), 'no-store');
    if (status === 401) assert.equal(response.headers.get('www-authenticate'), 'Bearer');
    return result;
  }

  assert.deepEqual(await request('GET', '/applications'), { data: [] });
  await request('GET', '/workspaces', { status: 401 });
  await request('POST', '/applications/token', { body: [], status: 400 });
  await request('POST', '/applications/token', { body: {}, status: 400 });
  const application = await request('POST', '/applications', { body: { name: 'Local integration' } });
  const credentials = { client_id: application.clientId, client_secret: application.clientSecret };
  await request('POST', '/applications/token', { body: { ...credentials, grant_type: 'unsupported' }, status: 400 });
  const jsonToken = await request('POST', '/applications/token', {
    body: { ...credentials, 'grant-type': 'client_credentials' },
  });
  assert.equal(jsonToken.token_type, 'Bearer');
  const formToken = await request('POST', '/applications/token', {
    body: { ...credentials, grant_type: 'client_credentials' }, form: true,
  });
  assert.equal((await request('GET', '/applications/' + application.id, {
    token: formToken.access_token,
  })).id, application.id);
  await request('POST', '/applications', { token: jsonToken.access_token, body: { name: 'Second' }, status: 409 });
  assert.equal((await request('GET', '/workspaces', { token: jsonToken.access_token })).data.length, 1);
  await request('DELETE', '/applications/' + application.id, { token: jsonToken.access_token });
  await request('GET', '/workspaces', { token: jsonToken.access_token, status: 401 });
  assert.deepEqual(await request('GET', '/applications'), { data: [] });
});
