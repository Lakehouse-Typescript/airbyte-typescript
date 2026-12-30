import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { startControlPlane } from '../../dist/control-plane/start.js';

test('reads, patches and replaces source and destination configurations through HTTP', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-actor-routes-'));
  const previousKey = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  let server;
  t.after(async () => {
    await server?.close();
    if (previousKey === undefined) delete process.env.AIRBYTE_SECRETS_KEY;
    else process.env.AIRBYTE_SECRETS_KEY = previousKey;
    await rm(directory, { recursive: true, force: true });
  });
  server = await startControlPlane({ port: 0, dataDirectory: directory, databasePath: ':memory:',
    apiAuthentication: false, connectorRegistryUrl: '0' });
  async function request(method, path, body, status = 200) {
    const response = await fetch(server.url + path, { method, ...(body === undefined ? {} : {
      headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    }) });
    const text = await response.text();
    assert.equal(response.status, status, method + ' ' + path + ': ' + text);
    return text ? JSON.parse(text) : undefined;
  }
  const workspace = await request('POST', '/workspaces', { name: 'Workspace' });
  const first = join(directory, 'first.jsonl');
  const second = join(directory, 'second.jsonl');
  await writeFile(first, '{"id":1}\n');
  await writeFile(second, '{"id":2}\n');
  for (const role of ['source', 'destination']) {
    const path = '/' + role + 's';
    const actor = await request('POST', path, { name: role, workspaceId: workspace.workspaceId,
      [role + 'Type']: 'jsonl-file', connector: { kind: 'builtin', id: 'jsonl-file' },
      configuration: { path: first, ...(role === 'source' ? { stream_name: 'items' } : {}) } });
    const actorPath = path + '/' + actor[role + 'Id'];
    assert.equal((await request('GET', actorPath)).name, role);
    const patched = await request('PATCH', actorPath, { name: role + ' patched', configuration: { path: second } });
    assert.equal(patched.configuration.path, second);
    if (role === 'source') assert.equal(patched.configuration.stream_name, 'items');
    const replaced = await request('PUT', actorPath, { name: role + ' replaced',
      configuration: { path: first, ...(role === 'source' ? { stream_name: 'replaced' } : {}) } });
    assert.equal(replaced.name, role + ' replaced');
    assert.equal(replaced.configuration.path, first);
    assert.equal((await request('GET', path + '?limit=1&offset=0')).data[0].name, role + ' replaced');
    await request('DELETE', actorPath, undefined, 204);
    await request('GET', actorPath, undefined, 404);
  }
});

test('validates job list filters and handles an unknown route', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-job-filters-'));
  const previousKey = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  let server;
  t.after(async () => {
    await server?.close();
    if (previousKey === undefined) delete process.env.AIRBYTE_SECRETS_KEY;
    else process.env.AIRBYTE_SECRETS_KEY = previousKey;
    await rm(directory, { recursive: true, force: true });
  });
  server = await startControlPlane({ port: 0, dataDirectory: directory, databasePath: ':memory:',
    apiAuthentication: false, connectorRegistryUrl: '0' });
  for (const [query, status, detail] of [
    ['jobType=sync&status=succeeded&createdAtStart=1700000000000&orderBy=createdAt%7CASC', 200],
    ['jobType=unknown', 400, /jobType/u], ['status=unknown', 400, /status/u],
    ['createdAtStart=not-a-date', 400, /createdAtStart/u], ['orderBy=unknown', 400, /orderBy/u],
    ['offset=-1', 400, /offset/u],
  ]) {
    const response = await fetch(server.url + '/jobs?' + query);
    const body = await response.json();
    assert.equal(response.status, status, query);
    if (detail) assert.match(body.detail, detail);
  }
  const missing = await fetch(new URL('/missing', server.url));
  assert.equal(missing.status, 404);
});
