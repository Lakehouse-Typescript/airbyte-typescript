import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { startControlPlane } from '../../dist/control-plane/start.js';

const store = () => new SqliteControlPlaneStore(':memory:', 'local-test-key-with-at-least-32-characters');
const options = { port: 0, apiAuthentication: false, allowPrivateWebhookTargets: false };

async function directoryFor(t) {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-startup-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

test('validates startup options before opening a repository', async () => {
  for (const [settings, error] of [
    [{ socketCount: 0 }, /socketCount/u], [{ socketCount: 1025 }, /socketCount/u],
    [{ jobConcurrency: 0 }, /jobConcurrency/u], [{ jobConcurrency: 1.5 }, /jobConcurrency/u],
    [{ databasePoolMax: 0 }, /databasePoolMax/u], [{ allowPrivateWebhookTargets: 'yes' }, /must be a boolean/u],
    [{ repository: {}, databasePath: ':memory:' }, /Provide repository/u],
    [{ databasePath: ':memory:', databaseUrl: 'postgresql://localhost/test' }, /Provide databasePath/u],
    [{ databaseUrl: 'postgresql://localhost/test', databasePoolMax: 1 }, /at least 2/u],
  ]) await assert.rejects(startControlPlane({ ...options, ...settings }), error);
  for (const publicUrl of ['invalid', 'http://example.test', 'https://example.test/?query=1', 'https://example.test/#fragment']) {
    await assert.rejects(startControlPlane({ ...options, publicUrl }), /absolute HTTPS URL/u);
  }
});

test('reads webhook settings and closes a running server once', async (t) => {
  const directory = await directoryFor(t);
  const previous = process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS;
  t.after(() => {
    if (previous === undefined) delete process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS;
    else process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS = previous;
  });
  process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS = 'invalid';
  await assert.rejects(startControlPlane({ port: 0, apiAuthentication: false, dataDirectory: directory }), /must be true or false/u);
  for (const value of [' TRUE ', 'false']) {
    process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS = value;
    const repository = store();
    const close = t.mock.method(repository, 'close');
    const handle = await startControlPlane({ port: 0, apiAuthentication: false, dataDirectory: directory,
      repository, publicUrl: 'https://example.test/prefix/', connectorRegistryUrl: '0' });
    try {
      const response = await fetch(handle.url + '/workspaces');
      assert.equal(response.status, 200);
      assert.ok(Array.isArray((await response.json()).data));
    } finally {
      const closing = handle.close();
      assert.equal(handle.close(), closing);
      await closing;
    }
    assert.equal(close.mock.callCount(), 1);
  }
});

test('closes the repository when job runner startup fails', async (t) => {
  const directory = await directoryFor(t);
  const repository = store();
  const close = t.mock.method(repository, 'close');
  await assert.rejects(startControlPlane({ ...options, dataDirectory: directory, repository, jobTimeoutMs: 0 }), /Job timeout/u);
  assert.equal(close.mock.callCount(), 1);
});

test('closes the repository when the requested port is already in use', async (t) => {
  const directory = await directoryFor(t);
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  t.after(() => new Promise((resolve) => listener.close(resolve)));
  const repository = store();
  const close = t.mock.method(repository, 'close');
  await assert.rejects(startControlPlane({ ...options, port: listener.address().port,
    dataDirectory: directory, repository, connectorRegistryUrl: '0' }), { code: 'EADDRINUSE' });
  assert.equal(close.mock.callCount(), 1);
});
