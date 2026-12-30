import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { startControlPlane } from '../../dist/control-plane/start.js';

test('resolves built-in connectors through the control plane', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-control-test-'));
  const previousKey = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  let server;
  try {
    server = await startControlPlane({
      port: 0, dataDirectory: directory, databasePath: ':memory:',
      apiAuthentication: false, connectorRegistryUrl: 'disabled',
    });
    const request = async (path, body) => {
      const response = await fetch(server.url + path, body === undefined ? {} : {
        method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
      });
      return { status: response.status, body: await response.json() };
    };
    const sourceSpec = await request('/source_specifications/sqlite');
    assert.equal(sourceSpec.status, 200);
    assert.ok(sourceSpec.body.connectionSpecification);
    const destinationSpec = await request('/destination_specifications/sqlite');
    assert.equal(destinationSpec.status, 200);
    assert.ok(destinationSpec.body.connectionSpecification);
    assert.equal((await request('/destination_specifications/github')).status, 404);
    const source = await request('/sources', {
      name: 'SQLite source', sourceType: 'sqlite', configuration: { path: join(directory, 'source.db') },
      connector: { kind: 'builtin', id: 'sqlite' },
    });
    assert.equal(source.status, 200);
    assert.deepEqual(source.body.connector, { kind: 'builtin', id: 'sqlite' });
    const destination = await request('/destinations', {
      name: 'SQLite destination', destinationType: 'sqlite', configuration: { path: join(directory, 'target.db') },
    });
    assert.equal(destination.status, 200);
    assert.deepEqual(destination.body.connector, { kind: 'builtin', id: 'sqlite' });
    const invalid = await request('/sources', {
      name: 'Invalid source', sourceType: 'pubsub', configuration: {},
    });
    assert.equal(invalid.status, 400);
  } finally {
    await server?.close();
    if (previousKey === undefined) delete process.env.AIRBYTE_SECRETS_KEY;
    else process.env.AIRBYTE_SECRETS_KEY = previousKey;
    await rm(directory, { recursive: true, force: true });
  }
});
