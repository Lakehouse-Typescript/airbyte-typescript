import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { createControlPlaneHttpServer } from '../../dist/control-plane/http-server.js';
import { ControlPlaneError } from '../../dist/control-plane/service.js';

test('returns documented string status codes in problem responses', async (t) => {
  t.mock.method(process.stderr, 'write', () => true);
  const service = {
    async hasApplications() { return false; },
    async getWorkspace(id) {
      if (id === 'conflict') throw new ControlPlaneError(409, 'Workspace changed');
      throw new Error('Internal failure');
    },
  };
  const server = createControlPlaneHttpServer({ service, jobRunner: {}, authenticationDisabled: true });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}/api/public/v1`;
  try {
    for (const [path, expected, title] of [
      ['/unknown', 404, 'resource-not-found'],
      ['/workspaces/conflict', 409, 'conflict'],
      ['/workspaces/failure', 500, 'internal-server-error'],
    ]) {
      const response = await fetch(base + path);
      const body = await response.json();
      assert.equal(response.status, expected);
      assert.match(response.headers.get('content-type'), /^application\/problem\+json/u);
      assert.equal(body.status, String(expected));
      assert.equal(body.title, title);
      assert.equal(body.message, body.detail);
    }
    const malformed = await fetch(base + '/workspaces', { method: 'POST', body: '{' });
    assert.equal(malformed.status, 400);
    assert.equal((await malformed.json()).status, '400');
  } finally {
    server.close();
    await once(server, 'close');
  }
});

test('returns a string status with the bearer challenge', async () => {
  const service = { async hasApplications() { return false; } };
  const server = createControlPlaneHttpServer({ service, jobRunner: {} });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const response = await fetch(`http://127.0.0.1:${server.address().port}/api/public/v1/workspaces`);
    assert.equal(response.status, 401);
    assert.equal(response.headers.get('www-authenticate'), 'Bearer');
    assert.equal((await response.json()).status, '401');
  } finally {
    server.close();
    await once(server, 'close');
  }
});
