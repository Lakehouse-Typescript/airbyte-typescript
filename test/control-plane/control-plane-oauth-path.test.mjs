import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { createControlPlaneHttpServer } from '../../dist/control-plane/http-server.js';

for (const [basePath, publicUrl, expected] of [
  ['/custom/v2/', 'https://example.com/prefix/', 'https://example.com/prefix/custom/v2/oauth/callback'],
  [undefined, 'https://example.com', 'https://example.com/api/public/v1/oauth/callback'],
  ['/', 'https://example.com/prefix', 'https://example.com/prefix/oauth/callback'],
]) {
  test(`OAuth callbacks follow the API base path ${basePath ?? '(default)'}`, async () => {
    const service = {
      hasApplications: () => false,
      initiateSourceOAuth: (_body, redirectUrl) => ({ redirectUrl }),
      initiateDestinationOAuth: (_body, redirectUrl) => ({ redirectUrl }),
      completeOAuthCallback: (query) => `https://client.example/done?code=${query.get('code')}`,
    };
    const server = createControlPlaneHttpServer({ service, jobRunner: {}, authenticationDisabled: true,
      publicUrl, ...(basePath === undefined ? {} : { basePath }) });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const path = basePath === undefined ? '/api/public/v1' : basePath.replace(/\/+$/u, '');
    const origin = `http://127.0.0.1:${server.address().port}`;
    try {
      for (const role of ['sources', 'destinations']) {
        const response = await fetch(`${origin}${path}/${role}/initiateOAuth`, {
          method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
        });
        assert.equal(response.status, 200);
        assert.equal((await response.json()).redirectUrl, expected);
      }
      const callback = await fetch(`${origin}${path}/oauth/callback?code=abc`, { redirect: 'manual' });
      assert.equal(callback.status, 303);
      assert.equal(callback.headers.get('location'), 'https://client.example/done?code=abc');
    } finally {
      await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    }
  });
}
