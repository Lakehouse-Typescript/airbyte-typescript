import assert from 'node:assert/strict';
import test from 'node:test';
import {
  apiAuthenticationFromEnvironment, createApiAccessToken, getApiAccessTokenSubject,
  isApiAccessTokenValid, isLoopbackHost, validateApiAuthenticationOptions,
} from '../../dist/control-plane/api-auth.js';

test('API credentials issue tokens with bounded lifetimes and validate their subjects', () => {
  const options = { clientId: 'client', clientSecret: 'secret', tokenSigningKey: 'signing key', accessTokenLifetimeSeconds: 60 };
  const now = 1_700_000_000_000;
  validateApiAuthenticationOptions(options);
  assert.equal(createApiAccessToken(options, 'client', 'secret', 'other', now), undefined);
  assert.equal(createApiAccessToken(options, 'other', 'secret', 'client_credentials', now), undefined);
  assert.equal(createApiAccessToken(options, 'client', 'other', 'client_credentials', now), undefined);
  const response = createApiAccessToken(options, 'client', 'secret', 'client_credentials', now);
  assert.equal(response.token_type, 'Bearer');
  assert.equal(response.expires_in, 60);
  assert.equal(getApiAccessTokenSubject(response.access_token), 'client');
  assert.equal(isApiAccessTokenValid(response.access_token, options, now), true);
  assert.equal(isApiAccessTokenValid(response.access_token, options, now + 59_000), true);
  assert.equal(isApiAccessTokenValid(response.access_token, options, now + 60_000), false);
  assert.equal(isApiAccessTokenValid(response.access_token, options, now - 1000), false);
  assert.equal(isApiAccessTokenValid(response.access_token, { ...options, clientId: 'other' }, now), false);
  assert.equal(isApiAccessTokenValid(response.access_token, { ...options, tokenSigningKey: 'other key' }, now), false);
  for (const malformed of ['', 'one.two', 'one.two.three.four', 'not-json.invalid.signature']) {
    assert.equal(getApiAccessTokenSubject(malformed), undefined);
    assert.equal(isApiAccessTokenValid(malformed, options, now), false);
  }
  const defaults = { clientId: 'client', clientSecret: 'secret' };
  const defaultToken = createApiAccessToken(defaults, 'client', 'secret', 'client_credentials', now);
  assert.equal(defaultToken.expires_in, 180);
  assert.equal(isApiAccessTokenValid(defaultToken.access_token, defaults, now), true);
});

test('API authentication configuration validates environment and local hosts', () => {
  const names = ['AIRBYTE_API_CLIENT_ID', 'AIRBYTE_API_CLIENT_SECRET', 'AIRBYTE_API_TOKEN_SIGNING_KEY'];
  const saved = names.map((name) => process.env[name]);
  try {
    for (const name of names) delete process.env[name];
    assert.equal(apiAuthenticationFromEnvironment(), undefined);
    process.env.AIRBYTE_API_CLIENT_ID = ' client ';
    assert.throws(apiAuthenticationFromEnvironment, /both be configured/);
    process.env.AIRBYTE_API_CLIENT_SECRET = 'secret';
    assert.deepEqual(apiAuthenticationFromEnvironment(), { clientId: 'client', clientSecret: 'secret' });
    process.env.AIRBYTE_API_TOKEN_SIGNING_KEY = '';
    assert.throws(apiAuthenticationFromEnvironment, /signing key/);
    process.env.AIRBYTE_API_TOKEN_SIGNING_KEY = 'key';
    assert.equal(apiAuthenticationFromEnvironment().tokenSigningKey, 'key');
    assert.throws(() => validateApiAuthenticationOptions({ clientId: ' ', clientSecret: 'x' }), /credentials/);
    for (const lifetime of [0, 59, 86_401, 60.5]) {
      assert.throws(() => validateApiAuthenticationOptions({ clientId: 'x', clientSecret: 'y',
        accessTokenLifetimeSeconds: lifetime }), /lifetime/);
    }
    for (const host of ['localhost', 'LOCALHOST', '127.0.0.1', '127.9.8.7', '::1', '::1%lo']) {
      assert.equal(isLoopbackHost(host), true, host);
    }
    for (const host of ['example.com', '192.168.1.1', '::2', '']) {
      assert.equal(isLoopbackHost(host), false, host);
    }
  } finally {
    names.forEach((name, index) => {
      if (saved[index] === undefined) delete process.env[name];
      else process.env[name] = saved[index];
    });
  }
});
