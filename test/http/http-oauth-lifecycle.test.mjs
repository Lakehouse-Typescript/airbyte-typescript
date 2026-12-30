import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, OAuth2Authenticator } from '../../dist/connectors/http.js';

const settings = { id: 'client', secret: 'secret', refresh: 'initial' };
const options = { tokenUrl: 'https://example.test/token', clientIdField: 'id', clientSecretField: 'secret',
  refreshTokenField: 'refresh' };
async function authorization(auth, config = settings) {
  const headers = new Headers();
  await auth.apply(headers, config);
  return headers.get('authorization');
}

test('shares token refreshes and ignores rejections for an older token', async () => {
  const requests = [];
  const updates = [];
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    requests.push({ url: String(url), form: new URLSearchParams(init.body), headers: new Headers(init.headers), redirect: init.redirect });
    if (requests.length === 1) await gate;
    return Response.json({ access_token: 'access-' + requests.length, refresh_token: 'refresh-' + requests.length, expires_in: '3600' });
  } });
  const auth = new OAuth2Authenticator({ ...options, client, scopes: ['read', 'write'],
    refreshRequestBody: (config) => ({ audience: config.id, enabled: true }),
    refreshRequestHeaders: () => ({ 'x-client': 'airbyte' }), onTokenRefreshed: (update) => updates.push(update) });
  const pending = [authorization(auth), authorization(auth), authorization(auth)];
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests.length, 1);
  release();
  assert.deepEqual(await Promise.all(pending), ['Bearer access-1', 'Bearer access-1', 'Bearer access-1']);
  assert.deepEqual(Object.fromEntries(requests[0].form), { audience: 'client', enabled: 'true', grant_type: 'refresh_token',
    client_id: 'client', client_secret: 'secret', refresh_token: 'initial', scope: 'read write' });
  assert.equal(requests[0].headers.get('x-client'), 'airbyte');
  assert.equal(requests[0].redirect, 'error');
  await Promise.all([auth.refreshAfterRejection(settings, { authorization: 'Bearer access-1' }),
    auth.refreshAfterRejection(settings, { authorization: 'Bearer access-1' })]);
  assert.equal(requests.length, 2);
  assert.equal(requests[1].form.get('refresh_token'), 'refresh-1');
  await auth.refreshAfterRejection(settings, { authorization: 'Bearer access-1' });
  assert.equal(requests.length, 2);
  assert.equal(await authorization(auth), 'Bearer access-2');
  assert.deepEqual(updates.map(({ accessToken, refreshToken }) => [accessToken, refreshToken]),
    [['access-1', 'refresh-1'], ['access-2', 'refresh-2']]);
  assert.ok(updates.every(({ expiresAt }) => Number.isFinite(expiresAt)));
});

test('supports basic authentication, query grants and existing tokens', async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    requests.push({ url: new URL(url), init });
    return Response.json({ token: 'new' });
  } });
  const auth = new OAuth2Authenticator({ ...options, client, tokenUrl: () => new URL('https://example.test/token?fixed=yes'),
    grantType: 'client_credentials', clientAuthentication: 'basic_auth_header', sendRefreshRequestAsQueryParams: true,
    accessTokenName: 'token', accessTokenField: 'access', tokenExpiryDateField: 'expires', accessTokenPrefix: '', refreshSkewMs: 0 });
  const config = { ...settings, access: 'saved', expires: new Date(Date.now() + 3600000).toISOString() };
  assert.equal(await authorization(auth, config), 'saved');
  assert.equal(requests.length, 0);
  await auth.refreshAfterRejection(config, { authorization: 'saved' });
  assert.equal(await authorization(auth, config), 'new');
  assert.equal(requests[0].url.searchParams.get('fixed'), 'yes');
  assert.equal(requests[0].url.searchParams.get('grant_type'), 'client_credentials');
  assert.equal(requests[0].url.searchParams.has('client_secret'), false);
  assert.equal(requests[0].init.body, undefined);
  assert.equal(new Headers(requests[0].init.headers).get('authorization'), 'Basic ' + Buffer.from('client:secret').toString('base64'));
});

test('validates OAuth options, token URLs and token responses', async () => {
  for (const change of [
    { clientIdField: '' }, { clientSecretField: '' }, { accessTokenField: '' }, { tokenExpiryDateField: '' },
    { refreshTokenField: '' }, { grantType: 'unknown' }, { clientAuthentication: 'unknown' },
    { clientAuthentication: 'basic_auth_header', clientSecretField: undefined }, { refreshTokenField: undefined },
    { scopes: [''] }, { refreshSkewMs: -1 },
  ]) assert.throws(() => new OAuth2Authenticator({ ...options, ...change }));
  for (const [body, expected] of [
    [[], /JSON object/u], [{}, /include access_token/u], [{ access_token: '' }, /include access_token/u],
    [{ access_token: 'a', refresh_token: 2 }, /refresh_token.*non-empty/u],
    [{ access_token: 'a', expires_in: -1 }, /expires_in.*non-negative/u],
    [{ access_token: 'a', expires_in: 'bad' }, /expires_in.*non-negative/u],
  ]) {
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json(body) });
    await assert.rejects(authorization(new OAuth2Authenticator({ ...options, client })), expected);
  }
  for (const [tokenUrl, expected] of [['invalid', /absolute URL/u], ['file:///token', /HTTP or HTTPS/u]]) {
    await assert.rejects(authorization(new OAuth2Authenticator({ ...options, tokenUrl })), expected);
  }
  const saved = new OAuth2Authenticator({ ...options, accessTokenField: 'access', tokenExpiryDateField: 'expires' });
  await assert.rejects(authorization(saved, { ...settings, access: 'old', expires: 'invalid' }), /valid date/u);
});
