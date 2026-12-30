import assert from 'node:assert/strict';
import { constants, createHmac, generateKeyPairSync, verify } from 'node:crypto';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(authenticator, fetcher, requester = {}, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items/{{ stream_slice.group }}',
          authenticator, ...requester },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        partition_router: { type: 'ListPartitionRouter', cursor_field: 'group', values: ['a', 'b'] },
      } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }), ...options });
}
async function read(reader, config = {}) {
  const catalog = await reader.discover(config);
  const records = [];
  for await (const message of await reader.read(config, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) if (message.type === 'RECORD') records.push(message.record.data);
  return records;
}

test('selects credentials and injects API keys into headers or query parameters', async () => {
  for (const [mode, expected] of [['bearer', 'Bearer token'], ['basic', 'Basic dXNlcjpwYXNz'],
    ['header', 'token'], ['query', 'token'], ['none', null]]) {
    const auth = { type: 'SelectiveAuthenticator', authenticator_selection_path: ['mode'], authenticators: {
      bearer: { type: 'BearerAuthenticator', api_token: '{{ config.token }}' },
      basic: { type: 'BasicHttpAuthenticator', username: '{{ config.user }}', password: '{{ config.pass }}' },
      header: { type: 'ApiKeyAuthenticator', header: 'X-Api-Key', api_token: '{{ config.token }}' },
      query: { type: 'ApiKeyAuthenticator', api_token: '{{ config.token }}',
        inject_into: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'api_key' } },
      none: { type: 'NoAuth' },
    } };
    const reader = source(auth, async (url, init) => {
      const headers = new Headers(init.headers);
      const actual = mode === 'query' ? new URL(url).searchParams.get('api_key')
        : mode === 'header' ? headers.get('x-api-key') : headers.get('authorization');
      assert.equal(actual, expected, mode);
      return Response.json({ rows: [{ id: 1 }] });
    });
    assert.equal((await read(reader, { mode, token: 'token', user: 'user', pass: 'pass' })).length, 2);
  }
});

test('session tokens are reused and can be injected into each request location', async () => {
  for (const option of [
    { inject_into: 'header', field_name: 'X-Session' },
    { inject_into: 'request_parameter', field_name: 'session' },
    { inject_into: 'body_data', field_name: 'session' },
    { inject_into: 'body_json', field_path: ['auth', 'session'] },
  ]) {
    let logins = 0;
    const reader = source({ type: 'SessionTokenAuthenticator', expiration_duration: 'PT1H',
      login_requester: { type: 'HttpRequester', url: 'https://example.com/login', http_method: 'POST',
        request_body_json: { user: '{{ config.user }}' }, authenticator: { type: 'BasicHttpAuthenticator',
          username: '{{ config.user }}', password: '{{ config.pass }}' } },
      session_token_path: ['session', 'token'], decoder: { type: 'JsonDecoder' },
      request_authentication: { type: 'ApiKey', api_token: 'Token {{ session_token }}',
        inject_into: { type: 'RequestOption', ...option } },
    }, async (url, init) => {
      const parsed = new URL(url);
      if (parsed.pathname === '/login') {
        logins++;
        assert.equal(new Headers(init.headers).get('authorization'), 'Basic dXNlcjpwYXNz');
        assert.deepEqual(JSON.parse(init.body), { user: 'user' });
        return Response.json({ session: { token: 'abc' } });
      }
      const value = option.inject_into === 'header' ? new Headers(init.headers).get('x-session')
        : option.inject_into === 'request_parameter' ? parsed.searchParams.get('session')
        : option.inject_into === 'body_data' ? (assert.ok(init.body instanceof URLSearchParams), init.body.get('session'))
        : JSON.parse(init.body).auth.session;
      assert.equal(value, 'Token abc');
      return Response.json({ rows: [{ path: parsed.pathname }] });
    }, { http_method: 'POST', ...(option.inject_into === 'body_json' ? { request_body_json: { query: 'items' } } : {}) });
    assert.equal((await read(reader, { user: 'user', pass: 'pass' })).length, 2);
    assert.equal(logins, 1, option.inject_into);
  }
});

test('legacy sessions validate a configured token and fall back to login once', async () => {
  for (const valid of [true, false]) {
    const calls = [];
    const reader = source({ type: 'LegacySessionTokenAuthenticator', header: 'X-Session',
      session_token: '{{ config.session }}', validate_session_url: 'validate',
      username: '{{ config.user }}', password: '{{ config.pass }}', login_url: 'login',
      session_token_response_key: 'token',
    }, async (url, init) => {
      const path = new URL(url).pathname;
      calls.push(path);
      if (path === '/validate') {
        assert.equal(new Headers(init.headers).get('x-session'), 'configured');
        return new Response('', { status: valid ? 200 : 401 });
      }
      if (path === '/login') {
        assert.deepEqual(JSON.parse(init.body), { username: 'user', password: 'pass' });
        return Response.json({ token: 'generated' });
      }
      assert.equal(new Headers(init.headers).get('x-session'), valid ? 'configured' : 'generated');
      return Response.json({ rows: [] });
    }, { url_base: 'https://example.com/', url: undefined, path: 'items/{{ stream_slice.group }}' });
    await read(reader, { session: 'configured', user: 'user', pass: 'pass' });
    assert.equal(calls.filter((path) => path === '/validate').length, 2);
    assert.equal(calls.filter((path) => path === '/login').length, valid ? 0 : 1);
    assert.deepEqual(calls.filter((path) => path.startsWith('/items/')).sort(), ['/items/a', '/items/b']);
  }
});

test('signs JWT requests using supported symmetric and asymmetric algorithms', async () => {
  const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const ec256 = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
  const ec384 = generateKeyPairSync('ec', { namedCurve: 'secp384r1' });
  const ec512 = generateKeyPairSync('ec', { namedCurve: 'secp521r1' });
  const ecK = generateKeyPairSync('ec', { namedCurve: 'secp256k1' });
  const ed = generateKeyPairSync('ed25519');
  for (const [algorithm, pair, hash] of [
    ['HS256', null, 'sha256'], ['HS384', null, 'sha384'], ['HS512', null, 'sha512'],
    ['RS256', rsa, 'sha256'], ['RS384', rsa, 'sha384'], ['RS512', rsa, 'sha512'],
    ['PS256', rsa, 'sha256'], ['PS384', rsa, 'sha384'], ['PS512', rsa, 'sha512'],
    ['ES256', ec256, 'sha256'], ['ES384', ec384, 'sha384'], ['ES512', ec512, 'sha512'],
    ['ES256K', ecK, 'sha256'], ['EdDSA', ed, null],
  ]) {
    const key = pair ? pair.privateKey.export({ type: 'pkcs8', format: 'pem' }) : 'shared-secret';
    let requests = 0;
    const reader = source({ type: 'JwtAuthenticator', algorithm, secret_key: '{{ config.key }}',
      header_prefix: 'JWT', jwt_headers: { kid: 'key-id' },
      jwt_payload: { iss: 'issuer', aud: 'audience', sub: '{{ config.subject }}' },
      additional_jwt_headers: { custom: 'value' }, additional_jwt_payload: { role: 'reader' },
      token_duration: 120, iat_backdate_seconds: 5,
      request_option: { type: 'RequestOption', inject_into: 'header', field_name: 'X-Jwt' },
    }, async (_url, init) => {
      requests++;
      const value = new Headers(init.headers).get('x-jwt');
      assert.ok(value.startsWith('JWT '));
      const [head, body, signature] = value.slice(4).split('.');
      const header = JSON.parse(Buffer.from(head, 'base64url'));
      const payload = JSON.parse(Buffer.from(body, 'base64url'));
      assert.deepEqual(header, { custom: 'value', kid: 'key-id', typ: 'JWT', alg: algorithm });
      assert.equal(payload.sub, 'subject');
      assert.equal(payload.role, 'reader');
      assert.equal(payload.exp - payload.iat, 125);
      assert.equal(payload.nbf, payload.iat);
      const input = Buffer.from(head + '.' + body);
      const bytes = Buffer.from(signature, 'base64url');
      if (!pair) assert.deepEqual(bytes, createHmac(hash, key).update(input).digest());
      else {
        const verifyKey = algorithm.startsWith('ES') ? { key: pair.publicKey, dsaEncoding: 'ieee-p1363' }
          : algorithm.startsWith('PS') ? { key: pair.publicKey, padding: constants.RSA_PKCS1_PSS_PADDING,
            saltLength: Number(algorithm.slice(2)) / 8 } : pair.publicKey;
        assert.ok(verify(hash, input, verifyKey, bytes), algorithm);
      }
      return Response.json({ rows: [] });
    });
    await read(reader, { key, subject: 'subject' });
    assert.equal(requests, 2, algorithm);
  }
});

test('custom authenticators receive rendered parameters and can set request headers', async () => {
  class Custom {
    constructor({ parameters, configuration }) { this.parameters = parameters; this.configuration = configuration; }
    apply(headers) { headers.set('x-custom', this.parameters.prefix + this.configuration.token); }
  }
  const reader = source({ type: 'CustomAuthenticator', class_name: 'example.Custom',
    $parameters: { prefix: '{{ config.prefix }}' } }, async (_url, init) => {
    assert.equal(new Headers(init.headers).get('x-custom'), 'key:abc');
    return Response.json({ rows: [] });
  }, {}, { customAuthenticatorClasses: new Map([['example.Custom', Custom]]) });
  await read(reader, { prefix: 'key:', token: 'abc' });
});

test('rotates quota-limited tokens and isolates credentials between reads', async () => {
  const requests = [];
  const reader = source({ type: 'RateLimitedMultipleTokenAuthenticator', tokens: '{{ config.tokens }}',
    budget_reserve_fraction: 0, budget_min_reserve: 0,
    quota_status_source: { type: 'QuotaStatusSource', url: 'https://example.com/quota' },
    quotas: [{ type: 'TokenQuota', name: 'default', remaining_path: ['remaining'],
      reset_path: ['reset'], limit_path: ['limit'] }],
  }, async (url, init) => {
    const path = new URL(url).pathname;
    const authorization = new Headers(init.headers).get('authorization');
    requests.push({ path, authorization });
    if (path === '/quota') return Response.json({ remaining: 1, limit: 1, reset: Date.now() + 3_600_000 });
    return Response.json({ rows: [{ authorization }] });
  });
  const first = await read(reader, { tokens: ['a', 'b'] });
  assert.deepEqual(first.map((r) => r.authorization).sort(), ['Bearer a', 'Bearer b']);
  assert.deepEqual(requests.filter((r) => r.path === '/quota').map((r) => r.authorization).sort(), ['Bearer a', 'Bearer b']);
  const second = await read(reader, { tokens: ['c', 'd'] });
  assert.deepEqual(second.map((r) => r.authorization).sort(), ['Bearer c', 'Bearer d']);
});

test('rotates a quota-exhausted token on a retry', async () => {
  const requests = [];
  const reader = source({ type: 'RateLimitedMultipleTokenAuthenticator', tokens: ['a', 'b'],
    budget_reserve_fraction: 0, budget_min_reserve: 0,
    quota_status_source: { type: 'QuotaStatusSource', url: 'https://example.com/quota' },
    quotas: [{ type: 'TokenQuota', name: 'default', remaining_path: ['remaining'], reset_path: ['reset'],
      limit_path: ['limit'], remaining_header: 'x-remaining', exhaustion_status_codes: [429] }],
  }, async (url, init) => {
    const path = new URL(url).pathname;
    const authorization = new Headers(init.headers).get('authorization');
    requests.push({ path, authorization });
    if (path === '/quota') return Response.json({ remaining: 5, limit: 5, reset: Date.now() + 3_600_000 });
    if (authorization === 'Bearer a') return Response.json({}, { status: 429, headers: { 'x-remaining': '0' } });
    return Response.json({ rows: [{ authorization }] });
  }, { error_handler: { type: 'DefaultErrorHandler', max_retries: 2,
    backoff_strategies: [{ type: 'ConstantBackoffStrategy', backoff_time_in_seconds: 0 }] } });
  assert.deepEqual((await read(reader)).map((row) => row.authorization), ['Bearer b', 'Bearer b']);
  assert.equal(requests.filter((request) => request.path === '/quota').length, 2);
  assert.ok(requests.some((request) => request.path.startsWith('/items/') && request.authorization === 'Bearer a'));
});

test('refreshes a rejected OAuth token once across concurrent requests', async () => {
  const requests = [];
  const updates = [];
  const reader = source({ type: 'OAuthAuthenticator', token_refresh_endpoint: 'https://example.com/token',
    client_id: '{{ config.credentials.client_id }}', client_secret: '{{ config.credentials.client_secret }}',
    refresh_token: '{{ config.credentials.refresh_token }}', access_token_value: '{{ config.credentials.access_token }}',
    refresh_token_updater: { access_token_config_path: ['credentials', 'access_token'],
      refresh_token_config_path: ['credentials', 'refresh_token'] },
  }, async (url, init) => {
    const path = new URL(url).pathname;
    const authorization = new Headers(init.headers).get('authorization');
    requests.push({ path, authorization });
    if (path === '/token') return Response.json({ access_token: 'new', refresh_token: 'rotated', expires_in: 3600 });
    if (authorization === 'Bearer old') return Response.json({}, { status: 401 });
    return Response.json({ rows: [{ authorization }] });
  }, { error_handler: { type: 'DefaultErrorHandler', max_retries: 2,
    response_filters: [{ type: 'HttpResponseFilter', http_codes: [401], action: 'REFRESH_TOKEN_THEN_RETRY' }],
    backoff_strategies: [{ type: 'ConstantBackoffStrategy', backoff_time_in_seconds: 0 }] } },
  { onOAuthTokenUpdated: (update) => updates.push(update) });
  const records = await read(reader, { credentials: { client_id: 'id', client_secret: 'secret',
    refresh_token: 'refresh', access_token: 'old' } });
  assert.deepEqual(records.map((record) => record.authorization), ['Bearer new', 'Bearer new']);
  assert.equal(requests.filter((request) => request.path === '/token').length, 1);
  assert.equal(updates.length, 1);
  assert.equal(updates[0].refreshToken, 'rotated');
});

test('selects nested credentials for session login requests', async () => {
  for (const [enabled, expected] of [[true, 'Bearer login-token'], [false, null], [null, 'Basic dXNlcjpwYXNz']]) {
    let logins = 0;
    const reader = source({ type: 'SessionTokenAuthenticator',
      login_requester: { type: 'HttpRequester', url: 'https://example.com/login', http_method: 'POST',
        authenticator: { type: 'SelectiveAuthenticator', authenticator_selection_path: ['enabled'], authenticators: {
          True: { type: 'SelectiveAuthenticator', authenticator_selection_path: ['method'], authenticators: {
            bearer: { type: 'BearerAuthenticator', api_token: '{{ config.login_token }}' },
          } },
          False: { type: 'NoAuth' },
          None: { type: 'BasicHttpAuthenticator', username: '{{ config.user }}', password: '{{ config.pass }}' },
        } } },
      session_token_path: ['token'], request_authentication: { type: 'Bearer' },
    }, async (url, init) => {
      const path = new URL(url).pathname;
      const authorization = new Headers(init.headers).get('authorization');
      if (path === '/login') {
        logins++;
        assert.equal(authorization, expected);
        return Response.json({ token: 'session' });
      }
      assert.equal(authorization, 'Bearer session');
      return Response.json({ rows: [{ id: 1 }] });
    });
    assert.equal((await read(reader, { enabled, method: 'bearer', login_token: 'login-token', user: 'user', pass: 'pass' })).length, 2);
    assert.equal(logins, 2);
  }
});

test('reports session login selection and token response errors', async () => {
  const makeReader = (loginAuthenticator, response) => source({ type: 'SessionTokenAuthenticator',
    login_requester: { type: 'HttpRequester', url: 'https://example.com/login', authenticator: loginAuthenticator },
    session_token_path: ['token'], request_authentication: { type: 'Bearer' },
  }, async () => Response.json(response));
  const selection = { type: 'SelectiveAuthenticator', authenticator_selection_path: ['mode'],
    authenticators: { known: { type: 'NoAuth' } } };
  await assert.rejects(read(makeReader(selection, {}), {}), /authenticator_selection_path.*not found/u);
  await assert.rejects(read(makeReader(selection, {}), { mode: 'unknown' }), /authenticator.*not found/u);
  await assert.rejects(read(makeReader(selection, {}), { mode: 'known' }), /session_token_path.*did not resolve/u);
  await assert.rejects(read(makeReader({ type: 'ApiKeyAuthenticator', header: 'X-Key',
    inject_into: { type: 'RequestOption', inject_into: 'header', field_name: 'X-Key' } }, {})), /both header and inject_into/u);
});

test('validates JWT signing inputs and supports encrypted private keys', async () => {
  const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const ec = generateKeyPairSync('ec', { namedCurve: 'secp384r1' });
  const privateKey = rsa.privateKey.export({ type: 'pkcs8', format: 'pem' });
  const encrypted = rsa.privateKey.export({ type: 'pkcs8', format: 'pem', cipher: 'aes-256-cbc', passphrase: 'passphrase' });
  const ecKey = ec.privateKey.export({ type: 'pkcs8', format: 'pem' });
  const jwt = { type: 'JwtAuthenticator', algorithm: '{{ config.algorithm }}', secret_key: '{{ config.key }}' };
  for (const [options, config, expected] of [
    [{}, { algorithm: 'unsupported', key: 'secret' }, /Unsupported JwtAuthenticator algorithm/u],
    [{ passphrase: 'unexpected' }, { algorithm: 'HS256', key: 'secret' }, /key used to sign.*HS256/u],
    [{}, { algorithm: 'RS256', key: 'invalid key' }, /key used to sign.*RS256/u],
    [{}, { algorithm: 'ES256', key: ecKey }, /key used to sign.*ES256/u],
    [{}, { algorithm: 'EdDSA', key: privateKey }, /key used to sign.*EdDSA/u],
    [{ passphrase: 'wrong' }, { algorithm: 'RS256', key: encrypted }, /key used to sign.*RS256/u],
    [{ additional_jwt_headers: { alg: 'HS256' } }, { algorithm: 'HS256', key: 'secret' }, /reserved header alg/u],
    [{ additional_jwt_payload: { exp: 1 } }, { algorithm: 'HS256', key: 'secret' }, /reserved claim exp/u],
    [{ token_duration: 'invalid' }, { algorithm: 'HS256', key: 'secret' }, /token_duration.*integer/u],
    [{ iat_backdate_seconds: -1 }, { algorithm: 'HS256', key: 'secret' }, /non-negative/u],
    [{ base64_encode_secret_key: 'maybe' }, { algorithm: 'HS256', key: 'secret' }, /boolean/u],
  ]) {
    const reader = source({ ...jwt, ...options }, async () => assert.fail('Invalid JWT must not be sent'));
    await assert.rejects(read(reader, config), expected);
  }
  const signed = source({ ...jwt, passphrase: 'passphrase', header_prefix: '' }, async (_url, init) => {
    const token = new Headers(init.headers).get('authorization');
    const [head, body, signature] = token.split('.');
    assert.ok(verify('sha256', Buffer.from(head + '.' + body), rsa.publicKey, Buffer.from(signature, 'base64url')));
    return Response.json({ rows: [] });
  });
  await read(signed, { algorithm: 'RS256', key: encrypted });
  const encoded = source({ ...jwt, base64_encode_secret_key: true }, async (_url, init) => {
    const [head, body, signature] = new Headers(init.headers).get('authorization').split('.');
    const expected = createHmac('sha256', Buffer.from('secret').toString('base64')).update(head + '.' + body).digest();
    assert.deepEqual(Buffer.from(signature, 'base64url'), expected);
    return Response.json({ rows: [] });
  });
  await read(encoded, { algorithm: 'HS256', key: 'secret' });
});
