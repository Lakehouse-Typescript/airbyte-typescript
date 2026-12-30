import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { createS3ClientOptions, parseS3Configuration, S3FileStreamReader } from '../../dist/connectors/s3-file.js';

const anonymous = { bucket: 'my-bucket', authentication: { type: 'anonymous' } };
const file = { uri: 's3://my-bucket/data%20file', sizeBytes: 4, version: '"v1"' };
async function list(reader, config = anonymous) {
  const files = [];
  for await (const item of reader.listFiles(config, { globs: ['*'] })) files.push(item);
  return files;
}

test('S3 validates credentials, endpoints and path options before creating clients', () => {
  for (const [settings, expected] of [
    [{ bucket: '127.0.0.1' }, /bucket/u], [{ bucket: 'two..dots' }, /bucket/u],
    [{ region: ' ' }, /region/u], [{ profile: ' ' }, /profile/u], [{ user_agent: 'value\nother' }, /user_agent/u],
    [{ endpoint: 'bad' }, /endpoint/u], [{ endpoint: 'http://localhost:9000' }, /HTTPS/u],
    [{ endpoint: 'https://user:pass@example.com' }, /credentials/u], [{ endpoint: 'https://example.com/?query=1' }, /query/u],
    [{ force_path_style: 'yes' }, /force_path_style/u], [{ authentication: [] }, /authentication/u],
    [{ authentication: { type: 'other' } }, /authentication.type/u],
    [{ authentication: { type: 'access_key', access_key_id: 'id', secret_access_key: 'secret', session_token: ' ' } }, /session_token/u],
    [{ authentication: { type: 'anonymous', access_key_id: 'id' } }, /credentials/u],
    [{ authentication: { type: 'assume_role' } }, /role_arn/u],
    [{ authentication: { type: 'default', external_id: 'id' } }, /role_arn and external_id/u],
    [{ authentication: { type: 'assume_role', role_arn: 'arn:role', external_id: ' ' } }, /external_id/u],
    [{ ...anonymous, profile: 'profile' }, /profile/u],
  ]) assert.throws(() => parseS3Configuration({ bucket: 'my-bucket', ...settings }), expected);

  const settings = parseS3Configuration({ bucket: 'my.bucket', region: 'eu-west-1', endpoint: 'http://localhost:9000',
    allow_insecure_http: true, user_agent: 'fixture', authentication: { type: 'access_key', access_key_id: 'id',
      secret_access_key: 'secret', session_token: 'token' } });
  assert.deepEqual(createS3ClientOptions(settings), { region: 'eu-west-1', forcePathStyle: true,
    endpoint: 'http://localhost:9000', customUserAgent: 'fixture',
    credentials: { accessKeyId: 'id', secretAccessKey: 'secret', sessionToken: 'token' } });
});

test('S3 handles range failures, changed versions and invalid object URIs', async () => {
  let response;
  const reader = new S3FileStreamReader({ fetcher: async (url, init) => {
    assert.match(url, /data%20file/u);
    assert.equal(init.headers.get('if-match'), '"v1"');
    return response();
  } });
  response = () => new Response('ab', { status: 206, headers: { 'content-range': 'bytes 0-1/*', etag: '"v1"' } });
  assert.equal(Buffer.from(await reader.readFileRange(anonymous, file, 0, 2)).toString(), 'ab');
  response = () => new Response('ab', { status: 206, headers: { 'content-range': 'invalid' } });
  await assert.rejects(reader.readFileRange(anonymous, file, 0, 2), /invalid Content-Range/u);
  response = () => new Response('ab', { status: 206, headers: { 'content-range': 'bytes 0-1/8' } });
  await assert.rejects(reader.readFileRange(anonymous, file, 0, 2), /unexpected Content-Range/u);
  response = () => new Response('ab', { status: 206, headers: { etag: '"v2"' } });
  await assert.rejects(reader.readFileRange(anonymous, file, 0, 2), /changed during/u);
  response = () => new Response(null, { status: 503 });
  await assert.rejects(reader.readFileRange(anonymous, file, 0, 2), (error) => error.failureType === 'transient_error');
  response = () => new Response(null, { status: 403 });
  await assert.rejects(reader.openFile(anonymous, file), /HTTP 403/u);
  assert.equal(await reader.readFileRange(anonymous, { ...file, sizeBytes: undefined }, 0, 2), undefined);
  assert.deepEqual(await reader.readFileRange(anonymous, file, 2, 2), new Uint8Array());
  await assert.rejects(reader.readFileRange(anonymous, file, 3, 5), /outside/u);
  for (const uri of ['bad', 's3://other-bucket/data', 's3://my-bucket/data?x=1', 's3://my-bucket/%ZZ']) {
    await assert.rejects(reader.openFile(anonymous, { ...file, uri }), /URI/u);
  }
});

test('S3 retries incomplete role credentials and closes rejected SDK streams', async () => {
  let credentials, attempts = 0, destroyed = false;
  const reader = new S3FileStreamReader({
    stsClientFactory: () => ({ async send() {
      attempts++;
      return attempts === 1 ? { Credentials: { AccessKeyId: 'incomplete' } }
        : { Credentials: { AccessKeyId: 'id', SecretAccessKey: 'secret', SessionToken: 'token', Expiration: new Date(Date.now() + 3600000) } };
    }, destroy() {} }),
    clientFactory: (options) => {
      credentials = options.credentials;
      return { async send() {
        const body = Readable.from(['abcd']);
        body.once('close', () => { destroyed = true; });
        return { ETag: '"v2"', Body: body, $metadata: { httpStatusCode: 200 } };
      }, destroy() {} };
    },
  });
  const config = { bucket: 'my-bucket', authentication: { type: 'assume_role', role_arn: 'arn:fixture' } };
  try {
    await assert.rejects(reader.openFile(config, file), /changed during/u);
    await assert.rejects(credentials(), /incomplete credentials/u);
    assert.equal((await credentials()).accessKeyId, 'id');
    assert.equal((await credentials()).accessKeyId, 'id');
    assert.equal(attempts, 2);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(destroyed, true);
  } finally { reader.close(); }
});
