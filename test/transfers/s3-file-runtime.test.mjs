import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { createS3ClientOptions, parseS3Configuration, S3FileStreamReader } from '../../dist/connectors/s3-file.js';

const publicConfig = { bucket: 'my-bucket', prefix: 'prefix/', authentication: { type: 'anonymous' } };
const xml = (contents, truncated = false, token = '') => `<ListBucketResult><IsTruncated>${truncated}</IsTruncated>${token
  ? '<NextContinuationToken>' + token + '</NextContinuationToken>' : ''}${contents}</ListBucketResult>`;
const item = (key, date = '2025-01-01T00:00:00Z', size = 4) => `<Contents><Key>${key}</Key><LastModified>${date}</LastModified><Size>${size}</Size><ETag>&quot;v1&quot;</ETag></Contents>`;
async function list(reader, config = publicConfig, patterns = ['**/*.jsonl']) {
  const result = [];
  for await (const file of reader.listFiles(config, { globs: patterns })) result.push(file);
  return result;
}

test('anonymous S3 lists paginated objects and filters relative globs', async () => {
  const urls = [];
  const reader = new S3FileStreamReader({ fetcher: async (input) => {
    const url = new URL(input);
    urls.push(url);
    const page = url.searchParams.has('continuation-token')
      ? xml(item('prefix%2Ffolder%2Fsecond.jsonl'))
      : xml(item('prefix%2Ffolder%2Fa%20b.jsonl') + item('prefix%2Ffolder%2Fskip.txt') + item('prefix%2Ffolder%2F'), true, 'next');
    return new Response(page);
  } });
  const files = await list(reader);
  assert.deepEqual(files.map((file) => file.relativePath), ['folder/a b.jsonl', 'folder/second.jsonl']);
  assert.equal(files[0].uri, 's3://my-bucket/prefix/folder/a%20b.jsonl');
  assert.equal(files[0].modifiedAt, '2025-01-01T00:00:00.000Z');
  assert.equal(files[0].sizeBytes, 4);
  assert.equal(files[0].version, '"v1"');
  assert.equal(urls[0].searchParams.get('prefix'), 'prefix/');
  assert.equal(urls[1].searchParams.get('continuation-token'), 'next');
  assert.equal(urls[0].searchParams.get('encoding-type'), 'url');
  reader.close();
});

test('S3 validates listings, configurations and range responses', async () => {
  for (const [body, expected] of [
    ['<broken>', /invalid ListObjectsV2 XML/u], ['<Other/>', /invalid ListObjectsV2 response/u],
    [xml('', true), /without a continuation token/u],
    [xml(item('prefix%2Fbad%ZZ.jsonl')), /invalid URL encoding/u],
    [xml(item('prefix%2Fbad.jsonl', 'not-a-date')), /invalid LastModified/u],
  ]) {
    await assert.rejects(list(new S3FileStreamReader({ fetcher: async () => new Response(body) })), expected);
  }
  await assert.rejects(list(new S3FileStreamReader({ fetcher: async () => new Response(xml('', true, 'same')) })),
    /repeated.*continuation token/u);
  await assert.rejects(list(new S3FileStreamReader(), publicConfig, ['../*.jsonl']), /relative/u);
  await assert.rejects(list(new S3FileStreamReader(), { ...publicConfig, bucket: 'INVALID' }), /bucket/u);
  assert.throws(() => parseS3Configuration({ bucket: 'my-bucket', authentication: { type: 'access_key' } }), /requires/u);
  assert.throws(() => parseS3Configuration({ ...publicConfig, profile: 'profile' }), /profile/u);
  assert.throws(() => createS3ClientOptions(parseS3Configuration({ bucket: 'my-bucket',
    authentication: { type: 'assume_role', role_arn: 'arn:fixture' } })), /resolved/u);

  const file = { uri: 's3://my-bucket/prefix/data', sizeBytes: 4, version: '"v1"' };
  let response = () => new Response('ab', { status: 206, headers: { 'content-range': 'bytes 0-1/4', etag: '"v1"' } });
  const reader = new S3FileStreamReader({ fetcher: async () => response() });
  assert.equal(Buffer.from(await reader.readFileRange(publicConfig, file, 0, 2)).toString(), 'ab');
  response = () => new Response('abcd');
  assert.equal(await reader.readFileRange(publicConfig, file, 0, 2), undefined);
  response = () => new Response('ab', { status: 206, headers: { 'content-range': 'bytes 1-2/4' } });
  await assert.rejects(reader.readFileRange(publicConfig, file, 0, 2), /unexpected Content-Range/u);
  response = () => new Response('a', { status: 206, headers: { 'content-range': 'bytes 0-1/4' } });
  await assert.rejects(reader.readFileRange(publicConfig, file, 0, 2), /expected 2/u);
});

test('S3 role credentials are shared during refresh and released with their clients', async () => {
  const requests = [], closed = [];
  let options, stsOptions;
  const reader = new S3FileStreamReader({
    stsClientFactory: (config) => {
      stsOptions = config;
      return { async send(command) {
        requests.push(command.input);
        return { Credentials: { AccessKeyId: 'fixture', SecretAccessKey: 'fixture-secret',
          SessionToken: 'fixture-token', Expiration: new Date(Date.now() + 3600_000) } };
      }, destroy() { closed.push('sts'); } };
    },
    clientFactory: (config) => {
      options = config;
      return { async send() {
        const [first, second] = await Promise.all([config.credentials(), config.credentials()]);
        assert.deepEqual(first, second);
        return { Contents: [{ Key: 'prefix%2Fdata.jsonl', Size: 4, LastModified: new Date('2025-01-01Z'), ETag: '"v1"' }] };
      }, destroy() { closed.push('s3'); } };
    },
  });
  const config = { bucket: 'my-bucket', region: 'eu-central-1', prefix: 'prefix/',
    authentication: { type: 'assume_role', role_arn: 'arn:fixture', external_id: 'fixture-id' } };
  try {
    assert.equal((await list(reader, config, ['*.jsonl'])).length, 1);
    assert.equal((await list(reader, config, ['*.jsonl'])).length, 1);
    assert.equal(requests.length, 1);
    assert.deepEqual(requests[0], { RoleArn: 'arn:fixture', RoleSessionName: 'airbyte-source-s3', ExternalId: 'fixture-id' });
    assert.equal(options.region, 'eu-central-1');
    assert.equal(stsOptions.region, 'eu-central-1');
  } finally { reader.close(); }
  assert.deepEqual(closed, ['s3', 'sts']);
});
