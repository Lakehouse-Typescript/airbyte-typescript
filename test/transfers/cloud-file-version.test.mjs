import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { AzureBlobFileStreamReader } from '../../dist/connectors/azure-blob-file.js';
import { GcsFileStreamReader } from '../../dist/connectors/gcs-file.js';
import { S3FileStreamReader } from '../../dist/connectors/s3-file.js';

const version = '"v1"';
const metadata = (uri) => ({ uri, name: 'data', relativePath: 'data', modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: 4, version });
async function bytes(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks).toString();
}

test('anonymous S3 reads condition full and ranged requests on the listed ETag', async () => {
  const requests = [];
  let changed = false;
  const reader = new S3FileStreamReader({ fetcher: async (_url, init) => {
    requests.push(init.headers);
    if (changed) return new Response(null, { status: 412 });
    if (init.headers.has('range')) return new Response('ab', { status: 206, headers: { etag: version, 'content-range': 'bytes 0-1/4' } });
    return new Response('abcd', { headers: { etag: version } });
  } });
  const config = { bucket: 'my-bucket', authentication: { type: 'anonymous' } };
  const file = metadata('s3://my-bucket/data');
  assert.equal(await bytes(await reader.openFile(config, file)), 'abcd');
  assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
  assert.deepEqual(requests.map((headers) => headers.get('if-match')), [version, version]);
  changed = true;
  await assert.rejects(reader.openFile(config, file), /changed during the sync/u);
  await assert.rejects(reader.readFileRange(config, file, 0, 2), /changed during the sync/u);
});

test('signed S3 requests use IfMatch and reject changed responses', async () => {
  const commands = [];
  const reader = new S3FileStreamReader({ clientFactory: () => ({ send: async (command) => {
    commands.push(command.input);
    return { ETag: '"v2"', Body: Readable.from(['abcd']), $metadata: { httpStatusCode: 200 } };
  } }) });
  const config = { bucket: 'my-bucket' };
  const file = metadata('s3://my-bucket/data');
  await assert.rejects(reader.openFile(config, file), /changed during the sync/u);
  await assert.rejects(reader.readFileRange(config, file, 0, 2), /changed during the sync/u);
  assert.deepEqual(commands.map((command) => command.IfMatch), [version, version]);
  assert.equal(commands[1].Range, 'bytes=0-1');
});

test('Azure downloads pass ETag conditions and reject changed responses', async () => {
  const requests = [];
  let changed = false;
  const reader = new AzureBlobFileStreamReader({ clientFactory: () => ({ getContainerClient: () => ({
    getBlobClient: () => ({ download: async (...args) => {
      requests.push(args);
      if (changed) return { etag: '"v2"', readableStreamBody: Readable.from(['abcd']) };
      return { etag: version, readableStreamBody: Readable.from([args[0] === undefined ? 'abcd' : 'ab']) };
    } }),
  }) }) });
  const config = { storage_account: 'account', container: 'container' };
  const file = metadata('azblob://account/container/data');
  assert.equal(await bytes(await reader.openFile(config, file)), 'abcd');
  assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
  assert.deepEqual(requests.map((args) => args[2].conditions.ifMatch), [version, version]);
  changed = true;
  await assert.rejects(reader.openFile(config, file), /changed during the sync/u);
  await assert.rejects(reader.readFileRange(config, file, 0, 2), /changed during the sync/u);
  reader.close();
});

test('public GCS reads select the listed generation for full and ranged downloads', async () => {
  const urls = [];
  const generation = '1234567890123456789';
  const reader = new GcsFileStreamReader({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    urls.push(parsed);
    if (!parsed.searchParams.has('alt')) return Response.json({ items: [{ name: 'data', generation, size: '4' }] });
    if (init.headers.has('range')) return new Response('ab', { status: 206, headers: { 'content-range': 'bytes 0-1/4' } });
    return new Response('abcd');
  } });
  const config = { bucket: 'my-bucket', authentication: { type: 'anonymous' } };
  const files = [];
  for await (const file of reader.listFiles(config, { globs: ['*'] })) files.push(file);
  assert.equal(await bytes(await reader.openFile(config, files[0])), 'abcd');
  assert.equal(Buffer.from(await reader.readFileRange(config, files[0], 0, 2)).toString(), 'ab');
  assert.deepEqual(urls.slice(1).map((url) => url.searchParams.get('generation')), [generation, generation]);
});

test('GCS SDK reads preserve large generation values and reject mismatched responses', async () => {
  for (const generation of ['1234567890123456', '1234567890123456789']) {
    const requests = [];
    let changed = false;
    const reader = new GcsFileStreamReader({ storageFactory: () => ({ bucket: () => ({
      getFiles: async () => [[{ name: 'data', metadata: { generation, size: '4' } }], {}],
      file: (_name, options) => {
        requests.push(options);
        return { createReadStream: () => {
          const stream = Readable.from(['abcd']);
          queueMicrotask(() => stream.emit('response', { headers: new Headers({ 'x-goog-generation': changed ? '9' : generation }) }));
          return stream;
        } };
      },
    }) }) });
    const config = { bucket: 'my-bucket' };
    const files = [];
    for await (const file of reader.listFiles(config, { globs: ['*'] })) files.push(file);
    assert.equal(await bytes(await reader.openFile(config, files[0])), 'abcd');
    if (generation.length === 16) {
      assert.deepEqual(requests[0], { generation });
    } else {
      assert.equal(requests[0], undefined);
      changed = true;
      await assert.rejects(bytes(await reader.openFile(config, files[0])), /changed during the sync/u);
    }
    reader.close();
  }
});

test('GCS SDK range streams reject incomplete data and fall back for oversized responses', async () => {
  let chunks = [];
  const requests = [];
  const reader = new GcsFileStreamReader({ storageFactory: () => ({ bucket: () => ({
    file: (name) => ({ createReadStream(options) {
      requests.push({ name, options });
      return Readable.from(chunks.map((chunk) => Buffer.from(chunk)));
    } }),
  }) }) });
  const config = { bucket: 'my-bucket' };
  const file = metadata('gs://my-bucket/data');
  try {
    chunks = ['a', 'b'];
    assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
    assert.deepEqual(requests[0], { name: 'data', options: { start: 0, end: 1, decompress: false } });
    chunks = ['a'];
    await assert.rejects(reader.readFileRange(config, file, 0, 2), /incomplete byte range/u);
    chunks = ['abc'];
    assert.equal(await reader.readFileRange(config, file, 0, 2), undefined);
    chunks = ['ab'];
    assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
  } finally { reader.close(); }
});
