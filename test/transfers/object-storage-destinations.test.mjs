import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import * as fs from 'node:fs';
import { readFile, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CreateBucketCommand, DeleteBucketCommand, DeleteObjectsCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3';
import { BlobServiceClient, StorageSharedKeyCredential } from '@azure/storage-blob';
import { Storage } from '@google-cloud/storage';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import { AzureBlobDestination } from '../../dist/connectors/azure-blob-destination.js';
import { GcsDestination } from '../../dist/connectors/gcs-destination.js';
import { GcsFileStreamReader } from '../../dist/connectors/gcs-file.js';
import { S3Destination } from '../../dist/connectors/s3-destination.js';
import { SftpDestination } from '../../dist/connectors/sftp-destination.js';

const endpoint = process.env.AIRBYTE_TEST_AZURE_BLOB_ENDPOINT;
const s3Endpoint = process.env.AIRBYTE_TEST_S3_ENDPOINT;
const gcsEndpoint = process.env.AIRBYTE_TEST_GCS_ENDPOINT;
const account = 'devstoreaccount1';
const key = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==';

function stream(name = 'items', namespace = null, mode = 'overwrite') {
  return { stream: { name, namespace, json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
    supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: mode };
}

async function* messages(...entries) { yield* entries; }
async function consume(input) { const result = []; for await (const entry of input) result.push(entry); return result; }
const record = (id) => ({ type: 'RECORD', record: { stream: 'items', data: { id }, emitted_at: 1 } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: {} } } };

test('rejects unsafe object names before opening storage clients', async () => {
  for (const Destination of [S3Destination, GcsDestination]) {
    const destination = new Destination();
    await assert.rejects(consume(destination.write({ bucket: 'test-bucket', file_name_pattern: 'output.jsonl' },
      { streams: [stream()] }, messages())), /file_name_pattern must include \{part_number\}/u);
    await assert.rejects(consume(destination.write({ bucket: 'test-bucket', path_format: '${STREAM_NAME}' },
      { streams: [stream('items', 'one'), stream('items', 'two')] }, messages())), /Multiple streams map/u);
  }
});

test('GCS file listing accepts a null final page token response', async () => {
  const reader = new GcsFileStreamReader({ storageFactory: () => ({ bucket: () => ({
    getFiles: async () => [[{ name: 'data.jsonl', metadata: {} }], null],
  }) }) });
  const files = await consume(reader.listFiles({ bucket: 'test-bucket' }, { globs: ['*.jsonl'] }));
  assert.equal(files[0].relativePath, 'data.jsonl');
  reader.close();
});

test('Azure Blob publishes overwrites without generation IDs', { skip: !endpoint }, async () => {
  const service = new BlobServiceClient(endpoint, new StorageSharedKeyCredential(account, key));
  const container = service.getContainerClient('airbyte-' + randomUUID());
  await container.create();
  const config = { storage_account: account, container: container.containerName, endpoint,
    allow_insecure_http: new URL(endpoint).protocol === 'http:',
    authentication: { type: 'shared_key', shared_key: key }, compression_codec: 'none' };
  const destination = new AzureBlobDestination();
  const catalog = { streams: [stream()] };
  async function blobs() {
    const result = [];
    for await (const blob of container.listBlobsFlat({ includeMetadata: true })) result.push(blob);
    return result;
  }
  try {
    assert.equal((await destination.check(config)).status, 'SUCCEEDED');
    assert.equal((await consume(destination.write(config, catalog, messages(record(1), state)))).length, 1);
    const first = await blobs();
    assert.equal(first.length, 1);
    assert.ok(first[0].metadata.ab_stream_key);
    assert.equal(first[0].metadata.ab_generation_id, '0');
    async function* failing() { yield record(2); yield state; throw new Error('source failed'); }
    await assert.rejects(consume(destination.write(config, catalog, failing())),
      (error) => error.cause?.message === 'source failed');
    assert.deepEqual((await blobs()).map((blob) => blob.name), [first[0].name]);
    assert.equal((await consume(destination.write(config, catalog, messages(record(3), state)))).length, 1);
    const last = await blobs();
    assert.equal(last.length, 1);
    const data = await container.getBlobClient(last[0].name).downloadToBuffer();
    assert.deepEqual(JSON.parse(data.toString())._airbyte_data, { id: 3 });
    await consume(destination.write(config, catalog, messages(state)));
    assert.equal((await blobs()).length, 0);
    async function* concurrent() {
      yield record(4);
      await container.getBlockBlobClient('items/concurrent.jsonl').uploadData(Buffer.from('concurrent'), {
        metadata: { ab_stream_key: first[0].metadata.ab_stream_key, ab_generation_id: '0' },
      });
      yield state;
    }
    await consume(destination.write(config, catalog, concurrent()));
    assert.equal((await blobs()).length, 2);
    assert.ok((await blobs()).some((blob) => blob.name === 'items/concurrent.jsonl'));
  } finally {
    await container.delete();
  }
});

async function verifyObjectOverwrite(destination, config, list, read) {
  const catalog = { streams: [stream()] };
  await consume(destination.write(config, catalog, messages(record(1), state)));
  const first = await list();
  assert.equal(first.length, 1);
  async function* failing() { yield record(2); yield state; throw new Error('source failed'); }
  await assert.rejects(consume(destination.write(config, catalog, failing())),
    (error) => error.cause?.message === 'source failed');
  assert.deepEqual(await list(), first);
  await consume(destination.write(config, catalog, messages(record(3), state)));
  const last = await list();
  assert.equal(last.length, 1);
  assert.deepEqual(JSON.parse(await read(last[0]))._airbyte_data, { id: 3 });
  await consume(destination.write(config, catalog, messages(state)));
  assert.deepEqual(await list(), []);
}

test('SFTP publishes overwrites and preserves files added during a sync', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sftp-test-'));
  const destination = new SftpDestination();
  const callback = (done) => (error, result) => done(error ?? undefined, result);
  destination.reader.openSession = async () => ({ close() {}, track() {}, sftp: {
    realpath: (path, done) => fs.realpath(path === '.' ? directory : path, callback(done)),
    mkdir: (path, done) => fs.mkdir(path, callback(done)),
    stat: (path, done) => fs.stat(path, callback(done)),
    readdir: (path, done) => fs.readdir(path, { withFileTypes: true }, (error, entries) => {
      done(error ?? undefined, entries?.map((entry) => ({ filename: entry.name, attrs: entry })));
    }),
    createWriteStream: (path, options) => fs.createWriteStream(path, options),
    rename: (source, target, done) => fs.rename(source, target, callback(done)),
    unlink: (path, done) => fs.unlink(path, callback(done)),
  } });
  const config = { host: 'localhost', user: 'test', host_key_fingerprint: 'A'.repeat(43),
    destination_path: directory, compression_codec: 'none' };
  const folder = join(directory, 'items');
  try {
    await verifyObjectOverwrite(destination, config, async () => (await readdir(folder)).map((name) => join(folder, name)),
      async (path) => readFile(path, 'utf8'));
    async function* concurrent() {
      yield record(7);
      await consume(destination.write(config, { streams: [stream('items', null, 'append')] }, messages(record(8), state)));
      yield state;
    }
    await consume(destination.write(config, { streams: [stream()] }, concurrent()));
    assert.equal((await readdir(folder)).length, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('S3 publishes overwrites without generation IDs', { skip: !s3Endpoint }, async () => {
  const bucket = 'airbyte-' + randomUUID();
  const clientOptions = { endpoint: s3Endpoint, region: 'us-east-1', forcePathStyle: true,
    credentials: { accessKeyId: 'S3RVER', secretAccessKey: 'S3RVER' }, requestChecksumCalculation: 'WHEN_REQUIRED' };
  const client = new S3Client(clientOptions);
  await client.send(new CreateBucketCommand({ Bucket: bucket }));
  let conditionalUploads = 0;
  const destination = new S3Destination({ clientFactory: (options) => {
    const storage = new S3Client({ ...options, requestChecksumCalculation: 'WHEN_REQUIRED' });
    storage.middlewareStack.add((next, context) => async (args) => {
      if (context.commandName === 'PutObjectCommand' || context.commandName === 'CompleteMultipartUploadCommand') {
        assert.equal(args.request.headers['if-none-match'], '*');
        conditionalUploads += 1;
      }
      return next(args);
    }, { step: 'build', name: 'verifyConditionalUploads' });
    return storage;
  } });
  const config = { bucket, endpoint: s3Endpoint, allow_insecure_http: new URL(s3Endpoint).protocol === 'http:',
    region: 'us-east-1', force_path_style: true,
    authentication: { type: 'access_key', access_key_id: 'S3RVER', secret_access_key: 'S3RVER' }, compression_codec: 'none' };
  const list = async () => (await client.send(new ListObjectsV2Command({ Bucket: bucket }))).Contents?.map((item) => item.Key) ?? [];
  const { GetObjectCommand } = await import('@aws-sdk/client-s3');
  try {
    await verifyObjectOverwrite(destination, config, list,
      async (name) => (await client.send(new GetObjectCommand({ Bucket: bucket, Key: name }))).Body.transformToString());
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-test-files-'));
    try {
      const path = join(directory, 'file.txt');
      await writeFile(path, 'file contents');
      const fileRecord = { ...record(4), record: { ...record(4).record, file_reference: {
        staging_file_url: path, source_file_relative_path: 'nested/file.txt',
      } } };
      const write = () => consume(destination.write(config, { streams: [stream()] }, messages(fileRecord, state),
        undefined, undefined, undefined, { directory, stagingDirectory: directory }));
      await write();
      const first = await list();
      assert.equal(first.length, 2);
      await write();
      const second = await list();
      assert.equal(second.length, 2);
      assert.ok(second.every((name) => !first.includes(name)));
      assert.ok(conditionalUploads >= 6);
    } finally { await rm(directory, { recursive: true, force: true }); }
  } finally {
    const keys = await list();
    if (keys.length) await client.send(new DeleteObjectsCommand({ Bucket: bucket, Delete: { Objects: keys.map((Key) => ({ Key })) } }));
    await client.send(new DeleteBucketCommand({ Bucket: bucket }));
    client.destroy();
  }
});

test('GCS publishes overwrites without generation IDs', { skip: !gcsEndpoint }, async () => {
  const authClient = new GoogleAuth();
  const transport = new OAuth2Client().transporter;
  authClient.request = (options) => transport.request(options);
  const storage = new Storage({ apiEndpoint: gcsEndpoint, projectId: 'airbyte-test', authClient });
  const [bucket] = await storage.createBucket('airbyte-' + randomUUID());
  const destination = new GcsDestination({ storageFactory: () => storage });
  const config = { bucket: bucket.name, project_id: 'airbyte-test', compression_codec: 'none' };
  const list = async () => (await bucket.getFiles())[0].map((file) => file.name);
  try {
    await verifyObjectOverwrite(destination, config, list, async (name) => (await bucket.file(name).download())[0].toString());
    const fixed = { ...config, file_name_pattern: 'data_{part_number}.jsonl' };
    await consume(destination.write(fixed, { streams: [stream()] }, messages(record(5), state)));
    await assert.rejects(consume(destination.write(fixed, { streams: [stream()] }, messages(record(6), state))));
    const existing = await list();
    assert.equal(existing.length, 1);
    assert.deepEqual(JSON.parse((await bucket.file(existing[0]).download())[0].toString())._airbyte_data, { id: 5 });
    const reader = new GcsFileStreamReader({ storageFactory: () => storage });
    const files = await consume(reader.listFiles({ bucket: bucket.name }, { globs: ['**/*.jsonl'] }));
    assert.equal(files.length, 1);
    reader.close();
  } finally {
    await bucket.deleteFiles({ force: true });
    await bucket.delete();
  }
});
