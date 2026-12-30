import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import test from 'node:test';
import { AzureBlobDestination } from '../../dist/connectors/azure-blob-destination.js';
import { GcsDestination } from '../../dist/connectors/gcs-destination.js';
import { SftpDestination } from '../../dist/connectors/sftp-destination.js';

const stream = { name: 'items', namespace: 'sales', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } };
const catalog = (mode = 'overwrite', extra = {}) => ({ streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: mode, ...extra }] });
const record = (id) => ({ type: 'RECORD', record: { stream: 'items', namespace: 'sales', data: { id }, emitted_at: 1 } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'sales' }, stream_state: {} } } };
async function* messages(...values) { yield* values; }
async function collect(values) { const result = []; for await (const value of values) result.push(value); return result; }

function gcsFixture() {
  const objects = new Map();
  const calls = [];
  let failure;
  const file = (name) => ({
    name,
    get metadata() { return objects.has(name) && failure !== 'hide' ? { metadata: objects.get(name).metadata } : {}; },
    async save(bytes, options) {
      calls.push(['save', name]);
      objects.set(name, { bytes: Buffer.from(bytes), metadata: options.metadata.metadata });
      if (failure === 'save') throw new Error('save failed');
    },
    async getMetadata() {
      if (failure === 'metadata') throw new Error('metadata failed');
      return [{ metadata: objects.get(name)?.metadata }];
    },
    async delete() { calls.push(['delete', name]); objects.delete(name); },
    createWriteStream(options) {
      assert.equal(options.preconditionOpts.ifGenerationMatch, 0);
      const chunks = [];
      return new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); },
        final(callback) {
          if (objects.has(name)) return callback(new Error('Object already exists'));
          if (failure === 'upload') return callback(new Error('upload failed'));
          objects.set(name, { bytes: Buffer.concat(chunks), metadata: options.metadata.metadata,
            contentType: options.metadata.contentType });
          callback();
        } });
    },
  });
  const bucket = {
    file,
    async getMetadata() { if (failure === 'bucket') throw new Error('bucket failed'); return [{}]; },
    async getFiles(options) {
      calls.push(['list', options]);
      if (failure === 'list') throw new Error('list failed');
      const names = [...objects.keys()].filter((name) => name.startsWith(options.prefix ?? '')).sort();
      const index = Number(options.pageToken ?? 0);
      const selected = names.slice(index, index + 1).map(file);
      if (failure === 'repeat') return [selected, { pageToken: '1' }];
      return [selected, index + 1 < names.length ? { pageToken: String(index + 1) } : undefined];
    },
  };
  const destination = new GcsDestination({ storageFactory: (options) => {
    assert.equal(options.projectId, 'project');
    return { bucket: (name, options) => { assert.equal(name, 'test-bucket'); assert.equal(options.userProject, 'payer'); return bucket; } };
  } });
  return { destination, objects, calls, fail(value) { failure = value; } };
}
const gcs = { bucket: 'test-bucket', project_id: 'project', user_project: 'payer', prefix: 'root', compression_codec: 'none' };

test('GCS probes permissions and removes probe files after errors', async () => {
  const f = gcsFixture();
  assert.equal((await f.destination.check(gcs)).status, 'SUCCEEDED');
  assert.equal(f.objects.size, 0);
  for (const failure of ['bucket', 'save', 'metadata', 'list']) {
    f.fail(failure);
    assert.equal((await f.destination.check(gcs)).status, 'FAILED', failure);
    assert.equal(f.objects.size, 0, failure);
  }
  const result = await f.destination.check({ ...gcs, authentication: { type: 'anonymous' } });
  assert.match(result.message, /require default credentials/u);
});

test('GCS publishes only owned objects and cleans staged uploads on failure', async () => {
  const f = gcsFixture();
  const write = (input, selected = catalog(), settings = gcs) => collect(f.destination.write(settings, selected, input));
  assert.deepEqual(await write(messages(record(1), state)), [state.state]);
  const [oldName] = f.objects.keys();
  const old = f.objects.get(oldName);
  assert.equal(JSON.parse(old.bytes)._airbyte_data.id, 1);
  const foreignName = 'root/sales/items/foreign.jsonl';
  f.objects.set(foreignName, { bytes: Buffer.from('foreign'), metadata: { 'ab-stream-key': 'other' } });
  async function* failure() { yield record(2); yield state; throw new Error('source failed'); }
  await assert.rejects(write(failure()), (error) => error.cause?.message === 'source failed');
  assert.deepEqual([...f.objects.keys()].sort(), [oldName, foreignName].sort());
  f.fail('upload');
  await assert.rejects(write(messages(record(3), state)), /GCS destination write could not complete/u);
  assert.equal(f.objects.get(oldName), old);
  f.fail(undefined);
  await write(messages(record(4), state));
  assert.equal(f.objects.has(oldName), false);
  assert.equal(f.objects.has(foreignName), true);
  assert.ok(f.calls.some(([kind, options]) => kind === 'list' && options.userProject === 'payer'));
  await f.destination.clear(gcs, catalog());
  assert.deepEqual([...f.objects.keys()], [foreignName]);
  f.fail('repeat');
  await assert.rejects(f.destination.clear(gcs, catalog()), /repeated object-list page token/u);
});

test('GCS validates formats, stream modes and cancellation', async () => {
  const f = gcsFixture();
  for (const [settings, expected] of [
    [{ format: 'xml' }, /format must/u], [{ compression_codec: 'snappy' }, /gzip or none/u],
    [{ format: 'avro', compression_codec: 'gzip' }, /Avro compression/u],
    [{ format: 'parquet', compression_codec: 'invalid' }, /Parquet compression/u],
    [{ csv_delimiter: '\n' }, /csv_delimiter/u], [{ path_format: 'fixed' }, /STREAM_NAME/u],
    [{ path_format: '${UNKNOWN}/${STREAM_NAME}' }, /path_format/u],
    [{ path_format: '${STREAM_NAME}/${toString}' }, /path_format/u],
    [{ file_name_pattern: '{part_number}_{unknown}' }, /file_name_pattern/u],
    [{ file_name_pattern: '../{part_number}' }, /path separator/u], [{ max_file_size_mb: 0 }, /positive safe integer/u],
  ]) {
    await assert.rejects(collect(f.destination.write({ ...gcs, ...settings }, catalog(), messages())), expected);
  }
  await assert.rejects(collect(f.destination.write(gcs, catalog('append_dedup'), messages())), /append and overwrite/u);
  await assert.rejects(collect(f.destination.write(gcs, catalog('append', { generation_id: 1, minimum_generation_id: 2 }), messages())), /minimum_generation_id/u);
  await assert.rejects(collect(f.destination.write(gcs, catalog(), messages({ ...record(1), record: { ...record(1).record, stream: 'other' } }))), /unconfigured stream/u);
  const controller = new AbortController();
  const reason = new Error('cancelled');
  controller.abort(reason);
  await assert.rejects(f.destination.check(gcs, controller.signal), (error) => error === reason);
  await assert.rejects(f.destination.clear(gcs, catalog(), undefined, controller.signal), (error) => error === reason);
  await assert.rejects(collect(f.destination.write(gcs, catalog(), messages(), undefined, controller.signal)), (error) => error === reason);
});

test('GCS writes the supported formats and resolves missing object metadata', async () => {
  const f = gcsFixture();
  for (const [format, compression_codec, extension, contentType] of [
    ['csv', 'none', '.csv', 'text/csv'], ['jsonl', 'gzip', '.jsonl.gz', 'application/x-ndjson'],
    ['avro', 'none', '.avro', 'application/avro'], ['parquet', 'NONE', '.parquet', 'application/vnd.apache.parquet'],
  ]) {
    const settings = { ...gcs, format, compression_codec, csv_delimiter: ';' };
    await collect(f.destination.write(settings, catalog(), messages(record(1), state)));
    const [name] = f.objects.keys();
    assert.ok(name.endsWith(extension), name);
    assert.equal(f.objects.get(name).contentType, contentType);
    f.fail('hide');
    await f.destination.clear(settings, catalog());
    assert.equal(f.objects.size, 0);
    f.fail(undefined);
  }
});

function azureFixture() {
  const objects = new Map();
  let failure;
  const container = {
    async getProperties() { if (failure === 'container') throw new Error('container failed'); return {}; },
    getBlockBlobClient(name) { return {
      async uploadData(bytes, options) { objects.set(name, { bytes, metadata: options.metadata }); if (failure === 'upload') throw new Error('upload failed'); },
      async uploadFile(path, options) {
        assert.equal(options.conditions.ifNoneMatch, '*');
        if (objects.has(name)) throw new Error('already exists');
        objects.set(name, { bytes: await readFile(path), metadata: options.metadata });
      },
      async getProperties() { if (failure === 'properties') throw new Error('properties failed'); return { metadata: objects.get(name)?.metadata }; },
    }; },
    getBlobClient(name) { return { async getProperties() { return { metadata: objects.get(name)?.metadata }; } }; },
    async *listBlobsFlat(options) {
      if (failure === 'list') throw new Error('list failed');
      for (const name of [...objects.keys()].filter((key) => key.startsWith(options.prefix ?? ''))) {
        yield { name, ...(failure === 'metadata' ? {} : { metadata: objects.get(name).metadata }) };
      }
    },
    async deleteBlob(name) { objects.delete(name); },
  };
  const destination = new AzureBlobDestination({ clientFactory: (url, credential) => {
    assert.match(url, /^https:\/\/account\.blob\.core\.windows\.net/u);
    assert.equal(credential.accountName, 'account');
    return { getContainerClient: (name) => { assert.equal(name, 'container'); return container; } };
  } });
  return { destination, objects, fail(value) { failure = value; } };
}
const azure = { storage_account: 'account', container: 'container', prefix: 'root', compression_codec: 'none',
  authentication: { type: 'shared_key', shared_key: 'c2VjcmV0' } };

test('Azure probes and clears owned blobs with missing listing metadata', async () => {
  const f = azureFixture();
  assert.equal((await f.destination.check(azure)).status, 'SUCCEEDED');
  assert.equal(f.objects.size, 0);
  for (const failure of ['container', 'upload', 'properties', 'list']) {
    f.fail(failure);
    assert.equal((await f.destination.check(azure)).status, 'FAILED', failure);
    assert.equal(f.objects.size, 0, failure);
  }
  f.fail(undefined);
  assert.deepEqual(await collect(f.destination.write(azure, catalog(), messages(record(1), state))), [state.state]);
  const [owned] = f.objects.keys();
  f.objects.set('root/sales/items/foreign', { bytes: Buffer.from('foreign'), metadata: { ab_stream_key: 'other' } });
  f.fail('metadata');
  await f.destination.clear(azure, catalog());
  assert.equal(f.objects.has(owned), false);
  assert.deepEqual([...f.objects.keys()], ['root/sales/items/foreign']);
  await assert.rejects(collect(f.destination.write(azure, catalog('append_dedup'), messages())), /append and overwrite/u);
  await assert.rejects(collect(f.destination.write(azure, catalog('append', { generation_id: 1, minimum_generation_id: 2 }), messages())), /minimum_generation_id/u);
});

test('object destinations validate codec and path settings consistently', async () => {
  const destinations = [
    [new AzureBlobDestination(), azure], [new SftpDestination(), { host: 'example.com', user: 'reader',
      destination_path: '/data', host_key_fingerprint: 'A'.repeat(43) }],
  ];
  for (const [destination, config] of destinations) {
    for (const [settings, expected] of [
      [{ format: 'xml' }, /format must/u], [{ compression_codec: 'snappy' }, /gzip or none/u],
      [{ format: 'avro', compression_codec: 'gzip' }, /Avro compression/u],
      [{ format: 'parquet', compression_codec: 'invalid' }, /Parquet compression/u],
      [{ csv_delimiter: '"' }, /csv_delimiter/u], [{ max_file_size_mb: 0 }, /positive safe integer/u],
      [{ max_file_size_mb: Number.MAX_SAFE_INTEGER }, /too large/u],
    ]) await assert.rejects(collect(destination.write({ ...config, ...settings }, catalog(), messages())), expected);
  }
});

test('SFTP probes, clears owned files and removes failed uploads', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-sftp-lifecycle-'));
  const destination = new SftpDestination();
  let failure;
  let closed = 0;
  const callback = (done) => (error, result) => done(error ?? undefined, result);
  destination.reader.openSession = async () => ({
    close() { closed++; }, track() {}, sftp: {
      realpath: (path, done) => fs.realpath(path === '.' ? root : path, callback(done)),
      mkdir: (path, done) => fs.mkdir(path, callback(done)), stat: (path, done) => fs.stat(path, callback(done)),
      readdir: (path, done) => failure === 'list' ? done(new Error('list failed'))
        : fs.readdir(path, { withFileTypes: true }, (error, entries) => done(error ?? undefined,
          entries?.map((entry) => ({ filename: entry.name, attrs: entry })))),
      createWriteStream: (path, options) => fs.createWriteStream(path, options),
      rename: (from, to, done) => failure === 'rename' ? done(new Error('rename failed')) : fs.rename(from, to, callback(done)),
      unlink: (path, done) => fs.unlink(path, callback(done)),
    },
  });
  const config = { host: 'example.com', user: 'reader', destination_path: root, host_key_fingerprint: 'A'.repeat(43), compression_codec: 'none' };
  try {
    assert.equal((await destination.check(config)).status, 'SUCCEEDED');
    failure = 'list';
    assert.equal((await destination.check(config)).status, 'FAILED');
    assert.deepEqual(await readdir(root), []);
    failure = undefined;
    await collect(destination.write(config, catalog(), messages(record(1), state)));
    const directory = join(root, 'sales', 'items');
    const [owned] = await readdir(directory);
    await writeFile(join(directory, 'foreign.jsonl'), 'foreign');
    failure = 'rename';
    await assert.rejects(collect(destination.write(config, catalog(), messages(record(2), state))), /SFTP destination write could not complete/u);
    assert.deepEqual((await readdir(directory)).sort(), [owned, 'foreign.jsonl'].sort());
    failure = undefined;
    await destination.clear(config, catalog());
    assert.deepEqual(await readdir(directory), ['foreign.jsonl']);
    await destination.clear({ ...config, destination_path: join(root, 'missing') }, catalog());
    assert.equal(closed, 6);
  } finally { await rm(root, { recursive: true, force: true }); }
});
