import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { gunzipSync } from 'node:zlib';
import test from 'node:test';
import avro from 'avsc';
import { readParquet } from 'parquet-typescript';
import { variantDecode } from 'parquet-typescript/internal';
import { S3Destination } from '../../dist/connectors/s3-destination.js';

function storage() {
  const objects = new Map();
  let destroyed = 0;
  const client = {
    config: { endpoint: async () => new URL('http://localhost/'), forcePathStyle: true },
    async send(command) {
      const input = command.input;
      switch (command.constructor.name) {
        case 'HeadBucketCommand': return {};
        case 'PutObjectCommand': {
          if (input.IfNoneMatch === '*' && objects.has(input.Key)) throw new Error('Object exists');
          const body = Buffer.isBuffer(input.Body) ? input.Body : Buffer.from(input.Body ?? '');
          objects.set(input.Key, { body, metadata: input.Metadata, encoding: input.ContentEncoding, type: input.ContentType });
          return {};
        }
        case 'HeadObjectCommand': return { Metadata: objects.get(input.Key)?.metadata };
        case 'ListObjectsV2Command': return { Contents: [...objects.keys()]
          .filter((key) => key.startsWith(input.Prefix ?? '')).map((Key) => ({ Key })) };
        case 'DeleteObjectCommand': objects.delete(input.Key); return {};
        case 'DeleteObjectsCommand':
          for (const { Key } of input.Delete.Objects) objects.delete(Key);
          return {};
        default: throw new Error(`Unexpected command ${command.constructor.name}`);
      }
    },
    destroy() { destroyed++; },
  };
  return { objects, client, destroyed: () => destroyed };
}

const schema = { type: 'object', properties: {
  id: { type: 'integer' }, name: { type: 'string' }, tags: { type: 'array', items: { type: 'string' } },
  details: { type: 'object', properties: { active: { type: 'boolean' } } },
} };
const catalog = { streams: [{ stream: { name: 'items', namespace: 'public', json_schema: schema },
  sync_mode: 'full_refresh', destination_sync_mode: 'append', sync_id: 42, generation_id: 3 }] };
const row = (id) => ({ type: 'RECORD', record: { stream: 'items', namespace: 'public', emitted_at: 100,
  data: { id, name: `Name ${id}`, tags: ['a', 'b'], details: { active: true } } } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'public' }, stream_state: {} } } };
async function* messages(...items) { yield* items; }
async function collect(input) { const result = []; for await (const value of input) result.push(value); return result; }

async function decode(format, body, compression) {
  const bytes = compression === 'gzip' ? gunzipSync(body) : body;
  if (format === 'jsonl') return bytes.toString().trim().split('\n').map(JSON.parse);
  if (format === 'csv') {
    const text = bytes.toString();
    assert.match(text, /^_airbyte_raw_id;/u);
    assert.match(text, /Name [12]/u);
    return undefined;
  }
  if (format === 'avro') return collect(Readable.from([bytes]).pipe(new avro.streams.BlockDecoder()));
  const rows = await readParquet(bytes);
  return rows.map((row) => ({ ...row, _airbyte_data: variantDecode.decodeVariant(row._airbyte_data) }));
}

for (const [format, compression] of [['jsonl', 'gzip'], ['csv', 'none'], ['avro', 'deflate'], ['parquet', 'UNCOMPRESSED']]) {
  test(`S3 writes and checkpoints ${format} objects`, async () => {
    const store = storage();
    const destination = new S3Destination({ clientFactory: () => store.client });
    const config = { bucket: 'test-bucket', prefix: 'root', format, compression_codec: compression, csv_delimiter: ';' };
    assert.equal((await destination.check(config)).status, 'SUCCEEDED');
    assert.equal(store.objects.size, 0);
    const checkpoints = await collect(destination.write(config, catalog, messages(row(1), state, row(2))));
    assert.deepEqual(checkpoints, [state.state]);
    assert.equal(store.objects.size, 2);
    const data = [];
    for (const [key, value] of store.objects) {
      assert.match(key, /^root\/public\/items\//u);
      assert.equal(value.metadata['ab-generation-id'], '3');
      assert.ok(value.metadata['ab-stream-key']);
      const decoded = await decode(format, value.body, compression);
      if (decoded) data.push(...decoded.map((entry) => entry._airbyte_data));
    }
    if (format !== 'csv') assert.deepEqual(data.map((entry) => entry.id).sort(), [1, 2]);
    await destination.clear(config, catalog);
    assert.equal(store.objects.size, 0);
    assert.equal(store.destroyed(), 3);
  });
}

test('S3 preserves old objects when an overwrite fails and rejects broken listings', async () => {
  const store = storage();
  const destination = new S3Destination({ clientFactory: () => store.client });
  const config = { bucket: 'test-bucket', format: 'jsonl', compression_codec: 'none' };
  await collect(destination.write(config, catalog, messages(row(1))));
  const original = [...store.objects.keys()];
  const overwrite = structuredClone(catalog);
  overwrite.streams[0].destination_sync_mode = 'overwrite';
  async function* failing() { yield row(2); yield state; throw new Error('source failed'); }
  await assert.rejects(collect(destination.write(config, overwrite, failing())), (error) => error.cause?.message === 'source failed');
  assert.deepEqual([...store.objects.keys()], original);
  const broken = new S3Destination({ clientFactory: () => ({ ...store.client,
    async send(command) {
      if (command.constructor.name === 'ListObjectsV2Command') return { IsTruncated: true };
      return store.client.send(command);
    },
  }) });
  await assert.rejects(broken.clear(config, catalog), /truncated listing/u);
  assert.equal((await destination.check({ bucket: 'x', format: 'bad' })).status, 'FAILED');
});

test('S3 Avro preserves open objects as JSON-valued maps', async () => {
  const store = storage();
  const destination = new S3Destination({ clientFactory: () => store.client });
  const openCatalog = structuredClone(catalog);
  openCatalog.streams[0].stream.json_schema = { type: 'object', properties: {
    id: { type: 'integer' },
    attributes: { type: 'object', additionalProperties: true },
    history: { type: 'array', items: { type: 'object' } },
  } };
  const record = { type: 'RECORD', record: { stream: 'items', namespace: 'public', emitted_at: 100,
    data: { id: 1, attributes: { count: 3, active: true, nested: { labels: ['a', 'b'] }, empty: null },
      history: [{ at: 1 }, { at: 2, note: 'done' }] } } };
  await collect(destination.write({ bucket: 'test-bucket', format: 'avro', compression_codec: 'deflate' },
    openCatalog, messages(record)));
  assert.equal(store.objects.size, 1);
  const [object] = store.objects.values();
  const [decoded] = await decode('avro', object.body, 'deflate');
  const parseMap = (value) => Object.fromEntries(Object.entries(value).map(([key, item]) => [key, JSON.parse(item)]));
  assert.equal(decoded._airbyte_data.id, 1);
  assert.deepEqual(parseMap(decoded._airbyte_data.attributes), record.record.data.attributes);
  assert.deepEqual(decoded._airbyte_data.history.map(parseMap), record.record.data.history);
});

test('S3 checks bucket operations and cleans up a failed probe', async () => {
  for (const failure of ['HeadBucketCommand', 'PutObjectCommand', 'HeadObjectCommand',
    'ListObjectsV2Command', 'DeleteObjectCommand']) {
    const store = storage();
    const commands = [];
    let failed = false;
    const destination = new S3Destination({ clientFactory: () => ({
      ...store.client,
      async send(command) {
        const name = command.constructor.name;
        commands.push(name);
        if (name === failure && !failed) {
          failed = true;
          if (name === 'PutObjectCommand') await store.client.send(command);
          throw new Error('bucket operation failed');
        }
        return store.client.send(command);
      },
    }) });
    const result = await destination.check({ bucket: 'test-bucket' });
    assert.deepEqual(result, { status: 'FAILED', message: 'S3 destination bucket could not be accessed' });
    assert.equal(store.objects.size, 0);
    assert.equal(store.destroyed(), 1);
    if (failure !== 'HeadBucketCommand') assert.equal(commands.at(-1), 'DeleteObjectCommand');
  }
});

test('S3 validates destination settings and stream generations before uploading', async () => {
  const store = storage();
  const destination = new S3Destination({ clientFactory: () => store.client });
  const base = { bucket: 'test-bucket' };
  for (const [settings, expected] of [
    [{ authentication: { type: 'anonymous' } }, /require default AWS credentials/u],
    [{ format: 'xml' }, /format must/u],
    [{ format: 'jsonl', compression_codec: 'snappy' }, /gzip or none/u],
    [{ format: 'avro', compression_codec: 'gzip' }, /Avro compression/u],
    [{ format: 'parquet', compression_codec: 'invalid' }, /Parquet compression/u],
    [{ csv_delimiter: '"' }, /csv_delimiter/u],
    [{ path_format: 'fixed' }, /STREAM_NAME/u],
    [{ path_format: '${UNKNOWN}/${STREAM_NAME}' }, /path_format/u],
    [{ path_format: '${STREAM_NAME}/${toString}' }, /path_format/u],
    [{ file_name_pattern: 'dir/{part_number}' }, /path separator/u],
    [{ file_name_pattern: '{unknown}' }, /file_name_pattern/u],
    [{ file_name_pattern: '{part_number}_{toString}' }, /file_name_pattern/u],
    [{ multipart_part_size_mb: 4 }, /multipart_part_size_mb/u],
    [{ parquet_row_group_size: 0 }, /parquet_row_group_size/u],
  ]) {
    const result = await destination.check({ ...base, ...settings });
    assert.equal(result.status, 'FAILED', JSON.stringify(settings));
    assert.match(result.message, expected);
  }
  for (const [changes, expected] of [
    [{ destination_sync_mode: 'append_dedup' }, /append and overwrite/u],
    [{ generation_id: 1, minimum_generation_id: 2 }, /minimum_generation_id/u],
    [{ generation_id: -1 }, /generation and sync IDs/u],
  ]) {
    const selected = { streams: [{ ...catalog.streams[0], ...changes }] };
    await assert.rejects(collect(destination.write(base, selected, messages())), expected);
  }
  const unconfigured = { type: 'RECORD', record: { stream: 'other', emitted_at: 1, data: {} } };
  await assert.rejects(collect(destination.write(base, catalog, messages(unconfigured))), /unconfigured stream/u);
  assert.equal(store.objects.size, 0);
});

test('S3 renders supported path and filename variables', async () => {
  const store = storage();
  const destination = new S3Destination({ clientFactory: () => store.client });
  const config = { bucket: 'test-bucket', compression_codec: 'none',
    path_format: '${NAMESPACE}/${YEAR}/${MONTH}/${DAY}/${HOUR}/${MINUTE}/${SECOND}/${MILLISECOND}/${EPOCH}/${UUID}/${SYNC_ID}/${STREAM_NAME}',
    file_name_pattern: '{date}_{date:yyyy_MM}_{timestamp}_{sync_id}_{sync_uuid}_{part_number}.{format_extension}' };
  assert.equal((await destination.check(config)).status, 'SUCCEEDED');
  await collect(destination.write(config, catalog, messages(row(1))));
  const [key] = store.objects.keys();
  assert.match(key, /^public\/\d{4}\/\d{2}\/\d{2}\/\d{2}\/\d{2}\/\d{2}\/\d{3}\/\d+\/[\da-f-]+\/42\/items\/\d{4}_\d{2}_\d{2}_\d{4}_\d{2}_\d+_42_[\da-f-]+_0\.jsonl$/u);
});
