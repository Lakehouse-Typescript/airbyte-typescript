import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { crc32 } from 'node:zlib';
import avro from 'avsc';
import { readParquetLayout, writeParquet } from 'parquet-typescript';
import { FileBasedSource } from '../../dist/connectors/file-based.js';
import { S3Destination } from '../../dist/connectors/s3-destination.js';

const catalog = { streams: [{
  stream: { name: 'items', json_schema: { type: 'object', properties: {
    id: { type: 'integer' }, name: { type: 'string' },
  } } },
  sync_mode: 'full_refresh', destination_sync_mode: 'append',
}] };

async function* records() {
  yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { id: 42, name: 'User01' } } };
}

async function write(format, compression) {
  const objects = [];
  const client = {
    config: { endpoint: async () => new URL('http://localhost/'), forcePathStyle: true },
    async send(command) {
      if (command.constructor.name === 'HeadBucketCommand') return {};
      assert.equal(command.constructor.name, 'PutObjectCommand');
      objects.push(Buffer.from(command.input.Body));
      return {};
    },
    destroy() {},
  };
  const destination = new S3Destination({ clientFactory: () => client });
  for await (const _ of destination.write({ bucket: 'test-bucket', format, compression_codec: compression },
    catalog, records())) {}
  assert.equal(objects.length, 1);
  return objects[0];
}

async function collect(stream) {
  const values = [];
  for await (const value of stream) values.push(value);
  return values;
}

function avroDecoder(codec) {
  const path = codec === 'bzip2' ? 'bz2' : codec === 'zstandard' ? 'zstd' : codec;
  return (input, callback) => {
    const compressed = codec === 'snappy' ? input.subarray(0, -4) : input;
    void import('compress-utils/' + path + '/decompress')
      .then(module => module.decompress(compressed))
      .then(value => {
        if (codec === 'snappy') assert.equal(crc32(value) >>> 0, input.readUInt32BE(input.length - 4));
        return Buffer.from(value);
      })
      .then(value => callback(null, value), error => callback(error));
  };
}

for (const codec of ['snappy', 'bzip2', 'xz', 'zstandard']) {
  test('S3 round-trips Avro ' + codec + ' blocks', async () => {
    const body = await write('avro', codec);
    const decoder = new avro.streams.BlockDecoder({ codecs: { [codec]: avroDecoder(codec) } });
    const rows = await collect(Readable.from([body]).pipe(decoder));
    assert.deepEqual(rows.map(row => JSON.parse(JSON.stringify(row._airbyte_data))), [{ id: 42, name: 'User01' }]);
  });
}

for (const codec of ['UNCOMPRESSED', 'SNAPPY', 'GZIP', 'BROTLI', 'LZO', 'LZ4', 'LZ4_RAW', 'ZSTD']) {
  test('S3 round-trips Parquet ' + codec + ' pages', async () => {
    if (codec === 'LZO') {
      try {
        writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }], { compression: 'lzo' });
      } catch (error) {
        assert.match(error.message, /Unsupported Parquet compression codec lzo/i);
        await assert.rejects(write('parquet', codec), (failure) => {
          assert.match(failure.message, /LZO write support/u);
          return true;
        });
        return;
      }
    }
    const body = await write('parquet', codec);
    const { metadata } = await readParquetLayout(body);
    for (const column of metadata.row_groups[0].columns) assert.equal(column.meta_data.codec, codec);
    const source = new FileBasedSource({ reader: {
      async *listFiles() {
        yield { uri: 'memory://items.parquet', relativePath: 'items.parquet', name: 'items.parquet',
          modifiedAt: '2025-01-01T00:00:00Z', sizeBytes: body.length };
      },
      async *openFile() { yield body; },
    } });
    const config = { streams: [{ name: 'items', format: 'parquet', globs: ['*'] }] };
    const result = await collect(source.read(config, catalog));
    const rows = result.filter(message => message.type === 'RECORD').map(message => message.record.data);
    assert.equal(rows[0]._airbyte_extracted_at, '1970-01-01T00:00:00.001Z');
    assert.equal(typeof rows[0]._airbyte_generation_id, 'number');
    assert.equal(typeof rows[0]._airbyte_meta, 'object');
    assert.deepEqual(rows.map(row => row._airbyte_data), [{ id: 42, name: 'User01' }]);
  });
}
