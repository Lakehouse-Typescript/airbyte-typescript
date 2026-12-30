import assert from 'node:assert/strict';
import fs from 'node:fs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import avro from 'avsc';
import { ObjectStorageStreamWriter } from '../../dist/connectors/s3-destination.js';

test('waits for the staged Avro file before exposing a completed segment', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-avro-stage-'));
  const original = fs.createWriteStream;
  let release;
  let started;
  const gate = new Promise((resolve) => { release = resolve; });
  const writing = new Promise((resolve) => { started = resolve; });
  fs.createWriteStream = function (path, ...options) {
    const stream = original.call(this, path, ...options);
    if (String(path).endsWith('.avro')) {
      const write = stream._write;
      stream._write = function (chunk, encoding, callback) {
        void gate.then(() => write.call(this, chunk, encoding, callback));
      };
      const writev = stream._writev;
      stream._writev = function (chunks, callback) {
        void gate.then(() => writev.call(this, chunks, callback));
      };
      started();
    }
    return stream;
  };
  syncBuiltinESMExports();
  const writer = new ObjectStorageStreamWriter({ format: 'avro', compression: 'null', delimiter: ',',
    maxFileSizeBytes: 1_000_000, parquetRowGroupSize: 100 }, {
    stream: { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }, directory);
  let finishing;
  try {
    await writer.append({ _airbyte_raw_id: 'id', _airbyte_extracted_at: 1, _airbyte_generation_id: 0,
      _airbyte_meta: { changes: [], sync_id: null }, _airbyte_data: { id: 42 } });
    finishing = writer.finish();
    let completed = false;
    void finishing.then(() => { completed = true; }, () => { completed = true; });
    await writing;
    await delay(50);
    assert.equal(completed, false, 'the file is still being written');
    release();
    await finishing;
    const [segment] = writer.takeCompletedSegments();
    assert.ok(segment);
    const decoder = new avro.streams.BlockDecoder();
    const records = [];
    for await (const record of Readable.from([await readFile(segment.path)]).pipe(decoder)) records.push(record);
    assert.equal(records[0]._airbyte_data.id, 42);
  } finally {
    release();
    await finishing?.catch(() => undefined);
    await writer.dispose();
    fs.createWriteStream = original;
    syncBuiltinESMExports();
    await rm(directory, { recursive: true, force: true });
  }
});

test('reports staged Avro write failures and releases the encoder', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-avro-stage-error-'));
  const writer = new ObjectStorageStreamWriter({ format: 'avro', compression: 'snappy', delimiter: ',',
    maxFileSizeBytes: 1_000_000, parquetRowGroupSize: 100 }, {
    stream: { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }, join(directory, 'missing'));
  try {
    await assert.rejects(async () => {
      await writer.append({ _airbyte_raw_id: 'id', _airbyte_extracted_at: 1, _airbyte_generation_id: 0,
        _airbyte_meta: { changes: [], sync_id: null }, _airbyte_data: { id: 42 } });
      await writer.finish();
    }, /ENOENT/u);
    assert.deepEqual(writer.takeCompletedSegments(), []);
  } finally {
    await writer.dispose();
    await rm(directory, { recursive: true, force: true });
  }
});
