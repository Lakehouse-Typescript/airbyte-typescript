import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { S3Destination } from '../../dist/connectors/s3-destination.js';

const config = { bucket: 'test-bucket', compression_codec: 'none' };
const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' } },
  sync_mode: 'full_refresh', destination_sync_mode: 'append', generation_id: 2 }] };
const state = { type: 'STATE', state: { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: {} } } };

function storage() {
  const objects = new Map();
  let destroyed = false;
  const client = {
    config: { requestHandler: {}, endpoint: async () => new URL('http://localhost/'), forcePathStyle: true },
    async send(command) {
      assert.equal(command.constructor.name, 'PutObjectCommand');
      const { Key, Body, ContentType, Metadata, IfNoneMatch } = command.input;
      assert.equal(IfNoneMatch, '*');
      const chunks = [];
      if (Body instanceof Uint8Array || typeof Body === 'string') chunks.push(Buffer.from(Body));
      else for await (const chunk of Body) chunks.push(Buffer.from(chunk));
      objects.set(Key, { body: Buffer.concat(chunks), contentType: ContentType, metadata: Metadata });
      return {};
    },
    destroy() { destroyed = true; },
  };
  return { destination: new S3Destination({ clientFactory: () => client }), objects, destroyed: () => destroyed };
}

function record(reference) {
  return { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { mime_type: 'text/plain' },
    file_reference: reference } };
}

async function write(destination, records, transfer) {
  async function* messages() { yield* records; yield state; }
  const checkpoints = [];
  for await (const checkpoint of destination.write(config, catalog, messages(), undefined, undefined, undefined, transfer)) {
    checkpoints.push(checkpoint);
  }
  return checkpoints;
}

test('S3 uploads staged file references with their relative path and content type', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-s3-reference-'));
  try {
    const path = join(directory, 'file.txt');
    await writeFile(path, 'file contents');
    const store = storage();
    const checkpoints = await write(store.destination, [record({ staging_file_url: path,
      source_file_relative_path: 'items/nested/file.txt' })], { directory, stagingDirectory: directory });
    assert.deepEqual(checkpoints, [state.state]);
    const entry = [...store.objects].find(([key]) => key.endsWith('/nested/file.txt'));
    assert.ok(entry);
    assert.equal(entry[1].body.toString(), 'file contents');
    assert.equal(entry[1].contentType, 'text/plain');
    assert.equal(entry[1].metadata['ab-generation-id'], '2');
    assert.equal(store.destroyed(), true);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('S3 rejects incomplete or duplicate staged file references before checkpointing', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-s3-reference-'));
  try {
    const path = join(directory, 'file.txt');
    await writeFile(path, 'contents');
    const transfer = { directory, stagingDirectory: directory };
    for (const [reference, staging, error] of [
      [{ staging_file_url: 'relative' }, transfer, /absolute staged file path/u],
      [{ staging_file_url: path }, undefined, /without a staging directory/u],
      [{ staging_file_url: join(directory, 'missing') }, transfer, /does not resolve/u],
      [{ staging_file_url: path, source_file_relative_path: '' }, transfer, /relative source file path/u],
      [{ staging_file_url: path, source_file_relative_path: 'nested/../file.txt' }, transfer, /stay inside/u],
    ]) {
      const store = storage();
      await assert.rejects(write(store.destination, [record(reference)], staging), error);
      assert.equal(store.destroyed(), true);
    }
    const store = storage();
    const duplicate = record({ staging_file_url: path, source_file_relative_path: 'file.txt' });
    await assert.rejects(write(store.destination, [duplicate, duplicate], transfer), /same destination object path/iu);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
