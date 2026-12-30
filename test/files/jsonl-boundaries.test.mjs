import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { JsonlFileDestination, JsonlFileSource } from '../../dist/connectors/jsonl-file.js';

const stream = { name: 'items', json_schema: { type: 'object' }, is_resumable: true };
const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'overwrite' }] };
const record = { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
async function consume(input) { const output = []; for await (const item of input) output.push(item); return output; }
async function directory(t) {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-boundaries-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test('JSONL overwrite preserves CRLF and CR across file read boundaries', async (t) => {
  const dir = await directory(t);
  const path = join(dir, 'output.jsonl');
  const base = JSON.stringify({ stream: 'keep', data: { text: '' } });
  const retained = base.replace('""', '"' + 'x'.repeat(65535 - Buffer.byteLength(base)) + '"');
  assert.equal(Buffer.byteLength(retained), 65535);
  for (const separator of ['\r\n', '\r']) {
    const tail = JSON.stringify({ stream: 'keep', data: { text: 'é' } });
    await writeFile(path, retained + separator + tail);
    await consume(new JsonlFileDestination().write({ path }, catalog, [record]));
    assert.equal(await readFile(path, 'utf8'), retained + separator + tail + '\n' + JSON.stringify(record.record) + '\n');
  }
});

test('JSONL preserves existing output when retained records exceed limits or have invalid metadata', async (t) => {
  const dir = await directory(t);
  const path = join(dir, 'output.jsonl');
  const destination = new JsonlFileDestination();
  for (const [original, options, error] of [
    ['{"stream":"keep","namespace":42}\n', {}, /Invalid JSONL stream namespace/],
    ['{"stream":"keep","data":{"text":"' + 'x'.repeat(70000) + '"}}\n', { max_line_bytes: 100 }, /byte limit/],
    ['{broken}\n', {}, /Invalid JSONL output/],
  ]) {
    await writeFile(path, original);
    await assert.rejects(consume(destination.write({ path, ...options }, catalog, [record])), error);
    assert.equal(await readFile(path, 'utf8'), original);
    assert.ok(!(await readdir(dir)).some((name) => name.endsWith('.overwrite')));
  }
  await writeFile(path, '{"stream":"items","data":{}}\n{broken}\n{"stream":"keep","data":{}}\n');
  await destination.clear({ path }, catalog);
  assert.equal(await readFile(path, 'utf8'), '{broken}\n{"stream":"keep","data":{}}\n');
});

test('JSONL reports invalid configuration and checkpoints before reading or writing', async (t) => {
  const dir = await directory(t);
  const path = join(dir, 'input.jsonl');
  const source = new JsonlFileSource();
  const destination = new JsonlFileDestination();
  assert.equal((await source.check({ path })).status, 'FAILED');
  assert.equal((await source.check({ path: dir })).status, 'FAILED');
  await assert.rejects(source.discover({ path }), /not readable/);
  await assert.rejects(source.check({ path: '' }), /non-empty string/);
  await writeFile(path, '');
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { next_line: 1 } } };
  await assert.rejects(consume(source.read({ path, stream_name: 'items' }, catalog, [state])), /changed since/);
  await assert.rejects(consume(source.read({ path, stream_name: 'items', checkpoint_interval: 0 }, catalog)),
    /checkpoint_interval/);
  await assert.rejects(consume(destination.write({ path, max_line_bytes: 0 }, catalog, [record])), /max_line_bytes/);
  await assert.rejects(consume(destination.write({ path, max_line_bytes: 5 }, catalog, [record])), /byte limit/);
  const invalid = { streams: [{ ...catalog.streams[0], destination_sync_mode: 'append_dedup' }] };
  await assert.rejects(consume(destination.write({ path }, invalid, [record])), /append and overwrite/);
});
