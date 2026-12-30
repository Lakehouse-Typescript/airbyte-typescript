import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { JsonlFileDestination, JsonlFileSource } from '../../dist/connectors/jsonl-file.js';

async function fixture(run) {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-utf8-'));
  try { await run(join(dir, 'input')); } finally { await rm(dir, { recursive: true, force: true }); }
}

async function catalog(source, path) {
  const stream = (await source.discover({ path })).streams[0];
  return { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
}

test('JSONL rejects invalid UTF-8 at the affected line', async () => fixture(async (path) => {
  await writeFile(path, Buffer.concat([Buffer.from('{"id":1}\r\n{"name":"'), Buffer.from([0xc3]), Buffer.from('"}\n')]));
  const source = new JsonlFileSource();
  const configured = await catalog(source, path);
  const records = [];
  await assert.rejects(async () => {
    for await (const message of source.read({ path }, configured)) if (message.type === 'RECORD') records.push(message.record.data);
  }, /Invalid UTF-8.*line 2/u);
  assert.deepEqual(records, [{ id: 1 }]);
}));

test('JSONL keeps UTF-8 characters and CRLF boundaries across chunks and checkpoints', async () => fixture(async (path) => {
  const first = '{"text":"' + 'a'.repeat(65525) + '🙂"}';
  const content = first + '\r\n\r\n{"text":"é"}\r{"text":"last"}';
  await writeFile(path, content);
  const source = new JsonlFileSource();
  const configured = await catalog(source, path);
  const config = { path, checkpoint_interval: 1 };
  let checkpoint;
  for await (const message of source.read(config, configured)) {
    if (message.type === 'STATE') { checkpoint = message.state; break; }
  }
  const records = [];
  for await (const message of source.read(config, configured, [checkpoint])) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(records, [{ text: 'é' }, { text: 'last' }]);
}));

test('JSONL clearing preserves the file when UTF-8 is invalid', async () => fixture(async (path) => {
  const original = Buffer.concat([Buffer.from('{"stream":"keep","data":{"name":"'), Buffer.from([0xff]), Buffer.from('"}}\n')]);
  await writeFile(path, original);
  const configured = { streams: [{ stream: { name: 'remove' } }] };
  await assert.rejects(new JsonlFileDestination().clear({ path }, configured), /Invalid UTF-8.*line 1/u);
  assert.deepEqual(await readFile(path), original);
}));
