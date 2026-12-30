import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import test from 'node:test';
import { readAirbyteMessages } from '../../dist/protocol/jsonl.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';
import { runSourceActor } from '../../dist/runtime/actor.js';

const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { cursor: 'VALUE' } } };
const corrupt = (text) => Buffer.concat([Buffer.from(text.split('VALUE')[0]), Buffer.from([0xff]), Buffer.from(text.split('VALUE')[1])]);
async function collect(input, options) {
  const messages = [];
  for await (const message of readAirbyteMessages(input, options)) messages.push(message);
  return messages;
}

test('protocol rejects invalid UTF-8 in otherwise valid messages and logs', async () => {
  const good = Buffer.from('{"type":"LOG","log":{"level":"INFO","message":"ready"}}\n');
  const bad = corrupt('{"type":"STATE","state":{"type":"LEGACY","data":{"cursor":"VALUE"}}}\n');
  await assert.rejects(collect(Readable.from([good, bad]), { unrecognizedLinesAsLogs: true }), /UTF-8.*line 2/u);
  await assert.rejects(collect(Readable.from([Buffer.from([0xff, 0x0a])]), { unrecognizedLinesAsLogs: true }), /UTF-8.*line 1/u);
});

test('protocol preserves split UTF-8 and string characters across chunks', async () => {
  const line = '{"type":"LOG","log":{"level":"INFO","message":"é🙂"}}\r\n';
  const bytes = Buffer.from(line);
  assert.equal((await collect(Readable.from([...bytes].map((byte) => Buffer.from([byte])))))[0].log.message, 'é🙂');
  const index = line.indexOf('🙂') + 1;
  assert.equal((await collect(Readable.from([line.slice(0, index), line.slice(index)])))[0].log.message, 'é🙂');
});

test('protocol rejects unpaired UTF-16 string chunks without replacing characters', async () => {
  const prefix = '{"type":"LOG","log":{"level":"INFO","message":"';
  const suffix = '"}}\n';
  for (const chunks of [
    [prefix + '\ud800' + suffix], [prefix + '\udfff' + suffix],
    [prefix + '\ud800', 'x' + suffix], [prefix + '\ud800', Buffer.from(suffix)], [prefix + '\ud800'],
  ]) {
    await assert.rejects(collect(Readable.from(chunks)), /UTF-16/u);
  }
  assert.equal((await collect(Readable.from([prefix + '\ud83d', '', '\ude42' + suffix])))[0].log.message, '🙂');
});

test('state and actor configuration reject malformed UTF-8 before use', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-utf8-boundary-'));
  try {
    const path = join(dir, 'state.jsonl');
    const original = corrupt(JSON.stringify(state) + '\n');
    await writeFile(path, original);
    await assert.rejects(new FileStateStore(path).load(), /UTF-8/u);
    assert.deepEqual(await readFile(path), original);
    const config = join(dir, 'config.json');
    const catalog = join(dir, 'catalog.json');
    await writeFile(config, '{}');
    await writeFile(catalog, JSON.stringify({ streams: [] }));
    let read = false;
    const source = { spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      async *read() { read = true; } };
    let errors = '';
    const io = { input: Readable.from([]), output: new Writable({ write(_c, _e, cb) { cb(); } }),
      error: new Writable({ write(c, _e, cb) { errors += c; cb(); } }) };
    assert.equal(await runSourceActor(source, ['read', '--config', config, '--catalog', catalog, '--state', path], io), 1);
    assert.equal(read, false);
    assert.match(errors, /UTF-8/u);
    await writeFile(config, Buffer.from([0x7b, 0x22, 0xff, 0x22, 0x3a, 0x31, 0x7d]));
    errors = '';
    assert.equal(await runSourceActor(source, ['read', '--config', config, '--catalog', catalog], io), 1);
    assert.equal(read, false);
    assert.match(errors, /UTF-8/u);
  } finally { await rm(dir, { recursive: true, force: true }); }
});
