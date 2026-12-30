import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import test from 'node:test';
import { parseAirbyteStateMessages } from '../../dist/protocol/messages.js';
import { runSourceActor } from '../../dist/runtime/actor.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';

const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 3 } } };
const log = { type: 'LOG', log: { level: 'INFO', message: 'ready' } };

test('state files accept raw states and envelopes and report invalid lines', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-state-file-'));
  try {
    const path = join(directory, 'state.jsonl');
    const store = new FileStateStore(path);
    assert.equal(await store.load(), undefined);
    await writeFile(path, `\n${JSON.stringify(state)}\r\n${JSON.stringify([{ type: 'STATE', state }])}\n`);
    assert.deepEqual(await store.load(), [state, state]);
    for (const invalid of [JSON.stringify(log), JSON.stringify([state, log]), '{',
      JSON.stringify({ type: 'STATE', state: { type: 'STREAM' } })]) {
      await writeFile(path, `\n${JSON.stringify({ type: 'STATE', state })}\n\n${invalid}\n`);
      await assert.rejects(store.load(), (error) => {
        assert.ok(error instanceof TypeError);
        assert.ok(error.message.includes(`${path} at line 4`));
        assert.ok(error.cause instanceof Error);
        return true;
      });
    }
    assert.throws(() => parseAirbyteStateMessages(log), /LOG message/u);
    await store.save([state]);
    assert.deepEqual(await store.load(), [state]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('source actors report invalid state files before reading records', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-actor-state-'));
  try {
    const configPath = join(directory, 'config.json');
    const catalogPath = join(directory, 'catalog.json');
    const statePath = join(directory, 'state.jsonl');
    const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' },
      supported_sync_modes: ['incremental'], source_defined_cursor: true },
    sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    await writeFile(configPath, '{}');
    await writeFile(catalogPath, JSON.stringify(catalog));
    await writeFile(statePath, `${JSON.stringify(state)}\n${JSON.stringify(log)}\n`);
    let read = false;
    const source = {
      spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
      async *read() { read = true; },
    };
    let errors = '';
    const error = new Writable({ write(chunk, _encoding, callback) { errors += chunk.toString(); callback(); } });
    const result = await runSourceActor(source, ['read', '--config', configPath, '--catalog', catalogPath, '--state', statePath],
      { input: Readable.from([]), output: new Writable({ write(_chunk, _encoding, callback) { callback(); } }), error });
    assert.equal(result, 1);
    assert.equal(read, false);
    assert.ok(errors.includes(`${statePath} at line 2`));
    assert.match(errors, /LOG message/u);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
