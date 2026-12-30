import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { JsonlFileDestination, JsonlFileSource } from '../../dist/connectors/jsonl-file.js';
import { runLocalSync } from '../../dist/engine/sync.js';

const stream = (name, namespace, mode = 'overwrite') => ({
  stream: { name, ...(namespace === undefined ? {} : { namespace }), json_schema: { type: 'object' } },
  sync_mode: 'full_refresh', destination_sync_mode: mode,
});
const record = (name, id, namespace) => ({ type: 'RECORD', record: {
  stream: name, ...(namespace === undefined ? {} : { namespace }), data: { id }, emitted_at: 1,
} });
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };
const checkpoint = { type: 'STATE', state };
async function consume(messages) { const result = []; for await (const message of messages) result.push(message); return result; }
const line = (message) => JSON.stringify(message.record);

test('JSONL overwrite preserves other streams and publishes mixed writes before acknowledging', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-overwrite-'));
  const path = join(directory, 'output.jsonl');
  const keep = line(record('items', 'other namespace', 'other')) + '\r\n';
  const append = line(record('events', 'old')) + '\n';
  const tail = line(record('untouched', 'x'.repeat(70000) + '🌍'));
  const original = line(record('items', 'old')) + '\n' + keep + append + tail;
  const destination = new JsonlFileDestination();
  const catalog = { streams: [stream('items'), stream('events', undefined, 'append')] };
  try {
    await writeFile(path, original);
    async function* input() {
      yield record('items', 'new');
      yield checkpoint;
      assert.equal(await readFile(path, 'utf8'), original);
      yield record('events', 'new');
    }
    const acknowledgements = [];
    for await (const ack of destination.write({ path }, catalog, input())) {
      acknowledgements.push(ack);
      assert.ok((await readFile(path, 'utf8')).includes('"id":"new"'));
    }
    assert.deepEqual(acknowledgements, [state]);
    assert.equal(await readFile(path, 'utf8'), keep + append + tail + '\n'
      + line(record('items', 'new')) + '\n' + line(record('events', 'new')) + '\n');

    await consume(destination.write({ path }, { streams: [stream('items')] }, [checkpoint]));
    assert.ok(!(await readFile(path, 'utf8')).includes('"stream":"items","data"'));
    assert.ok((await readFile(path, 'utf8')).includes(keep));
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('JSONL overwrite leaves the original and checkpoints untouched on failure', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-failure-'));
  const path = join(directory, 'output.jsonl');
  const original = line(record('items', 'old')) + '\n';
  const destination = new JsonlFileDestination();
  const catalog = { streams: [stream('items')] };
  try {
    await writeFile(path, original);
    async function* failing() { yield record('items', 'new'); yield checkpoint; throw new Error('source failed'); }
    const acknowledgements = [];
    await assert.rejects(async () => {
      for await (const ack of destination.write({ path }, catalog, failing())) acknowledgements.push(ack);
    }, /source failed/u);
    assert.deepEqual(acknowledgements, []);
    assert.equal(await readFile(path, 'utf8'), original);
    await writeFile(path, original + '{"broken"');
    await assert.rejects(consume(destination.write({ path }, catalog, [record('items', 'new')])), /Invalid JSONL output/u);
    assert.equal(await readFile(path, 'utf8'), original + '{"broken"');
    assert.ok(!(await readdir(directory)).some((name) => name.endsWith('.overwrite')));
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('default JSONL full refresh replaces its stream and follows output symlinks', {
  skip: process.platform === 'win32',
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-refresh-'));
  const input = join(directory, 'input.jsonl');
  const output = join(directory, 'output.jsonl');
  const alias = join(directory, 'alias.jsonl');
  try {
    await writeFile(output, line(record('other', 9)) + '\n');
    await symlink(output, alias);
    const options = { source: new JsonlFileSource(), destination: new JsonlFileDestination(),
      sourceConfig: { path: input, stream_name: 'items' }, destinationConfig: { path: alias } };
    await writeFile(input, '{"id":1}\n');
    await runLocalSync(options);
    await writeFile(input, '{"id":2}\n');
    await runLocalSync(options);
    const records = (await readFile(alias, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(records.map(({ stream, data }) => [stream, data.id]), [['other', 9], ['items', 2]]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
