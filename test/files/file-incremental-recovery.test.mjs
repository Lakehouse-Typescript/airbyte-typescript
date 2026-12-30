import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileDestination, CsvFileSource } from 'airbyte-typescript/connectors/csv-file';
import { JsonlFileDestination, JsonlFileSource } from 'airbyte-typescript/connectors/jsonl-file';
import { runLocalSync } from 'airbyte-typescript/engine';
import { FileStateStore } from 'airbyte-typescript/state';

async function workspace(t) {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-recovery-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return { path: join(dir, 'input'), output: join(dir, 'output'), store: new FileStateStore(join(dir, 'state')) };
}

function assertPrefix(snapshot, bytes) {
  assert.equal(snapshot.size_bytes, bytes.length);
  assert.equal(snapshot.sha256, createHash('sha256').update(bytes).digest('hex'));
  assert.equal(snapshot.ends_with_newline, true);
}

for (const csvInput of [false, true]) {
  for (const csvOutput of [false, true]) {
    for (const repair of ['complete', 'remove']) {
      const source = csvInput ? new CsvFileSource() : new JsonlFileSource();
      const destination = csvOutput ? new CsvFileDestination() : new JsonlFileDestination();
      test(`${source.constructor.name} → ${destination.constructor.name} resumes after ${repair} of a partial record`, async (t) => {
        const { path, output, store } = await workspace(t);
        const sourceConfig = { path, checkpoint_interval: 2 };
        const row = (id) => (csvInput ? id : JSON.stringify({ id: String(id) })) + '\r\n';
        const initial = (csvInput ? 'id\r\n' : '\n') + row(1);
        await writeFile(path, initial);
        const stream = (await source.discover(sourceConfig)).streams[0];
        stream.json_schema = { type: 'object', properties: { id: { type: 'string' } } };
        const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
        const sync = () => runLocalSync({ source, sourceConfig, destination, destinationConfig: { path: output },
          catalog, stateStore: store });
        const ids = async () => {
          const lines = (await readFile(output, 'utf8')).trimEnd().split(/\r?\n/u);
          if (csvOutput) assert.equal(lines.shift(), 'id');
          return lines.map((line) => csvOutput ? line : JSON.parse(line).data.id);
        };
        await sync();
        const committed = initial + row(2) + row(3);
        const tail = committed + row(4);
        await writeFile(path, tail + (csvInput ? '"5' : '{"id":"5'));
        await assert.rejects(sync(), csvInput ? /quoted|quote/iu : /Invalid JSON/u);
        assert.deepEqual(await ids(), ['1', '2', '3']);
        const state = (await store.load())[0].stream.stream_state;
        assert.equal(csvInput ? state.next_row : state.next_line, csvInput ? 3 : 4);
        assertPrefix(state.file_snapshot, Buffer.from(committed));
        await writeFile(path, tail.replace('1', '9'));
        await assert.rejects(sync(), /changed since the last checkpoint/u);
        await writeFile(path, repair === 'complete' ? tail + row(5) : tail);
        await sync();
        await sync();
        assert.deepEqual(await ids(), repair === 'complete' ? ['1', '2', '3', '4', '5'] : ['1', '2', '3', '4']);
      });
    }
  }
}

test('CSV checkpoints include raw BOM and quoted newlines across UTF-16 chunks', async (t) => {
  const { path } = await workspace(t);
  const prefix = Buffer.from('\ufeffid,msg\r\n1,"一\r\n' + 'é'.repeat(40000) + '"\r\n', 'utf16le');
  await writeFile(path, Buffer.concat([prefix, Buffer.from('2,"partial', 'utf16le')]));
  const source = new CsvFileSource();
  const config = { path, encoding: 'utf-16le', checkpoint_interval: 1 };
  const stream = (await source.discover(config)).streams[0];
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const states = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog)) {
      if (message.type === 'STATE') states.push(message.state);
    }
  }, /quoted|quote/iu);
  assert.equal(states.length, 1);
  assertPrefix(states[0].stream.stream_state.file_snapshot, prefix);
});

test('a large unfinished append is discarded, then published once in order on retry', async (t) => {
  const { path, output, store } = await workspace(t);
  const source = new JsonlFileSource();
  const sourceConfig = { path, checkpoint_interval: 100 };
  const rows = Array.from({ length: 20 }, (_, id) => JSON.stringify({ id, text: 'x'.repeat(65536) }) + '\n');
  await writeFile(path, rows.join('') + '{');
  const stream = (await source.discover(sourceConfig)).streams[0];
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const sync = () => runLocalSync({ source, sourceConfig, destination: new JsonlFileDestination(),
    destinationConfig: { path: output }, catalog, stateStore: store });
  await assert.rejects(sync(), /Invalid JSON/u);
  assert.equal(await readFile(output, 'utf8'), '');
  await writeFile(path, rows.join(''));
  await sync();
  await sync();
  const ids = (await readFile(output, 'utf8')).trimEnd().split('\n').map((line) => JSON.parse(line).data.id);
  assert.deepEqual(ids, rows.map((_, id) => id));
});
