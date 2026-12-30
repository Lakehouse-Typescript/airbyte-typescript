import assert from 'node:assert/strict';
import { appendFile, mkdtemp, open, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileSource } from '../../dist/connectors/csv-file.js';
import { JsonlFileSource } from '../../dist/connectors/jsonl-file.js';

for (const fixture of [
  { name: 'JSONL', source: new JsonlFileSource(), content: '{"id":1}\n{"id":2}\n', field: 'next_line', second: { id: 2 } },
  { name: 'CSV', source: new CsvFileSource(), content: 'id\n1\n2\n', field: 'next_row', second: { id: '2' } },
]) {
  test(`${fixture.name} validates legacy offsets in every state format`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-offset-'));
    try {
      const path = join(directory, 'input');
      await writeFile(path, fixture.content);
      const config = { path };
      const catalog = { streams: [{ stream: (await fixture.source.discover(config)).streams[0],
        sync_mode: 'incremental', destination_sync_mode: 'append' }] };
      const descriptor = { name: 'records' };
      const states = [
        (data) => ({ type: 'STREAM', stream: { stream_descriptor: descriptor, stream_state: data } }),
        (data) => ({ type: 'GLOBAL', global: { stream_states: [{ stream_descriptor: descriptor, stream_state: data }] } }),
        (data) => ({ type: 'LEGACY', data }),
      ];
      async function read(state) {
        const records = [];
        for await (const message of fixture.source.read(config, catalog, [state])) {
          if (message.type === 'RECORD') records.push(message.record.data);
        }
        return records;
      }
      for (const state of states) {
        assert.deepEqual(await read(state({ [fixture.field]: 1 })), [fixture.second]);
        assert.equal((await read(state({}))).length, 2);
        for (const offset of [null, '1', -1, 0.5, Number.MAX_SAFE_INTEGER + 1, false, {}]) {
          await assert.rejects(read(state({ [fixture.field]: offset })), /File checkpoint is invalid.*Reset the stream/u);
        }
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}

for (const fixture of [
  { name: 'JSONL', source: new JsonlFileSource(), initial: '{"id":1}\n{"id":2}\n', append: '{"id":3}\n', replacement: '{"id":8}\n{"id":9}\n' },
  { name: 'CSV', source: new CsvFileSource(), initial: 'id,name\n1,"first\nline"\n2,second\n', append: '3,third\n', replacement: 'id,name\n8,first\n9,second\n' },
]) {
  test(`${fixture.name} resumes appended files and detects rewrites and truncation`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-checkpoint-'));
    try {
      const path = join(directory, 'input');
      const config = { path, checkpoint_interval: 1 };
      await writeFile(path, fixture.initial);
      const discovered = await fixture.source.discover(config);
      const catalog = { streams: [{ stream: discovered.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append' }] };
      async function read(states) {
        const records = [];
        let checkpoint;
        for await (const message of fixture.source.read(config, catalog, states)) {
          if (message.type === 'RECORD') records.push(message.record.data);
          if (message.type === 'STATE') checkpoint = message.state;
        }
        return { records, checkpoint };
      }
      const first = await read();
      assert.equal(first.records.length, 2);
      assert.match(first.checkpoint.stream.stream_state.file_snapshot.sha256, /^[a-f0-9]{64}$/u);
      let partial;
      for await (const message of fixture.source.read(config, catalog)) {
        if (message.type === 'STATE') {
          partial = message.state;
          break;
        }
      }
      assert.equal((await read([partial])).records.length, 1);
      let readDuringAppend = 0;
      for await (const message of fixture.source.read(config, catalog)) {
        if (message.type !== 'RECORD') continue;
        readDuringAppend += 1;
        if (readDuringAppend === 1) await appendFile(path, fixture.append);
      }
      assert.equal(readDuringAppend, 2);
      const second = await read([first.checkpoint]);
      assert.equal(second.records.length, 1);
      if (fixture.name === 'CSV') {
        config.has_header = false;
        await assert.rejects(read([second.checkpoint]), /Input format changed.*Reset the stream/u);
        delete config.has_header;
      }
      await writeFile(path, fixture.initial.replace('1', '8') + fixture.append);
      await assert.rejects(read([second.checkpoint]), /Input file changed.*Reset the stream/u);
      await writeFile(path, fixture.replacement);
      await assert.rejects(read([second.checkpoint]), /Input file changed.*Reset the stream/u);
      await writeFile(path, '');
      await assert.rejects(read([second.checkpoint]), /Input file changed.*Reset the stream/u);
      const reset = await read();
      assert.equal(reset.records.length, 0);
      const offsetField = fixture.name === 'JSONL' ? 'next_line' : 'next_row';
      const legacy = { type: 'STREAM', stream: { stream_descriptor: { name: 'records' }, stream_state: { [offsetField]: 99 } } };
      await assert.rejects(read([legacy]), /Input file changed.*Reset the stream/u);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}

for (const fixture of [
  { name: 'JSONL', source: new JsonlFileSource(), content: '{"id":1}\n{"id":2}\n', position: 6 },
  { name: 'CSV', source: new CsvFileSource(), content: 'id\n1\n2\n', position: 3 },
]) {
  test(`${fixture.name} detects an in-place rewrite during a read`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-rewrite-'));
    try {
      const path = join(directory, 'input');
      await writeFile(path, fixture.content);
      const config = { path };
      const catalog = { streams: [{ stream: (await fixture.source.discover(config)).streams[0],
        sync_mode: 'incremental', destination_sync_mode: 'append' }] };
      await assert.rejects(async () => {
        let changed = false;
        for await (const message of fixture.source.read(config, catalog)) {
          if (!changed && message.type === 'RECORD') {
            changed = true;
            const file = await open(path, 'r+');
            try { await file.write(Buffer.from('9'), 0, 1, fixture.position); } finally { await file.close(); }
          }
        }
      }, /Input file changed during the sync/u);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}

test('requires a row boundary when appending to an unterminated file', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-boundary-'));
  try {
    const path = join(directory, 'input');
    const source = new JsonlFileSource();
    const config = { path };
    await writeFile(path, '{"id":1}');
    const catalog = { streams: [{ stream: (await source.discover(config)).streams[0], sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    let checkpoint;
    for await (const message of source.read(config, catalog)) if (message.type === 'STATE') checkpoint = message.state;
    await appendFile(path, '{"id":2}\n');
    await assert.rejects(async () => { for await (const _message of source.read(config, catalog, [checkpoint])) {} }, /Input file changed/u);
    await writeFile(path, '{"id":1}\n{"id":2}\n');
    const records = [];
    for await (const message of source.read(config, catalog, [checkpoint])) if (message.type === 'RECORD') records.push(message.record.data);
    assert.deepEqual(records, [{ id: 2 }]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

for (const fixture of [
  { name: 'JSONL', source: new JsonlFileSource(), content: '{"id":1}\n'.repeat(40_000) },
  { name: 'CSV', source: new CsvFileSource(), content: `id\n${'1\n'.repeat(150_000)}` },
]) {
  test(`${fixture.name} reports truncation during a read`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-truncate-'));
    try {
      const path = join(directory, 'input');
      await writeFile(path, fixture.content);
      const config = { path };
      const catalog = { streams: [{ stream: (await fixture.source.discover(config)).streams[0],
        sync_mode: 'incremental', destination_sync_mode: 'append' }] };
      await assert.rejects(async () => {
        let truncated = false;
        for await (const message of fixture.source.read(config, catalog)) {
          if (!truncated && message.type === 'RECORD') {
            truncated = true;
            await writeFile(path, '');
          }
        }
      }, /Input file changed during the sync/u);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}
