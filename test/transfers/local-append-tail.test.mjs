import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileDestination } from '../../dist/connectors/csv-file.js';
import { JsonlFileDestination } from '../../dist/connectors/jsonl-file.js';

const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
  properties: { id: { type: 'integer' } } } }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
const record = { type: 'RECORD', record: { stream: 'items', data: { id: 2 }, emitted_at: 1 } };

async function append(destination, path) {
  for await (const _ of destination.write({ path }, catalog, [record])) {}
}

test('JSONL appends a separator after a complete final object', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-tail-'));
  const path = join(directory, 'output');
  try {
    const first = JSON.stringify({ stream: 'items', data: { id: 1, text: 'é'.repeat(40000) } });
    await writeFile(path, first);
    await append(new JsonlFileDestination(), path);
    const lines = (await readFile(path, 'utf8')).trimEnd().split('\n');
    assert.equal(JSON.parse(lines[0]).data.text.length, 40000);
    assert.equal(JSON.parse(lines[1]).data.id, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('JSONL preserves an incomplete final record for repair', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-tail-'));
  const path = join(directory, 'output');
  try {
    const original = '{"stream":"items","data":{"id":';
    await writeFile(path, original);
    await assert.rejects(append(new JsonlFileDestination(), path), /incomplete or invalid record/u);
    assert.equal(await readFile(path, 'utf8'), original);
    await writeFile(path, Buffer.from([0x7b, 0x22, 0xc3]));
    await assert.rejects(append(new JsonlFileDestination(), path), /incomplete UTF-8 record/u);
    assert.deepEqual(await readFile(path), Buffer.from([0x7b, 0x22, 0xc3]));
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CSV appends a separator after a complete final record', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-tail-'));
  const path = join(directory, 'output');
  try {
    await writeFile(path, 'id\r\n1');
    await append(new CsvFileDestination(), path);
    assert.equal(await readFile(path, 'utf8'), 'id\r\n1\r\n2\r\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CSV preserves incomplete quoted records even when they end in a newline', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-tail-'));
  const path = join(directory, 'output');
  try {
    const original = 'id\r\n"unfinished\n';
    await writeFile(path, original);
    await assert.rejects(append(new CsvFileDestination(), path), /incomplete or invalid record/u);
    assert.equal(await readFile(path, 'utf8'), original);
    await writeFile(path, 'id\r\n"complete\nfield"\r\n');
    await append(new CsvFileDestination(), path);
    assert.equal(await readFile(path, 'utf8'), 'id\r\n"complete\nfield"\r\n2\r\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CSV rejects rows wider than the existing header before appending', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-width-'));
  const path = join(directory, 'output');
  try {
    for (const original of ['id\n1,extra\n', 'id\n1\n2,extra', 'id\n"first\nline",extra\n']) {
      await writeFile(path, original);
      await assert.rejects(append(new CsvFileDestination(), path), /more values than/u);
      assert.equal(await readFile(path, 'utf8'), original);
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CSV writes missing special-name fields as empty cells', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-columns-'));
  const path = join(directory, 'output');
  const properties = JSON.parse('{"constructor":{"type":"string"},"__proto__":{"type":"string"},"toString":{"type":"string"},"id":{"type":"integer"}}');
  const configured = { streams: [{ stream: { name: 'items', json_schema: { type: 'object', properties } },
    sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] };
  const records = [
    { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } },
    { type: 'RECORD', record: { stream: 'items', data: JSON.parse('{"constructor":"ctor","__proto__":"proto","toString":"string","id":2}'), emitted_at: 1 } },
  ];
  try {
    for await (const _ of new CsvFileDestination().write({ path }, configured, records)) {}
    assert.equal(await readFile(path, 'utf8'), 'constructor,__proto__,toString,id\r\n,,,1\r\nctor,proto,string,2\r\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CSV rejects empty output column names before replacing the file', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-columns-'));
  const path = join(directory, 'output');
  const configured = { streams: [{ stream: { name: 'items', json_schema: { type: 'object',
    properties: { '': { type: 'string' } } } }, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] };
  try {
    await writeFile(path, 'previous\n');
    await assert.rejects(async () => {
      for await (const _ of new CsvFileDestination().write({ path }, configured, [])) {}
    }, /non-empty column names/u);
    assert.equal(await readFile(path, 'utf8'), 'previous\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('JSONL rejects an invalid final record even when it ends with a newline', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-tail-'));
  const path = join(directory, 'output');
  try {
    for (const original of ['{"id":1}\n{"id":\n', '{"id":1}\r{"id":\r\n\n  \n']) {
      await writeFile(path, original);
      await assert.rejects(append(new JsonlFileDestination(), path), /incomplete or invalid record/u);
      assert.equal(await readFile(path, 'utf8'), original);
    }
    const invalid = Buffer.concat([Buffer.from('{"id":"'), Buffer.from([0xff]), Buffer.from('"}\n')]);
    await writeFile(path, invalid);
    await assert.rejects(append(new JsonlFileDestination(), path), /UTF-8 record/u);
    assert.deepEqual(await readFile(path), invalid);
    await writeFile(path, '{"id":1}\r\n\n  \n');
    await append(new JsonlFileDestination(), path);
    assert.equal(await readFile(path, 'utf8'), '{"id":1}\r\n\n  \n{"stream":"items","data":{"id":2},"emitted_at":1}\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('JSONL validates long final records and completes a trailing carriage return', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-jsonl-tail-'));
  const path = join(directory, 'output');
  try {
    const original = '{"text":"' + 'é'.repeat(40000) + '"}\r';
    await writeFile(path, original);
    await append(new JsonlFileDestination(), path);
    assert.equal(await readFile(path, 'utf8'), original + '\n{"stream":"items","data":{"id":2},"emitted_at":1}\n');
    const invalid = '{"text":"' + 'é'.repeat(40000) + '"\n';
    await writeFile(path, invalid);
    await assert.rejects(append(new JsonlFileDestination(), path), /incomplete or invalid record/u);
    assert.equal(await readFile(path, 'utf8'), invalid);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
