import assert from 'node:assert/strict';
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileDestination, CsvFileSource, CsvRowParser } from '../../dist/connectors/csv-file.js';

test('clears a CSV destination only for a single configured stream', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-clear-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'items.csv');
  await writeFile(path, 'id\n1\n');
  const destination = new CsvFileDestination();
  const stream = { stream: { name: 'items' }, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' };
  await destination.clear({ path }, { streams: [] });
  assert.equal(await readFile(path, 'utf8'), 'id\n1\n');
  await assert.rejects(destination.clear({ path }, { streams: [stream, stream] }), /one configured stream/u);
  assert.equal(await readFile(path, 'utf8'), 'id\n1\n');
  const controller = new AbortController();
  const reason = new Error('cancelled');
  controller.abort(reason);
  await assert.rejects(destination.clear({ path }, { streams: [stream] }, undefined, controller.signal), (error) => error === reason);
  await destination.clear({ path }, { streams: [stream] });
  await assert.rejects(access(path), { code: 'ENOENT' });
  await destination.clear({ path }, { streams: [stream] });
  assert.equal((await destination.check({ path })).status, 'SUCCEEDED');
});

test('reports unavailable CSV inputs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-missing-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const result = await new CsvFileSource().check({ path: join(directory, 'missing.csv') });
  assert.equal(result.status, 'FAILED');
  assert.match(result.message, /Input CSV file could not be read/u);
});

test('preserves escaped CRLF across CSV parser chunks', () => {
  const parser = new CsvRowParser('items.csv', ',', '"', '\\', false);
  const rows = [];
  for (const chunk of ['a,b\r', '\nfirst\\\r', '\nsecond,', '"quoted\\', '"value"\r', '\n']) {
    rows.push(...parser.push(chunk));
  }
  rows.push(...parser.finish());
  assert.deepEqual(rows, [['a', 'b'], ['first\r\nsecond', 'quoted"value']]);
  assert.throws(() => new CsvRowParser('items.csv', ',', '\n'), /quote character/u);
  assert.throws(() => new CsvRowParser('items.csv', ',', '"', '\r'), /escape character/u);
  const unfinished = new CsvRowParser('items.csv', ',', '"', '\\');
  unfinished.push('a\\');
  assert.throws(() => unfinished.finish(), /incomplete escape/u);
});
