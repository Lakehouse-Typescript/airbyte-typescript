import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileDestination, CsvFileSource, CsvRowParser } from '../dist/connectors/csv-file.js';

async function collect(iterable) {
  const values = [];
  for await (const value of iterable) values.push(value);
  return values;
}

test('reads headerless UTF-16 CSV with named columns, nulls and resumable checkpoints', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-encoding-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'input.csv');
  await writeFile(path, Buffer.from('1;"café;one";NA\r\n2;two\r\n3;three;yes', 'utf16le'));
  const source = new CsvFileSource();
  const config = { path, encoding: 'utf-16le', delimiter: ';', has_header: false,
    column_names: ['id', 'note', 'flag'], null_values: ['NA'], namespace: 'sales', checkpoint_interval: 2 };
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const { streams: [stream] } = await source.discover(config);
  assert.equal(stream.namespace, 'sales');
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const messages = await collect(source.read(config, catalog));
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data), [
    { id: '1', note: 'café;one', flag: null },
    { id: '2', note: 'two', flag: null },
    { id: '3', note: 'three', flag: 'yes' },
  ]);
  const states = messages.filter((message) => message.type === 'STATE').map((message) => message.state);
  assert.deepEqual(states.map((state) => state.stream.stream_state.next_row), [2, 3]);
  const resumed = await collect(source.read(config, catalog, [states[0]]));
  assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
    [{ id: '3', note: 'three', flag: 'yes' }]);
});

test('detects CSV schema changes and invalid input before emitting mismatched records', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-schema-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'input.csv');
  const source = new CsvFileSource();
  await writeFile(path, '\nname,id\nA,1\n');
  const { streams: [stream] } = await source.discover({ path });
  const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  for (const [contents, error] of [
    ['name\nA\n', /missing configured columns/u],
    ['name,id\nA,1,extra\n', /more values/u],
    ['name,id\n"unfinished', /unclosed quoted field/u],
    ['name,id\nA"bad,1\n', /quote inside an unquoted field/u],
    ['name,id\n"A"extra,1\n', /text after a closing quote/u],
  ]) {
    await writeFile(path, contents);
    await assert.rejects(collect(source.read({ path }, catalog)), error);
  }
  await writeFile(path, Buffer.from([0xff, 0xfe, 0xfd]));
  assert.match((await source.check({ path })).message, /could not be decoded/u);
  await assert.rejects(source.discover({ path, encoding: 'not-an-encoding' }), /not supported/u);
  await assert.rejects(source.check({ path, delimiter: '\n' }), /delimiter/u);
  await assert.rejects(source.check({ path, has_header: false, column_names: ['id', 'id'] }), /duplicate/u);
  const parser = new CsvRowParser('input.csv', ',');
  assert.deepEqual(parser.push('"a","b"\r\n'), [['a', 'b']]);
});

test('CSV writes projected values and keeps the previous file when an overwrite fails', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-csv-write-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'output.csv');
  const destination = new CsvFileDestination();
  const stream = { name: 'items', json_schema: { type: 'object', properties: {
    id: { type: 'number' }, note: { type: 'string' }, details: { type: 'object' },
  } } };
  const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { next: 1 } } };
  const record = { type: 'RECORD', record: { stream: 'items', emitted_at: 1,
    data: { id: 1, note: 'a;"b"\nline', details: { active: true }, ignored: 'extra' } } };
  async function* failing() { yield record; yield { type: 'STATE', state }; throw new Error('interrupted'); }
  await writeFile(path, 'previous\n');
  await assert.rejects(collect(destination.write({ path, delimiter: ';' }, catalog, failing())), /interrupted/u);
  assert.equal(await readFile(path, 'utf8'), 'previous\n');
  async function* successful() {
    yield { type: 'RECORD', record: { ...record.record, stream: 'other' } };
    yield record;
    yield { type: 'STATE', state };
  }
  assert.deepEqual(await collect(destination.write({ path, delimiter: ';' }, catalog, successful())), [state]);
  assert.equal(await readFile(path, 'utf8'), 'id;note;details\r\n1;"a;""b""\nline";"{""active"":true}"\r\n');
  const append = { streams: [{ ...catalog.streams[0], destination_sync_mode: 'append' }] };
  await writeFile(path, 'note;id;details\n');
  await assert.rejects(collect(destination.write({ path, delimiter: ';' }, append, successful())), /header does not match/u);
  assert.equal(await readFile(path, 'utf8'), 'note;id;details\n');
});

test('CSV handles a split Unicode delimiter, quote and escape at every UTF-16 boundary', () => {
  const text = 'city🛞station\r\n東京🛞🧭A🚲🧭B🛞C\r\nD🧭\r\nBerlin🛞E🚲🛞F\n';
  const expected = [['city', 'station'], ['東京', 'A🧭B🛞C\r\nD'], ['Berlin', 'E🛞F']];
  function parse(chunks) {
    const parser = new CsvRowParser('trips.csv', '🛞', '🧭', '🚲');
    const rows = [];
    for (const chunk of chunks) rows.push(...parser.push(chunk));
    return [...rows, ...parser.finish()];
  }
  for (let i = 0; i <= text.length; i++) {
    assert.deepEqual(parse([text.slice(0, i), '', text.slice(i)]), expected);
  }
  assert.deepEqual(parse(text.split('')), expected);
  assert.deepEqual(parse(['💧🛞💦\ud83d']), [['💧', '💦\ud83d']]);
});

test('CSV treats pattern punctuation as literal controls and keeps own properties', async (t) => {
  for (const delimiter of ['^', ']', '[', '-', '\\', '.', '\0']) {
    const parser = new CsvRowParser('input.csv', delimiter);
    assert.deepEqual(parser.push('1' + delimiter + '"two' + delimiter + 'three"\r\n'), [['1', 'two' + delimiter + 'three']]);
  }
  const root = await mkdtemp(join(tmpdir(), 'airbyte-csv-keys-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'input.csv');
  await writeFile(path, '__proto__,constructor,toString\nred,blue,green\n');
  const source = new CsvFileSource();
  const stream = (await source.discover({ path })).streams[0];
  assert.deepEqual(Object.keys(stream.json_schema.properties), ['__proto__', 'constructor', 'toString']);
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  const messages = await Array.fromAsync(source.read({ path }, catalog));
  assert.deepEqual(messages[0].record.data, { ['__proto__']: 'red', constructor: 'blue', toString: 'green' });
});

test('CSV publishes independent batches for consumers that retain each chunk', () => {
  const parser = new CsvRowParser('data.csv', ',');
  const chunks = ['0,red\n1,', 'blue\n2', ',green'];
  const batches = chunks.map((text) => parser.push(text));
  const last = parser.finish();
  assert.deepEqual(batches, [[['0', 'red']], [['1', 'blue']], []]);
  assert.deepEqual(last, [['2', 'green']]);
});
