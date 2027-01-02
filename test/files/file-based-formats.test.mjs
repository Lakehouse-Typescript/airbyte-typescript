import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import {
  field, list, struct, timestamp,
  tableFromArrays, tableToIPC, vectorFromArray,
} from 'arrow-typescript';
import avro from 'avsc';
import { writeParquet, writeParquetStream } from 'parquet-typescript';
import { encodeVariant } from 'parquet-typescript/variant';
import { encodeParquetColumns } from 'parquet-typescript/write';
import xlsx from 'node-xlsx';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

async function avroFile(rows) {
  const encoder = new avro.streams.BlockEncoder({ type: 'record', name: 'Item', fields: [
    { name: 'id', type: 'int' }, { name: 'name', type: 'string' },
  ] });
  for (const row of rows) encoder.write(row);
  encoder.end();
  const chunks = [];
  for await (const chunk of encoder) chunks.push(chunk);
  return Buffer.concat(chunks);
}

function fixture(format, bytes, options = {}, extra = {}) {
  const data = Buffer.from(bytes);
  const file = { uri: `memory://data.${format}`, name: `data.${format}`, relativePath: `data.${format}`,
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: data.length, version: '1' };
  const reader = {
    async *listFiles() { yield file; },
    async *openFile() {
      for (let index = 0; index < data.length; index += 11) yield data.subarray(index, index + 11);
    },
    async readFileRange(_config, _file, start, end) { return data.subarray(start, end); },
  };
  const config = { streams: [{ name: 'items', format, globs: ['*'], reader_options: options }], ...extra };
  return { source: new FileBasedSource({ reader }), config };
}

async function read(source, config, state) {
  const rows = [];
  const checkpoints = [];
  for await (const message of source.read(config, { streams: [{ stream: { name: 'items' },
    sync_mode: 'incremental', destination_sync_mode: 'append' }] }, state)) {
    if (message.type === 'RECORD') {
      const { _ab_source_file_url, _ab_source_file_last_modified, ...record } = message.record.data;
      assert.ok(_ab_source_file_url);
      assert.ok(_ab_source_file_last_modified);
      rows.push(record);
    }
    if (message.type === 'STATE') checkpoints.push(message.state);
  }
  return { rows, checkpoints };
}

const rows = [{ id: 1, name: 'A01' }, { id: 2, name: 'B02' }];
const cases = [
  ['jsonl', '{"id":1,"name":"A01"}\n\n{"id":2,"name":"B02"}', {}],
  ['json', '{"data":{"rows":[{"id":1,"name":"A01"},{"id":2,"name":"B02"}]}}', { items_path: 'data.rows' }],
  ['yaml', 'items:\n  - id: 1\n    name: A01\n  - id: 2\n    name: B02\n', { items_path: 'items' }],
  ['fwf', '1    A01  \n2    B02  \n', { widths: [5, 5], names: ['id', 'name'] },
    rows],
  ['csv', 'skip\nid;name\nignore;row\n1;"A01"\n2;B02\n', {
    delimiter: ';', skip_rows_before_header: 1, skip_rows_after_header: 1,
  }, [{ id: '1', name: 'A01' }, { id: '2', name: 'B02' }]],
  ['jsonl', gzipSync(Buffer.from('{"id":1,"name":"A01"}\n{"id":2,"name":"B02"}\n')), { compression: 'gzip' }],
];

for (const [index, [format, bytes, options, expected = rows]] of cases.entries()) {
  test(`discovers and resumes ${format} input ${index}`, async () => {
    const { source, config } = fixture(format, bytes, options);
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    const catalog = await source.discover(config);
    assert.ok(catalog.streams[0].json_schema.properties.name);
    const first = await read(source, config);
    assert.deepEqual(first.rows, expected);
    assert.ok(first.checkpoints.length);
    assert.deepEqual((await read(source, config, first.checkpoints)).rows, []);
  });
}

test('reads binary Avro, Excel, Feather and Parquet files with schema inference', async () => {
  const buffers = [
    ['avro', await avroFile(rows), {}],
    ['excel', xlsx.build([{ name: 'Data', data: [['id', 'name'], [1, 'A01'], [2, 'B02']] }]), { sheet_name: 'Data' }],
    ['feather', tableToIPC(tableFromArrays({ id: [1, 2], name: ['A01', 'B02'] }), 'file'), { columns: ['name', 'id'] }],
    ['parquet', writeParquet([{ name: 'id', type: 'int' }, { name: 'name', type: 'string' }], rows),
      { columns: ['name', 'id'] }],
  ];
  for (const [format, bytes, options] of buffers) {
    const { source, config } = fixture(format, bytes, options);
    const status = await source.check(config);
    assert.equal(status.status, 'SUCCEEDED', `${format}: ${status.message ?? ''}`);
    const catalog = await source.discover(config);
    assert.ok(catalog.streams[0].json_schema.properties.id, format);
    assert.deepEqual((await read(source, config)).rows, rows, format);
  }
});

test('preserves nested Feather values and large integers, and types empty files', async () => {
  const fields = [
    ['id', 'int64', [1n, 9007199254740993n, null]],
    ['active', 'bool', [true, false, null]],
    ['timestamp', timestamp('ms'), [BigInt(Date.parse('2025-01-01Z')), BigInt(Date.parse('2025-02-01Z')), null]],
    ['binary', 'binary', [new Uint8Array([0, 255]), new Uint8Array([1]), null]],
    ['tags', list('utf8'), [['a', 'b'], [], null]],
    ['detail', struct([field('name', 'utf8', true), field('count', 'int32', true)]),
      [{ name: 'A01', count: 2 }, { name: 'B02', count: 3 }, null]],
  ];
  const table = (empty) => tableFromArrays(Object.fromEntries(fields.map(([name, type, values]) =>
    [name, vectorFromArray(empty ? [] : values, type)])));
  const populated = fixture('feather', tableToIPC(table(false), 'file'));
  const { rows: records } = await read(populated.source, populated.config);
  assert.deepEqual(records, [
    { id: 1, active: true, timestamp: 1735689600000, binary: 'AP8=', tags: ['a', 'b'], detail: { name: 'A01', count: 2 } },
    { id: '9007199254740993', active: false, timestamp: 1738368000000, binary: 'AQ==', tags: [], detail: { name: 'B02', count: 3 } },
    { id: null, active: null, timestamp: null, binary: null, tags: null, detail: null },
  ]);
  const empty = fixture('feather', tableToIPC(table(true), 'file'));
  const properties = (await empty.source.discover(empty.config)).streams[0].json_schema.properties;
  assert.deepEqual(properties.id.type, ['integer', 'string', 'null']);
  assert.deepEqual(properties.active.type, ['boolean', 'null']);
  assert.deepEqual(properties.timestamp, { type: ['number', 'null'] });
  assert.deepEqual(properties.tags.type, ['array', 'null']);
  assert.deepEqual(properties.detail.type, ['object', 'null']);
  assert.deepEqual((await read(empty.source, empty.config)).rows, []);
});

test('reads nested Parquet values and Excel headers with selected columns', async () => {
  const { bytes } = encodeParquetColumns({
    schema: [
      { name: 'table', num_children: 3 },
      { name: 'id', type: 'INT64', repetition_type: 'REQUIRED' },
      { name: 'timestamp', type: 'INT64', repetition_type: 'REQUIRED', converted_type: 'TIMESTAMP_MILLIS' },
      { name: 'detail', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED', logical_type: { type: 'JSON' } },
    ],
    columns: [
      { name: 'id', data: [1n, 9007199254740993n] },
      { name: 'timestamp', data: [1735689600000n, 1738368000000n] },
      { name: 'detail', data: [Buffer.from('{"label":"A01","tags":["a","b"]}'), Buffer.from('{"label":"B02","tags":[]}')] },
    ],
  });
  const parquet = fixture('parquet', bytes);
  assert.deepEqual((await read(parquet.source, parquet.config)).rows, [
    { id: 1, timestamp: '2025-01-01T00:00:00.000Z', detail: { label: 'A01', tags: ['a', 'b'] } },
    { id: '9007199254740993', timestamp: '2025-02-01T00:00:00.000Z', detail: { label: 'B02', tags: [] } },
  ]);
  const excel = fixture('excel', xlsx.build([{ name: 'Data', data: [
    ['ignored'], ['id', 'id', null, 'active'], [1, 'A', 'x', true], [2, 'B', 'y', false],
  ] }]), { sheet_name: 'Data', skip_rows: 1, columns: ['id.1', 'active'] });
  assert.deepEqual((await read(excel.source, excel.config)).rows, [{ 'id.1': 'A', active: true }, { 'id.1': 'B', active: false }]);
  const noHeader = fixture('excel', xlsx.build([{ name: 'Data', data: [[1, 'A'], [2, 'B']] }]),
    { header: null, names: ['id', 'name'] });
  assert.deepEqual((await read(noHeader.source, noHeader.config)).rows, rows.map(({ id, name }, index) =>
    ({ id, name: index === 0 ? 'A' : 'B' })));
});

test('preserves Excel dates and infers columns from a header-only sheet', async () => {
  const date = new Date('2025-01-01T12:34:56.000Z');
  const excel = fixture('excel', xlsx.build([{ name: 'Data', data: [
    ['id', 'when', 'active'], [1, date, true], [2, null, false],
  ] }]), { sheet_name: 'Data' });
  assert.deepEqual((await read(excel.source, excel.config)).rows, [
    { id: 1, when: date.toISOString(), active: true }, { id: 2, when: null, active: false },
  ]);

  const headerOnly = fixture('excel', xlsx.build([{ name: 'Data', data: [['id', 'name']] }]), { sheet_name: 'Data' });
  const properties = (await headerOnly.source.discover(headerOnly.config)).streams[0].json_schema.properties;
  assert.deepEqual(properties.id.type, ['string', 'null']);
  assert.deepEqual(properties.name.type, ['string', 'null']);
  assert.deepEqual((await read(headerOnly.source, headerOnly.config)).rows, []);

  const overflow = fixture('excel', xlsx.build([{ name: 'Data', data: [['id'], [1]] }]), {
    skip_rows: Number.MAX_SAFE_INTEGER, header: 1,
  });
  await assert.rejects(overflow.source.discover(overflow.config), /exceed the supported row range/u);
});

test('reports malformed files and invalid format options', async () => {
  for (const [format, bytes, options, message] of [
    ['csv', 'a,b\n1,2,3\n', {}, /columns|fields|values/iu],
    ['jsonl', '{"id":1}\nnot json\n', {}, /Invalid JSON/u],
    ['json', '{"data":{}}', { items_path: 'data.missing' }, /resolve to an array/u],
    ['yaml', 'items: [\n', {}, /YAML/u],
    ['fwf', '1234', { widths: [2, 2], colspecs: [[0, 2]] }, /widths or colspecs/u],
    ['excel', 'invalid', { sheet_name: -1 }, /sheet_name/u],
    ['parquet', 'invalid', { columns: ['x', 'x'] }, /duplicates/u],
    ['feather', 'invalid', { columns: ['x', 'x'] }, /duplicates/u],
    ['avro', 'invalid', { unsupported: true }, /reader_options/u],
  ]) {
    const { source, config } = fixture(format, bytes, options);
    const status = await source.check(config);
    if (status.status === 'FAILED') assert.match(status.message, message, format);
    else await assert.rejects(read(source, config), message, format);
  }
  const limited = fixture('jsonl', gzipSync(Buffer.from('{"text":"long enough"}\n')), {
    compression: 'gzip', max_uncompressed_size_bytes: 5,
  });
  assert.match((await limited.source.check(limited.config)).message, /size|limit/iu);
});

test('Excel reports missing sheets, selected columns and oversized rows', async () => {
  const bytes = xlsx.build([{ name: 'Data', data: [['id'], [1, 'extra']] }]);
  for (const [options, expected] of [
    [{ sheet_name: 'Missing' }, /configured sheet Missing/u],
    [{ columns: ['missing'] }, /unknown columns.*missing/u],
    [{ names: ['id'] }, /more values than its 1 columns/u],
  ]) {
    const { source, config } = fixture('excel', bytes, options);
    const status = await source.check(config);
    assert.equal(status.status, 'FAILED');
    assert.match(status.message, expected);
  }
  const unnamed = fixture('excel', xlsx.build([{ name: 'Data', data: [[1, 'A01'], [2, 'B02']] }]), { header: null });
  assert.deepEqual((await read(unnamed.source, unnamed.config)).rows, [
    { column_1: 1, column_2: 'A01' }, { column_1: 2, column_2: 'B02' },
  ]);
});

test('projects Parquet row groups and preserves nested dates, binary, decimals and VARIANT', async () => {
  const schema = [
    { name: 'unused', type: 'string' },
    { name: 'detail', type: { type: 'struct', fields: [
      { name: 'days', type: { type: 'list', element: 'date' } },
      { name: 'instants', type: { type: 'map', key: 'string', value: 'timestamp_ns' } },
      { name: 'bytes', type: 'binary' },
      { name: 'price', type: 'decimal(18,2)' },
    ] } },
    { name: 'data', type: 'variant' },
  ];
  const records = [
    { unused: 'ignore', detail: { days: [-1, null], instants: new Map([['before', -1n]]),
      bytes: Buffer.from([0, 255]), price: '90071992547409.91' },
      data: encodeVariant({ id: 9007199254740993n, tags: ['a', null] }) },
    { unused: 'ignore', detail: null, data: null },
  ];
  const bytes = Buffer.concat(await Array.fromAsync(writeParquetStream(schema, records, { batchRows: 1 })));
  const { source, config } = fixture('parquet', bytes, { columns: ['data', 'detail'] },
    { max_records_for_schema_inference: 1 });
  const catalog = await source.discover(config);
  assert.equal(catalog.streams[0].json_schema.properties.unused, undefined);
  assert.deepEqual((await read(source, config)).rows, [
    { detail: { days: ['1969-12-31T00:00:00.000Z', null], instants: { before: '1969-12-31T23:59:59.999Z' },
      bytes: 'AP8=', price: '90071992547409.91' }, data: { id: '9007199254740993', tags: ['a', null] } },
    { detail: null, data: null },
  ]);
});

test('Parquet projection reads only the requested remote data ranges', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }, { name: 'payload', type: 'binary' }],
    [{ id: 7, payload: new Uint8Array(1024 * 1024) }], { compression: 'uncompressed' });
  let fetched = 0;
  const source = new FileBasedSource({ reader: {
    async *listFiles() {
      yield { uri: 'memory://data.parquet', name: 'data.parquet', relativePath: 'data.parquet',
        modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length };
    },
    async openFile() { assert.fail('unexpected full file read'); },
    async readFileRange(_configuration, _file, start, end) {
      fetched += end - start;
      return bytes.subarray(start, end);
    },
  } });
  const config = { streams: [{ name: 'items', format: 'parquet', globs: ['*'], reader_options: { columns: ['id'] } }] };
  assert.deepEqual((await read(source, config)).rows, [{ id: 7 }]);
  assert.ok(fetched < bytes.length / 4, 'the 1 MiB payload stays remote');
});

test('Parquet falls back to full reads and rejects incomplete or changed ranges', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }, { id: 2 }]);
  let rangeReads = 0, fullReads = 0, mode = 'fallback';
  const file = { uri: 'memory://data.parquet', name: 'data.parquet', relativePath: 'data.parquet',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length };
  const reader = {
    async *listFiles() { yield file; },
    async *openFile() { fullReads++; yield bytes; },
    async readFileRange(_config, _file, start, end) {
      rangeReads++;
      if (mode === 'short') return bytes.subarray(start, Math.max(start, end - 1));
      return undefined;
    },
  };
  const source = new FileBasedSource({ reader });
  const config = { streams: [{ name: 'items', format: 'parquet', globs: ['*'] }] };
  assert.deepEqual((await read(source, config)).rows, [{ id: 1 }, { id: 2 }]);
  assert.ok(rangeReads > 0);
  assert.equal(fullReads, 1);
  mode = 'short';
  assert.match((await source.check(config)).message, /incomplete byte range/u);
  mode = 'fallback';
  file.sizeBytes++;
  assert.match((await source.check(config)).message, /changed size/u);
});

test('file transfer checks close the input after inspecting the first chunk', async () => {
  let opened = 0, closed = 0;
  const reader = {
    async *listFiles() { yield { uri: 'memory://file', name: 'file', relativePath: 'file', modifiedAt: '2025-01-01T00:00:00Z' }; },
    async *openFile() {
      opened++;
      try { yield Buffer.from('first'); yield Buffer.from('second'); } finally { closed++; }
    },
  };
  const source = new FileBasedSource({ reader });
  const config = { delivery_method: { delivery_type: 'use_file_transfer' },
    streams: [{ name: 'items', format: 'jsonl', globs: ['*'] }] };
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  assert.deepEqual([opened, closed], [1, 1]);
});

test('CSV discovery unions headers up to the sample limit and reads an unterminated final header', async () => {
  const contents = ['id\n1\n', 'id,email\n2,mail\n', 'id,phone'];
  const source = new FileBasedSource({ reader: {
    async *listFiles() {
      for (const [i, text] of contents.entries()) {
        const name = i + '.csv';
        yield { name, uri: 'memory://' + name, relativePath: name, sizeBytes: text.length,
          modifiedAt: '2025-01-01T00:00:00.000Z', version: '1' };
      }
    },
    async *openFile(_, file) { yield Buffer.from(contents[parseInt(file.name, 10)]); },
  } });
  for (const limit of [1, 2, 3]) {
    const catalog = await source.discover({ streams: [{ name: 'items', format: 'csv', globs: ['*'] }],
      max_files_for_schema_discovery: limit });
    const fields = Object.keys(catalog.streams[0].json_schema.properties).filter(key => !key.startsWith('_ab_'));
    assert.deepEqual(fields, ['id', 'email', 'phone'].slice(0, limit));
  }
});
