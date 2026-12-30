import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

const file = { uri: 'memory://records', name: 'records', relativePath: 'records', modifiedAt: '2025-01-01T00:00:00Z' };
const config = (format, reader_options = {}) => ({ streams: [{ name: 'items', format, globs: ['*'], reader_options }] });
function source(body = '{"id":1}\n', files = [file]) {
  return new FileBasedSource({ reader: { async *listFiles() { yield* files; },
    async *openFile() { yield Buffer.from(body); } } });
}

test('validates reader options before opening files', async () => {
  const cases = [
    ['csv', { delimiter: '"' }, /delimiter/u], ['csv', { delimiter: 'ab' }, /delimiter/u],
    ['csv', { encoding: 1 }, /encoding/u], ['csv', { quote_char: '\n' }, /quote_char/u],
    ['csv', { escape_char: '' }, /escape_char/u], ['csv', { double_quote: 1 }, /double_quote/u],
    ['csv', { strings_can_be_null: 'yes' }, /strings_can_be_null/u],
    ['csv', { ignore_errors_on_fields_mismatch: 1 }, /ignore_errors_on_fields_mismatch/u],
    ['csv', { skip_rows_before_header: -1 }, /skip_rows_before_header/u],
    ['csv', { skip_rows_after_header: 0.5 }, /skip_rows_after_header/u],
    ['csv', { has_header: 'true' }, /has_header/u], ['csv', { column_names: ['id', 'id'] }, /duplicates/u],
    ['csv', { null_values: [1] }, /null_values/u], ['jsonl', { encoding: 1 }, /encoding/u],
    ['json', { encoding: 1 }, /encoding/u], ['json', { encoding: 'not-an-encoding' }, /not supported/u],
    ['json', { items_path: 'data..rows' }, /dot-separated/u], ['json', { items_path: 1 }, /dot-separated/u],
    ['yaml', { encoding: 1 }, /encoding/u], ['yaml', { items_path: 'items.' }, /dot-separated/u],
    ['yaml', { encoding: 'not-an-encoding' }, /supported/u], ['avro', { anything: 1 }, /not supported/u],
    ['excel', { sheet_name: '' }, /sheet_name/u], ['excel', { header: -1 }, /header/u],
    ['excel', { skip_rows: -1 }, /skip_rows/u], ['excel', { names: [] }, /non-empty/u],
    ['excel', { columns: ['id', 'id'] }, /duplicates/u],
    ['feather', { columns: [] }, /non-empty/u], ['feather', { columns: ['id', 'id'] }, /duplicates/u],
    ['parquet', { columns: [' '] }, /non-empty/u], ['parquet', { columns: ['id', 'id'] }, /duplicates/u],
    ['fwf', { widths: [2], colspecs: [[0, 2]] }, /not both/u], ['fwf', { widths: [] }, /non-empty/u],
    ['fwf', { widths: [0] }, /widths/u], ['fwf', { colspecs: [] }, /non-empty/u],
    ['fwf', { colspecs: [[0]] }, /start and end/u], ['fwf', { colspecs: [[3, 2]] }, /end after/u],
    ['fwf', { colspecs: [[0, 3], [2, 4]] }, /non-overlapping/u],
    ['fwf', { names: ['id', 'id'] }, /unique/u], ['fwf', { header: -1 }, /header/u],
    ['fwf', { infer_nrows: 0 }, /infer_nrows/u], ['fwf', { skip_rows: -1 }, /skip_rows/u],
  ];
  const reader = new FileBasedSource({ reader: { async *listFiles() { assert.fail('Invalid options must not list files'); },
    async *openFile() { assert.fail('Invalid options must not open files'); } } });
  for (const [format, options, expected] of cases) {
    await assert.rejects(reader.discover(config(format, options)), expected, format + ' ' + JSON.stringify(options));
  }
});

test('validates file metadata and deduplicates repeated files', async () => {
  for (const [metadata, error] of [
    [{ ...file, uri: '' }, /invalid file metadata/u], [{ ...file, relativePath: '' }, /invalid file metadata/u],
    [{ ...file, modifiedAt: 'bad' }, /modifiedAt/u], [{ ...file, modifiedAtReliable: 'yes' }, /modifiedAtReliable/u],
    [{ ...file, version: 1 }, /version/u], [{ ...file, versionReliable: 'yes' }, /versionReliable/u],
    [{ ...file, sizeBytes: -1 }, /sizeBytes/u],
  ]) await assert.rejects(source(undefined, [metadata]).discover(config('jsonl')), error);
  assert.equal((await source(undefined, [file, file]).discover(config('jsonl'))).streams.length, 1);
});

test('preserves YAML scalar values and rejects cyclic aliases and invalid paths', async () => {
  const body = 'items:\n  - id: 9007199254740993\n    active: true\n    missing: null\n    ratio: .inf\n    binary: !!binary AP8=\n';
  const reader = source(body);
  const records = [];
  for await (const message of reader.read(config('yaml', { items_path: 'items' }), { streams: [{ stream: { name: 'items' },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  const { _ab_source_file_url, _ab_source_file_last_modified, ...record } = records[0];
  assert.deepEqual(record, { id: '9007199254740993', active: true, missing: null, ratio: null, binary: 'AP8=' });
  await assert.rejects(source('items: &items\n  - {id: 1, again: *items}\n').discover(config('yaml', { items_path: 'items' })), /cyclic alias/u);
  await assert.rejects(source('items: {id: 1}\n').discover(config('yaml', { items_path: 'items' })), /resolve to an array/u);
});
