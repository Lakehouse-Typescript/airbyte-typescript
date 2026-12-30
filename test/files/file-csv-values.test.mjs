import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

function fixture(text, options = {}) {
  const bytes = Buffer.from(text);
  const file = { uri: 'memory://items.csv', name: 'items.csv', relativePath: 'items.csv',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length, version: '1' };
  let opened = 0, closed = 0;
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile() {
      opened++;
      try { for (let index = 0; index < bytes.length; index++) yield bytes.subarray(index, index + 1); }
      finally { closed++; }
    },
  } });
  return { source, config: { streams: [{ name: 'items', format: 'csv', globs: ['*'], reader_options: options }] },
    counts: () => ({ opened, closed }) };
}

async function read({ source, config }) {
  const records = [];
  for await (const message of source.read(config, { streams: [{ stream: { name: 'items' },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') {
      const { _ab_source_file_url, _ab_source_file_last_modified, ...record } = message.record.data;
      records.push(record);
    }
  }
  return records;
}

test('streams quoted CSV values, custom nulls and booleans across byte boundaries', async () => {
  const f = fixture("export\r\n\r\nid;active;note;empty\r\nignored;row;here;too\r\n1;Y;'café;one';NA\r\n2;N;'line 1\nline 2';\r\n3;?;plain\r\n4;Y;too;many;fields\r\n", {
    delimiter: ';', quote_char: "'", escape_char: '\\', double_quote: false,
    skip_rows_before_header: 1, skip_rows_after_header: 1, null_values: ['NA', ''],
    true_values: ['Y'], false_values: ['N'], ignore_errors_on_fields_mismatch: true,
  });
  const schema = (await f.source.discover(f.config)).streams[0].json_schema;
  assert.deepEqual(Object.keys(schema.properties), ['id', 'active', 'note', 'empty', '_ab_source_file_url', '_ab_source_file_last_modified']);
  assert.deepEqual(await read(f), [
    { id: '1', active: true, note: 'café;one', empty: null },
    { id: '2', active: false, note: 'line 1\nline 2', empty: null },
    { id: '3', active: '?', note: 'plain', empty: null },
  ]);
  assert.equal(f.counts().opened, f.counts().closed);
});

test('handles headerless CSV with and without named columns', async () => {
  const named = fixture('ignored\nY,NA\nN,\n', { has_header: false, column_names: ['active', 'value'],
    skip_rows_after_header: 1, strings_can_be_null: false, null_values: ['NA'], true_values: ['Y'], false_values: ['N'] });
  assert.deepEqual(await read(named), [{ active: true, value: 'NA' }, { active: false, value: '' }]);
  const generated = fixture('ignored\n1,2\n3,4', { has_header: false, skip_rows_after_header: 1 });
  const properties = (await generated.source.discover(generated.config)).streams[0].json_schema.properties;
  assert.ok(properties.column_1 && properties.column_2);
  assert.deepEqual(await read(generated), [{ column_1: '1', column_2: '2' }, { column_1: '3', column_2: '4' }]);
});

test('closes CSV inputs after malformed rows and supports escaped quotes', async () => {
  const escaped = fixture('name,value\n"a\\"b",one\n', { escape_char: '\\', double_quote: false });
  assert.deepEqual(await read(escaped), [{ name: 'a"b', value: 'one' }]);
  for (const [text, expected] of [
    ['a,b\n1,2,3\n', /more values/u], ['a,a\n1,2\n', /duplicate/u], ['a,b\n"unterminated', /unclosed quoted/iu],
  ]) {
    const f = fixture(text);
    await assert.rejects(read(f), expected);
    assert.equal(f.counts().opened, f.counts().closed);
  }
});
