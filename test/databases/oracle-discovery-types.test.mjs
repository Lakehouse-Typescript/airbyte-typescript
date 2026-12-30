import assert from 'node:assert/strict';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleSource } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' } };
const columns = [
  ['ID', 'NUMBER', 'N'], ['NAME', 'VARCHAR2', 'Y'], ['ACTIVE', 'BOOLEAN', 'Y'],
  ['RAW_VALUE', 'RAW', 'Y'], ['DATA', 'BLOB', 'Y'], ['FILE', 'BFILE', 'Y'],
  ['UPDATED', 'TIMESTAMP(9) WITH TIME ZONE', 'Y'], ['CREATED', 'DATE', 'Y'],
  ['DOCUMENT', 'JSON', 'Y'], ['NOTES', 'CLOB', 'Y'], ['SHORT', 'NCHAR', 'Y'],
];

function mockOracle(t) {
  const queries = [];
  const rows = [{ ID: '12345678901234567890', NAME: 'alpha' }, { ID: '2', NAME: 'beta' }];
  let closed = 0;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() { closed++; },
    async execute(sql, binds = {}, options) {
      if (sql.includes('FROM all_tables')) return { rows: [
        { OWNER: 'APP', RELATION_NAME: 'ITEMS', RELATION_KIND: 'TABLE' },
        { OWNER: 'APP', RELATION_NAME: 'SUMMARY', RELATION_KIND: 'VIEW' },
      ] };
      if (sql.includes('FROM all_tab_columns')) return { rows: (binds.table_name === 'ITEMS' ? columns
        : [['NAME', 'VARCHAR2', 'Y']]).map(([name, type, nullable], index) => ({
        COLUMN_NAME: name, DATA_TYPE: type, DATA_LENGTH: 30, NULLABLE: nullable, ORDINAL_POSITION: index + 1,
      })) };
      if (sql.includes('FROM all_constraints')) {
        assert.equal(binds.table_name, 'ITEMS');
        return { rows: [{ COLUMN_NAME: 'ID' }] };
      }
      if (sql.startsWith('ALTER SESSION')) return {};
      assert.equal(options.resultSet, true);
      const fetchType = (metadata) => options.fetchTypeHandler(metadata, [])?.type;
      for (const type of ['NUMBER', 'FLOAT', 'CLOB', 'NCLOB', 'LONG', 'LONG NVARCHAR']) {
        assert.equal(fetchType({ dbTypeName: type }), oracledb.DB_TYPE_VARCHAR);
      }
      for (const type of ['BLOB', 'BFILE']) assert.equal(fetchType({ dbType: { name: type } }), oracledb.DB_TYPE_RAW);
      assert.equal(fetchType({ dbTypeName: 'VARCHAR2' }), undefined);
      queries.push({ sql, binds });
      const bound = binds.cursor_value?.val;
      const aliases = [...sql.matchAll(/AS "(__AB_DATE_EXACT_\d+)"/gu)].map((match) => match[1]);
      const selected = (bound === undefined ? rows : rows.filter((row) => row.NAME >= bound))
        .map((row) => ({ ...row, ...Object.fromEntries(aliases.map((alias) => [alias, null])) }));
      let consumed = false;
      return { resultSet: {
        async getRows() { if (consumed) return []; consumed = true; return selected; },
        async close() { closed++; },
      } };
    },
  }));
  return { queries, rows, get closed() { return closed; } };
}

test('Oracle discovery describes column types, table keys and view capabilities', async (t) => {
  const db = mockOracle(t);
  const source = new OracleSource();
  const { streams } = await source.discover({ ...config, cursor_fields: { 'APP.ITEMS': 'updated' } });
  const [items, summary] = streams;
  assert.deepEqual(items.supported_sync_modes, ['full_refresh', 'incremental']);
  assert.deepEqual(items.default_cursor_field, ['UPDATED']);
  assert.deepEqual(items.source_defined_primary_key, [['ID']]);
  assert.deepEqual(items.json_schema.required, ['ID']);
  const properties = items.json_schema.properties;
  assert.deepEqual(properties.ID, { type: ['number', 'string'] });
  assert.deepEqual(properties.NAME, { type: 'string', maxLength: 30 });
  assert.deepEqual(properties.ACTIVE, { type: 'boolean' });
  for (const name of ['RAW_VALUE', 'DATA', 'FILE']) assert.equal(properties[name].contentEncoding, 'base64');
  for (const name of ['UPDATED', 'CREATED']) assert.equal(properties[name].format, 'date-time');
  assert.deepEqual(properties.DOCUMENT, {});
  assert.deepEqual(properties.NOTES, { type: 'string' });
  assert.deepEqual(properties.SHORT, { type: 'string', maxLength: 30 });
  assert.deepEqual(summary.supported_sync_modes, ['full_refresh']);
  assert.equal(summary.source_defined_primary_key, undefined);
  assert.equal(db.closed, 1);

  await assert.rejects(source.discover({ ...config, cursor_fields: { 'APP.ITEMS': 'DATA' } }), /must use a string, numeric, or date-time column/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'APP.ITEMS': 'MISSING' } }), /cursor column MISSING was not found/u);
  await assert.rejects(source.discover({ ...config, table_names: ['APP.MISSING'] }), /unavailable stream/u);
});

test('Oracle resumes text cursors with an inclusive bound and closes result sets', async (t) => {
  const db = mockOracle(t);
  const source = new OracleSource();
  const settings = { ...config, cursor_fields: { 'APP.ITEMS': 'NAME' }, checkpoint_interval: 1 };
  const catalog = { streams: [{ stream: { name: 'ITEMS', namespace: 'APP', json_schema: { type: 'object' } },
    sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['NAME'] }] };
  async function read(state) {
    const records = [];
    let checkpoint;
    for await (const message of source.read(settings, catalog, state ? [state] : undefined)) {
      if (message.type === 'RECORD') records.push(message.record.data);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  const first = await read();
  assert.equal(first.records[0].ID, '12345678901234567890');
  assert.equal(first.records[1].ID, 2);
  assert.equal(first.checkpoint.stream.stream_state.NAME, 'beta');
  db.rows.push({ ID: '3', NAME: 'gamma' });
  const resumed = await read(first.checkpoint);
  assert.deepEqual(resumed.records.map((row) => row.NAME), ['beta', 'gamma']);
  assert.match(db.queries[1].sql, /ab_source\."NAME" >= :cursor_value OR ab_source\."NAME" IS NULL/u);
  assert.equal(db.queries[1].binds.cursor_value.val, 'beta');
  assert.equal(db.queries[1].binds.cursor_value.type, oracledb.DB_TYPE_VARCHAR);
  assert.equal(db.closed, 4);
  db.rows.push({ ID: '4', NAME: null });
  await assert.rejects(read(), /cursor.*non-null/u);
  assert.equal(db.closed, 6);
});
