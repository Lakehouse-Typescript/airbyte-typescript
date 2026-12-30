import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleDestination, OracleSource } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' } };
const decimal = '12345678901234567890.123456789012345678';
const timestamp = '2026-12-15T10:00:00.123456789Z';
const properties = {
  ID: { type: ['number', 'string'] },
  AT: { type: 'string', format: 'date-time' },
  DAY: { type: 'string', format: 'date' },
  NOTE: { type: 'string' },
};

function configured(mode = 'append') {
  return { stream: { name: 'ITEMS', namespace: 'APP', json_schema: { type: 'object', properties: {
    ...properties, ...(mode === 'append_dedup' ? {
      _ab_cdc_deleted_at: { type: ['null', 'string'] }, _ab_cdc_truncate: { type: 'boolean' },
    } : {}),
  } } }, sync_mode: 'incremental', destination_sync_mode: mode,
  ...(mode === 'append_dedup' ? { primary_key: [['ID']] } : {}) };
}

function mockDestination(t, columns) {
  const calls = [];
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() {},
    async commit() {},
    async rollback() {},
    async execute(sql, binds, options) {
      calls.push({ sql, binds, options });
      if (sql.includes('FROM all_tables')) return { rows: columns ? [{ TABLE_NAME: 'ITEMS' }] : [] };
      if (sql.includes('FROM all_tab_columns')) return { rows: columns ?? [] };
      if (sql.includes('FROM all_indexes')) return { rows: [{ INDEX_NAME: 'PK', COLUMN_NAME: 'ID' }] };
      return {};
    },
    async executeMany(sql, binds, options) { calls.push({ sql, binds, options }); },
  }));
  return calls;
}

async function* records(data) {
  for (const row of data) {
    yield { type: 'RECORD', record: { stream: 'ITEMS', namespace: 'APP', data: row, emitted_at: 1 } };
  }
}

async function write(mode, rows) {
  for await (const _state of new OracleDestination().write(config, { streams: [configured(mode)] }, records(rows))) {}
}

test('Oracle writes exact decimal and timestamp text through typed SQL conversions', async (t) => {
  const calls = mockDestination(t);
  await write('append', [
    { ID: decimal, AT: timestamp, DAY: '2024-02-29', NOTE: 'hello' },
    { ID: '-1.234e+20', AT: '2026-12-15T12:00:00.12+02:00', DAY: null, NOTE: null },
  ]);
  const ddl = calls.find(({ sql }) => sql.startsWith('CREATE TABLE')).sql;
  assert.match(ddl, /"AT" TIMESTAMP\(9\) WITH TIME ZONE/u);
  assert.match(ddl, /"DAY" TIMESTAMP\(9\) WITH TIME ZONE/u);
  assert.ok(calls.some(({ sql }) => sql === "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'"));
  assert.ok(calls.some(({ sql }) => sql === "ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'"));
  const batch = calls.find(({ sql }) => sql.startsWith('INSERT INTO'));
  assert.match(batch.sql, /VALUES \(TO_NUMBER\(:c0\), TO_TIMESTAMP_TZ\(:c1,/u);
  assert.equal(batch.options.bindDefs.c0.type, oracledb.DB_TYPE_VARCHAR);
  assert.equal(batch.options.bindDefs.c1.type, oracledb.DB_TYPE_VARCHAR);
  assert.equal(batch.binds[0].c0, decimal);
  assert.equal(batch.binds[0].c1, '2026-12-15T10:00:00.123456789+00:00');
  assert.equal(batch.binds[0].c2, '2024-02-29T00:00:00.000000000+00:00');
  assert.equal(batch.binds[1].c0, '-123400000000000000000');
  assert.equal(batch.binds[1].c1, '2026-12-15T12:00:00.120000000+02:00');
  assert.equal(batch.binds[1].c2, null);
});

test('Oracle uses the same exact conversions for upserts and CDC deletes', async (t) => {
  const calls = mockDestination(t);
  await write('append_dedup', [
    { ID: decimal, AT: timestamp, DAY: null, NOTE: 'one' },
    { ID: decimal, _ab_cdc_deleted_at: timestamp },
  ]);
  const merge = calls.find(({ sql }) => sql.startsWith('MERGE INTO'));
  assert.match(merge.sql, /TO_NUMBER\(:c0\) "ID"/u);
  assert.match(merge.sql, /TO_TIMESTAMP_TZ\(:c1,/u);
  assert.equal(merge.binds[0].c0, decimal);
  const deletion = calls.find(({ sql }) => sql.startsWith('DELETE FROM'));
  assert.match(deletion.sql, /"ID" = TO_NUMBER\(:key0\)/u);
  assert.equal(deletion.binds.key0.val, decimal);
  assert.equal(deletion.binds.key0.type, oracledb.DB_TYPE_VARCHAR);
});

test('Oracle checks existing numeric precision and scale before writing', async (t) => {
  const calls = mockDestination(t, [
    { COLUMN_NAME: 'ID', DATA_TYPE: 'NUMBER', DATA_PRECISION: 5, DATA_SCALE: 2 },
  ]);
  await write('append', [{ ID: '999.99' }, { ID: '-0.01' }, { ID: '0' }]);
  for (const value of ['1000', '0.001', '-999.999']) {
    await assert.rejects(write('append', [{ ID: value }]), /APP.ITEMS.ID cannot preserve/u);
  }
  assert.equal(calls.filter(({ sql }) => sql.startsWith('INSERT INTO')).length, 1);
});

test('Oracle checks negative and greater-than-precision numeric scales', async (t) => {
  let precision = 3;
  let scale = -2;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() {},
    async commit() {},
    async rollback() {},
    async execute(sql) {
      if (sql.includes('FROM all_tables')) return { rows: [{ TABLE_NAME: 'ITEMS' }] };
      if (sql.includes('FROM all_tab_columns')) return { rows: [
        { COLUMN_NAME: 'ID', DATA_TYPE: 'NUMBER', DATA_PRECISION: precision, DATA_SCALE: scale },
      ] };
      return {};
    },
    async executeMany() {},
  }));
  await write('append', [{ ID: '12300' }]);
  await assert.rejects(write('append', [{ ID: '12345' }]), /cannot preserve/u);
  precision = 3;
  scale = 5;
  await write('append', [{ ID: '.00123' }]);
  await assert.rejects(write('append', [{ ID: '.0123' }]), /cannot preserve/u);
});

test('Oracle checks existing timestamp precision and timezone type', async (t) => {
  const calls = mockDestination(t, [
    { COLUMN_NAME: 'AT', DATA_TYPE: 'TIMESTAMP(3) WITH TIME ZONE' },
  ]);
  await write('append', [{ AT: '2026-12-15T10:00:00.123000000Z' }]);
  await assert.rejects(write('append', [{ AT: timestamp }]), /APP.ITEMS.AT cannot preserve/u);
  assert.equal(calls.filter(({ sql }) => sql.startsWith('INSERT INTO')).length, 1);
});

test('Oracle rejects incompatible existing storage types', async (t) => {
  mockDestination(t, [
    { COLUMN_NAME: 'ID', DATA_TYPE: 'BINARY_DOUBLE' },
    { COLUMN_NAME: 'AT', DATA_TYPE: 'DATE' },
  ]);
  await assert.rejects(write('append', [{ ID: decimal }]), /APP.ITEMS.ID cannot preserve/u);
  await assert.rejects(write('append', [{ AT: timestamp }]), /APP.ITEMS.AT cannot preserve/u);
});

test('Oracle checks only primary keys for CDC deletes and skips values for truncates', async (t) => {
  const calls = mockDestination(t, [
    { COLUMN_NAME: 'ID', DATA_TYPE: 'NUMBER', DATA_PRECISION: 5, DATA_SCALE: 0 },
    { COLUMN_NAME: 'AT', DATA_TYPE: 'TIMESTAMP(3) WITH TIME ZONE' },
  ]);
  await write('append_dedup', [
    { ID: 1, AT: timestamp, _ab_cdc_deleted_at: timestamp },
    { AT: timestamp, _ab_cdc_truncate: true },
  ]);
  assert.equal(calls.filter(({ sql }) => sql.startsWith('DELETE FROM')).length, 2);
  await assert.rejects(write('append_dedup', [{ ID: '1.1', _ab_cdc_deleted_at: timestamp }]), /cannot preserve/u);
});

test('Oracle validates decimal range and precision at the storage boundaries', async (t) => {
  const calls = mockDestination(t);
  const large = '1234567890123456789012345678901234567890';
  await write('append', [{ ID: '1e-130' }, { ID: '9.99e125' }, { ID: large }]);
  const batch = calls.find(({ sql }) => sql.startsWith('INSERT INTO'));
  assert.equal(batch.binds[0].c0, '0.' + '0'.repeat(129) + '1');
  assert.equal(batch.binds[1].c0, '999' + '0'.repeat(123));
  assert.equal(batch.binds[2].c0, large);
  for (const value of ['1e-131', '1e126', '1.' + '2'.repeat(40)]) {
    await assert.rejects(write('append', [{ ID: value }]), /invalid numeric value/u);
  }
});

for (const [field, value] of [
  ['ID', 'NaN'], ['ID', '1.2.3'], ['ID', true],
  ['AT', '2026-02-30T12:00:00Z'], ['AT', '2026-12-15T25:00:00Z'],
  ['AT', '2026-12-15T10:00:00.1234567890Z'], ['AT', '2026-12-15T10:00:00+14:01'],
  ['DAY', '0000-01-01'],
]) {
  test('Oracle rejects an invalid ' + field + ' value ' + value, async (t) => {
    const calls = mockDestination(t);
    await assert.rejects(write('append', [{ ID: 1, AT: timestamp, DAY: null, [field]: value }]), /invalid (numeric|date-time) value/u);
    assert.equal(calls.some(({ sql }) => sql.startsWith('INSERT INTO')), false);
  });
}

test('Oracle reads every date and timestamp at database precision, including alias collisions', async (t) => {
  const sessions = [];
  let selection;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() {},
    async execute(sql) {
      if (sql.startsWith('ALTER SESSION')) { sessions.push(sql); return {}; }
      if (sql.includes('FROM all_tables')) return { rows: [{ OWNER: 'APP', RELATION_NAME: 'ITEMS', RELATION_KIND: 'TABLE' }] };
      if (sql.includes('FROM all_tab_columns')) return { rows: [
        ['ID', 'NUMBER'], ['AT', 'TIMESTAMP(9)'], ['ZONED', 'TIMESTAMP(9) WITH LOCAL TIME ZONE'],
        ['DAY', 'DATE'], ['__AB_DATE_EXACT_0', 'VARCHAR2'],
      ].map(([name, type], index) => ({ COLUMN_NAME: name, DATA_TYPE: type, DATA_LENGTH: 20,
        DATA_PRECISION: null, DATA_SCALE: null, NULLABLE: 'Y', ORDINAL_POSITION: index + 1 })) };
      selection = sql;
      const aliases = [...sql.matchAll(/AS "(__AB_DATE_EXACT_\d+)"/gu)].map((match) => match[1]);
      assert.equal(new Set(aliases).size, 3);
      assert.equal(aliases.includes('__AB_DATE_EXACT_0'), false);
      let consumed = false;
      return { resultSet: {
        async getRows() {
          if (consumed) return [];
          consumed = true;
          return [{ ID: decimal, AT: new Date(timestamp), ZONED: new Date(timestamp), DAY: new Date(timestamp),
            __AB_DATE_EXACT_0: 'kept', [aliases[0]]: timestamp, [aliases[1]]: timestamp,
            [aliases[2]]: '2026-12-15T00:00:00.000000000Z' }];
        },
        async close() {},
      } };
    },
  }));
  const messages = [];
  const catalog = { streams: [{ ...configured(), sync_mode: 'full_refresh' }] };
  for await (const message of new OracleSource().read(config, catalog)) messages.push(message);
  const row = messages.find((message) => message.type === 'RECORD').record.data;
  assert.deepEqual(row, { ID: decimal, AT: timestamp, ZONED: timestamp,
    DAY: '2026-12-15T00:00:00.000000000Z', __AB_DATE_EXACT_0: 'kept' });
  assert.match(selection, /SYS_EXTRACT_UTC\(CAST\(ab_source\."ZONED" AS TIMESTAMP\(9\) WITH TIME ZONE\)\)/u);
  assert.match(selection, /CAST\(ab_source\."DAY" AS TIMESTAMP\(9\)\)/u);
  assert.deepEqual(sessions, ["ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'",
    "ALTER SESSION SET TIME_ZONE = '+00:00'", "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'"]);
});

test('Oracle round-trips exact decimals and noncursor timestamps on a live database', {
  skip: !process.env.AIRBYTE_TEST_ORACLE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_ORACLE_URL);
  const username = decodeURIComponent(url.username);
  const password = decodeURIComponent(url.password);
  const service = decodeURIComponent(url.pathname.slice(1));
  const suffix = randomUUID().replaceAll('-', '').slice(0, 16).toUpperCase();
  const sourceName = 'AB_VALUES_' + suffix;
  const targetName = 'AB_RESULT_' + suffix;
  const settings = { host: url.hostname, port: Number(url.port || 1521), username, password,
    service_name: service, encryption: { encryption_method: 'unencrypted' } };
  const connection = await oracledb.getConnection({ user: username, password,
    connectString: url.hostname + ':' + (url.port || 1521) + '/' + service });
  const source = new OracleSource();
  let created = false;
  try {
    await connection.execute('CREATE TABLE ' + sourceName
      + ' (ID NUMBER(38,18), AT TIMESTAMP(9) WITH TIME ZONE, LOCAL_TS TIMESTAMP(9), DAY DATE)');
    created = true;
    await connection.execute('INSERT INTO ' + sourceName
      + " VALUES (" + decimal + ", TIMESTAMP '2026-12-15 12:00:00.123456789 +02:00',"
      + " TIMESTAMP '2026-12-15 11:00:00.987654321', DATE '2024-02-29')", [], { autoCommit: true });
    const sourceConfig = { ...settings, table_names: [username.toUpperCase() + '.' + sourceName] };
    const catalog = await source.discover(sourceConfig);
    const stream = catalog.streams.find((entry) => entry.name === sourceName);
    assert.ok(stream);
    const configuredStream = { stream, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite',
      destination_object_name: targetName };
    for await (const _state of new OracleDestination().write(settings, { streams: [configuredStream] },
      source.read(sourceConfig, { streams: [configuredStream] }))) {}
    const targetConfig = { ...settings, table_names: [username.toUpperCase() + '.' + targetName] };
    const targetStream = (await source.discover(targetConfig)).streams.find((entry) => entry.name === targetName);
    assert.ok(targetStream);
    const rows = [];
    for await (const message of source.read(targetConfig, { streams: [{ ...configuredStream, stream: targetStream }] })) {
      if (message.type === 'RECORD') rows.push(message.record.data);
    }
    assert.deepEqual(rows, [{ ID: decimal, AT: timestamp, LOCAL_TS: '2026-12-15T11:00:00.987654321Z',
      DAY: '2024-02-29T00:00:00.000000000Z' }]);
  } finally {
    try {
      try { await connection.execute('DROP TABLE ' + targetName + ' PURGE'); }
      catch (error) { if (error.code !== 'ORA-00942') throw error; }
      if (created) await connection.execute('DROP TABLE ' + sourceName + ' PURGE');
    } finally { await connection.close(); }
  }
});
