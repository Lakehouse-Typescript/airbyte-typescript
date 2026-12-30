import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleSource } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' },
  cursor_fields: { 'APP.ITEMS': 'UPDATED_AT' }, checkpoint_interval: 1 };
const catalog = { streams: [{
  stream: { name: 'ITEMS', namespace: 'APP', json_schema: { type: 'object' } },
  sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['UPDATED_AT'],
}] };
const values = [
  '2026-12-15T10:00:00.123456787Z',
  '2026-12-15T10:00:00.123456788Z',
  '2026-12-15T10:00:00.123456789Z',
];

function mockOracle(t, type) {
  const queries = [];
  const rows = values.slice(0, 2).map((value, index) => ({ ID: index + 1, value }));
  const sessions = new Set();
  t.mock.method(oracledb, 'getConnection', async () => ({
    close: async () => {},
    async execute(sql, binds) {
      if (sql.startsWith('ALTER SESSION')) {
        assert.ok([
          "ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'",
          "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
          "ALTER SESSION SET TIME_ZONE = '+00:00'",
        ].includes(sql));
        sessions.add(sql);
        return {};
      }
      if (sql.includes('FROM all_tables')) {
        return { rows: [{ OWNER: 'APP', RELATION_NAME: 'ITEMS', RELATION_KIND: 'TABLE' }] };
      }
      if (sql.includes('FROM all_tab_columns')) {
        return { rows: [
          { COLUMN_NAME: 'ID', DATA_TYPE: 'NUMBER', DATA_LENGTH: 22, DATA_PRECISION: 10, DATA_SCALE: 0,
            NULLABLE: 'N', ORDINAL_POSITION: 1 },
          { COLUMN_NAME: 'UPDATED_AT', DATA_TYPE: type, DATA_LENGTH: 11, DATA_PRECISION: null, DATA_SCALE: 9,
            NULLABLE: 'Y', ORDINAL_POSITION: 2 },
        ] };
      }
      queries.push({ sql, binds });
      assert.ok(sessions.has("ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'"));
      assert.ok(sessions.has("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'"));
      if (type.includes('LOCAL TIME ZONE')) assert.ok(sessions.has("ALTER SESSION SET TIME_ZONE = '+00:00'"));
      assert.match(sql, /SELECT ab_source\.\*, CASE WHEN ab_source\."UPDATED_AT" IS NULL/u);
      assert.match(sql, /TO_CHAR\(.*'HH24:MI:SS\.FF9'\)/u);
      assert.match(sql, /ORDER BY ab_source\."UPDATED_AT" ASC NULLS FIRST/u);
      const alias = /AS "(__AB_CURSOR_EXACT_\d+)"/u.exec(sql)?.[1];
      assert.ok(alias);
      const bound = binds.cursor_value?.val;
      if (bound !== undefined) {
        assert.equal(binds.cursor_value.type, oracledb.DB_TYPE_VARCHAR);
        assert.match(sql, /TO_TIMESTAMP\(REPLACE/u);
        assert.equal(sql.includes('FROM_TZ('), type.includes('TIME ZONE'));
      }
      assert.equal(sql.includes('SYS_EXTRACT_UTC('), type.includes('TIME ZONE'));
      const selected = rows.filter((row) => bound === undefined || row.value === null || row.value >= bound)
        .map((row) => ({ ID: row.ID, UPDATED_AT: row.value === null ? null : new Date(values[0]), [alias]: row.value }));
      let consumed = false;
      return { resultSet: {
        async getRows() { if (consumed) return []; consumed = true; return selected; },
        async close() {},
      } };
    },
  }));
  return { queries, rows };
}

async function read(state) {
  const records = [];
  let checkpoint;
  for await (const message of new OracleSource().read(config, catalog, state ? [state] : undefined)) {
    if (message.type === 'RECORD') records.push(message.record.data);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  return { records, checkpoint };
}

for (const type of ['DATE', 'TIMESTAMP(9)', 'TIMESTAMP(9) WITH TIME ZONE', 'TIMESTAMP(9) WITH LOCAL TIME ZONE']) {
  test('Oracle preserves ' + type + ' cursor precision', async (t) => {
    const { queries, rows } = mockOracle(t, type);
    const legacy = { type: 'STREAM', stream: {
      stream_descriptor: { name: 'ITEMS', namespace: 'APP' }, stream_state: { UPDATED_AT: '2026-12-15T10:00:00.123Z' },
    } };
    const first = await read(legacy);
    assert.deepEqual(first.records.map((row) => row.UPDATED_AT), values.slice(0, 2));
    assert.deepEqual(Object.keys(queries[0].binds), []);
    assert.equal(first.checkpoint.stream.stream_state.UPDATED_AT, values[1]);
    assert.ok(first.records.every((row) => Object.keys(row).every((key) => !key.startsWith('__AB_'))));
    rows.push({ ID: 3, value: values[2] });
    const second = await read(first.checkpoint);
    assert.deepEqual(second.records.map((row) => row.UPDATED_AT), values.slice(1));
    assert.equal(queries[1].binds.cursor_value.val, values[1]);
    assert.equal(second.checkpoint.stream.stream_state.UPDATED_AT, values[2]);
  });
}

test('Oracle rejects a NULL timestamp cursor on resume', async (t) => {
  const { rows } = mockOracle(t, 'TIMESTAMP(9)');
  const first = await read();
  rows.push({ ID: 3, value: null });
  await assert.rejects(read(first.checkpoint), /cursor.*non-null/u);
});

test('Oracle reports timestamps outside the supported UTC representation', async (t) => {
  const { rows } = mockOracle(t, 'TIMESTAMP(9)');
  rows.unshift({ ID: 0, value: '-0001-12-15T10:00:00.123456789Z' });
  await assert.rejects(read(), /supported UTC timestamp/u);
});

test('Oracle preserves native timestamp precision across syncs', {
  skip: !process.env.AIRBYTE_TEST_ORACLE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_ORACLE_URL);
  const username = decodeURIComponent(url.username);
  const password = decodeURIComponent(url.password);
  const service = decodeURIComponent(url.pathname.slice(1));
  const name = 'AB_CURSOR_' + randomUUID().replaceAll('-', '').slice(0, 16).toUpperCase();
  const owner = username.toUpperCase();
  const connection = await oracledb.getConnection({
    user: username, password, connectString: url.hostname + ':' + (url.port || 1521) + '/' + service,
  });
  const settings = { host: url.hostname, port: Number(url.port || 1521), username, password, service_name: service,
    encryption: { encryption_method: 'unencrypted' } };
  const numbers = [
    '12345678901234567890.123456789012345677', '12345678901234567890.123456789012345678',
    '12345678901234567890.123456789012345679',
  ];
  async function insert(index) {
    const fraction = '12345678' + (index + 7);
    const local = '2026-12-15 10:00:00.' + fraction;
    const zoned = '2026-12-15 12:00:00.' + fraction + ' +02:00';
    await connection.execute(
      'INSERT INTO ' + name + " VALUES (" + (index + 1) + ", TIMESTAMP '" + local
      + "', TIMESTAMP '" + zoned + "', TIMESTAMP '" + zoned + "', " + numbers[index] + ")",
      [], { autoCommit: true },
    );
  }
  async function sync(field, state) {
    const records = [];
    let checkpoint;
    const config = { ...settings, cursor_fields: { [owner + '.' + name]: field }, checkpoint_interval: 1 };
    const catalog = { streams: [{
      stream: { name, namespace: owner, json_schema: { type: 'object' } },
      sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: [field],
    }] };
    for await (const message of new OracleSource().read(config, catalog, state ? [state] : undefined)) {
      if (message.type === 'RECORD') records.push(message.record.data);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    return { records, checkpoint };
  }
  let created = false;
  try {
    await connection.execute('CREATE TABLE ' + name + ' (ID NUMBER, TS TIMESTAMP(9), TZ TIMESTAMP(9) WITH TIME ZONE,'
      + ' LTZ TIMESTAMP(9) WITH LOCAL TIME ZONE, N NUMBER(38,18))');
    created = true;
    await insert(0);
    await insert(1);
    const checkpoints = {};
    for (const field of ['TS', 'TZ', 'LTZ', 'N']) {
      const result = await sync(field);
      assert.deepEqual(result.records.map((row) => row[field]), (field === 'N' ? numbers : values).slice(0, 2));
      checkpoints[field] = result.checkpoint;
    }
    await insert(2);
    for (const field of ['TS', 'TZ', 'LTZ', 'N']) {
      assert.deepEqual((await sync(field, checkpoints[field])).records.map((row) => row[field]),
        (field === 'N' ? numbers : values).slice(1));
    }
  } finally {
    try { if (created) await connection.execute('DROP TABLE ' + name + ' PURGE'); } finally { await connection.close(); }
  }
});

for (const type of ['NUMBER', 'FLOAT', 'BINARY_FLOAT', 'BINARY_DOUBLE']) {
  test('Oracle preserves ' + type + ' cursor values and binds them as text', async (t) => {
    const binary = type.startsWith('BINARY_');
    const numeric = type === 'BINARY_FLOAT'
      ? [1, 2, 3].map((index) => String(Math.fround(1 + index * 2 ** -23)))
      : binary ? ['1.0000000000000002', '1.0000000000000004', '1.0000000000000007']
      : ['12345678901234567890.123456789012345677', '12345678901234567890.123456789012345678',
        '12345678901234567890.123456789012345679'];
    const rows = numeric.slice(0, 2);
    const queries = [];
    let sessionConfigured = false;
    t.mock.method(oracledb, 'getConnection', async () => ({
      close: async () => {},
      async execute(sql, binds) {
        if (sql.startsWith('ALTER SESSION')) {
          assert.equal(sql, "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
          sessionConfigured = true;
          return {};
        }
        if (sql.includes('FROM all_tables')) {
          return { rows: [{ OWNER: 'APP', RELATION_NAME: 'ITEMS', RELATION_KIND: 'TABLE' }] };
        }
        if (sql.includes('FROM all_tab_columns')) {
          return { rows: [{ COLUMN_NAME: 'UPDATED_AT', DATA_TYPE: type, DATA_LENGTH: 22, DATA_PRECISION: 38,
            DATA_SCALE: 18, NULLABLE: 'Y', ORDINAL_POSITION: 1 }] };
        }
        assert.ok(sessionConfigured);
        queries.push({ sql, binds });
        const bound = binds.cursor_value?.val;
        if (bound !== undefined) {
          assert.equal(binds.cursor_value.type, oracledb.DB_TYPE_VARCHAR);
          const fn = type === 'BINARY_FLOAT' ? 'TO_BINARY_FLOAT' : type === 'BINARY_DOUBLE' ? 'TO_BINARY_DOUBLE' : 'TO_NUMBER';
          assert.ok(sql.includes(fn + '(:cursor_value)'));
        }
        const start = bound === undefined ? 0 : rows.indexOf(bound);
        assert.ok(start >= 0);
        const selected = rows.slice(start).map((value) => ({ UPDATED_AT: binary ? Number(value) : value }));
        let consumed = false;
        return { resultSet: {
          async getRows() { if (consumed) return []; consumed = true; return selected; },
          async close() {},
        } };
      },
    }));
    const legacy = { type: 'STREAM', stream: {
      stream_descriptor: { name: 'ITEMS', namespace: 'APP' }, stream_state: { UPDATED_AT: 1 },
    } };
    const first = await read(legacy);
    assert.deepEqual(first.records.map((row) => row.UPDATED_AT), numeric.slice(0, 2));
    assert.equal(queries[0].binds.cursor_value, undefined);
    rows.push(numeric[2]);
    const second = await read(first.checkpoint);
    assert.deepEqual(second.records.map((row) => row.UPDATED_AT), numeric.slice(1));
    assert.equal(queries[1].binds.cursor_value.val, numeric[1]);
  });
}

test('Oracle emits binary floating-point special values as JSON strings', async (t) => {
  t.mock.method(oracledb, 'getConnection', async () => ({
    close: async () => {},
    async execute(sql) {
      if (sql.includes('FROM all_tables')) {
        return { rows: [{ OWNER: 'APP', RELATION_NAME: 'ITEMS', RELATION_KIND: 'TABLE' }] };
      }
      if (sql.includes('FROM all_tab_columns')) {
        return { rows: [{ COLUMN_NAME: 'UPDATED_AT', DATA_TYPE: 'BINARY_DOUBLE', DATA_LENGTH: 8,
          DATA_PRECISION: null, DATA_SCALE: null, NULLABLE: 'Y', ORDINAL_POSITION: 1 }] };
      }
      let consumed = false;
      return { resultSet: {
        async getRows() {
          if (consumed) return [];
          consumed = true;
          return [Infinity, -Infinity, NaN, 1.5].map((value) => ({ UPDATED_AT: value }));
        },
        async close() {},
      } };
    },
  }));
  const records = [];
  const full = { streams: [{ ...catalog.streams[0], sync_mode: 'full_refresh' }] };
  for await (const message of new OracleSource().read(config, full)) {
    if (message.type === 'RECORD') records.push(message.record.data.UPDATED_AT);
  }
  assert.deepEqual(records, ['Infinity', '-Infinity', 'NaN', 1.5]);
  assert.deepEqual(JSON.parse(JSON.stringify(records)), records);
});
