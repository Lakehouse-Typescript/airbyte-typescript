import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleDestination, OracleSource } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' }, checkpoint_interval: 1 };

function mockOracle(t) {
  const tables = [
    { owner: 'APP', name: 'Mixed', columns: [['Mixed', 'NUMBER'], ['MIXED', 'VARCHAR2']],
      rows: [{ Mixed: '12', MIXED: '34' }] },
    { owner: 'APP', name: 'MIXED', columns: [['ID', 'VARCHAR2']], rows: [{ ID: 'other table' }] },
    { owner: 'App', name: 'Mixed', columns: [['ID', 'VARCHAR2']], rows: [{ ID: 'other schema' }] },
    { owner: 'APP', name: 'Solo', columns: [['ID', 'VARCHAR2']], rows: [] },
    { owner: 'APP', name: 'A.B', columns: [['ID', 'VARCHAR2']], rows: [{ ID: 'dotted table' }] },
    { owner: 'APP.A', name: 'B', columns: [['ID', 'VARCHAR2']], rows: [{ ID: 'dotted schema' }] },
    { owner: 'ß', name: 'UNICODE', columns: [['ID', 'VARCHAR2']], rows: [] },
  ];
  const queries = [];
  const quoted = (name) => '"' + name.replaceAll('"', '""') + '"';
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() {},
    async execute(sql, binds = {}) {
      if (sql.includes('FROM all_tables')) {
        assert.match(sql, /UPPER\(owner\) IN/u);
        assert.match(sql, /WHERE owner IN/u);
        const owners = Object.values(binds);
        const oracleUpper = (name) => name === 'ß' ? name : name.toUpperCase();
        return { rows: tables.filter((table) => owners.includes(table.owner) || owners.includes(oracleUpper(table.owner))).map((table) => ({
          OWNER: table.owner, RELATION_NAME: table.name, RELATION_KIND: 'TABLE',
        })) };
      }
      if (sql.includes('FROM all_tab_columns')) {
        const table = tables.find((entry) => entry.owner === binds.owner && entry.name === binds.table_name);
        assert.ok(table);
        return { rows: table.columns.map(([name, type], index) => ({ COLUMN_NAME: name, DATA_TYPE: type,
          DATA_LENGTH: 30, DATA_PRECISION: null, DATA_SCALE: null, NULLABLE: 'Y', ORDINAL_POSITION: index + 1 })) };
      }
      if (sql.includes('FROM all_constraints')) return { rows: [] };
      if (sql.startsWith('ALTER SESSION')) return {};
      const table = tables.find((entry) => sql.includes(quoted(entry.owner) + '.' + quoted(entry.name)));
      assert.ok(table, sql);
      queries.push({ sql, binds });
      const cursor = binds.cursor_value?.val;
      const rows = table.rows.filter((row) => cursor === undefined || Number(row.Mixed) >= Number(cursor));
      let consumed = false;
      return { resultSet: {
        async getRows() { if (consumed) return []; consumed = true; return rows; },
        async close() {},
      } };
    },
  }));
  return { tables, queries };
}

async function read(source, settings, streams, state) {
  const messages = [];
  for await (const message of source.read(settings, { streams }, state ? [state] : undefined)) messages.push(message);
  return messages;
}

function configured(name, namespace, cursor) {
  return { stream: { name, namespace, json_schema: { type: 'object' } },
    sync_mode: cursor === undefined ? 'full_refresh' : 'incremental', destination_sync_mode: 'append',
    ...(cursor === undefined ? {} : { cursor_field: [cursor] }) };
}

test('Oracle reads distinct quoted table and schema names exactly', async (t) => {
  const { queries } = mockOracle(t);
  const source = new OracleSource();
  const settings = { ...config, schemas: ['APP', 'App', 'APP.A'] };
  const messages = await read(source, settings, [
    configured('Mixed', 'APP'), configured('MIXED', 'APP'), configured('Mixed', 'App'),
    configured('A.B', 'APP'), configured('B', 'APP.A'),
  ]);
  assert.deepEqual(messages.filter((message) => message.type === 'STATE').map((message) =>
    [message.state.stream.stream_descriptor.namespace, message.state.stream.stream_descriptor.name]),
  [['APP', 'Mixed'], ['APP', 'MIXED'], ['App', 'Mixed'], ['APP', 'A.B'], ['APP.A', 'B']]);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data), [
    { Mixed: 12, MIXED: '34' }, { ID: 'other table' }, { ID: 'other schema' },
    { ID: 'dotted table' }, { ID: 'dotted schema' },
  ]);
  assert.match(queries[0].sql, /"APP"\."Mixed"/u);
  assert.match(queries[1].sql, /"APP"\."MIXED"/u);
});

test('Oracle resolves cursor columns exactly and resumes the matching table', async (t) => {
  const { tables, queries } = mockOracle(t);
  const source = new OracleSource();
  const settings = { ...config, cursor_fields: { 'APP.Mixed': 'Mixed' } };
  const streams = (await source.discover(settings)).streams;
  assert.deepEqual(streams.find((stream) => stream.name === 'Mixed').default_cursor_field, ['Mixed']);
  assert.notEqual(streams.find((stream) => stream.name === 'MIXED').source_defined_cursor, true);
  const catalog = [configured('Mixed', 'APP', 'Mixed')];
  const first = await read(source, settings, catalog);
  const state = first.findLast((message) => message.type === 'STATE').state;
  assert.equal(state.stream.stream_state.Mixed, '12');
  tables[0].rows.push({ Mixed: '13', MIXED: '35' });
  const resumed = await read(source, settings, catalog, state);
  assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
    [{ Mixed: '12', MIXED: '34' }, { Mixed: '13', MIXED: '35' }]);
  assert.match(queries.at(-1).sql, /"Mixed" >= TO_NUMBER\(:cursor_value\)/u);
  assert.equal(queries.at(-1).binds.cursor_value.val, '12');
  await assert.rejects(read(source, settings, [configured('Mixed', 'APP', 'MIXED')]), /must use its configured cursor/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'APP.Mixed': 'mixed' } }), /ambiguous/u);
});

test('Oracle selects exact names and allows only unique case-insensitive fallbacks', async (t) => {
  mockOracle(t);
  const source = new OracleSource();
  const exact = await source.discover({ ...config, schemas: ['App'] });
  assert.deepEqual(exact.streams.map((stream) => [stream.namespace, stream.name]), [['App', 'Mixed']]);
  const unicode = await source.discover({ ...config, schemas: ['ß'] });
  assert.deepEqual(unicode.streams.map((stream) => [stream.namespace, stream.name]), [['ß', 'UNICODE']]);
  const fallback = await source.discover({ ...config, table_names: [' app.solo '] });
  assert.deepEqual(fallback.streams.map((stream) => stream.name), ['Solo']);
  await assert.rejects(source.discover({ ...config, schemas: ['app'] }), /schema app is ambiguous/u);
  await assert.rejects(source.discover({ ...config, table_names: ['APP.mixed'] }), /ambiguous/u);
  await assert.rejects(source.discover({ ...config, schemas: ['APP', 'APP.A'], table_names: ['APP.A.B'] }), /ambiguous/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'APP.mixed': 'ID' } }), /ambiguous/u);
});

test('Oracle rejects colliding destination tables before connecting or clearing', async (t) => {
  const connection = t.mock.method(oracledb, 'getConnection', async () => { throw new Error('connected'); });
  const destination = new OracleDestination();
  const catalog = { streams: [configured('Mixed', 'APP'), configured('MIXED', 'APP')] };
  assert.equal(destination.destinationObjectKey(catalog.streams[0], config), '["APP","MIXED"]');
  async function consume(messages) { for await (const _message of messages) {} }
  async function* records() {}
  await assert.rejects(consume(destination.write(config, catalog, records())), /Multiple configured streams/u);
  await assert.rejects(destination.clear(config, catalog), /Multiple configured streams/u);
  const repeated = { streams: [configured('Mixed', 'APP'), {
    ...configured('Mixed', 'APP'), destination_object_name: 'OTHER',
  }] };
  await assert.rejects(destination.clear(config, repeated), /repeats stream/u);
  assert.equal(connection.mock.callCount(), 0);
  const distinct = { streams: [catalog.streams[0], { ...catalog.streams[1], destination_object_name: 'MIXED_2' }] };
  await assert.rejects(destination.clear(config, distinct), /connected/u);
  assert.equal(connection.mock.callCount(), 1);
});

test('Oracle destination keys keep schema and table components separate', async (t) => {
  const connection = t.mock.method(oracledb, 'getConnection', async () => { throw new Error('connected'); });
  const destination = new OracleDestination();
  const catalog = { streams: [configured('A.B', 'APP'), configured('B', 'APP.A')] };
  assert.notEqual(destination.destinationObjectKey(catalog.streams[0], config),
    destination.destinationObjectKey(catalog.streams[1], config));
  await assert.rejects(destination.clear(config, catalog), /connected/u);
  assert.equal(connection.mock.callCount(), 1);
});

test('Oracle preserves quoted identifiers across live discovery and incremental reads', {
  skip: !process.env.AIRBYTE_TEST_ORACLE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_ORACLE_URL);
  const username = decodeURIComponent(url.username);
  const password = decodeURIComponent(url.password);
  const service = decodeURIComponent(url.pathname.slice(1));
  const owner = username.toUpperCase();
  const name = 'Ab_Quoted_' + randomUUID().replaceAll('-', '').slice(0, 16);
  const upperName = name.toUpperCase();
  const connection = await oracledb.getConnection({ user: username, password,
    connectString: url.hostname + ':' + (url.port || 1521) + '/' + service });
  const created = [];
  const settings = { host: url.hostname, port: Number(url.port || 1521), username, password, service_name: service,
    encryption: { encryption_method: 'unencrypted' }, checkpoint_interval: 1,
    table_names: [owner + '.' + name, owner + '.' + upperName], cursor_fields: { [owner + '.' + name]: 'Mixed' } };
  try {
    for (const table of [name, upperName]) {
      await connection.execute('CREATE TABLE "' + table + '" ("Mixed" NUMBER(18), "MIXED" VARCHAR2(20))');
      created.push(table);
    }
    async function insert(table, number, text) {
      await connection.execute('INSERT INTO "' + table + '" ("Mixed", "MIXED") VALUES (:n, :s)',
        { n: number, s: text }, { autoCommit: true });
    }
    await insert(name, 1, 'first');
    await insert(upperName, 9, 'other');
    const source = new OracleSource();
    const streams = (await source.discover(settings)).streams;
    const selected = streams.find((stream) => stream.name === name);
    const other = streams.find((stream) => stream.name === upperName);
    assert.deepEqual(selected.default_cursor_field, ['Mixed']);
    assert.notEqual(other.source_defined_cursor, true);
    const catalog = [{ stream: selected, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['Mixed'] }];
    const first = await read(source, settings, catalog);
    assert.deepEqual(first.find((message) => message.type === 'RECORD').record.data, { Mixed: '1', MIXED: 'first' });
    const state = first.findLast((message) => message.type === 'STATE').state;
    await insert(name, 2, 'second');
    const resumed = await read(source, settings, catalog, state);
    assert.deepEqual(resumed.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
      [{ Mixed: '1', MIXED: 'first' }, { Mixed: '2', MIXED: 'second' }]);
    const otherMessages = await read(source, settings, [{ stream: other, sync_mode: 'full_refresh', destination_sync_mode: 'append' }]);
    assert.deepEqual(otherMessages.find((message) => message.type === 'RECORD').record.data, { Mixed: 9, MIXED: 'other' });
  } finally {
    try {
      for (const table of created.reverse()) await connection.execute('DROP TABLE "' + table + '" PURGE');
    } finally { await connection.close(); }
  }
});
