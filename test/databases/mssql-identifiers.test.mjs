import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import sql from 'mssql';
import { MssqlSource } from '../../dist/connectors/mssql.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable' };
const relations = [
  { schema_name: 'a.b', table_name: 'c', relation_kind: 'table' },
  { schema_name: 'a', table_name: 'b.c', relation_kind: 'table' },
];

function mockSource(t, available = relations, completeCaptures = false) {
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  function request() {
    const parameters = {};
    let stream;
    return {
      input(name, ...args) { parameters[name] = args.at(-1); return this; },
      toReadableStream() { stream = new PassThrough({ objectMode: true }); return stream; },
      query(statement) {
        const result = (recordset = []) => Promise.resolve({ recordset });
        if (statement.includes('relation_kind')) return result(available);
        if (statement.includes('is_cdc_enabled')) return result([{ is_cdc_enabled: true }]);
        if (statement.includes('snapshot_isolation_state')) return result([{ snapshot_isolation_state: 1 }]);
        if (statement.includes('fn_cdc_get_max_lsn')) return result([{ max_lsn: Buffer.alloc(10, 2) }]);
        if (statement.includes('fn_cdc_get_min_lsn')) return result([{ min_lsn: Buffer.alloc(10, 1) }]);
        if (statement.includes('fn_cdc_increment_lsn')) {
          const next = Buffer.from(parameters.lsn);
          next[9] += 1;
          return result([{ next_lsn: next }]);
        }
        if (statement.includes('sp_cdc_help_change_data_capture')) {
          return result(relations.map((relation, index) => ({
            capture_instance: 'capture' + index, source_schema: relation.schema_name,
            source_name: relation.table_name, start_lsn: Buffer.alloc(10, index + 1), end_lsn: null,
          })));
        }
        if (statement.includes('sp_cdc_get_captured_columns')) {
          return result([{ column_name: completeCaptures || parameters.captureInstance === 'capture0' ? 'id' : 'other' }]);
        }
        if (statement.includes('FROM sys.columns AS columns')) {
          return result([{ column_name: 'id', data_type: 'int', is_nullable: false, ordinal_position: 1,
            max_length: 4, numeric_precision: 10, numeric_scale: 0 }]);
        }
        if (statement.includes('indexes.is_primary_key = 1')) return result([{ column_name: 'id' }]);
        assert.ok(stream, statement);
        const value = statement.includes('FROM [a.b].[c]') ? 1 : statement.includes('FROM [a].[b.c]') ? 2 : undefined;
        assert.notEqual(value, undefined, statement);
        queueMicrotask(() => { stream.write([value]); stream.end(); });
        return result();
      },
    };
  }
  t.mock.method(sql.ConnectionPool.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'begin', async () => {});
  t.mock.method(sql.Transaction.prototype, 'commit', async () => {});
  t.mock.method(sql.Transaction.prototype, 'rollback', async () => {});
}

test('SQL Server reads distinct schema and table pairs containing dots', async (t) => {
  mockSource(t);
  const source = new MssqlSource();
  const { streams } = await source.discover(config);
  const catalog = { streams: streams.map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) };
  const records = [];
  for await (const message of source.read(config, catalog)) {
    if (message.type === 'RECORD') records.push([message.record.namespace, message.record.stream, message.record.data.id]);
  }
  assert.deepEqual(records, [['a.b', 'c', 1], ['a', 'b.c', 2]]);
});

test('SQL Server rejects ambiguous dotted table and cursor configuration', async (t) => {
  mockSource(t);
  const source = new MssqlSource();
  await assert.rejects(source.discover({ ...config, table_names: ['a.b.c'] }), /ambiguous/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'a.b.c': 'id' } }), /ambiguous/u);
  const catalog = { streams: [{ stream: { name: 'c', namespace: 'a.b', json_schema: { type: 'object' } },
    sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['id'] }] };
  await assert.rejects(async () => {
    for await (const _message of source.read({ ...config, cursor_fields: { 'a.b.c': 'id' } }, catalog)) {}
  }, /ambiguous/u);
});

test('SQL Server associates CDC captures with their exact schema and table', async (t) => {
  mockSource(t);
  const { streams } = await new MssqlSource().discover({ ...config, replication_method: 'CDC' });
  assert.deepEqual(streams.map((stream) => stream.supported_sync_modes),
    [['full_refresh', 'incremental'], ['full_refresh']]);
});

test('SQL Server snapshots dotted names with separate CDC checkpoints', async (t) => {
  mockSource(t, relations, true);
  const source = new MssqlSource();
  const settings = { ...config, replication_method: 'CDC' };
  const { streams } = await source.discover(settings);
  const catalog = { streams: streams.map((stream) => ({ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' })) };
  const records = [];
  const states = [];
  for await (const message of source.read(settings, catalog)) {
    if (message.type === 'RECORD') records.push([message.record.namespace, message.record.stream, message.record.data.id]);
    if (message.type === 'STATE') {
      const stream = message.state.stream;
      states.push([stream.stream_descriptor.namespace, stream.stream_descriptor.name, stream.stream_state.capture_instance]);
    }
  }
  assert.deepEqual(records, [['a.b', 'c', 1], ['a', 'b.c', 2]]);
  assert.deepEqual(states, [['a.b', 'c', 'capture0'], ['a', 'b.c', 'capture1']]);
});

test('SQL Server accepts a dotted configuration name when it identifies one relation', async (t) => {
  mockSource(t, [relations[0]]);
  const { streams } = await new MssqlSource().discover({
    ...config, table_names: ['a.b.c'], cursor_fields: { 'a.b.c': 'id' },
  });
  assert.equal(streams[0].namespace, 'a.b');
  assert.equal(streams[0].supported_sync_modes.includes('incremental'), true);
});
