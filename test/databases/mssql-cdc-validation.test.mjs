import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import sql from 'mssql';
import { MssqlSource } from '../../dist/connectors/mssql.js';

const lsn = (value) => { const bytes = Buffer.alloc(10); bytes[9] = value; return bytes; };
const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable', replication_method: 'CDC' };
const columns = ['id', 'value'];
const metadata = ['_ab_cdc_lsn', '_ab_cdc_updated_at', '_ab_cdc_deleted_at'];
const saved = { connector: 'mssql_cdc', version: 1, database: 'db', capture_instance: 'dbo_items',
  snapshot_complete: true, from_lsn: '0x00000000000000000003' };

test('SQL Server CDC validates its environment, capture, schema and saved state', async (t) => {
  let scenario = {};
  let commits = 0;
  let rollbacks = 0;
  let closes = 0;
  let columnReads = 0;
  function request() {
    let stream;
    return {
      input() { return this; },
      toReadableStream() { stream = new PassThrough({ objectMode: true }); return stream; },
      cancel() {},
      query(text) {
        const result = (recordset) => Promise.resolve({ recordset });
        if (text.includes('is_cdc_enabled')) return result([{ is_cdc_enabled: !scenario.disabled }]);
        if (text.includes('snapshot_isolation_state')) return result([{ snapshot_isolation_state: scenario.noIsolation ? 0 : 1 }]);
        if (text.includes('FROM sys.tables AS tables')) return result(scenario.missingRelation ? [] : [
          { schema_name: 'dbo', table_name: 'items', relation_kind: scenario.view ? 'view' : 'table' },
        ]);
        if (text.includes('sp_cdc_help_change_data_capture')) return result(scenario.noCapture ? [] : [
          { capture_instance: 'dbo_items', source_schema: 'dbo', source_name: 'items',
            start_lsn: lsn(1), end_lsn: scenario.retiredCapture ? lsn(2) : null },
        ]);
        if (text.includes('sp_cdc_get_captured_columns')) return result((scenario.partial ? ['id'] : scenario.columns ?? columns)
          .map((column_name) => ({ column_name })));
        if (text.includes('sys.indexes AS indexes')) return result(scenario.noKey ? [] : [{ column_name: 'id' }]);
        if (text.includes('FROM sys.columns AS columns')) {
          columnReads++;
          const names = scenario.layoutChanged && columnReads > 1 ? ['id'] : scenario.columns ?? columns;
          return result(names.map((column_name, index) => ({ column_name, data_type: index === 0 ? 'int' : 'varchar',
            is_nullable: false, ordinal_position: index + 1, max_length: 30, numeric_precision: 10, numeric_scale: 0 })));
        }
        if (text.includes('fn_cdc_get_max_lsn')) return result([{ max_lsn: lsn(2) }]);
        if (text.includes('fn_cdc_get_min_lsn')) return result([{ min_lsn: lsn(scenario.noPermission ? 0 : 1) }]);
        if (text.includes('fn_cdc_increment_lsn')) return result([{ next_lsn: lsn(3) }]);
        assert.ok(stream, 'Unexpected SQL ' + text);
        queueMicrotask(() => { stream.write(scenario.badRow ? [1] : [1, 'value']); stream.end(); });
        return result([]);
      },
    };
  }
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => { closes++; });
  t.mock.method(sql.ConnectionPool.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'begin', async () => {});
  t.mock.method(sql.Transaction.prototype, 'commit', async () => { commits++; });
  t.mock.method(sql.Transaction.prototype, 'rollback', async () => { rollbacks++; });

  async function read({ properties = [...columns, ...metadata], state, mode = 'incremental' } = {}) {
    const catalog = { streams: [{ stream: { name: 'items', namespace: 'dbo', json_schema: {
      type: 'object', properties: Object.fromEntries(properties.map((name) => [name, {}])),
    } }, sync_mode: mode, destination_sync_mode: 'append' }] };
    const initial = state && { type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'dbo' },
      stream_state: state } };
    const messages = [];
    columnReads = 0;
    for await (const message of new MssqlSource().read(config, catalog, initial ? [initial] : undefined)) messages.push(message);
    return messages;
  }

  const cases = [
    [{ disabled: true }, {}, /requires change data capture/u],
    [{ missingRelation: true }, {}, /not available/u],
    [{ view: true }, {}, /must be a base table/u],
    [{}, { mode: 'invalid' }, /unsupported sync mode/u],
    [{ noCapture: true }, {}, /capture is not available/u],
    [{ retiredCapture: true }, {}, /capture is not available/u],
    [{ partial: true }, {}, /must include every column/u],
    [{ noKey: true }, {}, /requires a primary key/u],
    [{}, { properties: columns }, /Rediscover Microsoft SQL Server streams/u],
    [{}, { properties: ['id', ...metadata] }, /column value is not present/u],
    [{ columns: [...columns, '_ab_cdc_lsn'] }, {}, /reserved CDC column/u],
    [{}, { state: { ...saved, version: 2 } }, /state is invalid/u],
    [{}, { state: { ...saved, database: 'other' } }, /does not match database/u],
    [{}, { state: { ...saved, from_lsn: 'bad' } }, /position is invalid/u],
    [{ noIsolation: true }, {}, /ALLOW_SNAPSHOT_ISOLATION/u],
    [{ noPermission: true }, {}, /unavailable to this user/u],
    [{ layoutChanged: true }, {}, /schema changed during the CDC snapshot/u],
    [{ badRow: true }, {}, /unexpected row layout/u],
  ];
  for (const [settings, args, error] of cases) {
    scenario = settings;
    await assert.rejects(read(args), error);
  }
  scenario = {};
  const messages = await read();
  assert.equal(messages.find((message) => message.type === 'RECORD').record.data.id, 1);
  assert.equal(commits, 1);
  assert.equal(rollbacks, 2);
  assert.equal(closes, cases.length + 1);
});
