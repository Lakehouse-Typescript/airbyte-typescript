import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import sql from 'mssql';
import { MssqlSource } from '../../dist/connectors/mssql.js';

test('SQL Server CDC and full refresh preserve positional columns', async (t) => {
  const names = ['id', '__proto__', 'constructor'];
  const lsn = (value) => { const bytes = Buffer.alloc(10); bytes[9] = value; return bytes; };
  let maximum = 2;
  let minimum = 1;
  let queryFailure;
  let changeRows = [[2, 'changed', 'two', lsn(3), lsn(1), 2, new Date('2025-01-01T00:00:00Z')]];
  let commits = 0;
  const requests = [];
  function request() {
    const inputs = {};
    let stream;
    return {
      input(name, ...args) { inputs[name] = args.at(-1); return this; },
      toReadableStream() { stream = new PassThrough({ objectMode: true }); return stream; },
      cancel() {},
      query(text) {
        const result = (recordset) => Promise.resolve({ recordset });
        if (text.includes('is_cdc_enabled')) return result([{ is_cdc_enabled: true }]);
        if (text.includes('snapshot_isolation_state')) return result([{ snapshot_isolation_state: 1 }]);
        if (text.includes('FROM sys.tables AS tables')) {
          return result([{ schema_name: 'dbo', table_name: 'items', relation_kind: 'table' }]);
        }
        if (text.includes('sp_cdc_help_change_data_capture')) {
          return result([{ capture_instance: 'dbo_items', source_schema: 'dbo', source_name: 'items',
            start_lsn: lsn(1), end_lsn: null }]);
        }
        if (text.includes('sp_cdc_get_captured_columns')) return result(names.map((column_name) => ({ column_name })));
        if (text.includes('sys.indexes AS indexes')) return result([{ column_name: 'id' }]);
        if (text.includes('FROM sys.columns AS columns')) {
          return result(names.map((column_name, index) => ({ column_name, data_type: index === 0 ? 'int' : 'varchar',
            is_nullable: false, ordinal_position: index + 1, max_length: 30, numeric_precision: 10, numeric_scale: 0 })));
        }
        if (text.includes('fn_cdc_get_max_lsn')) return result([{ max_lsn: lsn(maximum) }]);
        if (text.includes('fn_cdc_get_min_lsn')) return result([{ min_lsn: lsn(minimum) }]);
        if (text.includes('fn_cdc_increment_lsn')) return result([{ next_lsn: lsn(inputs.lsn[9] + 1) }]);
        assert.ok(stream);
        assert.equal(this.arrayRowMode, true);
        requests.push(text);
        if (queryFailure !== undefined) {
          queueMicrotask(() => stream.end());
          return Promise.reject(queryFailure);
        }
        queueMicrotask(() => {
          if (text.includes('fn_cdc_get_all_changes_')) {
            assert.deepEqual(inputs.from_lsn, lsn(3));
            for (const change of changeRows) stream.write(change);
          } else {
            stream.write([1, 'original', 'one']);
          }
          stream.end();
        });
        return result([]);
      },
    };
  }
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.ConnectionPool.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'request', request);
  t.mock.method(sql.Transaction.prototype, 'begin', async () => {});
  t.mock.method(sql.Transaction.prototype, 'commit', async () => { commits += 1; });
  t.mock.method(sql.Transaction.prototype, 'rollback', async () => {});

  const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable', replication_method: 'CDC' };
  const properties = Object.fromEntries([...names, '_ab_cdc_lsn', '_ab_cdc_updated_at', '_ab_cdc_deleted_at']
    .map((name) => [name, {}]));
  const stream = { name: 'items', namespace: 'dbo', json_schema: { type: 'object', properties } };
  async function run(syncMode, state, overrides = {}) {
    const messages = [];
    const catalog = { streams: [{ stream, sync_mode: syncMode, destination_sync_mode: 'append' }] };
    for await (const message of new MssqlSource().read({ ...config, ...overrides }, catalog, state ? [state] : undefined)) messages.push(message);
    return { records: messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
      states: messages.filter((message) => message.type === 'STATE').map((message) => message.state),
      state: messages.findLast((message) => message.type === 'STATE')?.state };
  }
  const snapshot = await run('incremental');
  assert.equal(snapshot.records[0].__proto__, 'original');
  assert.equal(snapshot.records[0].constructor, 'one');
  assert.equal(commits, 1);
  maximum = 4;
  const changes = await run('incremental', snapshot.state);
  assert.equal(changes.records[0].__proto__, 'changed');
  assert.equal(changes.records[0].constructor, 'two');
  const full = await run('full_refresh');
  assert.equal(full.records[0].__proto__, 'original');
  assert.equal(requests.length, 3);

  const row = (operation, position = 3, sequence = 1) => [2, 'changed', 'two', lsn(position), lsn(sequence),
    operation, new Date('2025-01-01T00:00:00Z')];
  const before = [1, 'original', 'one', lsn(3), lsn(1), 3, new Date('2025-01-01T00:00:00Z')];
  changeRows = [before, row(4), row(1, 4, 2)];
  const keyChange = await run('incremental', snapshot.state);
  assert.deepEqual(keyChange.records.map((record) => [record.id, record._ab_cdc_deleted_at]), [
    [1, '2025-01-01T00:00:00.000Z'], [2, null], [2, '2025-01-01T00:00:00.000Z'],
  ]);
  changeRows = [row(3), row(4)];
  const update = await run('incremental', snapshot.state);
  assert.deepEqual(update.records.map((record) => [record.id, record._ab_cdc_deleted_at]), [[2, null]]);
  changeRows = [row(2, 3), row(1, 4)];
  const checkpointed = await run('incremental', snapshot.state, { checkpoint_interval: 1 });
  assert.deepEqual(checkpointed.records.map((record) => Boolean(record._ab_cdc_deleted_at)), [false, true]);
  assert.deepEqual(checkpointed.states.map((state) => state.stream.stream_state.from_lsn), [
    '0x00000000000000000004', '0x00000000000000000005',
  ]);
  queryFailure = Object.assign(new Error('Change range expired'), { number: 313 });
  await assert.rejects(run('incremental', snapshot.state), /outside the retained change-table range/u);
  queryFailure = new Error('Connection interrupted');
  await assert.rejects(run('incremental', snapshot.state), (error) => {
    assert.match(error.message, /could not complete the source sync/u);
    assert.equal(error.cause, queryFailure);
    return true;
  });
  queryFailure = undefined;
  for (const [rows, error] of [
    [[row('invalid')], /invalid operation/u],
    [[row(3), row(3)], /overlapping updates/u],
    [[row(4)], /without its before image/u],
    [[row(3), row(4, 3, 2)], /without its before image/u],
    [[row(3), row(2)], /without its after image/u],
    [[row(3), row(2, 4)], /incomplete update/u],
    [[row(3)], /incomplete update/u],
    [[row(5)], /unsupported operation/u],
  ]) {
    changeRows = rows;
    await assert.rejects(run('incremental', snapshot.state), error);
  }
  minimum = 4;
  await assert.rejects(run('incremental', snapshot.state), /has expired/u);
});
