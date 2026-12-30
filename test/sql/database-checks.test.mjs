import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import sql from 'mssql';
import { ClickHouseDestination, ClickHouseSource } from '../../dist/connectors/clickhouse.js';
import { MssqlDestination, MssqlSource } from '../../dist/connectors/mssql.js';

const clickhouse = { host: 'localhost', username: 'default', database: 'default' };
const mssql = { host: 'localhost', username: 'user', database: 'db', ssl_mode: 'disable' };

test('ClickHouse checks query and close both source and destination connections', async () => {
  let closed = 0;
  let fail = false;
  let source = false;
  const options = { clientFactory(configuration) {
    assert.equal(configuration.username, 'default');
    return {
      async query(request) {
        assert.equal(request.query, source ? 'EXISTS DATABASE `default`' : 'SELECT 1 AS connected');
        assert.equal(request.format, 'JSONEachRow');
        if (fail) throw new Error('private driver error');
        return { async json() { return [{ connected: 1, result: 1 }]; } };
      },
      async close() { closed++; },
    };
  } };
  const sourceConnector = new ClickHouseSource(options);
  const destination = new ClickHouseDestination(options);
  for (const connector of [sourceConnector, destination]) {
    source = connector === sourceConnector;
    assert.equal((await connector.check(clickhouse)).status, 'SUCCEEDED');
    fail = true;
    const status = await connector.check(clickhouse);
    assert.equal(status.status, 'FAILED');
    assert.doesNotMatch(status.message, /private driver error/u);
    fail = false;
  }
  assert.equal(closed, 4);
  assert.equal((await destination.check({ ...clickhouse, cluster_name: 'bad name' })).status, 'FAILED');
  await assert.rejects(destination.check(clickhouse, AbortSignal.abort(new Error('cancelled'))), /cancelled/u);
});

test('SQL Server checks CDC availability and releases failed connections', async (t) => {
  let enabled = false;
  let fail = false;
  let closed = 0;
  const queries = [];
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => { closed++; });
  t.mock.method(sql.ConnectionPool.prototype, 'request', () => ({
    async query(statement) {
      queries.push(statement);
      if (fail) throw new Error('private driver error');
      return { recordset: statement.includes('is_cdc_enabled') ? [{ is_cdc_enabled: enabled }] : [{ connected: 1 }] };
    },
  }));
  const source = new MssqlSource();
  const destination = new MssqlDestination();
  const controller = new AbortController();
  assert.equal((await source.check(mssql, controller.signal)).status, 'SUCCEEDED');
  const cdc = { ...mssql, replication_method: 'CDC' };
  assert.match((await source.check(cdc)).message, /requires change data capture/u);
  enabled = 1;
  assert.equal((await source.check(cdc)).status, 'SUCCEEDED');
  assert.equal((await destination.check(mssql)).status, 'SUCCEEDED');
  fail = true;
  assert.doesNotMatch((await source.check(mssql)).message, /private driver error/u);
  assert.doesNotMatch((await destination.check(mssql)).message, /private driver error/u);
  assert.equal(closed, 6);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  assert.equal(queries.filter((query) => query.includes('is_cdc_enabled')).length, 2);
  await assert.rejects(source.check(mssql, AbortSignal.abort(new Error('cancelled'))), /cancelled/u);
});
