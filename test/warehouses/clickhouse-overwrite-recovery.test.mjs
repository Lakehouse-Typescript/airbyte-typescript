import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createClient } from '@clickhouse/client';
import { ClickHouseDestination } from '../../dist/connectors/clickhouse.js';

const endpoint = process.env.AIRBYTE_TEST_CLICKHOUSE_URL;
const state = { type: 'STATE', state: { type: 'GLOBAL', global: { shared_state: { cursor: 1 }, stream_states: [] } } };

function configured(name) {
  return { stream: { name, json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' };
}

async function* messages() {
  for (const stream of ['first', 'second', 'third']) {
    yield { type: 'RECORD', record: { stream, emitted_at: 1, data: { id: 99 } } };
  }
  yield state;
}

function interceptClient(intercept) {
  return (options) => {
    const client = createClient(options);
    return new Proxy(client, {
      get(target, property) {
        if (property === 'command') return (args) => intercept(args, () => target.command(args));
        const value = Reflect.get(target, property);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  };
}

async function fixture(run) {
  const url = new URL(endpoint);
  const database = 'airbyte_recovery_' + randomUUID().replaceAll('-', '');
  const config = { host: url.hostname, port: Number(url.port || 8123), protocol: url.protocol.slice(0, -1),
    username: 'default', database };
  async function query(sql) {
    const response = await fetch(url, { method: 'POST', body: sql });
    const body = await response.text();
    assert.equal(response.ok, true, body);
    return body.trim();
  }
  async function rows(table) {
    return (await query('SELECT id FROM ' + database + '.' + table + ' ORDER BY id'));
  }
  try {
    await query('CREATE DATABASE ' + database);
    for (const table of ['first', 'third']) {
      await query('CREATE TABLE ' + database + '.' + table + ' (id Int64) ENGINE = MergeTree ORDER BY id');
      await query('INSERT INTO ' + database + '.' + table + ' VALUES (42)');
    }
    await run({ database, config, query, rows });
  } finally {
    await query('DROP DATABASE IF EXISTS ' + database + ' SYNC');
  }
}

async function write(destination, config, observed, signal) {
  const catalog = { streams: ['first', 'second', 'third'].map(configured) };
  for await (const item of destination.write(config, catalog, messages(), (message) => observed.push(message), signal)) {
    observed.push(item);
  }
}

for (const scenario of ['before third install', 'after third install', 'after first backup', 'after new table install']) {
  test('ClickHouse restores all overwrite tables when failure occurs ' + scenario, { skip: !endpoint }, async () => {
    await fixture(async ({ database, config, query, rows }) => {
      let failed = false;
      const first = '`' + database + '`.`first`';
      const second = '`' + database + '`.`second`';
      const third = '`' + database + '`.`third`';
      const destination = new ClickHouseDestination({ clientFactory: interceptClient(async ({ query: sql }, execute) => {
        const matches = scenario === 'after first backup' ? sql.startsWith('RENAME TABLE ' + first + ' TO ')
          : scenario === 'after new table install' ? sql.startsWith('RENAME TABLE ') && sql.includes(' TO ' + second)
          : sql.startsWith('RENAME TABLE ') && sql.includes(' TO ' + third);
        if (!failed && matches) {
          failed = true;
          if (scenario !== 'before third install') await execute();
          throw new Error('lost rename response');
        }
        return execute();
      }) });
      const observed = [];
      await assert.rejects(write(destination, config, observed), /ClickHouse destination write could not complete/u);
      assert.equal(failed, true);
      assert.deepEqual(observed, []);
      assert.equal(await rows('first'), '42');
      assert.equal(await rows('third'), '42');
      assert.equal(await query("SELECT count() FROM system.tables WHERE database = '" + database + "' AND name = 'second'"), '0');
      assert.equal(await query("SELECT count() FROM system.tables WHERE database = '" + database + "' AND startsWith(name, '_airbyte_')"), '0');
    });
  });
}

test('ClickHouse retains recovery tables and identifies them when rollback fails', { skip: !endpoint }, async () => {
  await fixture(async ({ database, config, query, rows }) => {
    const third = '`' + database + '`.`third`';
    const first = '`' + database + '`.`first`';
    const destination = new ClickHouseDestination({ clientFactory: interceptClient(async ({ query: sql }, execute) => {
      if (sql.startsWith('RENAME TABLE ') && sql.includes('_airbyte_stage_') && sql.includes(' TO ' + third)) throw new Error('publication failed');
      if (sql.startsWith('RENAME TABLE ' + first + ' TO ') && sql.includes('_airbyte_stage_')) throw new Error('rollback failed');
      return execute();
    }) });
    const observed = [];
    await assert.rejects(write(destination, config, observed), (error) => {
      assert.match(error.message, /recovery needs attention/u);
      assert.match(error.message, /_airbyte_previous_/u);
      assert.match(error.message, /_airbyte_stage_/u);
      return true;
    });
    assert.deepEqual(observed, []);
    assert.equal(await rows('first'), '99');
    assert.equal(await rows('third'), '42');
    assert.equal(await query("SELECT count() FROM system.tables WHERE database = '" + database + "' AND startsWith(name, '_airbyte_previous_')"), '1');
  });
});

test('ClickHouse warns when a published overwrite leaves a backup', { skip: !endpoint }, async () => {
  await fixture(async ({ config, rows }) => {
    const destination = new ClickHouseDestination({ clientFactory: interceptClient(async ({ query: sql }, execute) => {
      if (sql.startsWith('DROP TABLE IF EXISTS ') && sql.includes('_airbyte_previous_')) throw new Error('cleanup failed');
      return execute();
    }) });
    const observed = [];
    await write(destination, config, observed);
    assert.equal(await rows('first'), '99');
    assert.equal(await rows('second'), '99');
    assert.equal(await rows('third'), '99');
    assert.equal(observed.filter((message) => message.type === 'LOG' && message.log.level === 'WARN').length, 2);
    assert.ok(observed.some((message) => message.type === 'STATE'));
  });
});

test('ClickHouse reconciles a lost rollback response', { skip: !endpoint }, async () => {
  await fixture(async ({ database, config, rows }) => {
    const first = '`' + database + '`.`first`';
    const third = '`' + database + '`.`third`';
    let lost = false;
    const destination = new ClickHouseDestination({ clientFactory: interceptClient(async ({ query: sql }, execute) => {
      if (sql.startsWith('RENAME TABLE ') && sql.includes('_airbyte_stage_') && sql.includes(' TO ' + third)) {
        throw new Error('publication failed');
      }
      if (!lost && sql.startsWith('RENAME TABLE ' + first + ' TO ') && sql.includes('_airbyte_stage_')) {
        lost = true;
        await execute();
        throw new Error('rollback response lost');
      }
      return execute();
    }) });
    const observed = [];
    await assert.rejects(write(destination, config, observed), /ClickHouse destination write could not complete/u);
    assert.equal(lost, true);
    assert.deepEqual(observed, []);
    assert.equal(await rows('first'), '42');
    assert.equal(await rows('third'), '42');
  });
});

test('ClickHouse restores published tables after cancellation', { skip: !endpoint }, async () => {
  await fixture(async ({ database, config, rows }) => {
    const controller = new AbortController();
    const reason = new Error('cancelled');
    const first = '`' + database + '`.`first`';
    const destination = new ClickHouseDestination({ clientFactory: interceptClient(async ({ query: sql }, execute) => {
      const result = await execute();
      if (sql.startsWith('RENAME TABLE ') && sql.includes('_airbyte_stage_') && sql.includes(' TO ' + first)) {
        controller.abort(reason);
      }
      return result;
    }) });
    const observed = [];
    await assert.rejects(write(destination, config, observed, controller.signal), (error) => error === reason);
    assert.deepEqual(observed, []);
    assert.equal(await rows('first'), '42');
    assert.equal(await rows('third'), '42');
  });
});
