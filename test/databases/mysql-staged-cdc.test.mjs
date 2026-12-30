import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlDestination } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_URL;
const options = { skip: !connectionString, timeout: 45000 };
const deleted = { _ab_cdc_deleted_at: { type: ['string', 'null'] } };
const truncate = { _ab_cdc_truncate: { type: 'boolean' } };
const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 7 } } };

async function fixture(t, markers, batchSize = 1) {
  const url = new URL(connectionString);
  const database = 'ab_changes_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306), user: decodeURIComponent(url.username),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const admin = await mysql.createConnection(connection);
  t.after(async () => {
    try { await admin.query('DROP DATABASE IF EXISTS ' + database); } finally { await admin.end(); }
  });
  await admin.query('CREATE DATABASE ' + database);
  await admin.query('USE ' + database);
  const config = { host: connection.host, port: connection.port, username: connection.user, database,
    ...(connection.password ? { password: connection.password } : {}), ssl_mode: 'disable', write_batch_size: batchSize };
  const stream = { name: 'items', source_defined_primary_key: [['tenant'], ['id']],
    json_schema: { type: 'object', additionalProperties: true, properties: {
      tenant: { type: 'string', maxLength: 16 }, id: { type: 'integer' },
      value: { type: 'string' }, detail: { type: ['string', 'null'] }, ...markers,
    } } };
  async function write(rows, generation = 0, interrupt = false) {
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      generation_id: generation, minimum_generation_id: generation }] };
    async function* messages() {
      for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', data, emitted_at: 1 } };
      yield { type: 'STATE', state: checkpoint };
      if (interrupt) throw new Error('interrupted refresh');
    }
    const states = [];
    for await (const state of new MysqlDestination().write(config, catalog, messages())) {
      assert.equal(interrupt, false, 'acknowledged an interrupted refresh');
      states.push(state);
    }
    assert.deepEqual(states, [checkpoint]);
  }
  const read = async (fields = '*') => (await admin.query('SELECT ' + fields + ' FROM items ORDER BY tenant, id'))[0];
  return { admin, write, read };
}

for (const batchSize of [1, 100]) {
  test(`MySQL preserves ordinary marker fields and late dynamic columns, batch size ${batchSize}`, options, async (t) => {
    const { write, read } = await fixture(t, {}, batchSize);
    const key = { tenant: 'a', id: 1 };
    await write([
      { ...key, value: 'first', detail: 'keep', extra: 'earlier' },
      { ...key, id: 2, _ab_cdc_truncate: true },
      { ...key, id: 3, _ab_cdc_deleted_at: 'ordinary' },
    ]);
    const fields = 'id, value, detail, extra, _ab_cdc_truncate, _ab_cdc_deleted_at';
    const before = [
      { id: 1, value: 'first', detail: 'keep', extra: 'earlier', _ab_cdc_truncate: null, _ab_cdc_deleted_at: null },
      { id: 2, value: null, detail: null, extra: null, _ab_cdc_truncate: 1, _ab_cdc_deleted_at: null },
      { id: 3, value: null, detail: null, extra: null, _ab_cdc_truncate: null, _ab_cdc_deleted_at: 'ordinary' },
    ];
    assert.deepEqual(await read(fields), before);
    await write([
      { ...key, value: 'changed', detail: 'updated' },
      { ...key, id: 2, value: 'second', detail: null },
      { ...key, id: 3, value: 'third', detail: null },
      { ...key, id: 4, extra: 'later', _ab_cdc_truncate: true, _ab_cdc_deleted_at: 'also ordinary' },
    ], 1);
    assert.deepEqual(await read(fields), [
      { ...before[0], value: 'changed', detail: 'updated' },
      { ...before[1], value: 'second' },
      { ...before[2], value: 'third' },
      { id: 4, value: null, detail: null, extra: 'later', _ab_cdc_truncate: 1, _ab_cdc_deleted_at: 'also ordinary' },
    ]);
  });

  test(`MySQL gives reinserted keys fresh values in direct and staged writes, batch size ${batchSize}`, options, async (t) => {
    const { admin, write, read } = await fixture(t, deleted, batchSize);
    const key = { tenant: 'a', id: 1 };
    const initial = [
      { ...key, value: 'old', detail: 'old detail', extra: 'old' },
      { tenant: 'b', id: 1, value: 'second', detail: 'preserved', extra: 'preserved' },
      { tenant: 'b', id: 2, value: 'remove' },
    ];
    const changes = [
      { ...key, detail: 'intermediate' },
      { ...key, _ab_cdc_deleted_at: 'first', detail: 'before image' },
      { ...key, _ab_cdc_deleted_at: 'second' },
      { ...key, value: 'new' },
      { tenant: 'b', id: 1, value: 'updated' },
      { tenant: 'b', id: 2, _ab_cdc_deleted_at: 'third' },
    ];
    for (const generation of [0, 1, 2]) {
      await write(initial, Math.max(0, generation - 1));
      if (generation > 0) {
        const before = await read();
        await assert.rejects(write(changes, generation, true), /interrupted refresh/u);
        assert.deepEqual(await read(), before);
        assert.equal((await admin.query('SHOW TABLES'))[0].length, 1);
      }
      await write(changes, generation);
      assert.deepEqual(await read('tenant, id, value, detail, extra, _ab_cdc_deleted_at'), [
        { ...key, value: 'new', detail: null, extra: null, _ab_cdc_deleted_at: null },
        { tenant: 'b', id: 1, value: 'updated', detail: 'preserved', extra: 'preserved', _ab_cdc_deleted_at: null },
      ]);
    }
  });
}

for (const markers of [truncate, deleted, { ...truncate, ...deleted }]) {
  test('MySQL honors truncation with ' + Object.keys(markers).join(' and '), options, async (t) => {
    const { write, read } = await fixture(t, markers);
    for (const generation of [0, 1]) {
      await write([
        { tenant: 'a', id: 1, value: 'before', detail: 'discard' },
        { _ab_cdc_truncate: true },
        { tenant: 'a', id: 1, value: 'after' },
      ], generation);
      assert.deepEqual(await read('value, detail'), [{ value: 'after', detail: null }]);
    }
  });
}

test('MySQL restores deleted rows if staged publication fails', options, async (t) => {
  const { admin, write, read } = await fixture(t, deleted);
  const key = { tenant: 'a', id: 1 };
  await write([{ ...key, value: 'original', detail: 'kept' }]);
  const before = await read();
  await admin.query("CREATE TRIGGER fail_publish BEFORE INSERT ON items FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='publish failed'");
  const changes = [{ ...key, _ab_cdc_deleted_at: 'deleted' }, { ...key, value: 'new' }];
  await assert.rejects(write(changes, 1), /publish failed/u);
  assert.deepEqual(await read(), before);
  await admin.query('DROP TRIGGER fail_publish');
  await write(changes, 1);
  assert.deepEqual(await read('value, detail'), [{ value: 'new', detail: null }]);
});

test('MySQL respects destination key collation, defaults and computed columns during a refresh', options, async (t) => {
  const { admin, write, read } = await fixture(t, deleted);
  await admin.query(`CREATE TABLE items (
    tenant VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, id BIGINT,
    label VARCHAR(32) DEFAULT 'fresh', computed BIGINT AS (id + 1), PRIMARY KEY (tenant, id)
  ) ENGINE=InnoDB`);
  const first = { tenant: 'a', id: 1 };
  const other = { tenant: 'A', id: 1 };
  await write([first, other]);
  await admin.query("UPDATE items SET label = 'original'");
  await write([{ ...first, _ab_cdc_deleted_at: 'deleted' }, first, { ...other, value: 'updated' }], 1);
  assert.deepEqual(await read('tenant, value, label, computed'), [
    { tenant: 'A', value: 'updated', label: 'original', computed: 2 },
    { tenant: 'a', value: null, label: 'fresh', computed: 2 },
  ]);
});

test('MySQL reserves the generation column in declared and open schemas', options, async (t) => {
  const key = { tenant: 'a', id: 1 };
  const declared = await fixture(t, { _AIRBYTE_GENERATION_ID: { type: 'integer' } });
  await assert.rejects(declared.write([key]), /reserved column/u);
  const { write, read } = await fixture(t, {});
  await write([key]);
  const before = await read();
  for (const generation of [0, 1]) {
    await assert.rejects(write([{ ...key, _AIRBYTE_GENERATION_ID: 5 }], generation), /reserved column/u);
    assert.deepEqual(await read(), before);
  }
});
