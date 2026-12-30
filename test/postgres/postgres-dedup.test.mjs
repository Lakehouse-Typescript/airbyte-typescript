import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresDestination } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;

test('PostgreSQL preserves duplicate rows and publishes full-refresh replacements', { skip: !connectionString }, async () => {
  const url = new URL(connectionString);
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const schema = 'airbyte_dedup_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const destination = new PostgresDestination();
  const configured = { stream: { name: 'items', namespace: schema, supported_sync_modes: ['full_refresh', 'incremental'],
    json_schema: { type: 'object', properties: { id: { type: 'integer' }, value: { type: 'string' } } },
    source_defined_primary_key: [['id']] }, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' };
  const write = async (mode, ...rows) => {
    async function* messages() {
      for (const data of rows) yield { type: 'RECORD', record: { stream: 'items', namespace: schema, data, emitted_at: 1 } };
    }
    for await (const _ of destination.write(config, { streams: [{ ...configured, sync_mode: mode }] }, messages())) {}
  };
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer, value text)`);
    await admin.query(`INSERT INTO "${schema}".items VALUES (1, 'old'), (1, 'new')`);
    const read = async () => (await admin.query(`SELECT id, value FROM "${schema}".items ORDER BY id`)).rows;
    await assert.rejects(write('incremental', { id: 2, value: 'second' }), /duplicate primary keys/);
    assert.deepEqual(await read(), [{ id: 1, value: 'old' }, { id: 1, value: 'new' }]);
    await admin.query(`DELETE FROM "${schema}".items WHERE value = 'old'`);
    await write('incremental', { id: 2, value: 'second' });
    assert.deepEqual(await read(), [{ id: 1, value: 'new' }, { id: 2, value: 'second' }]);
    await write('full_refresh', { id: 3, value: 'replacement' }, { id: 3, value: 'latest' });
    assert.deepEqual(await read(), [{ id: '3', value: 'latest' }]);
    await write('incremental', { id: 3, value: 'updated' }, { id: 4, value: 'fourth' });
    assert.deepEqual(await read(), [{ id: '3', value: 'updated' }, { id: '4', value: 'fourth' }]);

    await admin.query(`CREATE TABLE "${schema}".other (id integer, value text)`);
    await admin.query(`INSERT INTO "${schema}".other VALUES (1, 'old'), (1, 'new')`);
    const occupied = 'airbyte_pk_' + createHash('sha256')
      .update(JSON.stringify([schema, 'other', ['id']])).digest('hex').slice(0, 16);
    await admin.query(`CREATE INDEX "${occupied}" ON "${schema}".items (value)`);
    async function* empty() {}
    await assert.rejects(async () => {
      for await (const _ of destination.write(config, { streams: [{ ...configured,
        stream: { ...configured.stream, name: 'other' } }] }, empty())) {}
    }, /does not match the configured primary key/);
    assert.equal((await admin.query(`SELECT count(*)::integer AS n FROM "${schema}".other`)).rows[0].n, 2);

    await admin.query(`CREATE TABLE "${schema}".partitioned (id integer, value text) PARTITION BY RANGE (id)`);
    await admin.query(`CREATE TABLE "${schema}".part_a PARTITION OF "${schema}".partitioned FOR VALUES FROM (0) TO (10)`);
    await admin.query(`CREATE TABLE "${schema}".part_b PARTITION OF "${schema}".partitioned FOR VALUES FROM (10) TO (20)`);
    await admin.query(`INSERT INTO "${schema}".partitioned VALUES (1, 'old'), (1, 'new'), (11, 'keep'), (12, 'also keep')`);
    const partitionCatalog = { streams: [{ ...configured, stream: { ...configured.stream, name: 'partitioned' } }] };
    await assert.rejects(async () => {
      for await (const _ of destination.write(config, partitionCatalog, empty())) {}
    }, /duplicate primary keys/);
    assert.equal((await admin.query(`SELECT count(*)::integer AS n FROM "${schema}".partitioned`)).rows[0].n, 4);
    await admin.query(`DELETE FROM "${schema}".partitioned WHERE id = 1 AND value = 'old'`);
    for await (const _ of destination.write(config, partitionCatalog, empty())) {}
    const partitionRows = await admin.query(`SELECT id, value FROM "${schema}".partitioned ORDER BY id`);
    assert.deepEqual(partitionRows.rows, [{ id: 1, value: 'new' }, { id: 11, value: 'keep' }, { id: 12, value: 'also keep' }]);
  } finally {
    try {
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    } finally {
      await admin.end();
    }
  }
});
