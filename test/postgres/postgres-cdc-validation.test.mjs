import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSource } from '../../dist/connectors/postgres.js';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_CDC_URL;

test('PostgreSQL CDC reports unsupported publications, tables and saved states', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_validation_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publications = ['main', 'filtered', 'columns', 'inserts'].map((name) => 'ab_' + name + '_' + suffix);
  const config = { host: url.hostname, port: Number(url.port || 5432), database: decodeURIComponent(url.pathname.slice(1)),
    username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    replication_method: { method: 'CDC', replication_slot: slot, publication: publications[0] } };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  const withPublication = (publication) => ({ ...config, replication_method: { ...config.replication_method, publication } });
  async function read(stream, settings = config, state) {
    const messages = [];
    for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append_dedup', primary_key: [['id']] }] }, state)) messages.push(message);
    return messages;
  }
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, value text)`);
    await admin.query(`CREATE TABLE ${schema}.keyless (value text)`);
    await admin.query(`CREATE TABLE ${schema}.identity_none (id integer PRIMARY KEY, value text)`);
    await admin.query(`ALTER TABLE ${schema}.identity_none REPLICA IDENTITY NOTHING`);
    await admin.query(`CREATE TABLE ${schema}.unpublished (id integer PRIMARY KEY)`);
    await admin.query(`CREATE TABLE ${schema}.deferred (id integer PRIMARY KEY DEFERRABLE)`);
    await admin.query(`CREATE TABLE ${schema}.generated (id integer PRIMARY KEY, value integer GENERATED ALWAYS AS (id + 1) STORED)`);
    await admin.query(`CREATE TABLE ${schema}.filtered (id integer PRIMARY KEY, value text)`);
    await admin.query(`CREATE TABLE ${schema}.columns (id integer PRIMARY KEY, value text)`);
    await admin.query(`CREATE VIEW ${schema}.view_items AS SELECT * FROM ${schema}.items`);
    await admin.query(`CREATE PUBLICATION ${publications[0]} FOR TABLE ${schema}.items, ${schema}.keyless, ${schema}.identity_none,
      ${schema}.deferred, ${schema}.generated`);
    await admin.query(`CREATE PUBLICATION ${publications[1]} FOR TABLE ${schema}.filtered WHERE (id > 0)`);
    await admin.query(`CREATE PUBLICATION ${publications[2]} FOR TABLE ${schema}.columns (id)`);
    await admin.query(`CREATE PUBLICATION ${publications[3]} FOR TABLE ${schema}.items WITH (publish = 'insert')`);
    await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);

    for (const [settings, expected] of [
      [{ ...config, replication_method: { method: 'invalid' } }, /method must be Standard, Xmin, or CDC/u],
      [{ ...config, replication_method: { ...config.replication_method, replication_slot: 'Invalid' } }, /lowercase/u],
      [{ ...config, replication_method: { ...config.replication_method, replication_slot: 'missing_' + suffix } }, /slot.*not found/u],
      [withPublication('missing_' + suffix), /publication.*not found/u],
      [withPublication(publications[3]), /publish inserts, updates, deletes, and truncates/u],
    ]) {
      const result = await source.check(settings);
      assert.equal(result.status, 'FAILED');
      assert.match(result.message, expected);
    }
    const streams = (await source.discover(config)).streams;
    const stream = (name) => streams.find((entry) => entry.name === name);
    assert.deepEqual(stream('items').supported_sync_modes, ['incremental']);
    assert.deepEqual(stream('keyless').supported_sync_modes, ['full_refresh']);
    assert.deepEqual(stream('identity_none').supported_sync_modes, ['full_refresh']);
    await assert.rejects(read(stream('keyless')), /requires a primary key/u);
    await assert.rejects(read(stream('identity_none')), /REPLICA IDENTITY DEFAULT or FULL/u);
    await assert.rejects(read(stream('unpublished')), /publication.*does not include/u);
    await admin.query(`CREATE TABLE ${schema}.reserved (id integer PRIMARY KEY, _ab_cdc_lsn text)`);
    await admin.query(`ALTER PUBLICATION ${publications[0]} ADD TABLE ${schema}.reserved`);
    await assert.rejects(source.discover(config), /reserved CDC column _ab_cdc_lsn/u);
    await assert.rejects(read({ ...stream('items'), name: 'reserved' }), /reserved CDC column _ab_cdc_lsn/u);
    await assert.rejects(read(stream('deferred')), /primary key is deferrable/u);
    const version = Number((await admin.query("SELECT current_setting('server_version_num') AS version")).rows[0].version);
    if (version < 180000) await assert.rejects(read(stream('generated')), /generated columns require PostgreSQL 18/u);
    await assert.rejects(read(stream('view_items')), /must be a base table/u);
    await assert.rejects(read({ ...stream('items'), name: 'missing' }), /not available/u);
    await assert.rejects(read({ ...stream('items'), namespace: 'missing' }), /not available/u);
    await assert.rejects(read({ ...stream('items'), name: 'filtered' }, withPublication(publications[1])), /row filter/u);
    await assert.rejects(read({ ...stream('items'), name: 'columns' }, withPublication(publications[2])), /published columns differ/u);
    const stale = structuredClone(stream('items'));
    delete stale.json_schema.properties._ab_cdc_lsn;
    await assert.rejects(read(stale), /Rediscover PostgreSQL streams/u);
    const missingKey = structuredClone(stream('items'));
    delete missingKey.json_schema.properties.id;
    await assert.rejects(read(missingKey), /primary key id is not present/u);
    await assert.rejects(read(stream('items'), config, [{ type: 'STREAM', stream: {
      stream_descriptor: { name: 'items', namespace: schema }, stream_state: {},
    } }]), /state must be GLOBAL/u);
    await assert.rejects(read(stream('items'), config, [{ type: 'GLOBAL', global: {
      shared_state: { connector: 'another_source' }, stream_states: [],
    } }]), /state does not match/u);
  } finally {
    try {
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
      for (const name of publications) await admin.query(`DROP PUBLICATION IF EXISTS ${name}`);
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
});
