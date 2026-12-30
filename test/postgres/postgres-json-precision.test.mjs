import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { PostgresSourceTypes } from '../../dist/connectors/postgres-types.js';
import { PostgresSource } from '../../dist/connectors/postgres.js';

test('PostgreSQL JSON parsers preserve numbers in values, arrays, and domains', async () => {
  const types = new PostgresSourceTypes();
  await types.load({ query: async () => ({ rows: [
    { oid: '90000', base_oid: '3802', array_oid: '90001' },
    { oid: '90002', base_oid: '90000', array_oid: '90003' },
  ] }) });
  for (const oid of [114, 3802, 90000, 90002]) {
    const parse = types.parser(oid);
    assert.deepEqual(parse('{"id":"9007199254740993","amount":1.2300}').toJson(), { id: '9007199254740993', amount: 1.23 });
    assert.throws(() => parse('{"id":9007199254740993}').toJson(), /number.*precision/iu);
  }
  for (const oid of [199, 3807, 90001, 90003]) {
    const parse = types.parser(oid);
    const [value, empty] = parse(String.raw`{"{\"id\":1}",NULL}`);
    assert.deepEqual(value.toJson(), { id: 1 });
    assert.equal(empty, null);
    assert.throws(() => parse(String.raw`{"{\"id\":9007199254740993}"}`)[0].toJson(), /number.*precision/iu);
  }
});

async function verifyPostgresJson(connectionString, cdc) {
  const url = new URL(connectionString);
  const suffix = randomUUID().replaceAll('-', '');
  const schema = 'ab_json_' + suffix;
  const slot = 'ab_slot_' + suffix;
  const publication = 'ab_pub_' + suffix;
  const config = { host: url.searchParams.get('host') ?? url.hostname, port: Number(url.port || 5432),
    database: decodeURIComponent(url.pathname.slice(1)), username: decodeURIComponent(url.username), ssl_mode: 'disable',
    schemas: [schema], ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    ...(cdc ? { replication_method: { method: 'CDC', replication_slot: slot, publication } } : {}) };
  const admin = new pg.Pool({ connectionString });
  const source = new PostgresSource();
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE DOMAIN ${schema}.json_domain AS jsonb`);
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, doc json, binary_doc jsonb,
      docs jsonb[], domain_doc ${schema}.json_domain, domain_docs ${schema}.json_domain[])`);
    const safe = '{"id":"9007199254740993","amount":1.2300}';
    await admin.query(`INSERT INTO ${schema}.items VALUES (1, $1::json, $1::jsonb,
      ARRAY[$1::jsonb, NULL], $1::${schema}.json_domain, ARRAY[$1::${schema}.json_domain, NULL])`, [safe]);
    if (cdc) {
      await admin.query(`CREATE PUBLICATION ${publication} FOR TABLE ${schema}.items`);
      await admin.query('SELECT * FROM pg_create_logical_replication_slot($1, $2)', [slot, 'pgoutput']);
    }
    const stream = (await source.discover(config)).streams.find((entry) => entry.name === 'items');
    const catalog = { streams: [{ stream, sync_mode: cdc ? 'incremental' : 'full_refresh', destination_sync_mode: 'append' }] };
    const read = async (state) => {
      const messages = [];
      try {
        for await (const message of source.read(config, catalog, state ? [state] : undefined, AbortSignal.timeout(60000))) {
          messages.push(message);
        }
      } catch (error) {
        error.messages = messages;
        throw error;
      }
      return messages;
    };
    const initial = await read();
    const data = initial.find((message) => message.type === 'RECORD').record.data;
    const expected = { id: '9007199254740993', amount: 1.23 };
    assert.deepEqual(data.doc, expected);
    assert.deepEqual(data.binary_doc, expected);
    assert.deepEqual(data.docs, [expected, null]);
    assert.deepEqual(data.domain_doc, expected);
    assert.deepEqual(data.domain_docs, [expected, null]);
    const checkpoint = initial.findLast((message) => message.type === 'STATE')?.state;
    await admin.query(`UPDATE ${schema}.items SET domain_docs = ARRAY[$1::${schema}.json_domain] WHERE id = 1`,
      ['{"id":9007199254740993}']);
    await assert.rejects(read(cdc ? checkpoint : undefined), (error) => {
      assert.match(error.message, /number.*precision/iu);
      assert.equal(error.messages.some((message) => message.type === 'RECORD'), false);
      return true;
    });
  } finally {
    try {
      if (cdc) {
        await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active', [slot]);
        await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`);
      }
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally { await admin.end(); }
  }
}

for (const [name, variable, cdc] of [['snapshot', 'AIRBYTE_TEST_POSTGRES_URL', false], ['CDC', 'AIRBYTE_TEST_POSTGRES_CDC_URL', true]]) {
  test('PostgreSQL ' + name + ' checks JSON precision', { skip: !process.env[variable], timeout: 90000 }, async () => {
    await verifyPostgresJson(process.env[variable], cdc);
  });
}
