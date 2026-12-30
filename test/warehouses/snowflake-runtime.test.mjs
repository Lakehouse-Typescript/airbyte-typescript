import assert from 'node:assert/strict';
import { generateKeyPairSync } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { Readable } from 'node:stream';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import snowflake from 'snowflake-sdk';
import { SnowflakeDestination, SnowflakeSource } from '../../dist/connectors/snowflake.js';

const config = { host: 'account.snowflakecomputing.com', role: 'ROLE', warehouse: 'WAREHOUSE',
  database: 'DB', schema: 'PUBLIC', credentials: { auth_type: 'username/password', username: 'user', password: 'password' } };
const schema = { type: 'object', required: ['ID'], properties: {
  ID: { type: 'integer' }, NAME: { type: ['null', 'string'] }, AMOUNT: { type: 'number' },
  DETAILS: { type: 'object' }, _ab_cdc_deleted_at: { type: ['null', 'string'] }, _ab_cdc_truncate: { type: 'boolean' },
} };
const stream = { name: 'ITEMS', namespace: 'PUBLIC', json_schema: schema, source_defined_primary_key: [['ID']] };
const catalog = (mode = 'append', syncMode = 'full_refresh') => ({ streams: [{
  stream, sync_mode: syncMode, destination_sync_mode: mode, generation_id: 3, minimum_generation_id: 2,
}] });
const row = (data) => ({ type: 'RECORD', record: { stream: 'ITEMS', namespace: 'PUBLIC', emitted_at: 100, data } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'ITEMS', namespace: 'PUBLIC' }, stream_state: { id: 1 },
} } };
async function* messages(...entries) { yield* entries; }
async function collect(iterator) { const result = []; for await (const entry of iterator) result.push(entry); return result; }

function mockSnowflake(t, options = {}) {
  const queries = [];
  const files = [];
  const connections = [];
  let closed = 0;
  const columns = [
    { COLUMN_NAME: 'ID', DATA_TYPE: 'NUMBER', IS_NULLABLE: 'NO', ORDINAL_POSITION: 1, NUMERIC_PRECISION: 38, NUMERIC_SCALE: 0 },
    { COLUMN_NAME: 'UPDATED', DATA_TYPE: 'TIMESTAMP_NTZ', IS_NULLABLE: 'NO', ORDINAL_POSITION: 2 },
    { COLUMN_NAME: 'ACTIVE', DATA_TYPE: 'BOOLEAN', IS_NULLABLE: 'YES', ORDINAL_POSITION: 3 },
    { COLUMN_NAME: 'DATA', DATA_TYPE: 'VARIANT', IS_NULLABLE: 'YES', ORDINAL_POSITION: 4 },
    { COLUMN_NAME: 'BINARY', DATA_TYPE: 'BINARY', IS_NULLABLE: 'YES', ORDINAL_POSITION: 5 },
    { COLUMN_NAME: 'SECRET', DATA_TYPE: 'VARCHAR', IS_NULLABLE: 'YES', ORDINAL_POSITION: 6 },
  ].map((column) => ({ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', ...column }));
  t.mock.method(snowflake, 'createConnection', (settings) => {
    connections.push(settings);
    return {
      async connectAsync() { if (options.connectFailure) throw new Error('connection failed'); },
      destroy(callback) { closed++; callback(); },
      execute({ sqlText, binds, complete }) {
        queries.push({ sqlText, binds });
        let rows = [];
        let error;
        if (options.fail && sqlText.includes(options.fail)) error = new Error('query failed');
        else if (sqlText.includes('TABLE_CONSTRAINTS')) rows = [{ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', COLUMN_NAME: 'ID' }];
        else if (sqlText.includes('INFORMATION_SCHEMA.COLUMNS')) rows = columns;
        else if (sqlText.includes('AS TABLE_EXISTS')) rows = options.exists ? [{ TABLE_EXISTS: 1 }] : [];
        else if (sqlText.includes('INFORMATION_SCHEMA.TABLES')) rows = [{ TABLE_SCHEMA: 'PUBLIC', TABLE_NAME: 'ITEMS', TABLE_TYPE: 'BASE TABLE' }];
        else if (sqlText.includes('LIMIT 0') && sqlText.includes('"SECRET"')) error = new Error('column denied');
        else if (sqlText.includes('AS LAST_TRUNCATE')) rows = [{ LAST_TRUNCATE: 2 }];
        else if (sqlText.startsWith('SELECT *')) rows = [{
          ID: '123', UPDATED: '2024-02-01 12:00:00', ACTIVE: 'true', DATA: { x: 1 }, BINARY: Buffer.from('abc'),
        }];
        else if (sqlText.startsWith('PUT ')) {
          const path = /PUT '([^']+)'/u.exec(sqlText)[1];
          files.push(readFileSync(fileURLToPath(path), 'utf8').trim().split('\n').map(JSON.parse));
        }
        const statement = { streamRows: () => Readable.from(rows), cancel: (callback) => callback() };
        queueMicrotask(() => complete(error, statement));
        return statement;
      },
    };
  });
  return { queries, files, connections, closed: () => closed };
}

test('Snowflake source discovers readable columns and converts streamed values', async (t) => {
  const store = mockSnowflake(t);
  const source = new SnowflakeSource();
  const settings = { ...config, cursor_fields: { ITEMS: 'UPDATED' }, jdbc_url_params: 'QUERY_TAG=sync' };
  assert.equal((await source.check(settings)).status, 'SUCCEEDED');
  const discovered = await source.discover(settings);
  const item = discovered.streams[0];
  assert.deepEqual(item.source_defined_primary_key, [['ID']]);
  assert.deepEqual(item.default_cursor_field, ['UPDATED']);
  assert.equal(item.json_schema.properties.SECRET, undefined);
  assert.equal(item.json_schema.properties.BINARY.contentEncoding, 'base64');
  const result = await collect(source.read(settings, { streams: [{
    stream: item, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] }));
  assert.deepEqual(result[0].record.data, { ID: 123, UPDATED: '2024-02-01 12:00:00', ACTIVE: true,
    DATA: '{"x":1}', BINARY: 'YWJj' });
  assert.equal(result.at(-1).type, 'STATE');
  assert.ok(store.queries.some(({ sqlText }) => sqlText.startsWith('ALTER SESSION SET QUERY_TAG')));
  assert.equal(store.closed(), 3);
});

test('Snowflake destination stages append batches and acknowledges after copy', async (t) => {
  const store = mockSnowflake(t);
  const destination = new SnowflakeDestination();
  const settings = { ...config, write_batch_size: 1, number_data_type: 'NUMBER(38,9)' };
  assert.equal((await destination.check(settings)).status, 'SUCCEEDED');
  const result = await collect(destination.write(settings, catalog(), messages(
    row({ ID: 1, NAME: ' User01 ', AMOUNT: 1.25, DETAILS: { label: ' value ' } }), state,
  )));
  assert.deepEqual(result, [state.state]);
  assert.equal(store.files[0][0].data.NAME, 'User01');
  assert.equal(store.files[0][0].data.DETAILS.label, 'value');
  assert.equal(store.files[0][0].generationId, 3);
  assert.ok(store.queries.some(({ sqlText }) => sqlText.includes('COPY INTO') && sqlText.includes('NUMBER(38,9)')));
  assert.ok(store.queries.some(({ sqlText }) => sqlText.startsWith('REMOVE ')));
});

test('Snowflake dedup accepts keyless CDC truncation and applies deletes', async (t) => {
  const store = mockSnowflake(t, { exists: true });
  const destination = new SnowflakeDestination();
  const result = await collect(destination.write(config, catalog('append_dedup', 'incremental'), messages(
    row({ ID: 1, NAME: 'One' }), row({ ID: 2, _ab_cdc_deleted_at: '2024-01-01' }),
    row({ _ab_cdc_truncate: true }), row({ ID: 3, NAME: 'Three' }), state,
  )));
  assert.deepEqual(result, [state.state]);
  assert.equal(store.files[0][1].isDeleted, true);
  assert.equal(store.files[0][2].isTruncate, true);
  assert.ok(store.queries.some(({ sqlText }) => sqlText.startsWith('TRUNCATE TABLE')));
  assert.ok(store.queries.some(({ sqlText }) => sqlText.includes('MERGE INTO') && sqlText.includes('THEN DELETE')));
  await assert.rejects(collect(destination.write(config, catalog('append_dedup', 'incremental'), messages(row({ NAME: 'Missing' })))), /primary key/u);
});

for (const exists of [true, false]) {
  test('Snowflake publishes a full-refresh replacement when target exists: ' + exists, async (t) => {
    const store = mockSnowflake(t, { exists });
    const destination = new SnowflakeDestination();
    assert.deepEqual(await collect(destination.write(config, catalog('append_dedup'), messages(row({ ID: 1 }), state))), [state.state]);
    const sql = store.queries.map(({ sqlText }) => sqlText).join('\n');
    assert.match(sql, /INSERT INTO/u);
    assert.match(sql, exists ? /SWAP WITH/u : /RENAME TO/u);
    await destination.clear(config, catalog());
    if (exists) assert.match(store.queries.at(-1).sqlText, /TRUNCATE TABLE/u);
  });
}

test('Snowflake closes connections and removes staging tables after failures', async (t) => {
  const store = mockSnowflake(t, { fail: 'COPY INTO' });
  const destination = new SnowflakeDestination();
  await assert.rejects(collect(destination.write(config, catalog('overwrite'), messages(row({ ID: 1 }), state))), /query failed/u);
  assert.ok(store.queries.some(({ sqlText }) => sqlText.startsWith('DROP TABLE IF EXISTS')));
  assert.equal(store.closed(), 1);
  assert.equal((await destination.check({ ...config, number_data_type: 'invalid' })).status, 'FAILED');
  assert.equal((await new SnowflakeSource().check({ ...config, credentials: { auth_type: 'invalid' } })).status, 'FAILED');
});

test('Snowflake accepts token and key-pair authentication', async (t) => {
  const store = mockSnowflake(t);
  const source = new SnowflakeSource();
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const key = privateKey.export({ type: 'pkcs8', format: 'pem' });
  assert.equal((await source.check({ ...config, credentials: {
    auth_type: 'Key Pair Authentication', username: 'user', private_key: key,
  } })).status, 'SUCCEEDED');
  assert.equal((await source.check({ ...config, credentials: {
    auth_type: 'Programmatic Access Token', programmatic_access_token: 'token',
  } })).status, 'SUCCEEDED');
  assert.equal(store.connections.length, 2);
});

test('Snowflake maps destination schema types and validates stream definitions', async (t) => {
  const store = mockSnowflake(t);
  const destination = new SnowflakeDestination();
  const fields = {
    ID: { type: 'integer' }, FLAG: { type: 'boolean' }, AMOUNT: { type: 'number' },
    DAY: { type: 'string', format: 'date' }, CLOCK: { type: 'string', format: 'time' },
    INSTANT: { type: 'string', format: 'date-time' },
    LOCAL: { type: 'string', airbyte_type: 'timestamp_without_timezone' },
    OFFSET: { type: 'string', airbyte_type: 'timestamp_with_timezone' },
    BIG: { type: 'string', airbyte_type: 'big_integer' },
    NESTED: { type: 'object' }, LIST: { type: 'array' }, MIXED: { type: ['string', 'integer', 'null'] },
  };
  const configured = structuredClone(catalog());
  configured.streams[0].stream.json_schema = { type: 'object', required: ['ID'], properties: fields };
  assert.deepEqual(await collect(destination.write({ ...config, number_data_type: 'NUMBER(38,9)' }, configured, messages())), []);
  const create = store.queries.find(({ sqlText }) => sqlText.includes('CREATE TABLE'))?.sqlText;
  for (const definition of ['"ID" NUMBER(38,0)', '"FLAG" BOOLEAN', '"AMOUNT" NUMBER(38,9)',
    '"DAY" DATE', '"CLOCK" TIME', '"INSTANT" TIMESTAMP_TZ', '"LOCAL" TIMESTAMP_NTZ',
    '"OFFSET" TIMESTAMP_TZ', '"BIG" VARCHAR', '"NESTED" VARIANT', '"LIST" VARIANT', '"MIXED" VARIANT']) {
    assert.ok(create.includes(definition), definition);
  }

  const invalid = [
    [c => { c.streams[0].destination_sync_mode = 'overwrite'; c.streams[0].sync_mode = 'incremental'; }, /must use full_refresh/u],
    [c => { c.streams[0].destination_object_name = ' '; }, /table name.*invalid/u],
    [c => { c.streams[0].stream.namespace = '\0'; }, /schema.*invalid/u],
    [c => { c.streams.push(structuredClone(c.streams[0])); }, /Multiple streams target/u],
    [c => { c.streams[0].stream.json_schema = { type: 'object', properties: {} }; }, /at least one schema field/u],
    [c => { c.streams[0].stream.json_schema.properties._AIRBYTE_RAW_ID = { type: 'string' }; }, /reserved field/u],
    [c => { c.streams[0].stream.json_schema.properties[''] = { type: 'string' }; }, /invalid field name/u],
    [c => { delete c.streams[0].stream.source_defined_primary_key; }, /requires a primary key/u],
    [c => { c.streams[0].primary_key = [['ID', 'nested']]; }, /top-level columns/u],
    [c => { c.streams[0].primary_key = [['missing']]; }, /not present/u],
    [c => { c.streams[0].primary_key = [['NAME']]; }, /non-null scalar/u],
    [c => { c.streams[0].primary_key = [['DETAILS']]; }, /non-null scalar/u],
    [c => { c.streams[0].primary_key = [['ID'], ['ID']]; }, /more than once/u],
    [c => { c.streams[0].minimum_generation_id = 4; }, /cannot exceed/u],
    [c => { c.streams[0].generation_id = -1; }, /non-negative/u],
  ];
  for (const [change, error] of invalid) {
    const input = structuredClone(catalog('append_dedup'));
    change(input);
    await assert.rejects(collect(destination.write(config, input, messages())), error);
  }
  for (const [setting, error] of [
    [{ cdc_deletion_mode: 'unknown' }, /cdc_deletion_mode/u],
    [{ trim_space: 'yes' }, /trim_space/u],
    [{ retention_period_days: 91 }, /retention_period_days/u],
    [{ write_batch_size: 0 }, /write_batch_size/u],
  ]) await assert.rejects(collect(destination.write({ ...config, ...setting }, catalog(), messages())), error);
});

test('Snowflake rejects records for unknown streams and missing dedup keys', async (t) => {
  const store = mockSnowflake(t);
  const destination = new SnowflakeDestination();
  const unknown = { ...row({ ID: 1 }), record: { ...row({ ID: 1 }).record, stream: 'OTHER' } };
  await assert.rejects(collect(destination.write(config, catalog(), messages(unknown))), /unconfigured stream OTHER/u);
  await assert.rejects(collect(destination.write(config, catalog('append_dedup'), messages(row({ ID: null })))), /missing primary key ID/u);
  assert.ok(store.queries.some(({ sqlText }) => sqlText.startsWith('DROP TABLE IF EXISTS')));
});
