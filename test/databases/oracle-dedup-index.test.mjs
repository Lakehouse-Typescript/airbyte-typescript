import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleDestination } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' } };
const configured = { stream: { name: 'ITEMS', namespace: 'APP', json_schema: { type: 'object',
  properties: { ID: { type: 'integer' }, NAME: { type: 'string' } } } },
sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['ID']] };

test('Oracle validates existing keys before creating a deduplication index', async (t) => {
  let scenario;
  let calls;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async close() {}, async commit() {}, async rollback() {},
    async execute(sql) {
      calls.push(sql);
      if (sql.includes('FROM all_tables')) return { rows: [{ TABLE_NAME: 'ITEMS' }] };
      if (sql.includes('FROM all_tab_columns')) return { rows: [
        { COLUMN_NAME: 'ID', DATA_TYPE: scenario.type ?? 'NUMBER' },
        { COLUMN_NAME: 'NAME', DATA_TYPE: 'CLOB' },
        { COLUMN_NAME: '_AIRBYTE_GENERATION_ID', DATA_TYPE: 'NUMBER' },
      ] };
      if (sql.includes('FROM all_indexes')) return { rows: scenario.indexes ?? [] };
      if (sql.includes('IS NULL') && sql.includes('ROWNUM')) return { rows: scenario.nullKey ? [{ FOUND: 1 }] : [] };
      if (sql.includes('HAVING COUNT(*)')) return { rows: scenario.duplicateKey ? [{ FOUND: 1 }] : [] };
      return {};
    },
    async executeMany(sql) { calls.push(sql); },
  }));
  async function run() {
    calls = [];
    async function* records() {
      yield { type: 'RECORD', record: { stream: 'ITEMS', namespace: 'APP', emitted_at: 1,
        data: { ID: 1, NAME: 'one' } } };
    }
    for await (const _state of new OracleDestination().write(config, { streams: [configured] }, records())) {}
  }

  scenario = {};
  await run();
  assert.equal(calls.filter((sql) => sql.startsWith('CREATE UNIQUE INDEX')).length, 1);
  assert.ok(calls.findIndex((sql) => sql.includes('HAVING COUNT(*)')) < calls.findIndex((sql) => sql.startsWith('MERGE INTO')));

  scenario = { indexes: [{ INDEX_NAME: 'EXISTING', COLUMN_NAME: 'ID' }] };
  await run();
  assert.equal(calls.some((sql) => sql.startsWith('CREATE UNIQUE INDEX')), false);
  assert.equal(calls.some((sql) => sql.includes('HAVING COUNT(*)')), false);

  const hash = createHash('sha256').update(JSON.stringify(['APP', 'ITEMS', ['ID']])).digest('hex');
  const indexName = 'AIRBYTEPK_' + hash.slice(0, 20).toUpperCase();
  for (const [settings, expected] of [
    [{ indexes: [{ INDEX_NAME: indexName, COLUMN_NAME: 'NAME' }] }, /incompatible.*index/u],
    [{ nullKey: true }, /null primary key/u],
    [{ duplicateKey: true }, /duplicate primary keys/u],
    [{ type: 'CLOB' }, /indexable column type/u],
  ]) {
    scenario = settings;
    await assert.rejects(run(), expected);
    assert.equal(calls.some((sql) => sql.startsWith('MERGE INTO')), false);
    assert.equal(calls.some((sql) => sql.startsWith('CREATE UNIQUE INDEX')), false);
  }
});
