import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { DuckDBInstance } from '@duckdb/node-api';
import { DatabricksDestination } from '../../dist/connectors/databricks-destination.js';

const config = { hostname: 'example.databricks.net', http_path: '/sql/warehouse', database: 'catalog',
  schema: 'schema', authentication: { auth_type: 'Personal Access Token', personal_access_token: 'test' },
  write_batch_size: 2 };
const stream = { name: 'items', json_schema: { type: 'object', properties: {
  id: { type: 'integer' }, value: { type: 'string' }, detail: { type: ['string', 'null'] },
} }, source_defined_primary_key: [['id']] };
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };

function sqlForDuckDb(sql) {
  return sql.replace(/`[^`]+`\.`[^`]+`\.(`[^`]+`)/gu, '$1')
    .replaceAll('`', '"').replaceAll(' USING DELTA', '').replaceAll('ARRAY<INT>', 'INTEGER[]')
    .replace(/UPDATE SET ([\s\S]*?)(?=WHEN NOT MATCHED)/gu,
      (_, assignments) => 'UPDATE SET ' + assignments.replace(/target\."([^"]+)"(?=\s*=)/gu, '"$1"'));
}

function literal(value) {
  if (value === null) return 'NULL';
  if (Array.isArray(value)) return '[' + value.map(literal).join(', ') + ']';
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  return "'" + String(value).replaceAll("'", "''") + "'";
}

function fakeClient(connection, statements) {
  const uploads = new Map();
  const session = {
    async executeStatement(sql, options) {
      statements.push(sql);
      let rows = [];
      const put = /^PUT '([^']+)' INTO '([^']+)'/u.exec(sql);
      const copy = /^COPY INTO (\S+) FROM '([^']+)'/u.exec(sql);
      if (put) {
        uploads.set(put[2], (await readFile(put[1], 'utf8')).trim().split('\n').map(JSON.parse));
      } else if (copy) {
        const records = uploads.get(copy[2]);
        const columns = Object.keys(records[0]);
        const values = records.map((record) => '(' + columns.map((column) => literal(record[column])).join(', ') + ')');
        await connection.run(`INSERT INTO ${sqlForDuckDb(copy[1])} (${columns.map((column) => '"' + column + '"').join(', ')}) VALUES ${values.join(', ')}`);
      } else if (/^(CREATE SCHEMA|CREATE VOLUME|ALTER TABLE|REMOVE|SELECT column_name)/u.test(sql)) {
        rows = [];
      } else {
        rows = (await connection.runAndReadAll(sqlForDuckDb(sql))).getRowObjectsJson();
      }
      return { async finished() {}, async fetchAll() { return rows; }, async close() {} };
    },
    async close() {},
  };
  return { async connect() {}, async openSession() { return session; }, async close() {} };
}

test('Databricks dedup applies ordered deletes, truncation, and generations', async () => {
  const database = await DuckDBInstance.create();
  const connection = await database.connect();
  await connection.run('CREATE MACRO named_struct(k, v) AS struct_pack(value := v)');
  const statements = [];
  const destination = new DatabricksDestination({ clientFactory: () => fakeClient(connection, statements) });
  async function write(data, syncMode, generation, minimum) {
    const catalog = { streams: [{ stream, sync_mode: syncMode, destination_sync_mode: 'append_dedup',
      generation_id: generation, minimum_generation_id: minimum }] };
    async function* messages() {
      for (const row of data) yield { type: 'RECORD', record: { stream: 'items', data: row, emitted_at: 1700000000000 } };
      yield { type: 'STATE', state };
    }
    const states = [];
    for await (const entry of destination.write(config, catalog, messages())) states.push(entry);
    assert.deepEqual(states, [state]);
  }
  async function rows() {
    return (await connection.runAndReadAll('SELECT id, value, detail, _airbyte_generation_id AS generation FROM items ORDER BY id'))
      .getRowObjectsJson().map((row) => ({ ...row, id: Number(row.id), generation: Number(row.generation) }));
  }
  try {
    await write([{ id: 1, value: 'old' }, { id: 2, value: 'first', detail: 'kept' }, { id: 2, value: 'latest' }], 'full_refresh', 1, 1);
    assert.deepEqual(await rows(), [{ id: 1, value: 'old', detail: null, generation: 1 },
      { id: 2, value: 'latest', detail: 'kept', generation: 1 }]);
    await write([{ id: 1, _ab_cdc_deleted_at: 'now' }, { id: 2, value: 'updated' }, { id: 3, value: 'new' }],
      'incremental', 2, 2);
    assert.deepEqual(await rows(), [{ id: 2, value: 'updated', detail: 'kept', generation: 2 },
      { id: 3, value: 'new', detail: null, generation: 2 }]);
    await write([{ id: 2, detail: null }, { id: 2, value: 'latest' }, { id: 3, detail: 'added' }], 'incremental', 2, 0);
    assert.deepEqual(await rows(), [{ id: 2, value: 'latest', detail: null, generation: 2 },
      { id: 3, value: 'new', detail: 'added', generation: 2 }]);
    await write([{ id: 4, value: 'before' }, { _ab_cdc_truncate: true }, { id: 5, value: 'first', detail: 'discarded' },
      { id: 5, _ab_cdc_deleted_at: 'now' }, { id: 5, value: 'restored' }, { id: 6, value: 'last' }], 'incremental', 3, 0);
    assert.deepEqual(await rows(), [{ id: 5, value: 'restored', detail: null, generation: 3 },
      { id: 6, value: 'last', detail: null, generation: 3 }]);
    assert.ok(statements.some((sql) => sql.includes('WHEN MATCHED AND source.\`_airbyte_is_deleted\` = TRUE THEN DELETE')));
    assert.ok(statements.some((sql) => sql.includes('WHEN NOT MATCHED BY SOURCE')));
    await assert.rejects(write([{ value: 'missing key' }], 'incremental', 4, 0), /missing primary key/u);
    await assert.rejects(write([], 'incremental', 1, 2), /cannot exceed/u);
  } finally {
    connection.closeSync();
    database.closeSync();
  }
});

test('Databricks keeps acknowledgements isolated from message observers', async () => {
  const database = await DuckDBInstance.create();
  const connection = await database.connect();
  await connection.run('CREATE MACRO named_struct(k, v) AS struct_pack(value := v)');
  const destination = new DatabricksDestination({ clientFactory: () => fakeClient(connection, []) });
  async function* messages() {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1, value: 'one' }, emitted_at: 1700000000000 } };
    yield { type: 'STATE', state };
  }
  try {
    const acknowledgements = [];
    const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append_dedup',
      generation_id: 1, minimum_generation_id: 1 }] };
    for await (const ack of destination.write(config, catalog, messages(), (message) => {
      if (message.type === 'STATE') message.state.stream.stream_state.offset = 999;
    })) acknowledgements.push(ack);
    assert.equal(acknowledgements[0].stream.stream_state.offset, 1);
    assert.equal(state.stream.stream_state.offset, 1);
  } finally {
    connection.closeSync();
    database.closeSync();
  }
});
