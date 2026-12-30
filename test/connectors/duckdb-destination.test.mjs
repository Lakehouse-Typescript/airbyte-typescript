import assert from 'node:assert/strict';
import { mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckDBInstance } from '@duckdb/node-api';
import { DuckDbDestination } from '../../dist/connectors/duckdb-destination.js';

const stream = (name, mode) => ({ stream: { name, json_schema: { type: 'object' } },
  sync_mode: 'full_refresh', destination_sync_mode: mode });
const record = (stream, id) => ({ type: 'RECORD', record: { stream, data: { id }, emitted_at: 1000 } });
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };

async function rows(connection, sql) {
  const result = await connection.runAndReadAll(sql);
  try { return result.getRowObjectsJson(); } finally { result.closeSync(); }
}

test('DuckDB stores the configured projection for append and overwrite streams', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-projection-'));
  const path = join(directory, 'destination.duckdb');
  const schema = { type: 'object', properties: {
    id: { type: 'integer' },
    nested: { type: 'object', properties: { kept: { type: 'string' } }, additionalProperties: false },
    open: { type: 'object' },
  }, additionalProperties: false };
  const catalog = { streams: ['items', 'replace'].map((name, index) => ({
    ...stream(name, index === 0 ? 'append' : 'overwrite'), stream: { name, json_schema: schema },
  })) };
  const data = { id: 1, nested: { kept: 'yes', hidden: 'drop' }, open: { extra: 'keep' }, hidden: 'drop' };
  async function* messages() {
    for (const name of ['items', 'replace']) {
      yield { type: 'RECORD', record: { stream: name, data, emitted_at: 1000 } };
    }
  }
  try {
    for await (const _state of new DuckDbDestination().write({ destination_path: path }, catalog, messages())) {}
    const instance = await DuckDBInstance.fromCache(path);
    const connection = await instance.connect();
    try {
      for (const name of ['items', 'replace']) {
        const result = await rows(connection, `SELECT CAST(_airbyte_data AS VARCHAR) AS data FROM _airbyte_raw_${name}`);
        assert.deepEqual(JSON.parse(result[0].data), { id: 1, nested: { kept: 'yes' }, open: { extra: 'keep' } });
      }
    } finally { connection.closeSync(); instance.closeSync(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('DuckDB publishes mixed append and overwrite while preserving append targets', async () => {
  for (const extraColumn of [false, true]) {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-mixed-'));
    const path = join(directory, 'destination.duckdb');
    const instance = await DuckDBInstance.fromCache(path);
    const connection = await instance.connect();
    try {
      await connection.run('CREATE TABLE _airbyte_raw_items (_airbyte_ab_id TEXT PRIMARY KEY, '
        + '_airbyte_emitted_at TIMESTAMP, _airbyte_data JSON' + (extraColumn ? ', label TEXT DEFAULT \'kept\'' : '') + ')');
      await connection.run('CREATE INDEX items_timestamp ON _airbyte_raw_items (_airbyte_emitted_at)');
      await connection.run("INSERT INTO _airbyte_raw_items (_airbyte_ab_id, _airbyte_data) VALUES ('old', '{\"id\":1}')");
      await connection.run('CREATE TABLE _airbyte_raw_replace AS SELECT * FROM _airbyte_raw_items');
      async function* messages() {
        yield record('items', 2);
        yield { type: 'STATE', state };
        await connection.run("INSERT INTO _airbyte_raw_items (_airbyte_ab_id, _airbyte_data) VALUES ('concurrent', '{\"id\":3}')");
        yield record('replace', 4);
      }
      const acknowledgements = [];
      for await (const ack of new DuckDbDestination().write({ destination_path: path, write_batch_size: 1 },
        { streams: [stream('items', 'append'), stream('replace', 'overwrite')] }, messages())) acknowledgements.push(ack);
      assert.deepEqual(acknowledgements, [state]);
      assert.deepEqual((await rows(connection, "SELECT json_extract(_airbyte_data, '$.id') AS id FROM _airbyte_raw_items ORDER BY id"))
        .map((row) => row.id), ['1', '2', '3']);
      assert.deepEqual(await rows(connection, "SELECT index_name FROM duckdb_indexes() WHERE index_name = 'items_timestamp'"),
        [{ index_name: 'items_timestamp' }]);
      if (extraColumn) assert.deepEqual(await rows(connection, 'SELECT DISTINCT label FROM _airbyte_raw_items'), [{ label: 'kept' }]);
      assert.deepEqual((await rows(connection, "SELECT json_extract(_airbyte_data, '$.id') AS id FROM _airbyte_raw_replace"))
        .map((row) => row.id), ['4']);
    } finally {
      connection.closeSync(); instance.closeSync();
      await rm(directory, { recursive: true, force: true });
    }
  }
});

test('DuckDB rolls back all staged publications if an append target rejects records', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-rollback-'));
  const path = join(directory, 'destination.duckdb');
  const instance = await DuckDBInstance.fromCache(path);
  const connection = await instance.connect();
  try {
    await connection.run('CREATE TABLE _airbyte_raw_items (_airbyte_ab_id TEXT PRIMARY KEY, '
      + '_airbyte_emitted_at TIMESTAMP, _airbyte_data JSON, CHECK (_airbyte_ab_id = \'old\'))');
    await connection.run("INSERT INTO _airbyte_raw_items VALUES ('old', NULL, '{\"id\":1}')");
    await connection.run('CREATE TABLE _airbyte_raw_replace AS SELECT * FROM _airbyte_raw_items');
    async function* messages() {
      yield record('replace', 4);
      yield record('items', 2);
      yield { type: 'STATE', state };
    }
    const acknowledgements = [];
    await assert.rejects(async () => {
      for await (const ack of new DuckDbDestination().write({ destination_path: path },
        { streams: [stream('replace', 'overwrite'), stream('items', 'append')] }, messages())) acknowledgements.push(ack);
    }, /CHECK constraint/u);
    assert.deepEqual(acknowledgements, []);
    assert.deepEqual(await rows(connection, 'SELECT _airbyte_ab_id FROM _airbyte_raw_replace'), [{ _airbyte_ab_id: 'old' }]);
    assert.deepEqual(await rows(connection, 'SELECT _airbyte_ab_id FROM _airbyte_raw_items'), [{ _airbyte_ab_id: 'old' }]);
    assert.deepEqual(await rows(connection, "SELECT table_name FROM information_schema.tables WHERE table_name LIKE '_airbyte_stage_%'"), []);
  } finally {
    connection.closeSync(); instance.closeSync();
    await rm(directory, { recursive: true, force: true });
  }
});

test('DuckDB destination ignores tables in attached databases', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-attached-'));
  const path = join(directory, 'destination.duckdb');
  const instance = await DuckDBInstance.fromCache(path);
  const connection = await instance.connect();
  try {
    const attached = join(directory, 'attached.duckdb').replaceAll("'", "''");
    await connection.run(`ATTACH '${attached}' AS other`);
    await connection.run('CREATE TABLE other.main._airbyte_raw_items (_airbyte_ab_id TEXT PRIMARY KEY, '
      + '_airbyte_emitted_at TIMESTAMP, _airbyte_data JSON)');
    await connection.run("INSERT INTO other.main._airbyte_raw_items VALUES ('other', NULL, '{}')");
    const destination = new DuckDbDestination();
    const config = { destination_path: path };
    const catalog = { streams: [stream('items', 'append'), stream('replace', 'overwrite')] };
    assert.deepEqual((await destination.discover(config)).operations, []);
    await destination.clear(config, { streams: [stream('items', 'append')] });
    async function* messages() { yield record('items', 1); yield record('replace', 2); }
    for await (const _ of destination.write(config, catalog, messages())) {}
    assert.deepEqual((await rows(connection, 'SELECT _airbyte_ab_id FROM other.main._airbyte_raw_items')), [{ _airbyte_ab_id: 'other' }]);
    assert.equal((await rows(connection, 'SELECT count(*)::INTEGER AS count FROM main._airbyte_raw_items'))[0].count, 1);
    assert.equal((await destination.discover(config)).operations.length, 4);
  } finally {
    connection.closeSync(); instance.closeSync();
    await rm(directory, { recursive: true, force: true });
  }
});

test('DuckDB shares an instance for symlinked database paths', { skip: process.platform === 'win32' }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-alias-'));
  const path = join(directory, 'destination.duckdb');
  const alias = join(directory, 'alias.duckdb');
  const instance = await DuckDBInstance.fromCache(path);
  const connection = await instance.connect();
  try {
    await connection.run('CREATE TABLE _airbyte_raw_items (_airbyte_ab_id TEXT PRIMARY KEY, '
      + '_airbyte_emitted_at TIMESTAMP, _airbyte_data JSON)');
    await symlink(path, alias);
    async function* messages() { yield record('items', 1); }
    for await (const _ of new DuckDbDestination().write({ destination_path: alias },
      { streams: [stream('items', 'append')] }, messages())) {}
    assert.equal((await rows(connection, 'SELECT count(*)::INTEGER AS count FROM _airbyte_raw_items'))[0].count, 1);
  } finally {
    connection.closeSync(); instance.closeSync();
    await rm(directory, { recursive: true, force: true });
  }
});
