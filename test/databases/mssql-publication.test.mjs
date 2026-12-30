import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import sql from 'mssql';
import { MssqlDestination } from '../../dist/connectors/mssql.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'disable' };

function stream(name, options = {}) {
  return { stream: { name, namespace: 'dbo', json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
    sync_mode: 'full_refresh', destination_sync_mode: 'overwrite', ...options };
}

function mockDatabase(t, options = {}) {
  let committed = new Map([
    ['first', { columns: ['id'], rows: [{ id: 10 }] }],
    ['second', { columns: ['id'], rows: [{ id: 20 }] }],
    ['generation', { columns: ['id', '_airbyte_generation_id'], rows: [{ id: 30, _airbyte_generation_id: 1 }] }],
  ]);
  const events = [];
  const transactions = new WeakMap();
  const names = (statement) => [...statement.matchAll(/\[dbo\]\.\[([^\]]+)\]/gu)].map((match) => match[1]);
  const result = (recordset = []) => ({ recordset });
  t.mock.method(sql.ConnectionPool.prototype, 'connect', async function () { return this; });
  t.mock.method(sql.ConnectionPool.prototype, 'close', async () => {});
  t.mock.method(sql.Transaction.prototype, 'begin', async function () {
    transactions.set(this, { tables: structuredClone(committed), publication: false });
  });
  t.mock.method(sql.Transaction.prototype, 'commit', async function () {
    const transaction = transactions.get(this);
    events.push(transaction.publication ? 'publish-commit' : 'batch-commit');
    if (transaction.publication && options.commitFailure === 'before') throw new Error('commit response failed');
    committed = structuredClone(transaction.tables);
    if (transaction.publication && options.commitFailure === 'after') throw new Error('commit response failed');
  });
  t.mock.method(sql.Transaction.prototype, 'rollback', async function () {
    const transaction = transactions.get(this);
    events.push(transaction?.publication ? 'publish-rollback' : 'batch-rollback');
    if (transaction?.publication && options.rollbackFailure) throw new Error('rollback failed');
  });
  t.mock.method(sql.Request.prototype, 'execute', async function (procedure) {
    assert.equal(procedure, 'sys.sp_rename');
    const transaction = transactions.get(this.parent);
    const tables = transaction?.tables ?? committed;
    if (transaction) transaction.publication = true;
    const oldName = /\[dbo\]\.\[([^\]]+)\]/u.exec(this.parameters.objname.value)?.[1];
    const newName = this.parameters.newname.value;
    if (options.renameFailure === newName) throw new Error('rename failed for ' + newName);
    assert.ok(tables.has(oldName), oldName);
    assert.equal(tables.has(newName), false);
    tables.set(newName, tables.get(oldName));
    tables.delete(oldName);
    events.push('rename ' + newName);
    return result();
  });
  t.mock.method(sql.Request.prototype, 'query', async function (statement) {
    const transaction = transactions.get(this.parent);
    const tables = transaction?.tables ?? committed;
    const parameters = this.parameters;
    if (statement.includes('SELECT TOP (1) tables.object_id AS object_id FROM sys.tables')) {
      const name = options.caseSensitive ? parameters.tableName.value : parameters.tableName.value.toLowerCase();
      const index = [...tables.keys()].indexOf(name);
      return result(index < 0 ? [] : [{ object_id: index + 1 }]);
    }
    if (statement.includes('GROUP BY schema_name, table_name HAVING COUNT(*) > 1')) {
      assert.match(statement, /COLLATE CATALOG_DEFAULT/u);
      assert.ok(Object.keys(parameters).length <= 2000);
      const seen = new Set();
      for (let index = 0; Object.hasOwn(parameters, 'schema' + index); index += 1) {
        const schema_name = parameters['schema' + index].value;
        const table_name = parameters['table' + index].value;
        const key = JSON.stringify(options.caseSensitive ? [schema_name, table_name] : [schema_name, table_name].map((name) => name.toLowerCase()));
        if (seen.has(key)) return result([{ schema_name, table_name }]);
        seen.add(key);
      }
      return result();
    }
    if (statement.includes('SELECT columns.name AS column_name')) {
      return result((tables.get(parameters.tableName.value.toLowerCase())?.columns ?? []).map((column_name) => ({ column_name })));
    }
    if (statement.includes('SELECT indexes.name AS index_name')) {
      return result(options.indexRows ?? [{ index_name: 'existing', is_unique: true, is_disabled: false,
        is_hypothetical: false, has_filter: false, ignore_dup_key: false, column_name: 'id', key_ordinal: 1 }]);
    }
    if (statement.startsWith('SELECT TOP (1) 1 AS found')) return result();
    if (statement.includes('IF SCHEMA_ID')) return result();
    const [name, other] = names(statement);
    if (statement.startsWith('CREATE TABLE')) {
      const columns = [...statement.matchAll(/\[([^\]]+)\]\s+(?:BIGINT|FLOAT|NVARCHAR|BIT)/gu)].map((match) => match[1]);
      assert.ok(name);
      if (options.stageCollision && name.startsWith('airbyte_tmp_')) {
        tables.set(name, { columns: ['id'], rows: [{ id: 99 }] });
        throw new Error('stage name already exists');
      }
      assert.equal(tables.has(name), false);
      tables.set(name, { columns, rows: [] });
    } else if (statement.startsWith('ALTER TABLE')) {
      const column = /ADD \[([^\]]+)\]/u.exec(statement)?.[1];
      if (column && !tables.get(name).columns.includes(column)) tables.get(name).columns.push(column);
    } else if (statement.startsWith('DROP TABLE')) {
      if (options.dropFailure && !transaction) throw new Error('drop failed');
      tables.delete(name);
    } else if (statement.startsWith('DELETE FROM')) {
      if (transaction) transaction.publication = true;
      events.push('delete ' + name);
      if (options.deleteFailure === name) throw new Error('delete failed for ' + name);
      if (options.generationFailure && statement.includes('@minimumGenerationId')) throw new Error('generation cleanup failed');
      if (statement.includes('@minimumGenerationId')) {
        tables.get(name).rows = tables.get(name).rows.filter((row) => row._airbyte_generation_id >= 2);
      } else if (statement.includes('WHERE [id] = @key0')) {
        tables.get(name).rows = tables.get(name).rows.filter((row) => Number(row.id) !== Number(parameters.key0.value));
      } else tables.get(name).rows = [];
    } else if (statement.startsWith('INSERT INTO') && statement.includes('SELECT ')) {
      if (transaction) transaction.publication = true;
      events.push('replace ' + name);
      if (options.insertFailure === name) throw new Error('insert failed for ' + name);
      tables.get(name).rows = structuredClone(tables.get(other).rows);
      options.onReplace?.(name);
    } else if (statement.startsWith('INSERT INTO') && statement.includes('VALUES')) {
      const columns = /\(([^)]+)\)\s+VALUES/u.exec(statement)?.[1].matchAll(/\[([^\]]+)\]/gu);
      const row = Object.fromEntries([...columns].map((match, index) => [match[1], Number(parameters['p' + index].value)]));
      tables.get(name).rows.push(row);
    } else if (statement.startsWith('MERGE ')) {
      const row = { id: Number(parameters.p0.value), _airbyte_generation_id: Number(parameters.p1.value) };
      tables.get(name).rows.push(row);
    } else throw new Error('Unexpected SQL: ' + statement);
    return result();
  });
  return { events, get tables() { return committed; } };
}

async function* messages(names) {
  for (const [index, name] of names.entries()) {
    yield { type: 'RECORD', record: { stream: name, namespace: 'dbo', data: { id: index + 1 }, emitted_at: 1 } };
    yield { type: 'STATE', state: { type: 'STREAM', stream: {
      stream_descriptor: { name, namespace: 'dbo' }, stream_state: { cursor: index + 1 },
    } } };
  }
}

async function publish(streams, names, signal) {
  const states = [];
  const logs = [];
  try {
    for await (const state of new MssqlDestination().write(config, { streams }, messages(names), (message) => logs.push(message), signal)) {
      states.push(state);
    }
    return { states, logs };
  } catch (error) {
    return { states, logs, error };
  }
}

test('SQL Server publishes replacements and generation cleanup in one transaction', async (t) => {
  const db = mockDatabase(t);
  const generation = stream('generation', { sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
    primary_key: [['id']], generation_id: 2, minimum_generation_id: 2 });
  const result = await publish([stream('first'), stream('second'), stream('new'), generation],
    ['first', 'second', 'new', 'generation']);
  assert.ifError(result.error);
  assert.equal(result.states.length, 4);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 1 }]);
  assert.deepEqual(db.tables.get('second').rows, [{ id: 2 }]);
  assert.deepEqual(db.tables.get('new').rows, [{ id: 3 }]);
  assert.equal(db.tables.get('generation').rows.length, 1);
  assert.equal(db.events.filter((event) => event === 'publish-commit').length, 1);
  assert.equal([...db.tables.keys()].some((name) => name.startsWith('airbyte_tmp_')), false);
});

test('SQL Server rolls back every replacement when a later table fails', async (t) => {
  const db = mockDatabase(t, { insertFailure: 'second' });
  const result = await publish([stream('first'), stream('new'), stream('second')], ['first', 'new', 'second']);
  assert.match(result.error.message, /insert failed for second/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.deepEqual(db.tables.get('second').rows, [{ id: 20 }]);
  assert.equal(db.tables.has('new'), false);
  assert.equal([...db.tables.keys()].some((name) => name.startsWith('airbyte_tmp_')), false);
});

test('SQL Server rolls back replacements when a new target cannot be renamed', async (t) => {
  const db = mockDatabase(t, { renameFailure: 'new' });
  const result = await publish([stream('first'), stream('new')], ['first', 'new']);
  assert.match(result.error.message, /rename failed for new/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.equal(db.tables.has('new'), false);
});

test('SQL Server rolls back publication on cancellation between tables', async (t) => {
  const controller = new AbortController();
  const db = mockDatabase(t, { onReplace: () => controller.abort(new Error('cancelled')) });
  const result = await publish([stream('first'), stream('second')], ['first', 'second'], controller.signal);
  assert.match(result.error.message, /cancelled/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.deepEqual(db.tables.get('second').rows, [{ id: 20 }]);
});

test('SQL Server acknowledges committed data when stage cleanup fails', async (t) => {
  const db = mockDatabase(t, { dropFailure: true });
  const result = await publish([stream('first')], ['first']);
  assert.ifError(result.error);
  assert.equal(result.states.length, 1);
  assert.match(result.logs[0].log.message, /Could not remove SQL Server staging table/u);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 1 }]);
});

test('SQL Server leaves an unowned table intact when stage creation fails', async (t) => {
  const db = mockDatabase(t, { stageCollision: true });
  const result = await publish([stream('first')], ['first']);
  assert.match(result.error.message, /stage name already exists/u);
  const stages = [...db.tables].filter(([name]) => name.startsWith('airbyte_tmp_'));
  assert.equal(stages.length, 1);
  assert.deepEqual(stages[0][1].rows, [{ id: 99 }]);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
});

test('SQL Server rolls back replacements when generation cleanup fails', async (t) => {
  const db = mockDatabase(t, { generationFailure: true });
  const generation = stream('generation', { sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
    primary_key: [['id']], generation_id: 2, minimum_generation_id: 2 });
  const result = await publish([stream('first'), generation], ['first', 'generation']);
  assert.match(result.error.message, /generation cleanup failed/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.deepEqual(db.tables.get('generation').rows, [{ id: 30, _airbyte_generation_id: 1 }, { id: 2, _airbyte_generation_id: 2 }]);
});

for (const outcome of ['before', 'after']) {
  test('SQL Server retains stages when the commit outcome is unknown ' + outcome, async (t) => {
    const db = mockDatabase(t, { commitFailure: outcome });
    const result = await publish([stream('first'), stream('second')], ['first', 'second']);
    assert.match(result.error.message, /commit outcome is unknown/u);
    assert.deepEqual(result.states, []);
    assert.deepEqual(db.tables.get('first').rows, [{ id: outcome === 'before' ? 10 : 1 }]);
    assert.equal([...db.tables.keys()].filter((name) => name.startsWith('airbyte_tmp_')).length, 2);
  });
}

test('SQL Server retains stages when rollback fails', async (t) => {
  const db = mockDatabase(t, { insertFailure: 'second', rollbackFailure: true });
  const result = await publish([stream('first'), stream('second')], ['first', 'second']);
  assert.match(result.error.message, /could not be rolled back/u);
  assert.deepEqual(result.states, []);
  assert.equal([...db.tables.keys()].filter((name) => name.startsWith('airbyte_tmp_')).length, 2);
});

test('SQL Server rejects streams resolving to the same table before writing or clearing', async (t) => {
  const db = mockDatabase(t);
  const catalog = { streams: [stream('first'), stream('FIRST')] };
  const destination = new MssqlDestination();
  await assert.rejects(destination.clear(config, catalog), /Multiple streams target Microsoft SQL Server table/u);
  const result = await publish(catalog.streams, ['first', 'FIRST']);
  assert.match(result.error.message, /Multiple streams target Microsoft SQL Server table/u);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.deepEqual(db.events, []);
});

test('SQL Server rejects colliding new names using catalog collation', async (t) => {
  const db = mockDatabase(t);
  const catalog = { streams: [stream('new_table'), stream('NEW_TABLE')] };
  await assert.rejects(new MssqlDestination().clear(config, catalog), /Multiple streams target Microsoft SQL Server table/u);
  const result = await publish(catalog.streams, ['new_table', 'NEW_TABLE']);
  assert.match(result.error.message, /Multiple streams target Microsoft SQL Server table/u);
  assert.equal([...db.tables.keys()].some((name) => name.startsWith('airbyte_tmp_')), false);
  assert.deepEqual(db.events, []);
});

test('SQL Server allows distinct new names in a case-sensitive catalog', async (t) => {
  const db = mockDatabase(t, { caseSensitive: true });
  const result = await publish([stream('new_table'), stream('NEW_TABLE')], ['new_table', 'NEW_TABLE']);
  assert.ifError(result.error);
  assert.deepEqual(db.tables.get('new_table').rows, [{ id: 1 }]);
  assert.deepEqual(db.tables.get('NEW_TABLE').rows, [{ id: 2 }]);
});

for (const [reason, changes] of [
  ['nonunique', { is_unique: false }],
  ['disabled', { is_disabled: true }],
  ['hypothetical', { is_hypothetical: true }],
  ['filtered', { has_filter: true }],
  ['ignore-duplicate-key', { ignore_dup_key: true }],
  ['different key', { column_name: 'other' }],
]) {
  test('SQL Server rejects a matching index name with a ' + reason + ' definition', async (t) => {
    const index = { index_name: 'existing', is_unique: true, is_disabled: false,
      is_hypothetical: false, has_filter: false, ignore_dup_key: false, column_name: 'id', key_ordinal: 1, ...changes };
    const db = mockDatabase(t, { indexRows: [index] });
    const configured = stream('first', { sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
      primary_key: [['id']] });
    const result = await publish([configured], ['first']);
    assert.match(result.error?.message ?? '', /index.*unique, enabled, unfiltered/u);
    assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
    assert.deepEqual(result.states, []);
  });
}

test('SQL Server rejects an index with additional key columns', async (t) => {
  const index = { index_name: 'existing', is_unique: true, is_disabled: false,
    is_hypothetical: false, has_filter: false, ignore_dup_key: false };
  const db = mockDatabase(t, { indexRows: [
    { ...index, column_name: 'id', key_ordinal: 1 },
    { ...index, column_name: 'other', key_ordinal: 2 },
  ] });
  const configured = stream('first', { sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
    primary_key: [['id']] });
  const result = await publish([configured], ['first']);
  assert.match(result.error?.message ?? '', /index.*unique, enabled, unfiltered/u);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
});

test('SQL Server checks catalog collisions across parameter batches', async (t) => {
  const db = mockDatabase(t);
  const streams = Array.from({ length: 501 }, (_, index) => stream('item_' + index));
  streams.push(stream('ITEM_0'));
  await assert.rejects(new MssqlDestination().clear(config, { streams }), /Multiple streams target Microsoft SQL Server table/u);
  assert.deepEqual(db.events, []);
});

test('SQL Server resets selected tables in one transaction', async (t) => {
  const db = mockDatabase(t);
  await new MssqlDestination().clear(config, { streams: [stream('first'), stream('second')] });
  assert.deepEqual(db.tables.get('first').rows, []);
  assert.deepEqual(db.tables.get('second').rows, []);
  assert.equal(db.events.filter((event) => event === 'publish-commit').length, 1);
});

test('SQL Server rolls back earlier resets when a later table fails', async (t) => {
  const db = mockDatabase(t, { deleteFailure: 'second' });
  await assert.rejects(new MssqlDestination().clear(config, { streams: [stream('first'), stream('second')] }), /delete failed for second/u);
  assert.deepEqual(db.tables.get('first').rows, [{ id: 10 }]);
  assert.deepEqual(db.tables.get('second').rows, [{ id: 20 }]);
});

test('SQL Server reports uncertain reset commits with target names', async (t) => {
  mockDatabase(t, { commitFailure: 'before' });
  await assert.rejects(new MssqlDestination().clear(config, { streams: [stream('first')] }), /reset commit outcome is unknown.*\[dbo\]\.\[first\]/u);
});

test('SQL Server applies an explicit CDC truncate marker without a delete marker', async (t) => {
  const db = mockDatabase(t);
  const configured = stream('first', { sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']] });
  configured.stream.json_schema.properties._ab_cdc_truncate = { type: 'boolean' };
  async function* input() {
    yield { type: 'RECORD', record: { stream: 'first', namespace: 'dbo', data: { _ab_cdc_truncate: true }, emitted_at: 1 } };
    yield { type: 'RECORD', record: { stream: 'first', namespace: 'dbo', data: { id: 2 }, emitted_at: 2 } };
  }
  for await (const _state of new MssqlDestination().write(config, { streams: [configured] }, input())) {}
  assert.deepEqual(db.tables.get('first').rows, [{ id: 2, _airbyte_generation_id: 0 }]);
});

test('SQL Server applies CDC tombstones to full-refresh staging tables', async (t) => {
  const db = mockDatabase(t);
  const configured = stream('first', { destination_sync_mode: 'append_dedup', primary_key: [['id']] });
  configured.stream.json_schema.properties._ab_cdc_deleted_at = { type: ['string', 'null'] };
  async function* input() {
    for (const data of [{ id: 1 }, { id: 2 }, { id: 1, _ab_cdc_deleted_at: '2026-12-15T00:00:00Z' }]) {
      yield { type: 'RECORD', record: { stream: 'first', namespace: 'dbo', data, emitted_at: 1 } };
    }
  }
  for await (const _state of new MssqlDestination().write(config, { streams: [configured] }, input())) {}
  assert.deepEqual(db.tables.get('first').rows, [{ id: 2, _airbyte_generation_id: 0 }]);
});

test('SQL Server rolls back live replacements and renames after a later constraint failure', {
  skip: !process.env.AIRBYTE_TEST_MSSQL_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_MSSQL_URL);
  const suffix = randomUUID().replaceAll('-', '');
  const names = ['ab_first_' + suffix, 'ab_new_' + suffix, 'ab_second_' + suffix];
  const connection = { server: url.hostname, port: Number(url.port || 1433),
    database: decodeURIComponent(url.pathname.slice(1)), user: decodeURIComponent(url.username),
    password: decodeURIComponent(url.password), options: { encrypt: false, trustServerCertificate: true } };
  const pool = await new sql.ConnectionPool(connection).connect();
  const settings = { host: connection.server, port: connection.port, database: connection.database,
    username: connection.user, password: connection.password, ssl_mode: 'disable' };
  async function* input(valid) {
    for (const [index, name] of names.entries()) {
      yield { type: 'RECORD', record: { stream: name, namespace: 'dbo',
        data: { id: index === 2 && !valid ? -1 : index + 1 }, emitted_at: 1 } };
      yield { type: 'STATE', state: { type: 'STREAM', stream: {
        stream_descriptor: { name, namespace: 'dbo' }, stream_state: { cursor: index + 1 },
      } } };
    }
  }
  try {
    await pool.request().query('CREATE TABLE dbo.[' + names[0] + '] (id int NOT NULL)');
    await pool.request().query('INSERT INTO dbo.[' + names[0] + '] VALUES (10)');
    await pool.request().query('CREATE TABLE dbo.[' + names[2] + '] (id int NOT NULL CHECK (id > 0))');
    await pool.request().query('INSERT INTO dbo.[' + names[2] + '] VALUES (20)');
    const catalog = { streams: names.map((name) => stream(name)) };
    const states = [];
    await assert.rejects(async () => {
      for await (const state of new MssqlDestination().write(settings, catalog, input(false))) states.push(state);
    });
    assert.deepEqual(states, []);
    const rows = async (name) => (await pool.request().query('SELECT id FROM dbo.[' + name + ']')).recordset;
    assert.deepEqual(await rows(names[0]), [{ id: 10 }]);
    assert.deepEqual(await rows(names[2]), [{ id: 20 }]);
    const exists = await pool.request().input('name', sql.NVarChar(128), 'dbo.' + names[1])
      .query("SELECT OBJECT_ID(@name, 'U') AS id");
    assert.equal(exists.recordset[0].id, null);
    for await (const _state of new MssqlDestination().write(settings, catalog, input(true))) {}
    assert.deepEqual(await rows(names[0]), [{ id: 1 }]);
    assert.deepEqual(await rows(names[1]), [{ id: 2 }]);
    assert.deepEqual(await rows(names[2]), [{ id: 3 }]);
  } finally {
    try {
      for (const name of names) await pool.request().query('DROP TABLE IF EXISTS dbo.[' + name + ']');
    } finally { await pool.close(); }
  }
});

for (const mode of ['append', 'overwrite']) {
  test('SQL Server adds newly observed columns during ' + mode, async (t) => {
    const db = mockDatabase(t);
    const configured = stream('first', { destination_sync_mode: mode });
    async function* input() {
      yield { type: 'RECORD', record: { stream: 'first', namespace: 'dbo', data: { id: 1, extra: 42 }, emitted_at: 1 } };
      yield { type: 'STATE', state: { type: 'STREAM', stream: {
        stream_descriptor: { name: 'first', namespace: 'dbo' }, stream_state: { cursor: 1 },
      } } };
    }
    const states = [];
    for await (const state of new MssqlDestination().write(config, { streams: [configured] }, input())) states.push(state);
    assert.equal(states.length, 1);
    assert.ok(db.tables.get('first').columns.includes('extra'));
    assert.deepEqual(db.tables.get('first').rows, mode === 'append' ? [{ id: 10 }, { id: 1, extra: 42 }] : [{ id: 1, extra: 42 }]);
  });
}
