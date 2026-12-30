import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleDestination } from '../../dist/connectors/oracle.js';

const config = { host: 'localhost', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' } };

function stream(name, extra = {}) {
  return { stream: { name, namespace: 'APP', json_schema: { type: 'object', properties: {
    ID: { type: 'integer' }, ...extra,
  } } }, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' };
}

function mockDatabase(t, options = {}) {
  let committed = new Map([
    ['FIRST', { columns: ['ID'], rows: [{ ID: 10 }] }],
    ['SECOND', { columns: ['ID'], rows: [{ ID: 20 }] }],
    ['GENERATION', { columns: ['ID', '_AIRBYTE_GENERATION_ID'], rows: [{ ID: 30, _AIRBYTE_GENERATION_ID: 1 }] }],
  ]);
  let working = structuredClone(committed);
  let publishing = false;
  let closed = false;
  const events = [];
  const target = (sql) => /"APP"\."([^"]+)"/u.exec(sql)?.[1];
  const ddl = (sql, action) => {
    assert.equal(publishing, false, 'DDL must precede publication data changes');
    events.push(['ddl', sql]);
    committed = structuredClone(working);
    action();
    committed = structuredClone(working);
  };
  const connection = {
    async close() { closed = true; },
    async break() {},
    async commit() {
      events.push([publishing ? 'publish-commit' : 'commit']);
      if (publishing && options.commitFailure === 'before') throw new Error('commit response failed');
      committed = structuredClone(working);
      if (publishing && options.commitFailure === 'after') throw new Error('commit response failed');
      publishing = false;
    },
    async rollback() {
      events.push(['rollback']);
      if (options.rollbackFailure) throw new Error('rollback failed');
      working = structuredClone(committed);
      publishing = false;
    },
    async execute(sql, binds = [], execution = {}) {
      if (sql.startsWith('ALTER SESSION')) {
        assert.equal(sql, "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
        return {};
      }
      if (sql.includes('FROM all_tables')) return { rows: working.has(binds.table_name) ? [{ TABLE_NAME: binds.table_name }] : [] };
      if (sql.includes('FROM all_tab_columns')) return { rows: (working.get(binds.table_name)?.columns ?? [])
        .map((name) => ({ COLUMN_NAME: name, DATA_TYPE: 'NUMBER' })) };
      if (sql.includes('FROM all_indexes')) {
        if (options.keyFailure) throw new Error('key setup failed');
        return { rows: [{ INDEX_NAME: 'PK', COLUMN_NAME: 'ID' }] };
      }
      const name = target(sql);
      assert.ok(name, sql);
      if (sql.startsWith('CREATE TABLE')) {
        const columns = [...sql.matchAll(/"([^"]+)"\s+(?:NUMBER|CLOB|VARCHAR2)/gu)].map((match) => match[1]);
        ddl(sql, () => {
          assert.equal(working.has(name), false, name);
          working.set(name, { columns, rows: [] });
        });
      } else if (sql.startsWith('ALTER TABLE')) {
        const column = /ADD \("([^"]+)"/u.exec(sql)?.[1];
        assert.ok(column, sql);
        ddl(sql, () => working.get(name).columns.push(column));
      } else if (sql.startsWith('DROP TABLE')) {
        if (options.dropFailure && name.startsWith('AB_TMP_')) throw new Error('drop failed');
        ddl(sql, () => working.delete(name));
      } else if (sql.startsWith('DELETE FROM')) {
        assert.equal(execution.autoCommit, false);
        publishing = true;
        events.push(['delete', name]);
        if (options.generationFailure && sql.includes('WHERE')) throw new Error('generation cleanup failed');
        if (sql.includes('WHERE')) working.get(name).rows = working.get(name).rows.filter((row) => row._AIRBYTE_GENERATION_ID >= 2);
        else working.get(name).rows = [];
      } else if (sql.startsWith('INSERT INTO')) {
        assert.equal(execution.autoCommit, false);
        const names = [...sql.matchAll(/"APP"\."([^"]+)"/gu)].map((match) => match[1]);
        events.push(['insert', name]);
        if (options.insertFailure === name) throw new Error('insert failed for ' + name);
        working.get(name).rows = structuredClone(working.get(names[1]).rows);
        options.onInsert?.(name, working, committed);
      } else throw new Error('Unexpected SQL: ' + sql);
      return {};
    },
    async executeMany(sql, binds) {
      const name = target(sql);
      const table = working.get(name);
      assert.ok(table, name);
      for (const row of binds) table.rows.push(Object.fromEntries(table.columns.map((column, index) => [
        column, sql.includes('TO_NUMBER(:c' + index + ')') ? Number(row['c' + index]) : row['c' + index],
      ])));
    },
  };
  t.mock.method(oracledb, 'getConnection', async () => connection);
  return { events, get tables() { return committed; }, get closed() { return closed; } };
}

async function* messages(names) {
  for (const [index, name] of names.entries()) {
    yield { type: 'RECORD', record: { stream: name, namespace: 'APP', data: { ID: index + 1, EXTRA: 100 }, emitted_at: 1 } };
    yield { type: 'STATE', state: { type: 'STREAM', stream: {
      stream_descriptor: { name, namespace: 'APP' }, stream_state: { cursor: index + 1 },
    } } };
  }
}

async function publish(catalog, names, options = {}) {
  const states = [];
  const logs = [];
  try {
    for await (const state of new OracleDestination().write(config, catalog, messages(names), (message) => logs.push(message), options.signal)) {
      states.push(state);
    }
    return { states, logs };
  } catch (error) {
    return { states, logs, error };
  }
}

test('Oracle publishes multiple overwrites in one data transaction after all DDL', async (t) => {
  const db = mockDatabase(t);
  const result = await publish({ streams: [stream('FIRST'), stream('SECOND', { EXTRA: { type: 'integer' } }), stream('THIRD')] },
    ['FIRST', 'SECOND', 'THIRD']);
  assert.ifError(result.error);
  assert.equal(result.states.length, 3);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 1 }]);
  assert.deepEqual(db.tables.get('SECOND').rows, [{ ID: 2, EXTRA: 100 }]);
  assert.deepEqual(db.tables.get('THIRD').rows, [{ ID: 3 }]);
  assert.equal(db.events.filter(([event]) => event === 'publish-commit').length, 1);
  assert.equal([...db.tables.keys()].some((name) => name.startsWith('AB_TMP_')), false);
  assert.equal(db.closed, true);
});

test('Oracle rolls back earlier replacements and retains prepared targets on failure', async (t) => {
  const db = mockDatabase(t, { insertFailure: 'SECOND', onInsert(name, working, committed) {
    if (name === 'FIRST') {
      working.get('THIRD').rows.push({ ID: 99 });
      committed.get('THIRD').rows.push({ ID: 99 });
    }
  } });
  const result = await publish({ streams: [stream('FIRST'), stream('SECOND', { EXTRA: { type: 'integer' } }), stream('THIRD')] },
    ['FIRST', 'SECOND', 'THIRD']);
  assert.match(result.error.message, /insert failed for SECOND/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 10 }]);
  assert.deepEqual(db.tables.get('SECOND').rows, [{ ID: 20 }]);
  assert.match(result.error.message, /Prepared Oracle targets were retained.*APP.THIRD/u);
  assert.deepEqual(db.tables.get('THIRD').rows, [{ ID: 99 }]);
  assert.equal([...db.tables.keys()].some((name) => name.startsWith('AB_TMP_')), false);
  assert.equal(db.closed, true);
});

for (const failure of ['before', 'after']) {
  test('Oracle preserves stages when the publication commit fails ' + failure + ' applying', async (t) => {
    const db = mockDatabase(t, { commitFailure: failure });
    const result = await publish({ streams: [stream('FIRST'), stream('THIRD')] }, ['FIRST', 'THIRD']);
    assert.match(result.error.message, /commit outcome is unknown/u);
    assert.deepEqual(result.states, []);
    assert.equal(db.tables.has('THIRD'), true);
    assert.equal([...db.tables.keys()].filter((name) => name.startsWith('AB_TMP_')).length, 2);
    assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: failure === 'after' ? 1 : 10 }]);
    assert.equal(db.closed, true);
  });
}

test('Oracle preserves stages if rollback fails', async (t) => {
  const db = mockDatabase(t, { insertFailure: 'SECOND', rollbackFailure: true });
  const result = await publish({ streams: [stream('FIRST'), stream('SECOND')] }, ['FIRST', 'SECOND']);
  assert.match(result.error.message, /could not be rolled back/u);
  assert.deepEqual(result.states, []);
  assert.equal([...db.tables.keys()].filter((name) => name.startsWith('AB_TMP_')).length, 2);
  assert.equal(db.closed, true);
});

test('Oracle rolls back publication when generation cleanup fails', async (t) => {
  const db = mockDatabase(t, { generationFailure: true });
  const generation = { ...stream('GENERATION'), sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
    primary_key: [['ID']], generation_id: 2, minimum_generation_id: 2 };
  const result = await publish({ streams: [stream('FIRST'), generation] }, ['FIRST']);
  assert.match(result.error.message, /generation cleanup failed/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 10 }]);
  assert.deepEqual(db.tables.get('GENERATION').rows, [{ ID: 30, _AIRBYTE_GENERATION_ID: 1 }]);
});

test('Oracle rolls back publication when cancelled between targets', async (t) => {
  const controller = new AbortController();
  const db = mockDatabase(t, { onInsert: () => controller.abort(new Error('cancelled')) });
  const result = await publish({ streams: [stream('FIRST'), stream('SECOND')] }, ['FIRST', 'SECOND'], { signal: controller.signal });
  assert.match(result.error.message, /cancelled/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 10 }]);
  assert.deepEqual(db.tables.get('SECOND').rows, [{ ID: 20 }]);
  assert.equal(db.closed, true);
});

test('Oracle preserves stages if key setup fails after the data commit', async (t) => {
  const db = mockDatabase(t, { keyFailure: true });
  const deduplicated = { ...stream('FIRST'), destination_sync_mode: 'append_dedup', primary_key: [['ID']] };
  const result = await publish({ streams: [deduplicated] }, ['FIRST']);
  assert.match(result.error.message, /data was committed, but key setup failed/u);
  assert.deepEqual(result.states, []);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 1, _AIRBYTE_GENERATION_ID: 0 }]);
  assert.equal([...db.tables.keys()].filter((name) => name.startsWith('AB_TMP_')).length, 1);
});

test('Oracle reports stage cleanup failures after publishing and still acknowledges state', async (t) => {
  const db = mockDatabase(t, { dropFailure: true });
  const result = await publish({ streams: [stream('FIRST')] }, ['FIRST']);
  assert.ifError(result.error);
  assert.equal(result.states.length, 1);
  assert.match(result.logs[0].log.message, /Could not remove Oracle staging table/u);
  assert.deepEqual(db.tables.get('FIRST').rows, [{ ID: 1 }]);
  assert.equal(db.closed, true);
});

test('Oracle rolls back all live overwrite targets when a later insert fails', {
  skip: !process.env.AIRBYTE_TEST_ORACLE_URL,
}, async () => {
  const url = new URL(process.env.AIRBYTE_TEST_ORACLE_URL);
  const username = decodeURIComponent(url.username);
  const password = decodeURIComponent(url.password);
  const service = decodeURIComponent(url.pathname.slice(1));
  const suffix = randomUUID().replaceAll('-', '').slice(0, 16).toUpperCase();
  const names = ['AB_PUB_' + suffix + '_A', 'AB_PUB_' + suffix + '_B'];
  const connection = await oracledb.getConnection({ user: username, password,
    connectString: url.hostname + ':' + (url.port || 1521) + '/' + service });
  const created = [];
  try {
    for (const [index, name] of names.entries()) {
      await connection.execute('CREATE TABLE "' + name + '" ("ID" NUMBER' + (index === 1 ? ' CHECK ("ID" > 0)' : '') + ')');
      created.push(name);
      await connection.execute('INSERT INTO "' + name + '" VALUES (:id)', { id: (index + 1) * 10 }, { autoCommit: true });
    }
    const catalog = { streams: names.map((name) => ({ ...stream(name), stream: {
      ...stream(name).stream, namespace: username.toUpperCase(),
    } })) };
    async function* input() {
      for (const [index, name] of names.entries()) {
        yield { type: 'RECORD', record: { stream: name, namespace: username.toUpperCase(),
          data: { ID: index === 0 ? 1 : -1 }, emitted_at: 1 } };
      }
    }
    const states = [];
    await assert.rejects(async () => {
      for await (const state of new OracleDestination().write({ host: url.hostname, port: Number(url.port || 1521),
        username, password, service_name: service, encryption: { encryption_method: 'unencrypted' } }, catalog, input())) {
        states.push(state);
      }
    }, /ORA-02290/u);
    assert.deepEqual(states, []);
    for (const [index, name] of names.entries()) {
      const result = await connection.execute('SELECT "ID" FROM "' + name + '"', [], { outFormat: oracledb.OUT_FORMAT_OBJECT });
      assert.deepEqual(result.rows, [{ ID: (index + 1) * 10 }]);
    }
  } finally {
    try { for (const name of created.reverse()) await connection.execute('DROP TABLE "' + name + '" PURGE'); }
    finally { await connection.close(); }
  }
});
