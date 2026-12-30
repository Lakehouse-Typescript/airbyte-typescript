import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_CDC_URL;

test('MySQL CDC preserves prototype-named columns in snapshots and binlog rows', {
  skip: !connectionString, timeout: 90000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_cdc_names_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const admin = await mysql.createConnection(connection);
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', replication_method: 'CDC', fetch_size: 1 };
  const source = new MysqlSource();
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    for (const primary of ['id', '__proto__']) {
      const table = primary === 'id' ? 'value_column' : 'key_column';
      await admin.query(`CREATE TABLE \`${database}\`.\`${table}\` (id INT NOT NULL, \`__proto__\` INT NOT NULL, \`__airbyte_cdc_proto_0\` INT, PRIMARY KEY (\`${primary}\`)) ENGINE=InnoDB`);
      await admin.query(`INSERT INTO \`${database}\`.\`${table}\` VALUES (1, 10, 100)`);
      const selected = { ...config, table_names: [table] };
      const stream = (await source.discover(selected)).streams[0];
      const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
        primary_key: [[primary]] }] };
      async function read(state) {
        const messages = [];
        for await (const message of source.read(selected, catalog, state, AbortSignal.timeout(8000))) messages.push(message);
        return messages;
      }
      const initial = await read();
      const snapshot = initial.find((message) => message.type === 'RECORD').record.data;
      assert.equal(Object.hasOwn(snapshot, '__proto__'), true);
      assert.equal(snapshot.__proto__, 10);
      const state = initial.findLast((message) => message.type === 'STATE').state;
      await admin.query(`INSERT INTO \`${database}\`.\`${table}\` VALUES (2, 20, 200)`);
      await admin.query(`UPDATE \`${database}\`.\`${table}\` SET \`__proto__\` = 11 WHERE id = 1`);
      await admin.query(`DELETE FROM \`${database}\`.\`${table}\` WHERE id = 2`);
      const changes = (await read([state])).filter((message) => message.type === 'RECORD').map((message) => message.record.data);
      assert.deepEqual(changes.map((row) => row.__proto__), primary === 'id' ? [20, 11, 20] : [20, 10, 11, 20]);
      assert.ok(changes.every((row) => Object.hasOwn(row, '__proto__')));
      assert.ok(changes.every((row) => row.__airbyte_cdc_proto_0 === row.id * 100));
      assert.equal(typeof changes.at(-1)._ab_cdc_deleted_at, 'string');
    }
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});

test('MySQL CDC snapshots consistently and replays from committed checkpoints', {
  skip: !connectionString, timeout: 90000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_cdc_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const admin = await mysql.createConnection(connection);
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable', replication_method: 'CDC',
    table_names: ['items'], fetch_size: 1 };
  const source = new MysqlSource();
  async function read(catalog, state, onMessage) {
    const messages = [];
    for await (const message of source.read(config, catalog, state, AbortSignal.timeout(8000))) {
      messages.push(message);
      await onMessage?.(message);
    }
    return messages;
  }
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (id INT PRIMARY KEY, value VARCHAR(100)) ENGINE=InnoDB`);
    await admin.query(`CREATE TABLE \`${database}\`.legacy (id INT PRIMARY KEY) ENGINE=MyISAM`);
    const legacy = await source.discover({ ...config, table_names: ['legacy'] });
    assert.deepEqual(legacy.streams[0].supported_sync_modes, ['full_refresh']);
    assert.equal(legacy.streams[0].source_defined_cursor, false);
    await assert.rejects(read({ streams: legacy.streams.map((stream) => ({
      stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup', primary_key: [['id']],
    })) }), /require InnoDB tables/u);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (1, 'first')`);
    const discovered = await source.discover(config);
    const catalog = { streams: discovered.streams.map((stream) => ({ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append_dedup', primary_key: [['id']] })) };
    let written = false;
    const initial = await read(catalog, undefined, async (message) => {
      if (message.type === 'RECORD' && !written) {
        written = true;
        await admin.query(`INSERT INTO \`${database}\`.items VALUES (2, 'second')`);
        await admin.query(`INSERT INTO \`${database}\`.items VALUES (3, 'third')`);
      }
    });
    const records = initial.filter((message) => message.type === 'RECORD');
    assert.deepEqual(records.map((message) => message.record.data.id), [1, 2, 3]);
    const states = initial.filter((message) => message.type === 'STATE').map((message) => message.state);
    assert.ok(states.length >= 2);
    const replay = await read(catalog, [states[0]]);
    assert.deepEqual(replay.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.id), [2, 3]);
    const firstChange = initial.findIndex((message) => message.type === 'RECORD' && message.record.data.id === 2);
    const firstCommit = initial.slice(firstChange + 1).find((message) => message.type === 'STATE').state;
    const replayAfterCommit = await read(catalog, [firstCommit]);
    assert.deepEqual(replayAfterCommit.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.id), [3]);
    await assert.rejects(read(catalog, [{ type: 'STREAM', stream: {
      stream_descriptor: { name: 'items', namespace: database }, stream_state: {},
    } }]), /state must be GLOBAL/u);
    for (const change of [{ server_uuid: 'another-server' }, { database: 'another-database' }, { streams: [] }]) {
      const invalid = structuredClone(states[0]);
      Object.assign(invalid.global.shared_state, change);
      await assert.rejects(read(catalog, [invalid]), /does not match this source configuration/u);
    }
    const afterInitial = states.at(-1);
    await admin.query(`UPDATE \`${database}\`.items SET id = 4, value = 'updated' WHERE id = 2`);
    await admin.query(`DELETE FROM \`${database}\`.items WHERE id = 1`);
    const mutations = await read(catalog, [afterInitial]);
    const changes = mutations.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
    assert.deepEqual(changes.map((row) => row.id), [2, 4, 1]);
    assert.equal(typeof changes[0]._ab_cdc_deleted_at, 'string');
    assert.equal(changes[1].value, 'updated');
    assert.equal(typeof changes[2]._ab_cdc_deleted_at, 'string');
    const idle = await read(catalog, [mutations.filter((message) => message.type === 'STATE').at(-1).state]);
    assert.equal(idle.filter((message) => message.type === 'RECORD').length, 0);
    const beforeRotation = idle.filter((message) => message.type === 'STATE').at(-1).state;
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (5, 'before rotation')`);
    await admin.query('FLUSH BINARY LOGS');
    const rotationOnly = await read(catalog, [beforeRotation]);
    assert.deepEqual(rotationOnly.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.id), [5]);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (6, 'after rotation')`);
    const rotated = await read(catalog, [beforeRotation]);
    assert.deepEqual(rotated.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.id), [5, 6]);
    const resumedAfterRotation = await read(catalog, [rotationOnly.filter((message) => message.type === 'STATE').at(-1).state]);
    assert.deepEqual(resumedAfterRotation.filter((message) => message.type === 'RECORD')
      .map((message) => message.record.data.id), [6]);
    const afterRotation = rotated.filter((message) => message.type === 'STATE').at(-1).state;
    await admin.query(`TRUNCATE TABLE \`${database}\`.items`);
    const truncated = await read(catalog, [afterRotation]);
    const truncateRecords = truncated.filter((message) => message.type === 'RECORD');
    assert.equal(truncateRecords.length, 1);
    assert.equal(truncateRecords[0].record.data._ab_cdc_truncate, true);
    const truncateState = truncated.filter((message) => message.type === 'STATE').at(-1).state;
    assert.equal((await read(catalog, [truncateState])).filter((message) => message.type === 'RECORD').length, 0);
    await admin.query(`ALTER TABLE \`${database}\`.items MODIFY value VARCHAR(200)`);
    await assert.rejects(read(catalog, [afterRotation]), /does not match this source configuration/u);
    const fresh = await read(catalog);
    const freshState = fresh.filter((message) => message.type === 'STATE').at(-1).state;
    const xa = 'ab_' + randomUUID();
    await admin.query(`XA START '${xa}'`);
    try {
      await admin.query(`INSERT INTO \`${database}\`.items VALUES (7, 'prepared')`);
      await admin.query(`XA END '${xa}'`);
      await admin.query(`XA PREPARE '${xa}'`);
      let preparedRecords = 0;
      await assert.rejects(read(catalog, [freshState], (message) => {
        if (message.type === 'RECORD') preparedRecords += 1;
      }), /transactions without XA/u);
      assert.equal(preparedRecords, 0);
    } finally {
      await admin.query(`XA ROLLBACK '${xa}'`);
    }
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});
