import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import { MysqlSource } from '../../dist/connectors/mysql.js';

const connectionString = process.env.AIRBYTE_TEST_MYSQL_CDC_URL;

test('validates MySQL source streams, cursor fields and CDC metadata', {
  skip: !connectionString, timeout: 45000,
}, async () => {
  const url = new URL(connectionString);
  const database = 'ab_validate_' + randomUUID().replaceAll('-', '');
  const connection = { host: url.hostname, port: Number(url.port || 3306),
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) };
  const config = { host: connection.host, port: connection.port, username: connection.user,
    password: connection.password, database, ssl_mode: 'disable' };
  const cdc = { ...config, replication_method: 'CDC' };
  const admin = await mysql.createConnection(connection);
  const source = new MysqlSource();
  async function read(settings, stream, mode = 'incremental', state, cursor_field) {
    const messages = [];
    for await (const message of source.read(settings, { streams: [{ stream, sync_mode: mode,
      destination_sync_mode: 'append', ...(cursor_field ? { cursor_field } : {}) }] }, state)) messages.push(message);
    return messages;
  }
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (id INT PRIMARY KEY, cursor_value INT, payload JSON) ENGINE=InnoDB`);
    await admin.query(`CREATE TABLE \`${database}\`.keyless (value TEXT) ENGINE=InnoDB`);
    await admin.query(`CREATE TABLE \`${database}\`.legacy (id INT PRIMARY KEY) ENGINE=MyISAM`);
    await admin.query(`CREATE TABLE \`${database}\`.reserved (id INT PRIMARY KEY, _ab_cdc_log_file TEXT) ENGINE=InnoDB`);
    await admin.query(`CREATE VIEW \`${database}\`.item_view AS SELECT id FROM \`${database}\`.items`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (1, 1, JSON_OBJECT('key', 'value'))`);
    const standard = (await source.discover({ ...config, table_names: ['items'] })).streams[0];
    const cdcStream = (await source.discover({ ...cdc, table_names: ['items'] })).streams[0];
    assert.deepEqual(cdcStream.supported_sync_modes, ['incremental']);
    assert.match((await source.check({ ...config, replication_method: 'invalid' })).message, /replication_method/u);
    for (const [options, expected] of [
      [{ table_names: 'items' }, /table_names/u], [{ table_names: ['missing'] }, /not found/u],
      [{ cursor_fields: [] }, /cursor_fields/u], [{ cursor_fields: { items: '' } }, /cursor_fields/u],
      [{ cursor_fields: { missing: 'id' } }, /unavailable table/u],
      [{ cursor_fields: { items: 'missing' } }, /was not found/u],
      [{ cursor_fields: { items: 'payload' } }, /must use a text, numeric, date, or time/u],
    ]) await assert.rejects(source.discover({ ...config, table_names: ['items'], ...options }), expected);
    await assert.rejects(source.discover({ ...cdc, table_names: ['reserved'] }), /reserved CDC column/u);
    await assert.rejects(read(config, { ...standard, namespace: 'other' }), /belongs to another database/u);
    await assert.rejects(read(config, { ...standard, name: 'missing' }), /not available/u);
    await assert.rejects(read(config, standard), /requires a configured cursor_fields/u);
    const cursorConfig = { ...config, cursor_fields: { items: 'cursor_value' } };
    await assert.rejects(read(cursorConfig, standard, 'incremental', undefined, ['id']), /must use its configured cursor/u);
    const badState = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: database },
      stream_state: { cursor_value: null } } }];
    await assert.rejects(read(cursorConfig, standard, 'incremental', badState), /non-null strings or finite numbers/u);
    const view = (await source.discover({ ...config, table_names: ['item_view'] })).streams[0];
    const keyless = (await source.discover({ ...config, table_names: ['keyless'] })).streams[0];
    const legacy = (await source.discover({ ...config, table_names: ['legacy'] })).streams[0];
    await assert.rejects(read(cdc, { ...cdcStream, namespace: 'other' }), /configured database/u);
    await assert.rejects(read(cdc, { ...cdcStream, name: 'missing' }), /not available/u);
    await assert.rejects(read(cdc, view), /require base tables/u);
    await assert.rejects(read(cdc, keyless), /requires a primary key/u);
    await assert.rejects(read(cdc, legacy), /require InnoDB tables/u);
    const stale = structuredClone(cdcStream);
    delete stale.json_schema.properties._ab_cdc_log_file;
    await assert.rejects(read(cdc, stale), /Rediscover MySQL streams/u);
    const missingKey = structuredClone(cdcStream);
    delete missingKey.json_schema.properties.id;
    await assert.rejects(read(cdc, missingKey), /primary key id is not present/u);
    await assert.rejects(read(cdc, { ...cdcStream, name: 'reserved' }), /reserved CDC column/u);
    const result = await read(cursorConfig, standard);
    assert.equal(result.find((message) => message.type === 'RECORD').record.data.id, 1);
  } finally {
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally { await admin.end(); }
  }
});
