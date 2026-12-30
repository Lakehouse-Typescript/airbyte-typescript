import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckDBInstance } from '@duckdb/node-api';
import { DuckDbSource } from '../../dist/connectors/duckdb-source.js';

test('DuckDB rejects non-finite incremental cursors before saving or resuming them', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-cursor-'));
  const path = join(directory, 'source.duckdb');
  const cases = [
    ['nan', 'DOUBLE', '5', 'NaN'], ['positive', 'FLOAT', '5', 'Infinity'],
    ['negative', 'DOUBLE', '5', '-Infinity'], ['day', 'DATE', '2025-01-01', 'infinity'],
    ['instant', 'TIMESTAMP', '2025-01-01 00:00:00', '-infinity'],
  ];
  async function execute(sql) {
    const db = await DuckDBInstance.create(path);
    const connection = await db.connect();
    try { await connection.run(sql); } finally { connection.closeSync(); db.closeSync(); }
  }
  try {
    for (const [name, type, finite, special] of cases) {
      await execute(`CREATE TABLE ${name} (id INTEGER, cursor_value ${type}, __airbyte_cursor_finite INTEGER);`
        + ` INSERT INTO ${name} VALUES (1, '${finite}', 7), (2, '${special}', 8)`);
    }
    await execute("CREATE TABLE text_cursor (id INTEGER, cursor_value VARCHAR);"
      + " INSERT INTO text_cursor VALUES (1, 'NaN'), (2, 'infinity')");
    const source = new DuckDbSource();
    const config = { path, cursor_fields: Object.fromEntries([...cases.map(([name]) => [name, 'cursor_value']),
      ['text_cursor', 'cursor_value']]) };
    const streams = (await source.discover(config)).streams;
    async function read(name, state, messages = []) {
      const catalog = { streams: [{ stream: streams.find((stream) => stream.name === name), sync_mode: 'incremental',
        destination_sync_mode: 'append', cursor_field: ['cursor_value'] }] };
      for await (const message of source.read(config, catalog, state ? [state] : undefined)) messages.push(message);
      return messages;
    }
    for (const [name, , , special] of cases) {
      const messages = [];
      await assert.rejects(read(name, undefined, messages), /cursor.*NaN or infinity.*reset/iu, name);
      assert.equal(messages.some((message) => message.type === 'STATE'), false);
      const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name, namespace: 'main' },
        stream_state: { cursor_value: special } } };
      await execute(`DELETE FROM ${name} WHERE id = 2`);
      await assert.rejects(read(name, checkpoint), /cursor.*NaN or infinity.*reset/iu, name);
      const valid = await read(name);
      assert.equal(valid[0].record.data.__airbyte_cursor_finite, 7);
      assert.equal(valid.at(-1).type, 'STATE');
    }
    assert.equal((await read('text_cursor')).filter((message) => message.type === 'RECORD').length, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('DuckDB emits binary data as base64 in scalar and nested values', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-'));
  const path = join(directory, 'source.duckdb');
  try {
    const db = await DuckDBInstance.create(path);
    const connection = await db.connect();
    try {
      await connection.run('CREATE TABLE items (id INTEGER PRIMARY KEY, payload BLOB, "__proto__" BLOB, '
        + 'nested STRUCT(file BLOB, label VARCHAR), files BLOB[])');
      await connection.run("INSERT INTO items SELECT 1, from_hex('00ff5c'), from_hex('0102'), "
        + "{'file': from_hex('80'), 'label': 'hello'}, [from_hex('abcd'), NULL]");
    } finally {
      connection.closeSync();
      db.closeSync();
    }
    const source = new DuckDbSource();
    const config = { path, cursor_fields: { 'main.items': 'id' } };
    const catalog = await source.discover(config);
    const stream = catalog.streams[0];
    assert.deepEqual(stream.json_schema.properties.payload, { type: ['string', 'null'], contentEncoding: 'base64' });
    assert.equal(stream.json_schema.properties.nested.properties.file.contentEncoding, 'base64');
    assert.equal(stream.json_schema.properties.files.items.contentEncoding, 'base64');
    const messages = [];
    for await (const message of source.read(config, { streams: [{ stream, sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['id'] }] })) messages.push(message);
    const row = messages.find((message) => message.type === 'RECORD').record.data;
    assert.deepEqual(row, JSON.parse('{"id":1,"payload":"AP9c","__proto__":"AQI=",'
      + '"nested":{"file":"gA==","label":"hello"},"files":["q80=",null]}'));
    assert.equal(messages.at(-1).state.stream.stream_state.id, 1);

    const blobConfig = { path, cursor_fields: { 'main.items': 'payload' } };
    const blobStream = (await source.discover(blobConfig)).streams[0];
    const blobCatalog = { streams: [{ stream: blobStream, sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['payload'] }] };
    let saved;
    for await (const message of source.read(blobConfig, blobCatalog)) {
      if (message.type === 'STATE') saved = message.state;
    }
    assert.deepEqual(saved.stream.stream_state.payload, { duckdb_blob_base64: 'AP9c' });
    const updated = await DuckDBInstance.create(path);
    const update = await updated.connect();
    try {
      await update.run("INSERT INTO items (id, payload) VALUES (2, from_hex('ff'))");
    } finally {
      update.closeSync();
      updated.closeSync();
    }
    const resumed = [];
    for await (const message of source.read(blobConfig, blobCatalog, [saved])) {
      if (message.type === 'RECORD') resumed.push(message.record.data.id);
    }
    assert.deepEqual(resumed, [1, 2]);
    const legacy = structuredClone(saved);
    legacy.stream.stream_state.payload = String.raw`\x00\xFF\x5C`;
    const migrated = [];
    for await (const message of source.read(blobConfig, blobCatalog, [legacy])) {
      if (message.type === 'RECORD') migrated.push(message.record.data.id);
    }
    assert.deepEqual(migrated, [1, 2]);

    const expanded = await DuckDBInstance.create(path);
    const connection2 = await expanded.connect();
    try {
      await connection2.run('CREATE SCHEMA other');
      await connection2.run('CREATE TABLE other.items (id INTEGER)');
    } finally {
      connection2.closeSync();
      expanded.closeSync();
    }
    await assert.rejects(source.discover({ path, table_names: ['items'] }), /ambiguous/);
    await assert.rejects(source.discover({ path, cursor_fields: { items: 'id' } }), /ambiguous/);
    const selected = await source.discover({ path, table_names: ['main.items', '"other"."items"'],
      cursor_fields: { 'other.items': 'id' } });
    assert.deepEqual(selected.streams.map((entry) => [entry.namespace, entry.supported_sync_modes]), [
      ['main', ['full_refresh']], ['other', ['full_refresh', 'incremental']],
    ]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
