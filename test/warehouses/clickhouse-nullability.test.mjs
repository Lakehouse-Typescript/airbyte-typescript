import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ClickHouseSource } from '../../dist/connectors/clickhouse.js';

const config = { host: 'localhost', username: 'default', protocol: 'http', database: 'db' };
const columns = [
  { name: 'id', type: 'Int32', default_kind: '' },
  { name: 'category', type: 'LowCardinality(Nullable(String))', default_kind: '' },
  { name: 'tag', type: 'LowCardinality(String)', default_kind: '' },
  { name: 'score', type: 'Nullable(Int32)', default_kind: '' },
  { name: 'labels', type: 'Array(Nullable(String))', default_kind: '' },
  { name: 'attributes', type: 'Map(String, Nullable(Int32))', default_kind: '' },
  { name: 'created', type: 'DateTime', default_kind: 'DEFAULT' },
];

function checkSchema(stream) {
  const { properties, required } = stream.json_schema;
  assert.deepEqual(properties.category.type, ['string', 'null']);
  assert.equal(properties.tag.type, 'string');
  assert.deepEqual(properties.score.type, ['integer', 'null']);
  assert.deepEqual(properties.labels, { type: 'array', items: { type: ['string', 'null'] } });
  assert.deepEqual(properties.attributes, { type: 'object', additionalProperties: { type: ['integer', 'null'] } });
  assert.deepEqual(required, ['id', 'tag', 'labels', 'attributes']);
}

test('ClickHouse discovery preserves nullability inside LowCardinality', async () => {
  let closed = 0;
  const source = new ClickHouseSource({ clientFactory() { return {
    async query({ query }) {
      const rows = query.includes('system.tables') ? [{ database: 'db', name: 'items', engine: 'Memory' }] : columns;
      return { async json() { return rows; } };
    },
    async close() { closed++; },
  }; } });
  const catalog = await source.discover(config);
  checkSchema(catalog.streams[0]);
  assert.equal(closed, 1);
});

test('ClickHouse reports real nullable LowCardinality columns', {
  skip: !process.env.AIRBYTE_TEST_CLICKHOUSE_URL,
}, async () => {
  const endpoint = new URL(process.env.AIRBYTE_TEST_CLICKHOUSE_URL);
  const database = 'ab_nullable_' + randomUUID().replaceAll('-', '');
  async function query(sql) {
    const response = await fetch(endpoint, { method: 'POST', body: sql });
    const body = await response.text();
    assert.ok(response.ok, body);
    return body;
  }
  try {
    await query(`CREATE DATABASE ${database}`);
    await query(`CREATE TABLE ${database}.items (${columns.map(({ name, type, default_kind }) =>
      `${name} ${type}${default_kind === 'DEFAULT' ? ' DEFAULT now()' : ''}`).join(', ')}) ENGINE = Memory`);
    await query(`INSERT INTO ${database}.items (id, category, tag, score, labels, attributes) VALUES (1, NULL, 'tag', NULL, [NULL], map('x', NULL))`);
    const source = new ClickHouseSource();
    const settings = { ...config, host: endpoint.hostname, port: Number(endpoint.port || 8123), database };
    const catalog = await source.discover(settings);
    checkSchema(catalog.streams[0]);
    const records = [];
    for await (const message of source.read(settings, { streams: [{ stream: catalog.streams[0],
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
      if (message.type === 'RECORD') records.push(message.record.data);
    }
    assert.equal(records[0].category, null);
  } finally { await query(`DROP DATABASE IF EXISTS ${database} SYNC`); }
});
