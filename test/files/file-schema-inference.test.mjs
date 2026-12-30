import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

const file = { uri: 'memory://records', name: 'records', relativePath: 'records', modifiedAt: '2025-01-01T00:00:00Z' };
const config = { max_records_for_schema_inference: 1, streams: [{ name: 'records', format: 'jsonl', globs: ['*'] }] };

function sourceFor(body) {
  return new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile() { yield Buffer.from(body); },
  } });
}

test('empty sampled arrays leave their item type open', async () => {
  const source = sourceFor('{"tags":[],"nested":[[]]}\n{"tags":["later"],"nested":[[1]]}\n');
  const { streams } = await source.discover(config);
  const properties = streams[0].json_schema.properties;
  assert.deepEqual(properties.tags, { type: 'array', items: {} });
  assert.deepEqual(properties.nested, { type: 'array', items: { type: 'array', items: {} } });
  const records = [];
  for await (const message of source.read(config, { streams: [{ stream: { name: 'records' },
    sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data.tags);
  }
  assert.deepEqual(records, [[], ['later']]);
});

test('schema inference bounds deeply nested objects and arrays without assigning a false type', async () => {
  const depth = 5000;
  const body = '{"tree":' + '{"next":'.repeat(depth) + '1' + '}'.repeat(depth)
    + ',"list":' + '['.repeat(depth) + '1' + ']'.repeat(depth) + '}\n';
  const { streams } = await sourceFor(body).discover(config);
  let objectSchema = streams[0].json_schema.properties.tree;
  let arraySchema = streams[0].json_schema.properties.list;
  for (let level = 0; level <= 32; level++) {
    assert.equal(objectSchema.type, 'object');
    assert.equal(arraySchema.type, 'array');
    objectSchema = objectSchema.properties.next;
    arraySchema = arraySchema.items;
  }
  assert.deepEqual(objectSchema, {});
  assert.deepEqual(arraySchema, {});
});

test('infers nullable, mixed and nested values across sampled records', async () => {
  const source = sourceFor([
    { count: 1, mixed: 'text', nested: { id: 1 }, values: [1, null], empty: null, onlyFirst: true },
    { count: 2.5, mixed: false, nested: { id: 2, label: 'two' }, values: [2.5, 'three'], empty: null },
    { count: null, mixed: null, nested: null, values: null, empty: null },
  ].map((row) => JSON.stringify(row)).join('\n'));
  const { streams } = await source.discover({ ...config, max_records_for_schema_inference: 10 });
  const fields = streams[0].json_schema.properties;
  assert.deepEqual(fields.count, { type: ['number', 'null'] });
  assert.deepEqual(fields.mixed, { anyOf: [{ type: 'string' }, { type: 'boolean' }, { type: 'null' }] });
  assert.deepEqual(fields.empty, { type: 'null' });
  assert.deepEqual(fields.onlyFirst, { type: ['boolean', 'null'] });
  assert.deepEqual(fields.nested, { type: ['object', 'null'], additionalProperties: true, properties: {
    id: { type: 'integer' }, label: { type: ['string', 'null'] },
  } });
  assert.deepEqual(fields.values, { type: ['array', 'null'], items: {
    anyOf: [{ type: 'number' }, { type: 'string' }, { type: 'null' }],
  } });
});
