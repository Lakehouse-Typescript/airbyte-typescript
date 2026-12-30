import assert from 'node:assert/strict';
import test from 'node:test';
import Ajv2020 from 'ajv/dist/2020.js';
import { buildConnectionConfiguration, compileFieldSelectionTransform } from '../../dist/control-plane/stream-config.js';
import { projectAirbyteRecordData } from '../../dist/protocol/record-schema.js';
import { schemaAllowsPath, schemaDeclaresPath } from '../../dist/protocol/schema-path.js';
import { projectSelectedSchema } from '../../dist/protocol/schema-projection.js';

test('selects nested fields from tuple items while retaining scalar positions', () => {
  const schema = { type: 'object', properties: { tuple: { type: 'array', prefixItems: [
    { type: 'string' }, { $ref: '#/$defs/item' },
  ], items: false } }, additionalProperties: false, $defs: {
    item: { type: 'object', properties: { id: { type: 'integer' }, hidden: { type: 'string' } },
      additionalProperties: false },
  } };
  assert.equal(schemaDeclaresPath(schema, ['tuple', 'id']), true);
  assert.equal(schemaAllowsPath(schema, ['tuple', 'id']), true);
  const selected = projectSelectedSchema(schema, [['tuple', 'id']]);
  assert.deepEqual(projectAirbyteRecordData({ tuple: ['label', { id: 1, hidden: 'omit' }] }, selected), {
    tuple: ['label', { id: 1 }],
  });
  assert.equal(selected.properties.tuple.items, false);
  const validate = new Ajv2020({ strict: false }).compile(selected);
  assert.equal(validate({ tuple: ['label', { id: 1 }] }), true);
  assert.equal(validate({ tuple: ['label', { id: 1, hidden: 'omit' }] }), false);
});

test('applies tuple prefix constraints from allOf and projects the tail', () => {
  const item = { type: 'object', properties: { id: {}, hidden: {} }, additionalProperties: false };
  const schema = { type: 'object', properties: { tuple: { type: 'array', allOf: [
    { prefixItems: [item], items: item },
    { prefixItems: [item, item], items: item },
  ] } } };
  const selected = projectSelectedSchema(schema, [['tuple', 'id']]);
  assert.deepEqual(projectAirbyteRecordData({ tuple: [{ id: 1, hidden: 0 }, { id: 2, hidden: 0 },
    { id: 3, hidden: 0 }] }, selected), { tuple: [{ id: 1 }, { id: 2 }, { id: 3 }] });
});

test('supports bounded tuples without an explicit tail schema', () => {
  const schema = { type: 'object', properties: { tuple: { type: 'array', maxItems: 1,
    prefixItems: [{ type: 'object', properties: { id: {}, hidden: {} } }] } } };
  const selected = projectSelectedSchema(schema, [['tuple', 'id']]);
  assert.equal(selected.properties.tuple.items, false);
  assert.equal(selected.properties.tuple.maxItems, 1);
  assert.deepEqual(projectAirbyteRecordData({ tuple: [{ id: 1, hidden: 'omit' }] }, selected), {
    tuple: [{ id: 1 }],
  });
});

test('selects fields recursively from an open tuple tail', () => {
  const schema = { type: 'object', properties: { tuple: { type: 'array', prefixItems: [
    { $ref: '#/$defs/entry' },
  ] } }, $defs: {
    entry: { type: 'object', properties: { id: { $ref: '#/$defs/id' },
      child: { type: 'object', properties: { name: {} } } } },
    id: { type: 'integer' },
  } };
  const selected = projectSelectedSchema(schema, [['tuple', 'id'], ['tuple', 'child', 'name']]);
  const data = { tuple: [{ id: 1, child: { name: 'a', hidden: 0 }, hidden: 0 },
    [{ id: 2, child: [{ name: 'b', hidden: 0 }], hidden: 0 }], 'raw', null] };
  const expected = { tuple: [{ id: 1, child: { name: 'a' } },
    [{ id: 2, child: [{ name: 'b' }] }], 'raw', null] };
  assert.deepEqual(projectAirbyteRecordData(data, selected), expected);
  const validate = new Ajv2020({ strict: false }).compile(selected);
  assert.equal(validate(expected), true);
  assert.equal(validate(data), false);
  assert.equal(validate({ tuple: [{ id: 'invalid', child: { name: 'a' } }] }), false);
});

test('reports nested schema IDs when tuple projection needs local references', () => {
  const schema = { type: 'object', properties: { tuple: { $id: 'tuple.json', type: 'array',
    prefixItems: [{ type: 'object', properties: { id: {} } }] } } };
  assert.throws(() => projectSelectedSchema(schema, [['tuple', 'id']]), /nested schema IDs/);
});

test('projects unconstrained tuple positions through nested arrays', () => {
  const schema = { type: 'object', properties: { tuple: { type: 'array', prefixItems: [
    { type: 'object', properties: { id: {} } }, {}, true, { $ref: '#/$defs/free' },
  ], items: false } }, $defs: { free: {} } };
  const selected = projectSelectedSchema(schema, [['tuple', 'id']]);
  const projected = projectAirbyteRecordData({ tuple: [{ id: 1 }, [{ id: 2, hidden: 0 }],
    [[{ id: 3, hidden: 0 }]], [{ id: 4, hidden: 0 }]] }, selected);
  assert.deepEqual(projected, { tuple: [{ id: 1 }, [{ id: 2 }], [[{ id: 3 }]], [{ id: 4 }]] });
  assert.equal(new Ajv2020({ strict: false }).compile(selected)(projected), true);
});

test('distinguishes tuple prefixes from legacy additionalItems when checking paths', () => {
  const item = { type: 'object', properties: { id: {} }, additionalProperties: false };
  const modern = { type: 'object', properties: { tuple: { type: 'array', prefixItems: [item], items: false } } };
  const legacy = { type: 'object', properties: { tuple: { type: 'array', items: [], additionalItems: item } } };
  assert.equal(schemaAllowsPath(modern, ['tuple', 'id']), true);
  assert.equal(schemaAllowsPath(modern, ['tuple', 'other']), false);
  assert.equal(schemaDeclaresPath(legacy, ['tuple', 'id']), true);
  assert.equal(schemaAllowsPath(legacy, ['tuple', 'other']), false);
});

test('applies tuple field selection through a connection configuration', () => {
  const stream = { name: 'items', supported_sync_modes: ['full_refresh'], json_schema: {
    type: 'object', properties: { tuple: { type: 'array', prefixItems: [
      { type: 'object', properties: { id: { type: 'integer' }, hidden: { type: 'string' } } },
    ], items: false } },
  } };
  const configurations = { streams: [{ name: 'items', selectedFields: [['tuple', 'id']] }] };
  const { catalog } = buildConnectionConfiguration(configurations, { streams: [stream] }, {
    connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'],
  });
  const select = compileFieldSelectionTransform(catalog, configurations);
  assert.deepEqual(select({ stream: 'items', emitted_at: 1, data: { tuple: [{ id: 1, hidden: 'omit' }] } }).data,
    { tuple: [{ id: 1 }] });
});
