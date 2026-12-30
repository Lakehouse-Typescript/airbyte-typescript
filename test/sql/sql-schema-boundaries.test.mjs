import assert from 'node:assert/strict';
import test from 'node:test';
import {
  destinationFieldSchema, destinationRequiredFields, destinationSchemaProperties,
} from '../../dist/core/sql-schema.js';
import { ConfigurationError } from '../../dist/core/errors.js';

test('intersects SQL column constraints and preserves array item annotations', () => {
  const root = { $defs: { values: { type: 'array', items: { type: 'string', maxLength: 12 } } } };
  const field = destinationFieldSchema({
    $ref: '#/$defs/values', items: { type: 'string', maxLength: 5 },
  }, root, 'values');
  assert.equal(field.type, 'array');
  assert.deepEqual(field.items, { allOf: [
    { type: 'string', maxLength: 5 }, { type: 'string', maxLength: 12 },
  ] });
  assert.deepEqual(destinationFieldSchema(true, root, 'anything'), {});
  assert.throws(() => destinationFieldSchema(false, root, 'hidden'), /invalid schema/);
  assert.throws(() => destinationFieldSchema({ allOf: [{}, {}] }, root, 'unknown'), /no unambiguous type/);
});

test('combines object union columns and retains only common required fields', () => {
  const schema = { anyOf: [
    { type: 'object', required: ['id', 'left'], properties: {
      id: { type: 'integer' }, left: { type: 'string' },
      payload: { type: 'object', properties: { a: { type: 'string' } } },
    } },
    { type: 'object', required: ['id', 'right'], properties: {
      id: { type: 'integer' }, right: { type: 'boolean' },
      payload: { type: 'object', properties: { b: { type: 'integer' } } },
    } },
    { type: 'null', description: 'No record' },
  ] };
  const fields = destinationSchemaProperties(schema);
  assert.deepEqual(Object.keys(fields).sort(), ['id', 'left', 'payload', 'right']);
  assert.deepEqual(Object.keys(destinationSchemaProperties(fields.payload, schema)).sort(), ['a', 'b']);
  assert.deepEqual([...destinationRequiredFields(schema)], ['id']);
});

test('rejects SQL schemas with ambiguous arrays, invalid patterns, or recursive conditions', () => {
  const array = (items) => ({ type: 'array', items: { type: items } });
  const union = { anyOf: [
    { type: 'object', properties: { values: array('string') } },
    { type: 'object', properties: { values: array('integer') } },
  ] };
  const cases = [
    [union, /ambiguous type/],
    [{ type: 'object', properties: { id: { type: 'integer' } },
      patternProperties: { '[': { type: 'integer' } } }, /Invalid schema property pattern/],
    [{ type: 'object', properties: { id: { type: 'integer' } }, if: { required: ['id'] },
      then: { $ref: '#' } }, /Recursive SQL conditional schema/],
    [{ type: 'object', anyOf: [
      { properties: { a: { type: 'string' } } }, { properties: { b: { type: 'boolean' } } },
    ] }, /unambiguous object schema/],
  ];
  for (const [schema, message] of cases) {
    assert.throws(() => destinationSchemaProperties(schema),
      (error) => error instanceof ConfigurationError && message.test(error.message));
  }
});
