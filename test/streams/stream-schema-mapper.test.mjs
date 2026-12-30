import assert from 'node:assert/strict';
import test from 'node:test';
import { declaredStreamFields, mapStreamSchema } from '../../dist/control-plane/stream-schema-mapper.js';
import { compileStreamMappers, StreamMapperError } from '../../dist/control-plane/stream-mappers.js';
import { SchemaProjectionError } from '../../dist/protocol/schema-projection.js';

const identity = (property) => property;
const mapped = (schema, output = 'address', changesType = false, transform = identity) =>
  mapStreamSchema(schema, schema, 'email', output, changesType, transform);

test('maps field names through required and dependent schemas', () => {
  const schema = { type: 'object', properties: { email: { type: 'string' }, id: { type: 'integer' } },
    required: ['email', 'id'], dependentRequired: { email: ['id'], id: ['email'] },
    dependentSchemas: { email: { properties: { email: { type: 'string' } }, required: ['email'] } },
    dependencies: { id: ['email'], email: { required: ['id'] } }, patternProperties: { '^custom_': true } };
  const renamed = mapped(schema);
  assert.deepEqual(renamed.properties, { address: { type: 'string' }, id: { type: 'integer' } });
  assert.deepEqual(renamed.required, ['address', 'id']);
  assert.deepEqual(renamed.dependentRequired, { address: ['id'], id: ['address'] });
  assert.deepEqual(renamed.dependentSchemas.address, { properties: { address: { type: 'string' } }, required: ['address'] });
  assert.deepEqual(renamed.dependencies, { id: ['address'], address: { required: ['id'] } });
  assert.deepEqual(schema.required, ['email', 'id']);

  const removed = mapStreamSchema(schema, schema, 'email', undefined, false, identity);
  assert.deepEqual(removed.properties, { id: { type: 'integer' } });
  assert.deepEqual(removed.required, ['id']);
  assert.deepEqual(removed.dependentRequired, { id: [] });
  assert.deepEqual(removed.dependentSchemas, {});
  assert.deepEqual(removed.dependencies, { id: [] });
});

test('maps local references and nullable schema branches without changing unrelated fields', () => {
  const schema = { $defs: { Fields: { type: 'object', properties: {
    email: { type: 'number' }, id: { type: 'string' }, forbidden: false,
  } } }, allOf: [{ $ref: '#/$defs/Fields' }, true],
  anyOf: [{ properties: { email: { type: 'number' } } }, { type: 'null', title: 'Empty' }],
  oneOf: [{ type: 'null', description: 'Empty' }, { required: ['email'] }] };
  assert.deepEqual([...declaredStreamFields(schema, schema)], ['email', 'id']);
  const result = mapped(schema, 'address', true, () => ({ type: 'string' }));
  assert.equal(result.allOf[0].$ref, undefined);
  assert.deepEqual(result.allOf[0].allOf[0].properties.address, { type: 'string' });
  assert.equal(result.allOf[1], true);
  assert.deepEqual(result.anyOf[0].properties.address, { type: 'string' });
  assert.deepEqual(result.anyOf[1], { type: 'null', title: 'Empty' });
  assert.deepEqual(result.oneOf[1].required, ['address']);
});

test('rejects schema constraints that cannot be safely rewritten', () => {
  for (const [schema, expected, changesType, output] of [
    [{ const: {} }, /const constraints/u],
    [{ minProperties: 1 }, /minProperties constraints/u, false, undefined],
    [{ additionalProperties: { type: 'number' } }, /additional property constraints/u, true],
    [{ patternProperties: { '^email$': true } }, /matching property patterns/u],
    [{ patternProperties: { '^address$': true } }, /matching property patterns/u],
    [{ patternProperties: { '[': true } }, /Invalid schema property pattern/u],
    [{ dependentRequired: { email: ['id'], address: ['id'] } }, /duplicate dependentRequired/u],
    [{ anyOf: [{ type: 'string' }, { type: 'number' }] }, /ambiguous anyOf/u],
    [{ oneOf: [{ type: 'null' }, { type: 'string' }, { type: 'number' }] }, /ambiguous oneOf/u],
    [{ $ref: '#/$defs/missing' }, /could not resolve/u],
    [{ $defs: { loop: { $ref: '#/$defs/loop' } }, $ref: '#/$defs/loop' }, /recursive mapped schema/u],
    [{ allOf: [{ $id: 'nested', properties: { email: true } }] }, /Nested schema IDs/u],
  ]) {
    const target = output === undefined && Object.hasOwn(schema, 'minProperties') ? undefined : output ?? 'address';
    assert.throws(() => mapStreamSchema(schema, schema, 'email', target, changesType ?? false, identity),
      (error) => error instanceof SchemaProjectionError && expected.test(error.message));
  }
});

test('reports unsafe mappings with the stream name before transforming records', () => {
  const catalog = { streams: [{ stream: { name: 'contacts', json_schema: {
    type: 'object', properties: { email: { type: 'string' } }, patternProperties: { '^email$': true },
  } }, sync_mode: 'full_refresh', destination_sync_mode: 'append', mappers: [
    { name: 'field-renaming', config: { originalFieldName: 'email', newFieldName: 'address' } },
  ] }] };
  assert.throws(() => compileStreamMappers(catalog), (error) => error instanceof StreamMapperError
    && /contacts.*matching property patterns/u.test(error.message));
});
