import assert from 'node:assert/strict';
import test from 'node:test';
import Ajv2020 from 'ajv/dist/2020.js';
import {
  preserveSchemaReferences, projectSelectedSchema, SchemaProjectionError,
} from '../../dist/protocol/schema-projection.js';

test('reports selections that cannot be represented by a projected schema', () => {
  const object = { type: 'object', properties: { id: { type: 'integer' } } };
  const cases = [
    [{ type: 'object', properties: {}, additionalProperties: false }, [['missing']], /not found/],
    [{ type: 'object', properties: { value: { ...object, type: ['object', 'string'] } } }, [['value', 'id']],
      /requires an object or array/],
    [{ type: 'object', properties: { value: { ...object, type: ['object', 'array'], items: object } } },
      [['value', 'id']], /unambiguous object or array/],
    [{ ...object, minProperties: 1 }, [['id']], /minProperties/],
    [{ type: 'object', properties: { value: { type: 'array', items: object,
      if: { minItems: 1 }, then: { minItems: 1 } } } }, [['value', 'id']], /conditional array/],
    [{ type: 'object', properties: { value: { type: 'array', prefixItems: [object], items: [object] } } },
      [['value', 'id']], /tuple schema dialects/],
    [{ ...object, properties: { ...object.properties, other: {} }, dependentRequired: { other: ['id'] } },
      [['id']], /dependency on an omitted field/],
    [{ ...object, dependentRequired: { id: 'other' } }, [['id']], /invalid dependency/],
    [{ ...object, patternProperties: { '[': { type: 'integer' } } }, [['id']], /Invalid schema property pattern/],
  ];
  for (const [schema, paths, message] of cases) {
    assert.throws(() => projectSelectedSchema(schema, paths),
      (error) => error instanceof SchemaProjectionError && message.test(error.message));
  }
});

test('rebases local references without changing their escaped pointer targets', () => {
  const root = { type: 'object', $defs: { 'a/b~c': { type: 'integer' } },
    properties: { id: { $ref: '#/$defs/a~1b~0c' }, hidden: { type: 'string' } } };
  const projected = projectSelectedSchema(root, [['id']]);
  const validate = new Ajv2020({ strict: false }).compile(projected);
  assert.equal(validate({ id: 1 }), true);
  assert.equal(validate({ id: '1' }), false);
  assert.equal(validate({ id: 1, hidden: 'x' }), false);
  assert.equal(root.properties.id.$ref, '#/$defs/a~1b~0c');
});

test('reports references that cannot safely be moved into a projected schema', () => {
  for (const [reference, message] of [['#named', /Named schema anchors/], ['#%', /Invalid local schema reference/]]) {
    assert.throws(() => preserveSchemaReferences({ properties: { id: { $ref: reference } } }, {}),
      (error) => error instanceof SchemaProjectionError && message.test(error.message));
  }
  assert.throws(() => preserveSchemaReferences({
    properties: { id: { $ref: '#/$defs/id' }, other: { $id: 'other.json', type: 'string' } },
  }, { $defs: { id: { type: 'integer' } } }), /nested schema IDs/);
});
