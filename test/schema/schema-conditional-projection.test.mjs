import assert from 'node:assert/strict';
import test from 'node:test';
import Ajv2020 from 'ajv/dist/2020.js';
import { projectAirbyteRecordData } from '../../dist/protocol/record-schema.js';
import { projectSelectedSchema, SchemaProjectionError } from '../../dist/protocol/schema-projection.js';

test('preserves conditions when all fields used by the condition are selected', () => {
  const schema = { type: 'object', properties: { kind: { type: 'string' }, value: {}, hidden: { type: 'boolean' } },
    additionalProperties: false, if: { properties: { kind: { const: 'a' } }, required: ['kind'] },
    then: { properties: { value: { type: 'integer' } }, required: ['value'] },
    else: { properties: { value: { type: 'string' } } } };
  const projected = projectSelectedSchema(schema, [['kind'], ['value']]);
  const validate = new Ajv2020({ strict: false }).compile(projected);
  for (const [record, valid] of [
    [{ kind: 'a', value: 1 }, true], [{ kind: 'a', value: 'x' }, false], [{ kind: 'a' }, false],
    [{ kind: 'b', value: 'x' }, true], [{ kind: 'b', value: 1 }, false], [{ kind: 'b' }, true],
    [{ kind: 'b', value: 'x', hidden: true }, false],
  ]) assert.equal(validate(record), valid, JSON.stringify(record));
  assert.deepEqual(projectAirbyteRecordData({ kind: 'a', value: 1, hidden: true }, projected), { kind: 'a', value: 1 });
});

test('preserves fields forbidden by a conditional branch', () => {
  const schema = { type: 'object', properties: { mode: { type: 'string' }, value: { type: 'integer' } },
    if: { properties: { mode: { const: 'locked' } }, required: ['mode'] },
    then: { properties: { mode: true, value: false }, additionalProperties: false },
    else: { properties: { value: { type: 'integer' } }, required: ['value'] } };
  const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['mode'], ['value']]));
  assert.equal(validate({ mode: 'locked' }), true);
  assert.equal(validate({ mode: 'locked', value: 1 }), false);
  assert.equal(validate({ mode: 'open', value: 1 }), true);
  assert.equal(validate({ mode: 'open' }), false);
});

test('preserves referenced conditions and branches across allOf', () => {
  const schema = { type: 'object', properties: { kind: { type: 'string' }, value: {}, hidden: { type: 'string' } },
    $defs: { condition: { properties: { kind: { const: 'a' } }, required: ['kind'] },
      branch: { properties: { value: { type: 'integer' } }, required: ['value'] } },
    allOf: [{ if: { $ref: '#/$defs/condition' }, then: { $ref: '#/$defs/branch' },
      else: { properties: { value: { type: 'string' } } } }] };
  const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['kind'], ['value']]));
  assert.equal(validate({ kind: 'a', value: 2 }), true);
  assert.equal(validate({ kind: 'a', value: 'x' }), false);
  assert.equal(validate({ kind: 'b', value: 'x' }), true);
});

test('reports conditions that depend on omitted fields or partially selected objects', () => {
  const schema = { type: 'object', properties: { kind: { type: 'string' }, payload: { type: 'object',
    properties: { x: { type: 'integer' }, y: { type: 'string' } } } },
    if: { properties: { kind: { const: 'a' } } }, then: { required: ['payload'] } };
  assert.throws(() => projectSelectedSchema(schema, [['payload']]), SchemaProjectionError);
  assert.throws(() => projectSelectedSchema(schema, [['kind'], ['payload', 'x']]), SchemaProjectionError);
});

test('preserves conditional type constraints on nullable nested objects', () => {
  const schema = { type: 'object', properties: { payload: { type: ['object', 'null'],
    properties: { value: { type: 'integer' }, hidden: { type: 'string' } },
    if: { type: 'null' }, then: { type: 'object' }, else: { properties: { value: { type: 'integer' } } } } } };
  const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['payload', 'value']]));
  assert.equal(validate({ payload: null }), false);
  assert.equal(validate({ payload: { value: 1 } }), true);
});

test('preserves null rejection from overlapping conditional branches', () => {
  const schema = { type: 'object', properties: { payload: { type: ['object', 'null'],
    properties: { value: { type: 'integer' }, hidden: { type: 'string' } },
    if: { type: 'null' }, then: { oneOf: [{ properties: { value: { type: 'integer' } } }, { type: 'null' }] }
  } } };
  const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['payload', 'value']]));
  assert.equal(validate({ payload: null }), false);
  assert.equal(validate({ payload: { value: 1 } }), true);
});

test('preserves dependencies whose trigger fields are selected', () => {
  for (const keyword of ['dependentSchemas', 'dependencies']) {
    const schema = { type: 'object', properties: { flag: { type: 'boolean' }, value: { type: 'integer' },
      hidden: { type: 'string' } }, [keyword]: { flag: { required: ['value'], properties: { value: { minimum: 2 } } } } };
    const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['flag'], ['value']]));
    assert.equal(validate({}), true);
    assert.equal(validate({ flag: true }), false);
    assert.equal(validate({ flag: false, value: 1 }), false);
    assert.equal(validate({ flag: true, value: 2 }), true);
    assert.throws(() => projectSelectedSchema(schema, [['value']]), SchemaProjectionError);
  }
  for (const keyword of ['dependentRequired', 'dependencies']) {
    const schema = { type: 'object', properties: { flag: { type: 'boolean' }, value: { type: 'integer' } },
      [keyword]: { flag: ['value'] } };
    const validate = new Ajv2020({ strict: false }).compile(projectSelectedSchema(schema, [['flag'], ['value']]));
    assert.equal(validate({ flag: true }), false);
    assert.equal(validate({ flag: false, value: 1 }), true);
  }
});
