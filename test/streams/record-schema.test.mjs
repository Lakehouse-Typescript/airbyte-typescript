import assert from 'node:assert/strict';
import test from 'node:test';
import { projectAirbyteRecordData } from '../../dist/protocol/record-schema.js';

test('preserves selected JSON property names at every depth', () => {
  const record = JSON.parse('{"__proto__":{"id":7},"nested":{"__proto__":"value"},"constructor":"kept","ignored":1}');
  const schema = JSON.parse('{"type":"object","properties":{"__proto__":{"type":"object"},"nested":{"type":"object","properties":{"__proto__":{"type":"string"}},"additionalProperties":false},"constructor":{"type":"string"}},"additionalProperties":false}');
  const projected = projectAirbyteRecordData(record, schema);
  assert.deepEqual(JSON.parse(JSON.stringify(projected)), JSON.parse(
    '{"__proto__":{"id":7},"nested":{"__proto__":"value"},"constructor":"kept"}',
  ));
  assert.equal(Object.getPrototypeOf(projected), Object.prototype);
  assert.equal(Object.getPrototypeOf(projected.nested), Object.prototype);
});

test('preserves special names selected by patterns and additional properties', () => {
  const record = JSON.parse('{"__proto__":"value","toString":"text"}');
  for (const schema of [
    { type: 'object', patternProperties: { '^__': { type: 'string' }, '^to': { type: 'string' } },
      additionalProperties: false },
    { type: 'object', additionalProperties: { type: 'string' } },
  ]) {
    assert.deepEqual(projectAirbyteRecordData(record, schema), record);
  }
});

test('resolves local schema references with special property names', () => {
  const schema = JSON.parse('{"type":"object","properties":{"value":{"$ref":"#/$defs/__proto__"}},"$defs":{"__proto__":{"type":"object","properties":{"kept":{"type":"string"}},"additionalProperties":false}}}');
  assert.deepEqual(projectAirbyteRecordData({ value: { kept: 'yes', removed: 'no' } }, schema),
    { value: { kept: 'yes' } });
});

test('resolves percent-encoded JSON pointer fragments before projecting nested fields', () => {
  const schema = { type: 'object', properties: {
    value: { $ref: '#/$defs/caf%C3%A9%20~1~01%25' },
    other: { $ref: '#%2F$defs%2Fchoices%2FanyOf%2F0' },
  }, $defs: {
    'café /~1%': { type: 'object', properties: { kept: {} }, additionalProperties: false },
    choices: { anyOf: [{ type: 'object', properties: { id: {} }, additionalProperties: false }] },
  } };
  assert.deepEqual(projectAirbyteRecordData({ value: { kept: 1, hidden: 2 }, other: { id: 3, hidden: 4 } }, schema),
    { value: { kept: 1 }, other: { id: 3 } });
});

test('preserves additional fields when the schema leaves them open', () => {
  const schema = { type: 'object', properties: {
    id: { type: 'integer' }, nested: { type: 'object', properties: { known: { type: 'string' } } },
    items: { type: 'array', items: { type: 'object', properties: { known: { type: 'string' } } } },
  } };
  const data = { id: 1, extra: 'top', nested: { known: 'a', extra: 'nested' },
    items: [{ known: 'b', extra: 'array' }] };
  assert.deepEqual(projectAirbyteRecordData(data, schema), data);
  assert.deepEqual(projectAirbyteRecordData(data, { ...schema, additionalProperties: false }), {
    id: 1, nested: data.nested, items: data.items,
  });
});

test('preserves fields permitted by any schema alternative', () => {
  const schema = { type: 'object', properties: {
    payload: { anyOf: [
      { type: 'object', properties: { kind: { const: 'a' } }, additionalProperties: false },
      { type: 'object', properties: { kind: { const: 'b' } } },
    ] },
    closed: { allOf: [{ type: 'object', properties: { id: { type: 'integer' } }, additionalProperties: false },
      { type: 'object' }] },
    list: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'object',
      properties: { id: { type: 'integer' } } } }] },
  } };
  const data = { payload: { kind: 'b', extra: { value: 1 } }, closed: { id: 1, extra: 'drop' },
    list: [{ id: 2, extra: 'keep' }] };
  assert.deepEqual(projectAirbyteRecordData(data, schema), {
    ...data, closed: { id: 1 },
  });
});

test('applies overlapping patterns and recursive references', () => {
  const schema = { type: 'object', properties: { node: { $ref: '#/$defs/node' }, value: {
    type: 'object', properties: { a: {}, b: {} },
  } }, patternProperties: { '^value$': { type: 'object', properties: { a: {} }, additionalProperties: false } },
  $defs: { node: { type: 'object', properties: { id: {}, child: { $ref: '#/$defs/node' } }, additionalProperties: false } } };
  const data = { node: { id: 1, extra: 0, child: { id: 2, extra: 0 } }, value: { a: 1, b: 2 } };
  assert.deepEqual(projectAirbyteRecordData(data, schema), {
    node: { id: 1, child: { id: 2 } }, value: { a: 1 },
  });
});

test('preserves values when a declared type differs from the record', () => {
  const data = { value: { nested: 1 }, list: [{ id: 2 }], union: { nested: 3 } };
  const schema = { type: 'object', properties: { value: { type: 'string' }, list: { type: 'string' },
    union: { anyOf: [{ type: 'string' }, { type: 'number' }] } } };
  assert.deepEqual(projectAirbyteRecordData(data, schema), data);
});

test('projects JSON Schema tuple prefixes and the remaining items', () => {
  const item = { type: 'object', properties: { id: { type: 'integer' } }, additionalProperties: false };
  const data = { tuple: [{ id: 1, extra: 'drop' }, 'name', { id: 2, extra: 'drop' }] };
  const schema = { type: 'object', properties: {
    tuple: { type: 'array', prefixItems: [item, { type: 'string' }], items: item },
  }, additionalProperties: false };
  assert.deepEqual(projectAirbyteRecordData(data, schema), {
    tuple: [{ id: 1 }, 'name', { id: 2 }],
  });

  const closed = { ...schema, properties: { tuple: { ...schema.properties.tuple, items: false } } };
  assert.deepEqual(projectAirbyteRecordData({ tuple: data.tuple.slice(0, 2) }, closed), {
    tuple: [{ id: 1 }, 'name'],
  });
  const open = { ...schema, properties: { tuple: { type: 'array', prefixItems: [item] } } };
  assert.deepEqual(projectAirbyteRecordData(data, open), {
    tuple: [{ id: 1 }, 'name', { id: 2, extra: 'drop' }],
  });
});

test('projects recursive schemas beyond the previous depth limit', () => {
  const schema = { type: 'object', properties: { node: { $ref: '#/$defs/node' } }, $defs: {
    node: { type: 'object', properties: { id: {}, next: { $ref: '#/$defs/node' } }, additionalProperties: false },
  } };
  let node = { id: 1500, hidden: true };
  for (let id = 1499; id >= 0; id--) node = { id, hidden: true, next: node };
  let projected = projectAirbyteRecordData({ node }, schema).node;
  for (let id = 0; id <= 1500; id++) {
    assert.equal(projected.id, id);
    assert.equal(Object.hasOwn(projected, 'hidden'), false);
    projected = projected.next;
  }
  assert.equal(projected, undefined);
});

test('projects deeply nested arrays and repeated objects independently', () => {
  const schema = { type: 'object', properties: { left: { $ref: '#/$defs/node' }, right: { $ref: '#/$defs/node' } },
    $defs: { node: { type: 'object', properties: { children: { type: 'array', items: { $ref: '#/$defs/node' } } },
      additionalProperties: false } } };
  const shared = { children: [], hidden: true };
  const result = projectAirbyteRecordData({ left: { children: [shared] }, right: shared }, schema);
  assert.deepEqual(result, { left: { children: [{ children: [] }] }, right: { children: [] } });
  const cycle = { children: [] };
  cycle.children.push(cycle);
  assert.throws(() => projectAirbyteRecordData({ left: cycle }, schema), /circular/i);
});
