import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

const rows = [
  { group: { name: 'Beta' }, rank: 2 }, { group: { name: 'alpha' }, rank: 1 },
  { group: { name: 'ALPHA' }, rank: 3 }, { group: { name: 'Beta' }, rank: 1 },
];

test('reads dotted and indexed attributes in map, selectattr, and rejectattr', () => {
  const scope = { rows, arr: [{ items: [{ id: 7 }] }, { items: [] }] };
  assert.deepEqual(evaluate("rows|map(attribute='group.name')|list", scope), ['Beta', 'alpha', 'ALPHA', 'Beta']);
  assert.deepEqual(evaluate("arr|map(attribute='items.0.id', default=0)|list", scope), [7, 0]);
  assert.deepEqual(evaluate("rows|selectattr('group.name','equalto','Beta')|map(attribute='rank')|list", scope), [2, 1]);
  assert.deepEqual(evaluate("rows|rejectattr('group.name','equalto','Beta')|map(attribute='rank')|list", scope), [1, 3]);
});

test('sorts multiple attributes stably and respects case settings for uniqueness', () => {
  const scope = { rows };
  assert.deepEqual(evaluate("rows|sort(attribute='group.name,rank')|map(attribute='rank')|list", scope), [1, 3, 1, 2]);
  assert.deepEqual(evaluate("rows|sort(reverse=true,attribute='group.name')|map(attribute='rank')|list", scope), [2, 1, 1, 3]);
  assert.deepEqual(evaluate("rows|unique(attribute='group.name')|map(attribute='rank')|list", scope), [2, 1]);
  assert.deepEqual(evaluate("rows|unique(case_sensitive=true,attribute='group.name')|map(attribute='rank')|list", scope), [2, 1, 3]);
});

test('joins attributes and string iterables', () => {
  assert.equal(evaluate("rows|join(',',attribute='group.name')", { rows }), 'Beta,alpha,ALPHA,Beta');
  assert.equal(evaluate("'abc'|join('-')", {}), 'a-b-c');
  assert.equal(evaluate("rows|join(d=':',attribute='missing')", { rows }), ':::');
});

test('iterates strings and mappings and accepts numeric attribute indexes', () => {
  assert.deepEqual(evaluate("'aba'|unique|list", {}), ['a', 'b']);
  assert.deepEqual(evaluate("{'b': 2, 'a': 1}|sort|list", {}), ['a', 'b']);
  assert.deepEqual(evaluate("{'x': 1}|map('upper')|list", {}), ['X']);
  assert.deepEqual(evaluate("rows|selectattr(0)|list", { rows: [[0, 1], [2, 3]] }), [[2, 3]]);
  assert.deepEqual(evaluate("rows|map(attribute=none)|list", { rows: [1, 2] }), [1, 2]);
  assert.deepEqual(evaluate("none|map(attribute='x')|list", {}), []);
  assert.equal(evaluate("'😀ab'[-3]", {}), '😀');
});

test('uses defaults for missing attributes while preserving null values', () => {
  const rows = [{ a: { b: null } }, { a: {} }, {}];
  assert.deepEqual(evaluate("rows|map(attribute='a.b',default=0)|list", { rows }), [null, 0, 0]);
  assert.deepEqual(evaluate("rows|map(attribute='a',default=none)|list", { rows }), [{ b: null }, {}, undefined]);
});
