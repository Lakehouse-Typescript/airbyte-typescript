import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('sums values and nested attributes with an optional start', () => {
  assert.equal(evaluate('[1, 2, 3]|sum', {}), 6);
  assert.equal(evaluate('rows|sum(attribute="a.n",start=10)', { rows: [{ a: { n: 2 } }, { a: { n: 3 } }] }), 15);
  assert.deepEqual(evaluate('rows|sum(start=[])', { rows: [[1], [2, 3]] }), [1, 2, 3]);
  assert.equal(evaluate('[]|sum(start=5)', {}), 5);
  assert.throws(() => evaluate("['1']|sum", {}), /sum/u);
});

test('selects minimum and maximum elements using Jinja case and attribute rules', () => {
  const rows = [{ a: { name: 'Z' } }, { a: { name: 'b' } }, { a: { name: 'A' } }];
  assert.deepEqual(evaluate("rows|min(attribute='a.name')", { rows }), rows[2]);
  assert.deepEqual(evaluate("rows|max(attribute='a.name')", { rows }), rows[0]);
  assert.deepEqual(evaluate("rows|min(case_sensitive=true,attribute='a.name')", { rows }), rows[2]);
  assert.equal(evaluate("'aB'|min", {}), 'a');
  assert.equal(evaluate('[]|max', {}), undefined);
  assert.equal(evaluate("max('abc')", {}), 'c');
  assert.equal(evaluate("min({'b': 1, 'a': 2})", {}), 'a');
});

test('preserves leading underscores in Airbyte snake case', () => {
  assert.equal(evaluate("camel_case_to_snake_case('_Foo')", {}), '__foo');
  assert.equal(evaluate("camel_case_to_snake_case('_hello')", {}), '_hello');
});
