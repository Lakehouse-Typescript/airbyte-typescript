import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('supports the encoding filters used by manifest authentication flows', () => {
  const value = 'hello café';
  const encoded = Buffer.from(value, 'utf8').toString('base64');
  for (const filter of ['base64encode', 'base64encoder', 'b64encode']) {
    assert.equal(evaluate(`value|${filter}`, { value }), encoded, filter);
  }
  for (const filter of ['base64decode', 'base64decoder', 'b64decode']) {
    assert.equal(evaluate(`value|${filter}`, { value: encoded }), value, filter);
  }
  assert.equal(evaluate("'abc'|base64binascii_decode", {}), 'YWJj');
  assert.equal(evaluate("'verifier'|codechallenges256", {}),
    createHash('sha256').update('verifier').digest('base64url'));
});

test('supports URL and JSON filter aliases with their distinct serialization rules', () => {
  const value = { b: '<&', a: 'café' };
  assert.equal(evaluate('value|tojsonstring', { value }), JSON.stringify(value));
  assert.equal(evaluate('value|tojson', { value }), '{"a": "caf\\u00e9", "b": "\\u003c\\u0026"}');
  assert.equal(evaluate('value|urlencoder', { value: [['a b', 'x/y'], ['a b', 'z']] }), 'a+b=x%2Fy&a+b=z');
  assert.equal(evaluate('value|urldecode', { value: 'caf%C3%A9%2Fx' }), 'café/x');
});

test('handles missing values, Unicode strings, and collection filters', () => {
  const examples = [
    ["obj.missing|d('fallback')", 'fallback'], ["false|default('fallback')", false],
    ["false|default('fallback', true)", 'fallback'], ["'  café  '|strip", 'café'],
    ["'😀ab'|length", 3], ["'😀ab'|first", '😀'], ["'ab😀'|last", '😀'],
    ["'😀ab'|list", ['😀', 'a', 'b']], ["{'a': 1, 'b': 2}|list", ['a', 'b']],
    ["['a', 'b']|reverse", ['b', 'a']], ["'你好 café_42!'|wordcount", 2],
  ];
  for (const [expression, expected] of examples) assert.deepEqual(evaluate(expression, { obj: {} }), expected, expression);
  assert.throws(() => evaluate('none|length', {}), /length/u);
  assert.throws(() => evaluate('none|strip', {}), /strip/u);
});
