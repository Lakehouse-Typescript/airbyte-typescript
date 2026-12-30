import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate, renderJinjaValue } from '../../dist/connectors/jinja.js';

test('converts numbers using Jinja defaults, bases, and decimal fallback', () => {
  const examples = [
    ["'1e3'|int", 1000], ["'42.9'|int", 42], ["'ff'|int(0,16)", 255],
    ["'0xff'|int(base=0)", 255], ["'invalid'|int(99,16)", 99],
    ["'12x'|int(9)", 9], ['none|int(7)', 7], ['false|int', 0],
    ['none|float(7)', 7], ["'0x10'|float(7)", 7], ["'1_234.5'|float", 1234.5],
    ["'1e3'|float", 1000], ["'١٢٣'|int", 123],
  ];
  for (const [expression, expected] of examples) assert.equal(evaluate(expression, {}), expected, expression);
});

test('uses Python string conversion and Unicode word boundaries', () => {
  const examples = [
    ['42|lower', '42'], ['none|upper', 'NONE'], ["'hELLO-WORLD!FOO'|title", 'Hello-World!foo'],
    ["'aBaC'|capitalize", 'Abac'], ["'你好 café_42!'|wordcount", 2],
    ["'xyhelloyx'|trim('xy')", 'hello'], ["'abc'|trim('')", 'abc'],
  ];
  for (const [expression, expected] of examples) assert.equal(evaluate(expression, { obj: {} }), expected, expression);
});

test('truncates with Jinja leeway and replaces empty strings', () => {
  const examples = [
    ["'foo bar baz qux'|truncate(9)", 'foo...'], ["'foo bar baz qux'|truncate(9,true)", 'foo ba...'],
    ["'foo bar baz qux'|truncate(11)", 'foo bar baz qux'],
    ["'a b c d e f'|truncate(length=4,end='.',leeway=0)", 'a.'],
    ["'abc'|replace('', '-')", '-a-b-c-'], ["'abc'|replace('', '-',2)", '-a-bc'],
    ["'aaa'|replace('a','b',count=2)", 'bba'],
  ];
  for (const [expression, expected] of examples) assert.equal(evaluate(expression, {}), expected, expression);
});

test('encodes URL paths, query pairs, and Airbyte URLs with their respective rules', () => {
  const value = 'a b/c?d=e&f=é~*';
  assert.equal(evaluate('value|urlencode', { value }), 'a%20b/c%3Fd%3De%26f%3D%C3%A9~%2A');
  assert.equal(evaluate('sanitize_url(value)', { value }), 'a+b%2Fc%3Fd%3De%26f%3D%C3%A9~%2A');
  assert.equal(evaluate('value|urlencode', { value: { 'x y': 'a b/c?~*', none: null } }),
    'x+y=a+b%2Fc%3F~%2A&none=None');
  assert.equal(evaluate('value|urlencode', { value: [['a', 'x y'], ['a', 'z/']] }), 'a=x+y&a=z%2F');
});

test('uses the Airbyte string filter and Jinja JSON serialization', () => {
  assert.equal(evaluate('true|string', {}), '"""true"""');
  assert.equal(renderJinjaValue('{{ value|string }}', { value: { a: true, b: 'é' } }), '{"a": true, "b": "é"}');
  assert.equal(renderJinjaValue('value={{ value|string }}', { value: null }), 'value="""null"""');
  assert.equal(evaluate("{'b': '<&', 'a': 'é'}|tojson", {}), '{"a": "\\u00e9", "b": "\\u003c\\u0026"}');
  assert.equal(evaluate("[1,2]|tojson(indent=2)", {}), '[\n  1,\n  2\n]');
  assert.equal(evaluate("'abc'|regex_search('abc')", {}), '');
  assert.equal(evaluate("'abc'|regex_search('(ab)c')", {}), 'ab');
});
