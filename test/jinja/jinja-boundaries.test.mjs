import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('evaluates tuples, line continuations, arithmetic and collection values', () => {
  for (const [expression, expected] of [
    ['()', []], ['(1, 2)', [1, 2]], ['(1, 2,)', [1, 2]],
    ["'a\\\nb'", 'ab'], ["'a\\\r\nb'", 'ab'], ["'a\\q'", 'a\\q'],
    ['2 ** 3', 8], ["'2' - 1", 1], ['true - false', 1],
    ['values.length', 3], ['values[-1]', 3], ['values|list', [1, 2, 3]],
    ["{'a': 1, 'b': 2}|list", ['a', 'b']], ['none|list', []],
    ["str_to_datetime('2024-02-29T12:30:00Z').date().isoformat()", '2024-02-29'],
    ["duration('P1D') == duration('P1D')", true],
    ["str_to_datetime('2024-02-29') == str_to_datetime('2024-02-29')", true],
  ]) assert.deepEqual(evaluate(expression, { values: [1, 2, 3] }), expected, expression);
});

test('supports hash challenges, epoch milliseconds and numeric conversion boundaries', () => {
  assert.equal(evaluate("'verifier'|codechallenges256", {}), createHash('sha256').update('verifier').digest('base64url'));
  assert.equal(evaluate("format_datetime('1500', '%Y-%m-%d %H:%M:%S.%f', '%ms')", {}), '1970-01-01 00:00:01.500000');
  assert.equal(evaluate("format_datetime('2', '%Y-%m-%d %H:%M:%S', '%s')", {}), '1970-01-01 00:00:02');
  assert.equal(evaluate('today_utc().isoformat()', {}), new Date().toISOString().slice(0, 10));
  assert.equal(evaluate("'Infinity'|float", {}), Infinity);
  assert.equal(evaluate("'-Infinity'|float", {}), -Infinity);
  assert.ok(Number.isNaN(evaluate("'NaN'|float", {})));
  assert.equal(evaluate("'123'|int(0, 0)", {}), 123);
});

test('reports invalid operations with configuration errors', () => {
  for (const [expression, expected] of [
    ["('abc'|first)()", /can call only/u], ['none + 1', /numeric values/u], ['none < 1', /cannot be compared/u],
    ['[1]|map(attribute=[])|list', /attribute must be a string or integer/u],
    ["json_loads('{bad}')", /requires valid JSON/u], ["'text'|tojson(1.5)", /indentation/u],
    ["'text'|trim(1)", /trim requires a string/u], ["'text'|replace('t', 'x', 1.5)", /count must be an integer/u],
    ["format_datetime('13 PM', '%H', '%I %p')", /Invalid datetime fields/u],
  ]) assert.throws(() => evaluate(expression, {}), expected, expression);
});

test('string methods preserve the unsplit remainder and strip sets of characters', () => {
  for (const [expression, expected] of [
    ["'key:a:b'.split(':', 1)", ['key', 'a:b']], ["'a:b:'.split(sep=':', maxsplit=1)", ['a', 'b:']],
    ["'  a  b c '.split()", ['a', 'b', 'c']], ["'  a  b c '.split(maxsplit=1)", ['a', 'b c ']],
    ["'  a  '.split(None, 0)", ['a  ']], ["'   '.split()", []], ["'a::b'.split(':')", ['a', '', 'b']],
    ["'https://x.test///'.rstrip('/')", 'https://x.test'], ["'abbaaXYZab'.lstrip('ab')", 'XYZab'],
    ["'🦊xy🦊'.strip('🦊')", 'xy'], ["' x '.strip('')", ' x '],
  ]) assert.deepEqual(evaluate(expression, {}), expected, expression);
  assert.throws(() => evaluate("'abc'.split('')", {}), /separator/u);
});
