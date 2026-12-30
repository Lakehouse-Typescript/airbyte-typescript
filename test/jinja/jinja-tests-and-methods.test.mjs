import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('evaluates Jinja type, membership and numeric tests', () => {
  const cases = [
    ['config.missing is defined', false], ['none is defined', true], ['config.missing is undefined', true],
    ['none is none', true], ['false is boolean', true], ['true is true', true], ['false is false', true],
    ['12 is integer', true], ['1.5 is float', true], ['true is number', true], ['true is integer', false],
    ["'abc' is string", true], ["{} is mapping", true], ['[] is sequence', true],
    ['{} is iterable', true], ['3 is iterable', false], ['(-3) is odd', true], ['4 is even', true],
    ['6 is divisibleby(3)', true], ['6 is divisibleby(0)', false], ["'6' is divisibleby(3)", false],
    ["{'a': 1} is equalto({'a': 1})", true], ['2 is sameas(true)', false],
    ["'a' is in('cat')", true], ['2 is in([1, 3])', false], ['2 is in(3)', false],
  ];
  for (const [expression, expected] of cases) assert.equal(evaluate(expression, { config: {} }), expected, expression);
  assert.throws(() => evaluate('1 is unknown_test', {}), /Unsupported manifest test/u);
});

test('supports mapping and list methods while validating their arguments', () => {
  const scope = { object: { first: 1 }, list: [1, 2, 1] };
  assert.equal(evaluate("object.get('missing', 9)", scope), 9);
  assert.deepEqual(evaluate('object.keys()', scope), ['first']);
  assert.deepEqual(evaluate('object.values()', scope), [1]);
  assert.deepEqual(evaluate('object.items()', scope), [['first', 1]]);
  assert.deepEqual(evaluate('object.copy()', scope), { first: 1 });
  assert.equal(evaluate("object.update([['second', 2]], third=3)", scope), null);
  assert.deepEqual(scope.object, { first: 1, second: 2, third: 3 });
  assert.equal(evaluate('list.append(3)', scope), null);
  assert.equal(evaluate('list.count(1)', scope), 2);
  assert.equal(evaluate('list.index(3)', scope), 3);
  assert.deepEqual(evaluate('list.copy()', scope), [1, 2, 1, 3]);
  for (const expression of ["object.update('bad')", 'object.update([[1]])', 'object.update({}, {})',
    'list.append()', 'list.append(1, 2)', 'list.index(9)']) {
    assert.throws(() => evaluate(expression, scope), /update|append|index/u, expression);
  }
});

test('combines sequences, durations and datetime differences', () => {
  const cases = [
    ["'ab' * 3", 'ababab'], ["2 * 'ab'", 'abab'], ['[1, 2] * 2', [1, 2, 1, 2]],
    ['2 * [1, 2]', [1, 2, 1, 2]], ['[1] + [2]', [1, 2]], ["'a' + 'b'", 'ab'],
    ["(duration('PT3S') - duration('PT1S')).total_seconds()", 2],
    ["(duration('PT2S') * 3).total_seconds()", 6],
    ["(3 * duration('PT2S')).total_seconds()", 6],
    ["(str_to_datetime('2025-01-01T00:00:02Z') - str_to_datetime('2025-01-01T00:00:00Z')).total_seconds()", 2],
  ];
  for (const [expression, expected] of cases) assert.deepEqual(evaluate(expression, {}), expected, expression);
});
