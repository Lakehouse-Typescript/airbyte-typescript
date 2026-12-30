import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression, renderJinjaValue } from '../../dist/connectors/jinja.js';

test('evaluates chained comparisons in order and only once', () => {
  let reads = 0;
  const scope = { get middle() { reads += 1; return 2; } };
  assert.equal(evaluateJinjaExpression('1 < middle < 3', scope), true);
  assert.equal(reads, 1);
  assert.equal(evaluateJinjaExpression('3 > 2 > 4', {}), false);
  assert.equal(evaluateJinjaExpression('1 == 1 == true', {}), true);
  assert.equal(evaluateJinjaExpression('5 < 3 < missing', {}), false);
});

test('binds tests to individual comparison operands', () => {
  assert.equal(evaluateJinjaExpression('0 < 1 is number', {}), true);
  assert.equal(evaluateJinjaExpression('1 < 2 is number', {}), false);
  assert.equal(evaluateJinjaExpression('1 is number == true', {}), true);
  assert.equal(evaluateJinjaExpression('2 is not string and 1 < 2 < 3', {}), true);
  assert.equal(evaluateJinjaExpression('2 in [1, 2] == true', {}), false);
  assert.equal(renderJinjaValue('selected={{ 1 < score < 5 }}', { score: 3 }), 'selected=True');
});

test('uses Jinja precedence for arithmetic, concatenation, and filters', () => {
  assert.equal(evaluateJinjaExpression('2 ** 3 ** 2', {}), 64);
  assert.equal(evaluateJinjaExpression('-2 ** 2', {}), 4);
  assert.equal(evaluateJinjaExpression('2 ** -2', {}), 0.25);
  assert.equal(evaluateJinjaExpression('-2|string', {}), '"""-2"""');
  assert.equal(evaluateJinjaExpression('1 ~ 2 + "3"', {}), '123');
  assert.equal(evaluateJinjaExpression('true is odd and false is even', {}), true);
});

test('rounds with Python tie handling and supports negative precision and methods', () => {
  const cases = [
    ['2.5|round', 2], ['3.5|round', 4], ['2.675|round(2)', 2.67],
    ['125|round(-1)', 120], ['135|round(-1)', 140], ['(-125)|round(-1)', -120],
    ['1.239|round(2, method="floor")', 1.23], ['1.231|round(precision=2, method="ceil")', 1.24],
    ['(-1.231)|round(2, method="floor")', -1.24],
    ['125|round(20, method="floor")', 125], ['125|round(324, method="ceil")', 125],
  ];
  for (const [expression, expected] of cases) assert.equal(evaluateJinjaExpression(expression, {}), expected, expression);
  assert.throws(() => evaluateJinjaExpression('1.2|round(1, method="other")', {}), /round/i);
});

test('orders sequences and Unicode strings by Python comparison rules', () => {
  assert.equal(evaluateJinjaExpression('[1, [2, 3]] < [1, [2, 4]]', {}), true);
  assert.equal(evaluateJinjaExpression('[1] < [1, 0]', {}), true);
  assert.equal(evaluateJinjaExpression('high > low', { high: '\u{10000}', low: '\ue000' }), true);
  assert.equal(evaluateJinjaExpression('[true, 2] == [1, 2]', {}), true);
  assert.equal(evaluateJinjaExpression('1 is sameas true', {}), false);
  assert.equal(evaluateJinjaExpression("{'a': 1} is sameas({'a': 1})", {}), false);
  assert.equal(evaluateJinjaExpression('record is sameas(record)', { record: {} }), true);
});

test('decodes Jinja string escapes without changing literal Unicode', () => {
  for (const [expression, expected] of [
    [String.raw`'\u00e9'`, 'é'], [String.raw`'\U0001f600'`, '😀'],
    [String.raw`'\x41\101'`, 'AA'], [String.raw`'\a\b\f\v'`, '\x07\b\f\v'],
    [String.raw`'é\n😀'`, 'é\n😀'], [String.raw`'\\u00e9'`, '\\u00e9'],
  ]) assert.equal(evaluateJinjaExpression(expression, {}), expected);
  assert.throws(() => evaluateJinjaExpression(String.raw`'\u12zz'`, {}), /escape/i);
});

test('parses Jinja numeric literal bases and separators', () => {
  for (const [expression, expected] of [
    ['0xff', 255], ['0x_FF', 255], ['0b101', 5], ['0o17', 15],
    ['1_000 + 2', 1002], ['1.2_5e1', 12.5], ['00', 0],
  ]) assert.equal(evaluateJinjaExpression(expression, {}), expected, expression);
  assert.throws(() => evaluateJinjaExpression('012', {}));
  assert.throws(() => evaluateJinjaExpression('9007199254740993', {}), /range/i);
  assert.throws(() => evaluateJinjaExpression('0x20000000000001', {}), /range/i);
});
