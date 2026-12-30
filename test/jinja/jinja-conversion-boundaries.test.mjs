import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('normalizes ISO calendar, ordinal and week dates with different clock offsets', () => {
  const format = (value) => evaluate("format_datetime(value, '%Y-%m-%dT%H:%M:%S.%f%z')", { value });
  for (const [value, expected] of [
    ['2024-060T123456,123456+0230', '2024-02-29T10:04:56.123456+0000'],
    ['2024-W09-4T12:34:56.000001-02:30', '2024-02-29T15:04:56.000001+0000'],
    ['20240229T12:34+02', '2024-02-29T10:34:00.000000+0000'],
    ['2024-02-29T12', '2024-02-29T12:00:00.000000+0000'],
    ['2024-02-29T24:00Z', '2024-03-01T00:00:00.000000+0000'],
    ['2024-01-01', '2024-01-01T00:00:00.000000+0000'],
  ]) assert.equal(format(value), expected, value);
  for (const value of ['0000-01-01', '2023-366', '2024-W54-1', '2021-W53-1', '2024-W01-8',
    '2024-02-30', '2024-01-01T25:00', '2024-01-01T24:00:01Z', '2024-01-01T12:60Z',
    '2024-01-01T12:00:60Z', '2024-01-01T12:00+24:00', '2024-01-01T12:00+02:60', 'not a date']) {
    assert.throws(() => format(value), /Invalid datetime/u, value);
  }
});

test('converts numeric strings and validates rounding boundaries', () => {
  const filter = (expression, value) => evaluate('value|' + expression, { value });
  for (const [value, base, expected] of [
    ['-0x_Ff', 0, -255], ['+0o17', 8, 15], ['0b1_010', 2, 10], ['z', 36, 35],
    ['１２３', 10, 123], [true, 10, 1], [3.9, 10, 3], ['12.7', 10, 12], ['not a number', 10, 99],
  ]) assert.equal(filter('int(99, ' + base + ')', value), expected, String(value));
  assert.equal(filter('int(default=99, base=0)', '0xff'), 255);
  assert.equal(filter('float(default=7)', null), 7);
  assert.equal(filter("round(1, 'floor')", 1.29), 1.2);
  assert.equal(filter("round(1, 'ceil')", 1.21), 1.3);
  assert.equal(filter('round(0)', 2.5), 2);
  for (const expression of ["round(1, 'bad')", 'round(1.5)', 'round(0)']) {
    assert.throws(() => filter(expression, Number.POSITIVE_INFINITY), /round/u, expression);
  }
});

test('formats and selects nested collection values with defaults', () => {
  const rows = [{ a: { group: 'b', name: 'Z' } }, { a: { group: 'a', name: 'B' } },
    { a: { group: 'a', name: 'a' } }, { a: { group: 'a', name: 'A' } }];
  assert.deepEqual(evaluate("rows|sort(attribute='a.group,a.name')|map(attribute='a.name')|list", { rows }), ['a', 'A', 'B', 'Z']);
  assert.deepEqual(evaluate("rows|sort(reverse=true,attribute='a.group,a.name')|map(attribute='a.name')|list", { rows }),
    ['Z', 'B', 'a', 'A']);
  assert.deepEqual(evaluate("rows|map(attribute='a.missing',default='fallback')|list", { rows }), Array(4).fill('fallback'));
  assert.deepEqual(evaluate("rows|unique(attribute='a.name')|map(attribute='a.name')|list", { rows }), ['Z', 'B', 'a']);
  assert.equal(evaluate("'%s %% %r'|format('User01', 'User17')", {}), "User01 % 'User17'");
  assert.throws(() => evaluate("'%s %s'|format('one')", {}), /too few arguments/u);
  assert.throws(() => evaluate('[1]|map', {}), /requires a filter or attribute/u);
});
