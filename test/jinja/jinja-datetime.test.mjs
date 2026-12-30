import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate, renderJinjaValue } from '../../dist/connectors/jinja.js';

test('preserves microseconds across ISO parsing, formatting, and arithmetic', () => {
  assert.equal(evaluate("format_datetime('2024-02-29T12:30:00.123456+02:00','%Y-%m-%dT%H:%M:%S.%f%z')", {}),
    '2024-02-29T10:30:00.123456+0000');
  assert.equal(evaluate("str_to_datetime('2024-02-29T12:30:00.123456Z').microsecond", {}), 123456);
  assert.equal(evaluate("format_datetime(str_to_datetime('2024-02-29T12:30:00.999999Z') + duration('PT0.000001S'),'%S.%f')", {}),
    '01.000000');
  assert.equal(evaluate("format_datetime(str_to_datetime('2024-02-29T12:30:00.000000Z') - duration('PT0.000001S'),'%M:%S.%f')", {}),
    '29:59.999999');
  assert.equal(evaluate("str_to_datetime('2024-01-01T00:00:00.000001Z') > str_to_datetime('2024-01-01T00:00:00.000000Z')", {}), true);
});

test('parses formatted microseconds and valid ISO date forms', () => {
  assert.equal(evaluate("format_datetime('2024/02/29 12:30:00.123456','%f','%Y/%m/%d %H:%M:%S.%f')", {}), '123456');
  assert.equal(evaluate("format_datetime('2024/02/29 12:30:00.123456+0200','%H:%M:%S.%f%z','%Y/%m/%d %H:%M:%S.%f%z')", {}),
    '12:30:00.123456+0200');
  for (const value of ['20240229', '2024-060', '2024-W09-4']) {
    assert.equal(evaluate("format_datetime(value,'%Y-%m-%d')", { value }), '2024-02-29');
  }
  assert.equal(evaluate("format_datetime('0001-01-01T00:00:00Z','%Y-%m-%d')", {}), '0001-01-01');
  assert.throws(() => evaluate("str_to_datetime('2024-02-30')", {}), /Invalid datetime/u);
});

test('formats Airbyte epoch and millisecond directives', () => {
  const scope = { value: '2024-02-29T10:30:00.123456Z' };
  assert.equal(evaluate("format_datetime(value,'%s')", scope), '1709202600');
  assert.equal(evaluate("format_datetime(value,'%ms')", scope), '1709202600123');
  assert.equal(evaluate("format_datetime(value,'%epoch_microseconds')", scope), '1709202600123456');
  assert.equal(evaluate("format_datetime(value,'%Y-%m-%dT%H:%M:%S.%_ms')", scope), '2024-02-29T10:30:00.123');
  assert.equal(evaluate("format_datetime('1969-12-31T23:59:59.999999Z','%epoch_microseconds')", {}), '-1');
  assert.equal(evaluate("format_datetime('1969-12-31T23:59:59.999999Z','%ms')", {}), '0');
  assert.equal(evaluate("format_datetime(1709202600123456,'%f','%epoch_microseconds')", {}), '123456');
  assert.equal(evaluate("format_datetime(-1,'%S.%f','%epoch_microseconds')", {}), '59.999999');
  assert.equal(evaluate("format_datetime(1709202600123,'%f','%ms')", {}), '123000');
});

test('renders Python datetime and duration values and supports calendar arithmetic', () => {
  assert.equal(renderJinjaValue("{{ str_to_datetime('2024-02-29T12:30:00.123456Z') }}", {}),
    '2024-02-29 12:30:00.123456+00:00');
  assert.equal(evaluate("str_to_datetime('2024-02-29T12:30:00.123456Z').isoformat(timespec='milliseconds')", {}),
    '2024-02-29T12:30:00.123+00:00');
  assert.equal(renderJinjaValue("{{ duration('P1D') }}", {}), '1 day, 0:00:00');
  assert.equal(renderJinjaValue("{{ duration('-PT0.000001S') }}", {}), '-1 day, 23:59:59.999999');
  assert.equal(renderJinjaValue("{{ duration('P1Y2M3DT4H5M6.123456S') }}", {}),
    '1 years, 2 months, 3 days, 4:05:06.123456');
  assert.equal(renderJinjaValue("{{ duration('P0001-02-03T04:05:06') }}", {}),
    '1 years, 2 months, 3 days, 4:05:06');
  assert.equal(evaluate("format_datetime(duration('+P1M') + str_to_datetime('2024-01-31'),'%Y-%m-%d')", {}),
    '2024-02-29');
  assert.equal(evaluate("duration('PT1,25S').microseconds", {}), 250000);
  assert.throws(() => evaluate("duration('P')", {}), /Invalid ISO/u);
  assert.throws(() => evaluate("str_to_datetime('2024-01-31') + duration('P0.5Y')", {}), /whole years/u);
});
