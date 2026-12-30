import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate, renderJinjaValue } from '../../dist/connectors/jinja.js';

test('formats strings with Python fields, conversions, and nested specifications', () => {
  for (const [pattern, a, b, named, expected] of [
    ['https://{}/api/public/v1/', 'example.com', '', '', 'https://example.com/api/public/v1/'],
    ['{{{0}}} {named!r}', 'a', 'b', 'world', "{a} 'world'"],
    ['{0[1]} / {named}', 'abc', 'b', 'world', 'b / world'],
    ['{!s} / {!r} / {named!a}', 'é', { x: true }, 'world', "é / {'x': True} / 'world'"],
    ['{0:>8} | {0:^9} | {0:.3s}', 'hello', '', '', '   hello |   hello   | hel'],
    ['{0:{1}.2f}', 12.345, 8, '', '   12.35'],
    ['{0:+010,d}', -12345, '', '', '-0,012,345'],
    ['{0:#010x} {0:_x}', 123456789, '', '', '0x075bcd15 75b_cd15'],
    ['{0:.2f} {0:.1e} {0:.3g}', 2.675, '', '', '2.67 2.7e+00 2.67'],
    ['{0:.0f} {1:.0f}', 2.5, 3.5, '', '2 4'],
    ['{0:z.2f}', -0.001, '', '', '0.00'],
    ['{0:.3g} {1:.3g}', 999.9, 0.00009999, '', '1e+03 0.0001'],
    ['{0:n}', 123456789, '', '', '123456789'],
    ['{0:+.0%}', 0.125, '', '', '+12%'],
    ['{0:.2} {0:.3}', 9.999, '', '', '1e+01 10.0'],
    ['{0:.5}', 1.2, '', '', '1.2'],
    ['{0:#.1}', 2.5, '', '', '2.e+00'],
    ['{0:#}', 0.00001, '', '', '1.e-05'],
    ['{0:z.2}', -0, '', '', '0.0'],
    ['{0:010,.2f}', 1234.5, '', '', '001,234.50'],
  ]) {
    assert.equal(evaluate('pattern.format(a, b, named=c)', { pattern, a, b, c: named }), expected, pattern);
  }
});

test('renders Python floating-point values in templates', () => {
  assert.equal(renderJinjaValue('value={{ value }}', { value: 0.00001 }), 'value=1e-05');
  assert.equal(renderJinjaValue('value={{ value }}', { value: 1.234567891234 }), 'value=1.234567891234');
  assert.equal(evaluate("'{0}'.format(value)", { value: -0 }), '-0.0');
});

test('joins Python string sequences and rejects invalid format fields', () => {
  assert.equal(evaluate("','.join(messages)", { messages: ['first', 'second'] }), 'first,second');
  assert.equal(evaluate("'-'.join(value)", { value: 'abc' }), 'a-b-c');
  assert.throws(() => evaluate("','.join(values)", { values: [1, 2] }), /join/u);
  for (const pattern of ['{} {0}', '{0} {}', '{0[-1]}', '{0!q}', '{0.__class__}', '{', '{0:10001}']) {
    assert.throws(() => evaluate('pattern.format(a)', { pattern, a: ['x'] }), /format/u, pattern);
  }
});
