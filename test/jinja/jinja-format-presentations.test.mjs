import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('formats numeric and text presentations using Python formatting rules', () => {
  const cases = [
    [10, 'b', '1010'], [10, '#b', '0b1010'], [511, '#o', '0o777'], [255, '#X', '0XFF'],
    [-255, '+#010x', '-0x00000ff'], [123456789, '_x', '75b_cd15'],
    [123456789, '_d', '123_456_789'], [123456789, ',d', '123,456,789'], [65, 'c', 'A'],
    ['😀ab', '^7.2s', '  😀a   '], ['abc', '*<6s', 'abc***'], ['abc', '*>6s', '***abc'],
    [12, '=+7d', '+    12'], [-12, '=+7d', '-    12'], [1234, '010,d', '00,001,234'],
    [1234.5, '010,.2f', '001,234.50'], [-1234.5, '+014,.2f', '-00,001,234.50'],
    [2.675, '.2f', '2.67'], [2.5, '.0f', '2'], [3.5, '.0f', '4'],
    [1.25, '.2e', '1.25e+00'], [1.25, '.2E', '1.25E+00'], [1234.5, '.3g', '1.23e+03'],
    [0.00001234, '.3G', '1.23E-05'], [999.9, '.3g', '1e+03'], [0.125, '+.0%', '+12%'],
    [-0.001, 'z.2f', '0.00'], [1.25, '#.0f', '1.'], [1.25, '#.0e', '1.e+00'],
    [1.25, '#.4g', '1.250'], [1.25, '.2', '1.2'], [0.00001234, '.3', '1.23e-05'],
    [12, '.3f', '12.000'], [12345, 'n', '12345'], [1.25, 'n', '1.25'],
    [-1.25, ' 12.2f', '       -1.25'], [0.125, '=+10.1%', '+    12.5%'],
  ];
  for (const [value, spec, expected] of cases) {
    assert.equal(evaluate('pattern.format(value)', { pattern: '{0:' + spec + '}', value }), expected, spec);
  }
});

test('rejects invalid Python formatting combinations', () => {
  for (const [value, spec] of [
    ['abc', '+s'], ['abc', ',s'], ['abc', 'd'], [12, '.2d'], [12, ',x'], [12, '+c'],
    [-1, 'c'], [0x110000, 'c'], [1.5, 'x'], [1.5, '.101f'], [12, 'not-a-format'],
  ]) {
    assert.throws(() => evaluate('pattern.format(value)', { pattern: '{0:' + spec + '}', value }), /format/u, spec);
  }
});
