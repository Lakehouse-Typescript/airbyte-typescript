import assert from 'node:assert/strict';
import test from 'node:test';
import { searchPythonRegex, replacePythonRegex } from '../../dist/connectors/python-regex.js';

test('matches Python character classes, flags and escaped literals', () => {
  const cases = [
    ['é abc_12', '(?a)(\\w+)', 'abc_12'],
    ['é ١٢', '(?a)(\\d+)', ''],
    ['é! a', '([\\W]+)', '! '],
    ['é_! a', '([^\\W_]+)', 'é'],
    ['a😀b', '([a\\W]+)', 'a😀'],
    ['a\u0085b', '([\\s]+)', '\u0085'],
    ['a\u0085b', '(?a)([^\\s]+)', 'a\u0085b'],
    ['word', '(?i)(?# comment)(WORD)', 'word'],
    ['a#b', '(?x) (a\\#b) # trailing comment', 'a#b'],
    ['😀!', '(\\U0001F600)', '😀'],
    ['a-b', '([a\\-b]+)', 'a-b'],
    ['a.b', '(a\\.b)', 'a.b'],
    ['a\u0007b', '(\\a)', '\u0007'],
    ['first\\nsecond', '(\\\\n)', '\\n'],
  ];
  for (const [input, pattern, expected] of cases) assert.equal(searchPythonRegex(input, pattern), expected, pattern);
});

test('expands Python replacement escapes and validates patterns and references', () => {
  assert.equal(replacePythonRegex('ab', '(a)(b)', '\\101\\n\\t\\g<2>\\1\\!'), 'A\n\tba\\!');
  assert.equal(replacePythonRegex('a', '(a)', '\\0\\g<0>\\\\'), '\0a\\');
  for (const [pattern, message] of [
    ['(?au)(a)', /Conflicting/u], ['(?P<name', /named regular expression group/u],
    ['(?P=name', /named regular expression reference/u], ['(?#unfinished', /Unterminated/u],
    ['abc\\', /Incomplete regular expression escape/u], ['(\\U00110000)', /Unicode regular expression escape/u],
    ['(\\Ubad)', /Unicode regular expression escape/u],
  ]) assert.throws(() => searchPythonRegex('abc', pattern), message, pattern);
  for (const [replacement, message] of [
    ['abc\\', /Incomplete regular expression replacement escape/u], ['\\g<', /replacement reference/u],
    ['\\g<bad-name>', /replacement reference/u], ['\\777', /octal escape/u],
    ['\\q', /replacement escape/u], ['\\12', /Unknown regular expression group/u],
  ]) assert.throws(() => replacePythonRegex('abc', '(a)', replacement), message, replacement);
});
