import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

function search(text, pattern) {
  return evaluate('text|regex_search(pattern)', { text, pattern });
}

function replace(text, pattern, replacement) {
  return evaluate('text|regex_replace(pattern,replacement)', { text, pattern, replacement });
}

test('searches Python patterns with Unicode classes, flags, and anchors', () => {
  assert.equal(search('Foo١٢', String.raw`(?i)foo(\d+)`), '١٢');
  assert.equal(search('id=你好_42\nx', String.raw`(?im)^ID=(\w+)`), '你好_42');
  assert.equal(search('foo', String.raw`\A(foo)\Z`), 'foo');
  assert.equal(search('x y', String.raw`(?x) (\w+) \s+ (\w+) # comment`), 'x');
  assert.equal(search('éclair!', String.raw`\b(\w+)\b`), 'éclair');
  assert.equal(search('éé 你好_42', String.raw`([\W]+)`), ' ');
  assert.equal(search('😀\u0085ß', String.raw`([\S]+)`), '😀');
  assert.equal(search('é_!', String.raw`([^\W_]+)`), 'é');
  assert.equal(search('b', '(a)?b'), null);
  assert.equal(search('abc', 'abc'), '');
  assert.equal(search('abc', 'no match'), '');
  assert.equal(evaluate("text|regex_search(regex='(ab)')", { text: 'abc' }), 'ab');
});

test('replaces Python group references and preserves literal dollar signs', () => {
  assert.equal(replace('a=12 b=34', String.raw`(?P<name>\w+)=(\d+)`, String.raw`\g<name>:\2:\g<0>`),
    'a:12:a=12 b:34:b=34');
  assert.equal(replace('a1', String.raw`(\w)(\d)`, String.raw`$1-\2-\\`), '$1-1-\\');
  assert.equal(replace('b', '(a)?b', String.raw`<\1>`), '<>');
  assert.equal(replace('abc', '', '!'), '!a!b!c!');
  assert.equal(evaluate("text|regex_replace(regex='(a)',replacement='b')", { text: 'a' }), 'b');
  assert.equal(search('word word', String.raw`(?P<word>\w+) (?P=word)`), 'word');
});

test('reports invalid patterns and replacement references', () => {
  assert.throws(() => search('abc', '('), /regular expression/u);
  assert.throws(() => replace('abc', '(a)', String.raw`\2`), /regular expression group/u);
  assert.throws(() => replace('xyz', '(a)', String.raw`\2`), /regular expression group/u);
  assert.throws(() => replace('xyz', '(?P<a>a)', String.raw`\g<missing>`), /regular expression group/u);
  assert.throws(() => replace('abc', '(a)', String.raw`\q`), /replacement escape/u);
});
