import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate } from '../../dist/connectors/jinja.js';

test('selects and rejects values using named tests and their arguments', () => {
  const scope = { values: [0, 1, 2, 3, 4, 5], rows: [{ n: 0 }, { n: 2 }, { n: 3 }, {}] };
  const examples = [
    ["values|select('divisibleby', 2)|list", [0, 2, 4]],
    ["values|reject('odd')|list", [0, 2, 4]],
    ["values|select('in', [1, 3])|list", [1, 3]],
    ["'abc'|select('in', 'ac')|list", ['a', 'c']],
    ["rows|selectattr('n', 'defined')|map(attribute='n')|list", [0, 2, 3]],
    ["rows|rejectattr('n', 'defined')|list", [{}]],
    ["rows|selectattr('n')|map(attribute='n')|list", [2, 3]],
    ["values|select|list", [1, 2, 3, 4, 5]],
    ["none|rejectattr('n')|list", []],
  ];
  for (const [expression, expected] of examples) assert.deepEqual(evaluate(expression, scope), expected, expression);
  assert.throws(() => evaluate('rows|selectattr|list', scope), /attribute/u);
  assert.throws(() => evaluate("values|select('unknown')|list", scope), /Unsupported manifest test/u);
});

test('supports string and collection methods used in manifest expressions', () => {
  const examples = [
    ["'banana'.count('an')", 2], ["'banana'.find('na')", 2], ["'banana'.find('z')", -1],
    ["'hELLO-wORLD'.title()", 'Hello-World'], ["'  abc  '.lstrip()", 'abc  '],
    ["'  abc  '.rstrip()", '  abc'], ["[1, 2, 1].count(1)", 2],
    ["[1, 2, 1].index(2)", 1], ["[1, 2].copy()", [1, 2]],
    ["[1, 2].length", 2], ["'😀ab'.length", 3],
    ["'|'.join(['a', 'b'])", 'a|b'], ["[1, 2, 3]|reverse|list", [3, 2, 1]],
    ["'abc'|reverse", 'cba'], ["['ab', 'cd']|map('upper')|list", ['AB', 'CD']],
  ];
  for (const [expression, expected] of examples) assert.deepEqual(evaluate(expression, {}), expected, expression);
  assert.throws(() => evaluate('[1].index(2)', {}), /not found/u);
  assert.throws(() => evaluate("'-'.join([1])", {}), /string values/u);
  assert.throws(() => evaluate('none|reverse', {}), /reverse/u);
});

test('hashes manifest values with the requested algorithm and salt', () => {
  assert.equal(evaluate("'hello'|hash", {}), createHash('md5').update('hello').digest('hex'));
  assert.equal(evaluate("'hello'|hash('sha256', 'salt')", {}), createHash('sha256').update('hellosalt').digest('hex'));
  assert.equal(evaluate("'hello'|hmac('secret')", {}), createHmac('sha256', 'secret').update('hello').digest('hex'));
  assert.throws(() => evaluate("'hello'|hash('unknown')", {}), /Unsupported hash/u);
  assert.throws(() => evaluate("'hello'|hmac('secret', 'md5')", {}), /sha256/u);
});

test('parses ordinal dates and formats local dates and duration values', (t) => {
  t.mock.method(Date, 'now', () => Date.parse('2024-01-01T20:00:00Z'));
  const examples = [
    ["format_datetime('2024-060','%Y-%m-%d','%Y-%j')", '2024-02-29'],
    ["format_datetime('Sunday March 03 2024 12:30 PM','%Y-%m-%d %H:%M','%A %B %d %Y %I:%M %p')", '2024-03-03 12:30'],
    ["format_datetime('1.5','%s_as_float','%s_as_float')", '1.5'],
    ["today_with_timezone('Asia/Kolkata').isoformat()", '2024-01-02'],
    ["format_datetime(today_with_timezone('Asia/Kolkata'),'%Y-%m-%d %H:%M %z')", '2024-01-02 00:00 +0530'],
    ["(duration('P1D') + duration('PT2H')).total_seconds()", 93600],
    ["([duration('PT1H'), duration('PT2H')]|sum(start=duration('PT0S'))).total_seconds()", 10800],
    ["timestamp('1970-01-01T00:00:01.500000Z')", 1.5],
  ];
  for (const [expression, expected] of examples) assert.deepEqual(evaluate(expression, {}), expected, expression);
  assert.throws(() => evaluate("format_datetime('2023-366','%Y','%Y-%j')", {}), /Invalid datetime fields/u);
});
