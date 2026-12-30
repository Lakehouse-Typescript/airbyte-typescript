import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateJinjaExpression as evaluate, renderJinjaMapping, renderJinjaValue } from '../../dist/connectors/jinja.js';

test('Jinja exposes datetime and duration fields and formats supported timespecs', () => {
  const date = "str_to_datetime('2024-02-29T12:34:56.123456Z')";
  for (const [field, expected] of Object.entries({ year: 2024, month: 2, day: 29, hour: 12, minute: 34,
    second: 56, microsecond: 123456, tzinfo: 'UTC' })) {
    assert.equal(evaluate(`${date}.${field}`, {}), expected, field);
  }
  assert.equal(evaluate(`${date}.weekday()`, {}), 3);
  assert.equal(evaluate(`${date}.timestamp()`, {}), Date.parse('2024-02-29T12:34:56Z') / 1000 + 0.123456);
  for (const [timespec, expected] of Object.entries({ hours: '2024-02-29 12+00:00',
    minutes: '2024-02-29 12:34+00:00', seconds: '2024-02-29 12:34:56+00:00',
    milliseconds: '2024-02-29 12:34:56.123+00:00', microseconds: '2024-02-29 12:34:56.123456+00:00' })) {
    assert.equal(evaluate(`${date}.isoformat(' ', '${timespec}')`, {}), expected);
  }
  assert.throws(() => evaluate(`${date}.isoformat('xx')`, {}), /single separator/u);
  assert.throws(() => evaluate(`${date}.isoformat('T', 'bad')`, {}), /timespec/u);
  const duration = "duration('P1Y2M3DT4H5M6.123S')";
  for (const [field, expected] of Object.entries({ years: 1, months: 2, days: 3, seconds: 14706, microseconds: 123000 })) {
    assert.equal(evaluate(`${duration}.${field}`, {}), expected, field);
  }
  assert.equal(evaluate("duration('-PT0.000001S').microseconds", {}), 999999);
  assert.equal(evaluate("duration('-PT0.000001S').days", {}), -1);
});

test('Jinja formats named, indexed and nested fields and rejects unsafe format fields', () => {
  const scope = { item: { name: 'User01', values: [3, 7] }, width: 6 };
  const cases = [
    ['{item.name}: {item.values[1]}', 'User01: 7'],
    ['{0:0{width}d}', '000042'],
    ['{0!s} {0!r} {0!a}', "é 'é' '\\xe9'"],
    ['{{{item.name}}}', '{User01}'],
  ];
  for (const [format, expected] of cases) {
    const expression = 'format.format(number, item=item, width=width)';
    const number = format.includes('!') ? 'é' : 42;
    assert.equal(evaluate(expression, { ...scope, format, number }), expected, format);
  }
  for (const format of ['}', '{', '{0} {}', '{missing}', '{0.__class__}', '{0.constructor}', '{0[bad]}', '{0!x}', '{0:{1:{2}}}']) {
    assert.throws(() => evaluate('format.format(value)', { format, value: 'x' }), /format/u, format);
  }
});

test('Jinja validates syntax, methods and arithmetic boundaries', () => {
  for (const expression of ['1 not 2', '[1,', '{a 1}', '(1', 'x.', 'x|', 'x is', '"unterminated', '@',
    'foo()', 'value.__proto__()', '1 / 0', '2 ** 10000', "'x' * 1.5", "'x' * 1000000000"]) {
    assert.throws(() => evaluate(expression, { value: {} }), undefined, expression);
  }
  for (const expression of ["[1].append()", "{}.update(1)", "{}.update([['x']])", "{}.update({}, {})",
    "'a'.join()", "'a'.join([1])", "'a'.unknown()", "'x'|replace('x')", "1|length", "1|reverse",
    "[1]|map", "[1]|sum(start='x')", "[1]|selectattr", "'x'|truncate(1)"]) {
    assert.throws(() => evaluate(expression, {}), undefined, expression);
  }
  assert.deepEqual(renderJinjaMapping({ number: '{{ 3 }}', nested: ['{{ true }}', '{{ none }}'] }, {}),
    { number: 3, nested: [true, null] });
  assert.throws(() => renderJinjaMapping({ '{{ [1] }}': 'value' }, {}), /keys must be scalar/u);
  assert.throws(() => renderJinjaValue('{% for a, b in values %}{{ a }}{% endfor %}', { values: [1] }));
  assert.equal(renderJinjaValue('{% for a, b in values %}{{ a }}={{ b }};{% endfor %}',
    { values: [['key', 2], 'ab'] }), 'key=2;a=b;');
  assert.throws(() => renderJinjaValue('{% for a, b in values %}{{ a }}{% endfor %}', { values: [[1, 2, 3]] }));
});

test('Jinja handles string, numeric, and collection filter edge values', () => {
  const cases = [
    ["'  abc  '.strip()", 'abc'], ["'abc'.startswith('a')", true], ["'abc'.endswith('c')", true],
    ["'a b  c'.split()", ['a', 'b', 'c']], ["'banana'.replace('a', 'o', 2)", 'bonona'],
    ["'abc'.replace('', '-', 2)", '-a-bc'], ["'abc'.count('')", 4],
    ["{'a': 1}.get('missing', 2)", 2], ["{'a': 1}.keys()", ['a']], ["{'a': 1}.values()", [1]],
    ["{'a': 1}.items()", [['a', 1]]], ["{'a': 1}.copy()", { a: 1 }],
    ["'  ABC  '|trim|lower", 'abc'], ["'xyhelloxy'|trim('xy')", 'hello'],
    ["'a b c'|wordcount", 3], ["'hello world'|truncate(8, true, '...', 0)", 'hello...'],
    ["'ff'|int(0, 16)", 255], ["'0b101'|int(0, 0)", 5], ["'bad'|int(7)", 7],
    ["'1_2.5'|float", 12.5], ["'bad'|float(3)", 3], ["[]|min", undefined],
    ["[3, 1, 2]|max", 3], ["[1, true, 3]|sum", 5], ["[{'n': 2}, {'n': 3}]|sum(attribute='n')", 5],
    ["'hello'|base64encode|base64decode", 'hello'], ["'hello'|b64encode|b64decode", 'hello'],
    ["'a b'|urlencode", 'a%20b'], ["'a%20b'|urldecode", 'a b'],
  ];
  for (const [expression, expected] of cases) assert.deepEqual(evaluate(expression, {}), expected, expression);
});
