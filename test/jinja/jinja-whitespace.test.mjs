import assert from 'node:assert/strict';
import test from 'node:test';
import { renderJinjaValue } from '../../dist/connectors/jinja.js';

// Expected output follows Jinja's default environment and explicit trim markers.
for (const [template, expected] of [
  ['A  {{- 3 -}}  B', 'A3B'],
  ['A \n {{- 3 }} B', 'A3 B'],
  ['A  {{ 3 -}} \n  B', 'A  3B'],
  ['A  {%- set x = 2 -%}  B{{ x }}', 'AB2'],
  ['A {#- comment -#} B', 'AB'],
  ['A {#+ comment +#} B', 'A  B'],
  ['A {%+ set x=1 +%} B', 'A  B'],
  ['A {% raw %}{{ x }}{% broken {# stuff{% endraw %} B', 'A {{ x }}{% broken {# stuff B'],
  ['A {%- raw -%}  {{- broken  {%- endraw -%} B', 'A{{- brokenB'],
  ['A {% for x in xs -%} {{- x -}} {%- endfor %} B', 'A 12 B'],
  ['A {{- -3 }} B', 'A-3 B'],
  ['A {{ {"a": 3}["a"] -}} B', 'A 3B'],
]) {
  test('renders Jinja whitespace controls ' + JSON.stringify(template), () => {
    assert.equal(renderJinjaValue(template, { xs: [1, 2] }), expected);
  });
}

test('preserves typed single expressions with whitespace controls', () => {
  assert.deepEqual(renderJinjaValue('  {{- value -}}  ', { value: { a: 1 } }), { a: 1 });
  assert.throws(() => renderJinjaValue('A {# unfinished', {}), /Unclosed manifest template/u);
  assert.throws(() => renderJinjaValue('{% raw %}unfinished', {}), /Unclosed manifest raw/u);
});

test('renders and parses values assembled with mutable lists and mappings', () => {
  const list = "{%- set result = [] -%}{%- for name, value in items.items() -%}" +
    "{%- set _ = result.append({'name': name, 'value': value}) -%}{%- endfor -%}{{ result }}";
  assert.deepEqual(renderJinjaValue(list, { items: { Name: { title: "O'Brien" }, Age: 3 } }), [
    { name: 'Name', value: { title: "O'Brien" } }, { name: 'Age', value: 3 },
  ]);
  const mapping = "{% set result = {} %}{% set _ = result.update({'a': 1}) %}" +
    "{% set _ = result.update([['b', 2]], c=3) %}{{ result }}";
  assert.deepEqual(renderJinjaValue(mapping, {}), { a: 1, b: 2, c: 3 });
  assert.equal(renderJinjaValue('{% raw %}dangerous() {% endraw %}', {}), 'dangerous() ');
  assert.throws(() => renderJinjaValue('{% set x = [] %}{% set _ = x.append() %}', {}), /append/u);
});

test('renders optional block colons and loop alternatives', () => {
  const template = '{% if enabled: %}enabled{% elif fallback: %}fallback{% else: %}off{% endif %}';
  assert.equal(renderJinjaValue(template, { enabled: true }), 'enabled');
  assert.equal(renderJinjaValue(template, { enabled: false, fallback: true }), 'fallback');
  assert.equal(renderJinjaValue(template, { enabled: false, fallback: false }), 'off');
  const loop = '{% for item in items if item.active: %}{{ item.name }};{% else: %}empty{% endfor %}';
  assert.equal(renderJinjaValue(loop, { items: [{ name: 'a', active: true }, { name: 'b' }] }), 'a;');
  assert.equal(renderJinjaValue(loop, { items: [{ name: 'b' }] }), 'empty');
  assert.equal(renderJinjaValue('{% for x in values %}{{ x }}{% else %}none{% endfor %}', { values: [] }), 'none');
  assert.equal(renderJinjaValue('{% for x in (record.get("projects") or []): %}' +
    '{% set _ = result.append({"id": x.id}) %}{% endfor %}{{ result }}',
  { record: { projects: [{ id: 3 }] }, result: [] })[0].id, 3);
  assert.throws(() => renderJinjaValue('{% for x in items: %}unfinished', {}), /Unclosed/u);
});
