import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const stream = (name) => ({ type: 'DeclarativeStream', name, json_schema: { type: 'object' }, retriever: {
  type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/' + name },
  record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
} });

function fixture(check, streams = [stream('base')], names = ['one', 'two', 'three'], failure) {
  const calls = [];
  const dynamic = { type: 'DynamicDeclarativeStream', name: 'generated', stream_template: stream('template'),
    components_resolver: { type: 'ParametrizedComponentsResolver', stream_parameters: {
      type: 'StreamParametersDefinition', list_of_parameters_for_stream: names.map((name) => ({ name })),
    }, components_mapping: [
      { type: 'ComponentMappingDefinition', field_path: ['name'], value: '{{ components_values.name }}' },
      { type: 'ComponentMappingDefinition', field_path: ['retriever', 'requester', 'url'],
        value: 'https://example.com/{{ components_values.name }}' },
    ] } };
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object',
    properties: { token: { type: 'string' } } } }, check, streams, dynamic_streams: [dynamic] }, {
    client: new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
      const path = new URL(url).pathname;
      calls.push([path, new Headers(init.headers).get('x-token')]);
      return Response.json({ rows: [] }, { status: path === failure ? 400 : 200 });
    } }),
  });
  return { source, calls };
}

test('checks a bounded number of dynamic streams and can skip availability', async () => {
  for (const [count, availability, expected] of [[1, false, []], [2, true, [['/base', null], ['/one', null], ['/two', null]]]]) {
    const f = fixture({ type: 'CheckDynamicStream', stream_count: count, use_check_availability: availability }, []);
    assert.equal((await f.source.check({})).status, 'SUCCEEDED');
    assert.deepEqual(f.calls, expected.slice(1));
  }
  const empty = fixture({ type: 'CheckDynamicStream', stream_count: 1 }, [], []);
  assert.deepEqual(await empty.source.check({}), { status: 'FAILED', message: 'The source does not define any streams' });
  for (const check of [{ stream_count: 0 }, { stream_count: 1, use_check_availability: 'no' }]) {
    await assert.rejects(fixture({ type: 'CheckDynamicStream', ...check }).source.check({}), /CheckDynamicStream/u);
  }
  const failing = fixture({ type: 'CheckDynamicStream', stream_count: 3 }, [], ['one', 'two'], '/two');
  assert.equal((await failing.source.check({})).status, 'FAILED');
  assert.deepEqual(failing.calls.map(([path]) => path), ['/one', '/two']);
});

test('checks named dynamic streams and reports missing definitions', async () => {
  const named = { type: 'DynamicStreamCheckConfig', dynamic_stream_name: 'generated', stream_count: 2 };
  const f = fixture({ type: 'CheckStream', stream_names: ['base'], dynamic_streams_check_configs: [named] });
  assert.equal((await f.source.check({})).status, 'SUCCEEDED');
  assert.deepEqual(f.calls.map(([path]) => path), ['/base', '/one', '/two']);
  const missing = fixture({ type: 'CheckStream', stream_names: ['base'],
    dynamic_streams_check_configs: [{ ...named, dynamic_stream_name: 'missing' }] });
  assert.match((await missing.source.check({})).message, /dynamic stream missing is not defined/u);
  const missingStream = fixture({ type: 'CheckStream', stream_names: ['absent'] });
  assert.match((await missingStream.source.check({})).message, /stream absent is not available/u);
  assert.deepEqual(missingStream.calls, []);
});

test('applies check overrides only to declared configuration fields', async () => {
  const base = stream('base');
  base.retriever.requester.request_headers = { 'X-Token': '{{ config.token }}' };
  const f = fixture({ type: 'CheckStream', stream_names: ['base'], config_overrides: { token: 'check-token' } }, [base], []);
  const config = { token: 'original' };
  assert.equal((await f.source.check(config)).status, 'SUCCEEDED');
  assert.deepEqual(f.calls, [['/base', 'check-token']]);
  assert.deepEqual(config, { token: 'original' });
  for (const [overrides, expected] of [[{ __airbyte_internal: true }, /reserved key/u], [{ absent: true }, /not declared/u]]) {
    await assert.rejects(fixture({ type: 'CheckStream', config_overrides: overrides }).source.check({}), expected);
  }
});
