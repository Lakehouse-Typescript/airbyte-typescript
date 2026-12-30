import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const base = ['retriever', 'requester', 'request_body_json'];
const mapping = (field_path, value, extra = {}) => ({ type: 'ComponentMappingDefinition', field_path, value, ...extra });

function source(mappings, fetcher, resolver = {}) {
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [],
    dynamic_streams: [{ type: 'DynamicDeclarativeStream', stream_template: {
      type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        http_method: 'POST', request_body_json: {
          groups: [{ tag: 'old', nested: { category: 'old' } }, { tag: 'old', category: 'old' }],
          labels: { a: 'old', b: 'old' }, values: [], untouched: null,
        } }, record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    }, components_resolver: { type: 'ConfigComponentsResolver', stream_config: {
      type: 'StreamConfig', configs_pointer: ['entries'],
    }, components_mapping: mappings, ...resolver } }] },
  { client: new HttpClient({ maxRetries: 0, fetcher }) });
}

async function read(reader, config) {
  const catalog = await reader.discover(config);
  const result = [];
  for await (const message of await reader.read(config, { streams: catalog.streams.map(stream => ({
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  })) })) if (message.type === 'RECORD') result.push(message.record.data);
  return result;
}

test('maps dynamic component values through arrays, wildcards and newly created paths', async () => {
  const mappings = [
    mapping([...base, 'groups', '*', 'tag'], '{{ components_values.tag }}'),
    mapping([...base, '**', 'category'], '{{ components_values.category }}'),
    mapping([...base, 'labels', '*'], 'shared'),
    mapping([...base, 'values', '2', 'name'], '{{ components_values.tag }}', { create_or_update: true }),
    mapping([...base, 'new', '0', 'limit'], '12', { value_type: 'integer', create_or_update: true }),
    mapping([...base, 'new', '0', 'active'], 'false', { value_type: 'boolean', create_or_update: true }),
    mapping([...base, 'untouched', 'missing'], 'ignored'),
    mapping([...base, 'groups', 'not-an-index'], 'ignored'),
    mapping([...base, 'absent'], 'ignored', { condition: false, create_or_update: true }),
  ];
  const sent = [];
  const reader = source(mappings, async (_url, init) => {
    sent.push(JSON.parse(init.body));
    return Response.json({ rows: [{ id: 1 }] });
  });
  assert.deepEqual(await read(reader, { entries: [{ tag: 'fresh', category: 'new' }] }), [{ id: 1 }]);
  assert.deepEqual(sent, [{
    groups: [{ tag: 'fresh', nested: { category: 'new' } }, { tag: 'fresh', category: 'new' }],
    labels: { a: 'shared', b: 'shared' }, values: [null, null, { name: 'fresh' }],
    new: [{ limit: 12, active: false }],
  }]);
});

test('validates dynamic mapping values and resolver configuration', async () => {
  const never = async () => assert.fail('No request expected');
  for (const [entry, error] of [
    [mapping([], 'value'), /field_path must not be empty/u],
    [mapping([...base, 'value'], 'x', { create_or_update: 'yes' }), /create_or_update must be a boolean/u],
    [mapping([...base, 'value'], 'not a number', { value_type: 'number' }), /must resolve to a number/u],
    [mapping([...base, 'value'], '1.5', { value_type: 'integer' }), /must resolve to a integer/u],
    [mapping([...base, 'value'], 'maybe', { value_type: 'boolean' }), /must resolve to a boolean/u],
    [mapping([...base, 'value'], 'value', { value_type: 'unknown' }), /value_type unknown is not supported/u],
  ]) await assert.rejects(source([entry], never).discover({ entries: [{}] }), error);
  await assert.rejects(source([], never, { stream_config: [] }).discover({}), /stream_config must not be empty/u);
  await assert.rejects(source([], never, { stream_config: { type: 'StreamConfig', configs_pointer: ['entries'],
    default_values: 'invalid' } }).discover({}), /default_values must be an array/u);
});
