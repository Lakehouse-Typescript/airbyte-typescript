import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

function sourceWith(rules, options = {}) {
  const requests = [];
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' },
      config_normalization_rules: { type: 'ConfigNormalizationRules', ...rules } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items', http_method: 'POST',
          request_body_json: { config: '{{ config }}' } },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      },
    }],
  }, { ...options, client: new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    requests.push(JSON.parse(init.body));
    return Response.json({ rows: [] });
  } }) });
  return { source, requests };
}

async function read(source, config) {
  const catalog = await source.discover(config);
  for await (const _ of await source.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
}

test('configuration migrations add, remap and remove nested fields without changing the input', async () => {
  const { source, requests } = sourceWith({
    config_migrations: [{ type: 'ConfigMigration', transformations: [
      { type: 'ConfigAddFields', condition: "{{ 'legacy' in config }}", fields: [
        { type: 'AddedFieldDefinition', path: ['credentials', 'token'], value: "{{ config['legacy'] }}", value_type: 'string' },
        { type: 'AddedFieldDefinition', path: ['limit'], value: '12', value_type: 'integer' },
        { type: 'AddedFieldDefinition', path: ['enabled'], value: 'true', value_type: 'boolean' },
      ] },
      { type: 'ConfigRemoveFields', condition: "{{ property == 'old' }}", field_pointers: [['legacy']] },
    ] }],
    transformations: [
      { type: 'ConfigRemapField', field_path: ['nested', '*', 'mode'], map: { old: 'new' } },
      { type: 'ConfigRemapField', field_path: ['values', '*'], map: { '1': 'one', '2': 'two' } },
      { type: 'ConfigRemoveFields', condition: "{{ property == 'remove' }}",
        field_pointers: [['nested', '*', 'secret'], ['values', '1']] },
    ],
    validations: [
      { type: 'DpathValidator', field_path: ['nested', '*', 'mode'],
        validation_strategy: { type: 'ValidateRegex', pattern: 'new|keep' } },
      { type: 'PredicateValidator', value: "{{ config['limit'] }}",
        validation_strategy: { type: 'ValidateAdheresToSchema', base_schema: { type: 'integer', minimum: 1 } } },
    ],
  });
  const config = { legacy: 'old', nested: [{ mode: 'old', secret: 'remove' }, { mode: 'keep', secret: 'retain' }],
    values: [1, 'remove', 2] };
  const original = structuredClone(config);
  await read(source, config);
  assert.deepEqual(config, original);
  assert.deepEqual(requests, [{ config: { credentials: { token: 'old' }, limit: 12, enabled: true,
    nested: [{ mode: 'new' }, { mode: 'keep', secret: 'retain' }], values: ['one', null, 'two'] } }]);
  await assert.rejects(source.discover({ ...config, nested: [{ mode: 'invalid' }] }), /configured pattern/u);
});

test('custom configuration transformations and validators receive rendered parameters', async () => {
  class Transform {
    constructor({ parameters }) { this.prefix = parameters.prefix; }
    transform(config) { config.normalized = this.prefix + config.name; }
  }
  class Validate {
    constructor({ parameters }) { this.prefix = parameters.prefix; }
    validate(value) { if (!value.startsWith(this.prefix)) throw new Error('wrong prefix'); }
  }
  const rules = {
    transformations: [{ type: 'CustomConfigTransformation', class_name: 'transform',
      parameters: { prefix: "{{ config['prefix'] }}" } }],
    validations: [{ type: 'DpathValidator', field_path: ['normalized'],
      validation_strategy: { type: 'CustomValidationStrategy', class_name: 'validate',
        parameters: { prefix: "{{ config['prefix'] }}" } } }],
  };
  const { source, requests } = sourceWith(rules, {
    customConfigTransformationClasses: new Map([['transform', Transform]]),
    customValidationStrategyClasses: new Map([['validate', Validate]]),
  });
  await read(source, { name: 'User01', prefix: 'user:' });
  assert.deepEqual(requests[0].config, { name: 'User01', prefix: 'user:', normalized: 'user:User01' });
  await assert.rejects(sourceWith(rules).source.discover({ name: 'User01', prefix: 'user:' }), /not loaded/u);
  class AsyncTransform { async transform() {} }
  await assert.rejects(sourceWith(rules, {
    customConfigTransformationClasses: new Map([['transform', AsyncTransform]]),
  }).source.discover({ name: 'User01', prefix: 'user:' }), /must be synchronous/u);
  class AsyncValidate { async validate() {} }
  await assert.rejects(sourceWith(rules, {
    customConfigTransformationClasses: new Map([['transform', Transform]]),
    customValidationStrategyClasses: new Map([['validate', AsyncValidate]]),
  }).source.discover({ name: 'User01', prefix: 'user:' }), /must be synchronous/u);
});
