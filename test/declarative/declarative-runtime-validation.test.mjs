import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';

const spec = { type: 'Spec', connection_specification: { type: 'object' } };
const selector = { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } };
const requester = () => ({ type: 'HttpRequester', url: 'https://example.com/items' });
const stream = () => ({ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
  retriever: { type: 'SimpleRetriever', requester: requester(), record_selector: selector } });
const dynamic = () => ({ type: 'DynamicDeclarativeStream', name: 'dynamic', stream_template: stream(),
  components_resolver: { type: 'ConfigComponentsResolver', stream_config: {
    type: 'StreamConfig', configs_pointer: ['entries'],
  }, components_mapping: [] } });
class Valid { *readRecords() { yield { name: 'items' }; } }
class Invalid {}
function source(streams, dynamic_streams = []) {
  return new DeclarativeManifestSource({ spec, check: { type: 'CheckStream' }, streams, dynamic_streams },
    { customRetrieverClasses: new Map([['Valid', Valid], ['Invalid', Invalid]]) });
}

test('validates dynamic stream resolvers and custom retriever contracts', async () => {
  const custom = (class_name) => ({ type: 'CustomRetriever', class_name });
  const http = (retriever, components_mapping = []) => ({
    type: 'HttpComponentsResolver', retriever, components_mapping,
  });
  const cases = [
    [(d) => { d.use_parent_parameters = 'yes'; }, /use_parent_parameters/],
    [(d) => { d.components_resolver.type = 'Other'; }, /components_resolver type Other/],
    [(d) => { d.components_resolver.components_mapping = 'bad'; }, /components_mapping must be an array/],
    [(d) => { d.components_resolver = { type: 'ParametrizedComponentsResolver',
      stream_parameters: { type: 'StreamParametersDefinition' }, components_mapping: [] }; }, /list_of_parameters_for_stream/],
    [(d) => { d.components_resolver.stream_config = []; }, /stream_config must not be empty/],
    [(d) => { d.components_resolver.stream_config.default_values = 'bad'; }, /default_values must be an array/],
    [(d) => { d.components_resolver = http(custom('Missing')); }, /Missing is not loaded/],
    [(d) => { d.components_resolver = http(custom('Invalid')); }, /Invalid must implement readRecords/],
    [(d) => { d.components_resolver = http({ type: 'Other' }); }, /resolver retriever type Other/],
    [(d) => { d.components_resolver = http(custom('Valid'), [{ type: 'ComponentMappingDefinition',
      field_path: ['name'], value: 'items', condition: true }]); }, /condition requires ConfigComponentsResolver/],
  ];
  for (const [change, message] of cases) {
    const definition = dynamic();
    change(definition);
    await assert.rejects(source([], [definition]).discover({ entries: [{}] }), message);
  }
});

test('validates dynamic schema loader retrievers before requesting data', async () => {
  for (const [retriever, message] of [
    [{ type: 'CustomRetriever', class_name: 'Missing' }, /Missing is not loaded/],
    [{ type: 'CustomRetriever', class_name: 'Invalid' }, /Invalid must implement readRecords/],
    [{ type: 'Other' }, /DynamicSchemaLoader retriever type Other/],
  ]) {
    const definition = stream();
    definition.schema_loader = { type: 'DynamicSchemaLoader', retriever };
    await assert.rejects(source([definition]).discover({}), message);
  }
});

test('validates each asynchronous requester before executing the job', async () => {
  const jwt = (inject_into) => ({ type: 'JwtAuthenticator', algorithm: 'HS256', secret_key: 'fixture',
    request_option: { type: 'RequestOption', inject_into, field_name: 'token' } });
  const cases = [
    [(r) => { delete r.creation_requester; }, /requires creation_requester and polling_requester/],
    [(r) => { delete r.polling_requester; }, /requires creation_requester and polling_requester/],
    [(r) => { r.creation_requester.use_cache = 'true'; }, /use_cache must be a boolean/],
    [(r) => { Object.assign(r.creation_requester, { request_body_json: {}, request_body_data: {} }); }, /cannot define both/],
    [(r) => { delete r.creation_requester.url; }, /must define url or url_base/],
    [(r) => { Object.assign(r.creation_requester, { request_body_json: {}, authenticator: jwt('body_data') }); },
      /body_data authentication.*request_body_json/],
    [(r) => { Object.assign(r.polling_requester, { request_body_data: {}, authenticator: jwt('body_json') }); },
      /body_json authentication.*request_body_data/],
  ];
  for (const [change, message] of cases) {
    const definition = stream();
    definition.retriever = { type: 'AsyncRetriever', creation_requester: requester(), polling_requester: requester(),
      download_requester: requester(), status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
      status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'] },
      record_selector: selector };
    change(definition.retriever);
    await assert.rejects(source([definition]).discover({}), message);
  }
});
