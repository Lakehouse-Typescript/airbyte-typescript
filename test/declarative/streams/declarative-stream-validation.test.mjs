import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

const option = (inject_into, field_name = 'token') => ({ type: 'RequestOption', inject_into, field_name });
const jwt = (target) => ({ type: 'JwtAuthenticator', algorithm: 'HS256', secret_key: 'secret', request_option: option(target) });
const pagination = (target, second) => ({ type: 'DefaultPaginator',
  pagination_strategy: { type: 'CursorPagination', cursor_value: '{{ response.next }}', page_size: 10 },
  page_token_option: option(target), ...(second ? { page_size_option: option(second, 'limit') } : {}) });
const token = { type: 'SyncTokenCursor', token_path: ['token'] };
const count = (target) => ({ type: 'IncrementingCountCursor', cursor_field: 'id', start_value_option: option(target) });
const properties = { type: 'QueryProperties', property_list: ['id'] };

function manifest() {
  return { spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      } }] };
}

test('validates combinations of declarative request components', async () => {
  const cases = [
    [(s, r) => { r.type = 'Unknown'; }, /retriever type Unknown/u],
    [(s, r) => { r.type = 'CustomRetriever'; r.class_name = 'Missing'; }, /cannot define requester/u],
    [(s, r) => { r.type = 'CustomRetriever'; r.class_name = 'Missing'; delete r.requester; }, /not loaded/u],
    [(s, r) => { r.requester.use_cache = 'true'; }, /use_cache must be a boolean/u],
    [(s, r) => { r.requester.request_parameters = { first: properties, second: properties }; }, /one QueryProperties/u],
    [(s, r) => { r.requester.request_parameters = { first: properties }; r.requester.fetch_properties_from_endpoint = {}; },
      /only be specified once/u],
    [(s, r) => { r.record_selector.transform_before_filtering = 'yes'; }, /transform_before_filtering/u],
    [(s, r) => { r.paginator = pagination('body_data', 'body_json'); }, /both form and JSON/u],
    [(s, r) => { r.paginator = pagination('body_data'); r.requester.request_body_json = {}; }, /pagination form-body/u],
    [(s, r) => { r.paginator = pagination('body_json'); r.requester.request_body_data = {}; }, /pagination JSON-body/u],
    [(s, r) => { r.requester.authenticator = jwt('body_data'); r.requester.request_body_json = {}; }, /body_data authentication.*request_body_json/u],
    [(s, r) => { r.requester.authenticator = jwt('body_json'); r.requester.request_body_data = {}; }, /body_json authentication.*request_body_data/u],
    [(s, r) => { r.requester.authenticator = jwt('body_data'); s.incremental_sync = count('body_json'); }, /body_data authentication.*body_json cursor/u],
    [(s, r) => { r.requester.authenticator = jwt('body_json'); s.incremental_sync = count('body_data'); }, /body_json authentication.*body_data cursor/u],
    [(s, r) => { s.incremental_sync = token; r.requester.request_parameters = { fields: {
      ...properties, property_chunking: { type: 'PropertyChunking', property_limit_type: 'property_count', property_limit: 1,
        record_merge_strategy: { type: 'GroupByKeyMergeStrategy', key: 'id' } },
    } }; }, /SyncTokenCursor cannot be combined with property_chunking/u],
  ];
  for (const [change, error] of cases) {
    const definition = manifest();
    const stream = definition.streams[0];
    change(stream, stream.retriever);
    await assert.rejects(async () => new DeclarativeManifestSource(definition).discover({}), error, change.toString());
  }
});
