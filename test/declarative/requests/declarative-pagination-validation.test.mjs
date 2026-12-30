import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

const option = (field_name) => ({ type: 'RequestOption', inject_into: 'request_parameter', field_name });

function manifest() {
  return {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever: {
      type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/items', error_handler: {
        type: 'DefaultErrorHandler', response_filters: [{ type: 'HttpResponseFilter', action: 'REDUCE_PAGE_SIZE', http_codes: [413] }],
      } },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 8 },
        page_size_option: option('limit'), page_token_option: option('offset') },
      page_size_reduction: { type: 'PageSizeReduction', reduction_factor: 2, minimum_page_size: 1, backoff_seconds: 0 },
    } }],
  };
}

test('validates page size reduction against its paginator and response filter', async () => {
  const cases = [
    [(r) => { delete r.page_size_reduction; }, /no page_size_reduction block/u],
    [(r) => { delete r.requester.error_handler; }, /requires a REDUCE_PAGE_SIZE/u],
    [(r) => { delete r.paginator; }, /requires a DefaultPaginator/u],
    [(r) => { delete r.paginator.page_size_option; }, /requires page_size_option/u],
    [(r) => { r.paginator.pagination_strategy = { type: 'CursorPagination', cursor_value: '{{ response.next }}' }; }, /requires page_size on/u],
    [(r) => { r.paginator.page_token_option = { type: 'RequestPath' }; }, /cannot use a RequestPath/u],
    [(r) => { r.paginator.page_token_option = option('limit'); }, /must target different request fields/u],
    [(r) => { r.paginator.pagination_strategy.type = 'PageIncrement'; }, /cannot use PageIncrement/u],
    [(r) => { r.page_size_reduction.type = 'Other'; }, /PageSizeReduction/u],
    [(r) => { r.page_size_reduction.reduction_factor = 1; }, /reduction_factor must be greater than 1/u],
    [(r) => { r.page_size_reduction.minimum_page_size = 8; }, /minimum_page_size must be smaller/u],
    [(r) => { r.page_size_reduction.max_attempts = 0; }, /max_attempts/u],
    [(r) => { r.page_size_reduction.backoff_seconds = -1; }, /backoff_seconds/u],
    [(r) => { r.page_size_reduction.retries_at_minimum_page_size = -1; }, /retries_at_minimum_page_size/u],
    [(r) => { r.page_size_reduction.reset_policy = 'ALWAYS'; }, /reset_policy must be/u],
    [(r) => { r.requester.query_properties = { type: 'QueryProperties', property_list: ['id'] }; }, /cannot be combined with query properties/u],
    [(r) => { r.paginator.pagination_strategy = { type: 'CursorPagination', page_size: 8, cursor_value: '{{ response.next }}',
      stop_condition: '{{ last_page_size < config.page_size }}' }; }, /stop_condition that compares/u],
  ];
  await new DeclarativeManifestSource(manifest()).discover({});
  for (const [change, message] of cases) {
    const definition = manifest();
    change(definition.streams[0].retriever);
    await assert.rejects(async () => new DeclarativeManifestSource(definition).discover({}), message);
  }
});

test('validates rendered HTTP transport limits', async () => {
  for (const [field, value, message] of [
    ['connect_timeout_in_seconds', 0, /connect_timeout_in_seconds/u],
    ['read_timeout_in_seconds', 'invalid', /read_timeout_in_seconds/u],
    ['read_timeout_in_seconds', 3_000_000, /no more than/u],
    ['use_tcp_keepalive', 'yes', /use_tcp_keepalive/u],
    ['max_response_size_bytes', 0, /max_response_size_bytes/u],
    ['max_response_size_bytes', 1.5, /max_response_size_bytes/u],
  ]) {
    const definition = manifest();
    definition.streams[0].retriever.requester[field] = value;
    await assert.rejects(async () => new DeclarativeManifestSource(definition).discover({}), message);
  }
  const definition = manifest();
  Object.assign(definition.streams[0].retriever.requester, {
    connect_timeout_in_seconds: '{{ config.timeout }}', read_timeout_in_seconds: 0.25,
    use_tcp_keepalive: true, max_response_size_bytes: null,
  });
  await new DeclarativeManifestSource(definition).discover({ timeout: '2' });
});
