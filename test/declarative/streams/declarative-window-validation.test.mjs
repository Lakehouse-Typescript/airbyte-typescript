import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

const cursor = { type: 'DatetimeBasedCursor', cursor_field: 'updated', datetime_format: '%Y-%m-%dT%H:%M:%SZ',
  start_datetime: '2024-01-01T00:00:00Z', end_datetime: '2024-01-02T00:00:00Z', cursor_granularity: 'PT1S' };
const split = { type: 'RequestWindowSplitting', min_split_window: 'PT1S' };
const handler = { type: 'DefaultErrorHandler', response_filters: [{ type: 'HttpResponseFilter',
  action: 'SPLIT_REQUEST_WINDOW', http_codes: [413] }] };

function source({ incremental = cursor, splitting = split, requester = {}, async = false } = {}) {
  const request = { type: 'HttpRequester', url: 'https://example.com/items', ...requester };
  const retriever = async ? { type: 'AsyncRetriever', creation_requester: request, polling_requester: request, download_requester: request,
    status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
    status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'] } }
    : { type: 'SimpleRetriever', requester: request };
  return new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, incremental_sync: incremental,
      retriever: { ...retriever, ...(splitting === null ? {} : { request_window_splitting: splitting }),
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  });
}

test('validates request window splitting against cursor and request settings', async () => {
  for (const [settings, message] of [
    [{ splitting: null, requester: { error_handler: handler } }, /no request_window_splitting/u],
    [{ splitting: { type: 'Other' } }, /RequestWindowSplitting/u],
    [{ incremental: { ...cursor, cursor_granularity: undefined } }, /requires a DatetimeBasedCursor with cursor_granularity/u],
    [{ incremental: { ...cursor, is_client_side_incremental: true } }, /is_client_side_incremental/u],
    [{ incremental: { ...cursor, cursor_granularity: 'PT0.1S' } }, /no finer than datetime_format/u],
    [{ splitting: { ...split, min_split_window: 'P1M' } }, /fixed|months|duration/u],
    [{ requester: { request_parameters: { fields: { type: 'QueryProperties', property_list: ['id'] } } } }, /query properties/u],
    [{ async: true }, /supported on SimpleRetriever/u],
  ]) await assert.rejects(source(settings).discover({}), message, JSON.stringify(settings));
});
