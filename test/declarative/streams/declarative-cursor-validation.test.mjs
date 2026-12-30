import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';

const datetime = { type: 'DatetimeBasedCursor', cursor_field: ['updated_at'],
  start_datetime: '2024-01-01T00:00:00Z', datetime_format: '%Y-%m-%dT%H:%M:%SZ' };
const token = { type: 'SyncTokenCursor', token_path: ['meta', 'token'] };
const count = { type: 'IncrementingCountCursor', cursor_field: 'id' };
const option = (inject_into, extra = {}) => ({ type: 'RequestOption', inject_into, ...extra });

function discover(cursor) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', incremental_sync: cursor,
      json_schema: { type: 'object', properties: { id: { type: 'integer' }, updated_at: { type: 'string' } } },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } } }],
  }).discover({});
}

test('validates cursor definitions and reports the invalid setting', async () => {
  const cases = [
    [{ type: 'Unknown' }, /Unsupported incremental cursor type/u],
    [{ ...datetime, cursor_field: [] }, /cursor_field must not be empty/u],
    [{ ...datetime, allow_catalog_defined_cursor_field: 'yes' }, /allow_catalog_defined_cursor_field/u],
    [{ ...datetime, start_datetime: '' }, /requires start_datetime/u],
    [{ ...datetime, datetime_format: ' ' }, /datetime_format must not be empty/u],
    [{ ...datetime, cursor_datetime_formats: [1] }, /cursor_datetime_formats/u],
    [{ ...datetime, step: 'P1D' }, /step requires cursor_granularity/u],
    [{ ...datetime, step: 'P0D', cursor_granularity: 'PT1S' }, /step must be greater than zero/u],
    [{ ...datetime, cursor_granularity: 'PT0S' }, /cursor_granularity must be greater than zero/u],
    [{ ...datetime, lookback_window: 'bad' }, /lookback_window/u],
    [{ ...datetime, is_client_side_incremental: 1 }, /is_client_side_incremental must be a boolean/u],
    [{ ...datetime, is_data_feed: 'true' }, /is_data_feed must be a boolean/u],
    [{ ...datetime, is_compare_strictly: null }, /is_compare_strictly must be a boolean/u],
    [{ ...datetime, global_substream_cursor: 0 }, /global_substream_cursor must be a boolean/u],
    [{ ...datetime, clamping: { target: 'YEAR' } }, /clamping.target/u],
    [{ ...datetime, clamping: { target: 'WEEK', target_details: { weekday: 'FUNDAY' } } }, /weekday/u],
    [{ ...datetime, partition_field_start: 'same', partition_field_end: 'same' }, /must be different/u],
    [{ ...count, start_value: 1.5 }, /start_value must resolve to a string or integer/u],
    [{ ...count, start_value: 'not-an-integer' }, /start_value must resolve to an integer string/u],
    [{ ...token, token_path: [] }, /token_path must not be empty/u],
    [{ ...token, cursor_field: [] }, /cursor_field must not be empty/u],
    [{ ...token, initial_token: {} }, /initial_token/u],
    [{ ...token, completion_condition: [] }, /completion_condition must be a string or boolean/u],
    [{ ...token, token_option: option('query', { field_name: 'since' }) }, /inject_into/u],
    [{ ...token, token_option: option('header', { field_path: ['since'] }) }, /requires field_name/u],
    [{ ...token, token_option: option('body_json', { field_path: [] }) }, /field_path must not be empty/u],
    [{ ...count, start_value_option: { type: 'RequestPath' } }, /must use RequestOption/u],
  ];
  for (const [cursor, error] of cases) await assert.rejects(discover(cursor), error, JSON.stringify(cursor));
});

test('accepts cursor options for each supported request location', async () => {
  for (const cursor of [
    { ...datetime, cursor_datetime_formats: ['%Y-%m-%dT%H:%M:%SZ'], clamping: { target: 'DAY' },
      start_time_option: option('request_parameter', { field_name: 'start' }),
      end_time_option: option('header', { field_name: 'end' }) },
    { ...count, start_value: '-5', start_value_option: option('body_data', { field_name: 'since' }) },
    { ...token, initial_token: 12, cursor_field: 'id', completion_condition: true,
      token_option: option('body_json', { field_path: ['pagination', 'token'] }) },
  ]) assert.equal((await discover(cursor)).streams[0].name, 'items');
});
