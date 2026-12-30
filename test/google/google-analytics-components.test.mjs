import assert from 'node:assert/strict';
import test from 'node:test';
import { BooleanFieldValidationStrategy, CombinedExtractor, CustomReportsValidationStrategy, DateFieldValidationStrategy,
  DimensionFilterConfigTransformation, KeyValueExtractor, PropertyIdsValidationStrategy } from '../../dist/connectors/google-analytics-data-api/components.js';

const context = (parameters = {}) => ({ parameters, configuration: {}, streamName: 'reports', baseDirectory: '.' });
const expression = (field_name, filter_name, values) => ({ field_name, filter: { filter_name, ...values } });

test('combines Google Analytics dimensions and metrics by their headers', () => {
  const extractor = new CombinedExtractor(context());
  const records = [...extractor.extractRecords({ dimensionHeaders: [{ name: 'country' }, { name: 'date' }],
    metricHeaders: [{ name: 'users' }], rows: [
      { dimensionValues: [{ value: 'DE' }, { value: '20250101' }], metricValues: [{ value: '7' }] },
      { dimensionValues: [null, { value: '20250102' }], metricValues: [] }, {},
    ] })];
  assert.deepEqual(records, [{ country: 'DE', date: '20250101', users: '7' }, { country: null, date: '20250102' }]);
  assert.deepEqual([...extractor.extractRecords({})], []);
  const pairs = new KeyValueExtractor(context({ keys_extractor: { field_path: ['headers', '*', 'name'] },
    values_extractor: { field_path: ['values', '*'] } }));
  assert.deepEqual([...pairs.extractRecords({ headers: [{ name: 'a' }, { name: 'b' }], values: [1, 2, 3, 4, 5] })],
    [{ a: 1, b: 2 }, { a: 3, b: 4 }]);
  assert.deepEqual([...pairs.extractRecords({})], []);
});

test('transforms Google Analytics dimension filters and validates numeric values', () => {
  const transform = new DimensionFilterConfigTransformation(context());
  const config = { custom_reports_array: [{ dimensionFilter: { filter_type: 'andGroup', expressions: [
    expression('country', 'stringFilter', { matchType: ['EXACT'], value: 'DE', caseSensitive: true }),
    expression('city', 'inListFilter', { values: ['City02', 'City03'], caseSensitive: false }),
    expression('users', 'numericFilter', { operation: ['GREATER_THAN'], value: { value_type: 'doubleValue', value: '2.5' } }),
    expression('sessions', 'betweenFilter', { fromValue: { value_type: 'int64Value', value: '1' },
      toValue: { value_type: 'int64Value', value: '10' } }),
  ] } }, { dimensionFilter: { filter_type: 'notExpression', expression: expression('country', 'stringFilter', { value: 'US' }) } }] };
  transform.transform(config);
  const filters = config.custom_reports_array[0].dimensionFilter.andGroup.expressions.map((e) => e.filter);
  assert.deepEqual(filters, [
    { fieldName: 'country', stringFilter: { matchType: 'EXACT', value: 'DE', caseSensitive: true } },
    { fieldName: 'city', inListFilter: { values: ['City02', 'City03'], caseSensitive: false } },
    { fieldName: 'users', numericFilter: { operation: 'GREATER_THAN', value: { doubleValue: 2.5 } } },
    { fieldName: 'sessions', betweenFilter: { fromValue: { int64Value: '1' }, toValue: { int64Value: '10' } } },
  ]);
  assert.equal(config.custom_reports_array[1].dimensionFilter.notExpression.filter.fieldName, 'country');
  for (const invalid of [expression('x', 'unknown', {}), expression('x', 'numericFilter', { value: {} }),
    expression('x', 'numericFilter', { value: { value_type: 'doubleValue', value: 'bad' } })]) {
    assert.throws(() => transform.transform({ custom_reports_array: [{ dimensionFilter: { filter_type: 'filter', ...invalid } }] }));
  }
});

test('validates Google Analytics report and field settings', () => {
  const reports = new CustomReportsValidationStrategy(context());
  reports.validate([{ name: 'Daily', dimensions: ['country'], metrics: ['users'], extra: { enabled: true } }]);
  for (const invalid of ['bad', [{ name: '{{ config.token }}' }], [{ source_config_1: 'reserved' }],
    [{ extra: { source_config_2: 'reserved' } }], [{ metrics: [Infinity] }]]) assert.throws(() => reports.validate(invalid));
  const ids = new PropertyIdsValidationStrategy(context());
  ids.validate(['123', '456']);
  assert.throws(() => ids.validate(['12a']));
  assert.throws(() => ids.validate(null));
  const bool = new BooleanFieldValidationStrategy(context({ field_name: 'enabled' }));
  bool.validate(false);
  assert.throws(() => bool.validate('false'), /enabled/u);
  const date = new DateFieldValidationStrategy(context({ field_name: 'start_date' }));
  date.validate('2025-01-01');
  assert.throws(() => date.validate('01/01/2025'), /start_date/u);
});
