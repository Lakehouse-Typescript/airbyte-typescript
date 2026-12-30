import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';

function source(rules, options = {}) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' },
      config_normalization_rules: { type: 'ConfigNormalizationRules', ...rules } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, retriever: {
      type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
    } }],
  }, options);
}
const added = (extra = {}) => ({ type: 'ConfigAddFields', fields: [
  { type: 'AddedFieldDefinition', path: ['limit'], value: '12', value_type: 'integer', ...extra },
] });
const predicate = strategy => ({ type: 'PredicateValidator', value: '{{ config.value }}', validation_strategy: strategy });

test('rejects malformed configuration transformations with actionable errors', async () => {
  const cases = [
    [{ config_migrations: 'bad' }, /config_migrations must be an array/u],
    [{ config_migrations: [{ type: 'Other' }] }, /type must be ConfigMigration/u],
    [{ config_migrations: [{ type: 'ConfigMigration' }] }, /transformations must be an array/u],
    [{ transformations: {} }, /transformations must be an array/u],
    [{ transformations: [{ type: 'ConfigAddFields', condition: 1, fields: [] }] }, /condition must be/u],
    [{ transformations: [{ type: 'ConfigAddFields' }] }, /fields must be an array/u],
    [{ transformations: [added({ path: [] })] }, /paths must contain non-empty/u],
    [{ transformations: [added({ value: 12 })] }, /value must be a string/u],
    [{ transformations: [added({ value_type: 'object' })] }, /value_type is not supported/u],
    [{ transformations: [added({ value: '1.5' })] }, /safe integer/u],
    [{ transformations: [added({ value: 'invalid', value_type: 'boolean' })] }, /true or false/u],
    [{ transformations: [added({ value: 'invalid', value_type: 'number' })] }, /finite number/u],
    [{ transformations: [{ type: 'ConfigRemoveFields', field_pointers: [[]] }] }, /pointers must not be empty/u],
    [{ transformations: [{ type: 'ConfigRemapField', field_path: [], map: {} }] }, /field_path must not be empty/u],
    [{ transformations: [{ type: 'CustomConfigTransformation', class_name: 'missing' }] }, /not loaded/u],
    [{ transformations: [{ type: 'Unknown' }] }, /type Unknown is not supported/u],
  ];
  for (const [rules, error] of cases) await assert.rejects(source(rules).discover({}), error, JSON.stringify(rules));
  const custom = { transformations: [{ type: 'CustomConfigTransformation', class_name: 'missing' }] };
  await assert.rejects(source(custom, { customConfigTransformationClasses: new Map([['missing', class {}]]) })
    .discover({}), /must implement transform/u);
});

test('validates regex, schema and custom strategies including their failures', async () => {
  const validate = (strategy, value, options) => source({ validations: [predicate(strategy)] }, options).discover({ value });
  await validate({ type: 'ValidateRegex', pattern: '[A-Z]{2}' }, 'AB');
  await validate({ type: 'ValidateAdheresToSchema', base_schema: 'type: integer\nminimum: 2' }, 3);
  await assert.rejects(validate({ type: 'ValidateRegex', pattern: '[' }, 'a'), /valid regular expression/u);
  await assert.rejects(validate({ type: 'ValidateRegex', pattern: '[A-Z]+', error_message: 'Use capitals' }, 'a'), /Use capitals/u);
  await assert.rejects(validate({ type: 'ValidateRegex', pattern: '.*' }, 3), /must be a string/u);
  await assert.rejects(validate({ type: 'ValidateAdheresToSchema', base_schema: '[invalid' }, 3), /base_schema is invalid/u);
  await assert.rejects(validate({ type: 'ValidateAdheresToSchema', base_schema: { type: 'unknown' } }, 3), /base_schema is invalid/u);
  await assert.rejects(validate({ type: 'ValidateAdheresToSchema', base_schema: { type: 'integer', minimum: 5 } }, 3), /does not adhere/u);
  await assert.rejects(validate({ type: 'Other' }, 'a'), /strategy type Other is not supported/u);

  class Failure { validate() { throw new Error('invalid'); } }
  const strategy = { type: 'CustomValidationStrategy', class_name: 'custom' };
  await assert.rejects(validate(strategy, 'a'), /not loaded/u);
  await assert.rejects(validate(strategy, 'a', { customValidationStrategyClasses: new Map([['custom', class {}]]) }),
    /must implement validate/u);
  await assert.rejects(validate(strategy, 'a', { customValidationStrategyClasses: new Map([['custom', Failure]]) }),
    /validation failed/u);
  await assert.rejects(source({ validations: [{ type: 'Unknown' }] }).discover({}), /validator type Unknown/u);
});

test('validates only existing values in nested configuration paths', async () => {
  const reader = source({ validations: [{ type: 'DpathValidator', field_path: ['accounts', '*', 'name'],
    validation_strategy: { type: 'ValidateRegex', pattern: '[a-z]+' } }] });
  await reader.discover({ accounts: [{ name: 'one' }, {}, { name: 'two' }] });
  await assert.rejects(reader.discover({ accounts: [{ name: 'one' }, { name: 'BAD' }] }), /accounts.*configured pattern/u);
});
