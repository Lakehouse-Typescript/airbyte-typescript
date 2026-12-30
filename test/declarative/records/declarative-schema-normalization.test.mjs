import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(schema, rows, normalization, customSchemaNormalizationClasses = new Map()) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: schema,
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', schema_normalization: normalization,
          extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { customSchemaNormalizationClasses, client: new HttpClient({ maxRetries: 0,
    fetcher: async () => Response.json({ rows }),
  }) });
}

async function read(reader, configuredSchema) {
  const catalog = await reader.discover({});
  const stream = catalog.streams[0];
  if (configuredSchema) stream.json_schema = configuredSchema;
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream,
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('normalizes scalar, nested and nullable fields using the configured schema', async () => {
  const schema = { type: 'object', properties: {
    string: { type: 'string' }, nullString: { type: 'string' }, booleanString: { type: 'string' },
    number: { type: ['null', 'number'] }, boolNumber: { type: 'number' }, badNumber: { type: 'number' },
    integer: { type: 'integer' }, bigInteger: { type: 'integer' }, boolInteger: { type: 'integer' },
    yes: { type: 'boolean' }, no: { type: 'boolean' }, unknown: { type: 'boolean' },
    empty: { type: 'boolean' }, object: { type: 'boolean' }, truthy: { type: 'boolean' },
    tags: { type: 'array', items: { type: 'string' } }, nested: { type: 'object', properties: {
      counts: { type: 'array', items: { type: ['integer', 'null'] } },
    } }, mixed: { type: ['string', 'number'] }, nullable: { type: ['boolean', 'null'] },
  } };
  const row = { string: { a: 1 }, nullString: null, booleanString: false, number: ' 3.5 ', boolNumber: true,
    badNumber: 'no', integer: 4.8, bigInteger: '9007199254740993', boolInteger: false,
    yes: 'YES', no: 'off', unknown: 'perhaps', empty: [], object: {}, truthy: 1, tags: 'hello',
    nested: { counts: ['1', null, 'bad'] }, mixed: '3', nullable: null };
  const reader = source({ type: 'object' }, [row], 'Default');
  assert.deepEqual(await read(reader, schema), [{ string: '{"a":1}', nullString: 'None', booleanString: 'False',
    number: 3.5, boolNumber: 1, badNumber: 'no', integer: 4, bigInteger: '9007199254740993', boolInteger: 0,
    yes: true, no: false, unknown: 'perhaps', empty: false, object: false, truthy: true, tags: ['hello'],
    nested: { counts: [1, null, 'bad'] }, mixed: '3', nullable: null }]);
  assert.equal(row.nested.counts[0], '1');
});

test('preserves unsupported values and only wraps arrays of scalar types', async () => {
  const schema = { type: 'object', properties: {
    objects: { type: 'array', items: { type: 'object' } }, strings: { type: 'array', items: { type: 'string' } },
    nullable: { type: 'number' }, badInt: { type: 'integer' }, badBool: { type: 'boolean' },
    scalarBool: { type: 'boolean' }, invalid: { type: ['number', 1] }, noType: {},
  } };
  assert.deepEqual(await read(source(schema, [{ objects: 'x', strings: null, nullable: null, badInt: '1.5',
    badBool: 'N', scalarBool: { a: 1 }, invalid: '9', noType: 'raw' }], 'Default')),
  [{ objects: 'x', strings: ['None'], nullable: null, badInt: '1.5', badBool: false, scalarBool: true, invalid: '9', noType: 'raw' }]);
});

test('supports custom normalization and validates custom implementations', async () => {
  const schema = { type: 'object', properties: { id: { type: 'integer' } } };
  class Mutating {
    constructor({ parameters }) { assert.equal(parameters.prefix, 'item'); }
    transform(record, schemaCopy) { record.id = 2; schemaCopy.properties.id.type = 'string'; }
  }
  class Returning { transform(record) { return { ...record, extra: true }; } }
  class Invalid { transform() { return []; } }
  const normalizer = { type: 'CustomSchemaNormalization', class_name: 'Mutating', parameters: { prefix: 'item' } };
  const classes = new Map([['Mutating', Mutating], ['Returning', Returning], ['Invalid', Invalid], ['Missing', class {}]]);
  assert.deepEqual(await read(source(schema, [{ id: 1 }], normalizer, classes)), [{ id: 2 }]);
  assert.equal(schema.properties.id.type, 'integer');
  assert.deepEqual(await read(source(schema, [{ id: 1 }], { ...normalizer, class_name: 'Returning' }, classes)), [{ id: 1, extra: true }]);
  await assert.rejects(read(source(schema, [{ id: 1 }], { ...normalizer, class_name: 'Invalid' }, classes)), /must be an object/u);
  await assert.rejects(read(source(schema, [], { ...normalizer, class_name: 'Missing' }, classes)), /must implement transform/u);
  await assert.rejects(read(source(schema, [], { ...normalizer, class_name: 'Unknown' }, classes)), /not loaded/u);
});
