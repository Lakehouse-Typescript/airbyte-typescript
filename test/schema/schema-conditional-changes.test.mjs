import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { BigQuery } from '@google-cloud/bigquery';
import { BigQueryDestination } from '../../dist/connectors/bigquery.js';
import { SqliteDestination } from '../../dist/connectors/sqlite.js';
import { mergeSourceCatalogChanges } from '../../dist/control-plane/stream-config.js';
import { destinationRequiredFields, destinationSchemaProperties } from '../../dist/core/sql-schema.js';
import { schemaFields, schemaFieldTypeSignature, schemaRequiresPath } from '../../dist/protocol/schema-fields.js';
import { schemaAllowsPath, schemaDeclaresPath, schemaPropertyNames } from '../../dist/protocol/schema-path.js';

function conditionalSchema(changed) {
  return {
    type: 'object',
    properties: { kind: { type: 'string' }, enabled: { type: 'boolean' } },
    if: { properties: { kind: { const: 'a' }, predicateOnly: { type: 'string' } }, required: ['kind'] },
    then: { $ref: '#/$defs/branch' },
    else: { properties: { id: { type: 'integer' } } },
    dependentSchemas: { enabled: { properties: { detail: { type: 'object', properties: {
      nested: { type: changed ? 'boolean' : 'string' },
    } } }, required: ['detail'] } },
    dependencies: { legacy: { properties: { legacyValue: { type: 'string' } } }, requiredOnly: ['other'] },
    $defs: { branch: { properties: changed
      ? { id: { type: 'string' }, added: { type: 'boolean' } }
      : { id: { type: 'integer' }, removed: { type: 'string' } }, required: ['id'] } },
  };
}

test('discovers conditional and dependency fields without treating predicates as declarations', () => {
  const previous = conditionalSchema(false);
  const discovered = conditionalSchema(true);
  const fields = schemaFields(previous);
  for (const path of [['id'], ['removed'], ['detail', 'nested'], ['legacyValue']]) {
    assert.ok(fields.has(JSON.stringify(path)), path.join('.'));
    assert.equal(schemaDeclaresPath(previous, path), true, path.join('.'));
  }
  assert.equal(schemaDeclaresPath(previous, ['predicateOnly']), false);
  assert.equal(schemaPropertyNames(previous).includes('legacyValue'), true);
  assert.equal(schemaRequiresPath(previous, ['detail']), false);
  assert.notEqual(schemaFieldTypeSignature(previous, ['id']), schemaFieldTypeSignature(discovered, ['id']));

  const stream = (schema) => ({ name: 'items', json_schema: schema, supported_sync_modes: ['incremental'] });
  const changes = mergeSourceCatalogChanges({ streams: [{ name: 'items', syncMode: 'incremental', cursorField: ['id'] }] },
    { streams: [stream(previous)] }, { streams: [stream(discovered)] });
  assert.ok(changes.addedFields.includes('items.added'));
  assert.ok(changes.removedFields.includes('items.removed'));
  assert.ok(changes.modifiedFields.includes('items.id'));
  assert.ok(changes.modifiedFields.includes('items.detail.nested'));
  assert.match(changes.breakingChanges[0], /cursor field id changed type or format/i);
});

test('ignores inactive or unpaired conditional branches', () => {
  const schema = { type: 'object', properties: { base: { type: 'string' } },
    allOf: [{ then: { properties: { orphan: { type: 'string' } } } },
      { if: false, then: { properties: { inactive: { type: 'integer' } } },
        else: { properties: { active: { type: 'boolean' } } } }] };
  assert.deepEqual(schemaPropertyNames(schema), ['base', 'active']);
  assert.equal(schemaDeclaresPath(schema, ['orphan']), false);
  assert.equal(schemaDeclaresPath(schema, ['inactive']), false);
  assert.equal(schemaDeclaresPath(schema, ['active']), true);
});

test('checks whether conditional and dependency schemas permit a declared path', () => {
  const blocked = { type: 'object', properties: { id: { type: 'integer' }, flag: { type: 'boolean' } },
    if: true, then: { properties: { id: false } }, dependentSchemas: { flag: { properties: { flag: false } } } };
  for (const name of ['id', 'flag']) {
    assert.equal(schemaAllowsPath(blocked, [name]), false, name);
    assert.equal(schemaDeclaresPath(blocked, [name]), false, name);
    assert.equal(schemaFields(blocked).has(JSON.stringify([name])), false, name);
  }
  const either = { type: 'object', properties: { id: { type: 'integer' } }, if: { required: ['flag'] },
    then: { properties: { id: false } }, else: { properties: { id: { type: 'integer' } } } };
  assert.equal(schemaAllowsPath(either, ['id']), true);
  assert.equal(schemaDeclaresPath(either, ['id']), true);
  const excluded = { type: 'object', allOf: [{ properties: { id: { type: 'integer' } } }, { additionalProperties: false }] };
  assert.equal(schemaDeclaresPath(excluded, ['id']), false);
});

test('tracks types and formats inside a conditional field schema', () => {
  const field = (type, format) => ({ if: { const: 'special' }, then: { type, format },
    else: { type: 'string', format: 'date' } });
  const schema = (value) => ({ type: 'object', properties: { value } });
  const before = schema(field('string', 'date'));
  const after = schema(field('integer', 'int64'));
  assert.notEqual(schemaFieldTypeSignature(before, ['value']), schemaFieldTypeSignature(after, ['value']));
  assert.throws(() => destinationSchemaProperties(after), /ambiguous type/i);
  assert.equal(destinationSchemaProperties(before).value.type, 'string');
  assert.equal(destinationSchemaProperties(before).value.format, 'date');
  assert.throws(() => destinationSchemaProperties(schema({ if: { const: 'special' },
    then: { type: 'string', format: 'date-time' }, else: { type: 'string', format: 'date' } })), /conflicting format/i);
  assert.throws(() => destinationSchemaProperties(schema({ if: { const: 'special' },
    then: { type: 'array', items: { type: 'string' } }, else: { type: 'array', items: { type: 'integer' } } })),
  /ambiguous item schemas/i);
});

test('combines conditional column constraints and preserves safe string lengths', () => {
  const schema = { type: 'object', additionalProperties: { type: 'string' },
    if: { required: ['a'] }, then: { allOf: [
      { properties: { value: { type: 'string', maxLength: 8 } } },
      { properties: { value: { type: 'string', maxLength: 5 } } },
    ] }, else: { properties: { value: { type: 'string', maxLength: 20 } } } };
  const value = destinationSchemaProperties(schema).value;
  assert.equal(value.type, 'string');
  assert.equal(value.maxLength, 20);
});

test('rejects conflicting conditional formats and nested types', () => {
  for (const [left, right, error] of [
    [{ type: 'string', format: 'date' }, { type: 'string', format: 'date-time' }, /conflicting format/i],
    [{ type: 'object', properties: { a: { type: 'string' } } },
      { type: 'object', properties: { a: { type: 'integer' } } }, /ambiguous type/i],
  ]) {
    const schema = { type: 'object', if: { required: ['flag'] },
      then: { properties: { value: left } }, else: { properties: { value: right } } };
    assert.throws(() => {
      const value = destinationSchemaProperties(schema).value;
      destinationSchemaProperties(value, schema);
    }, error);
  }
});

test('accounts for explicit additional property types in other conditional branches', () => {
  const schema = { type: 'object', if: { required: ['flag'] },
    then: { properties: { value: { type: 'integer' } } },
    else: { additionalProperties: { type: 'string' } } };
  assert.throws(() => destinationSchemaProperties(schema), /ambiguous type/i);
  const union = { type: 'object', anyOf: [
    { type: 'object', properties: { value: { type: 'integer' } } },
    { type: 'object', additionalProperties: { type: 'string' } },
  ] };
  assert.throws(() => destinationSchemaProperties(union), /ambiguous type/i);
});

test('preserves nested destination annotations across conditional layouts', () => {
  const schema = { type: 'object', if: { required: ['flag'] },
    then: { properties: { payload: { type: 'object', properties: { value: { type: 'string', 'x-bigquery-type': 'JSON' } } } } },
    else: { properties: { payload: { type: 'object', properties: { value: { type: 'string', 'x-bigquery-type': 'STRING' } } } } } };
  assert.throws(() => destinationSchemaProperties(destinationSchemaProperties(schema).payload, schema), /conflicting x-bigquery-type/i);
});

test('rejects conflicting conditional annotations on an existing column', () => {
  const schema = { type: 'object', properties: { value: { type: 'string', format: 'date' } },
    if: { required: ['flag'] }, then: { properties: { value: { type: 'string', format: 'date-time' } } } };
  assert.throws(() => destinationSchemaProperties(schema), /conflicting format/i);
});

test('merges conditional nested object fields without making them required', () => {
  const schema = { type: 'object', properties: { payload: { type: 'object', properties: {
    common: { type: 'string' }, nested: { type: 'object', properties: { base: { type: 'boolean' } } },
  }, required: ['common'] } }, if: { required: ['flag'] },
  then: { properties: { payload: { type: 'object', properties: {
    extra: { type: 'integer' }, nested: { type: 'object', properties: { added: { type: 'string' } } },
  }, required: ['extra'] } } },
  else: { properties: { payload: { type: 'object', properties: { other: { type: 'boolean' } } } } } };
  const payload = destinationSchemaProperties(schema).payload;
  const fields = destinationSchemaProperties(payload, schema);
  assert.deepEqual(Object.keys(fields).sort(), ['common', 'extra', 'nested', 'other']);
  assert.equal(fields.extra.type, 'integer');
  assert.deepEqual(Object.keys(destinationSchemaProperties(fields.nested, schema)).sort(), ['added', 'base']);
  assert.deepEqual([...destinationRequiredFields(payload, schema)], ['common']);
});

test('does not infer nested requirements from conditional declarations alone', () => {
  const schema = { type: 'object', required: ['obj'], if: { required: ['flag'] },
    then: { properties: { obj: { type: 'object', required: ['x'], properties: { x: { type: 'string' } } } } } };
  assert.equal(schemaRequiresPath(schema, ['obj']), true);
  assert.equal(schemaRequiresPath(schema, ['obj', 'x']), false);
});

test('writes nullable nested conditional fields to BigQuery record columns', async (t) => {
  const schema = { type: 'object', properties: { flag: { type: 'boolean' }, payload: {
    type: ['object', 'null'], properties: { common: { type: 'string' } },
  } }, if: { properties: { flag: { const: true } }, required: ['flag'] },
  then: { properties: { payload: { type: ['object', 'null'], properties: { extra: { type: 'integer' } } } } },
  else: { properties: { payload: { type: ['object', 'null'], properties: { other: { type: 'boolean' } } } } } };
  let created, inserted;
  const dataset = { exists: async () => [true], table: () => table,
    createTable: async (_name, options) => { created = options.schema.fields; return [table]; } };
  const table = { dataset, exists: async () => [false], insert: async (rows) => { inserted = rows; } };
  t.mock.method(BigQuery.prototype, 'dataset', () => dataset);
  const record = { flag: true, payload: { common: 'x', extra: 42 } };
  await consume(new BigQueryDestination().write({ project_id: 'project', dataset_id: 'dataset',
    dataset_location: 'US', loading_method: 'batched_inserts' }, { streams: [configured(schema)] },
    messages({ type: 'RECORD', record: { stream: 'items', data: record, emitted_at: 1 } })));
  const payload = created.find((field) => field.name === 'payload');
  assert.equal(payload.type, 'RECORD');
  assert.deepEqual(payload.fields.map((field) => [field.name, field.type, field.mode]).sort(), [
    ['common', 'STRING', 'NULLABLE'], ['extra', 'INT64', 'NULLABLE'], ['other', 'BOOL', 'NULLABLE'],
  ]);
  assert.deepEqual(inserted, [record]);
});

function configured(schema, mode = 'append') {
  return { stream: { name: 'items', json_schema: schema, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: mode };
}

async function* messages(...entries) { yield* entries; }
async function consume(source) { for await (const _ of source) {} }

test('materializes unambiguous conditional columns before SQLite receives records', async () => {
  const schema = { type: 'object', properties: { kind: { type: 'string' } },
    if: { properties: { kind: { const: 'a' } }, required: ['kind'] },
    then: { $ref: '#/$defs/branch' }, else: { properties: { id: { type: 'integer' } } },
    dependentSchemas: { kind: { properties: { note: { type: 'string' } }, required: ['note'] } },
    $defs: { branch: { properties: { id: { type: 'integer' }, score: { type: 'number' } } } } };
  const columns = destinationSchemaProperties(schema);
  assert.equal(columns.id.type, 'integer');
  assert.equal(columns.score.type, 'number');
  assert.equal(columns.note.type, 'string');
  assert.deepEqual([...destinationRequiredFields(schema)], []);
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-conditional-'));
  const path = join(dir, 'target.db');
  try {
    await consume(new SqliteDestination().write({ path }, { streams: [configured(schema)] }, messages()));
    const db = new Database(path, { readonly: true });
    try {
      const types = Object.fromEntries(db.pragma('table_info(items)').map(({ name, type }) => [name, type]));
      assert.deepEqual(types, { kind: 'TEXT', id: 'INTEGER', score: 'REAL', note: 'TEXT' });
    } finally { db.close(); }
    await consume(new SqliteDestination().write({ path }, { streams: [configured(schema)] }, messages(
      { type: 'RECORD', record: { stream: 'items', data: { kind: 'a', id: 3, score: 1.5, note: 'x' }, emitted_at: 1 } },
      { type: 'RECORD', record: { stream: 'items', data: { kind: 'b', id: 4, note: 'y' }, emitted_at: 2 } },
    )));
    const reader = new Database(path, { readonly: true });
    try {
      assert.deepEqual(reader.prepare('SELECT kind, id, score, note FROM items ORDER BY id').all(), [
        { kind: 'a', id: 3, score: 1.5, note: 'x' }, { kind: 'b', id: 4, score: null, note: 'y' },
      ]);
    } finally { reader.close(); }
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test('rejects conflicting conditional SQL types before clearing an existing table', async () => {
  const schema = { type: 'object', properties: { kind: { type: 'string' } },
    if: { properties: { kind: { const: 'a' } } },
    then: { properties: { id: { type: 'integer' } } }, else: { properties: { id: { type: 'string' } } } };
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-conditional-conflict-'));
  const path = join(dir, 'target.db');
  const db = new Database(path);
  try {
    db.exec("CREATE TABLE items (kind TEXT); INSERT INTO items VALUES ('existing')");
    assert.throws(() => destinationSchemaProperties(schema), /ambiguous type/i);
    await assert.rejects(consume(new SqliteDestination().write({ path }, { streams: [configured(schema, 'overwrite')] },
      messages())), /ambiguous type/i);
    assert.deepEqual(db.prepare('SELECT * FROM items').all(), [{ kind: 'existing' }]);
  } finally { db.close(); await rm(dir, { recursive: true, force: true }); }
});
