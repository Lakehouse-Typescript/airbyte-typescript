import assert from 'node:assert/strict';
import test from 'node:test';
import { compileStreamMappers, StreamMapperError } from '../../dist/control-plane/stream-mappers.js';
import { projectAirbyteRecordData } from '../../dist/protocol/record-schema.js';

test('renames fields to and from special JSON property names', () => {
  const schema = JSON.parse('{"type":"object","properties":{"value":{"type":"string"},"__proto__":{"type":"number"}},"additionalProperties":false}');
  const catalog = { streams: [{ stream: { name: 'items', json_schema: schema,
    supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    mappers: [
      { name: 'field-renaming', config: { originalFieldName: '__proto__', newFieldName: 'number' } },
      { name: 'field-renaming', config: { originalFieldName: 'value', newFieldName: '__proto__' } },
    ] }] };
  const plan = compileStreamMappers(catalog);
  const record = { stream: 'items', emitted_at: 1, data: JSON.parse('{"value":"hello","__proto__":7}') };
  const result = plan.transformRecord(record);
  assert.deepEqual(result.data, JSON.parse('{"number":7,"__proto__":"hello"}'));
  assert.equal(Object.getPrototypeOf(result.data), Object.prototype);
  assert.deepEqual(projectAirbyteRecordData(result.data, plan.destinationCatalog.streams[0].stream.json_schema),
    result.data);
});

test('preserves nulls in hashing and encryption mappers', () => {
  const catalog = { streams: [{ stream: { name: 'items', json_schema: {
    type: 'object', properties: { name: { type: ['null', 'string'] }, code: { type: ['null', 'string'] },
      label: { type: 'string' } },
  }, supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  mappers: [
    { name: 'hashing', config: { targetField: 'name', method: 'SHA-256' } },
    { name: 'encryption', config: { targetField: 'code', algorithm: 'AES', mode: 'CTR',
      padding: 'NoPadding', key: '00112233445566778899aabbccddeeff' } },
    { name: 'hashing', config: { targetField: 'label', method: 'SHA-256' } },
  ] }] };
  const plan = compileStreamMappers(catalog);
  const schema = plan.destinationCatalog.streams[0].stream.json_schema;
  assert.deepEqual(schema.properties.name_hashed.type, ['null', 'string']);
  assert.deepEqual(schema.properties.code.type, ['null', 'string']);
  assert.equal(schema.properties.label_hashed.type, 'string');
  const record = { stream: 'items', emitted_at: 1, data: { name: null, code: null } };
  assert.deepEqual(plan.transformRecord(record).data, { name_hashed: null, code: null });
  const populated = plan.transformRecord({ ...record, data: { name: 'User01', code: '123' } }).data;
  assert.match(populated.name_hashed, /^[0-9a-f]{64}$/u);
  assert.equal(typeof populated.code, 'string');
});

function keyedCatalog(mode, mappers) {
  return { streams: [{ stream: { name: 'items', json_schema: { type: 'object', properties: {
    tenant: { type: 'object', properties: { id: { type: 'string' } } }, id: { type: 'string' },
  } }, source_defined_primary_key: [['tenant', 'id'], ['id']] },
  sync_mode: 'incremental', destination_sync_mode: mode, mappers }] };
}

for (const mode of ['append_dedup', 'update', 'soft_delete']) {
  test('rejects removing part of a primary key for ' + mode, () => {
    const catalog = keyedCatalog(mode, [{ name: 'field-filtering', config: { targetField: 'tenant' } }]);
    assert.throws(() => compileStreamMappers(catalog), (error) => error instanceof StreamMapperError
      && /primary key.*tenant/u.test(error.message));
  });

  test('rejects randomized encryption of a primary key for ' + mode, () => {
    const catalog = keyedCatalog(mode, [{ name: 'encryption', config: { targetField: 'id', algorithm: 'AES',
      mode: 'CTR', padding: 'NoPadding', key: '00112233445566778899aabbccddeeff' } }]);
    assert.throws(() => compileStreamMappers(catalog), (error) => error instanceof StreamMapperError
      && /primary key.*id/u.test(error.message));
  });
}

test('renaming a parent field updates nested key and cursor paths', () => {
  const catalog = keyedCatalog('append_dedup', [
    { name: 'field-renaming', config: { originalFieldName: 'tenant', newFieldName: 'account' } },
  ]);
  catalog.streams[0].primary_key = [['tenant', 'id'], ['id']];
  catalog.streams[0].cursor_field = ['tenant', 'id'];
  catalog.streams[0].stream.default_cursor_field = ['tenant', 'id'];
  const plan = compileStreamMappers(catalog);
  const stream = plan.destinationCatalog.streams[0];
  assert.deepEqual(stream.primary_key, [['account', 'id'], ['id']]);
  assert.deepEqual(stream.stream.source_defined_primary_key, [['account', 'id'], ['id']]);
  assert.deepEqual(stream.cursor_field, ['account', 'id']);
  assert.deepEqual(stream.stream.default_cursor_field, ['account', 'id']);
  assert.deepEqual(plan.transformRecord({ stream: 'items', emitted_at: 1, data: { tenant: { id: 'a' }, id: 'b' } }).data,
    { account: { id: 'a' }, id: 'b' });
});

test('append streams may filter a key without retaining a partial key declaration', () => {
  const catalog = keyedCatalog('append', [{ name: 'field-filtering', config: { targetField: 'tenant' } }]);
  const stream = compileStreamMappers(catalog).destinationCatalog.streams[0];
  assert.equal(stream.stream.source_defined_primary_key, undefined);
});

test('validates the configured key and tracks it through ordered mappings', () => {
  const catalog = keyedCatalog('append_dedup', [
    { name: 'field-filtering', config: { targetField: 'tenant' } },
    { name: 'hashing', config: { targetField: 'id', method: 'SHA-256' } },
    { name: 'field-filtering', config: { targetField: 'id_hashed' } },
  ]);
  catalog.streams[0].primary_key = [['id']];
  assert.throws(() => compileStreamMappers(catalog), /primary key.*id_hashed/u);
  catalog.streams[0].mappers.pop();
  const plan = compileStreamMappers(catalog);
  assert.deepEqual(plan.destinationCatalog.streams[0].primary_key, [['id_hashed']]);
  const first = plan.transformRecord({ stream: 'items', emitted_at: 1, data: { tenant: { id: 'a' }, id: 'b' } });
  const second = plan.transformRecord({ stream: 'items', emitted_at: 2, data: { id: 'b' } });
  assert.equal(first.data.id_hashed, second.data.id_hashed);
});
