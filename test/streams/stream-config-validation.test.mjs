import assert from 'node:assert/strict';
import test from 'node:test';
import { buildConnectionConfiguration, compileFieldSelectionTransform, normalizeConnectionConfigurations,
  StreamConfigurationError } from '../../dist/control-plane/stream-config.js';

const stream = { name: 'items', namespace: 'sales', supported_sync_modes: ['full_refresh', 'incremental'],
  source_defined_cursor: false, default_cursor_field: ['updated'], source_defined_primary_key: [['id']],
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, updated: { type: 'string' },
    nested: { type: 'object', properties: { name: { type: 'string' }, hidden: { type: 'string' } } } } } };
const destination = { connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup', 'update', 'soft_delete'] };
const build = (configuration, streams = [stream], spec = destination) =>
  buildConnectionConfiguration({ streams: [configuration] }, { streams }, spec);

test('validates connection configuration fields and aliases', () => {
  for (const [value, error] of [
    [null, /must be an object/u], [{}, /streams array/u], [{ streams: [null] }, /must be an object/u],
    [{ streams: [{}] }, /contain a name/u], [{ streams: [{ name: 1 }] }, /name must be a string/u],
    ...[
      [{ namespace: 2 }, /namespace must be a string or null/u], [{ selected: 1 }, /selected must be a boolean/u],
      [{ sync_mode: '' }, /syncMode must be a non-empty string/u],
      [{ cursor_field: ['id', 1] }, /cursorField must be an array/u],
      [{ primary_key: ['id'] }, /primaryKey must be an array/u],
      [{ destination_sync_mode: 'unknown' }, /destinationSyncMode/u],
      [{ generation_id: -1 }, /generationId/u], [{ minimum_generation_id: 1.5 }, /minimumGenerationId/u],
      [{ sync_id: '3' }, /syncId/u], [{ destination_object_name: '' }, /destinationObjectName/u],
      [{ include_files: 'yes' }, /includeFiles/u], [{ mappers: {} }, /mappers must be an array/u],
      [{ mappers: [null] }, /mappers\[0\] must be an object/u], [{ selected_fields: 'id' }, /selectedFields must be an array/u],
      [{ selected_fields: [1] }, /fieldPath/u], [{ selected_fields: [{ field_path: [] }] }, /non-empty string array/u],
    ].map(([fields, error]) => [{ streams: [{ name: 'items', ...fields }] }, error]),
  ]) assert.throws(() => normalizeConnectionConfigurations(value), error);

  const result = build({ streamName: 'items', streamNamespace: 'sales', sync_mode: 'incremental_append',
    cursor_field: ['updated'], primary_key: [['id']], generation_id: 2, minimum_generation_id: null,
    sync_id: 3, destination_object_name: 'target', include_files: false,
    selected_fields: [{ field_path: ['id'] }, ['updated'], ['nested', 'name']] });
  const configured = result.catalog.streams[0];
  assert.equal(configured.sync_mode, 'incremental');
  assert.equal(configured.destination_sync_mode, 'append');
  assert.deepEqual([configured.generation_id, configured.minimum_generation_id, configured.sync_id], [2, null, 3]);
  assert.equal(configured.destination_object_name, 'target');
  assert.equal(configured.include_files, false);
  const select = compileFieldSelectionTransform(result.catalog, result.configurations);
  const data = { id: 1, updated: 'today', nested: { name: 'visible', hidden: 'private' }, _ab_cdc_lsn: '1' };
  assert.deepEqual(select({ stream: 'items', namespace: 'sales', data }).data,
    { id: 1, updated: 'today', nested: { name: 'visible' }, _ab_cdc_lsn: '1' });
});

test('validates source, destination and sync-mode compatibility', () => {
  const modes = [
    ['full_refresh_overwrite', 'full_refresh', 'overwrite'], ['full_refresh_append', 'full_refresh', 'append'],
    ['full_refresh_overwrite_deduped', 'full_refresh', 'append_dedup'],
    ['full_refresh_update', 'full_refresh', 'update'], ['full_refresh_soft_delete', 'full_refresh', 'soft_delete'],
    ['incremental_append', 'incremental', 'append'], ['incremental_deduped_history', 'incremental', 'append_dedup'],
    ['incremental_append_dedup', 'incremental', 'append_dedup'], ['incremental_append_deduped', 'incremental', 'append_dedup'],
    ['incremental_update', 'incremental', 'update'], ['incremental_soft_delete', 'incremental', 'soft_delete'],
  ];
  for (const [name, sourceMode, destinationMode] of modes) {
    const configured = build({ name: 'items', syncMode: name }).catalog.streams[0];
    assert.deepEqual([configured.sync_mode, configured.destination_sync_mode], [sourceMode, destinationMode], name);
  }
  for (const [configuration, error] of [
    [{ name: 'other' }, /was not discovered/u], [{ name: 'items', selected: false }, /At least one stream/u],
    [{ name: 'items', syncMode: 'incremental' }, /destinationSyncMode is required/u],
    [{ name: 'items', syncMode: 'other' }, /Unsupported stream syncMode/u],
    [{ name: 'items', syncMode: 'incremental_append', destinationSyncMode: 'overwrite' }, /conflicts/u],
    [{ name: 'items', syncMode: 'incremental', destinationSyncMode: 'overwrite' }, /incompatible/u],
    [{ name: 'items', syncMode: 'incremental_append', cursorField: ['missing'] }, /Cursor field/u],
    [{ name: 'items', syncMode: 'incremental_update', primaryKey: [['missing']] }, /Primary key/u],
  ]) assert.throws(() => build(configuration), error, JSON.stringify(configuration));
  assert.throws(() => build({ name: 'items' }, [stream, { ...stream, namespace: 'other' }]), /multiple namespaces/u);
  assert.throws(() => build({ name: 'items', syncMode: 'incremental_append' }, [{ ...stream,
    default_cursor_field: [] }]), /needs a cursorField/u);
  assert.throws(() => build({ name: 'items', syncMode: 'incremental_append' }, [{ ...stream,
    supported_sync_modes: ['full_refresh'] }]), /does not support incremental/u);
  assert.throws(() => build({ name: 'items', syncMode: 'incremental_update' }, [stream], {
    ...destination, supported_destination_sync_modes: ['append'],
  }), /Destination does not support update/u);
  assert.throws(() => buildConnectionConfiguration({ streams: [{ name: 'items' }, { name: 'items' }] },
    { streams: [stream] }, destination), StreamConfigurationError);
});
