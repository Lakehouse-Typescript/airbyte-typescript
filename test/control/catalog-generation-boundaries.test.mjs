import assert from 'node:assert/strict';
import test from 'node:test';
import {
  activateJobCatalogGenerations,
  maximumSyncId,
  prepareClearCatalog,
  prepareRefreshCatalog,
  prepareSyncCatalog,
  preserveCatalogGenerationMetadata,
  streamGenerationKey,
  validateCatalogGenerationMetadata,
} from '../../dist/control-plane/catalog-generations.js';

function configured(name, options = {}) {
  return {
    stream: { name, namespace: 'public', json_schema: { type: 'object' } },
    sync_mode: 'incremental',
    destination_sync_mode: 'append_dedup',
    ...options,
  };
}

test('validates generation metadata before preparing or activating a job', () => {
  for (const field of ['generation_id', 'minimum_generation_id', 'sync_id']) {
    for (const value of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1, '2']) {
      const catalog = { streams: [configured('items', { [field]: value })] };
      assert.throws(() => validateCatalogGenerationMetadata(catalog), new RegExp(field));
    }
  }
  const inconsistent = { streams: [configured('items', { generation_id: 2, minimum_generation_id: 3 })] };
  assert.throws(() => validateCatalogGenerationMetadata(inconsistent), /minimum_generation_id/);
  const emptyMetadata = { streams: [configured('items', { generation_id: null, sync_id: null })] };
  assert.doesNotThrow(() => validateCatalogGenerationMetadata(emptyMetadata));
  assert.equal(maximumSyncId(emptyMetadata), 0);
  for (const syncId of [0, -1, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => prepareSyncCatalog(emptyMetadata, {}, syncId), /sync_id/);
  }
});

test('rejects generation overflow during sync, clear, and refresh', () => {
  const maximum = Number.MAX_SAFE_INTEGER;
  const fullRefresh = { streams: [configured('items', {
    sync_mode: 'full_refresh', generation_id: maximum, sync_id: 1,
  })] };
  const incremental = { streams: [configured('items', { generation_id: maximum })] };
  const descriptors = [incremental.streams[0].stream];
  assert.throws(() => prepareSyncCatalog(fullRefresh, {}, 2), /generation_id exceeds/);
  assert.throws(() => prepareClearCatalog(incremental, {}, descriptors), /generation_id exceeds/);
  assert.throws(() => prepareRefreshCatalog(incremental, {}, 2, descriptors, 'remove_records'), /generation_id exceeds/);
});

test('activates only prepared generations that are still current', () => {
  const items = configured('items', { generation_id: 3, minimum_generation_id: 1, sync_id: 4 });
  const other = configured('other', { generation_id: 7, minimum_generation_id: 2 });
  const catalog = { streams: [items, other] };
  const key = streamGenerationKey(items.stream);
  const prepared = { streams: [configured('items', { generation_id: 4, minimum_generation_id: 2, sync_id: 5 })] };
  const generations = { [key]: { generationId: 3, minimumGenerationId: 1, hasSynced: true } };
  const result = activateJobCatalogGenerations(catalog, generations, prepared, 'refresh', [items.stream]);
  assert.deepEqual(result.generations[key], { generationId: 4, minimumGenerationId: 2, hasSynced: true });
  assert.equal(result.catalog.streams[0].sync_id, 5);
  assert.deepEqual(result.catalog.streams[1], other);
  assert.equal(generations[key].generationId, 3);
  for (const previous of [
    { generationId: 5, minimumGenerationId: 1, hasSynced: true },
    { generationId: 4, minimumGenerationId: 3, hasSynced: true },
  ]) {
    assert.throws(() => activateJobCatalogGenerations(catalog, { [key]: previous }, prepared, 'sync'), /advanced/);
  }
  const incomplete = { streams: [configured('items', { generation_id: 4 })] };
  assert.throws(() => activateJobCatalogGenerations(catalog, {}, incomplete, 'sync'), /missing generation metadata/);
});

test('preserves catalog metadata by namespace and leaves unsupported selections unchanged', () => {
  const items = configured('items', { generation_id: 4, minimum_generation_id: 2, sync_id: 8 });
  const sameName = configured('items', { stream: { ...items.stream, namespace: 'archive' }, generation_id: 1 });
  const previous = { streams: [items, sameName] };
  const updated = { streams: [configured('items', { generation_id: 99, sync_id: 99 }), sameName, configured('new')] };
  const preserved = preserveCatalogGenerationMetadata(updated, previous);
  assert.equal(preserved.streams[0].generation_id, 4);
  assert.equal(preserved.streams[0].minimum_generation_id, 2);
  assert.equal(preserved.streams[0].sync_id, 8);
  assert.equal(preserved.streams[1].generation_id, 1);
  assert.deepEqual(preserved.streams[2], updated.streams[2]);
  const missing = { name: 'missing' };
  assert.deepEqual(prepareClearCatalog(previous, {}, [missing]), { catalog: previous, generations: {} });
  assert.deepEqual(prepareRefreshCatalog(previous, {}, 9, [], 'remove_records'), { catalog: previous, generations: {} });
  assert.deepEqual(prepareRefreshCatalog(previous, {}, 9, [items.stream, missing], 'remove_records'), {
    catalog: previous, generations: {},
  });
  const unsupported = { streams: [configured('items', { destination_sync_mode: 'append' })] };
  assert.deepEqual(prepareRefreshCatalog(unsupported, {}, 9, [items.stream], 'remove_records'), {
    catalog: unsupported, generations: {},
  });
});
