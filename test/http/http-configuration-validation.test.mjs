import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpStream, OffsetIncrementPagination, PageIncrementPagination } from '../../dist/connectors/http.js';

const base = { name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items' };
const reduction = { configuredPageSize: 10, reductionFactor: 2, minimumPageSize: 1, maxAttempts: 3,
  backoffSeconds: 0, retriesAtMinimumPageSize: 0, resetPolicy: 'NEVER' };
const split = { splitSlice: () => undefined };

test('validates HTTP client and pagination configuration', () => {
  for (const [options, error] of [
    [{ timeoutMs: 0 }, /timeoutMs/u], [{ maxRetries: -1 }, /maxRetries/u],
    [{ retryBaseDelayMs: 0 }, /retryBaseDelayMs/u], [{ retryMaxDelayMs: 0 }, /retryMaxDelayMs/u],
    [{ retryBaseDelayMs: 100, retryMaxDelayMs: 50 }, /retryMaxDelayMs/u],
    [{ maxResponseBytes: 0 }, /maxResponseBytes/u], [{ maxResponseBytes: 1.5 }, /maxResponseBytes/u],
  ]) assert.throws(() => new HttpClient(options), error);
  assert.doesNotThrow(() => new HttpClient({ maxRetries: 0, maxResponseBytes: null }));
  for (const Pagination of [OffsetIncrementPagination, PageIncrementPagination]) {
    assert.throws(() => new Pagination({ pageSize: 0 }), /pageSize/u);
  }
  assert.throws(() => new OffsetIncrementPagination({ pageSize: 2, offsetParameter: '' }), /parameter names/u);
  assert.throws(() => new PageIncrementPagination({ pageSize: 2, pageParameter: '' }), /parameter names/u);
  assert.throws(() => new PageIncrementPagination({ pageSize: 2, startPage: -1 }), /startPage/u);
});

test('validates HTTP stream recovery policies and recursive partitions', () => {
  for (const [options, error] of [
    [{ name: null }, /name/u], [{ cursorField: [] }, /cursorField/u], [{ catalogCursorField: [] }, /catalogCursorField/u],
    [{ recursivePartition: { recordIdField: 'id', hasChildrenField: 'children', partitionField: 'parent_slice', maxDepth: 1 } }, /Recursive/u],
    [{ recursivePartition: { recordIdField: 'id', hasChildrenField: 'children', partitionField: 'parent', maxDepth: -1 } }, /Recursive/u],
    [{ pageSizeReduction: reduction, queryProperties: {} }, /query properties/u],
    [{ pageSizeReduction: reduction, pagination: new PageIncrementPagination({ pageSize: 10 }) }, /PageIncrement/u],
    [{ pageSizeReduction: { ...reduction, reductionFactor: 1 } }, /reductionFactor/u],
    [{ pageSizeReduction: { ...reduction, retriesAtMinimumPageSize: -1 } }, /retriesAtMinimumPageSize/u],
    [{ pageSizeReduction: { ...reduction, backoffSeconds: Infinity } }, /backoffSeconds/u],
    [{ pageSizeReduction: { ...reduction, minimumPageSize: 10 } }, /minimum page size/u],
    [{ pageSizeReduction: { ...reduction, resetPolicy: 'ALWAYS' } }, /reset policy/u],
    [{ paginationReset: { action: 'OTHER' } }, /reset action/u],
    [{ paginationReset: { action: 'RESET', numberOfRecords: 0 } }, /numberOfRecords/u],
    [{ paginationReset: { action: 'SPLIT_USING_CURSOR' } }, /cursor range reducer/u],
    [{ requestWindowSplitting: split, queryProperties: {} }, /query properties/u],
    [{ requestWindowSplitting: { ...split, minSplitWindowMs: 0 } }, /minSplitWindowMs/u],
  ]) assert.throws(() => new HttpStream({ ...base, ...options }), error);
  assert.doesNotThrow(() => new HttpStream({ ...base, pageSizeReduction: reduction,
    pagination: new OffsetIncrementPagination({ pageSize: 10 }) }));
});
