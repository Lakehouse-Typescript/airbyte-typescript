import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpStream } from '../../dist/connectors/http.js';

const base = { name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items' };
const reduction = {
  configuredPageSize: 100, reductionFactor: 2, minimumPageSize: 25, maxAttempts: 3,
  backoffSeconds: 0, retriesAtMinimumPageSize: 1, resetPolicy: 'AFTER_SUCCESSFUL_PAGE',
  failureMessage: 'Choose a smaller page size.',
};

function clientFor(statuses) {
  let count = 0;
  return new HttpClient({ maxRetries: 0, fetcher: async () => {
    const status = statuses[Math.min(count++, statuses.length - 1)];
    return Response.json({}, { status });
  } });
}

function handler(action) {
  return { maxRetries: 0, maxTimeMs: 0, resolve: () => ({ action, message: 'Fixture rejection' }) };
}

test('retries a connection check with smaller pages and reports the minimum', async () => {
  const sizes = [];
  const stream = new HttpStream({ ...base, pageSizeReduction: reduction,
    requestParams: ({ pageSizeOverride }) => { sizes.push(pageSizeOverride); return { limit: pageSizeOverride ?? 100 }; },
    errorHandler: handler('REDUCE_PAGE_SIZE'),
  });
  await stream.check(clientFor([400, 400, 200]), {});
  assert.deepEqual(sizes, [undefined, 50, 25]);
  sizes.length = 0;
  await assert.rejects(stream.check(clientFor([400]), {}), /25 records per page.*Choose a smaller page size.*Fixture rejection/u);
  assert.deepEqual(sizes, [undefined, 50, 25, 25]);
  await assert.rejects(new HttpStream({ ...base, errorHandler: handler('REDUCE_PAGE_SIZE') }).check(clientFor([400]), {}), /without page_size_reduction/u);
});

test('handles connection check pagination resets and window splits', async () => {
  const reset = new HttpStream({ ...base, paginationReset: { action: 'RESET' }, errorHandler: handler('RESET_PAGINATION') });
  await reset.check(clientFor([400, 200]), {});
  await assert.rejects(reset.check(clientFor([400]), {}), /repeated RESET_PAGINATION/u);
  await assert.rejects(new HttpStream({ ...base, errorHandler: handler('RESET_PAGINATION') }).check(clientFor([400]), {}), /without pagination_reset/u);
  const split = new HttpStream({ ...base, errorHandler: handler('SPLIT_REQUEST_WINDOW'),
    partitions: [{ start: 0, end: 4 }], requestWindowSplitting: {
      splitSlice: ({ partition }) => partition.end - partition.start <= 1 ? undefined : [
        { partition: { start: partition.start, end: (partition.start + partition.end) / 2 } },
        { partition: { start: (partition.start + partition.end) / 2, end: partition.end } },
      ],
    },
  });
  await split.check(clientFor([400, 400, 200]), {});
  await assert.rejects(split.check(clientFor([400]), {}), /smallest supported size/u);
  await assert.rejects(new HttpStream({ ...base, errorHandler: handler('SPLIT_REQUEST_WINDOW') }).check(clientFor([400]), {}), /without request_window_splitting/u);
});

test('finishes parent partition checks and preserves request failures during cleanup', async () => {
  let completed = 0;
  const stream = new HttpStream({ ...base, partitionProvider: async function* () {
    yield {};
    yield { partition: { tenant: 'one' }, afterCheck() { completed++; throw new Error('cleanup failed'); } };
  } });
  await assert.rejects(stream.check(clientFor([400]), {}), /400/u);
  assert.equal(completed, 1);
  await assert.rejects(stream.check(clientFor([200]), {}), /cleanup failed/u);
  assert.equal(completed, 2);
  await assert.rejects(new HttpStream({ ...base, partitions: [] }).check(clientFor([200]), {}), /no partitions/u);
  await assert.rejects(new HttpStream({ ...base, partitionProvider: async function* () { yield {}; } }).check(clientFor([200]), {}), /no parent partitions/u);
});
