import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpStream } from '../../dist/connectors/http.js';

const options = { name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.test/items' };

async function results(stream, fetcher, { state = {}, mode = 'full_refresh', concurrency = 1 } = {}) {
  const values = [];
  const client = new HttpClient({ maxRetries: 0, fetcher });
  for await (const result of stream.readRecords(client, {}, state, undefined, undefined, mode,
    undefined, undefined, undefined, undefined, undefined, 0, concurrency)) values.push(result);
  return values;
}

test('recursive partitions emit children first and stop at the configured depth', async () => {
  const requests = [];
  const stream = new HttpStream({ ...options,
    url: ({ streamPartition }) => `https://example.test/items/${streamPartition?.id ?? 'root'}`,
    recursivePartition: { recordIdField: 'id', hasChildrenField: 'children', partitionField: 'id',
      maxDepth: 2, parentSequenceNumber: true }, recordsPath: ['rows'],
  });
  const rows = {
    root: [{ id: 'a', children: true, parent: { id: 'root' } }, { id: 'z', children: false }],
    a: [{ id: 'b', children: true, parent: { id: 'a' } }],
    b: [{ id: 'c', children: true, parent: { id: 'b' } }],
  };
  const output = await results(stream, async (url) => {
    const id = new URL(url).pathname.split('/').at(-1);
    requests.push(id);
    return Response.json({ rows: rows[id] });
  });
  const records = output.filter((result) => result.record);
  assert.deepEqual(requests, ['root', 'a', 'b']);
  assert.deepEqual(records.map(({ record }) => record.id), ['c', 'b', 'a', 'z']);
  assert.equal(records[2].record.parent.sequence_number, 0);
  assert.deepEqual(records[0].streamPartition, { id: 'b', parent_slice: {} });
  await assert.rejects(results(stream, async () => Response.json({ rows: [{ children: true }] })),
    /missing its partition ID/u);
  for (const recursivePartition of [
    { recordIdField: '', hasChildrenField: 'children', partitionField: 'id', maxDepth: 1 },
    { recordIdField: 'id', hasChildrenField: 'children', partitionField: 'parent_slice', maxDepth: 1 },
    { recordIdField: 'id', hasChildrenField: 'children', partitionField: 'id', maxDepth: -1 },
  ]) assert.throws(() => new HttpStream({ ...options, recursivePartition }), /Recursive HTTP partitions/u);
});

test('pagination keeps raw page order when records expand or disappear', async () => {
  const seen = [];
  const stream = new HttpStream({ ...options,
    processCustomRecord: ({ id }) => id === 2 ? [] : [{ id }, { id: id * 10 }],
    nextPageToken(_body, _response, context, records) {
      seen.push([context.pageRecordCount, records.map(({ id }) => id)]);
      return context.pageNumber === 0 ? { page: 1 } : undefined;
    },
  });
  const pages = [[{ id: 1 }, { id: 2 }], [{ id: 3 }]];
  const output = await results(stream, async () => Response.json(pages.shift()));
  assert.deepEqual(output.filter((result) => result.record).map(({ record }) => record.id), [1, 10, 3, 30]);
  assert.deepEqual(seen, [[2, [1, 2]], [1, [3]]]);
});

test('streamed responses track pagination independently of transformed records', async () => {
  const seen = [];
  const stream = new HttpStream({ ...options,
    requestParams: ({ pageNumber }) => ({ page: pageNumber }),
    retainStreamedRecordsForPagination: false,
    streamResponse(response) {
      let count = 0;
      return { records: (async function* () {
        const { rows } = await response.json();
        for (const row of rows) { count++; yield row; }
      }()), paginationRecordCount: () => count };
    },
    processCustomRecord: ({ id }) => id === 1 ? [] : [{ id }, { id: id * 10 }],
    nextPageToken(_body, _response, context, records) {
      seen.push([context.pageRecordCount, records.length]);
      return context.pageNumber === 0 ? { page: 1 } : undefined;
    },
  });
  const output = await results(stream, async (url) => Response.json({ rows:
    new URL(url).searchParams.get('page') === '0' ? [{ id: 1 }, { id: 2 }] : [{ id: 3 }] }));
  assert.deepEqual(output.filter((result) => result.record).map(({ record }) => record.id), [2, 20, 3, 30]);
  assert.deepEqual(seen, [[2, 0], [1, 0]]);
  const invalid = new HttpStream({ ...options,
    streamResponse: () => ({ records: (async function* () {})(), paginationRecordCount: () => -1 }),
  });
  await assert.rejects(results(invalid, async () => Response.json({})), /invalid pagination record count/u);
});

test('sync tokens advance after empty passes and retired partitions are removed', async () => {
  const requests = [];
  const stream = new HttpStream({ ...options, stateType: 'sync_token',
    async *partitionProvider() { yield { partition: { tenant: 'active' }, dependencyState: { version: 2 } }; },
    requestParams: ({ streamPartition, streamState }) => ({ tenant: streamPartition.tenant, token: streamState.token ?? '' }),
    recordsPath: ['rows'],
    getUpdatedStateAfterPass(_state, _body, response) { return { token: response.headers.get('x-next-token') }; },
  });
  const output = await results(stream, async (url) => {
    requests.push(Object.fromEntries(new URL(url).searchParams));
    return Response.json({ rows: [] }, { headers: { 'x-next-token': 'new' } });
  }, { mode: 'incremental', concurrency: 2, state: { state_type: 'sync_token', states: [
    { partition: { tenant: 'active' }, cursor: { token: 'old' } },
    { partition: { tenant: 'retired' }, cursor: { token: 'stale' } },
  ] } });
  assert.deepEqual(requests, [{ tenant: 'active', token: 'old' }]);
  const final = output.at(-1).streamState;
  assert.deepEqual(final.states, [{ partition: { tenant: 'active' }, cursor: { token: 'new' } }]);
  assert.deepEqual(final.parent_state, { version: 2 });
  assert.ok(output.every((result) => result.stateOnly));
  await assert.rejects(results(stream, async () => Response.json({}), { mode: 'incremental',
    state: { state_type: 'sync_token', token: 'unpartitioned' } }), /unpartitioned token/u);
});
