import assert from 'node:assert/strict';
import test from 'node:test';
import { CursorPagination, HttpStream, OffsetIncrementPagination, PageIncrementPagination } from '../../dist/connectors/http.js';

const options = { name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items' };
const context = { config: {}, streamState: {}, pageNumber: 0 };

test('migrates state in order without mutating the input', () => {
  const stream = new HttpStream({ ...options, stateMigrations: [
    { shouldMigrate: (state) => 'old' in state, migrate: (state) => ({ cursor: state.old }) },
    { shouldMigrate: (state) => state.cursor === 2, migrate: (state) => ({ cursor: state.cursor + 1 }) },
  ] });
  const original = { old: 2 };
  assert.deepEqual(stream.migrateState(original), { streamState: { cursor: 3 }, migrated: true });
  assert.deepEqual(original, { old: 2 });
  assert.deepEqual(stream.migrateState({ cursor: 4 }), { streamState: { cursor: 4 }, migrated: false });
});

test('rejects asynchronous and invalid state migrations', () => {
  for (const [migration, message] of [
    [{ shouldMigrate: async () => true, migrate: () => ({}) }, /shouldMigrate must be synchronous/u],
    [{ shouldMigrate: () => 'yes', migrate: () => ({}) }, /shouldMigrate must return a boolean/u],
    [{ shouldMigrate: () => true, migrate: async () => ({}) }, /migrate must be synchronous/u],
    [{ shouldMigrate: () => true, migrate: () => [] }, /migrate must return an object/u],
  ]) {
    const stream = new HttpStream({ ...options, stateMigrations: [migration] });
    assert.throws(() => stream.migrateState({}), message);
  }
});

test('pagination strategies honor overrides and validate tokens', () => {
  const offset = new OffsetIncrementPagination({ pageSize: 2 });
  assert.deepEqual(offset.requestParams(context), { limit: 2 });
  assert.deepEqual(offset.nextPageToken({}, new Response(), context, [{}, {}]), { offset: 2 });
  assert.deepEqual(offset.requestParams({ ...context, pageNumber: 1, pageSizeOverride: 1, nextPageToken: { offset: 2 } }), { limit: 1, offset: 2 });
  assert.equal(offset.nextPageToken({}, new Response(), { ...context, pageRecordCount: 1 }, [{}, {}]), undefined);
  assert.throws(() => offset.requestParams({ ...context, nextPageToken: { offset: -1 } }), /non-negative whole number/u);
  const page = new PageIncrementPagination({ pageSize: 3, startPage: 0 });
  assert.deepEqual(page.requestParams(context), { page: 0, page_size: 3 });
  assert.deepEqual(page.nextPageToken({}, new Response(), { ...context, pageRecordCount: 3 }, []), { page: 1 });
  assert.equal(page.nextPageToken({}, new Response(), context, [{}]), undefined);
  const cursor = new CursorPagination({ parameter: 'after', getCursor: (body) => body.next });
  assert.deepEqual(cursor.nextPageToken({ next: 'abc' }, new Response(), context, []), { cursor: 'abc' });
  assert.deepEqual(cursor.requestParams({ ...context, nextPageToken: { cursor: 0 } }), { after: 0 });
  assert.throws(() => cursor.requestParams({ ...context, nextPageToken: { cursor: {} } }), /strings or numbers/u);
});
