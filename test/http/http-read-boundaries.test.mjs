import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient, HttpStream } from '../../dist/connectors/http.js';

const base = { name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items', recordsPath: ['rows'] };
const client = (status = 200) => new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ rows: [] }, { status }) });
const handler = (action) => ({ maxRetries: 0, maxTimeMs: 0,
  resolve: ({ response }) => ({ action: response?.ok ? 'SUCCESS' : action, message: 'Fixture rejection' }) });

async function read(stream, http = client(), mode = 'full_refresh', cursor) {
  const results = [];
  for await (const result of stream.readRecords(http, {}, {}, undefined, undefined, mode, undefined, cursor)) results.push(result);
  return results;
}

test('HTTP reads reject recovery actions without their corresponding policies', async () => {
  for (const [action, error] of [
    ['RESET_PAGINATION', /without pagination_reset/u],
    ['REDUCE_PAGE_SIZE', /without page_size_reduction/u],
    ['SPLIT_REQUEST_WINDOW', /without request_window_splitting/u],
  ]) {
    const stream = new HttpStream({ ...base, errorHandler: handler(action) });
    await assert.rejects(read(stream, client(400)), error);
  }
});

test('HTTP reads validate cursor paths, property chunks and custom records', async () => {
  const http = new HttpClient({ maxRetries: 0, fetcher: async () => assert.fail('No request should be sent') });
  await assert.rejects(read(new HttpStream(base), http, 'incremental', []), /at least one field/u);
  const stream = new HttpStream({ ...base, cursorField: ['nested', 'id'], cursorFieldMustBeTopLevel: true });
  await assert.rejects(read(stream, http, 'incremental'), /one top-level field/u);
  const emptyChunks = new HttpStream({ ...base, queryProperties: { getPropertyChunks: () => [] } });
  await assert.rejects(read(emptyChunks, http), /no query property chunks/u);
  await assert.rejects(emptyChunks.check(http, {}), /no query property chunks/u);
  const invalid = new HttpStream({ ...base, customReadRecords: async function* () { yield 'invalid'; } });
  await assert.rejects(read(invalid, http), /must emit object records/u);
});

test('HTTP reads enforce the page limit before another request', async () => {
  let requests = 0;
  const http = new HttpClient({ maxRetries: 0, fetcher: async () => {
    requests++;
    return Response.json({ rows: [{ id: 1 }] });
  } });
  const stream = new HttpStream({ ...base, maxPages: 1, nextPageToken: () => ({ next: 'another' }) });
  await assert.rejects(read(stream, http), /exceeded its 1 page limit/u);
  assert.equal(requests, 1);
});
