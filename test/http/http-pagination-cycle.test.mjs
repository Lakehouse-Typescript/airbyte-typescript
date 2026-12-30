import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

async function readWithPagination(pagination) {
  let requests = 0;
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items',
    recordsPath: ['rows'], pagination,
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
    requests++;
    return Response.json({ rows: [{ id: requests }] });
  } });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } },
    streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] };
  const ids = [];
  await assert.rejects(async () => {
    for await (const message of source.read({}, catalog)) {
      if (message.type === 'RECORD') ids.push(message.record.data.id);
    }
  }, /repeated pagination token/u);
  return { requests, ids };
}

test('detects a return to the initial pagination token before requesting it twice', async () => {
  const result = await readWithPagination({
    initialPageToken: { cursor: 'start', options: { a: 1, b: 2 } },
    requestParams: () => ({}),
    nextPageToken: () => ({ options: { b: 2, a: 1 }, cursor: 'start' }),
  });
  assert.deepEqual(result, { requests: 1, ids: [1] });
});

test('detects repeated tokens with reordered fields', async () => {
  const result = await readWithPagination({
    requestParams: () => ({}),
    nextPageToken: (_body, _response, context) => context.pageNumber === 0
      ? { cursor: 'next', limit: 10 } : { limit: 10, cursor: 'next' },
  });
  assert.deepEqual(result, { requests: 2, ids: [1, 2] });
});

test('connection checks use the configured initial pagination token', async () => {
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items',
    pagination: {
      initialPageToken: { cursor: 'first' },
      requestParams: ({ nextPageToken }) => ({ cursor: nextPageToken.cursor }),
      nextPageToken: () => undefined,
    },
  });
  let cursor;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    cursor = new URL(url).searchParams.get('cursor');
    return Response.json({ rows: [] });
  } });
  await stream.check(client, {}, undefined);
  assert.equal(cursor, 'first');
});
