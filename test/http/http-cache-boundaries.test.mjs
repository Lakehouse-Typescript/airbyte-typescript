import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { HttpClient } from '../../dist/connectors/http.js';

const url = 'https://example.com/items';

test('evicts the least recently used response from a scoped cache', async () => {
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ call: ++calls }) });
  const cacheContext = {};
  const read = async (id) => (await client.send(`${url}/${id}`, {}, { useCache: true, cacheContext })).json();
  for (let id = 0; id < 256; id++) assert.equal((await read(id)).call, id + 1);
  assert.equal((await read(0)).call, 1);
  assert.equal((await read(256)).call, 257);
  assert.equal((await read(0)).call, 1);
  assert.equal((await read(1)).call, 258);
});

test('returns oversized responses without caching them', { timeout: 15000 }, async () => {
  const limit = 16 * 1024 * 1024;
  for (const declared of [true, false]) {
    let calls = 0;
    const cacheContext = {};
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
      calls++;
      if (declared) return new Response('body', { headers: { 'content-length': String(limit + 1) } });
      return new Response(new Uint8Array(limit + 1));
    } });
    for (let attempt = 1; attempt <= 2; attempt++) {
      const response = await client.send(url, {}, { useCache: true, cacheContext });
      assert.equal((await response.arrayBuffer()).byteLength, declared ? 4 : limit + 1);
      assert.equal(calls, attempt);
    }
  }
});

test('replaces malformed persistent cache entries with fresh responses', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cache-boundary-'));
  const previous = process.env.REQUEST_CACHE_PATH;
  process.env.REQUEST_CACHE_PATH = directory;
  let database;
  let calls = 0;
  const client = () => new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ call: ++calls }) });
  const read = async () => (await client().send(url, {}, { useCache: true })).json();
  try {
    assert.deepEqual(await read(), { call: 1 });
    database = new Database(join(directory, 'airbyte-typescript-http-cache.sqlite'));
    let expected = 1;
    for (const invalid of ['{broken', '{}', '[["name",3]]']) {
      database.prepare('UPDATE http_response_cache SET headers_json = ?').run(invalid);
      assert.deepEqual(await read(), { call: ++expected });
    }
    assert.equal(calls, 4);
  } finally {
    database?.close();
    if (previous === undefined) delete process.env.REQUEST_CACHE_PATH;
    else process.env.REQUEST_CACHE_PATH = previous;
    await rm(directory, { recursive: true, force: true });
  }
});
