import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { HttpClient } from '../../dist/connectors/http.js';

const url = 'https://example.com/items';

test('refreshes responses after max-age, including origin age and response delay', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
    calls++;
    const date = new Date(now).toUTCString();
    now += 1_000;
    return Response.json({ calls }, { headers: { date, age: '2', 'cache-control': 'max-age=5' } });
  } });
  const read = async () => client.send(url, {}, { useCache: true });
  assert.deepEqual(await (await read()).json(), { calls: 1 });
  now += 1_000;
  const cached = await read();
  assert.equal(cached.headers.get('age'), '4');
  assert.deepEqual(await cached.json(), { calls: 1 });
  now += 1_000;
  assert.deepEqual(await (await read()).json(), { calls: 2 });
});

for (const [name, headers, lifetime] of [
  ['expires', { expires: new Date(1_700_000_005_000).toUTCString() }, 5_000],
  ['max-age overrides expires', { 'cache-control': 'max-age=5', expires: new Date(0).toUTCString() }, 5_000],
  ['quoted directives', { 'cache-control': 'private="a,max-age=1", max-age="5"' }, 5_000],
]) {
  test('honors ' + name, async (t) => {
    let now = 1_700_000_000_000;
    t.mock.method(Date, 'now', () => now);
    let calls = 0;
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ calls: ++calls }, { headers }) });
    const read = async () => (await client.send(url, {}, { useCache: true })).json();
    assert.deepEqual(await read(), { calls: 1 });
    now += lifetime - 1;
    assert.deepEqual(await read(), { calls: 1 });
    now++;
    assert.deepEqual(await read(), { calls: 2 });
  });
}

for (const headers of [
  { 'cache-control': 'max-age=0' },
  { 'cache-control': 'max-age=30, max-age=60' },
  { 'cache-control': 'max-age=invalid' },
  { 'cache-control': 'private="unterminated, max-age=60' },
  { 'cache-control': 'must-revalidate' },
  { expires: '0' },
  { age: 'invalid', 'cache-control': 'max-age=60' },
  { 'cache-control': 'no-cache, max-age=60' },
  { 'cache-control': 'no-store, max-age=60' },
]) {
  test('does not reuse ' + JSON.stringify(headers), async () => {
    let calls = 0;
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ calls: ++calls }, { headers }) });
    for (let count = 1; count <= 2; count++) {
      assert.deepEqual(await (await client.send(url, {}, { useCache: true })).json(), { calls: count });
    }
  });
}

test('request cache controls fetch from the origin', async () => {
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ calls: ++calls }) });
  for (const init of [
    { cache: 'no-store' }, { cache: 'no-cache' }, { cache: 'reload' },
    { headers: { 'cache-control': 'max-age=0' } }, { headers: { 'cache-control': 'min-fresh=5' } },
  ]) {
    const before = calls;
    await client.send(url, init, { useCache: true });
    await client.send(url, init, { useCache: true });
    assert.equal(calls, before + 2);
  }
});

test('force-cache respects must-revalidate after expiry', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => (
    Response.json({ calls: ++calls }, { headers: { 'cache-control': 'max-age=1, must-revalidate' } })
  ) });
  const read = async (cache) => (await client.send(url, cache ? { cache } : {}, { useCache: true })).json();
  assert.deepEqual(await read(), { calls: 1 });
  now += 1_000;
  assert.deepEqual(await read('force-cache'), { calls: 2 });
});

test('an origin no-store response replaces an expired cache entry', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => (
    Response.json({ calls: ++calls }, { headers: {
      'cache-control': calls === 1 ? 'max-age=1' : 'no-store',
    } })
  ) });
  const read = async (cache) => (await client.send(url, cache ? { cache } : {}, { useCache: true })).json();
  assert.deepEqual(await read(), { calls: 1 });
  now += 1_000;
  assert.deepEqual(await read(), { calls: 2 });
  assert.deepEqual(await read('force-cache'), { calls: 3 });
});

test('reload and no-cache refresh the stored response', async () => {
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => Response.json({ calls: ++calls }) });
  const read = async (cache) => (await client.send(url, cache ? { cache } : {}, { useCache: true })).json();
  assert.deepEqual(await read(), { calls: 1 });
  assert.deepEqual(await read('reload'), { calls: 2 });
  assert.deepEqual(await read(), { calls: 2 });
  assert.deepEqual(await read('no-cache'), { calls: 3 });
  assert.deepEqual(await read(), { calls: 3 });
  assert.deepEqual(await read('no-store'), { calls: 4 });
  assert.deepEqual(await read(), { calls: 3 });
});

test('explicit cache-only and force-cache modes reuse stored responses without network on a miss', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => (
    Response.json({ calls: ++calls }, { headers: { 'cache-control': 'max-age=1' } })
  ) });
  const read = async (cache, address = url) => (await client.send(address, {
    mode: 'same-origin', ...(cache ? { cache } : {}),
  }, { useCache: true })).json();
  await assert.rejects(read('only-if-cached'), /No matching cached/u);
  assert.equal(calls, 0);
  assert.deepEqual(await read(), { calls: 1 });
  now += 2_000;
  assert.deepEqual(await read('only-if-cached'), { calls: 1 });
  assert.deepEqual(await read('force-cache'), { calls: 1 });
  await assert.rejects(read('only-if-cached', url + '/missing'), /No matching cached/u);
  await assert.rejects(client.send(url, { cache: 'only-if-cached' }, { useCache: true }), /same-origin/u);
  assert.equal(calls, 1);
  assert.deepEqual(await read(), { calls: 2 });
});

test('persistent caches retain freshness across clients and migrate older rows', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-http-cache-'));
  const previous = process.env.REQUEST_CACHE_PATH;
  process.env.REQUEST_CACHE_PATH = directory;
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const database = new Database(join(directory, 'airbyte-typescript-http-cache.sqlite'));
  try {
    database.exec(`CREATE TABLE http_response_cache (
      cache_key TEXT PRIMARY KEY, response_url TEXT NOT NULL, status INTEGER NOT NULL,
      status_text TEXT NOT NULL, headers_json TEXT NOT NULL, body BLOB NOT NULL
    ) WITHOUT ROWID`);
    const key = createHash('sha256').update(JSON.stringify([
      '', 'GET', url, [], '', '', '', '', '', '', '',
    ])).digest('hex');
    database.prepare('INSERT INTO http_response_cache VALUES (?, ?, ?, ?, ?, ?)')
      .run(key, url, 200, 'OK', JSON.stringify([['cache-control', 'max-age=60']]), Buffer.from('{"old":true}'));
    let calls = 0;
    const client = () => new HttpClient({ maxRetries: 0, fetcher: async () => (
      Response.json({ calls: ++calls }, { headers: { 'cache-control': 'max-age=5' } })
    ) });
    const read = async (instance) => (await instance.send(url, {}, { useCache: true })).json();
    assert.deepEqual(await read(client()), { calls: 1 });
    now += 4_999;
    assert.deepEqual(await read(client()), { calls: 1 });
    now++;
    assert.deepEqual(await read(client()), { calls: 2 });
  } finally {
    database.close();
    if (previous === undefined) delete process.env.REQUEST_CACHE_PATH;
    else process.env.REQUEST_CACHE_PATH = previous;
    await rm(directory, { recursive: true, force: true });
  }
});
