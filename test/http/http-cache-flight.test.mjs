import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

test('shares concurrent cache fills and gives each caller an independent response', async () => {
  const started = deferred();
  const finish = deferred();
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
    calls++;
    started.resolve();
    await finish.promise;
    return Response.json({ count: calls });
  } });
  const first = client.send('https://example.com/items', {}, { useCache: true });
  await started.promise;
  const second = client.send('https://example.com/items', {}, { useCache: true });
  await setImmediate();
  assert.equal(calls, 1);
  finish.resolve();
  const responses = await Promise.all([first, second]);
  assert.deepEqual(await Promise.all(responses.map((response) => response.json())), [{ count: 1 }, { count: 1 }]);
});

test('a cancelled cache waiter leaves the original request running', async () => {
  const started = deferred();
  const finish = deferred();
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
    calls++;
    started.resolve();
    await finish.promise;
    return Response.json({ ok: true });
  } });
  const first = client.send('https://example.com/items', {}, { useCache: true });
  await started.promise;
  const controller = new AbortController();
  const second = client.send('https://example.com/items', { signal: controller.signal }, { useCache: true });
  const rejected = assert.rejects(second, /cancelled/u);
  await setImmediate();
  controller.abort(new Error('cancelled'));
  await rejected;
  finish.resolve();
  assert.deepEqual(await (await first).json(), { ok: true });
  assert.equal(calls, 1);
});

test('independent cache contexts do not wait for each other', async () => {
  const started = deferred();
  const finish = deferred();
  let calls = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
    const call = ++calls;
    if (call === 1) {
      started.resolve();
      await finish.promise;
    }
    return Response.json({ call });
  } });
  const first = client.send('https://example.com/items', {}, { useCache: true, cacheContext: {} });
  await started.promise;
  try {
    const second = await client.send('https://example.com/items', {}, { useCache: true, cacheContext: {} });
    assert.deepEqual(await second.json(), { call: 2 });
  } finally {
    finish.resolve();
    await first;
  }
});

for (const failure of ['error', 'no-store']) {
  test('cache waiters retry independently after ' + failure, async () => {
    const started = deferred();
    const finish = deferred();
    let calls = 0;
    const client = new HttpClient({ maxRetries: 0, fetcher: async () => {
      calls++;
      if (calls === 1) {
        started.resolve();
        await finish.promise;
        if (failure === 'error') throw new Error('failed');
        return Response.json({ attempt: 1 }, { headers: { 'cache-control': 'no-store' } });
      }
      return Response.json({ attempt: calls });
    } });
    const first = client.send('https://example.com/items', {}, { useCache: true });
    const outcome = failure === 'error' ? assert.rejects(first, /failed/u) : first;
    await started.promise;
    const second = client.send('https://example.com/items', {}, { useCache: true });
    await setImmediate();
    finish.resolve();
    await outcome;
    assert.deepEqual(await (await second).json(), { attempt: 2 });
    assert.equal(calls, 2);
  });
}
