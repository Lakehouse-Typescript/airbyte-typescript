import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

for (const provider of [false, true]) {
  test(`cancels buffered HTTP partitions when reading stops (${provider ? 'provider' : 'static'})`, async () => {
    let started = 0;
    let closed = 0;
    const partitions = [{ tenant: 'a' }, { tenant: 'b' }];
    const stream = new HttpStream({
      name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items',
      ...(provider ? { async *partitionProvider() { for (const partition of partitions) yield { partition }; } }
        : { partitions }),
      async *customReadRecords({ streamSlice }) {
        started++;
        try {
          for (let id = 0; id < 100; id++) yield { tenant: streamSlice.tenant, id };
        } finally { closed++; }
      },
    });
    const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } },
      streams: [stream], client: new HttpClient(), concurrencyLevel: 2 });
    const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'full_refresh',
      destination_sync_mode: 'append' }] };
    const iterator = source.read({}, catalog);
    assert.equal((await iterator.next()).value.type, 'RECORD');
    await delay(30);
    let timer;
    try {
      await Promise.race([
        iterator.return(),
        new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('Cancellation timed out')), 1000); }),
      ]);
    } finally { clearTimeout(timer); }
    assert.equal(started, 2);
    assert.equal(closed, started);
  });
}

test('propagates parent cancellation while concurrent partitions are waiting', async () => {
  const controller = new AbortController();
  const reason = new Error('Sync cancelled');
  let started;
  const ready = new Promise((resolve) => { started = resolve; });
  let closed = 0;
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items',
    partitions: [{ tenant: 'a' }, { tenant: 'b' }],
    async *customReadRecords({ signal }) {
      started();
      try {
        await new Promise((_, reject) => {
          if (signal.aborted) reject(signal.reason);
          else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        });
      } finally { closed++; }
    },
  });
  const iterator = stream.readRecords(new HttpClient(), {}, {}, undefined, controller.signal,
    'full_refresh', undefined, undefined, undefined, undefined, undefined, 0, 2);
  const pending = iterator.next();
  await ready;
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  assert.equal(closed, 2);
});
