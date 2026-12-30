import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';

for (const kind of ['rate-limit', 'retry-decision', 'observer']) {
  for (const custom of kind === 'observer' ? [false] : [false, true]) {
    test(`releases response resources when ${kind} hook throws (custom handler ${custom})`, async () => {
      let cancelled = 0;
      let released = 0;
      const failure = new Error('hook failed');
      const fail = () => { throw failure; };
      const client = new HttpClient({ fetcher: async () => new Response(new ReadableStream({
        start(controller) { controller.enqueue(new Uint8Array([1])); },
        cancel() { cancelled += 1; },
      }), { status: 429 }) });
      const options = {
        concurrencyLimiter: { acquire: async () => () => { released += 1; } },
        ...(custom ? { errorHandler: { maxRetries: 1, resolve: () => ({ action: 'RATE_LIMITED', backoffMs: 0 }) } } : {}),
        ...(kind === 'rate-limit' ? { onRateLimited: fail } : {}),
        ...(kind === 'retry-decision' ? { retryWithoutBackoff: fail } : {}),
        ...(kind === 'observer' ? { observeResponse: fail } : {}),
      };
      await assert.rejects(client.send('https://example.com/items', {}, options), (error) => error === failure);
      assert.equal(cancelled, 1);
      assert.equal(released, 1);
    });
  }
}

for (const limited of [false, true]) test(`discards a locked response when a hook fails (limited ${limited})`, async () => {
  let cancelled = 0;
  let released = 0;
  const failure = new Error('locked hook failed');
  const client = new HttpClient({ fetcher: async () => new Response(new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array([1])); },
    cancel() { cancelled += 1; },
  })) });
  await assert.rejects(client.send('https://example.com/items', {}, {
    ...(limited ? { concurrencyLimiter: { acquire: async () => () => { released += 1; } } } : {}),
    observeResponse(_input, _init, response) {
      response.body.getReader();
      throw failure;
    },
  }), (error) => error === failure);
  assert.equal(cancelled, 1);
  assert.equal(released, limited ? 1 : 0);
});
