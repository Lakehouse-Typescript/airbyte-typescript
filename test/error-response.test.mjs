import assert from 'node:assert/strict';
import test from 'node:test';
import { readErrorResponseBody, readErrorResponseJson } from '../dist/connectors/error-response.js';

test('reads split UTF-8 error bodies and handles empty or invalid JSON', async () => {
  const bytes = Buffer.from('{"message":"café"}');
  const response = new Response(new ReadableStream({ start(controller) {
    for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
    controller.close();
  } }));
  assert.deepEqual(await readErrorResponseJson(response), { message: 'café' });
  assert.equal(response.body.locked, false);
  assert.equal(await readErrorResponseBody(new Response(null, { status: 204 })), '');
  assert.equal(await readErrorResponseJson(new Response('')), undefined);
  assert.equal(await readErrorResponseJson(new Response('{broken')), undefined);
});

test('bounds error bodies and releases readers after failures', async () => {
  let cancelled = false;
  const response = new Response(new ReadableStream({
    start(controller) { controller.enqueue(Buffer.alloc(20_000, 'x')); },
    cancel() { cancelled = true; },
  }));
  assert.equal((await readErrorResponseBody(response)).length, 16 * 1024);
  assert.equal(cancelled, true);
  assert.equal(response.body.locked, false);

  const failed = new Response(new ReadableStream({ start(controller) { controller.error(new Error('read failed')); } }));
  assert.equal(await readErrorResponseBody(failed), '');
  assert.equal(failed.body.locked, false);
});
