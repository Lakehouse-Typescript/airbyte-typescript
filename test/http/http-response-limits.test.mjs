import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpResponseSizeLimitError, limitHttpResponseBody } from '../../dist/connectors/http.js';

function responseFrom(chunks, headers = {}, onCancel = () => {}) {
  let index = 0;
  return new Response(new ReadableStream({
    pull(controller) {
      if (index === chunks.length) controller.close();
      else if (chunks[index] instanceof Error) controller.error(chunks[index++]);
      else controller.enqueue(new TextEncoder().encode(chunks[index++]));
    },
    cancel: onCancel,
  }), { headers, statusText: 'OK' });
}

test('preserves unlimited responses and copies metadata for bounded responses', async () => {
  const empty = new Response(null, { status: 204 });
  const original = responseFrom(['é', 'ab'], { 'content-length': '4', 'x-request-id': '42' });
  Object.defineProperties(original, { url: { value: 'https://example.com/final' }, redirected: { value: true } });
  assert.equal(limitHttpResponseBody(empty, 1), empty);
  assert.equal(limitHttpResponseBody(original, undefined), original);
  const bounded = limitHttpResponseBody(original, 4);
  assert.equal(bounded.url, 'https://example.com/final');
  assert.equal(bounded.redirected, true);
  assert.equal(bounded.statusText, 'OK');
  assert.equal(bounded.headers.get('x-request-id'), '42');
  assert.equal(await bounded.text(), 'éab');
  assert.equal(original.body.locked, false);
});

test('rejects oversized declared and streamed response bodies', async () => {
  let cancelled;
  const declared = responseFrom(['hello'], { 'content-length': '5', 'content-encoding': 'identity' },
    reason => { cancelled = { reason }; });
  assert.throws(() => limitHttpResponseBody(declared, 4), HttpResponseSizeLimitError);
  await Promise.resolve();
  assert.ok(cancelled);

  for (const headers of [{}, { 'content-length': 'invalid' },
    { 'content-length': '100', 'content-encoding': 'gzip' }]) {
    let reason;
    const original = responseFrom(['é', 'abc', 'tail'], headers, error => { reason = error; });
    const bounded = limitHttpResponseBody(original, 4);
    await assert.rejects(bounded.text(), HttpResponseSizeLimitError);
    assert.ok(reason instanceof HttpResponseSizeLimitError);
    assert.equal(original.body.locked, false);
  }
  const compressed = responseFrom(['abc'], { 'content-length': '100', 'content-encoding': 'gzip' });
  assert.equal(await limitHttpResponseBody(compressed, 3).text(), 'abc');
});

test('releases the source reader on cancellation and read errors', async () => {
  let cancellation;
  const original = responseFrom(['a', 'b'], {}, reason => { cancellation = reason; });
  const bounded = limitHttpResponseBody(original, 10);
  await bounded.body.cancel('stop');
  assert.equal(cancellation, 'stop');
  assert.equal(original.body.locked, false);

  const failure = new Error('source failed');
  const failing = responseFrom([failure]);
  await assert.rejects(limitHttpResponseBody(failing, 10).text(), error => error === failure);
  assert.equal(failing.body.locked, false);
});
