import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';

test('buffers timed responses while preserving response metadata', async (t) => {
  const dispatchers = new Set();
  let original;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    dispatchers.add(init.dispatcher);
    original = new Response('café', { status: 201, statusText: 'Created', headers: { 'x-request-id': '123' } });
    Object.defineProperties(original, { url: { value: 'https://example.com/final' }, redirected: { value: true } });
    return original;
  } });
  t.after(async () => { for (const dispatcher of dispatchers) await dispatcher.close(); });
  const options = { connectTimeoutMs: 1000, readTimeoutMs: 1000, useTcpKeepalive: true };
  for (let i = 0; i < 2; i += 1) {
    const response = await client.send('https://example.com/start', {}, options);
    assert.equal(original.bodyUsed, true);
    assert.equal(response.status, 201);
    assert.equal(response.statusText, 'Created');
    assert.equal(response.url, 'https://example.com/final');
    assert.equal(response.redirected, true);
    assert.equal(response.type, original.type);
    assert.equal(response.headers.get('x-request-id'), '123');
    assert.equal(await response.text(), 'café');
  }
  assert.equal(dispatchers.size, 1);
});

test('preserves empty and streaming responses with read timeouts configured', async (t) => {
  const dispatchers = new Set();
  let count = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    dispatchers.add(init.dispatcher);
    return count++ === 0 ? new Response(null, { status: 204 }) : new Response('streamed');
  } });
  t.after(async () => { for (const dispatcher of dispatchers) await dispatcher.close(); });
  const empty = await client.send('https://example.com', {}, { readTimeoutMs: 1000 });
  assert.equal(empty.status, 204);
  assert.equal(empty.body, null);
  const streamed = await client.send('https://example.com', {}, { readTimeoutMs: 1000, streamResponse: true });
  assert.equal(await streamed.text(), 'streamed');
});

test('validates HTTP phase timeout and keepalive options', async () => {
  const client = new HttpClient({ fetcher: async () => assert.fail('Invalid options must not send a request') });
  for (const [options, error] of [
    [{ connectTimeoutMs: 0 }, /connectTimeoutMs/u],
    [{ readTimeoutMs: 2147483648 }, /readTimeoutMs/u],
    [{ readTimeoutMs: 1.5 }, /readTimeoutMs/u],
    [{ useTcpKeepalive: 'true' }, /useTcpKeepalive/u],
  ]) await assert.rejects(client.send('https://example.com', {}, options), error);
});
