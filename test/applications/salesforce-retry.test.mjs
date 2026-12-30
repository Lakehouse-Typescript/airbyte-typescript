import assert from 'node:assert/strict';
import test from 'node:test';
import { SalesforceSource } from '../../dist/connectors/salesforce.js';

const config = { client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' };

function source(responses) {
  let requests = 0;
  const connector = new SalesforceSource({ fetcher: async (input) => {
    if (new URL(input).pathname.endsWith('/oauth2/token')) {
      return Response.json({ access_token: 'token', instance_url: 'https://instance.example.com' });
    }
    const response = responses[Math.min(requests++, responses.length - 1)];
    if (response instanceof Error) throw response;
    return response();
  } });
  return { connector, requests: () => requests };
}

test('Salesforce retries network failures, rate limits and server errors with bounded delays', async (t) => {
  const delays = [];
  const setTimeoutOriginal = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    delays.push(milliseconds);
    return setTimeoutOriginal(callback, 0, ...args);
  });
  const api = source([
    new Error('connection reset'),
    () => new Response('', { status: 503, headers: { 'retry-after': 'invalid' } }),
    () => new Response('', { status: 429, headers: { 'retry-after': '2' } }),
    () => Response.json([{ errorCode: 'REQUEST_LIMIT_EXCEEDED' }], {
      status: 403, headers: { 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' },
    }),
    () => new Response('', { status: 500, headers: { 'retry-after': '1000' } }),
    () => Response.json({ limits: {} }),
  ]);
  assert.equal((await api.connector.check(config)).status, 'SUCCEEDED');
  assert.equal(api.requests(), 6);
  assert.deepEqual(delays, [500, 1000, 2000, 0, 60000]);
});

test('Salesforce stops retrying network failures and surfaces permission errors', async (t) => {
  const setTimeoutOriginal = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, _milliseconds, ...args) => setTimeoutOriginal(callback, 0, ...args));
  const network = source([new Error('connection reset')]);
  assert.match((await network.connector.check(config)).message, /repeated network errors/u);
  assert.equal(network.requests(), 5);
  const denied = source([() => Response.json([{ message: 'Permission denied' }], { status: 403 })]);
  assert.match((await denied.connector.check(config)).message, /Permission denied/u);
  assert.equal(denied.requests(), 1);
});

test('Salesforce cancels a pending retry', async (t) => {
  const controller = new AbortController();
  const reason = new Error('stop retrying');
  const setTimeoutOriginal = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    if (milliseconds === 500) queueMicrotask(() => controller.abort(reason));
    return setTimeoutOriginal(callback, milliseconds, ...args);
  });
  const api = source([() => new Response('', { status: 503 })]);
  await assert.rejects(api.connector.check(config, controller.signal), (error) => error === reason);
  assert.equal(api.requests(), 1);
});
