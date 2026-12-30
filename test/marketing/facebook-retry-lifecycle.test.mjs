import assert from 'node:assert/strict';
import test from 'node:test';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';
import { HttpClient } from '../../dist/connectors/http.js';

const config = { account_ids: ['123'], credentials: { access_token: 'token' }, api_version: 'v20.0' };

async function read(responses) {
  let calls = 0;
  const source = new FacebookMarketingSource({ client: new HttpClient({ maxRetries: 0, fetcher: async () => {
    const response = responses[Math.min(calls++, responses.length - 1)];
    return Response.json(response.body, { status: response.status, headers: { 'retry-after': '0' } });
  } }) });
  const stream = source.discover(config).streams.find((item) => item.name === 'ads');
  const rows = [];
  try {
    for await (const message of source.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
      destination_sync_mode: 'append' }] })) {
      if (message.type === 'RECORD') rows.push(message.record.data);
    }
    return { calls, rows };
  } catch (error) {
    error.calls = calls;
    throw error;
  }
}

test('Facebook retries rate limits and surfaces permission errors', async () => {
  const success = { status: 200, body: { data: [{ id: 'ad' }] } };
  const result = await read([
    { status: 400, body: { error: { code: 17, message: 'Rate limited' } } },
    { status: 429, body: { error: { message: 'Too many requests' } } },
    { status: 503, body: {} }, success,
  ]);
  assert.equal(result.calls, 4);
  assert.equal(result.rows[0].id, 'ad');
  await assert.rejects(read([{ status: 403, body: { error: { code: 190, message: 'Denied' } } }]), (error) => {
    assert.match(error.message, /Denied/u);
    assert.equal(error.calls, 1);
    return true;
  });
});
