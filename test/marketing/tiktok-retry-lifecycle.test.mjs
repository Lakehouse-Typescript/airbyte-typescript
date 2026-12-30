import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { TikTokMarketingSource } from '../../dist/connectors/tiktok-marketing.js';

const config = { credentials: { auth_type: 'oauth2.0', app_id: 'app', secret: 'secret',
  access_token: 'token', advertiser_id: 'adv' }, start_date: '2025-01-01', end_date: '2025-01-01' };

async function read(responses) {
  let calls = 0;
  const source = new TikTokMarketingSource({ client: new HttpClient({ maxRetries: 0, fetcher: async () => {
    const response = responses[Math.min(calls++, responses.length - 1)];
    return Response.json(response);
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

test('TikTok retries transient API codes and handles terminal responses', async (t) => {
  const timeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => (
    timeout(callback, milliseconds === 60_000 ? 0 : milliseconds, ...args)
  ));
  const transient = { code: 50000, message: 'try again' };
  const success = { code: 0, data: { list: [{ ad_id: 'ad' }], page_info: { total_page: 1 } } };
  const result = await read([transient, success]);
  assert.equal(result.calls, 2);
  assert.equal(result.rows[0].ad_id, 'ad');
  assert.deepEqual((await read([transient, { code: 40002 }])).rows, []);
  for (const [response, expected] of [
    [{ code: 40001, message: 'denied' }, /permission error.*denied/u],
    [{ code: 40067, message: 'too large' }, /too large/u],
    [{ code: 99999, message: 'failed' }, /99999.*failed/u],
    [{ message: 'missing code' }, /undefined.*missing code/u],
  ]) {
    await assert.rejects(read([transient, response]), (error) => {
      assert.match(error.message, expected);
      assert.equal(error.calls, 2);
      return true;
    });
  }
  await assert.rejects(read([transient]), (error) => {
    assert.match(error.message, /retry limit reached/u);
    assert.equal(error.calls, 10);
    return true;
  });
});
