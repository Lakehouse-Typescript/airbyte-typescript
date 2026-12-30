import assert from 'node:assert/strict';
import test from 'node:test';
import { AmazonSellerPartnerSource } from '../../dist/connectors/amazon-seller-partner.js';
import { HttpClient } from '../../dist/connectors/http.js';

const config = { aws_environment: 'PRODUCTION', region: 'US', account_type: 'Seller',
  lwa_app_id: 'id', lwa_client_secret: 'secret', refresh_token: 'refresh',
  replication_start_date: new Date(Date.now() - 86400000).toISOString(), replication_end_date: new Date().toISOString() };
function fastTimers(t) {
  const timeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, _ms, ...args) => timeout(callback, 0, ...args));
}
function fixture(handle) {
  let tokens = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.hostname === 'api.amazon.com') return Response.json({ access_token: 'token' + ++tokens, expires_in: 3600 });
    return handle(url, init);
  } });
  return { source: new AmazonSellerPartnerSource({ client }), tokens: () => tokens };
}
async function read(source, name, settings = config) {
  const stream = source.discover(settings).streams.find((entry) => entry.name === name);
  assert.ok(stream);
  const messages = [];
  for await (const message of source.read(settings, { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) messages.push(message);
  return messages;
}

test('Amazon refreshes expired access and retries transient API failures', async (t) => {
  fastTimers(t);
  const requests = [];
  const { source, tokens } = fixture((_url, init) => {
    requests.push(new Headers(init.headers).get('x-amz-access-token'));
    switch (requests.length) {
      case 1: return Response.json({ errors: [{ message: 'Access token expired' }] }, { status: 403 });
      case 2: return new Response('busy', { status: 429, headers: { 'x-amzn-RateLimit-Limit': '2' } });
      case 3: throw new TypeError('connection reset');
      case 4: return new Response('gateway', { status: 503 });
      default: return Response.json({ payload: { Orders: [] } });
    }
  });
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  assert.equal(tokens(), 2);
  assert.deepEqual(requests, ['token1', 'token2', 'token2', 'token2', 'token2']);
});

test('Amazon exposes permission and request errors with useful messages', async (t) => {
  fastTimers(t);
  for (const [response, expected] of [
    [() => Response.json({ errors: [{ message: 'denied' }] }, { status: 403 }), /denied.*account type/u],
    [() => Response.json({ errors: [{ code: 'BadInput' }] }, { status: 400 }), /BadInput/u],
    [() => new Response('not JSON', { status: 400 }), /check the report type/iu],
    [() => new Response('not JSON'), /valid JSON/u],
  ]) {
    const { source } = fixture(response);
    const status = await source.check(config);
    assert.equal(status.status, 'FAILED');
    assert.match(status.message, expected);
  }
});

test('Amazon uses completed calendar weeks and validates settlement status', async (t) => {
  fastTimers(t);
  let body;
  const { source } = fixture((url, init) => {
    if (url.hostname === 'download.example') return new Response('term\tcount\ncoffee\t2\n');
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/report' });
    if (url.pathname.endsWith('/reports/r')) return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (init.method === 'POST') { body = JSON.parse(init.body); return Response.json({ reportId: 'r' }); }
    return Response.json({ reports: [] });
  });
  const messages = await read(source, 'GET_BRAND_ANALYTICS_SEARCH_TERMS_REPORT');
  assert.deepEqual(body.reportOptions, { reportPeriod: 'WEEK' });
  assert.equal(new Date(body.dataStartTime).getUTCDay(), 0);
  assert.equal(new Date(body.dataEndTime).getUTCDay(), 6);
  assert.equal(Date.parse(body.dataEndTime) - Date.parse(body.dataStartTime), 7 * 86400000 - 1000);
  assert.equal(messages.find((message) => message.type === 'RECORD').record.data.term, 'coffee');

  const invalid = fixture((url) => {
    if (url.pathname.endsWith('/reports/r')) return Response.json({ processingStatus: 'UNKNOWN' });
    return Response.json({ reports: [{ reportId: 'r', processingStatus: 'IN_PROGRESS' }] });
  });
  await assert.rejects(read(invalid.source, 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2'), /unexpected settlement report status/u);
});
