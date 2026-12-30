import assert from 'node:assert/strict';
import test from 'node:test';
import { GmailSource } from '../../dist/connectors/gmail.js';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';
import { GoogleAdsSource } from '../../dist/connectors/google-ads.js';
import { GoogleCalendarSource } from '../../dist/connectors/google-calendar.js';
import { GoogleDriveStreamReader } from '../../dist/connectors/google-drive.js';
import { GoogleSearchConsoleSource } from '../../dist/connectors/google-search-console.js';
import { GoogleSheetsSource } from '../../dist/connectors/google-sheets.js';
import { GoogleSheetsDestination } from '../../dist/connectors/google-sheets-destination.js';
import { GoogleTasksSource } from '../../dist/connectors/google-tasks.js';
import { SentrySource } from '../../dist/connectors/sentry.js';
import { SalesforceSource } from '../../dist/connectors/salesforce.js';
import { TikTokMarketingSource } from '../../dist/connectors/tiktok-marketing.js';
import { HttpClient, limitHttpResponseBody } from '../../dist/connectors/http.js';
import { readJsonResponse } from '../../dist/connectors/json-response.js';

const api = new URL('https://example.com/items');
const unsafe = '{"id":9007199254740993,"value":1.2300,"text":"9007199254740993"}';
const safe = '{"id":"9007199254740993","value":1.2300,"text":"9007199254740993"}';

for (const [name, Connector, mode] of [
  ['Gmail', GmailSource, 'request'],
  ['Google Calendar', GoogleCalendarSource, 'request'],
  ['Google Drive', GoogleDriveStreamReader, 'request'],
  ['Google Tasks', GoogleTasksSource, 'request'],
  ['Google Search Console', GoogleSearchConsoleSource, 'auth'],
  ['Google Sheets source', GoogleSheetsSource, 'auth'],
  ['Google Sheets destination', GoogleSheetsDestination, 'auth'],
  ['Sentry', SentrySource, 'fetch'],
]) {
  test(name + ' preserves JSON numbers at the API boundary', async () => {
    let body = unsafe;
    const respond = async () => new Response(body, { headers: { 'content-type': 'application/json' } });
    const connector = new Connector({ fetcher: respond });
    if (mode === 'request') connector.request = respond;
    if (mode === 'auth') {
      const client = { getRequestHeaders: async () => ({}) };
      connector.authClient = connector.getAuthClient = async () => client;
      connector.acquireBudget = async () => {};
    }
    const config = { auth_token: 'token' };
    const options = name === 'Google Sheets destination' || name === 'Google Search Console' ? {} : undefined;
    await assert.rejects(connector.requestJson(config, api, options), /number.*precision/iu);
    body = safe;
    const result = await connector.requestJson(config, api, options);
    assert.deepEqual(mode === 'fetch' ? result.data : result, {
      id: '9007199254740993', value: 1.23, text: '9007199254740993',
    });
    body = '{broken';
    await assert.rejects(connector.requestJson(config, api, options), /invalid JSON/iu);
    body = Buffer.from([0x7b, 0x22, 0x78, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]);
    await assert.rejects(connector.requestJson(config, api, options), /invalid UTF-8/iu);
  });
}

test('Google Ads preserves JSON numbers at the API boundary', async () => {
  let body = unsafe;
  const source = new GoogleAdsSource({ fetcher: async () => new Response(body) });
  source.requestHeaders = async () => new Headers();
  const request = () => source.requestJson({}, api.toString(), 'GET', undefined, undefined);
  await assert.rejects(request(), /number.*precision/iu);
  body = safe;
  assert.deepEqual(await request(), { id: '9007199254740993', value: 1.23, text: '9007199254740993' });
  body = '{broken';
  await assert.rejects(request(), /invalid JSON/iu);
  body = Buffer.from([0x7b, 0x22, 0x78, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]);
  await assert.rejects(request(), /invalid UTF-8/iu);
});

test('Salesforce stops before emitting a lossy REST record', async () => {
  let body = unsafe;
  const source = new SalesforceSource({ fetcher: async (input) => {
    const url = new URL(input);
    if (url.pathname.endsWith('/services/oauth2/token')) {
      return Response.json({ access_token: 'token', instance_url: 'https://example.my.salesforce.com' });
    }
    if (url.pathname.endsWith('/sobjects/Account/describe/')) {
      return Response.json({ name: 'Account', queryable: true, fields: [{ name: 'Id', type: 'id' }] });
    }
    if (url.pathname.endsWith('/queryAll')) return new Response('{"records":[' + body + '],"done":true}');
    throw new Error('Unexpected request ' + url);
  } });
  const config = { client_id: 'id', client_secret: 'secret', refresh_token: 'refresh', use_bulk_api: false };
  const catalog = { streams: [{ stream: { name: 'Account', json_schema: { type: 'object' } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog)) messages.push(message);
  }, /number.*precision/iu);
  assert.deepEqual(messages, []);
  body = safe;
  for await (const message of source.read(config, catalog)) messages.push(message);
  assert.equal(messages.find((message) => message.type === 'RECORD').record.data.id, '9007199254740993');
});

test('Facebook Insights stops before checkpointing a lossy response', async () => {
  const source = new FacebookMarketingSource({ fetcher: async () => new Response('{"report_run_id":9007199254740993}') });
  const config = { account_ids: ['123'], credentials: { access_token: 'token' },
    start_date: new Date(Date.now() - 86400000).toISOString(), end_date: new Date().toISOString() };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'ads_insights');
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, { streams: [{
      stream, sync_mode: 'incremental', destination_sync_mode: 'append',
    }] })) messages.push(message);
  }, /number.*precision/iu);
  assert.deepEqual(messages, []);
});

test('TikTok stops before emitting a lossy record or checkpoint', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async () => new Response(
    '{"code":0,"data":{"list":[{"campaign_id":9007199254740993}]},"page_info":{"total_page":1}}',
  ) });
  const source = new TikTokMarketingSource({ client });
  const config = { credentials: { auth_type: 'oauth2.0', app_id: 'app', secret: 'secret',
    access_token: 'token', advertiser_id: 'advertiser' } };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'campaigns');
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, { streams: [{
      stream, sync_mode: 'incremental', destination_sync_mode: 'append',
    }] })) messages.push(message);
  }, /number.*precision/iu);
  assert.deepEqual(messages, []);
});

test('JSON response parsing retains size-limit errors', async () => {
  const response = limitHttpResponseBody(new Response('{"value":"too large"}'), 4);
  await assert.rejects(readJsonResponse(response, 'Example API'), /exceeded max_response_size_bytes/iu);
});
