import assert from 'node:assert/strict';
import test from 'node:test';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';

const config = { account_ids: ['123'], credentials: { access_token: 'token' }, api_version: 'v20.0', page_size: 3 };
const date = (day) => `2025-01-${String(day).padStart(2, '0')}T12:00:00Z`;

async function read(source, name, state = []) {
  const stream = source.discover(config).streams.find((entry) => entry.name === name);
  assert.ok(stream);
  const messages = [];
  for await (const message of source.read(config, { streams: [{
    stream, sync_mode: name === 'custom_audiences' ? 'full_refresh' : 'incremental', destination_sync_mode: 'append',
  }] }, state)) messages.push(message);
  return messages;
}

test('Facebook checks access and selects audience and creative fields', async () => {
  const calls = [];
  const source = new FacebookMarketingSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (url.pathname.endsWith('/act_123')) return Response.json({ id: '123' });
    if (url.pathname.endsWith('/customaudiences')) return Response.json({ data: [{ id: 'audience', name: 'Customers' }] });
    if (url.pathname.endsWith('/ads')) return Response.json({ data: [
      { id: 'ad', updated_time: date(3), creative: { id: 'creative', name: 'Creative' } },
      { id: 'no-creative' },
    ] });
    throw new Error('Unexpected request ' + url);
  } });
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  const audience = await read(source, 'custom_audiences');
  const creative = await read(source, 'ad_creatives_from_ads');
  assert.deepEqual(audience.filter((m) => m.type === 'RECORD').map((m) => m.record.data.id), ['audience']);
  assert.deepEqual(creative.filter((m) => m.type === 'RECORD').map((m) => m.record.data.id), ['creative']);
  const audienceFields = calls.find((url) => url.pathname.endsWith('/customaudiences')).searchParams.get('fields').split(',');
  assert.equal(audienceFields.includes('rule'), false);
  assert.equal(audienceFields.includes('account_id'), false);
  const creativeFields = calls.find((url) => url.pathname.endsWith('/ads')).searchParams.get('fields');
  assert.match(creativeFields, /^id,updated_time,creative\{/u);
  assert.match(creativeFields, /\}/u);
  const unavailable = new FacebookMarketingSource({ fetcher: async () => Response.json({
    error: { code: 190, message: 'Access expired' },
  }, { status: 400 }) });
  const status = await unavailable.check(config);
  assert.equal(status.status, 'FAILED');
  assert.match(status.message, /Access expired/u);
});

test('Facebook reverse cursors stop paging after reaching saved records', async () => {
  let resumed = false;
  const calls = [];
  const source = new FacebookMarketingSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (!resumed) return Response.json({ data: [{ id: 'saved', updated_time: date(3) }] });
    assert.equal(url.searchParams.has('after'), false);
    return Response.json({ data: [
      { id: 'new', updated_time: date(4) }, { id: 'saved', updated_time: date(3) },
      { id: 'old', updated_time: date(2) },
    ], paging: { cursors: { after: 'unused' } } });
  } });
  const initial = await read(source, 'videos');
  const state = initial.filter((message) => message.type === 'STATE').map((message) => message.state);
  assert.ok(state.length);
  resumed = true;
  const messages = await read(source, 'videos', state);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id),
    ['new', 'saved']);
  assert.equal(calls.length, 2);
});
