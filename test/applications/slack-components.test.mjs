import assert from 'node:assert/strict';
import test from 'node:test';
import { ChannelMembersExtractor, ChannelsRetriever, MessagesAndThreadsHttpRequester }
  from '../../dist/connectors/slack/components.js';

const credentials = { option_title: 'Default OAuth2.0 authorization', access_token: 'token' };
const channel = (id, name, extra = {}) => ({ id, name, ...extra });

test('Slack extracts members and joins only selected available channels', async () => {
  const extractor = new ChannelMembersExtractor();
  assert.deepEqual(extractor.extractRecords(null), []);
  assert.deepEqual(extractor.extractRecords({ members: ['a', 1, 'b', null] }), [{ member_id: 'a' }, { member_id: 'b' }]);
  const calls = [];
  const client = { async send(url, init) {
    calls.push({ url, init });
    return Response.json({ ok: true });
  } };
  const retriever = new ChannelsRetriever({ client, parameters: { partitioned: true } });
  const records = [channel('1', 'joined', { is_member: true }), channel('2', 'new'),
    channel('3', 'archived', { is_archived: true }), channel('4', 'excluded'), channel(null, 'no-id')];
  const context = { configuration: { credentials, channel_filter: ['joined', 'new', 'archived', 'no-id'],
    join_channels: true }, signal: new AbortController().signal };
  assert.deepEqual((await retriever.filterRecords(records, context)).map((entry) => entry.name), ['joined', 'new', 'no-id']);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'https://slack.com/api/conversations.join');
  assert.equal(new Headers(calls[0].init.headers).get('authorization'), 'Bearer token');
  assert.equal(calls[0].init.body.get('channel'), '2');
  assert.equal(calls[0].init.signal, context.signal);
  const noJoin = await retriever.filterRecords(records, { configuration: { channel_filter: ['joined'] } });
  assert.deepEqual(noJoin, [records[0]]);
  const missing = new ChannelsRetriever({ client: { async send() {
    return Response.json({ ok: false, error: 'missing_scope', needed: 'channels:join' });
  } }, parameters: {} });
  await assert.rejects(missing.filterRecords([records[1]], context), /channels:join/u);
  await assert.rejects(new ChannelsRetriever({ parameters: {} }).filterRecords(records, context), /HTTP client/u);
  await assert.rejects(retriever.filterRecords(records, { configuration: { join_channels: true } }), /credentials/u);
  await assert.rejects(retriever.filterRecords(records, { configuration: { join_channels: true,
    credentials: {} } }), /access_token/u);
});

test('Slack message budgets recover after successful requests and cancel waits', async () => {
  let budget;
  const client = { setApiBudget(configuration, value) { budget = value; assert.equal(configuration.credentials, credentials); } };
  const configuration = { credentials };
  const requester = new MessagesAndThreadsHttpRequester({ client, configuration, parameters: {} });
  assert.equal(requester.getUrl({ streamName: 'threads' }), 'https://slack.com/api/conversations.replies');
  assert.equal(requester.getUrl({ streamName: 'channel_messages' }), 'https://slack.com/api/conversations.history');
  assert.throws(() => requester.getUrl({ streamName: 'users' }), /does not support/u);
  const url = 'https://slack.com/api/conversations.history';
  await budget.acquireCall(url, {});
  await budget.updateFromResponse(url, {}, new Response('', { status: 429 }));
  const controller = new AbortController();
  const pending = budget.acquireCall(url, {}, controller.signal);
  await Promise.resolve();
  controller.abort(new Error('cancelled'));
  await assert.rejects(pending, /cancelled/u);
  await budget.updateFromResponse(url, {}, Response.json({ ok: false }));
  for (let i = 0; i < 5; i++) await budget.updateFromResponse(url, {}, Response.json({ ok: true }));
  await budget.acquireCall(url, {});
  await budget.updateFromResponse('not a URL', {}, new Response('', { status: 429 }));
  await budget.acquireCall('https://slack.com/api/users.list', {});
});
