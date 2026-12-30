import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleAdsSource } from '../../dist/connectors/google-ads.js';

const customer = '1234567890';
const credentials = { auth_type: 'AccessToken', access_token: 'token' };
const configuration = { credentials, customer_id: customer };
const timestamp = (offset = 0) => new Date(Date.now() + offset * 1000).toISOString().slice(0, 19).replace('T', ' ');
const records = (messages) => messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);

async function collect(messages) {
  const result = [];
  for await (const message of messages) result.push(message);
  return result;
}

function fixture(handle) {
  const queries = [];
  const source = new GoogleAdsSource({ fetcher: async (_url, init) => {
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer token');
    const { query } = JSON.parse(init.body);
    queries.push(query);
    if (query.includes('FROM customer LIMIT 1')) {
      return Response.json({ results: [{ customer: { id: customer, timeZone: 'UTC', manager: false } }] });
    }
    return Response.json({ results: await handle(query) });
  } });
  return { source, queries };
}

function incremental(source, name, state = [{ type: 'LEGACY', data: {
  customer_change_timestamps: { [customer]: timestamp(-3600) },
} }]) {
  const stream = source.discover(configuration).streams.find((entry) => entry.name === name);
  assert.ok(stream);
  return collect(source.read(configuration, { streams: [{ stream, sync_mode: 'incremental' }] }, state));
}

function change(field, name, status, seconds, extra = {}) {
  return { changeStatus: { [field]: name, resourceStatus: status, lastChangeDateTime: timestamp(seconds), ...extra } };
}

test('Google Ads resolves removed ad group criteria and keeps the latest change per resource', async () => {
  const present = `customers/${customer}/adGroupCriteria/12~34`;
  const removed = `customers/${customer}/adGroupCriteria/12~35`;
  const direct = `customers/${customer}/adGroupCriteria/13~36`;
  const { source, queries } = fixture((query) => {
    if (query.includes('FROM change_status')) return [
      change('adGroupCriterion', present, 'REMOVED', -500),
      change('adGroupCriterion', present, 'UPDATED', -400),
      change('adGroupCriterion', present, 'REMOVED', -600),
      change('adGroupCriterion', removed, 'REMOVED', -400),
      change('adGroupCriterion', direct, 'REMOVED', -400, { campaign: `customers/${customer}/campaigns/99` }),
      change('adGroupCriterion', `customers/0000000000/adGroupCriteria/1~2`, 'REMOVED', -400),
      change('adGroupCriterion', 'invalid', 'REMOVED', -400),
    ];
    if (query.includes('FROM ad_group_criterion')) return [
      { adGroupCriterion: { resourceName: present, status: 'ENABLED' } },
      { adGroupCriterion: { resourceName: 'unexpected' } }, {},
    ];
    if (query.includes('FROM ad_group ')) return [{ adGroup: { id: '12' }, campaign: { id: '90' } }];
    assert.fail(query);
  });
  const messages = await incremental(source, 'ad_group_criterion');
  const rows = records(messages);
  assert.equal(rows.length, 3);
  assert.equal(rows[0]._ab_cdc_deleted_at, null);
  assert.deepEqual(rows[1].campaign, { id: '90' });
  assert.deepEqual(rows[1].adGroup, { id: '12' });
  assert.equal(rows[1].adGroupCriterion.criterionId, '35');
  assert.equal(rows[1].adGroupCriterion.status, 'REMOVED');
  assert.ok(rows[1]._ab_cdc_deleted_at);
  assert.deepEqual(rows[2].campaign, { id: '99' });
  assert.ok(queries.some((query) => query.includes('ad_group.id IN (12, 13)')));
  assert.ok(messages.at(-1).state.stream.stream_state.customer_change_timestamps[customer]);
});

test('Google Ads emits campaign tombstones and handles listing group removals', async () => {
  for (const [name, field, resource] of [
    ['campaign_criterion', 'campaignCriterion', `customers/${customer}/campaignCriteria/7~8`],
    ['ad_listing_group_criterion', 'adGroupCriterion', `customers/${customer}/adGroupCriteria/7~8`],
  ]) {
    const { source, queries } = fixture((query) => query.includes('FROM change_status')
      ? [change(field, resource, 'REMOVED', -400)] : []);
    const rows = records(await incremental(source, name));
    if (name === 'campaign_criterion') {
      assert.equal(rows.length, 1);
      assert.deepEqual(rows[0].campaign, { id: '7' });
      assert.equal(rows[0].campaignCriterion.criterionId, '8');
      assert.ok(rows[0]._ab_cdc_deleted_at);
    } else {
      assert.deepEqual(rows, []);
      assert.ok(!queries.some((query) => query.includes('FROM ad_group ')));
    }
  }
});

test('Google Ads refuses to checkpoint removals without a campaign', async () => {
  const resource = `customers/${customer}/adGroupCriteria/12~34`;
  const { source } = fixture((query) => query.includes('FROM change_status')
    ? [change('adGroupCriterion', resource, 'REMOVED', -400)] : []);
  await assert.rejects(incremental(source, 'ad_group_criterion'), /could not resolve the campaign/u);
});

test('Google Ads splits saturated change windows and fails when a second is saturated', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-05-20T12:00:00Z') });
  let saturated = true;
  const { source, queries } = fixture((query) => {
    if (query.includes('FROM change_status') && saturated) {
      saturated = false;
      return Array.from({ length: 10_000 }, () => ({}));
    }
    return [];
  });
  const state = [{ type: 'LEGACY', data: { customer_change_timestamps: { [customer]: timestamp(-3600) } } }];
  await incremental(source, 'campaign_criterion', state);
  const windows = queries.filter((query) => query.includes('FROM change_status')).map((query) => {
    const match = query.match(/last_change_date_time >= '([^']+)' AND change_status\.last_change_date_time <= '([^']+)'/u);
    assert.ok(match, query);
    return [match[1], match[2]];
  });
  assert.equal(windows.length, 3);
  assert.equal(windows[1][0], windows[0][0]);
  assert.equal(windows[2][1], windows[0][1]);
  assert.equal(Date.parse(windows[2][0].replace(' ', 'T') + 'Z') - Date.parse(windows[1][1].replace(' ', 'T') + 'Z'), 1000);

  const alwaysSaturated = fixture(() => Array.from({ length: 10_000 }, () => ({}))).source;
  const shortState = [{ type: 'LEGACY', data: { customer_change_timestamps: { [customer]: timestamp(-1) } } }];
  await assert.rejects(incremental(alwaysSaturated, 'campaign_criterion', shortState), /within one second/u);
});

test('Google Ads restores scoped change state and rejects invalid or expired cursors', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-05-20T12:00:00Z') });
  const { source, queries } = fixture(() => []);
  const streamState = (value, namespace) => ({
    stream_descriptor: { name: 'campaign_criterion', ...(namespace ? { namespace } : {}) },
    stream_state: { customer_change_timestamps: { [customer]: value, ignored: 123 } },
  });
  const state = [
    { type: 'GLOBAL', global: { stream_states: [streamState(timestamp(-3600)), streamState(timestamp(-7200), 'other')] } },
    { type: 'STREAM', stream: streamState(timestamp(-1800), 'other') },
  ];
  const messages = await incremental(source, 'campaign_criterion', state);
  assert.equal(messages.at(-1).state.stream.stream_state.customer_change_timestamps.ignored, undefined);
  assert.ok(queries.some((query) => query.includes('FROM change_status')));
  await assert.rejects(incremental(source, 'campaign_criterion', [
    { type: 'LEGACY', data: { customer_change_timestamps: { [customer]: 'invalid' } } },
  ]), /invalid timestamp/u);
  await assert.rejects(incremental(source, 'campaign_criterion', [
    { type: 'LEGACY', data: { customer_change_timestamps: { [customer]: timestamp(-91 * 86400) } } },
  ]), /retention window/u);
});
