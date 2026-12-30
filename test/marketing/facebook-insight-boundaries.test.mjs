import assert from 'node:assert/strict';
import test from 'node:test';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';

const day = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
const config = { account_ids: ['123'], credentials: { access_token: 'fixture' },
  start_date: day(-3), end_date: day(-1) };
async function read(source, configuration, names) {
  const catalog = await source.discover(configuration);
  const streams = names.map((name) => {
    const stream = catalog.streams.find((entry) => entry.name === name);
    assert.ok(stream, name);
    return { stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' };
  });
  const records = [];
  for await (const message of source.read(configuration, { streams })) {
    if (message.type === 'RECORD') records.push(message.record);
  }
  return { records, streams };
}

test('builds custom insight schemas and requests at each reporting level', async () => {
  const requests = [];
  const source = new FacebookMarketingSource({ fetcher: async (input) => {
    requests.push(new URL(input));
    return Response.json({ data: [{ date_start: day(-2), spend: '1' }] });
  } });
  const levels = ['account', 'ad', 'adset', 'campaign'];
  const custom_insights = levels.map((level) => ({
    name: 'custom_' + level, level, fields: ['spend', 'custom_metric'], breakdowns: ['image_asset'],
    action_breakdowns: [], action_report_time: 'conversion', start_date: day(-2), end_date: day(-1),
    time_increment: 2, include_incrementality: true,
  }));
  const { records, streams } = await read(source, { ...config, custom_insights }, custom_insights.map((r) => r.name));
  assert.equal(records.length, 4);
  assert.deepEqual(requests.map((url) => url.searchParams.get('level')).sort(), [...levels].sort());
  for (const url of requests) {
    const query = url.searchParams;
    assert.deepEqual(JSON.parse(query.get('breakdowns')), ['image_asset']);
    assert.equal(query.has('action_breakdowns'), false);
    assert.equal(query.get('action_report_time'), 'conversion');
    assert.equal(query.get('time_increment'), '2');
    assert.ok(query.get('fields').split(',').includes('custom_metric'));
    assert.equal(query.get('fields').split(',').includes('image_asset_id'), false);
    assert.ok(JSON.parse(query.get('action_attribution_windows')).includes('incrementality'));
  }
  for (const { stream } of streams) {
    assert.ok(stream.json_schema.properties.image_asset_id);
    assert.ok(stream.source_defined_primary_key.some(([name]) => name === 'image_asset_id'));
  }
});

test('reports invalid insight settings and incomplete result pages', async () => {
  const source = new FacebookMarketingSource({ fetcher: async () => Response.json({}) });
  for (const [report, error] of [
    [null, /must be an object/], [{ name: '' }, /name is required/],
    [{ name: 'x', fields: [1] }, /fields must be an array/],
    [{ name: 'x', action_report_time: 'other' }, /action_report_time/],
    [{ name: 'x', start_date: day(-1), end_date: day(-2) }, /on or after/],
    [{ name: 'x', end_date: day(1) }, /future/],
    [{ name: 'ads_insights' }, /used more than once/],
  ]) await assert.rejects(async () => source.discover({ ...config, custom_insights: [report] }), error);
  await assert.rejects(read(source, config, ['ads_insights']), /did not return an Insights job or data page/);
  const failed = new FacebookMarketingSource({ fetcher: async () => Response.json({
    report_run_id: 'job', async_status: 'Job Failed',
  }) });
  await assert.rejects(read(failed, config, ['ads_insights']), /job job failed/);
});

test('rejects repeated insight pagination cursors', async () => {
  let calls = 0;
  const source = new FacebookMarketingSource({ fetcher: async () => {
    calls++;
    return Response.json({ data: [], paging: { cursors: { after: 'same' } } });
  } });
  await assert.rejects(read(source, config, ['ads_insights']), /repeated pagination cursor/);
  assert.equal(calls, 2);
});
