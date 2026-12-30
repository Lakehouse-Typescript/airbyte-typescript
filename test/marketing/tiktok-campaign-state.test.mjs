import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { TikTokMarketingSource } from '../../dist/connectors/tiktok-marketing.js';

test('replays legacy campaign state and tracks buying types independently', async () => {
  const types = ['AUCTION', 'RESERVATION_TOP_VIEW', 'RESERVATION_REACH_FREQUENCY'];
  const dates = ['2025-01-03 00:00:00', '2025-01-02 00:00:00', '2025-01-01 00:00:00'];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const query = new URL(url).searchParams;
    const type = JSON.parse(query.get('filtering')).buying_types[0];
    const index = types.indexOf(type);
    assert.notEqual(index, -1);
    return Response.json({ code: 0, data: { list: [
      { campaign_id: `${type}-old`, modify_time: '2024-12-01 00:00:00' },
      { campaign_id: type, modify_time: dates[index] },
    ], page_info: { total_page: 1 } } });
  } });
  const source = new TikTokMarketingSource({ client });
  const config = { credentials: { auth_type: 'oauth2.0', app_id: 'app', secret: 'secret',
    access_token: 'token', advertiser_id: 'advertiser' } };
  const stream = source.discover(config).streams.find((item) => item.name === 'campaigns');
  const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  let state = { type: 'STREAM', stream: { stream_descriptor: { name: 'campaigns' }, stream_state: {
    use_global_cursor: false, states: [{ partition: { advertiser_id: 'advertiser' },
      cursor: { modify_time: '2026-01-01 00:00:00' } }],
  } } };
  const run = async () => {
    const ids = [];
    for await (const message of source.read(config, catalog, [state])) {
      if (message.type === 'RECORD') ids.push(message.record.data.campaign_id);
      if (message.type === 'STATE') state = message.state;
    }
    return ids;
  };
  assert.equal((await run()).length, 6);
  assert.deepEqual(state.stream.stream_state.states.map(({ partition }) => partition.buying_type), types);
  assert.deepEqual(state.stream.stream_state.states.map(({ cursor }) => cursor.modify_time), dates);
  assert.deepEqual(await run(), types);
});
