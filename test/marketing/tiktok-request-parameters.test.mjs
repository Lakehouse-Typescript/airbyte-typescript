import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { TikTokMarketingSource } from '../../dist/connectors/tiktok-marketing.js';

const config = { credentials: { auth_type: 'oauth2.0', app_id: 'app', secret: 'fixture',
  access_token: 'fixture', advertiser_id: 'adv' }, start_date: '2025-01-01', end_date: '2025-01-02' };
const response = (list = []) => Response.json({ code: '0', data: { list, page_info: { total_page: 1 } } });

async function read(source, configuration, name, mode = 'full_refresh', state = []) {
  const stream = source.discover(configuration).streams.find((entry) => entry.name === name);
  assert.ok(stream, name);
  const records = [];
  for await (const message of source.read(configuration, { streams: [{ stream, sync_mode: mode,
    destination_sync_mode: 'append' }] }, state)) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('builds entity and report requests for each TikTok stream', async () => {
  const calls = [];
  const source = new TikTokMarketingSource({ client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    calls.push(new URL(input));
    return response();
  } }) });
  for (const include_deleted of [false, true]) {
    const configuration = { ...config, include_deleted };
    for (const name of ['advertisers', 'campaigns', 'ad_groups', 'ads', 'audiences']) {
      calls.length = 0;
      await read(source, configuration, name);
      assert.equal(calls.length, name === 'campaigns' ? 3 : 1, name);
      for (const url of calls) {
        const query = url.searchParams;
        assert.equal(query.get('page'), '1');
        if (name === 'advertisers') assert.deepEqual(JSON.parse(query.get('advertiser_ids')), ['adv']);
        else assert.equal(query.get('advertiser_id'), 'adv');
        const filtering = query.has('filtering') ? JSON.parse(query.get('filtering')) : undefined;
        if (name === 'campaigns') {
          assert.equal(Boolean(filtering.secondary_status), include_deleted);
          assert.ok(filtering.buying_types.length);
        } else if (include_deleted && (name === 'ad_groups' || name === 'ads')) {
          assert.equal(filtering.secondary_status, name === 'ads' ? 'AD_STATUS_ALL' : 'ADGROUP_STATUS_ALL');
        } else assert.equal(filtering, undefined);
      }
    }
    for (const [name, level, granularity, country] of [
      ['ads_reports_hourly', 'ad', 'hourly', false], ['ads_reports_daily', 'ad', 'daily', false],
      ['ads_reports_lifetime', 'ad', 'lifetime', false],
      ['advertisers_reports_daily', 'advertiser', 'daily', false],
      ['advertisers_reports_hourly', 'advertiser', 'hourly', false],
      ['advertisers_reports_lifetime', 'advertiser', 'lifetime', false],
      ['ad_groups_reports_daily', 'adgroup', 'daily', false],
      ['ad_groups_reports_hourly', 'adgroup', 'hourly', false],
      ['ad_groups_reports_lifetime', 'adgroup', 'lifetime', false],
      ['ad_groups_reports_by_country_daily', 'adgroup', 'daily', true],
      ['ad_groups_reports_by_country_hourly', 'adgroup', 'hourly', true],
    ]) {
      calls.length = 0;
      await read(source, configuration, name);
      assert.equal(calls.length, granularity === 'hourly' ? 2 : 1, name);
      for (const url of calls) {
        const query = url.searchParams;
        const id = level === 'advertiser' ? 'advertiser_id' : level === 'adgroup' ? 'adgroup_id' : 'ad_id';
        const time = granularity === 'hourly' ? 'stat_time_hour' : 'stat_time_day';
        assert.equal(query.get('data_level'), 'AUCTION_' + level.toUpperCase());
        assert.deepEqual(JSON.parse(query.get('dimensions')), granularity === 'lifetime'
          ? [id] : country ? [id, time, 'country_code'] : [id, time]);
        assert.equal(query.get('query_lifetime'), granularity === 'lifetime' ? 'true' : null);
        assert.equal(query.has('filtering'), include_deleted && level !== 'advertiser');
        if (granularity !== 'lifetime') {
          assert.ok(query.get('start_date') >= configuration.start_date);
          assert.ok(query.get('end_date') <= configuration.end_date);
        }
      }
    }
  }
});

test('retries advertiser discovery after failure and preserves unparseable dimensions', async () => {
  const configuration = structuredClone(config);
  delete configuration.credentials.advertiser_id;
  let discoveries = 0;
  const source = new TikTokMarketingSource({ client: new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    if (new URL(input).pathname.endsWith('/oauth2/advertiser/get/')) {
      discoveries++;
      return discoveries === 1 ? Response.json({ code: 40001, message: 'unavailable' }) : response([{ advertiser_id: 'adv' }]);
    }
    return response([{ ad_id: 'a', dimensions: 'unparsed', metrics: { spend: '-' } }]);
  } }) });
  await assert.rejects(read(source, configuration, 'ads'), /permission error/);
  const [record] = await read(source, configuration, 'ads');
  assert.equal(discoveries, 2);
  assert.equal(record.dimensions, 'unparsed');
  assert.equal(record.metrics.spend, null);
});
