import assert from 'node:assert/strict';
import test from 'node:test';
import { FacebookMarketingSource } from '../../dist/connectors/facebook-marketing.js';

const day = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
const config = { account_ids: ['123', '456'], credentials: { access_token: 'token' }, api_version: 'v20.0',
  start_date: day(-2), end_date: day(-1), page_size: 2, ad_statuses: ['ACTIVE'] };
async function read(source, configuration, name, mode = 'full_refresh', states = []) {
  const catalog = await source.discover(configuration);
  const stream = catalog.streams.find((s) => s.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(configuration, { streams: [{
    stream, sync_mode: mode, destination_sync_mode: 'append',
  }] }, states)) messages.push(message);
  return messages;
}
const rows = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);

test('Facebook reads account objects, paginated ads, creatives and reverse cursors', async () => {
  const calls = [];
  const source = new FacebookMarketingSource({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    calls.push(parsed);
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer token');
    const path = parsed.pathname;
    if (/\/act_\d+$/u.test(path)) return Response.json({ id: path.split('/').at(-1) });
    if (path.endsWith('/ads')) {
      if (parsed.searchParams.has('after')) return Response.json({ data: [{ id: 'ad2', updated_time: day(-1) }] });
      return Response.json({ data: [{ id: 'ad1', updated_time: day(-2), creative: { id: 'creative' } }],
        paging: { cursors: { after: 'next' } } });
    }
    if (path.endsWith('/advideos')) return Response.json({ data: [{ id: 'video', updated_time: day(-1) }] });
    throw new Error('Unexpected ' + path);
  } });
  assert.deepEqual(rows(await read(source, config, 'ad_account')).map((r) => r.account_id).sort(), ['123', '456']);
  const ads = rows(await read(source, config, 'ads', 'incremental'));
  assert.equal(ads.length, 4);
  assert.deepEqual([...new Set(ads.map((r) => r.account_id))].sort(), ['123', '456']);
  const request = calls.find((url) => url.pathname.endsWith('/ads') && !url.searchParams.has('after'));
  assert.ok(JSON.parse(request.searchParams.get('filtering')).some((filter) => filter.operator === 'IN'));
  const creatives = rows(await read(source, config, 'ad_creatives_from_ads'));
  assert.deepEqual(creatives.map((r) => r.id).sort(), ['creative', 'creative']);
  assert.equal(rows(await read(source, config, 'videos', 'incremental')).length, 2);
});

test('Facebook Insights handles asynchronous jobs and paginated results', async () => {
  const calls = [];
  const source = new FacebookMarketingSource({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    calls.push(parsed);
    assert.equal(init.redirect, 'error');
    if (parsed.pathname.endsWith('/act_123/insights')) return Response.json({ report_run_id: 'run' });
    if (parsed.pathname.endsWith('/run')) return Response.json({ async_status: 'Job Completed' });
    if (parsed.pathname.endsWith('/run/insights')) return parsed.searchParams.has('after')
      ? Response.json({ data: [{ ad_id: 'b', date_start: day(-1) }] })
      : Response.json({ data: [{ ad_id: 'a', date_start: day(-2) }], paging: { cursors: { after: 'next' } } });
    throw new Error('Unexpected ' + parsed);
  } });
  const single = { ...config, account_ids: ['123'], include_incrementality: true, include_engaged_view: true };
  const result = rows(await read(source, single, 'ads_insights', 'incremental'));
  assert.deepEqual(result.map((r) => r.ad_id), ['a', 'b']);
  assert.ok(result.every((r) => r.account_id === '123'));
  const initial = calls[0];
  assert.equal(initial.searchParams.get('async'), 'true');
  assert.deepEqual(JSON.parse(initial.searchParams.get('time_range')), { since: day(-2), until: day(-1) });
  assert.ok(JSON.parse(initial.searchParams.get('action_attribution_windows')).includes('incrementality'));
  assert.ok(calls.some((url) => url.searchParams.get('after') === 'next'));
});

test('Facebook custom insights accept direct pages and validate settings', async () => {
  const source = new FacebookMarketingSource({ fetcher: async () => Response.json({
    data: [{ adset_id: 'set', date_start: day(-2) }],
  }) });
  const custom = { ...config, account_ids: ['123'], custom_insights: [{ name: 'custom_report', level: 'adset',
    fields: ['adset_id', 'date_start'], breakdowns: ['country'], action_breakdowns: ['action_type'],
    start_date: day(-2), end_date: day(-1), time_increment: 1 }] };
  assert.equal(rows(await read(source, custom, 'custom_report'))[0].adset_id, 'set');
  for (const invalid of [{ account_ids: [] }, { api_version: 'bad' }, { page_size: 0 },
    { start_date: 'invalid' }, { end_date: day(1) }, { custom_insights: [{ name: 'bad', level: 'other' }] }]) {
    await assert.rejects(async () => source.discover({ ...config, ...invalid }));
  }
  const failed = new FacebookMarketingSource({ fetcher: async () => Response.json({ error: { code: 190, message: 'Expired' } },
    { status: 400 }) });
  await assert.rejects(read(failed, { ...config, account_ids: ['123'] }, 'ads_insights'), /Expired/u);
});
