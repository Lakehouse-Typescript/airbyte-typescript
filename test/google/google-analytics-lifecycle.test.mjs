import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleAnalyticsDataApiSource } from '../../dist/connectors/google-analytics-data-api.js';

test('Google Analytics discovers and reads a custom report through OAuth', { timeout: 180000 }, async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-17T12:00:00Z') });
  const calls = [];
  const source = new GoogleAnalyticsDataApiSource({ fetcher: async (input, init) => {
    const url = String(input);
    calls.push({ url, method: init?.method, authorization: new Headers(init?.headers).get('authorization') });
    if (url.endsWith('/token')) return Response.json({ access_token: 'fixture-token', expires_in: 3600 });
    if (url.endsWith('/metadata')) return Response.json({
      metrics: [{ apiName: 'active1DayUsers', type: 'TYPE_INTEGER' }],
      dimensions: [{ apiName: 'date', type: 'TYPE_DIMENSION' }],
    });
    if (url.endsWith(':runReport')) return Response.json({
      dimensionHeaders: [{ name: 'date' }], metricHeaders: [{ name: 'active1DayUsers' }],
      rows: [{ dimensionValues: [{ value: '20261216' }], metricValues: [{ value: '7' }] }], rowCount: 1,
    });
    assert.fail('Unexpected request ' + url);
  } });
  const config = { property_ids: ['1'], start_date: '2026-12-16',
    custom_reports_array: [{ name: 'Daily', dimensions: ['date'], metrics: ['active1DayUsers'] }],
    credentials: { auth_type: 'Client', client_id: 'fixture', client_secret: 'fixture', refresh_token: 'fixture' } };
  assert.ok((await source.spec()).connectionSpecification.properties);
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const stream = (await source.discover(config)).streams.find((entry) => entry.name === 'Daily');
  assert.ok(stream);
  const messages = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] })) messages.push(message);
  const rows = messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
  assert.ok(rows.length > 0);
  for (const row of rows) {
    assert.equal(row.date, '20261216');
    assert.equal(row.active1DayUsers, 7);
    assert.equal(row.property_id, '1');
  }
  assert.ok(messages.some((message) => message.type === 'STATE'));
  assert.ok(calls.some((call) => call.url.endsWith('/token') && call.method === 'POST'));
  const reports = calls.filter((call) => call.url.endsWith(':runReport'));
  assert.ok(reports.length > 0);
  assert.ok(reports.every((call) => call.method === 'POST' && call.authorization === 'Bearer fixture-token'));
});
