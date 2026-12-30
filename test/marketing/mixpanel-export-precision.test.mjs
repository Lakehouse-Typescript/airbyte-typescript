import assert from 'node:assert/strict';
import test from 'node:test';
import { MixpanelSource } from '../../dist/connectors/mixpanel.js';
import { ExportJsonlDecoder } from '../../dist/connectors/mixpanel/source_mixpanel/components.js';

test('Mixpanel exports preserve numbers and recover split JSON objects', async () => {
  const decoder = new ExportJsonlDecoder({});
  const input = '{"event":"view",\r\n"properties":{"id":"9007199254740993","amount":1.2300}}\r\n\n{"event":"click"}';
  assert.deepEqual(await decoder.decode(new Response(input)), [
    { event: 'view', properties: { id: '9007199254740993', amount: 1.23 } }, { event: 'click' },
  ]);
});

test('Mixpanel exports reject incomplete, malformed, and lossy data', async () => {
  const decoder = new ExportJsonlDecoder({});
  for (const [input, expected] of [
    ['{"event":"view"}\nterminated early\n', /terminated early.*date_window_size/iu],
    ['{"event":"view"}\n{broken\n{"event":"click"}', /invalid JSON at line 2/iu],
    ['{"event":"view"}\n{"event":', /invalid JSON at line 2/iu],
    ['{"id":123\n45}', /invalid JSON at line 1/iu],
    ['{"event":"hello\nworld"}', /invalid JSON at line 1/iu],
    ['{"id":9007199254740993}', /number.*precision/iu],
    [Buffer.from([0x7b, 0x22, 0x78, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]), /invalid UTF-8/iu],
  ]) await assert.rejects(decoder.decode(new Response(input)), expected);
});

test('Mixpanel does not checkpoint a truncated export', async () => {
  const originalNow = Date.now;
  let now = originalNow();
  Date.now = () => now;
  const source = new MixpanelSource({ fetcher: async (input) => {
    now += 61_000;
    const url = new URL(input);
    if (url.pathname.endsWith('/export')) return new Response('{"event":"view"}\nterminated early\n');
    return Response.json({ results: {} });
  } });
  const config = { region: 'US', project_timezone: 'UTC', credentials: { option_title: 'Project Secret', api_secret: 'local' },
    start_date: '2024-01-01', end_date: '2024-01-01', date_window_size: 1 };
  const messages = [];
  try {
    const catalog = await source.discover(config);
    const stream = catalog.streams.find((entry) => entry.name === 'export');
    await assert.rejects(async () => {
      for await (const message of await source.read(config, { streams: [{
        stream, sync_mode: 'incremental', destination_sync_mode: 'append',
      }] })) messages.push(message);
    }, /terminated early/iu);
    assert.deepEqual(messages, []);
  } finally {
    Date.now = originalNow;
  }
});

test('Mixpanel normalizes legacy and service account credentials across the source lifecycle', async (t) => {
  for (const entry of [
    {
      name: 'project secret',
      config: { region: 'US', project_timezone: 'UTC', api_secret: 'fixture', project_id: 42,
        start_date: '2026-12-16T00:00:00Z', end_date: '2026-12-16' },
      host: 'mixpanel.com', path: '/api/query/annotations', auth: 'Basic Zml4dHVyZQ==',
      project: null,
    },
    {
      name: 'service account',
      config: { region: 'EU', project_timezone: 'UTC',
        credentials: { username: 'user', secret: 'fixture', project_id: 42 },
        start_date: '2026-12-16', end_date: '2026-12-16' },
      host: 'eu.mixpanel.com', path: '/api/app/projects/42/annotations', auth: 'Basic dXNlcjpmaXh0dXJl',
      project: '42',
    },
  ]) {
    await t.test(entry.name, async (t) => {
      const original = structuredClone(entry.config);
      let now = Date.now();
      t.mock.method(Date, 'now', () => now);
      const requests = [];
      const source = new MixpanelSource({ fetcher: async (input, init) => {
        // Each response advances the rate-limit window.
        now += 61_000;
        const url = new URL(input);
        requests.push({ url, auth: new Headers(init?.headers).get('authorization') });
        assert.equal(url.hostname, entry.host);
        assert.ok(requests.length < 30);
        if (url.pathname.endsWith('engage/properties')) return Response.json({ results: {} });
        if (url.pathname.endsWith('annotations')) {
          const annotations = [{ id: 1, description: 'Release' }];
          return Response.json({ annotations, results: annotations });
        }
        if (url.pathname.endsWith('events/properties/top')) return Response.json({});
        return Response.json([]);
      } });
      assert.ok((await source.spec()).connectionSpecification);
      const catalog = await source.discover(entry.config);
      assert.equal((await source.check(entry.config)).status, 'SUCCEEDED');
      const stream = catalog.streams.find((item) => item.name === 'annotations');
      assert.ok(stream);
      const messages = [];
      for await (const message of await source.read(entry.config, { streams: [
        { stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
      ] })) messages.push(message);
      assert.deepEqual(messages.find((message) => message.type === 'RECORD')?.record.data,
        { id: 1, description: 'Release' });
      const schemaRequest = requests.find((request) => request.url.pathname.endsWith('engage/properties'));
      assert.equal(schemaRequest?.url.searchParams.get('project_id'), entry.project);
      assert.ok(requests.some((request) => request.url.pathname === entry.path && request.auth === entry.auth));
      assert.deepEqual(entry.config, original);
    });
  }
});

test('Mixpanel validates configuration before making requests', async () => {
  const source = new MixpanelSource({ fetcher: async () => { throw new Error('Unexpected request'); } });
  for (const [config, expected] of [
    [{ region: 'APAC' }, /region/u],
    [{ project_timezone: '' }, /project_timezone/u],
    [{ project_timezone: 'Invalid/Zone' }, /project_timezone/u],
    [{ start_date: 123 }, /start_date/u],
    [{ start_date: '2026-02-30' }, /start_date/u],
    [{ start_date: '2026-02-30T00:00:00Z' }, /start_date/u],
    [{ end_date: '2026-12-16T24:00:00Z' }, /end_date/u],
    [{ end_date: 'yesterday' }, /end_date/u],
    [{ select_properties_by_default: 'yes' }, /select_properties_by_default/u],
    [{ attribution_window: -1 }, /attribution_window/u],
    [{ export_lookback_window: 1.5 }, /export_lookback_window/u],
    [{ date_window_size: 0 }, /date_window_size/u],
    [{ page_size: 0 }, /page_size/u],
    [{ num_workers: 26 }, /num_workers/u],
  ]) await assert.rejects(source.discover(config), expected);
});
