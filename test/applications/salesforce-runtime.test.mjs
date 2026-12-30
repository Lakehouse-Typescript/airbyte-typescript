import assert from 'node:assert/strict';
import test from 'node:test';
import { SalesforceSource } from '../../dist/connectors/salesforce.js';

const config = { client_id: 'client', client_secret: 'secret', refresh_token: 'refresh',
  object_names: ['Account'], start_date: '2024-01-01', end_date: '2025-01-01',
  checkpoint_interval: 1, job_poll_interval_ms: 100 };
const fields = [
  { name: 'Id', type: 'id', nillable: false }, { name: 'Name', type: 'string', nillable: true },
  { name: 'SystemModstamp', type: 'datetime', nillable: false },
  { name: 'Active__c', type: 'boolean', nillable: true }, { name: 'Count__c', type: 'int', nillable: true },
  { name: 'Amount__c', type: 'currency', nillable: true },
  { name: 'Hidden__c', type: 'string', accessible: false },
];
const bulkHeader = 'Id,Name,SystemModstamp,Active__c,Count__c,Amount__c';
async function collect(iterator) { const result = []; for await (const value of iterator) result.push(value); return result; }
function fixture(options = {}) {
  const calls = [];
  let tokens = 0;
  const fetcher = async (input, init = {}) => {
    const url = new URL(input);
    const path = url.pathname;
    calls.push({ url, init });
    if (path.endsWith('/oauth2/token')) {
      tokens++;
      assert.equal(init.method, 'POST');
      assert.equal(init.body.get('grant_type'), options.clientCredentials ? 'client_credentials' : 'refresh_token');
      return Response.json({ access_token: 'access-' + tokens, instance_url: 'https://instance.example.com',
        ...(options.rotate ? { refresh_token: 'rotated' } : {}) });
    }
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer access-' + tokens);
    if (options.unauthorized && tokens === 1) return Response.json([{ errorCode: 'INVALID_SESSION_ID', message: 'Expired' }], { status: 401 });
    if (path.endsWith('/limits')) return Response.json({ DailyApiRequests: { Remaining: 100 } });
    if (path.endsWith('/sobjects/')) return Response.json({ sobjects: [
      { name: 'Account', label: 'Account', queryable: true }, { name: 'Hidden', queryable: false }, {}, null,
    ] });
    if (path.endsWith('/Account/describe/')) return Response.json({ name: 'Account', queryable: true, fields: options.fields ?? fields });
    if (path.endsWith('/jobs/query') && init.method === 'POST') {
      const body = JSON.parse(init.body);
      assert.equal(body.operation, 'queryAll');
      if (options.unsupported) return Response.json([{ errorCode: 'INVALID_FIELD', message: 'Invalid field' }], { status: 400 });
      options.onCreate?.();
      if (options.created) return Response.json(options.created);
      return Response.json({ id: 'job-1', state: options.poll ? 'UploadComplete' : 'JobComplete' });
    }
    if (path.endsWith('/jobs/query/job-1') && init.method === 'PATCH') return Response.json({});
    if (path.endsWith('/jobs/query/job-1')) return Response.json({ id: 'job-1', state: 'JobComplete' });
    if (path.endsWith('/jobs/query/job-1/results')) {
      if (options.results) return options.results(url.searchParams.get('locator'));
      if (options.badCsv) return new Response(bulkHeader + '\n1,"unclosed');
      if (url.searchParams.has('locator')) return new Response(
        'Id,Name,SystemModstamp,Active__c,Count__c,Amount__c\n2,User17,2024-03-01T00:00:00Z,false,3,2.5\n',
        { headers: { 'Sforce-Locator': options.repeatLocator ? 'next' : 'null' } });
      return new Response('Id,Name,SystemModstamp,Active__c,Count__c,Amount__c\r\n1,"User01, ""A.""\nL",2024-02-01T00:00:00Z,true,2,1.25\r\n',
        { headers: { 'Sforce-Locator': 'next' } });
    }
    if (path.endsWith('/queryAll') || path.endsWith('/query')) {
      if (options.missingPage) return Response.json({ records: [], done: false });
      return Response.json({ records: [{ attributes: { type: 'Account' }, Id: '1', Name: 'User01',
        SystemModstamp: '2024-02-01T00:00:00Z' }], done: false,
        nextRecordsUrl: options.unsafe ? 'https://evil.example.com/page' : '/services/data/v62.0/query/next' });
    }
    if (path.endsWith('/query/next')) return Response.json({ records: [
      { Id: '2', Name: 'User17', SystemModstamp: '2024-03-01T00:00:00Z' },
    ], done: !options.repeatRest, ...(options.repeatRest ? { nextRecordsUrl: '/services/data/v62.0/query/next' } : {}) });
    throw new Error('Unexpected Salesforce request ' + url);
  };
  return { calls, fetcher, tokens: () => tokens };
}
function configured(catalog, mode = 'incremental') {
  return { streams: [{ stream: catalog.streams[0], sync_mode: mode, destination_sync_mode: 'append' }] };
}

test('Salesforce discovers objects, rotates tokens and reads REST pages with checkpoints', async () => {
  const api = fixture({ rotate: true, unauthorized: true });
  const rotations = [];
  const source = new SalesforceSource({ fetcher: api.fetcher, onRefreshTokenUpdated: (token) => rotations.push(token) });
  const settings = { ...config, use_bulk_api: false };
  assert.equal((await source.check(settings)).status, 'SUCCEEDED');
  assert.deepEqual(rotations, ['rotated']);
  assert.equal(api.tokens(), 2);
  const catalog = await source.discover(settings);
  assert.equal(catalog.streams[0].default_cursor_field[0], 'SystemModstamp');
  assert.equal(catalog.streams[0].json_schema.properties.Amount__c.type[0], 'number');
  assert.equal(catalog.streams[0].json_schema.properties.Hidden__c, undefined);
  const previous = { type: 'STREAM', stream: { stream_descriptor: { name: 'Account' },
    stream_state: { SystemModstamp: '2024-01-15T00:00:00Z' } } };
  const result = await collect(source.read(settings, configured(catalog), [previous]));
  assert.deepEqual(result.filter((entry) => entry.type === 'RECORD').map(({ record }) => record.data.Id), ['1', '2']);
  assert.equal(result[0].type, 'CONTROL');
  assert.equal(result[0].control.connectorConfig.config.refresh_token, 'rotated');
  assert.equal(result.at(-1).state.stream.stream_state.SystemModstamp, '2024-03-01T00:00:00Z');
  const query = api.calls.find(({ url }) => url.pathname.endsWith('/queryAll')).url.searchParams.get('q');
  assert.match(query, /SystemModstamp >= 2024-01-14T23:50:00Z/u);
  assert.match(query, /ORDER BY SystemModstamp ASC/u);
});

test('Salesforce reads paginated Bulk API CSV with typed values', async () => {
  const api = fixture({ poll: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = await source.discover(config);
  const result = await collect(source.read(config, configured(catalog)));
  const rows = result.filter((entry) => entry.type === 'RECORD').map(({ record }) => record.data);
  assert.equal(rows[0].Name, 'User01, "A."\nL');
  assert.equal(rows[0].Active__c, true);
  assert.equal(rows[0].Count__c, 2);
  assert.equal(rows[0].Amount__c, 1.25);
  assert.equal(rows[1].Active__c, false);
  assert.equal(result.at(-1).state.stream.stream_state.SystemModstamp, '2024-03-01T00:00:00Z');
  assert.ok(api.calls.some(({ url }) => url.searchParams.get('locator') === 'next'));
});

test('Salesforce falls back from unsupported Bulk queries and aborts failed jobs', async () => {
  const api = fixture({ unsupported: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = await source.discover(config);
  const result = await collect(source.read(config, configured(catalog, 'full_refresh')));
  assert.equal(result.filter((entry) => entry.type === 'RECORD').length, 2);
  assert.ok(api.calls.some(({ url }) => url.pathname.endsWith('/queryAll')));
  await assert.rejects(collect(source.read({ ...config, force_use_bulk_api: true }, configured(catalog))), /Invalid field/u);
  const broken = fixture({ badCsv: true });
  const failing = new SalesforceSource({ fetcher: broken.fetcher });
  await assert.rejects(collect(failing.read(config, configured(catalog))), /unclosed quoted field/u);
  assert.ok(broken.calls.some(({ url, init }) => url.pathname.endsWith('/job-1') && init.method === 'PATCH'));
});

test('Salesforce validates configuration and rejects unsafe pagination', async () => {
  const api = fixture({ unsafe: true, clientCredentials: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const settings = { ...config, auth_type: 'ClientCredentials', domain_url: 'https://instance.example.com',
    use_bulk_api: false };
  assert.equal((await source.check(settings)).status, 'SUCCEEDED');
  const catalog = await source.discover(settings);
  await assert.rejects(collect(source.read(settings, configured(catalog))), /outside the authenticated instance/u);
  for (const overrides of [{ api_version: 'bad' }, { lookback_window: 'bad' }, { object_names: ['bad;name'] },
    { domain_url: 'http://example.com' }, { start_date: '2025-01-01' }]) {
    assert.equal((await source.check({ ...settings, ...overrides })).status, 'FAILED');
  }
  await assert.rejects(source.discover({ ...settings, object_names: ['Unknown'] }), /unavailable/u);
});

test('Salesforce cleans up failed and aborted Bulk jobs without returning partial results', async () => {
  for (const [created, expected, cleanup] of [
    [{ state: 'JobComplete' }, /did not return a job ID/u, false],
    [{ id: 'job-1', state: 'Failed', errorMessage: 'Query failed' }, /Query failed/u, true],
    [{ id: 'job-1', state: 'Aborted' }, /query was aborted/u, true],
  ]) {
    const api = fixture({ created });
    const source = new SalesforceSource({ fetcher: api.fetcher });
    const catalog = await source.discover(config);
    await assert.rejects(collect(source.read(config, configured(catalog))), expected);
    assert.equal(api.calls.some(({ init }) => init.method === 'PATCH'), cleanup);
    assert.equal(api.calls.some(({ url }) => url.pathname.endsWith('/queryAll')), false);
  }
});

test('Salesforce rejects repeated Bulk result locators and aborts the job', async () => {
  const api = fixture({ repeatLocator: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read(config, configured(catalog))), /repeated result locator/u);
  assert.equal(api.calls.filter(({ url }) => url.pathname.endsWith('/results')).length, 2);
  assert.ok(api.calls.some(({ init }) => init.method === 'PATCH'));
  assert.equal(api.calls.some(({ url }) => url.pathname.endsWith('/queryAll')), false);
});

test('Salesforce aborts a Bulk job when its polling deadline expires', async (t) => {
  const base = Date.now();
  let created = false;
  let reads = 0;
  t.mock.method(Date, 'now', () => !created || reads++ === 0 ? base : base + 60001);
  const api = fixture({ created: { id: 'job-1', state: 'UploadComplete' }, onCreate() { created = true; } });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read({ ...config, job_timeout_minutes: 1 }, configured(catalog))), /query timed out/u);
  assert.ok(api.calls.some(({ init }) => init.method === 'PATCH'));
  assert.equal(api.calls.some(({ url }) => url.pathname.endsWith('/results')), false);
});

test('Salesforce rejects a repeated REST page without looping', async () => {
  const api = fixture({ repeatRest: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = await source.discover(config);
  await assert.rejects(collect(source.read({ ...config, use_bulk_api: false }, configured(catalog))), /repeated pagination path/u);
  assert.equal(api.calls.filter(({ url }) => url.pathname.endsWith('/query/next')).length, 1);
});

test('Salesforce rejects damaged CSV and lossy values before emitting their records or checkpoints', async (t) => {
  const row = '1,Firm,2024-02-01T00:00:00Z,true,2,';
  for (const [label, body, error] of [
    ['currency precision', bulkHeader + '\n' + row + '1234567890123456.78', /number.*precision.*Amount__c/u],
    ['currency underflow', bulkHeader + '\n' + row + '1e-400', /precision/u],
    ['invalid currency', bulkHeader + '\n' + row + 'NaN', /invalid number.*Amount__c/u],
    ['fractional integer', bulkHeader + '\n' + row.replace(',2,', ',2.5,') + '1', /integer.*Count__c/u],
    ['invalid boolean', bulkHeader + '\n' + row.replace('true', 'yes') + '1', /boolean.*Active__c/u],
    ['invalid UTF-8', Buffer.from(bulkHeader + '\n' + row.replace('Firm', 'Fir\xffm') + '1', 'latin1'), /invalid UTF-8/u],
    ['incomplete UTF-8', Buffer.concat([Buffer.from(bulkHeader + '\n' + row), Buffer.of(0xc3)]), /invalid UTF-8/u],
    ['short row', bulkHeader + '\n' + row.slice(0, -1), /5 fields, expected 6/u],
    ['extra column', bulkHeader + '\n' + row + '1,2', /7 fields, expected 6/u],
    ['missing header', '', /no CSV header/u],
    ['duplicate column', bulkHeader.replace('Name', 'Id') + '\n' + row + '1', /duplicate/u],
    ['missing column', bulkHeader.replace(',Amount__c', '') + '\n', /missing field Amount__c/u],
    ['misplaced quote', bulkHeader + '\n' + row.replace('Firm', 'Fir"m') + '1', /unquoted field/u],
    ['trailing text', bulkHeader + '\n' + row.replace('Firm', '"Fir"m') + '1', /closing quote/u],
  ]) {
    await t.test(label, async () => {
      const api = fixture({ results: () => new Response(body) });
      const source = new SalesforceSource({ fetcher: api.fetcher });
      const catalog = configured(await source.discover(config));
      const messages = [];
      await assert.rejects(async () => {
        for await (const message of source.read(config, catalog)) messages.push(message);
      }, error);
      assert.deepEqual(messages, []);
      assert.ok(api.calls.some(({ init }) => init.method === 'PATCH'));
      assert.equal(api.calls.some(({ url }) => url.pathname.endsWith('/queryAll')), false);
    });
  }
});

test('Salesforce verifies a whole Bulk page before checkpointing and resumes from the last verified page', async () => {
  const first = '1,First,2024-02-01T00:00:00Z,true,1,1.25';
  const second = '2,Second,2024-03-01T00:00:00Z,false,2,2.50';
  const third = '3,Third,2024-04-01T00:00:00Z,true,3,3.75';
  let retry = false;
  const api = fixture({ results: (locator) => {
    if (!retry && locator === null) return new Response(bulkHeader + '\n' + first, {
      headers: { 'Sforce-NumberOfRecords': '1', 'Sforce-Locator': 'next' },
    });
    return new Response([bulkHeader, second, ...(retry ? [third] : [])].join('\n'), {
      headers: { 'Sforce-NumberOfRecords': '2', 'Sforce-Locator': 'null' },
    });
  } });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = configured(await source.discover(config));
  catalog.streams[0].stream.namespace = 'crm';
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog)) messages.push(message);
  }, /row count.*was 1, expected 2/u);
  assert.deepEqual(messages.map((message) => message.type), ['RECORD', 'STATE', 'RECORD']);
  const verified = messages[1].state;
  assert.equal(verified.stream.stream_state.SystemModstamp, '2024-02-01T00:00:00Z');
  retry = true;
  const resumed = await collect(source.read(config, catalog, [verified]));
  const post = api.calls.filter(({ init }) => init.method === 'POST' && typeof init.body === 'string').at(-1);
  assert.match(JSON.parse(post.init.body).query, /SystemModstamp >= 2024-01-31T23:50:00Z/u);
  assert.deepEqual(resumed.map((message) => message.type), ['RECORD', 'RECORD', 'STATE']);
  assert.equal(resumed.at(-1).state.sourceStats.recordCount, 2);
  assert.equal(resumed.at(-1).state.stream.stream_state.SystemModstamp, '2024-04-01T00:00:00Z');
});

test('Salesforce supports reordered headers, split UTF-8 and CSV escapes, decimals and nullable fields', async () => {
  const bytes = Buffer.from('\ufeffAmount__c,Name,Active__c,Count__c,Id,SystemModstamp\r\n' +
    '001.2300e+2,"München ""North""\r\nOffice",TRUE,+2,1,2024-02-01T00:00:00Z\r\n' +
    ',Second,,,2,2024-03-01T00:00:00Z');
  const api = fixture({ results: () => new Response(new ReadableStream({
    start(controller) {
      for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
      controller.close();
    },
  })) });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const messages = await collect(source.read(config, configured(await source.discover(config))));
  assert.deepEqual(messages[0].record.data, {
    Amount__c: 123, Name: 'München "North"\r\nOffice', Active__c: true, Count__c: 2, Id: '1',
    SystemModstamp: '2024-02-01T00:00:00Z',
  });
  assert.deepEqual(messages[1].record.data, {
    Amount__c: null, Name: 'Second', Active__c: null, Count__c: null, Id: '2', SystemModstamp: '2024-03-01T00:00:00Z',
  });
  assert.equal(messages[2].state.sourceStats.recordCount, 2);
});

test('Salesforce validates supplied Bulk row counts and accepts a complete empty page', async () => {
  for (const count of ['0', '1.5', '-1', '9007199254740993']) {
    const api = fixture({ results: () => new Response(bulkHeader + '\n1,Firm,2024-02-01T00:00:00Z,true,1,1', {
      headers: { 'Sforce-NumberOfRecords': count },
    }) });
    const source = new SalesforceSource({ fetcher: api.fetcher });
    const catalog = configured(await source.discover(config));
    await assert.rejects(collect(source.read(config, catalog)), /Sforce-NumberOfRecords/u);
  }
  const api = fixture({ results: () => new Response(bulkHeader + '\n', { headers: { 'Sforce-NumberOfRecords': '0' } }) });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const result = await collect(source.read(config, configured(await source.discover(config))));
  assert.deepEqual(result.map((message) => message.type), ['STATE']);
  assert.equal(result[0].state.sourceStats.recordCount, 0);
});

test('Salesforce refuses to advance an incomplete REST page with no continuation', async () => {
  const api = fixture({ missingPage: true });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = configured(await source.discover(config));
  await assert.rejects(collect(source.read({ ...config, use_bulk_api: false }, catalog)), /incomplete page/u);
});

test('Salesforce keeps the saved cursor when a lookback only replays older rows', async () => {
  const previous = { type: 'STREAM', stream: { stream_descriptor: { name: 'Account' },
    stream_state: { SystemModstamp: '2024-02-01T00:10:00Z' } } };
  const api = fixture({ results: () => new Response(bulkHeader + '\n1,Firm,2024-02-01T00:01:00Z,true,1,1') });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = configured(await source.discover(config));
  const result = await collect(source.read(config, catalog, [previous]));
  assert.equal(result[0].record.data.SystemModstamp, '2024-02-01T00:01:00Z');
  assert.equal(result[1].state.stream.stream_state.SystemModstamp, '2024-02-01T00:10:00Z');
});

test('Salesforce ignores a trailing blank line in a single-column Bulk result', async () => {
  const api = fixture({ fields: [fields[0]], results: () => new Response('Id\r\n1\r\n\r\n', {
    headers: { 'Sforce-NumberOfRecords': '1' },
  }) });
  const source = new SalesforceSource({ fetcher: api.fetcher });
  const catalog = configured(await source.discover(config), 'full_refresh');
  const result = await collect(source.read(config, catalog));
  assert.deepEqual(result.map((message) => message.type), ['RECORD', 'STATE']);
  assert.deepEqual(result[0].record.data, { Id: '1' });
});
