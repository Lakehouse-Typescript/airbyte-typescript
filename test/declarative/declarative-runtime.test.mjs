import assert from 'node:assert/strict';
import { generateKeyPairSync, verify } from 'node:crypto';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';
import { renderJinjaValue } from '../../dist/connectors/jinja.js';
import { loadConnector } from '../../dist/runtime/load-connector.js';
import { assertAirbyteMessage } from '../../dist/protocol/messages.js';

test('renders block templates with scoped variables and loop metadata', () => {
  const template = "{% set ns = namespace(cursor='') %}{% for x in values if x != 'skip' %}{% set ns.cursor = x %}{{ x }}{% if not loop.last %},{% endif %}{% endfor %}/{{ ns.cursor }}";
  assert.equal(renderJinjaValue(template, { values: ['a', 'skip', 'b'] }), 'a,b/b');
  assert.equal(renderJinjaValue("{% if enabled %}yes{% elif other %}other{% else %}no{% endif %}", { enabled: false, other: true }), 'other');
  assert.equal(renderJinjaValue("{% raw %}{{ later }}{% endraw %} {{ '{{ another }}' }}", {}), '{{ later }} {{ another }}');
  assert.equal(renderJinjaValue("{{ '%r' | format('path/items') }}", {}), "'path/items'");
  assert.deepEqual(renderJinjaValue("{{ {'outer': {'inner': ['value']}}}}", {}), { outer: { inner: ['value'] } });
  assert.throws(() => renderJinjaValue('{% if true %}open', {}), /Unclosed manifest if/u);
});

test('discovers Airtable tables and their field schemas', async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    if (path.endsWith('/meta/bases')) return Response.json({ bases: [{ id: 'app123', name: 'Base', permissionLevel: 'owner' }] });
    if (path.endsWith('/meta/bases/app123/tables')) return Response.json({ tables: [{
      id: 'tbl123', name: 'Table', fields: [{ id: 'fld123', name: 'Title', type: 'singleLineText' }],
    }] });
    throw new Error(`Unexpected fixture request ${path}`);
  };
  try {
    const catalog = await (await loadConnector('airtable', 'source')).discover({ credentials: { auth_method: 'api_key', api_key: 'local' } });
    assertAirbyteMessage({ type: 'CATALOG', catalog });
    const table = catalog.streams.find((stream) => stream.name === 'base/table/tbl123');
    assert.deepEqual(table.json_schema.properties.title.type, ['null', 'string']);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('discovers Mixpanel schemas with the configured request budget', async () => {
  const originalFetch = globalThis.fetch;
  const originalNow = Date.now;
  let now = originalNow();
  Date.now = () => now;
  globalThis.fetch = async () => {
    now += 61_000;
    return Response.json({ results: {} });
  };
  try {
    const catalog = await (await loadConnector('mixpanel', 'source')).discover({
      region: 'US', credentials: { option_title: 'Project Secret', api_secret: 'local' },
    });
    assertAirbyteMessage({ type: 'CATALOG', catalog });
    assert.equal(catalog.streams.length, 6);
  } finally {
    Date.now = originalNow;
    globalThis.fetch = originalFetch;
  }
});

test('resolves inherited parameters when a request has its partition', async () => {
  const urls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    urls.push(String(url));
    return Response.json({ rows: [{ id: 1 }] });
  } });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{
      type: 'DeclarativeStream', $parameters: { name: 'items', path: 'groups/{{ stream_slice.group }}', field: 'rows' },
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: {
        type: 'SimpleRetriever',
        requester: { type: 'HttpRequester', url_base: 'https://example.com/', path: "{{ parameters['path'] }}" },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ["{{ parameters['field'] }}"] } },
        partition_router: { type: 'ListPartitionRouter', cursor_field: 'group', values: ['one', 'two'] },
      },
    }],
  }, { client });
  const catalog = await source.discover({});
  assert.equal(catalog.streams[0].name, 'items');
  const messages = [];
  for await (const message of await source.read({}, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) messages.push(message);
  assert.deepEqual(urls, ['https://example.com/groups/one', 'https://example.com/groups/two']);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data), [{ id: 1 }, { id: 1 }]);
});

test('discovers declarative built-ins with their required auth selections', async () => {
  for (const [name, config, count] of [
    ['slack', { credentials: { option_title: 'API Token Credentials', api_token: 'local' } }, 5],
    ['notion', {}, 5], ['posthog', {}, 7], ['amplitude', {}, 6], ['intercom', {}, 13],
    ['linear', { credentials: { auth_type: 'API Key', api_key: 'local' } }, 20],
    ['asana', { credentials: { option_title: 'PAT Credentials', personal_access_token: 'local' } }, 20],
    ['jira', { domain: 'example.atlassian.net', credentials: { auth_type: 'API Token', email: 'local@example.com', api_token: 'local' } }, 55],
    ['gitlab', { credentials: { auth_type: 'access_token', access_token: 'local' } }, 24],
  ]) {
    const catalog = await (await loadConnector(name, 'source')).discover(config);
    assert.equal(catalog.streams.length, count, name);
    assertAirbyteMessage({ type: 'CATALOG', catalog }, name);
  }
});

test('discovers Google Analytics reports with a shared service token', async () => {
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const credentials = JSON.stringify({
    private_key: privateKey.export({ type: 'pkcs8', format: 'pem' }),
    client_email: 'local@example.com', token_uri: 'https://oauth2.googleapis.com/token',
  });
  const originalFetch = globalThis.fetch;
  let exchanges = 0;
  const metadataUrls = [];
  globalThis.fetch = async (url) => {
    if (String(url) === 'https://oauth2.googleapis.com/token') {
      exchanges++;
      return Response.json({ access_token: 'local-token', expires_in: 3600 });
    }
    metadataUrls.push(String(url));
    return Response.json({ metrics: [{ apiName: 'active1DayUsers', type: 'TYPE_INTEGER' }], dimensions: [{ apiName: 'date' }] });
  };
  try {
    const catalog = await (await loadConnector('google-analytics-data-api', 'source')).discover({
      property_ids: ['1'], credentials: { auth_type: 'Service', credentials_json: credentials },
    });
    assertAirbyteMessage({ type: 'CATALOG', catalog });
    assert.equal(catalog.streams.length, 58);
    assert.equal(exchanges, 1);
    assert.ok(metadataUrls.length > 0);
    assert.ok(metadataUrls.every((url) => url.endsWith('/properties/1/metadata')));
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('combines parent partitions and injects them into JSON requests', async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    const path = new URL(url).pathname;
    if (path === '/a') return Response.json({ rows: [{ id: 'a1' }, { id: 'a2' }] });
    if (path === '/b') return Response.json({ rows: [{ id: 'b1' }, { id: 'b2' }] });
    requests.push(JSON.parse(init.body));
    return Response.json({ rows: [{ id: 1 }] });
  } });
  const parent = (name) => ({
    type: 'DeclarativeStream', name,
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: `https://example.com/${name}` },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
  });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['child'] },
    streams: [{ ...parent('child'), retriever: {
      ...parent('child').retriever,
      requester: { type: 'HttpRequester', url: 'https://example.com/child', http_method: 'POST', request_body_json: { query: 'items' } },
      partition_router: ['a', 'b'].map((name) => ({ type: 'SubstreamPartitionRouter', parent_stream_configs: [{
        type: 'ParentStreamConfig', stream: parent(name), parent_key: 'id', partition_field: name,
        request_option: { type: 'RequestOption', inject_into: 'body_json', field_path: ['variables', name] },
      }] })),
    } }],
  }, { client });
  const catalog = await source.discover({});
  for await (const _message of await source.read({}, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) { /* consume */ }
  assert.deepEqual(requests, [
    { query: 'items', variables: { a: 'a1', b: 'b1' } }, { query: 'items', variables: { a: 'a1', b: 'b2' } },
    { query: 'items', variables: { a: 'a2', b: 'b1' } }, { query: 'items', variables: { a: 'a2', b: 'b2' } },
  ]);
});

test('replays incremental parent combinations safely and includes older parents', async () => {
  const parents = { a: [{ id: 'a1', seq: 1 }, { id: 'a2', seq: 2 }], b: [{ id: 'b1', seq: 1 }, { id: 'b2', seq: 2 }] };
  const requests = [];
  let failAt = 3;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    const parsed = new URL(url);
    const name = parsed.pathname.slice(1);
    if (name in parents) {
      const since = parsed.searchParams.get('since');
      return Response.json({ rows: since === null ? parents[name] : parents[name].filter((row) => row.seq > Number(since)) });
    }
    const pair = JSON.parse(init.body).variables;
    requests.push(`${pair.a}/${pair.b}`);
    if (requests.length === failAt) return Response.json({ error: 'fixture failure' }, { status: 400 });
    return Response.json({ rows: Array.from({ length: 101 }, (_, index) => ({
      id: `${pair.a}/${pair.b}/${index + 1}`, seq: index + 1,
    })) });
  } });
  const cursor = { type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0,
    start_value_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'since' } };
  const stream = (name) => ({ type: 'DeclarativeStream', name, incremental_sync: cursor,
    schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
    retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: `https://example.com/${name}` },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } });
  const child = stream('child');
  child.retriever.requester = { type: 'HttpRequester', url: 'https://example.com/child', http_method: 'POST' };
  child.retriever.partition_router = ['a', 'b'].map((name) => ({ type: 'SubstreamPartitionRouter', parent_stream_configs: [{
    type: 'ParentStreamConfig', stream: stream(name), parent_key: 'id', partition_field: name, incremental_dependency: true,
    request_option: { type: 'RequestOption', inject_into: 'body_json', field_path: ['variables', name] },
  }] }));
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['child'] }, streams: [child] }, { client });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  const states = [];
  const delivered = new Set();
  await assert.rejects(async () => {
    for await (const message of await source.read({}, configured)) {
      if (message.type === 'STATE') states.push(message.state);
      if (message.type === 'RECORD') delivered.add(message.record.data.id);
    }
  }, /400|fixture failure/u);
  assert.ok(states.length > 0);
  assert.ok(states.every((state) => !state.stream.stream_state.parent_state ||
    Object.values(state.stream.stream_state.parent_state).every((value) => value.seq === undefined)));
  failAt = -1;
  requests.length = 0;
  let latest;
  for await (const message of await source.read({}, configured, states.slice(-1))) {
    if (message.type === 'STATE') latest = message.state;
    if (message.type === 'RECORD') delivered.add(message.record.data.id);
  }
  assert.equal(delivered.size, 404);
  assert.deepEqual(requests, ['a1/b1', 'a1/b2', 'a2/b1', 'a2/b2']);
  assert.equal(latest.stream.stream_state.parent_state.a.seq, 2);
  assert.equal(latest.stream.stream_state.parent_state.b.seq, 2);
  parents.a.push({ id: 'a3', seq: 3 });
  requests.length = 0;
  for await (const message of await source.read({}, configured, [latest])) if (message.type === 'STATE') latest = message.state;
  assert.deepEqual(requests, ['a3/b1', 'a3/b2']);
  assert.equal(latest.stream.stream_state.parent_state.a.seq, 3);
  assert.equal(latest.stream.stream_state.parent_state.b.seq, 2);
  parents.b.push({ id: 'b3', seq: 3 });
  requests.length = 0;
  for await (const message of await source.read({}, configured, [latest])) if (message.type === 'STATE') latest = message.state;
  assert.deepEqual(requests, ['a1/b3', 'a2/b3', 'a3/b3']);
  assert.equal(latest.stream.stream_state.parent_state.b.seq, 3);
  requests.length = 0;
  for await (const message of await source.read({}, configured, [latest])) if (message.type === 'STATE') latest = message.state;
  assert.deepEqual(requests, []);

  const savedB = parents.b;
  parents.b = [];
  parents.a.push({ id: 'a4', seq: 4 });
  for await (const message of await source.read({}, configured, [latest])) if (message.type === 'STATE') latest = message.state;
  assert.deepEqual(requests, []);
  assert.equal(latest.stream.stream_state.parent_state.a.seq, 3);
  parents.b = savedB;
  for await (const message of await source.read({}, configured, [latest])) if (message.type === 'STATE') latest = message.state;
  assert.deepEqual(requests, ['a4/b1', 'a4/b2', 'a4/b3']);
  assert.equal(latest.stream.stream_state.parent_state.a.seq, 4);
});

test('checkpoints count cursors after a complete paginated slice', async () => {
  const requests = [];
  let fail = true;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const query = new URL(url).searchParams;
    const page = Number(query.get('page') ?? 0);
    requests.push({ page, since: query.get('since') });
    if (page === 1 && fail) return Response.json({ error: 'fixture failure' }, { status: 400 });
    const rows = page === 0
      ? Array.from({ length: 101 }, (_, id) => ({ id, seq: 10 }))
      : page === 1 ? [{ id: 101, seq: 4 }, { id: 102, seq: 10 }] : [];
    return Response.json({ rows });
  } });
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      incremental_sync: { type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0,
        start_value_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'since' } },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 101 },
          page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'page' } } },
    }] }, { client });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { seq: 2 } } };
  let checkpoint = initial;
  await assert.rejects(async () => {
    for await (const message of await source.read({}, configured, [initial])) if (message.type === 'STATE') checkpoint = message.state;
  }, /400|fixture failure/u);
  assert.equal(checkpoint.stream.stream_state.seq, 2);
  fail = false;
  const delivered = new Set();
  for await (const message of await source.read({}, configured, [checkpoint])) {
    if (message.type === 'RECORD') delivered.add(message.record.data.id);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  assert.equal(delivered.size, 103);
  assert.equal(checkpoint.stream.stream_state.seq, 10);
  assert.ok(requests.every((request) => request.since === '2'));
});

test('replays an interrupted datetime window with out-of-order records', async () => {
  let fail = true;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const page = Number(new URL(url).searchParams.get('page') ?? 0);
    if (page === 1 && fail) return Response.json({ error: 'fixture failure' }, { status: 400 });
    return Response.json({ rows: page === 0
      ? Array.from({ length: 101 }, (_, id) => ({ id, date: '2020-01-10' }))
      : page === 1 ? [{ id: 101, date: '2020-01-04' }, { id: 102, date: '2020-01-10' }] : [] });
  } });
  const source = new DeclarativeManifestSource({ spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'date', datetime_format: '%Y-%m-%d',
        start_datetime: '2020-01-01', end_datetime: '2020-01-15', is_client_side_incremental: true },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 101 },
          page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'page' } } },
    }] }, { client });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['date'] }] };
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { date: '2020-01-02' } } };
  let checkpoint = initial;
  await assert.rejects(async () => {
    for await (const message of await source.read({}, configured, [initial])) if (message.type === 'STATE') checkpoint = message.state;
  }, /400|fixture failure/u);
  assert.equal(checkpoint.stream.stream_state.date, '2020-01-02');
  fail = false;
  const delivered = new Set();
  for await (const message of await source.read({}, configured, [checkpoint])) {
    if (message.type === 'RECORD') delivered.add(message.record.data.id);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  assert.equal(delivered.size, 103);
  assert.equal(checkpoint.stream.stream_state.date, '2020-01-10');
});

test('exchanges a signed profile assertion and reuses the access token', async () => {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const key = privateKey.export({ type: 'pkcs8', format: 'pem' });
  let exchanges = 0;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    if (new URL(url).pathname === '/token') {
      exchanges++;
      const form = new URLSearchParams(init.body);
      assert.equal(form.get('grant_type'), 'urn:ietf:params:oauth:grant-type:jwt-bearer');
      const [header, payload, signature] = form.get('assertion').split('.');
      assert.ok(verify('RSA-SHA256', Buffer.from(`${header}.${payload}`), publicKey, Buffer.from(signature, 'base64url')));
      assert.equal(JSON.parse(Buffer.from(payload, 'base64url')).iss, 'service@example.com');
      return Response.json({ access_token: 'local-token', expires_in: 3600 });
    }
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local-token');
    return Response.json({ rows: [{ id: 1 }] });
  } });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items', authenticator: {
        type: 'OAuthAuthenticator', token_refresh_endpoint: 'https://example.com/token',
        grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer', use_profile_assertion: true,
        profile_assertion: { type: 'JwtAuthenticator', algorithm: 'RS256', secret_key: "{{ json_loads(config.key).private_key }}",
          jwt_payload: { iss: 'service@example.com', aud: 'https://example.com/token' }, token_duration: 3600 },
      } }, record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      partition_router: { type: 'ListPartitionRouter', cursor_field: 'group', values: ['a', 'b'] } },
    }],
  }, { client });
  const config = { key: JSON.stringify({ private_key: key }) };
  const catalog = await source.discover(config);
  for await (const _message of await source.read(config, { streams: [{
    stream: catalog.streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) { /* consume */ }
  assert.equal(exchanges, 1);
});
