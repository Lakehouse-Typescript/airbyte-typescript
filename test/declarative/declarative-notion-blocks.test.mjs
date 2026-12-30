import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { DeclarativeManifestSource, loadDeclarativeSource, loadDeclarativeSourceFromManifest } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const className = 'source_declarative_manifest.components.BlocksRetriever';
const date = (day) => `2024-01-${String(day).padStart(2, '0')}T00:00:00.000Z`;
const block = (id, day, hasChildren = false, type = 'paragraph') => ({
  id, type, has_children: hasChildren, last_edited_time: date(day), parent: { type: 'block_id', block_id: 'parent' },
});

function manifest(global = true) {
  const schema_loader = { type: 'InlineSchemaLoader', schema: { type: 'object' } };
  const extractor = { type: 'DpathExtractor', field_path: ['rows'] };
  const pages = { type: 'DeclarativeStream', name: 'pages', schema_loader,
    retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/pages' },
      record_selector: { type: 'RecordSelector', extractor } } };
  const blocks = { type: 'DeclarativeStream', name: 'blocks', schema_loader,
    incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'last_edited_time',
      datetime_format: '%Y-%m-%dT%H:%M:%S.%fZ', start_datetime: date(1),
      is_client_side_incremental: true, global_substream_cursor: global },
    retriever: { type: 'CustomRetriever', class_name: className,
      partition_router: { type: 'SubstreamPartitionRouter', parent_stream_configs: [{
        type: 'ParentStreamConfig', stream: { $ref: '#/streams/0' }, parent_key: 'id', partition_field: 'block_id',
      }] },
      requester: { type: 'HttpRequester', url: "https://example.com/blocks/{{ stream_partition['block_id'] }}/children" },
      record_selector: { type: 'RecordSelector', extractor, record_filter: { type: 'RecordFilter',
        condition: '{{ record["type"] not in ["child_page", "child_database", "ai_block"] and record["last_edited_time"] >= stream_slice["start_time"] }}' } },
      paginator: { type: 'DefaultPaginator',
        pagination_strategy: { type: 'CursorPagination', cursor_value: '{{ response.get("next_cursor") }}',
          stop_condition: '{{ not response.get("has_more") }}' },
        page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'page' } },
    } };
  return { spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['pages'] }, streams: [pages, blocks] };
}

async function read(source, state = [], onMessage = () => {}) {
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams.find((stream) => stream.name === 'blocks'),
    sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['last_edited_time'] }] };
  const messages = [];
  for await (const message of await source.read({}, configured, state)) {
    messages.push(message);
    onMessage(message);
  }
  return messages;
}

function fixture(fail = () => false) {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const parsed = new URL(url);
    const path = parsed.pathname;
    const page = parsed.searchParams.get('page');
    requests.push(path + (page ? '?page=' + page : ''));
    if (fail(path, page)) return Response.json({ error: 'fixture failure' }, { status: 400 });
    if (path === '/pages') return Response.json({ rows: [{ id: 'page' }] });
    if (path === '/blocks/page/children') return Response.json(page
      ? { rows: [block('second', 3)], has_more: false }
      : { rows: [block('parent', 2, true), block('excluded', 4, true, 'child_page')],
        has_more: true, next_cursor: 'next' });
    if (path === '/blocks/parent/children') return Response.json(page
      ? { rows: [block('last-child', 5)], has_more: false }
      : { rows: [block('grandparent', 3, true)], has_more: true, next_cursor: 'next' });
    if (path === '/blocks/grandparent/children') return Response.json({ rows: [block('leaf', 7)], has_more: false });
    throw new Error('Unexpected request ' + path);
  } });
  return { client, requests };
}

test('reads nested Notion blocks child first, with pagination and one global cursor', async () => {
  const { client, requests } = fixture();
  const source = new DeclarativeManifestSource(manifest(), { client });
  const messages = await read(source);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id),
    ['leaf', 'grandparent', 'last-child', 'parent', 'second']);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.parent.sequence_number),
    [0, 0, 1, 0, 1]);
  assert.deepEqual(requests, ['/pages', '/blocks/page/children', '/blocks/parent/children',
    '/blocks/grandparent/children', '/blocks/parent/children?page=next', '/blocks/page/children?page=next']);
  const states = messages.filter((message) => message.type === 'STATE');
  assert.equal(states.at(-1).state.stream.stream_state.state.last_edited_time, date(7));
});

test('keeps the previous checkpoint when a nested page fails and safely replays on resume', async () => {
  let failing = true;
  const { client } = fixture((path, page) => failing && path === '/blocks/parent/children' && page === 'next');
  const source = new DeclarativeManifestSource(manifest(), { client });
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'blocks' },
    stream_state: { last_edited_time: date(1) } } };
  let checkpoint = initial;
  await assert.rejects(read(source, [initial], (message) => {
    if (message.type === 'STATE') checkpoint = message.state;
  }), /400|fixture failure/u);
  assert.equal(checkpoint.stream.stream_state.last_edited_time, date(1));
  failing = false;
  const messages = await read(source, [checkpoint]);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id),
    ['leaf', 'grandparent', 'last-child', 'parent', 'second']);
  assert.equal(messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.state.last_edited_time, date(7));
});

test('stops at the upstream maximum block depth', async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    requests.push(path);
    if (path === '/pages') return Response.json({ rows: [{ id: 'page' }] });
    const id = path.split('/')[2];
    const depth = id === 'page' ? 0 : Number(id.slice(2)) + 1;
    return Response.json({ rows: [block('id' + depth, 2, true)], has_more: false });
  } });
  const messages = await read(new DeclarativeManifestSource(manifest(), { client }));
  const ids = messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id);
  assert.deepEqual(ids, Array.from({ length: 31 }, (_, index) => 'id' + (30 - index)));
  assert.equal(requests.length, 32);
  assert.ok(!requests.includes('/blocks/id30/children'));
});

test('keeps per-page cursors independent when a nested request fails', async () => {
  let failing = true;
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    if (path === '/pages') return Response.json({ rows: [{ id: 'page-a' }, { id: 'page-b' }] });
    if (path === '/blocks/page-a/children') return Response.json({ rows: [block('a', 3, true)] });
    if (path === '/blocks/a/children') return Response.json({ rows: [block('a-child', 7)] });
    if (path === '/blocks/page-b/children') return Response.json({ rows: [block('b', 5, true)] });
    if (path === '/blocks/b/children') return failing
      ? Response.json({ error: 'fixture failure' }, { status: 400 })
      : Response.json({ rows: [block('b-child', 6)] });
    throw new Error('Unexpected request ' + path);
  } });
  const source = new DeclarativeManifestSource(manifest(false), { client });
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'blocks' }, stream_state: {
    use_global_cursor: false, states: [
      { partition: { block_id: 'page-a', parent_slice: {} }, cursor: { last_edited_time: date(2) } },
      { partition: { block_id: 'page-b', parent_slice: {} }, cursor: { last_edited_time: date(4) } },
    ],
  } } };
  let checkpoint = initial;
  await assert.rejects(read(source, [initial], (message) => {
    if (message.type === 'STATE') checkpoint = message.state;
  }), /400|fixture failure/u);
  const states = checkpoint.stream.stream_state.states;
  assert.equal(states.find((state) => state.partition.block_id === 'page-a').cursor.last_edited_time, date(7));
  assert.equal(states.find((state) => state.partition.block_id === 'page-b').cursor.last_edited_time, date(4));
  failing = false;
  const messages = await read(source, [checkpoint]);
  assert.ok(messages.some((message) => message.type === 'RECORD' && message.record.data.id === 'b-child'));
  const final = messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.states;
  assert.equal(final.find((state) => state.partition.block_id === 'page-b').cursor.last_edited_time, date(6));
});

test('honors a connector-local BlocksRetriever override', async () => {
  const definition = manifest();
  definition.streams[1].retriever = { type: 'CustomRetriever', class_name: className,
    record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } } };
  const client = new HttpClient({ fetcher: async () => { throw new Error('Unexpected HTTP request'); } });
  const source = await loadDeclarativeSourceFromManifest(definition, {
    client, baseDirectory: fileURLToPath(new URL('../fixtures/notion-override/', import.meta.url)),
  });
  const messages = await read(source);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), ['local']);
});

test('reads the bundled Notion manifest through the shared retriever', async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    const parsed = new URL(url);
    requests.push(parsed.pathname);
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local');
    assert.equal(new Headers(init.headers).get('notion-version'), '2025-09-03');
    if (parsed.pathname === '/v1/search') {
      assert.deepEqual(JSON.parse(init.body), {
        sort: { direction: 'descending', timestamp: 'last_edited_time' },
        filter: { property: 'object', value: 'page' },
        page_size: 100,
      });
      return Response.json({
        results: [{ id: 'page', object: 'page', properties: {}, last_edited_time: date(2) }], has_more: false,
      });
    }
    if (parsed.pathname === '/v1/blocks/page/children') return Response.json({
      results: [block('parent', 2, true), block('excluded', 3, true, 'child_page')], has_more: false,
    });
    if (parsed.pathname === '/v1/blocks/parent/children') return Response.json({
      results: [block('child', 4)], has_more: false,
    });
    throw new Error('Unexpected request ' + parsed.pathname);
  } });
  const source = await loadDeclarativeSource(fileURLToPath(new URL('../../dist/connectors/notion/manifest.yaml', import.meta.url)), { client });
  const config = { start_date: date(1), credentials: { auth_type: 'token', token: 'local' } };
  const catalog = await source.discover(config);
  const stream = catalog.streams.find((entry) => entry.name === 'blocks');
  const messages = [];
  for await (const message of await source.read(config, { streams: [{
    stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['last_edited_time'],
  }] })) messages.push(message);
  const records = messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data);
  assert.deepEqual(records.map((record) => record.id), ['child', 'parent']);
  assert.deepEqual(records.map((record) => record.parent.sequence_number), [0, 0]);
  assert.deepEqual(requests, ['/v1/search', '/v1/blocks/page/children', '/v1/blocks/parent/children']);
  assert.equal(messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.state.last_edited_time, date(4));
});

test('transforms bundled Notion page properties and bot owners', async () => {
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const path = new URL(url).pathname;
    if (path === '/v1/search') return Response.json({ has_more: false, results: [{
      id: 'page', object: 'page', properties: { Name: { title: 'Example' }, Count: { number: 2 } },
      last_edited_time: date(2),
    }] });
    if (path === '/v1/users') return Response.json({ has_more: false, results: [
      { id: 'bot', type: 'bot', bot: { owner: { type: 'workspace', workspace: true } } },
      { id: 'person', type: 'person', person: { email: 'person@example.com' } },
      { id: 'unknown', type: 'bot', bot: { owner: {} } },
    ] });
    throw new Error('Unexpected request ' + path);
  } });
  const source = await loadDeclarativeSource(fileURLToPath(new URL('../../dist/connectors/notion/manifest.yaml', import.meta.url)), { client });
  const config = { credentials: { auth_type: 'token', token: 'local' }, start_date: date(1) };
  const catalog = await source.discover(config);
  const streams = catalog.streams.filter((stream) => ['pages', 'users'].includes(stream.name))
    .map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }));
  const records = [];
  for await (const message of await source.read(config, { streams })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  assert.deepEqual(records.find((record) => record.id === 'page').properties, [
    { name: 'Name', value: { title: 'Example' } }, { name: 'Count', value: { number: 2 } },
  ]);
  assert.deepEqual(records.find((record) => record.id === 'bot').bot.owner, { type: 'workspace', info: true });
  assert.equal(records.find((record) => record.id === 'person').bot, undefined);
  assert.deepEqual(records.find((record) => record.id === 'unknown').bot.owner, {});
});
