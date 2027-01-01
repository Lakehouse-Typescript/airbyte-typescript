import assert from 'node:assert/strict';
import test from 'node:test';
import { SentrySource } from '../../dist/connectors/sentry.js';

const config = { auth_token: 'local', organization: 'org', project: ['alpha', 'beta'],
  start_date: '2024-01-01T00:00:00Z', hostname: 'sentry.example', events_full_payload: false };
const time = (day) => `2024-01-${String(day).padStart(2, '0')}T00:00:00.000Z`;
const state = (name, cursors, namespace) => ({ type: 'STREAM', stream: {
  stream_descriptor: { name, ...(namespace ? { namespace } : {}) },
  stream_state: { _ab_sentry_cursors: cursors },
} });
async function read(source, names, states = [], mode = 'full_refresh', namespace) {
  const catalog = await source.discover(config);
  const streams = names.map((name) => ({ stream: { ...catalog.streams.find((s) => s.name === name),
    ...(namespace ? { namespace } : {}) }, sync_mode: mode, destination_sync_mode: 'append' }));
  const messages = [];
  for await (const message of source.read(config, { streams }, states)) messages.push(message);
  return messages;
}
const records = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record);
const checkpoints = (messages) => messages.filter((m) => m.type === 'STATE').map((m) => m.state.stream.stream_state);

test('reads project events incrementally across pages and retains separate cursors', async () => {
  const calls = [];
  const source = new SentrySource({ fetcher: async (url, init) => {
    const parsed = new URL(url);
    calls.push(parsed);
    assert.equal(init.redirect, 'error');
    assert.equal(new Headers(init.headers).get('authorization'), 'Bearer local');
    if (parsed.pathname.endsWith('/alpha/events/')) {
      if (parsed.searchParams.has('cursor')) return Response.json([{ id: 'a4', dateCreated: time(4) }],
        { headers: { link: '<https://sentry.example/api/0/nope>; rel="next"; results="false"' } });
      assert.equal(parsed.searchParams.get('full'), 'false');
      assert.equal(parsed.searchParams.get('per_page'), '100');
      assert.equal(parsed.searchParams.get('start'), time(2));
      return Response.json([{ id: 'old', dateCreated: time(1) }, { id: 'a3', dateCreated: time(3) }],
        { headers: { link: '<https://sentry.example/api/0/projects/org/alpha/events/?cursor=next>; rel="next"; results="true"' } });
    }
    assert.equal(parsed.searchParams.get('start'), time(1));
    return Response.json([{ id: 'b2', dateCreated: time(2) }]);
  } });
  const messages = await read(source, ['events'], [state('events', { alpha: time(2) }, 'ns')], 'incremental', 'ns');
  assert.deepEqual(records(messages).map((r) => r.data.id), ['a3', 'a4', 'b2']);
  assert.ok(records(messages).every((r) => r.namespace === 'ns'));
  assert.deepEqual(checkpoints(messages).at(-1), { _ab_sentry_cursors: { alpha: time(4), beta: time(2) } });
  assert.equal(calls.length, 3);
});

test('reads issues, organization streams and project details', async () => {
  const calls = [];
  const source = new SentrySource({ fetcher: async (url) => {
    const parsed = new URL(url);
    calls.push(parsed);
    const path = parsed.pathname;
    if (path.endsWith('/issues/')) {
      assert.equal(parsed.searchParams.get('query'), 'lastSeen:>' + time(2));
      return Response.json([{ id: 'issue', lastSeen: time(3) }]);
    }
    if (path.endsWith('/organizations/org/projects/')) return Response.json([
      { id: '1', slug: 'alpha', dateCreated: time(2) }, { id: '2', slug: 'gamma', dateCreated: time(3) },
    ]);
    if (path.endsWith('/releases/')) return Response.json([{ id: 'release', dateCreated: time(4) }]);
    return Response.json({ id: path.split('/').at(-2), slug: path.split('/').at(-2) });
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  const issues = await read(source, ['issues'], [state('issues', { alpha: time(2), beta: time(2) })], 'incremental');
  assert.equal(records(issues).length, 2);
  assert.equal(checkpoints(issues).at(-1)._ab_sentry_cursors.beta, time(3));
  const org = await read(source, ['projects', 'releases'], [
    state('projects', { __organization__: time(3) }), state('releases', { __organization__: time(1) }),
  ], 'incremental');
  assert.deepEqual(records(org).map((r) => r.data.id), ['2', 'release']);
  assert.equal(checkpoints(org).at(-1)._ab_sentry_cursors.__organization__, time(4));
  const details = await read(source, ['project_detail', 'all_projects_detail']);
  assert.deepEqual(records(details).map((r) => r.data.slug), ['alpha', 'beta', 'alpha', 'gamma']);
  assert.ok(calls.some((url) => url.pathname.endsWith('/gamma/')));
});

test('validates settings, stream modes and pagination origins', async () => {
  const source = new SentrySource({ fetcher: async () => Response.json([],
    { headers: { link: '<https://other.example/api/0/events>; rel="next"; results="true"' } }) });
  for (const invalid of [{ project: [] }, { project: [''] }, { hostname: 'https://sentry.example' },
    { start_date: '2024-01-01' }, { events_full_payload: 'false' }, { auth_token: '' }]) {
    assert.equal((await source.check({ ...config, ...invalid })).status, 'FAILED');
    await assert.rejects(source.discover({ ...config, ...invalid }));
  }
  await assert.rejects(read(source, ['events']), /pagination URL must remain/u);
  await assert.rejects(read(source, ['project_detail'], [], 'incremental'), /does not support incremental/u);
  const catalog = await source.discover(config);
  await assert.rejects(async () => {
    for await (const _message of source.read(config, { streams: [{ stream: { ...catalog.streams[0], name: 'missing' },
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {}
  }, /not supported/u);
  await assert.rejects(async () => {
    for await (const _message of source.read(config, { streams: [{ stream: catalog.streams[0], cursor_field: ['bad'],
      sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {}
  }, /uses the dateCreated cursor/u);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(source.discover(config, controller.signal), /cancelled/u);
});

test('retries transient responses and reports malformed API payloads', async () => {
  let attempts = 0;
  const source = new SentrySource({ fetcher: async () => {
    attempts++;
    if (attempts === 1) return new Response('busy', { status: 503 });
    return Response.json({ id: 'alpha' });
  } });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  assert.equal(attempts, 2);
  const denied = new SentrySource({ fetcher: async () => new Response('denied', { status: 401 }) });
  assert.match((await denied.check(config)).message, /HTTP 401/u);
  const malformed = new SentrySource({ fetcher: async () => Response.json({ invalid: true }) });
  await assert.rejects(read(malformed, ['events']), /collection response must be an array/u);
  const repeating = new SentrySource({ fetcher: async (url) => Response.json([],
    { headers: { link: `<${url}>; rel="next"; results="true"` } }) });
  await assert.rejects(read(repeating, ['events']), /repeated pagination/u);
});

test('out-of-order results use the saved cursor for filtering and the maximum for checkpoints', async () => {
  const source = new SentrySource({ fetcher: async () => Response.json([4, 1, 3].map(day => ({
    id: String(day), dateCreated: time(day),
  }))) });
  const result = await read(source, ['events', 'projects'], [
    state('events', { alpha: time(2), beta: time(2) }), state('projects', { __organization__: time(2) }),
  ], 'incremental');
  assert.deepEqual(records(result).map(row => row.data.id), ['4', '3', '4', '3', '4', '3']);
  assert.deepEqual(checkpoints(result).at(-2)._ab_sentry_cursors, { alpha: time(4), beta: time(4) });
  assert.equal(checkpoints(result).at(-1)._ab_sentry_cursors.__organization__, time(4));
});
