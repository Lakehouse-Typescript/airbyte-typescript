import assert from 'node:assert/strict';
import test from 'node:test';
import { GithubSource } from '../../dist/connectors/github.js';
import { validateConfiguration } from '../../dist/core/config.js';

test('GitHub retries rate limits using response headers and reports ordinary failures', async (t) => {
  const waits = [];
  const setTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, milliseconds, ...args) => {
    if (milliseconds >= 1_000 && milliseconds <= 3_600_000) {
      waits.push(milliseconds);
      return setTimeout(callback, 0, ...args);
    }
    return setTimeout(callback, milliseconds, ...args);
  });
  const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repositories: ['acme/project'] };
  for (const [status, headers, expected] of [
    [429, { 'retry-after': '2.5' }, (ms) => ms === 2500],
    [403, { 'x-ratelimit-remaining': '0', 'retry-after': 'Thu, 01 Jan 1970 00:00:00 GMT' }, (ms) => ms === 1000],
    [403, { 'x-ratelimit-remaining': '0', 'x-ratelimit-reset': String(Math.floor(Date.now() / 1000) + 4) },
      (ms) => ms >= 1000 && ms <= 5000],
    [403, { 'x-ratelimit-remaining': '0', 'retry-after': 'invalid' }, (ms) => ms === 60000],
  ]) {
    let calls = 0;
    const source = new GithubSource({ fetcher: async () => ++calls === 1
      ? new Response('limited', { status, headers })
      : Response.json({ id: 1, full_name: 'acme/project' }) });
    const stream = source.discover(config).streams.find((entry) => entry.name === 'repositories');
    const rows = [];
    for await (const message of source.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
      destination_sync_mode: 'append' }] })) if (message.type === 'RECORD') rows.push(message.record.data.id);
    assert.deepEqual(rows, [1]);
    assert.equal(calls, 2);
    assert.ok(expected(waits.at(-1)), String(waits.at(-1)));
  }
  const denied = new GithubSource({ fetcher: async () => new Response('denied', { status: 403 }) });
  const stream = denied.discover(config).streams.find((entry) => entry.name === 'repositories');
  await assert.rejects(async () => {
    for await (const _message of denied.read(config, { streams: [{ stream, sync_mode: 'full_refresh',
      destination_sync_mode: 'append' }] })) {}
  }, /403/u);
});

async function readRepositories(config) {
  const paths = [];
  const source = new GithubSource({ fetcher: async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    return Response.json({ id: paths.length, full_name: path.slice('/repos/'.length) });
  } });
  validateConfiguration(source.spec(), config);
  const stream = source.discover(config).streams.find((entry) => entry.name === 'repositories');
  const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const records = [];
  for await (const message of await source.read(config, catalog)) if (message.type === 'RECORD') records.push(message.record.data);
  return { paths, records };
}

test('reads space-separated legacy GitHub repositories in stable order', async () => {
  const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repository: 'b/z a/x  a/x' };
  const { paths, records } = await readRepositories(config);
  assert.deepEqual(paths, ['/repos/a/x', '/repos/b/z']);
  assert.deepEqual(records.map((record) => record.full_name), ['a/x', 'b/z']);
  assert.equal(config.repositories, undefined);
});

test('prefers the current repository list when both forms are present', async () => {
  const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repository: 'old/repo', repositories: ['new/repo'] };
  assert.deepEqual((await readRepositories(config)).paths, ['/repos/new/repo']);
  const source = new GithubSource();
  assert.throws(() => validateConfiguration(source.spec(), { access_token: 'local', start_date: '2024-01-01' }));
});

test('paginates owner repositories and falls back to user repositories', async () => {
  const calls = [];
  const source = new GithubSource({ fetcher: async (url) => {
    const request = new URL(url);
    calls.push(request.pathname + (request.searchParams.get('page') ? '?page=2' : ''));
    if (request.pathname === '/orgs/user03/repos') return new Response('', { status: 404 });
    if (request.pathname === '/users/user03/repos') {
      return request.searchParams.get('page') === '2'
        ? Response.json([{ full_name: 'user03/two' }])
        : Response.json([{ full_name: 'user03/one' }], { headers: { link: '<https://api.github.com/users/user03/repos?page=2>; rel="next"' } });
    }
    return Response.json({ id: 1, full_name: request.pathname.slice('/repos/'.length) });
  } });
  const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repositories: ['user03/*'] };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'repositories');
  const records = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data.full_name);
  }
  assert.deepEqual(calls, ['/orgs/user03/repos', '/users/user03/repos', '/users/user03/repos?page=2', '/repos/user03/one', '/repos/user03/two']);
  assert.deepEqual(records, ['user03/one', 'user03/two']);
});

test('resumes pull requests from the saved cursor', async () => {
  let calls = 0;
  const source = new GithubSource({ fetcher: async (url) => {
    calls += 1;
    assert.equal(new URL(url).pathname, '/repos/acme/project/pulls');
    return Response.json([
      { id: 3, updated_at: '2024-02-03T00:00:00.123456Z' },
      { id: 2, updated_at: '2024-02-01T00:00:00.123456Z' },
      { id: 4, updated_at: '2024-02-01T00:00:00.123455Z' },
      { id: 1, updated_at: '2024-01-31T00:00:00.000000Z' },
    ], { headers: { link: '<https://api.github.com/repos/acme/project/pulls?page=2>; rel="next"' } });
  } });
  const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repositories: ['acme/project'], lookback_window_minutes: 0 };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'pull_requests');
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'pull_requests' },
    stream_state: { use_global_cursor: false, states: [{
      partition: { owner: 'acme', repository: 'project', full_name: 'acme/project' },
      cursor: { updated_at: '2024-02-01T00:00:00.123456Z' },
    }] } } };
  const messages = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] }, [state])) {
    messages.push(message);
  }
  assert.equal(calls, 1);
  assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [3, 2]);
  assert.equal(messages.filter((message) => message.type === 'STATE').at(-1).state.stream.stream_state.states[0].cursor.updated_at,
    '2024-02-03T00:00:00.123456Z');
});

test('formats GitHub since requests in seconds and filters precise lookback boundaries', async () => {
  const requests = [];
  const source = new GithubSource({ fetcher: async (url) => {
    requests.push(new URL(url));
    return Response.json([
      { id: 1, updated_at: '2024-01-31T23:55:00.123456788Z' },
      { id: 2, updated_at: '2024-01-31T23:55:00.123456789Z' },
      { id: 3, updated_at: '2024-01-31T23:55:00.123456790Z' },
    ]);
  } });
  const config = { access_token: 'local', start_date: '2024-02-01T01:00:00.123456789+01:00',
    repositories: ['acme/project'], lookback_window_minutes: 5 };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'issues');
  const ids = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') ids.push(message.record.data.id);
  }
  assert.equal(requests[0].searchParams.get('since'), '2024-01-31T23:55:00Z');
  assert.deepEqual(ids, [2, 3]);
});

test('replays a whole-second GitHub boundary with zero lookback', async () => {
  const requests = [];
  const source = new GithubSource({ fetcher: async (url) => {
    requests.push(new URL(url));
    return Response.json([{ id: 1, updated_at: '2024-02-01T00:00:00Z' }]);
  } });
  const config = { access_token: 'local', start_date: '2024-02-01T00:00:00Z',
    repositories: ['acme/project'], lookback_window_minutes: 0 };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'issues');
  const ids = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') ids.push(message.record.data.id);
  }
  assert.equal(requests[0].searchParams.get('since'), '2024-01-31T23:59:59Z');
  assert.deepEqual(ids, [1]);
});

test('keeps the original GitHub cursor across descending commit pages', async () => {
  const requests = [];
  const source = new GithubSource({ fetcher: async (url) => {
    const request = new URL(url);
    requests.push(request);
    const commit = (sha, date) => ({ sha, commit: { committer: { date } } });
    if (request.searchParams.get('page') === '2') {
      return Response.json([commit('older', '2024-02-02T00:00:00Z')]);
    }
    return Response.json([commit('newer', '2024-02-03T00:00:00Z')], {
      headers: { link: '<https://api.github.com/repos/acme/project/commits?page=2>; rel="next"' },
    });
  } });
  const config = { access_token: 'local', start_date: '2024-02-01T00:00:00Z',
    repositories: ['acme/project'], lookback_window_minutes: 0 };
  const stream = source.discover(config).streams.find((entry) => entry.name === 'commits');
  const shas = [];
  for await (const message of await source.read(config, { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') shas.push(message.record.data.sha);
  }
  assert.equal(requests[0].searchParams.get('since'), '2024-01-31T23:59:59Z');
  assert.deepEqual(shas, ['newer', 'older']);
});
