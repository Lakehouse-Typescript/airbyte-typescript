import assert from 'node:assert/strict';
import test from 'node:test';
import { GithubSource } from '../../dist/connectors/github.js';

test('routes every GitHub stream through the configured Enterprise API base', async () => {
  const routes = {
    repositories: '',
    issues: '/issues',
    comments: '/issues/comments',
    pull_requests: '/pulls',
    review_comments: '/pulls/comments',
    commits: '/commits',
    assignees: '/assignees',
    branches: '/branches',
    collaborators: '/collaborators',
    issue_labels: '/labels',
    issue_milestones: '/milestones',
    tags: '/tags',
    releases: '/releases',
    deployments: '/deployments',
    events: '/events',
    workflows: '/actions/workflows',
  };
  const requests = [];
  const record = { id: 1, name: 'project', sha: 'abc', updated_at: '2024-02-02T00:00:00Z',
    commit: { committer: { date: '2024-02-02T00:00:00Z' } } };
  const source = new GithubSource({ fetcher: async (input, init) => {
    const url = new URL(input);
    requests.push(url);
    const headers = new Headers(init.headers);
    assert.equal(headers.get('authorization'), 'Bearer local');
    assert.equal(headers.get('accept'), 'application/vnd.github+json');
    assert.equal(headers.get('x-github-api-version'), '2022-11-28');
    if (url.pathname.endsWith('/actions/workflows')) return Response.json({ workflows: [record] });
    if (url.pathname === '/api/v3/repos/acme/project') return Response.json(record);
    return Response.json([record]);
  } });
  const config = { access_token: 'local', api_url: 'https://github.example.test/api/v3',
    start_date: '2024-02-01T00:00:00Z', repositories: ['acme/project'] };
  const streams = source.discover(config).streams;
  assert.deepEqual(streams.map((stream) => stream.name).sort(), Object.keys(routes).sort());
  const rows = [];
  for await (const message of await source.read(config, { streams: streams.map((stream) => ({
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  })) })) {
    if (message.type === 'RECORD') rows.push(message.record.stream);
  }
  assert.deepEqual(rows.sort(), Object.keys(routes).sort());
  assert.deepEqual(requests.map((url) => url.pathname).sort(), Object.values(routes)
    .map((route) => '/api/v3/repos/acme/project' + route).sort());
  assert.ok(requests.every((url) => url.origin === 'https://github.example.test'));
  assert.equal(requests.find((url) => url.pathname.endsWith('/issues')).searchParams.get('state'), 'all');
  assert.equal(requests.find((url) => url.pathname.endsWith('/pulls')).searchParams.get('direction'), 'desc');
  assert.equal(requests.find((url) => url.pathname.endsWith('/milestones')).searchParams.get('state'), 'all');
});
