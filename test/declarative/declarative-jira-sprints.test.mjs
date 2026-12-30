import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpClient } from '../../dist/connectors/http.js';
import { SprintIssuesStateMigration } from '../../dist/connectors/jira/components.js';
import { JiraSource } from '../../dist/connectors/jira.js';

for (const withStoryPoints of [true, false]) {
  test(`Jira requests each sprint once with ${withStoryPoints ? 'matching' : 'no matching'} story-point fields`, async () => {
    const calls = [];
    const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
      const parsed = new URL(url);
      calls.push(parsed);
      const path = parsed.pathname;
      if (path.endsWith('/field')) return Response.json([
        ...(withStoryPoints ? [{ id: 'customfield_1', name: 'Story Points' },
          { id: 'customfield_2', name: 'Story point estimate' }] : []),
        { id: 'other', name: 'Other' },
      ]);
      if (path.endsWith('/board')) return Response.json({ values: [{ id: 3, type: 'scrum' }], isLast: true });
      if (path.endsWith('/sprint')) return Response.json({ values: [{ id: 7 }, { id: 8 }], isLast: true });
      if (/\/sprint\/\d+\/issue$/u.test(path)) return Response.json({ issues: [{ id: '42', fields: {
        created: '2024-01-01T00:00:00Z', updated: '2024-01-02T00:00:00Z',
      } }], isLast: true });
      throw new Error(`Unexpected Jira request ${path}`);
    } });
    const config = { domain: 'example.atlassian.net', start_date: '2024-01-01T00:00:00Z',
      credentials: { auth_type: 'API Token', email: 'local@example.com', api_token: 'local' } };
    const source = new JiraSource({ client });
    const catalog = await source.discover(config);
    const stream = catalog.streams.find((entry) => entry.name === 'sprint_issues');
    const records = [];
    let state;
    for await (const message of await source.read(config, { streams: [{
      stream, sync_mode: 'incremental', cursor_field: ['updated'], destination_sync_mode: 'append',
    }] })) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
      if (message.type === 'STATE') state = message.state.stream.stream_state;
    }
    const issues = calls.filter((url) => /\/sprint\/\d+\/issue$/u.test(url.pathname));
    assert.deepEqual(issues.map((url) => url.pathname), [
      '/rest/software/1.0/sprint/7/issue', '/rest/software/1.0/sprint/8/issue',
    ]);
    for (const url of issues) {
      assert.deepEqual(url.searchParams.getAll('fields'), [
        ...(withStoryPoints ? ['customfield_1', 'customfield_2'] : []), 'key', 'status', 'created', 'updated',
      ]);
      assert.equal(url.searchParams.get('jql'), 'updated >= 1704067200000 ORDER BY updated asc');
    }
    assert.deepEqual(records, ['7-42', '8-42']);
    assert.deepEqual(state.states.map(({ partition }) => partition), [7, 8].map((sprint_id) => ({
      sprint_id, parent_slice: { board_id: 3, parent_slice: {} },
    })));
  });
}

test('merges old sprint partitions using the earliest cursor', () => {
  const migration = new SprintIssuesStateMigration();
  const parent_slice = { board_id: 3, parent_slice: {} };
  const state = { use_global_cursor: false, states: [
    { partition: { field_id: 'a', sprint_id: 7, parent_slice }, cursor: { updated: '2024-01-02T23:00:00Z' } },
    { partition: { parent_slice: { parent_slice: {}, board_id: 3 }, sprint_id: 7, field_id: 'b' },
      cursor: { updated: '2024-01-03T00:00:00+02:00' } },
    { partition: { sprint_id: 8, parent_slice }, cursor: { updated: '2024-01-03T00:00:00Z' } },
    { partition: { field_id: 'c', sprint_id: 8, parent_slice }, cursor: {} },
    { partition: { sprint_id: 9, parent_slice }, cursor: { updated: '2024-01-04T00:00:00Z' } },
  ] };
  const original = structuredClone(state);
  assert.equal(migration.shouldMigrate(state), true);
  const migrated = migration.migrate(state);
  assert.deepEqual(migrated.states, [
    { partition: { sprint_id: 7, parent_slice }, cursor: { updated: '2024-01-03T00:00:00+02:00' } },
    { partition: { sprint_id: 8, parent_slice }, cursor: {} },
    { partition: { sprint_id: 9, parent_slice }, cursor: { updated: '2024-01-04T00:00:00Z' } },
  ]);
  assert.equal(migration.shouldMigrate(migrated), false);
  assert.deepEqual(state, original);
});

test('resumes Jira sprints from migrated per-field checkpoints', async () => {
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const parsed = new URL(url);
    const path = parsed.pathname;
    if (path.endsWith('/field')) return Response.json([{ id: 'a', name: 'Story Points' }]);
    if (path.endsWith('/board')) return Response.json({ values: [{ id: 3, type: 'scrum' }], isLast: true });
    if (path.endsWith('/sprint')) return Response.json({ values: [{ id: 7 }], isLast: true });
    if (path.endsWith('/sprint/7/issue')) {
      calls.push(parsed);
      return Response.json({ issues: [], isLast: true });
    }
    throw new Error(`Unexpected Jira request ${path}`);
  } });
  const config = { domain: 'example.atlassian.net', start_date: '2024-01-01T00:00:00Z',
    credentials: { auth_type: 'API Token', email: 'local@example.com', api_token: 'local' } };
  const source = new JiraSource({ client });
  const catalog = await source.discover(config);
  const stream = catalog.streams.find((entry) => entry.name === 'sprint_issues');
  const parent_slice = { board_id: 3, parent_slice: {} };
  const initial = [{ type: 'STREAM', stream: { stream_descriptor: { name: 'sprint_issues' }, stream_state: {
    use_global_cursor: false, states: [
      { partition: { field_id: 'a', sprint_id: 7, parent_slice }, cursor: { updated: '2024-01-03T00:00:00Z' } },
      { partition: { field_id: 'b', sprint_id: 7, parent_slice }, cursor: { updated: '2024-01-02T00:00:00Z' } },
    ],
  } } }];
  const states = [];
  for await (const message of await source.read(config, { streams: [{
    stream, sync_mode: 'incremental', cursor_field: ['updated'], destination_sync_mode: 'append',
  }] }, initial)) if (message.type === 'STATE') states.push(message.state.stream.stream_state);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].searchParams.get('jql'), 'updated >= 1704153600000 ORDER BY updated asc');
  assert.deepEqual(states[0].states, [{ partition: { sprint_id: 7, parent_slice },
    cursor: { updated: '2024-01-02T00:00:00Z' } }]);
});
