import assert from 'node:assert/strict';
import test from 'node:test';
import {
  JiraOAuthAuthenticator, JiraServiceAccountAuthenticator, LabelsRecordExtractor, RemoveEmptyFields,
  SprintIssuesStateMigration, SprintIssuesSubstreamPartitionRouter, SubstreamOrSinglePartitionRouter,
  ValidateJiraDomain, prepareJiraConfiguration,
} from '../../dist/connectors/jira/components.js';
import { HttpClient } from '../../dist/connectors/http.js';

async function collect(iterable) {
  const values = [];
  for await (const value of iterable) values.push(value);
  return values;
}
const parentRecords = (groups) => async function* (index) {
  for (const record of groups[index]) yield record;
};

test('Jira validates domains and resolves service-account cloud IDs', async () => {
  const validate = new ValidateJiraDomain();
  validate.validate('acme.atlassian.net');
  for (const value of ['', 'no spaces', 'https://acme.atlassian.net', 'acme.atlassian.net/path', 'localhost', '-bad.example']) {
    assert.throws(() => validate.validate(value));
  }
  const calls = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    calls.push(String(url));
    return Response.json({ cloudId: 'cloud' });
  } });
  const configuration = { domain: 'https://acme.atlassian.net/', credentials: {
    auth_type: 'Service Account', service_account_token: 'fixture-token',
  } };
  await prepareJiraConfiguration(configuration, client);
  assert.equal(configuration.domain, 'acme.atlassian.net');
  assert.equal(configuration.credentials.cloud_id, 'cloud');
  assert.deepEqual(calls, ['https://acme.atlassian.net/_edge/tenant_info']);
  const headers = new Headers();
  new JiraServiceAccountAuthenticator().apply(headers, configuration);
  assert.equal(headers.get('authorization'), 'Bearer fixture-token');
  await prepareJiraConfiguration(configuration, client);
  assert.equal(calls.length, 1);
  const missing = { domain: 'acme.atlassian.net', credentials: { auth_type: 'Service Account' } };
  await assert.rejects(prepareJiraConfiguration(missing, new HttpClient({ fetcher: async () => Response.json({}) })), /Cloud ID/u);
});

test('Jira OAuth resolves the matching cloud and shares token refreshes', async () => {
  const calls = [], updates = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url, init) => {
    const path = new URL(url).pathname;
    calls.push([path, init]);
    if (path.endsWith('/token')) return Response.json({ access_token: 'access-' + calls.length,
      refresh_token: 'refresh-' + calls.length, expires_in: 3600 });
    return Response.json([{ url: 'not a url', id: 'invalid' }, { url: 'https://other.atlassian.net', id: 'other' },
      { url: 'https://acme.atlassian.net', id: 'cloud' }]);
  } });
  const config = { domain: 'acme.atlassian.net', credentials: { auth_type: 'OAuth2.0',
    client_id: 'client', client_secret: 'secret', refresh_token: 'refresh' } };
  const onUpdate = (token) => updates.push(token);
  await prepareJiraConfiguration(config, client, onUpdate);
  assert.equal(config.credentials.cloud_id, 'cloud');
  assert.equal(config.credentials.access_token, 'access-1');
  assert.equal(calls[0][1].body.get('refresh_token'), 'refresh');
  assert.equal(new Headers(calls[1][1].headers).get('authorization'), 'Bearer access-1');
  const auth = new JiraOAuthAuthenticator({ client, onOAuthTokenUpdated: onUpdate });
  const headers = [new Headers(), new Headers()];
  await Promise.all(headers.map((header) => auth.apply(header, config)));
  assert.equal(calls.length, 2);
  assert.equal(headers[0].get('authorization'), 'Bearer access-1');
  await Promise.all(headers.map((header) => auth.refreshAfterRejection(config, header)));
  assert.equal(calls.length, 3);
  assert.equal(updates.length, 2);
  await auth.refreshAfterRejection(config, headers[0]);
  assert.equal(calls.length, 3);
  const refreshed = new Headers();
  await auth.apply(refreshed, config);
  assert.equal(refreshed.get('authorization'), 'Bearer access-3');
  const missing = { domain: 'acme.atlassian.net', credentials: { ...config.credentials, cloud_id: '' } };
  await assert.rejects(prepareJiraConfiguration(missing, new HttpClient({ fetcher: async () => Response.json([]) })),
    /No Jira Cloud instance/u);
  await assert.rejects(prepareJiraConfiguration(missing, new HttpClient({ fetcher: async () => Response.json({}) })),
    /not an array/u);
});

test('Jira record components and partition routers retain valid values', async () => {
  const extractor = new LabelsRecordExtractor({ parameters: { field_path: ['nested', 'labels'] } });
  assert.deepEqual(extractor.extractRecords({ nested: { labels: ['one', 'two'] } }), [{ label: 'one' }, { label: 'two' }]);
  assert.deepEqual(extractor.extractRecords({}), []);
  const transform = new RemoveEmptyFields({ parameters: { field_pointers: ['fields'] } });
  assert.deepEqual(transform.transform({ fields: { a: null, b: 0, c: false } }), { fields: { b: 0, c: false } });
  const projects = new SubstreamOrSinglePartitionRouter();
  assert.deepEqual(await collect(projects.streamSlices({ configuration: {} })), [{ partition: {} }]);
  await assert.rejects(collect(projects.streamSlices({ configuration: { projects: ['A'] } })), /parent stream/u);
  const contexts = [{ parentKey: ['id'], partitionField: 'project_id' }, { parentKey: ['id'], partitionField: 'sprint_id' }];
  const readParentStreamRecords = parentRecords([
    [{ record: { id: 'field1' } }, { record: { id: null } }],
    [{ record: { id: 12 }, streamPartition: { board: 3 } }, { record: { id: {} }, streamPartition: {} }],
  ]);
  assert.deepEqual(await collect(projects.streamSlices({ configuration: { projects: ['A'] },
    parentStreamConfigs: contexts, readParentStreamRecords })), [{ partition: { project_id: 'field1' } }]);
  const sprint = new SprintIssuesSubstreamPartitionRouter();
  await assert.rejects(collect(sprint.streamSlices({})), /requires/u);
  assert.deepEqual(await collect(sprint.streamSlices({ parentStreamConfigs: contexts, readParentStreamRecords })), [{
    partition: { sprint_id: 12, parent_slice: { board: 3 } }, extraFields: { fields: ['field1', 'key', 'status', 'created', 'updated'] },
  }]);
});

test('Jira sprint state migration merges legacy partitions using the earliest cursor', () => {
  const migration = new SprintIssuesStateMigration();
  const state = { marker: 'keep', states: [
    { partition: { sprint_id: 12, field_id: 'a' }, cursor: { updated: '2025-02-01T00:00:00Z' } },
    { partition: { field_id: 'b', sprint_id: 12 }, cursor: { updated: '2025-01-01T00:00:00Z' } },
    { partition: { sprint_id: 13 }, cursor: { updated: '2025-03-01T00:00:00Z' } },
    { partition: { other: 1 }, cursor: {} },
  ] };
  assert.equal(migration.shouldMigrate(state), true);
  assert.equal(migration.shouldMigrate({ states: [] }), false);
  const result = migration.migrate(state);
  assert.deepEqual(result.states, [
    { partition: { sprint_id: 12 }, cursor: { updated: '2025-01-01T00:00:00Z' } },
    state.states[2], state.states[3],
  ]);
  assert.equal(state.states.length, 4);
  assert.deepEqual(migration.migrate({ marker: true }), { marker: true });
});
