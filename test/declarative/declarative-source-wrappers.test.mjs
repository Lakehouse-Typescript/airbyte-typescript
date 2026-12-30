import assert from 'node:assert/strict';
import test from 'node:test';
import { AirbyteMetadataSource } from '../../dist/connectors/airbyte.js';
import { AirtableSource } from '../../dist/connectors/airtable.js';
import { AmplitudeSource } from '../../dist/connectors/amplitude.js';
import { AsanaSource } from '../../dist/connectors/asana.js';
import { GitLabSource } from '../../dist/connectors/gitlab.js';
import { IntercomSource } from '../../dist/connectors/intercom.js';
import { LinearSource } from '../../dist/connectors/linear.js';
import { NotionSource } from '../../dist/connectors/notion.js';
import { PostHogSource } from '../../dist/connectors/posthog.js';
import { SlackSource } from '../../dist/connectors/slack.js';

const sources = [
  {
    name: 'Notion', Source: NotionSource, host: 'api.notion.com', path: '/v1/search',
    config: { credentials: { auth_type: 'token', token: 'fixture' } },
    stream: 'pages', record: { id: 'page-1' }, auth: 'Bearer fixture',
  },
  {
    name: 'Intercom', Source: IntercomSource, host: 'api.intercom.io', path: '/tags',
    config: { access_token: 'fixture', start_date: '2026-12-16T00:00:00Z' },
    stream: 'tags', record: { id: 'tag-1', name: 'Customer' }, auth: 'Bearer fixture',
  },
  {
    name: 'Airtable', Source: AirtableSource, host: 'api.airtable.com', path: '/v0/app1/tbl1',
    config: { credentials: { auth_method: 'api_key', api_key: 'fixture' } },
    stream: 'base/table/tbl1', record: { _airtable_id: 'rec1', name: 'User01' }, auth: 'Bearer fixture',
  },
  {
    name: 'Asana', Source: AsanaSource, host: 'app.asana.com', path: '/api/1.0/projects',
    config: { credentials: { option_title: 'PAT Credentials', personal_access_token: 'fixture' } },
    stream: 'projects', record: { gid: 'p1', name: 'Project' }, auth: 'Bearer fixture',
  },
  {
    name: 'Slack', Source: SlackSource, host: 'slack.com', path: '/api/users.list',
    config: { credentials: { option_title: 'API Token Credentials', api_token: 'fixture' } },
    stream: 'users', record: { id: 'U1', name: 'User01' }, auth: 'Bearer fixture',
  },
  {
    name: 'Amplitude', Source: AmplitudeSource, host: 'amplitude.com', path: '/api/2/annotations',
    config: { api_key: 'fixture', secret_key: 'fixture', start_date: '2025-01-01' },
    stream: 'annotations', record: { id: 1, label: 'Release' }, auth: 'Basic Zml4dHVyZTpmaXh0dXJl',
  },
  {
    name: 'PostHog', Source: PostHogSource, host: 'app.posthog.com', path: '/api/projects',
    config: { api_key: 'fixture', start_date: '2026-12-16', base_url: 'https://app.posthog.com' },
    stream: 'projects', record: { id: 1, name: 'Project' }, auth: 'Bearer fixture',
  },
  {
    name: 'GitLab', Source: GitLabSource, host: 'gitlab.com', path: '/api/v4/groups/1',
    config: {
      api_url: 'gitlab.com', credentials: { auth_type: 'access_token', access_token: 'fixture' },
      start_date: '2026-12-16T00:00:00Z',
    },
    stream: 'groups',
    record: { id: 1, projects: [{ id: 2, path_with_namespace: 'group/project' }] },
    auth: 'Bearer fixture',
  },
  {
    name: 'Linear', Source: LinearSource, host: 'api.linear.app', path: '/graphql',
    config: { credentials: { auth_type: 'API Key', api_key: 'fixture' }, start_date: '2026-12-16' },
    stream: 'issues', record: { id: 'i1', title: 'Issue' }, auth: 'fixture',
  },
  {
    name: 'Airbyte', Source: AirbyteMetadataSource, host: 'example.test', path: '/api/public/v1/jobs',
    config: {
      api_base_url: 'https://example.test/api/public/v1', client_id: 'id', client_secret: 'fixture',
      start_date: '2026-12-16T00:00:00Z',
    },
    stream: 'Jobs', record: { jobId: 'j1', lastUpdatedAt: '2026-12-16T12:00:00Z' }, auth: 'Bearer fixture',
  },
];

function responseFor(name, url) {
  switch (name) {
    case 'Notion':
      return {
        results: [{ id: 'page-1', object: 'page', last_edited_time: '2026-12-16T12:00:00.000Z', properties: {} }],
        has_more: false,
      };
    case 'Intercom':
      return { data: [{ id: 'tag-1', name: 'Customer' }] };
    case 'Airtable':
      if (url.pathname.endsWith('/meta/bases')) return { bases: [{ id: 'app1', name: 'Base', permissionLevel: 'read' }] };
      if (url.pathname.endsWith('/tables')) {
        return { tables: [{ id: 'tbl1', name: 'Table', primaryFieldId: 'fld1', fields: [
          { id: 'fld1', name: 'Name', type: 'singleLineText' },
        ] }] };
      }
      if (url.pathname.includes('/meta/bases/')) return { individualCollaborators: { baseCollaborators: [] } };
      return { records: [{ id: 'rec1', fields: { Name: 'User01' } }] };
    case 'Asana':
      return {
        data: url.pathname.endsWith('/workspaces') ? [{ gid: 'w1', name: 'Workspace' }] : [{ gid: 'p1', name: 'Project' }],
        next_page: null,
      };
    case 'Slack':
      return { ok: true, members: [{ id: 'U1', name: 'User01' }], response_metadata: { next_cursor: '' } };
    case 'Amplitude':
      return { data: [{ id: 1, label: 'Release', date: '2026-12-16' }] };
    case 'PostHog':
      return { results: [{ id: 1, name: 'Project' }], next: null };
    case 'GitLab': {
      const group = {
        id: 1, name: 'Group', path: 'group', full_path: 'group',
        projects: [{ id: 2, path_with_namespace: 'group/project' }],
      };
      return url.pathname.endsWith('/groups') ? [group] : group;
    }
    case 'Linear':
      return { data: { issues: { nodes: [{ id: 'i1', title: 'Issue' }], pageInfo: { hasNextPage: false } } } };
    case 'Airbyte':
      if (url.pathname.endsWith('/applications/token')) return { access_token: 'fixture', expires_in: 3600 };
      if (url.pathname.endsWith('/connections')) return { data: [{ connectionId: 'c1' }] };
      return { data: [{ jobId: 'j1', lastUpdatedAt: '2026-12-16T12:00:00Z' }] };
    default:
      throw new Error('Unknown source');
  }
}

test('declarative connector wrappers expose the full source lifecycle', async (t) => {
  for (const entry of sources) {
    await t.test(entry.name, async (t) => {
      t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-17T10:00:00Z') });
      const requests = [];
      const fetcher = async (input, init) => {
        const url = new URL(input instanceof Request ? input.url : input);
        const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
        requests.push({ url, auth: headers.get('authorization'), method: init?.method ?? 'GET' });
        assert.equal(url.hostname, entry.host);
        assert.ok(requests.length < 35, 'unexpected pagination');
        return Response.json(responseFor(entry.name, url));
      };
      t.mock.method(globalThis, 'fetch', fetcher);
      const source = new entry.Source({ fetcher });
      const specification = await source.spec();
      assert.ok(specification.connectionSpecification.properties);
      const catalog = await source.discover(entry.config);
      const stream = catalog.streams.find((item) => item.name === entry.stream);
      assert.ok(stream, `Missing stream ${entry.stream}`);
      assert.equal((await source.check(entry.config)).status, 'SUCCEEDED');
      const messages = [];
      const configured = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
      for await (const message of await source.read(entry.config, configured)) messages.push(message);
      const records = messages.filter((message) => message.type === 'RECORD');
      assert.equal(records.length, 1);
      assert.equal(records[0].record.stream, entry.stream);
      for (const [key, value] of Object.entries(entry.record)) assert.deepEqual(records[0].record.data[key], value);
      assert.ok(messages.some((message) => message.type === 'STATE' && message.state.sourceStats?.recordCount === 1));
      const sourceRequest = requests.findLast((request) => request.url.pathname === entry.path);
      assert.ok(sourceRequest, `Missing request to ${entry.path}`);
      assert.equal(sourceRequest.auth, entry.auth);
      if (entry.name === 'Airbyte') {
        assert.ok(requests.some((request) => request.url.pathname.endsWith('/applications/token') && request.method === 'POST'));
      }
    });
  }
});
