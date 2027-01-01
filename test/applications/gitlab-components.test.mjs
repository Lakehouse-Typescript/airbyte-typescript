import assert from 'node:assert/strict';
import test from 'node:test';
import { ConfiguredProjectPathPartitionRouter, GroupStreamsPartitionRouter, ProjectStreamsPartitionRouter,
  ValidateApiUrl, ValidateOAuthApiUrl } from '../../dist/connectors/gitlab/components.js';

async function collect(values) {
  const result = [];
  for await (const value of values) result.push(value);
  return result;
}

function parents(groups) {
  return async function* (index) {
    for (const record of groups[index]) yield { record, streamPartition: {} };
  };
}

test('GitLab validates API hosts and restricts OAuth to gitlab.com', () => {
  const api = new ValidateApiUrl({ configuration: {} });
  api.validate('gitlab.example.com');
  api.validate('https://gitlab.example.com:8443/');
  for (const value of ['', 'bad host', 'https://[', 'ftp://example.com', 'https://user:secret@example.com',
    'http://example.com', 'https://example.com/api', 'https://example.com/?x=1', 'https://example.com/#x']) {
    assert.throws(() => api.validate(value));
  }
  new ValidateApiUrl({ configuration: { allow_insecure_http: true } }).validate('http://localhost:8080');
  assert.throws(() => new ValidateApiUrl({ configuration: { allow_insecure_http: 'yes' } }).validate('example.com'));
  const oauth = new ValidateOAuthApiUrl({ configuration: {} });
  oauth.validate('gitlab.com');
  for (const value of ['gitlab.example.com', 'https://gitlab.com/oauth', 'https://gitlab.com/?x=1']) {
    assert.throws(() => oauth.validate(value), /gitlab.com only/u);
  }
});

test('GitLab partitions groups by the selected parent and deduplicates IDs', async () => {
  const router = new GroupStreamsPartitionRouter();
  const parentStreamConfigs = [{ parentKey: ['id'], partitionField: 'group' },
    { parentKey: ['nested', 'id'], partitionField: 'selected_group' }];
  const readParentStreamRecords = parents([[{ id: 1 }, { id: 1 }, { id: '' }, { id: 2 }],
    [{ nested: { id: 'a' } }, { nested: { id: 'a' } }, { nested: { id: 'b' } }, {}]]);
  assert.deepEqual(await collect(router.streamSlices({ configuration: {}, parentStreamConfigs, readParentStreamRecords })),
    [{ partition: { group: 1 } }, { partition: { group: 2 } }]);
  assert.deepEqual(await collect(router.streamSlices({ configuration: { groups_list: ['selected'] },
    parentStreamConfigs, readParentStreamRecords })),
  [{ partition: { selected_group: 'a' } }, { partition: { selected_group: 'b' } }]);
  await assert.rejects(collect(router.streamSlices({ configuration: {} })), /require/u);
  await assert.rejects(collect(router.streamSlices({ configuration: { groups_list: ['selected'] },
    parentStreamConfigs: parentStreamConfigs.slice(0, 1), readParentStreamRecords })), /unavailable/u);
});

test('GitLab resolves configured projects and falls back to explicit project discovery', async () => {
  const paths = new ConfiguredProjectPathPartitionRouter();
  assert.deepEqual(await collect(paths.streamSlices({ configuration: { projects_list: [' group/a ', '', 'group/b'] } })),
    [{ partition: { path: 'group%2Fa' } }, { partition: { path: 'group%2Fb' } }]);
  assert.deepEqual(await collect(paths.streamSlices({ configuration: { projects: 'a/b  c/d' } })),
    [{ partition: { path: 'a%2Fb' } }, { partition: { path: 'c%2Fd' } }]);
  const router = new ProjectStreamsPartitionRouter();
  const parentStreamConfigs = [{ parentKey: ['id'], partitionField: 'group_project' },
    { parentKey: ['id'], partitionField: 'project' }];
  const readParentStreamRecords = parents([
    [{ id: 1, path_with_namespace: 'Group/A' }, { id: 1, path_with_namespace: 'group/a' },
      { id: 2, path_with_namespace: 'group/b' }, { id: 3 }],
    [{ id: 4 }, { id: 4 }, { id: null }],
  ]);
  assert.deepEqual(await collect(router.streamSlices({ configuration: { projects_list: ['/group/a/'] },
    parentStreamConfigs, readParentStreamRecords })), [{ partition: { group_project: 1 } }]);
  assert.deepEqual(await collect(router.streamSlices({ configuration: { projects_list: ['other/project'] },
    parentStreamConfigs, readParentStreamRecords })), [{ partition: { project: 4 } }]);
  await assert.rejects(collect(router.streamSlices({ configuration: {} })), /require/u);
});

test('partial GitLab group matches also resolve configured projects without duplicates', async () => {
  const group = { id: 1, path_with_namespace: 'group/a' };
  const slices = new ProjectStreamsPartitionRouter().streamSlices({
    configuration: { projects_list: ['Group/A', 'user/b'] },
    parentStreamConfigs: [{ partitionField: 'id' }, { partitionField: 'id' }],
    readParentStreamRecords: parents([[group], [group, { id: 2, path_with_namespace: 'user/b' }]]),
  });
  assert.deepEqual(await collect(slices), [{ partition: { id: 1 } }, { partition: { id: 2 } }]);
});
