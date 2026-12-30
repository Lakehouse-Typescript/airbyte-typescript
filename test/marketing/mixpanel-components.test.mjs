import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AnnotationsHttpRequester, CohortMembersSubstreamPartitionRouter, EngagePaginationStrategy,
  EngagePropertiesDpathExtractor, EngageTransformation, EngagesHttpRequester, ExportDpathExtractor,
  ExportErrorHandler, ExportHttpRequester, ExportPropertiesDpathExtractor, FunnelsDpathExtractor,
  FunnelsHttpRequester, FunnelsSubstreamPartitionRouter, MixpanelHttpRequester, PropertiesTransformation,
} from '../../dist/connectors/mixpanel/source_mixpanel/components.js';

const configuration = { credentials: { project_id: 42 }, start_date: '2024-01-01', end_date: '2024-01-31',
  attribution_window: 2, export_lookback_window: 3600, page_size: 10 };
const init = { configuration, urlBase: 'https://example.com/api/', path: '/export', parameters: {} };
const context = { streamSlice: { start_time: '2024-01-10T00:00:00Z' } };

test('Mixpanel requesters build project, engagement, funnel and export parameters', () => {
  assert.equal(new MixpanelHttpRequester(init).getUrl(), 'https://example.com/api/export');
  assert.equal(new MixpanelHttpRequester({ ...init, url: 'https://other.example/' }).getUrl(), 'https://other.example/');
  assert.throws(() => new MixpanelHttpRequester({ configuration }).getUrl(), /url_base/u);
  assert.deepEqual(new MixpanelHttpRequester(init).getRequestParams(context), { project_id: 42 });
  assert.deepEqual(new EngagesHttpRequester(init).getRequestParams(context), {
    project_id: 42, where: 'properties["$last_seen"] >= "2024-01-10T00:00:00Z"',
  });
  assert.match(new EngagesHttpRequester(init).getRequestParams({ streamSlice: {} }).where, /2024-01-01/u);
  assert.deepEqual(new AnnotationsHttpRequester(init).getRequestParams(context), {});
  assert.deepEqual(new FunnelsHttpRequester(init).getRequestParams(context), { project_id: 42, unit: 'day' });
  assert.deepEqual(new ExportHttpRequester(init).getRequestParams(context), { project_id: 42, from_date: '2024-01-08',
    to_date: '2024-01-31', where: 'properties["$time"]>=datetime(1704841200)' });
  assert.throws(() => new ExportHttpRequester(init).getRequestParams({ streamSlice: {} }), /start time/u);
  assert.throws(() => new ExportHttpRequester({ ...init, configuration: { ...configuration, end_date: '' } })
    .getRequestParams(context), /end_date/u);
});

test('Mixpanel extracts, transforms and paginates component responses', () => {
  assert.deepEqual(new EngagePropertiesDpathExtractor().extractRecords({ results: { a: { type: 'string' }, b: null } }),
    [{ properties: [{ name: 'a', type: 'string' }, { name: 'b' }] }]);
  assert.deepEqual(new FunnelsDpathExtractor().extractRecords({ data: { results: { '$total': {}, '2024-01-01': { count: 2 } } } }),
    [{ date: '2024-01-01', count: 2 }]);
  assert.deepEqual(new ExportDpathExtractor().extractRecords([{ id: 1 }, null, { id: 2 }]), [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(new ExportPropertiesDpathExtractor().extractRecords({ a: 1, b: 2 }), [{ properties: [{ name: 'a' }, { name: 'b' }] }]);
  assert.deepEqual(new EngageTransformation().transform({ '$distinct_id': 'id', '$properties': { '$city': 'City02', age: 2 } }, {}),
    { distinct_id: 'id', city: 'City02', age: 2 });
  const transform = new PropertiesTransformation({ parameters: { properties_field: 'properties' } });
  const result = transform.transform({ properties: { '$City': 1, City: 2, city: 3 } }, {});
  assert.deepEqual(Object.values(result.properties).sort(), [1, 2, 3]);
  const overlapping = transform.transform({ properties: { '$a': 1, A: 2, _a: 3, a: 4 } }, {});
  assert.deepEqual(Object.values(overlapping.properties).sort(), [1, 2, 3, 4]);
  assert.equal(new Set(Object.keys(overlapping.properties).map((name) => name.toLowerCase())).size, 4);
  assert.deepEqual(transform.transform({ properties: null }, {}), { properties: null });
  const pagination = new EngagePaginationStrategy(init);
  assert.equal(pagination.getPageSize(), 10);
  assert.deepEqual(pagination.nextPageToken({ page: 0, total: 21, session_id: 'session' }, new Response(), {}),
    { session_id: 'session', page: 1, total: 21 });
  assert.equal(pagination.nextPageToken({ page: 2 }, new Response(), { nextPageToken: { total: 21 } }), undefined);
});

test('Mixpanel partitions and retries using parent data', async () => {
  const parent = async function* () {
    yield { record: { id: 1, funnel_id: 7, name: 'Signup' }, streamPartition: {} };
    yield { record: {}, streamPartition: { id: 2, funnel_id: 8 } };
    yield { record: {}, streamPartition: {} };
  };
  async function collect(iterator) { const result = []; for await (const item of iterator) result.push(item); return result; }
  const cohort = new CohortMembersSubstreamPartitionRouter({});
  assert.deepEqual(await collect(cohort.streamSlices({ readParentStreamRecords: parent })),
    [{ partition: { id: 1 } }, { partition: { id: 2 } }]);
  assert.deepEqual(cohort.requestBodyJson({ streamPartition: { id: 1 } }), { filter_by_cohort: '{"id":1}' });
  assert.throws(() => cohort.requestBodyJson({ streamPartition: {} }), /cohort id/u);
  assert.deepEqual(await collect(new FunnelsSubstreamPartitionRouter({}).streamSlices({ readParentStreamRecords: parent })),
    [{ partition: { funnel_id: 7 }, cursorSlice: { funnel_name: 'Signup' } },
      { partition: { funnel_id: 8 }, cursorSlice: {} }]);
  const handler = new ExportErrorHandler({});
  assert.equal(handler.interpretResponse({ error: new Error('offline') }).action, 'RETRY');
  assert.equal(handler.interpretResponse({ response: new Response('', { status: 429 }) }).action, 'RATE_LIMITED');
  assert.equal(handler.interpretResponse({ response: new Response('', { status: 503 }) }).action, 'RETRY');
  assert.equal(handler.interpretResponse({ response: new Response('', { status: 400 }) }).action, 'FAIL');
  assert.equal(handler.backoffTime({ attemptCount: 1 }), 30);
  assert.equal(handler.backoffTime({ attemptCount: 10 }), 600);
});
