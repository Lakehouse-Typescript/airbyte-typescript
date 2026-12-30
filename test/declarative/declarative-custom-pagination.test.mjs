import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

function source(Strategy, fetcher, className = 'Pages') {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
        paginator: { type: 'DefaultPaginator', pagination_strategy: { type: 'CustomPaginationStrategy', class_name: className,
          $parameters: { initial: '{{ config.initial }}' } },
        page_size_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'limit' },
        page_token_option: { type: 'RequestOption', inject_into: 'request_parameter', field_name: 'token' } },
      } }],
  }, { customPaginationStrategyClasses: new Map([['Pages', Strategy]]), client: new HttpClient({ maxRetries: 0, fetcher }) });
}

async function read(reader) {
  const config = { initial: 'first' };
  const catalog = await reader.discover(config);
  const rows = [];
  for await (const message of await reader.read(config, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') rows.push(message.record.data);
  }
  return rows;
}

test('custom pagination receives page context and stops on an empty token', async () => {
  const contexts = [];
  const requests = [];
  class Pages {
    constructor({ parameters, streamName }) {
      assert.equal(streamName, 'items');
      this.initial = parameters.initial;
    }
    getInitialToken() { return { token: this.initial }; }
    getPageSize() { return 2; }
    async nextPageToken(body, response, context, records) {
      assert.equal(response.status, 200);
      assert.equal(context.configuration.initial, 'first');
      assert.equal(context.streamName, 'items');
      assert.equal(context.pageSize, 2);
      assert.equal(context.pageRecordCount, records.length);
      assert.deepEqual(context.lastRecord, records.at(-1));
      contexts.push(context);
      return body.next ? { token: body.next } : {};
    }
  }
  const reader = source(Pages, async (input) => {
    const query = new URL(input).searchParams;
    requests.push([query.get('token'), query.get('limit')]);
    return query.get('token') === 'first'
      ? Response.json({ rows: [{ id: 1 }, { id: 2 }], next: 'second' })
      : Response.json({ rows: [{ id: 3 }] });
  });
  assert.deepEqual(await read(reader), [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.deepEqual(requests, [['first', '2'], ['second', '2']]);
  assert.equal(contexts[0].pageNumber, 0);
  assert.deepEqual(contexts[1].nextPageToken, { token: 'second' });
});

test('custom pagination validates implementations and token shapes', async () => {
  const never = async () => assert.fail('Invalid pagination must not send requests');
  await assert.rejects(read(source(class {}, never, 'Missing')), /not loaded/u);
  await assert.rejects(read(source(class {}, never)), /must implement nextPageToken/u);
  await assert.rejects(read(source(class { getInitialToken() { return []; } nextPageToken() {} }, never)), /initial token/u);
  await assert.rejects(read(source(class { nextPageToken() { return []; } }, async () => Response.json({ rows: [] }))), /next page token/u);
});
