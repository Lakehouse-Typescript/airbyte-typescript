import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

async function read(body, recordsPath) {
  const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' },
    url: () => 'https://example.com/items', ...(recordsPath === undefined ? {} : { recordsPath }) });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } }, streams: [stream],
    client: new HttpClient({ maxRetries: 0, fetcher: async () => Response.json(body) }) });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const records = [];
  for await (const message of source.read({}, catalog)) if (message.type === 'RECORD') records.push(message.record.data);
  return records;
}

test('selects default response shapes and validates explicit record paths', async () => {
  const rows = [{ id: 1 }, { id: 2 }];
  for (const body of [rows, { data: rows }, { results: rows }, { items: rows }]) assert.deepEqual(await read(body), rows);
  assert.deepEqual(await read(null), []);
  assert.deepEqual(await read({ id: 1, data: 'value' }), [{ id: 1, data: 'value' }]);
  assert.deepEqual(await read({ nested: { rows } }, ['nested', 'rows']), rows);
  await assert.rejects(read('value'), /JSON object or array/u);
  await assert.rejects(read([1]), /record at index 0 must be an object/u);
  await assert.rejects(read({ nested: {} }, ['nested', 'rows']), /selection must resolve to an array/u);
});
