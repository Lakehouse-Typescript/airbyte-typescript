import assert from 'node:assert/strict';
import test from 'node:test';
import { BasicAuthenticator, HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

function fixture(rows, authenticator) {
  const requests = [];
  const stream = new HttpStream({ name: 'items', jsonSchema: { type: 'object' }, cursorField: ['updated_at'],
    url: () => 'https://example.com/items', recordsPath: ['rows'] });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (_url, init) => {
    requests.push(new Headers(init.headers));
    return Response.json({ rows });
  } });
  const source = new HttpApiSource({ specification: { connectionSpecification: { type: 'object' } },
    streams: [stream], client, ...(authenticator === undefined ? {} : { authenticator }) });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  return { source, catalog, requests };
}

test('HTTP basic authentication sends configured UTF-8 credentials', async () => {
  const { source, catalog, requests } = fixture([{ updated_at: '2025-01-01' }], new BasicAuthenticator('user', 'password'));
  const config = { user: 'élise', password: 'local:password' };
  for await (const _message of source.read(config, catalog)) {}
  assert.equal(requests[0].get('authorization'), 'Basic ' + Buffer.from('élise:local:password').toString('base64'));
  await assert.rejects(async () => {
    for await (const _message of source.read({ user: 'élise' }, catalog)) {}
  }, /password/u);
  assert.equal(requests.length, 1);
});

test('HTTP cursors compare supported date strings and reject type changes', async () => {
  const dates = fixture([{ updated_at: '2025-01-01 12:00:00 GMT' },
    { updated_at: '2025-01-01T13:00:00Z' }, { updated_at: '2025-01-01 11:30:00 GMT' }]);
  let checkpoint;
  for await (const message of dates.source.read({}, dates.catalog)) if (message.type === 'STATE') checkpoint = message.state;
  assert.equal(checkpoint.stream.stream_state.updated_at, '2025-01-01T13:00:00Z');
  const mixed = fixture([{ updated_at: 10 }, { updated_at: '11' }]);
  await assert.rejects(async () => {
    for await (const _message of mixed.source.read({}, mixed.catalog)) {}
  }, /Cursor values changed type/u);
});
