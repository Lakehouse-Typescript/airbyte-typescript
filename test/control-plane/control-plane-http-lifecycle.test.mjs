import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { startControlPlane } from '../../dist/control-plane/start.js';

const manifest = { type: 'DeclarativeSource', spec: { type: 'Spec', connection_specification: { type: 'object' } },
  check: { type: 'CheckStream', stream_names: ['items'] }, streams: [{ type: 'DeclarativeStream', name: 'items',
    json_schema: { type: 'object' }, retriever: { type: 'SimpleRetriever',
      requester: { type: 'HttpRequester', url: 'https://example.com/items' },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }] };

test('HTTP routes manage workspace definitions and run a file sync', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-http-lifecycle-'));
  const key = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  let server;
  t.after(async () => {
    await server?.close();
    if (key === undefined) delete process.env.AIRBYTE_SECRETS_KEY;
    else process.env.AIRBYTE_SECRETS_KEY = key;
    await rm(directory, { recursive: true, force: true });
  });
  server = await startControlPlane({ port: 0, dataDirectory: directory, databasePath: ':memory:',
    apiAuthentication: false, connectorRegistryUrl: '0' });
  async function request(method, path, body, expected = 200) {
    const response = await fetch(server.url + path, { method,
      ...(body === undefined ? {} : { headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }) });
    const text = await response.text();
    assert.equal(response.status, expected, method + ' ' + path + ': ' + text);
    return text ? JSON.parse(text) : undefined;
  }
  const workspace = await request('POST', '/workspaces', { name: 'HTTP workspace' });
  const base = '/workspaces/' + workspace.workspaceId;
  assert.equal((await request('GET', base)).name, 'HTTP workspace');
  assert.equal((await request('PATCH', base, { name: 'Updated workspace' })).name, 'Updated workspace');
  await request('PUT', base + '/oauthCredentials', { actorType: 'source', name: 'fixture',
    configuration: { client_id: 'id', client_secret: 'secret' } });
  const tag = await request('POST', '/tags', { workspaceId: workspace.workspaceId, name: 'Production', color: '00ff00' });
  assert.equal((await request('GET', '/tags/' + tag.tagId)).name, 'Production');
  await request('DELETE', '/tags/' + tag.tagId, undefined, 204);

  for (const role of ['sources', 'destinations']) {
    const path = base + '/definitions/' + role;
    const definition = await request('POST', path, { name: 'Custom ' + role,
      dockerRepository: 'example/' + role, dockerImageTag: '1' });
    assert.equal((await request('GET', path)).data.length, 1);
    assert.equal((await request('GET', path + '/' + definition.id)).id, definition.id);
    assert.equal((await request('PUT', path + '/' + definition.id,
      { name: 'Updated ' + role, dockerImageTag: '2' })).dockerImageTag, '2');
    await request('DELETE', path + '/' + definition.id);
  }
  await request('GET', base + '/definitions/unknown', undefined, 404);
  const declarative = base + '/definitions/declarative_sources';
  const { yaml } = await request('POST', declarative + '/format', { manifest });
  assert.deepEqual(await request('POST', declarative + '/parse', { yaml }), manifest);
  const definition = await request('POST', declarative, { name: 'Declarative', manifest });
  assert.equal((await request('GET', declarative)).data.length, 1);
  assert.equal((await request('GET', declarative + '/' + definition.id)).id, definition.id);
  assert.equal((await request('PUT', declarative + '/' + definition.id, { manifest })).version, definition.version + 1);
  await request('DELETE', declarative + '/' + definition.id);

  const sourcePath = join(directory, 'input.jsonl');
  const destinationPath = join(directory, 'output.jsonl');
  await writeFile(sourcePath, '{"id":1}\n');
  const source = await request('POST', '/sources', { name: 'Input', sourceType: 'jsonl-file',
    connector: { kind: 'builtin', id: 'jsonl-file' }, workspaceId: workspace.workspaceId,
    configuration: { path: sourcePath, stream_name: 'items' } });
  const destination = await request('POST', '/destinations', { name: 'Output', destinationType: 'jsonl-file',
    connector: { kind: 'builtin', id: 'jsonl-file' }, workspaceId: workspace.workspaceId,
    configuration: { path: destinationPath } });
  assert.equal((await request('GET', '/sources/' + source.sourceId + '/spec')).protocol_version, '0.19.0');
  assert.ok((await request('GET', '/destinations/' + destination.destinationId + '/spec')).connectionSpecification);
  await request('GET', '/destinations/' + destination.destinationId + '/catalog', undefined, 501);
  assert.equal((await request('POST', '/sources/check_connection', { sourceId: source.sourceId })).status, 'SUCCEEDED');
  assert.equal((await request('POST', '/destinations/check_connection',
    { destinationId: destination.destinationId })).status, 'SUCCEEDED');
  const streams = await request('GET', '/streams?sourceId=' + source.sourceId + '&destinationId=' + destination.destinationId);
  assert.equal(streams.streams[0].streamName, 'items');
  const connection = await request('POST', '/connections', { name: 'File sync',
    sourceId: source.sourceId, destinationId: destination.destinationId,
    configurations: { streams: [{ name: 'items', syncMode: 'full_refresh_append' }] } });
  assert.equal((await request('GET', '/connections/' + connection.connectionId)).name, 'File sync');
  const job = await request('POST', '/jobs', { connectionId: connection.connectionId, jobType: 'sync' });
  let result;
  for (let i = 0; i < 200; i++) {
    result = await request('GET', '/jobs/' + job.id);
    if (['succeeded', 'failed', 'cancelled'].includes(result.status)) break;
    await delay(25);
  }
  assert.equal(result.status, 'succeeded', JSON.stringify(result));
  assert.match(await readFile(destinationPath, 'utf8'), /"id":1/u);
  assert.ok(Array.isArray((await request('GET', '/jobs/' + job.id + '/events')).data));
  assert.ok((await request('GET', '/jobs/' + job.id + '/attempts')).length > 0);
  const metrics = await fetch(server.url + '/metrics');
  assert.equal(metrics.status, 200);
  assert.match(await metrics.text(), /airbyte_/u);
  await request('DELETE', '/connections/' + connection.connectionId, undefined, 204);
  await request('DELETE', '/sources/' + source.sourceId, undefined, 204);
  await request('DELETE', '/destinations/' + destination.destinationId, undefined, 204);
  await request('DELETE', base, undefined, 204);
});
