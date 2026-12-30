import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function manifest() {
  const stream = (name) => ({
    name,
    json_schema: { type: 'object', properties: { id: { type: 'string' } } },
    retriever: {
      requester: { url: `https://example.com/${name}` },
      record_selector: { extractor: { field_path: ['rows'] } },
    },
  });
  return {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [
      { type: 'DeclarativeStream', ...stream('items') },
      { type: 'ConditionalStreams', condition: '{{ config.get("include_details") }}',
        streams: [stream('details'), stream('history')] },
    ],
  };
}

test('discovers and reads conditional streams using the current configuration', async () => {
  const requests = [];
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input) => {
    const path = new URL(input).pathname;
    requests.push(path);
    return Response.json({ rows: [{ id: path.slice(1) }] });
  } });
  const source = new DeclarativeManifestSource(manifest(), { client });

  for (const include_details of [false, true, false]) {
    const config = { include_details };
    const catalog = await source.discover(config);
    const names = catalog.streams.map((stream) => stream.name);
    assert.deepEqual(names, include_details ? ['items', 'details', 'history'] : ['items']);
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    requests.length = 0;
    const configured = { streams: catalog.streams.map((stream) => ({
      stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    })) };
    const records = [];
    for await (const message of await source.read(config, configured)) {
      if (message.type === 'RECORD') records.push([message.record.stream, message.record.data.id]);
    }
    assert.deepEqual(requests, names.map((name) => '/' + name));
    assert.deepEqual(records, names.map((name) => [name, name]));
  }
});

test('validates conditional stream definitions before evaluating them', async () => {
  const invalidStreams = manifest();
  invalidStreams.streams[1].streams = null;
  await assert.rejects(new DeclarativeManifestSource(invalidStreams).discover({ include_details: false }),
    /ConditionalStreams streams must be an array/u);

  const missingCondition = manifest();
  delete missingCondition.streams[1].condition;
  await assert.rejects(new DeclarativeManifestSource(missingCondition).discover({}),
    /ConditionalStreams.*condition/u);

  const invalidEntry = manifest();
  invalidEntry.streams[1].streams = [null];
  await assert.rejects(new DeclarativeManifestSource(invalidEntry).discover({ include_details: true }),
    /ConditionalStreams stream/u);
});
