import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function fixture(fetcher) {
  const requester = (path, method = 'GET') => ({ type: 'HttpRequester',
    url: 'https://example.com/' + path, http_method: method });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      retriever: {
        type: 'AsyncRetriever', creation_requester: requester('create', 'POST'),
        polling_requester: requester('poll'), abort_requester: requester('abort', 'POST'),
        delete_requester: requester('delete', 'DELETE'),
        download_requester: requester('download/{{ download_target }}'),
        status_extractor: { type: 'DpathExtractor', field_path: ['status'] },
        download_target_extractor: { type: 'DpathExtractor', field_path: ['targets'] },
        status_mapping: { running: ['running'], completed: ['done'], failed: ['failed'], timeout: ['timeout'] },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } },
      } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
  return source;
}

async function read(source, signal, onMessage) {
  const discovered = await source.discover({});
  for await (const message of await source.read({}, { streams: [{ stream: discovered.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] }, undefined, signal)) {
    await onMessage?.(message);
  }
}

async function advancePolling(t, operation) {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let settled = false;
  const result = operation().finally(() => { settled = true; });
  // Attach a handler while polling is driven so failures remain observed.
  const observed = result.then((value) => ({ value }), (error) => ({ error }));
  for (let step = 0; !settled && step < 200; step += 1) {
    await setImmediate();
    t.mock.timers.tick(5_000);
  }
  assert.equal(settled, true, 'operation did not settle while polling');
  const outcome = await observed;
  if ('error' in outcome) throw outcome.error;
  return outcome.value;
}

test('cancellation while polling aborts and deletes the created job', async () => {
  const calls = [];
  let created;
  const creation = new Promise((resolve) => { created = resolve; });
  const source = fixture(async (url, init) => {
    const path = new URL(url).pathname;
    calls.push([path, init.signal?.aborted ?? false]);
    if (path === '/create') { created(); return Response.json({ id: 'job' }); }
    return Response.json({});
  });
  const controller = new AbortController();
  const result = read(source, controller.signal);
  const rejected = assert.rejects(result, /cancelled/u);
  await creation;
  await setImmediate();
  controller.abort(new Error('cancelled'));
  await rejected;
  assert.deepEqual(calls, [['/create', false], ['/abort', false], ['/delete', false]]);
});

test('a failed abort still deletes the job and preserves cancellation', async () => {
  const calls = [];
  let created;
  const creation = new Promise((resolve) => { created = resolve; });
  const source = fixture(async (url, init) => {
    const path = new URL(url).pathname;
    calls.push([path, init.signal?.aborted ?? false]);
    if (path === '/create') created();
    if (path === '/abort') return new Response('abort unavailable', { status: 400 });
    return Response.json({ id: 'job' });
  });
  const controller = new AbortController();
  const rejected = assert.rejects(read(source, controller.signal), /cancelled/u);
  await creation;
  await setImmediate();
  controller.abort(new Error('cancelled'));
  await rejected;
  assert.deepEqual(calls, [['/create', false], ['/abort', false], ['/delete', false]]);
});

test('stopping during the first download deletes a multi-target job once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const calls = [];
  let created;
  const creation = new Promise((resolve) => { created = resolve; });
  const source = fixture(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    if (path === '/create') { created(); return Response.json({ id: 'job' }); }
    if (path === '/poll') return Response.json({ status: 'done', targets: ['one', 'two'] });
    if (path.startsWith('/download/')) return Response.json({ rows: [{ id: 1 }] });
    return Response.json({});
  });
  const discovered = await source.discover({});
  const iterator = (await source.read({}, { streams: [{ stream: discovered.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] }))[Symbol.asyncIterator]();
  const next = iterator.next();
  await creation;
  await setImmediate();
  t.mock.timers.tick(5000);
  const first = await next;
  assert.equal(first.value.type, 'RECORD');
  await iterator.return();
  assert.deepEqual(calls, ['/create', '/poll', '/download/one', '/delete']);
});

test('a completed job downloads every target before deleting once', async (t) => {
  const calls = [];
  const records = [];
  const source = fixture(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    if (path === '/poll') return Response.json({ status: 'done', targets: ['one', 'two'] });
    if (path.startsWith('/download/')) return Response.json({ rows: [{ id: path.split('/').at(-1) }] });
    return Response.json({ id: 'job' });
  });
  await advancePolling(t, () => read(source, undefined, (message) => {
    if (message.type === 'RECORD') records.push(message.record.data);
  }));
  assert.deepEqual(records, [{ id: 'one' }, { id: 'two' }]);
  assert.deepEqual(calls, ['/create', '/poll', '/download/one', '/download/two', '/delete']);
});

test('failed jobs are deleted before each retry', async (t) => {
  const calls = [];
  const source = fixture(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    if (path === '/poll') return Response.json({ status: 'failed' });
    return Response.json({ id: 'job' });
  });
  await assert.rejects(advancePolling(t, () => read(source)), /failed after 3 attempts/u);
  assert.deepEqual(calls, Array.from({ length: 3 }, () => ['/create', '/poll', '/delete']).flat());
});

test('connection checks delete their job after checking the first target', async (t) => {
  const calls = [];
  const source = fixture(async (url) => {
    const path = new URL(url).pathname;
    calls.push(path);
    if (path === '/poll') return Response.json({ status: 'done', targets: ['one', 'two'] });
    return Response.json({ rows: [] });
  });
  const status = await advancePolling(t, () => source.check({}));
  assert.equal(status.status, 'SUCCEEDED');
  assert.deepEqual(calls, ['/create', '/poll', '/download/one', '/delete']);
});
