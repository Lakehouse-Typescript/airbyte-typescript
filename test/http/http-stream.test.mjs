import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';

const specification = { connectionSpecification: { type: 'object' } };

test('replays an interrupted HTTP slice before advancing its cursor', async () => {
  let fail = true;
  const requests = [];
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
    url: () => 'https://example.com/items',
    requestParams: ({ pageNumber, streamState }) => ({ page: pageNumber, since: streamState.seq }),
    nextPageToken: (_body, _response, { pageNumber }) => pageNumber === 0 ? { page: 1 } : undefined,
    recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const query = new URL(url).searchParams;
    const page = Number(query.get('page'));
    requests.push(query.get('since'));
    if (page === 1 && fail) return Response.json({ error: 'fixture failure' }, { status: 400 });
    return Response.json({ rows: page === 0 ? [{ id: 1, seq: 10 }] : [{ id: 2, seq: 4 }] });
  } });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { seq: 2 } } };
  let checkpoint = initial;
  await assert.rejects(async () => {
    for await (const message of source.read({}, catalog, [initial])) {
      if (message.type === 'STATE') checkpoint = message.state;
    }
  }, /400|fixture failure/u);
  assert.equal(checkpoint.stream.stream_state.seq, 2);
  fail = false;
  const ids = [];
  for await (const message of source.read({}, catalog, [checkpoint])) {
    if (message.type === 'RECORD') ids.push(message.record.data.id);
    if (message.type === 'STATE') checkpoint = message.state;
  }
  assert.deepEqual(ids, [1, 2]);
  assert.equal(checkpoint.stream.stream_state.seq, 10);
  assert.deepEqual(requests, ['2', '2', '2', '2']);
});

test('checkpoints only completed groups of ordered cursors across pages', async () => {
  let fail = true;
  const rows = [{ id: 1, seq: 5 }, { id: 2, seq: 5 }, { id: 3, seq: 5 }, { id: 4, seq: 6 }];
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
    checkpointOnSliceComplete: false,
    url: () => 'https://example.com/items',
    requestParams: ({ pageNumber, streamState }) => ({ page: pageNumber, since: streamState.seq ?? 0 }),
    nextPageToken: (_body, _response, { pageNumber }) => pageNumber === 0 ? { page: 1 } : undefined,
    recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const query = new URL(url).searchParams;
    const page = Number(query.get('page'));
    if (page === 1 && fail) return Response.json({ error: 'fixture failure' }, { status: 400 });
    const selected = rows.filter((row) => row.seq > Number(query.get('since')));
    return Response.json({ rows: page === 0 ? selected.slice(0, 2) : selected.slice(2) });
  } });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  let checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { seq: 0 } } };
  await assert.rejects(async () => {
    for await (const message of source.read({}, catalog, [checkpoint])) {
      if (message.type === 'STATE') checkpoint = message.state;
    }
  }, /400|fixture failure/u);
  assert.equal(checkpoint.stream.stream_state.seq, 0);
  fail = false;
  const ids = [];
  const checkpoints = [];
  for await (const message of source.read({}, catalog, [checkpoint])) {
    if (message.type === 'RECORD') ids.push(message.record.data.id);
    if (message.type === 'STATE') checkpoints.push(message.state.stream.stream_state.seq);
  }
  assert.deepEqual(ids, [1, 2, 3, 4]);
  assert.equal(checkpoints.at(-1), 6);
  assert.ok(checkpoints.includes(5));
});

test('keeps concurrent partition checkpoints behind incomplete cursor groups', async () => {
  const partitions = [{ tenant: 'a' }, { tenant: 'b' }];
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
    checkpointOnSliceComplete: false, partitions,
    url: () => 'https://example.com/items',
    requestParams: ({ streamPartition }) => ({ tenant: streamPartition.tenant }),
    recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const tenant = new URL(url).searchParams.get('tenant');
    return Response.json({ rows: [1, 1, 2].map((seq, index) => ({ tenant, seq, index })) });
  } });
  const source = new HttpApiSource({ specification, streams: [stream], client, concurrencyLevel: 2 });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  const counts = { a: 0, b: 0 };
  let final;
  for await (const message of source.read({}, catalog)) {
    if (message.type === 'RECORD') counts[message.record.data.tenant]++;
    if (message.type === 'STATE') {
      final = message.state.stream.stream_state;
      for (const { partition, cursor } of final.states) {
        if (cursor.seq >= 1) assert.ok(counts[partition.tenant] >= 2);
        if (cursor.seq >= 2) assert.equal(counts[partition.tenant], 3);
      }
    }
  }
  assert.deepEqual(counts, { a: 3, b: 3 });
  assert.deepEqual(final.states.map(({ cursor }) => cursor.seq), [2, 2]);
});

test('rejects out-of-order cursors when early checkpoints are enabled', async () => {
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointOnSliceComplete: false,
    url: () => 'https://example.com/items', recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async () =>
    Response.json({ rows: [{ seq: 2 }, { seq: 1 }] }) });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  await assert.rejects(async () => { for await (const _ of source.read({}, catalog)) {} }, /out of order/u);
});

test('holds ordered checkpoints during a pagination replay', async () => {
  let reset = true;
  let replayed = false;
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
    checkpointOnSliceComplete: false, url: () => 'https://example.com/items',
    requestParams: ({ pageNumber }) => ({ page: pageNumber }),
    nextPageToken: (_body, _response, { pageNumber }) => pageNumber === 0 ? { page: 1 } : undefined,
    paginationReset: { action: 'RESET' },
    errorHandler: { maxRetries: 0, maxTimeMs: 0, resolve: ({ response }) => ({
      action: response?.status === 400 ? 'RESET_PAGINATION' : 'SUCCESS',
    }) },
    recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const page = Number(new URL(url).searchParams.get('page'));
    if (page === 1 && reset) { reset = false; return Response.json({}, { status: 400 }); }
    if (page === 0 && !reset) replayed = true;
    return Response.json({ rows: page === 0 ? [{ seq: 5 }, { seq: 6 }] : [{ seq: 6 }, { seq: 7 }] });
  } });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] };
  let cursor;
  for await (const message of source.read({}, catalog)) {
    if (message.type !== 'STATE') continue;
    cursor = message.state.stream.stream_state.seq;
    if (replayed && cursor !== 7) assert.ok(cursor <= 5);
  }
  assert.equal(cursor, 7);
});

test('keeps split-window checkpoints behind groups spanning child windows', async () => {
  for (const partitioned of [false, true]) for (const ordered of [false, true]) {
    let fail = true;
    const stream = new HttpStream({
      name: 'items', jsonSchema: { type: 'object' }, cursorField: ['seq'], checkpointInterval: 1,
      checkpointOnSliceComplete: !ordered, partitions: [{ start: 0, end: 2 }], statePartitioned: partitioned,
      url: () => 'https://example.com/items',
      requestParams: ({ streamPartition, streamState }) => ({ ...streamPartition, since: streamState.seq ?? 0 }),
      requestWindowSplitting: { splitSlice: ({ partition }) => {
        const middle = (partition.start + partition.end) / 2;
        return [{ partition: { start: partition.start, end: middle } }, { partition: { start: middle, end: partition.end } }];
      } },
      errorHandler: { maxRetries: 0, maxTimeMs: 0, resolve: ({ response }) => ({
        action: response?.status === 400 ? 'SPLIT_REQUEST_WINDOW' : response?.ok ? 'SUCCESS' : 'FAIL',
      }) },
      recordsPath: ['rows'],
    });
    const rows = [[{ id: 1, seq: ordered ? 5 : 9 }], [{ id: 2, seq: 5 }, { id: 3, seq: 6 }]];
    const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
      const query = new URL(url).searchParams;
      const start = Number(query.get('start'));
      const end = Number(query.get('end'));
      if (end - start > 1) return Response.json({}, { status: 400 });
      if (start === 1 && fail) return Response.json({}, { status: 500 });
      return Response.json({ rows: rows[start].filter((row) => row.seq > Number(query.get('since'))) });
    } });
    const source = new HttpApiSource({ specification, streams: [stream], client });
    const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['seq'] }] };
    const initial = partitioned
      ? { states: [{ partition: { start: 0, end: 2 }, cursor: { seq: 0 } }], use_global_cursor: false }
      : { seq: 0 };
    let checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: initial } };
    const cursor = () => partitioned ? checkpoint.stream.stream_state.states[0].cursor.seq : checkpoint.stream.stream_state.seq;
    await assert.rejects(async () => {
      for await (const message of source.read({}, catalog, [checkpoint])) {
        if (message.type === 'STATE') checkpoint = message.state;
      }
    });
    assert.equal(cursor(), 0);
    fail = false;
    const ids = [];
    for await (const message of source.read({}, catalog, [checkpoint])) {
      if (message.type === 'RECORD') ids.push(message.record.data.id);
      if (message.type === 'STATE') checkpoint = message.state;
    }
    assert.deepEqual(ids, [1, 2, 3]);
    assert.equal(cursor(), ordered ? 6 : 9);
  }
});

test('merges query chunks using typed composite keys and preserves special fields', async () => {
  const keys = [[0, false], ['', false], ['0', false], ['a,b', 'c'], ['a', 'b,c']];
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, url: () => 'https://example.com/items',
    queryProperties: { mergeKey: ['left', 'right'], getPropertyChunks: () => [['a'], ['b']] },
    requestParams: ({ streamExtraFields }) => ({ chunk: streamExtraFields.query_properties[0] }),
    recordsPath: ['rows'],
  });
  const client = new HttpClient({ maxRetries: 0, fetcher: async (url) => {
    const chunk = new URL(url).searchParams.get('chunk');
    return Response.json({ rows: keys.map(([left, right]) => ({
      left, right, [chunk]: chunk === 'b' ? JSON.parse('{"__proto__":{"safe":true}}') : 1,
    })) });
  } });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'full_refresh',
    destination_sync_mode: 'append' }] };
  const records = [];
  for await (const message of source.read({}, catalog)) if (message.type === 'RECORD') records.push(message.record.data);
  assert.equal(records.length, keys.length);
  for (const [index, record] of records.entries()) {
    assert.deepEqual([record.left, record.right], keys[index]);
    assert.equal(record.a, 1);
    assert.equal(Object.hasOwn(record.b, '__proto__'), true);
    assert.deepEqual(record.b.__proto__, { safe: true });
  }
});
