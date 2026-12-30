import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpApiSource, HttpClient, HttpStream } from '../../dist/connectors/http.js';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { compareIsoDatetimes } from '../../dist/core/iso-datetime.js';

const specification = { connectionSpecification: { type: 'object' } };

function sourceFor(rows, ordered = false) {
  const stream = new HttpStream({
    name: 'items', jsonSchema: { type: 'object' }, cursorField: ['updated_at'],
    checkpointInterval: 1, ...(ordered ? { checkpointOnSliceComplete: false } : {}),
    url: () => 'https://example.com/items', recordsPath: ['rows'],
  });
  const client = new HttpClient({ fetcher: async () => Response.json({ rows }) });
  const source = new HttpApiSource({ specification, streams: [stream], client });
  const catalog = { streams: [{ stream: source.discover({}).streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  return { source, catalog };
}

test('HTTP cursors retain fractional seconds beyond milliseconds', async () => {
  const { source, catalog } = sourceFor([
    { updated_at: '2025-01-01T12:00:00.123001Z' },
    { updated_at: '2025-01-01T12:00:00.123010Z' },
    { updated_at: '2025-01-01T12:00:00.123999Z' },
  ]);
  let checkpoint;
  for await (const message of source.read({}, catalog)) if (message.type === 'STATE') checkpoint = message.state;
  assert.equal(checkpoint.stream.stream_state.updated_at, '2025-01-01T12:00:00.123999Z');
});

test('ordered HTTP cursors detect submillisecond reversals', async () => {
  const { source, catalog } = sourceFor([
    { updated_at: '2025-01-01T12:00:00.123999Z' },
    { updated_at: '2025-01-01T12:00:00.123001Z' },
  ], true);
  await assert.rejects(async () => {
    for await (const _message of source.read({}, catalog)) {}
  }, /out of order/u);
});

test('HTTP cursors compare offsets and equivalent fractional representations', async () => {
  const { source, catalog } = sourceFor([
    { updated_at: '2025-01-01T13:00:00.100000+01:00' },
    { updated_at: '2025-01-01T12:00:00.100001Z' },
    { updated_at: '2025-01-01T12:00:00.1000000Z' },
  ]);
  let checkpoint;
  for await (const message of source.read({}, catalog)) if (message.type === 'STATE') checkpoint = message.state;
  assert.equal(checkpoint.stream.stream_state.updated_at, '2025-01-01T12:00:00.100001Z');
});

test('HTTP cursors reject impossible ISO calendar dates before emitting records or checkpoints', async () => {
  for (const updated_at of ['2025-02-30T12:00:00Z', '2025-13-01', '1900-02-29']) {
    const { source, catalog } = sourceFor([{ updated_at }]);
    const emitted = [];
    await assert.rejects(async () => {
      for await (const message of source.read({}, catalog)) emitted.push(message);
    }, /invalid ISO calendar date/u);
    assert.deepEqual(emitted, []);
  }
});

test('HTTP cursors validate saved dates before advancing them', async () => {
  const { source, catalog } = sourceFor([{ updated_at: '2025-03-01T12:00:00Z' }]);
  const saved = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' },
    stream_state: { updated_at: '2025-02-30T12:00:00Z' } } };
  const emitted = [];
  await assert.rejects(async () => {
    for await (const message of source.read({}, catalog, [saved])) emitted.push(message);
  }, /invalid ISO calendar date/u);
  assert.deepEqual(emitted, []);
});

test('ISO comparison preserves precision across offsets and dates', () => {
  assert.equal(compareIsoDatetimes('1969-12-31T23:59:59.999999999Z', '1970-01-01T00:00:00Z'), -1);
  assert.equal(compareIsoDatetimes('2025-01-01T00:30:00.000001+0130', '2024-12-31T23:00:00.0000010Z'), 0);
  assert.equal(compareIsoDatetimes('2025-01-01T12:00:00.1', '2025-01-01T12:00:00.100000Z'), 0);
  assert.equal(compareIsoDatetimes('2025-01-01T12:00:00.000000001Z', '2025-01-01T12:00:00.000000002Z'), -1);
  assert.equal(compareIsoDatetimes('2025-01-01', '2025-01-02'), -1);
  assert.equal(compareIsoDatetimes('not a date', '2025-01-01'), undefined);
});

test('ISO comparison rejects impossible calendar dates', () => {
  assert.equal(compareIsoDatetimes('2025-02-30T12:00:00Z', '2025-03-02T12:00:00Z'), undefined);
  assert.equal(compareIsoDatetimes('1900-02-29', '1900-03-01'), undefined);
  assert.equal(compareIsoDatetimes('2000-02-29', '2000-03-01'), -1);
});

async function declarativeSourceFor(rows, cursorOverrides = {}) {
  const client = new HttpClient({ fetcher: async () => Response.json({ rows }) });
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      incremental_sync: { type: 'DatetimeBasedCursor', cursor_field: 'updated_at',
        datetime_format: '%Y-%m-%dT%H:%M:%S.%f%z', start_datetime: '2020-01-01', end_datetime: '2020-01-15',
        ...cursorOverrides },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } },
    }],
  }, { client });
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  return { source, configured };
}

test('declarative datetime cursors retain fractional precision', async () => {
  const rows = [
    { updated_at: '2020-01-10T12:00:00.123000001Z' },
    { updated_at: '2020-01-10T12:00:00.123000002Z' },
  ];
  const { source, configured } = await declarativeSourceFor(rows);
  let checkpoint;
  for await (const message of await source.read({}, configured)) if (message.type === 'STATE') checkpoint = message.state;
  assert.equal(checkpoint.stream.stream_state.updated_at, rows[1].updated_at);
});

test('declarative datetime cursors reject impossible dates before checkpointing', async () => {
  const { source, configured } = await declarativeSourceFor([{ updated_at: '2020-02-30T12:00:00Z' }]);
  const checkpoints = [];
  await assert.rejects(async () => {
    for await (const message of await source.read({}, configured)) {
      if (message.type === 'STATE') checkpoints.push(message.state);
    }
  }, /datetime|cursor/u);
  assert.deepEqual(checkpoints, []);
});

test('declarative cursors reject impossible dates in custom formats', async () => {
  const { source, configured } = await declarativeSourceFor([{ updated_at: '02/30/2020' }], {
    datetime_format: '%m/%d/%Y', cursor_datetime_formats: ['%m/%d/%Y'],
  });
  await assert.rejects(async () => {
    for await (const _message of await source.read({}, configured)) {}
  }, /datetime|cursor/u);
});

test('declarative cursors retain valid fallback timezone names', async () => {
  const value = '2020-01-10 12:00:00 PST';
  const { source, configured } = await declarativeSourceFor([{ updated_at: value }], {
    datetime_format: '%Y-%m-%d %H:%M:%S %Z',
  });
  let checkpoint;
  for await (const message of await source.read({}, configured)) {
    if (message.type === 'STATE') checkpoint = message.state;
  }
  assert.equal(checkpoint.stream.stream_state.updated_at, value);
});

test('client-side filtering accepts precise records after a saved cursor', async () => {
  const rows = [
    { updated_at: '2020-01-10T12:00:00.123000Z' },
    { updated_at: '2020-01-10T12:00:00.123001100Z' },
  ];
  const { source, configured } = await declarativeSourceFor(rows, { is_client_side_incremental: true });
  const saved = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' },
    stream_state: { updated_at: '2020-01-10T12:00:00.123001Z' } } };
  const delivered = [];
  for await (const message of await source.read({}, configured, [saved])) {
    if (message.type === 'RECORD') delivered.push(message.record.data);
  }
  assert.deepEqual(delivered, [rows[1]]);
});
