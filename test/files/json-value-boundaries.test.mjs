import assert from 'node:assert/strict';
import { Writable } from 'node:stream';
import test from 'node:test';
import { assertAirbyteMessage, isAirbyteMessage } from '../../dist/protocol/messages.js';
import { writeAirbyteMessage } from '../../dist/protocol/jsonl.js';
import { runLocalSync } from '../../dist/engine/sync.js';

const record = (data) => ({ type: 'RECORD', record: { stream: 'items', emitted_at: 1, data } });
const sink = () => new Writable({ write(_chunk, _encoding, callback) { callback(); } });

test('protocol output rejects values JSON would change or omit', async () => {
  const cycle = {}; cycle.self = cycle;
  const sparse = []; sparse.length = 2; sparse[1] = 'x';
  const accessor = Object.defineProperty({}, 'value', { enumerable: true, get() { throw new Error('getter ran'); } });
  const customJson = Object.defineProperty({}, 'toJSON', { value: () => 'changed' });
  const proxy = new Proxy({}, { getPrototypeOf() { throw new Error('trap ran'); } });
  const extraArray = [1]; extraArray.extra = 2;
  for (const value of [NaN, Infinity, -Infinity, undefined, 1n, () => 1, Symbol('x'),
    new Date(), cycle, sparse, extraArray, accessor, customJson, proxy, { [Symbol('x')]: 1 }]) {
    const message = record({ nested: value });
    assert.equal(isAirbyteMessage(message), false);
    assert.throws(() => assertAirbyteMessage(message), /JSON|serializ/iu);
    await assert.rejects(writeAirbyteMessage(sink(), message), /JSON|serializ/iu);
  }
  const shared = { value: 1 };
  assert.doesNotThrow(() => assertAirbyteMessage(record({ a: shared, b: shared, empty: Object.create(null) })));
  assert.throws(() => assertAirbyteMessage(record({ outer: [{ id: NaN }] })),
    /\["record"\]\["data"\]\["outer"\]\[0\]\["id"\]/u);
});

test('in-process sync rejects invalid records before the destination receives them', async () => {
  const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append'] });
  const check = () => ({ status: 'SUCCEEDED' });
  const source = { spec, check, discover: () => ({ streams: [stream] }), async *read() { yield record({ id: NaN }); } };
  let received = false;
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const _message of messages) received = true;
  } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {} }), /JSON|serializ/iu);
  assert.equal(received, false);
});

test('transforms and checkpoints retain the same JSON boundary', async () => {
  assert.throws(() => assertAirbyteMessage({ type: 'STATE', state: {
    type: 'LEGACY', data: { cursor: Infinity },
  } }), /JSON.*cursor/u);
  let received = false;
  const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
  const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
    supported_destination_sync_modes: ['append'] });
  const check = () => ({ status: 'SUCCEEDED' });
  const source = { spec, check, discover: () => ({ streams: [stream] }), async *read() { yield record({ id: 1 }); } };
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const _message of messages) received = true;
  } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
    transformRecord: (input) => ({ ...input, data: { id: undefined } }),
  }), /JSON.*id/u);
  assert.equal(received, false);
});

test('validation handles deeply nested values without recursive calls', async () => {
  const { jsonValueError } = await import('../../dist/core/json-value.js');
  let value = 1;
  for (let i = 0; i < 10000; i += 1) value = { next: value };
  assert.equal(jsonValueError(value), undefined);
  value.next = NaN;
  assert.match(jsonValueError(value), /JSON.*next/u);
});
