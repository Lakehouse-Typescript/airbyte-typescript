import assert from 'node:assert/strict';
import test from 'node:test';
import { ConnectorStateManager } from '../../dist/core/state-manager.js';

const stream = (name, namespace, value) => ({ type: 'STREAM', stream: {
  stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) }, stream_state: value,
} });

test('keeps the latest stream state per namespace and isolates returned snapshots', () => {
  const initial = [stream('items', 'a', { cursor: { value: 1 } }), stream('items', 'b', { cursor: 2 }),
    stream('items', 'a', { cursor: { value: 3 } })];
  const manager = new ConnectorStateManager(initial);
  initial[2].stream.stream_state.cursor.value = 99;
  const returned = manager.getStreamState('items', 'a');
  returned.cursor.value = 100;
  assert.deepEqual(manager.getStreamState('items', 'a'), { cursor: { value: 3 } });
  assert.deepEqual(manager.getStreamState('items', 'b'), { cursor: 2 });
  assert.deepEqual(manager.createStreamStateMessage('missing').state.stream, {
    stream_descriptor: { name: 'missing' }, stream_state: {},
  });
  manager.setStreamState('items', 'b', null);
  assert.deepEqual(manager.getStreamState('items', 'b'), {});
  assert.equal(manager.createStreamStateMessage('items', 'b').state.stream.stream_state, null);
});

test('preserves global and legacy state without sharing mutable values', () => {
  const manager = new ConnectorStateManager([{ type: 'GLOBAL', global: {
    shared_state: { lsn: { value: 1 } }, stream_states: [stream('items', undefined, { offset: 2 }).stream],
  } }]);
  manager.getSharedState().lsn.value = 9;
  const snapshot = manager.createGlobalStateMessage();
  snapshot.state.global.stream_states[0].stream_state.offset = 7;
  assert.deepEqual(manager.getSharedState(), { lsn: { value: 1 } });
  assert.deepEqual(manager.getStreamState('items'), { offset: 2 });
  manager.setSharedState(null);
  assert.equal(manager.createGlobalStateMessage().state.global.shared_state, null);
  manager.setSharedState(undefined);
  assert.equal(Object.hasOwn(manager.createGlobalStateMessage().state.global, 'shared_state'), false);

  const legacy = new ConnectorStateManager([{ type: 'LEGACY', data: { offset: 1 } }]);
  legacy.getLegacyState().offset = 2;
  assert.deepEqual(legacy.createLegacyStateMessage().state.data, { offset: 1 });
  legacy.setLegacyState(null);
  assert.equal(legacy.createLegacyStateMessage().state.data, null);
  legacy.setLegacyState(undefined);
  assert.equal(Object.hasOwn(legacy.createLegacyStateMessage().state, 'data'), false);
  assert.throws(() => new ConnectorStateManager([stream('items', undefined, {}), { type: 'LEGACY', data: {} }]), /cannot mix/u);
});
