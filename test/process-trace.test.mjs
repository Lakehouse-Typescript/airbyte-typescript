import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { SyncError } from '../dist/core/errors.js';
import { runLocalSync } from '../dist/engine/sync.js';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../dist/runtime/process-actor.js';

const replies = {
  spec: { type: 'SPEC', spec: { protocol_version: '0.19.0', connectionSpecification: { type: 'object' } } },
  check: { type: 'CONNECTION_STATUS', connectionStatus: { status: 'SUCCEEDED' } },
  sourceDiscover: { type: 'CATALOG', catalog: { streams: [] } },
  destinationDiscover: { type: 'DESTINATION_CATALOG', destination_catalog: { operations: [] } },
};
const errorTrace = { type: 'TRACE', trace: { type: 'ERROR', emitted_at: 1,
  error: { message: 'Connection expired', failure_type: 'config_error', internal_message: 'private detail' } } };
const estimate = { type: 'TRACE', trace: { type: 'ESTIMATE', emitted_at: 1,
  estimate: { name: 'items', type: 'STREAM', row_estimate: 2 } } };

function command(reply, traces, onMessage) {
  const lines = [reply, ...traces].map((message) => JSON.stringify(message)).join('\n');
  return { command: process.execPath, args: ['-e', `process.stdout.write(${JSON.stringify(lines + '\n')})`, '--'], onMessage };
}

for (const [name, Actor, method, reply] of [
  ['source spec', ProcessAirbyteSource, 'spec', replies.spec],
  ['destination spec', ProcessAirbyteDestination, 'spec', replies.spec],
  ['source check', ProcessAirbyteSource, 'check', replies.check],
  ['destination check', ProcessAirbyteDestination, 'check', replies.check],
  ['source discovery', ProcessAirbyteSource, 'discover', replies.sourceDiscover],
  ['destination discovery', ProcessAirbyteDestination, 'discover', replies.destinationDiscover],
]) {
  test(name + ' fails when the connector emits an error trace', async () => {
    const actor = new Actor(command(reply, [errorTrace]));
    await assert.rejects(() => method === 'spec' ? actor.spec() : actor[method]({}), (error) => error instanceof SyncError
      && error.failureType === 'config_error' && /Connection expired/u.test(error.message)
      && !/private detail/u.test(error.message));
  });
}

test('non-error traces do not prevent a successful check', async () => {
  const observed = [];
  const actor = new ProcessAirbyteSource(command(replies.check, [estimate], (message) => observed.push(message)));
  assert.deepEqual(await actor.check({}), replies.check.connectionStatus);
  assert.deepEqual(observed, [replies.check, estimate]);
});

for (const actor of ['source', 'destination']) {
  test(`an incomplete ${actor} process shuts down with unread output`, { timeout: 5000 }, async () => {
    const trace = { type: 'TRACE', trace: { type: 'STREAM_STATUS', emitted_at: 1,
      stream_status: { stream_descriptor: { name: 'items' }, status: 'INCOMPLETE' } } };
    // Leave a second chunk behind the trace while the observer is busy.
    const script = `console.log(${JSON.stringify(JSON.stringify(trace))}); console.log('x'.repeat(96 * 1024))`;
    const child = { command: process.execPath, args: ['-e', script, '--'] };
    const spec = () => replies.spec.spec;
    const check = () => replies.check.connectionStatus;
    const discover = () => ({ streams: [{ name: 'items', json_schema: { type: 'object' },
      supported_sync_modes: ['full_refresh'] }] });
    const source = actor === 'source'
      ? Object.assign(new ProcessAirbyteSource(child), { spec, check, discover })
      : { spec, check, discover, async *read() {} };
    const destination = actor === 'destination'
      ? Object.assign(new ProcessAirbyteDestination(child), { spec, check })
      : { spec, check, async *write(_config, _catalog, messages) { for await (const _ of messages) {} } };
    const observed = [];
    await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
      onMessage: async (event) => { await delay(80); observed.push(event); },
    }), /INCOMPLETE.*items/u);
    assert.deepEqual(observed, [{ actor, message: trace }]);
  });
}
