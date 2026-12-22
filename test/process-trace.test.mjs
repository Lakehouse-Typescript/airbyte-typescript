import assert from 'node:assert/strict';
import test from 'node:test';
import { SyncError } from '../dist/core/errors.js';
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
