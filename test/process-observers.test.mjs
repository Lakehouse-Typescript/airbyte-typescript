import assert from 'node:assert/strict';
import test from 'node:test';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../dist/runtime/process-actor.js';

const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' },
  supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
const record = { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } } };
async function collect(input) {
  const values = [];
  for await (const value of input) values.push(value);
  return values;
}

test('source process observers cannot change records or checkpoints', async () => {
  const source = new ProcessAirbyteSource({ command: process.execPath,
    args: ['-e', `console.log(${JSON.stringify(JSON.stringify(record))}); console.log(${JSON.stringify(JSON.stringify(state))})`, '--'],
    onMessage(message) {
      if (message.type === 'RECORD') message.record.data.id = 99;
      if (message.type === 'STATE') message.state.stream.stream_state.offset = 99;
    } });
  assert.deepEqual(await collect(source.read({}, catalog)), [record, state]);
});

test('destination process observers cannot change acknowledgements or callback messages', async () => {
  const script = `const rl = require('node:readline').createInterface({input:process.stdin});
    rl.on('line', line => { const m = JSON.parse(line); if(m.type === 'STATE') {
      console.log(JSON.stringify({type:'LOG',log:{level:'INFO',message:'ready'}})); console.log(line); } });`;
  const destination = new ProcessAirbyteDestination({ command: process.execPath, args: ['-e', script, '--'],
    onMessage(message) {
      if (message.type === 'STATE') message.state.stream.stream_state.offset = 99;
      if (message.type === 'LOG') message.log.message = 'changed';
    } });
  const observed = [];
  const states = await collect(await destination.write({}, catalog, [record, state], (message) => observed.push(message)));
  assert.deepEqual(states, [state.state]);
  assert.equal(observed[0].log.message, 'ready');
});

test('process specification observers receive a snapshot', async () => {
  const spec = { type: 'SPEC', spec: { protocol_version: '0.19.0', connectionSpecification: { type: 'object' } } };
  const source = new ProcessAirbyteSource({ command: process.execPath,
    args: ['-e', `console.log(${JSON.stringify(JSON.stringify(spec))})`, '--'],
    onMessage(message) { if (message.type === 'SPEC') message.spec.protocol_version = 'changed'; } });
  assert.deepEqual(await source.spec(), spec.spec);
});
