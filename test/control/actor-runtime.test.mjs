import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import test from 'node:test';
import { ConfigurationError } from '../../dist/core/errors.js';
import { runDestinationActor, runSourceActor } from '../../dist/runtime/actor.js';

const spec = { protocol_version: '0.19.0', connectionSpecification: { type: 'object',
  required: ['token'], properties: { token: { type: 'string' } } } };
const stream = { name: 'items', json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
  supported_sync_modes: ['full_refresh'] };
const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
const record = { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 123 } };
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };
const log = { type: 'LOG', log: { level: 'INFO', message: 'ready' } };

function io(messages = []) {
  let output = '', error = '';
  const sink = (write) => new Writable({ write(chunk, _encoding, done) { write(chunk.toString()); done(); } });
  return {
    streams: { input: Readable.from(messages.map((message) => JSON.stringify(message) + '\n')),
      output: sink((chunk) => { output += chunk; }), error: sink((chunk) => { error += chunk; }) },
    result: () => ({ output: output.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line)), error }),
  };
}

test('source and destination actors exchange protocol messages and report errors', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-actors-'));
  try {
    const configPath = join(directory, 'config.json'), catalogPath = join(directory, 'catalog.json');
    const statePath = join(directory, 'state.json');
    await Promise.all([writeFile(configPath, JSON.stringify({ token: 'fixture' })),
      writeFile(catalogPath, JSON.stringify(catalog)), writeFile(statePath, JSON.stringify(state))]);
    let readState, received;
    const source = { spec: () => spec, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [stream] }),
      async *read(config, _catalog, states) {
        assert.equal(config.token, 'fixture'); readState = states;
        yield record; yield { type: 'STATE', state };
      } };
    const destination = { spec: () => spec, check: () => ({ status: 'SUCCEEDED' }),
      discover: () => ({ operations: [] }), async *write(_config, _catalog, messages, onMessage) {
        received = [];
        await onMessage(log);
        for await (const message of messages) {
          received.push(message);
          if (message.type === 'STATE') { await onMessage(message); yield message.state; }
        }
      } };
    for (const actor of [runSourceActor, runDestinationActor]) {
      const target = actor === runSourceActor ? source : destination;
      for (const [args, type] of [[['spec'], 'SPEC'], [['check', '--config', configPath], 'CONNECTION_STATUS'],
        [['discover', '--config', configPath], actor === runSourceActor ? 'CATALOG' : 'DESTINATION_CATALOG']]) {
        const capture = io();
        assert.equal(await actor(target, args, capture.streams), 0);
        assert.equal(capture.result().output[0].type, type);
        assert.equal(capture.result().error, '');
      }
    }
    const sourceOutput = io();
    assert.equal(await runSourceActor(source, ['read', '--config', configPath, '--catalog', catalogPath, '--state', statePath],
      sourceOutput.streams), 0);
    assert.deepEqual(sourceOutput.result().output, [record, { type: 'STATE', state }]);
    assert.deepEqual(readState, [state]);
    const destinationOutput = io([record, { type: 'STATE', state }]);
    assert.equal(await runDestinationActor(destination, ['write', '--config', configPath, '--catalog', catalogPath],
      destinationOutput.streams), 0);
    assert.deepEqual(received, [record, { type: 'STATE', state }]);
    assert.deepEqual(destinationOutput.result().output, [log, { type: 'STATE', state }]);

    const invalidConfig = join(directory, 'invalid.json');
    await writeFile(invalidConfig, '{}');
    const failedCheck = io();
    assert.equal(await runSourceActor(source, ['check', '--config', invalidConfig], failedCheck.streams), 0);
    assert.equal(failedCheck.result().output[0].connectionStatus.status, 'FAILED');
    const failedDestination = io();
    const checking = { ...destination, check: () => { throw new ConfigurationError('invalid configuration'); } };
    assert.equal(await runDestinationActor(checking, ['check', '--config', configPath], failedDestination.streams), 0);
    assert.equal(failedDestination.result().output[0].connectionStatus.message, 'invalid configuration');

    for (const [actor, target, args, message] of [
      [runSourceActor, source, ['write'], /destination actors/u],
      [runDestinationActor, destination, ['read'], /source actors/u],
      [runDestinationActor, { ...destination, discover: undefined }, ['discover'], /not available/u],
      [runSourceActor, source, ['check'], /--config is required/u],
      [runSourceActor, source, ['check', '--config'], /Expected a value/u],
      [runSourceActor, source, ['check', '--unknown', 'x'], /Unknown option/u],
      [runDestinationActor, destination, ['spec', 'extra'], /Unexpected argument/u],
    ]) {
      const capture = io();
      assert.equal(await actor(target, args, capture.streams), 1);
      assert.match(capture.result().error, message);
    }
    const invalidCallback = io();
    const badDestination = { ...destination, async *write(_config, _catalog, _messages, onMessage) { await onMessage(record); } };
    assert.equal(await runDestinationActor(badDestination, ['write', '--config', configPath, '--catalog', catalogPath],
      invalidCallback.streams), 1);
    assert.match(invalidCallback.result().error, /through its message callback/u);
    const controller = new AbortController();
    controller.abort(new Error('cancelled'));
    const aborted = io();
    assert.equal(await runSourceActor(source, ['spec'], aborted.streams, controller.signal), 1);
    assert.match(aborted.result().error, /cancelled/u);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
