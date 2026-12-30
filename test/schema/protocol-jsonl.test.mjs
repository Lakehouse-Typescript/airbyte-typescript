import assert from 'node:assert/strict';
import { PassThrough, Readable, Writable } from 'node:stream';
import { tmpdir } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { readAirbyteMessages, writeAirbyteMessage } from '../../dist/protocol/jsonl.js';
import { isAirbyteMessage } from '../../dist/protocol/messages.js';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../../dist/runtime/process-actor.js';
import { runLocalSync, SyncAttemptError } from '../../dist/engine/sync.js';

async function collect(input, options) {
  const messages = [];
  for await (const message of readAirbyteMessages(input, options)) messages.push(message);
  return messages;
}

test('accepts ordinary process logs while rejecting malformed protocol messages', async () => {
  const options = { unrecognizedLinesAsLogs: true };
  const messages = await collect(Readable.from(['startup\n{"type":"info","message":"ready"}\n',
    '{"type":"RECORD","record":{"stream":"items","data":{},"emitted_at":1}}\n']), options);
  assert.deepEqual(messages.map((message) => message.type), ['LOG', 'LOG', 'RECORD']);
  for (const line of ['{"type":"RECORD","record":{}}\n', '{"type":"STATE","state":{"type":"STREAM"}}\n',
    '{"type":"STATE","state":{"type":"GLOBAL","global":null}}\n']) {
    await assert.rejects(collect(Readable.from([line]), options), /not a recognized AirbyteMessage/u);
  }
  await assert.rejects(collect(Readable.from(['{"type":"RECORD","record":\n']), options), /Invalid Airbyte JSONL/u);
  assert.equal(isAirbyteMessage({ type: 'STATE', state: { type: 'LEGACY', data: null } }), true);
});

test('rejects malformed recognized messages even when process logs are enabled', async () => {
  const options = { unrecognizedLinesAsLogs: true };
  for (const type of ['RECORD', 'STATE', 'LOG', 'SPEC', 'CONNECTION_STATUS', 'CATALOG', 'TRACE', 'CONTROL', 'DESTINATION_CATALOG']) {
    await assert.rejects(collect(Readable.from([`{"type":"${type}",`]), options), /Invalid Airbyte JSONL/u);
  }
  await assert.rejects(collect(Readable.from([String.raw`{"ty\u0070e":"TR\u0041CE",`]), options), /Invalid Airbyte JSONL/u);
  const messages = await collect(Readable.from(['{"type":"info",\n', '{"type":"info","nested":{"type":"STATE",\n']), options);
  assert.deepEqual(messages.map((message) => message.type), ['LOG', 'LOG']);
});

test('propagates input stream errors', async () => {
  const input = Readable.from((async function* () {
    yield '{"type":"LOG","log":{"level":"INFO","message":"started"}}\n';
    throw new Error('input failed');
  })());
  await assert.rejects(collect(input, { unrecognizedLinesAsLogs: true }), /input failed/u);
  const alreadyFailed = new Readable({ read() {} });
  alreadyFailed.destroy(new Error('already failed'));
  await assert.rejects(collect(alreadyFailed), /already failed/u);
  const interrupted = new PassThrough();
  const reading = collect(interrupted);
  interrupted.write('{"type":"LOG","log":{"level":"INFO","message":"started"}}\n');
  setImmediate(() => interrupted.destroy());
  await assert.rejects(reading, /closed before the stream ended/u);
});

test('propagates output failures and premature closure', async () => {
  const message = { type: 'LOG', log: { level: 'INFO', message: 'hello' } };
  const failing = new Writable({ write(_chunk, _encoding, callback) { callback(new Error('write failed')); } });
  await assert.rejects(writeAirbyteMessage(failing, message), /write failed/u);
  const closing = new Writable({ write() { this.destroy(); } });
  await assert.rejects(writeAirbyteMessage(closing, message), /closed before/u);
  await assert.rejects(writeAirbyteMessage(closing, message), /closed/u);
  let written = false;
  const slow = new Writable({ write(_chunk, _encoding, callback) { setImmediate(() => { written = true; callback(); }); } });
  await writeAirbyteMessage(slow, message);
  assert.equal(written, true);
});

test('fails a connector process that emits a malformed record', async () => {
  const source = new ProcessAirbyteSource({ command: process.execPath,
    args: ['-e', 'console.log(JSON.stringify({type:"RECORD",record:{stream:"items"}}))', '--'] });
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  await assert.rejects(async () => { for await (const _message of source.read({}, catalog)) {} }, /not a recognized AirbyteMessage/u);
});

test('stops a destination process when the source fails', { timeout: 5000 }, async () => {
  const destination = new ProcessAirbyteDestination({ command: process.execPath,
    args: ['-e', 'process.stdin.resume()', '--'] });
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const messages = (async function* () {
    yield { type: 'RECORD', record: { stream: 'items', data: {}, emitted_at: 1 } };
    throw new Error('source failed');
  })();
  const states = await destination.write({}, catalog, messages);
  await assert.rejects(async () => { for await (const _state of states) {} }, /source failed/u);
});

test('reports a destination startup failure instead of a broken pipe', { timeout: 5000 }, async () => {
  const destination = new ProcessAirbyteDestination({ command: `missing-airbyte-command-${process.pid}`, onStderr() {} });
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const messages = (async function* () {
    for (let index = 0; index < 100; index++) {
      yield { type: 'RECORD', record: { stream: 'items', data: { index }, emitted_at: 1 } };
    }
  })();
  const states = await destination.write({}, catalog, messages);
  await assert.rejects(async () => { for await (const _state of states) {} }, (error) => {
    assert.match(error.message, /Could not start connector write command/u);
    assert.equal(error.cause?.code, 'ENOENT');
    return true;
  });
});

test('cancels a pending source when the destination exits early', { timeout: 5000 }, async () => {
  const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
  const specification = { protocol_version: '0.19.0', connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] };
  for (const exitCode of [0, 7]) {
    let cancelled = false;
    const source = {
      spec: () => specification, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [stream] }),
      async *read(_config, _catalog, _state, signal) {
        await new Promise((resolve) => signal.addEventListener('abort', () => { cancelled = true; resolve(); }, { once: true }));
      },
    };
    const destination = new ProcessAirbyteDestination({ command: process.execPath,
      args: ['-e', `process.exit(${exitCode})`, '--'], onStderr() {} }, specification);
    destination.check = () => ({ status: 'SUCCEEDED' });
    await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {} }), (error) => {
      assert.ok(error instanceof SyncAttemptError);
      assert.match(error.message, exitCode === 0 ? /before consuming/u : /exit code 7/u);
      return true;
    });
    assert.equal(cancelled, true);
  }
});

test('completes a process destination after consuming the source', { timeout: 5000 }, async () => {
  const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
  const specification = { protocol_version: '0.19.0', connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 2 } } };
  const source = {
    spec: () => specification, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [stream] }),
    async *read() {
      yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
      yield { type: 'RECORD', record: { stream: 'items', data: { id: 2 }, emitted_at: 1 } };
      yield { type: 'STATE', state };
    },
  };
  const script = `require('node:readline').createInterface({input:process.stdin}).on('line', line => {
    const message = JSON.parse(line); if (message.type === 'STATE') console.log(line);
  })`;
  const destination = new ProcessAirbyteDestination({ command: process.execPath, args: ['-e', script, '--'] }, specification);
  destination.check = () => ({ status: 'SUCCEEDED' });
  const saved = [];
  const result = await runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
    stateStore: { load: async () => undefined, save: async (states) => saved.push(states) } });
  assert.equal(result.recordsCommitted, 2);
  assert.equal(result.checkpointsCommitted, 1);
  assert.deepEqual(saved, [[state]]);
});

test('handles early socket destination exits and delayed source checkpoints', { timeout: 5000 }, async () => {
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };
  const output = `console.log(${JSON.stringify(JSON.stringify({ type: 'STATE', state }))})`;
  for (const exitCode of [0, 7]) {
    const controller = new AbortController();
    const channel = { medium: 'SOCKET', format: 'JSONL', directory: tmpdir(), socketPaths: [], signal: controller.signal,
      abort: () => controller.abort(new Error('channel stopped')) };
    const destination = new ProcessAirbyteDestination({ command: process.execPath,
      args: ['-e', `${output}; process.exit(${exitCode})`, '--'], onStderr() {} });
    const messages = (async function* () {
      if (exitCode === 0) {
        await delay(100);
        yield { type: 'STATE', state };
      } else {
        await new Promise((resolve) => controller.signal.addEventListener('abort', resolve, { once: true }));
      }
    })();
    const states = await destination.write({}, catalog, messages, undefined, undefined, channel);
    const read = async () => { const result = []; for await (const item of states) result.push(item); return result; };
    if (exitCode === 0) assert.deepEqual(await read(), [state]);
    else {
      await assert.rejects(read(), /exited early with code 7/u);
      assert.equal(controller.signal.aborted, true);
    }
  }
});

test('honors either cancellation signal for socket processes', { timeout: 25000 }, async () => {
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const script = 'console.log(JSON.stringify({type:"LOG",log:{level:"INFO",message:"ready"}})); setInterval(()=>{},1000)';
  for (const role of ['source', 'destination']) {
    for (const cancelled of ['connector', 'channel']) {
      const connector = new AbortController();
      const channel = new AbortController();
      const reason = new Error(cancelled + ' cancelled');
      const controller = cancelled === 'connector' ? connector : channel;
      const fallback = setTimeout(() => channel.abort(new Error('fallback timeout')), 4000);
      const config = { medium: 'SOCKET', format: 'JSONL', directory: tmpdir(), socketPaths: [],
        signal: channel.signal, abort: () => channel.abort(new Error('channel stopped')) };
      const command = { command: process.execPath, args: ['-e', script, '--'], onStderr() {},
        onMessage: () => controller.abort(reason) };
      try {
        const operation = async () => {
          if (role === 'source') {
            const source = new ProcessAirbyteSource(command);
            for await (const _ of source.read({}, catalog, undefined, connector.signal, config)) {}
          } else {
            const destination = new ProcessAirbyteDestination(command);
            const messages = (async function* () {
              if (!connector.signal.aborted) {
                await new Promise((resolve) => connector.signal.addEventListener('abort', resolve, { once: true }));
              }
            })();
            const states = await destination.write({}, catalog, messages, undefined, connector.signal, config);
            for await (const _ of states) {}
          }
        };
        await assert.rejects(operation(), (error) => error === reason);
      } finally { clearTimeout(fallback); channel.abort(); connector.abort(); }
    }
  }
});

test('stops descendant processes when a source reader closes early', {
  timeout: 8000, skip: process.platform === 'win32',
}, async () => {
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  const script = `const child = require('node:child_process').spawn(process.execPath,
    ['-e', "process.on('SIGTERM',()=>{}); process.send('ready'); setInterval(()=>{},1000)"],
    {stdio:['ignore','inherit','inherit','ipc']});
    child.once('message',()=>console.log(JSON.stringify({type:'LOG',log:{level:'INFO',message:String(child.pid)}})));
    setInterval(()=>{},1000);`;
  const source = new ProcessAirbyteSource({ command: process.execPath, args: ['-e', script, '--'], onStderr() {} });
  let pid;
  let fallbackUsed = false;
  let fallback;
  let completed = false;
  try {
    for await (const message of source.read({}, catalog)) {
      pid = Number(message.log.message);
      fallback = setTimeout(() => {
        fallbackUsed = true;
        try { process.kill(pid, 'SIGKILL'); } catch {}
      }, 3500);
      break;
    }
    assert.ok(Number.isSafeInteger(pid) && pid > 0);
    assert.equal(fallbackUsed, false);
    completed = true;
  } finally {
    clearTimeout(fallback);
    if (!completed && pid) try { process.kill(pid, 'SIGKILL'); } catch {}
  }
});
