import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readlink, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runLocalSync } from '../../dist/engine/sync.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';

const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append'] });
const check = () => ({ status: 'SUCCEEDED' });
const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['incremental'],
  source_defined_cursor: true };
const checkpoint = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 1 } } };

test('a local sync holds its state lock until completion or failure', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-sync-lock-'));
  const path = join(directory, 'state.jsonl');
  let started;
  let resume;
  const start = new Promise((resolve) => { started = resolve; });
  const gate = new Promise((resolve) => { resume = resolve; });
  const source = { spec, check, discover: () => ({ streams: [stream] }),
    async *read() { started(); await gate; yield { type: 'STATE', state: checkpoint }; } };
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {}, stateStore: new FileStateStore(path) };
  const first = runLocalSync(options);
  try {
    await start;
    await assert.rejects(runLocalSync({ ...options, stateStore: new FileStateStore(path) }), /Another sync is using/u);
    resume();
    await first;
    assert.deepEqual(await options.stateStore.load(), [checkpoint]);
    const failing = { ...source, async *read() { throw new Error('source failed'); } };
    await assert.rejects(runLocalSync({ ...options, source: failing }), /source failed/u);
    await runLocalSync(options);
  } finally {
    resume();
    await first.catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
});

test('state locks survive contention and release when a process exits', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-process-lock-'));
  const path = join(directory, 'state.jsonl');
  const moduleUrl = new URL('../../dist/state/file-state-store.js', import.meta.url).href;
  const child = spawn(process.execPath, ['--input-type=module', '-e',
    `import { FileStateStore } from ${JSON.stringify(moduleUrl)};
     await new FileStateStore(process.argv[1]).acquireLock();
     process.stdout.write('ready\\n'); setInterval(() => {}, 1000);`, path],
  { stdio: ['ignore', 'pipe', 'pipe'] });
  const exit = once(child, 'exit');
  try {
    const [output] = await once(child.stdout, 'data');
    assert.match(output.toString(), /ready/u);
    const store = new FileStateStore(path);
    await assert.rejects(store.acquireLock(), /Another sync is using/u);
    await assert.rejects(store.acquireLock(), /Another sync is using/u);
    child.kill('SIGKILL');
    await exit;
    const release = await store.acquireLock();
    release();
    release();
  } finally {
    child.kill('SIGKILL');
    await exit.catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
});

test('cancelled syncs release the state lock and reject lock-file collisions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cancel-lock-'));
  const store = new FileStateStore(join(directory, 'state.jsonl'));
  const controller = new AbortController();
  let started;
  const start = new Promise((resolve) => { started = resolve; });
  const source = { spec, check, discover: () => ({ streams: [stream] }),
    async *read(_config, _catalog, _state, signal) {
      started();
      await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }));
    } };
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  } };
  const options = { source, destination, sourceConfig: {}, destinationConfig: {}, stateStore: store };
  try {
    const running = runLocalSync({ ...options, signal: controller.signal });
    await start;
    controller.abort(new Error('cancelled'));
    await assert.rejects(running, /cancelled/u);
    const release = await store.acquireLock();
    release();
    const collidingSource = { ...source, localFilePath: () => store.path + '.airbyte-lock.sqlite' };
    await assert.rejects(runLocalSync({ ...options, source: collidingSource }), /source and state lock/u);
  } finally {
    controller.abort();
    await rm(directory, { recursive: true, force: true });
  }
});

test('state saves preserve symlinks and use the target lock', { skip: process.platform === 'win32' }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-symlink-lock-'));
  const target = join(directory, 'target.jsonl');
  const link = join(directory, 'link.jsonl');
  try {
    const direct = new FileStateStore(target);
    await direct.save([checkpoint]);
    await symlink(target, link);
    const alias = new FileStateStore(link);
    const release = await direct.acquireLock();
    try { await assert.rejects(alias.acquireLock(), /Another sync is using/u); }
    finally { release(); }
    await alias.save([checkpoint]);
    assert.equal(await readlink(link), target);
    assert.deepEqual(await direct.load(), [checkpoint]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
