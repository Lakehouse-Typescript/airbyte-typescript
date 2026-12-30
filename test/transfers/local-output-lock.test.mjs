import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, readlink, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { CsvFileDestination } from '../../dist/connectors/csv-file.js';
import { JsonlFileDestination } from '../../dist/connectors/jsonl-file.js';
import { acquireLocalFileLock, localOutputLockPath } from '../../dist/core/local-file-lock.js';
import { runLocalSync } from '../../dist/engine/sync.js';
import { JsonlFileSource } from '../../dist/connectors/jsonl-file.js';

const catalog = (mode = 'append') => ({ streams: [{ stream: { name: 'items',
  json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
  sync_mode: 'full_refresh', destination_sync_mode: mode }] });
const record = (id) => ({ type: 'RECORD', record: { stream: 'items', data: { id }, emitted_at: 1 } });

async function holdOutputLock(path) {
  const moduleUrl = new URL('../../dist/core/local-file-lock.js', import.meta.url).href;
  const child = spawn(process.execPath, ['--input-type=module', '-e',
    `import { acquireLocalFileLock } from ${JSON.stringify(moduleUrl)};
     const release = await acquireLocalFileLock(process.argv[1]);
     process.stdout.write('ready\\n');
     process.stdin.resume(); process.stdin.on('end', () => release());`, path],
  { stdio: ['pipe', 'pipe', 'pipe'] });
  const exit = once(child, 'exit');
  const [output] = await once(child.stdout, 'data');
  assert.match(output.toString(), /ready/u);
  return { child, exit };
}

test('file destinations wait across processes and release locks after process exit', { timeout: 10000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-output-lock-'));
  const path = join(directory, 'output.jsonl');
  const { child, exit } = await holdOutputLock(path);
  let finished = false;
  const write = (async () => {
    for await (const _ of new JsonlFileDestination().write({ path }, catalog(), [record(1)])) {}
    finished = true;
  })();
  try {
    await delay(120);
    assert.equal(finished, false);
    child.kill('SIGKILL');
    await exit;
    await write;
    assert.equal(JSON.parse((await readFile(path, 'utf8')).trim()).data.id, 1);
  } finally {
    child.kill('SIGKILL');
    await exit.catch(() => undefined);
    await write.catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
});

test('cancelling a cross-process wait leaves the next writer able to proceed', { timeout: 10000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-output-cancel-'));
  const path = join(directory, 'output');
  const { child, exit } = await holdOutputLock(path);
  const controller = new AbortController();
  try {
    const waiting = acquireLocalFileLock(path, controller.signal);
    const rejected = assert.rejects(waiting, /cancelled/u);
    await delay(100);
    controller.abort(new Error('cancelled'));
    await rejected;
    const next = acquireLocalFileLock(path);
    child.stdin.end();
    await exit;
    const release = await next;
    release();
  } finally {
    controller.abort();
    child.kill('SIGKILL');
    await exit.catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
});

test('file replacement and clearing preserve destination symlinks', { skip: process.platform === 'win32' }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-output-link-'));
  try {
    const target = join(directory, 'target');
    const alias = join(directory, 'alias');
    await writeFile(target, 'old');
    await symlink(target, alias);
    const csv = new CsvFileDestination();
    for await (const _ of csv.write({ path: alias }, catalog('overwrite'), [record(2)])) {}
    assert.equal(await readlink(alias), target);
    assert.match(await readFile(target, 'utf8'), /id\r\n2\r\n/u);
    await writeFile(target, '{"stream":"items","data":{"id":2}}\n');
    await new JsonlFileDestination().clear({ path: alias }, catalog());
    assert.equal(await readlink(alias), target);
    await assert.rejects(readFile(target), { code: 'ENOENT' });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('rejects a source that points at the destination lock before checking it', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-output-collision-'));
  try {
    const path = join(directory, 'output');
    const sourcePath = await localOutputLockPath(path);
    await writeFile(sourcePath, '{"id":1}\n');
    await assert.rejects(runLocalSync({ source: new JsonlFileSource(), destination: new JsonlFileDestination(),
      sourceConfig: { path: sourcePath }, destinationConfig: { path } }), /source and destination lock/u);
    assert.equal(await readFile(sourcePath, 'utf8'), '{"id":1}\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});
