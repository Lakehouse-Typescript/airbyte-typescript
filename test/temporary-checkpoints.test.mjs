import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readdir, rm, stat, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { TemporaryValueStore } from '../dist/core/temporary-values.js';

const execute = promisify(execFile);

test('spills snapshots privately and preserves lookup and insertion order', async () => {
  const parent = await mkdtemp(join(tmpdir(), 'airbyte-checkpoint-test-'));
  const store = new TemporaryValueStore({ temporaryParent: parent, memoryLimitEntries: 2 });
  try {
    const value = { offset: 1, nested: { value: 'original' }, bytes: Buffer.from([0, 255]) };
    store.set('first', value);
    value.nested.value = 'changed';
    store.set('second', { offset: 2 });
    assert.deepEqual(await readdir(parent), []);
    store.set('third', { offset: 3 });
    const [directory] = await readdir(parent);
    assert.match(directory, /^airbyte-values-/u);
    if (process.platform !== 'win32') {
      assert.equal((await stat(join(parent, directory))).mode & 0o777, 0o700);
      assert.equal((await stat(join(parent, directory, 'values.db'))).mode & 0o777, 0o600);
    }
    assert.deepEqual(store.get('first'), { offset: 1, nested: { value: 'original' }, bytes: Buffer.from([0, 255]) });
    const returned = store.get('first');
    returned.nested.value = 'mutated';
    assert.equal(store.get('first').nested.value, 'original');
    store.set('second', { offset: 20 });
    assert.equal(store.delete('first'), true);
    assert.equal(store.delete('missing'), false);
    store.set('first', { offset: 10 });
    assert.deepEqual([...store], [{ offset: 20 }, { offset: 3 }, { offset: 10 }]);
  } finally {
    store[Symbol.dispose]();
    store[Symbol.dispose]();
    assert.deepEqual(await readdir(parent), []);
    await rm(parent, { recursive: true, force: true });
  }
  assert.throws(() => store.get('first'), /closed/u);
});

test('spills oversized entries and retains memory snapshots if storage cannot be created', async () => {
  const parent = await mkdtemp(join(tmpdir(), 'airbyte-checkpoint-test-'));
  const store = new TemporaryValueStore({ temporaryParent: join(parent, 'missing'), memoryLimitBytes: 40 });
  try {
    store.set('small', 1);
    assert.throws(() => store.set('large', 'x'.repeat(100)), /ENOENT/u);
    assert.equal(store.get('small'), 1);
    assert.equal(store.get('large'), undefined);
    assert.deepEqual(await readdir(parent), []);
    assert.throws(() => store.set('bad', () => {}));
    assert.deepEqual([...store], [1]);
  } finally {
    store[Symbol.dispose]();
    await rm(parent, { recursive: true, force: true });
  }
});

test('cleans checkpoint storage after publication, source failure, abort, and acknowledgement failure', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-checkpoint-integration-'));
  const temporary = join(root, 'temporary');
  await mkdir(temporary);
  const fixture = fileURLToPath(new URL('./fixtures/checkpoint-spill.mjs', import.meta.url));
  try {
    for (const mode of ['success', 'source-error', 'incomplete', 'abort', 'ack-error']) {
      await execute(process.execPath, [fixture, root, mode], {
        env: { ...process.env, TMPDIR: temporary, TMP: temporary, TEMP: temporary },
        maxBuffer: 1024 * 1024,
      });
      assert.deepEqual(await readdir(temporary), [], mode);
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
