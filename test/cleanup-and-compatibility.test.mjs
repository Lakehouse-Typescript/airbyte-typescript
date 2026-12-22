import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { rethrowAfterCleanup, runCleanups, runConcurrentCleanups, throwCollectedErrors } from '../dist/core/cleanup.js';
import { ProtocolCompatibilityError } from '../dist/core/errors.js';
import { syncLocalDirectory } from '../dist/core/local-file-sync.js';
import {
  assertSupportedAirbyteProtocolVersion,
  DEFAULT_AIRBYTE_PROTOCOL_VERSION,
  SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE,
} from '../dist/protocol/compatibility.js';

test('sequential cleanup runs every step and preserves failures in order', async () => {
  const first = new Error('first');
  const calls = [];
  await assert.rejects(runCleanups(
    () => { calls.push('a'); throw first; },
    async () => { calls.push('b'); },
    () => { calls.push('c'); throw 'last'; },
  ), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors, [first, 'last']);
    assert.match(error.message, /first.*last/u);
    return true;
  });
  assert.deepEqual(calls, ['a', 'b', 'c']);
  await assert.rejects(runCleanups(() => { throw first; }, () => {}), (error) => error === first);
  await runCleanups();
  assert.doesNotThrow(() => throwCollectedErrors([], 'cleanup'));
  assert.throws(() => throwCollectedErrors([first], 'cleanup'), (error) => error === first);
});

test('concurrent cleanup waits for every step and reports failures in input order', async () => {
  const calls = [];
  const first = new Error('first');
  const second = new Error('second');
  await assert.rejects(runConcurrentCleanups(
    async () => { calls.push('start'); await new Promise((resolve) => setImmediate(resolve)); calls.push('end'); throw first; },
    () => { calls.push('second'); throw second; },
  ), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors, [first, second]);
    return true;
  });
  assert.deepEqual(calls, ['start', 'second', 'end']);
  await runConcurrentCleanups(() => {}, async () => {});
});

test('cleanup failures retain the original operation error as the cause', async () => {
  const operation = new Error('operation');
  const cleanup = new Error('cleanup');
  await assert.rejects(rethrowAfterCleanup(operation, () => {}), (error) => error === operation);
  await assert.rejects(rethrowAfterCleanup(operation, () => { throw cleanup; }, () => { throw 'close'; }), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.equal(error.cause, operation);
    assert.deepEqual(error.errors, [operation, cleanup, 'close']);
    assert.match(error.message, /operation.*cleanup.*close/u);
    return true;
  });
});

test('protocol versions accept supported boundaries and build metadata', () => {
  assert.equal(DEFAULT_AIRBYTE_PROTOCOL_VERSION, '0.2.0');
  assert.deepEqual(SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE, { minimum: '0.0.0', maximum: '0.19.0' });
  for (const version of [undefined, '0.0.0', '0.2.0', '0.19.0', '0.19.0-rc.1', '0.19.0+build.01']) {
    assert.doesNotThrow(() => assertSupportedAirbyteProtocolVersion({ protocol_version: version }));
  }
  for (const version of ['0.0.0-rc.1', '0.19.1', '0.20.0-alpha', '1.0.0', '999999999999999999999.0.0']) {
    assert.throws(() => assertSupportedAirbyteProtocolVersion({ protocol_version: version }, 'Source'),
      (error) => error instanceof ProtocolCompatibilityError && /Source.*outside the supported range/u.test(error.message));
  }
});

test('protocol versions reject malformed declarations with the connector label', () => {
  for (const version of ['', '01.2.3', '0.1', '0.1.0-01', '0.1.0+', ' 0.1.0', 123, {}]) {
    assert.throws(() => assertSupportedAirbyteProtocolVersion({ protocol_version: version }, 'Destination'),
      (error) => error instanceof ProtocolCompatibilityError && /Destination.*invalid/u.test(error.message));
  }
});

test('local directory synchronization propagates missing paths', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-directory-sync-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await syncLocalDirectory(directory);
  await assert.rejects(syncLocalDirectory(join(directory, 'missing')), { code: 'ENOENT' });
});

test('local directory synchronization handles unsupported Windows errors', {
  skip: process.platform !== 'linux',
}, async () => {
  await assert.rejects(syncLocalDirectory('/dev/null'), { code: 'EINVAL' });
  const platform = Object.getOwnPropertyDescriptor(process, 'platform');
  try {
    Object.defineProperty(process, 'platform', { value: 'win32' });
    await syncLocalDirectory('/dev/null');
    await assert.rejects(syncLocalDirectory('/airbyte-missing-directory'), { code: 'ENOENT' });
  } finally {
    Object.defineProperty(process, 'platform', platform);
  }
});
