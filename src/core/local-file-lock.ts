import { canonicalLocalPath } from './local-path.js';
import { mkdir } from 'node:fs/promises';
import { closeSync, openSync } from 'node:fs';
import { dirname } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import Database from 'better-sqlite3';

const fileLocks = new Map<string, Promise<void>>();

export async function localOutputLockPath(path: string): Promise<string> {
  return `${await canonicalLocalPath(path)}.airbyte-output-lock.sqlite`;
}

export async function acquireLocalFileLock(path: string, signal?: AbortSignal): Promise<() => void> {
  signal?.throwIfAborted();
  const key = await canonicalLocalPath(path);
  signal?.throwIfAborted();
  const previous = fileLocks.get(key) ?? Promise.resolve();
  let releaseCurrent = (): void => undefined;
  const current = new Promise<void>((resolve) => { releaseCurrent = resolve; });
  const tail = previous.then(() => current);
  fileLocks.set(key, tail);
  void tail.then(() => {
    if (fileLocks.get(key) === tail) fileLocks.delete(key);
  });
  let database: InstanceType<typeof Database> | undefined;
  try {
    await waitForPrevious(previous, signal);
    signal?.throwIfAborted();
    const lockPath = await localOutputLockPath(key);
    await mkdir(dirname(lockPath), { recursive: true });
    try {
      const descriptor = openSync(lockPath, 'wx', 0o600);
      closeSync(descriptor);
    } catch (error) {
      if (!hasCode(error, 'EEXIST')) throw error;
    }
    for (;;) {
      signal?.throwIfAborted();
      try {
        database = new Database(lockPath, { timeout: 0, fileMustExist: true });
        database.exec('BEGIN IMMEDIATE');
        signal?.throwIfAborted();
        break;
      } catch (error) {
        database?.close();
        database = undefined;
        if (!hasCode(error, 'SQLITE_BUSY') && !hasCode(error, 'SQLITE_LOCKED')) throw error;
        try {
          await delay(50, undefined, signal === undefined ? undefined : { signal });
        } catch (delayError) {
          signal?.throwIfAborted();
          throw delayError;
        }
      }
    }
  } catch (error) {
    releaseCurrent();
    throw error;
  }
  let released = false;
  return () => {
    if (released) return;
    released = true;
    try {
      database!.exec('ROLLBACK');
    } finally {
      try { database!.close(); } finally { releaseCurrent(); }
    }
  };
}

function hasCode(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === code;
}

async function waitForPrevious(previous: Promise<void>, signal?: AbortSignal): Promise<void> {
  if (signal === undefined) return previous;
  signal.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    void previous.then(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    });
    if (signal.aborted) onAbort();
  });
}
