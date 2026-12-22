import { mkdir, open, rename, rm } from 'node:fs/promises';
import { closeSync, openSync } from 'node:fs';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import Database from 'better-sqlite3';
import { ConfigurationError } from '../core/errors.js';
import { rethrowAfterCleanup } from '../core/cleanup.js';
import { canonicalLocalPath } from '../core/local-path.js';
import { syncLocalDirectory } from '../core/local-file-sync.js';
import { readUtf8File } from '../core/utf8-file.js';
import { assertAirbyteMessage } from '../protocol/messages.js';
import { parseAirbyteStateFile } from './state-file.js';
import type { AirbyteStateMessage } from '../protocol/types.js';
import type { StateStore } from '../engine/sync.js';

export class FileStateStore implements StateStore {
  constructor(readonly path: string) {}

  get localFilePath(): string {
    return this.path;
  }

  async localFileLockPath(): Promise<string> {
    return `${await canonicalLocalPath(this.path)}.airbyte-lock.sqlite`;
  }

  async acquireLock(signal?: AbortSignal): Promise<() => void> {
    signal?.throwIfAborted();
    const path = await this.localFileLockPath();
    await mkdir(dirname(path), { recursive: true });
    try {
      const descriptor = openSync(path, 'wx', 0o600);
      closeSync(descriptor);
    } catch (error) {
      if (!(typeof error === 'object' && error !== null && 'code' in error && error.code === 'EEXIST')) throw error;
    }
    signal?.throwIfAborted();
    const database = new Database(path, { timeout: 0, fileMustExist: true });
    try {
      database.exec('BEGIN IMMEDIATE');
      signal?.throwIfAborted();
    } catch (error) {
      database.close();
      if (isSqliteBusy(error)) {
        throw new ConfigurationError('Another sync is using this state file. Wait for it to finish and try again.', { cause: error });
      }
      throw error;
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      try {
        database.exec('ROLLBACK');
      } finally {
        database.close();
      }
    };
  }

  async load(): Promise<AirbyteStateMessage[] | undefined> {
    let text: string;
    try {
      text = await readUtf8File(this.path);
    } catch (error) {
      if (isMissingFile(error)) return undefined;
      throw error;
    }

    return parseAirbyteStateFile(text, this.path);
  }

  async save(states: AirbyteStateMessage[]): Promise<void> {
    const lines: string[] = [];
    for (const state of states) {
      const message = { type: 'STATE' as const, state };
      assertAirbyteMessage(message, 'State file checkpoint');
      lines.push(JSON.stringify(message));
    }
    const contents = lines.join('\n');
    const path = await canonicalLocalPath(this.path);
    const directory = dirname(path);
    await mkdir(directory, { recursive: true });
    const temporaryPath = `${path}.${process.pid}.${randomUUID()}.tmp`;
    let temporaryFileCreated = false;
    try {
      const handle = await open(temporaryPath, 'wx', 0o600);
      temporaryFileCreated = true;
      try {
        await handle.writeFile(contents.length > 0 ? `${contents}\n` : '', 'utf8');
        await handle.sync();
      } catch (error) {
        return await rethrowAfterCleanup(error, () => handle.close());
      }
      await handle.close();
      await rename(temporaryPath, path);
      temporaryFileCreated = false;
      await syncLocalDirectory(directory);
    } catch (error) {
      return rethrowAfterCleanup(error, () => temporaryFileCreated ? rm(temporaryPath, { force: true }) : undefined);
    }
  }
}

function isSqliteBusy(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error
    && (error.code === 'SQLITE_BUSY' || error.code === 'SQLITE_LOCKED');
}

function isMissingFile(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}
