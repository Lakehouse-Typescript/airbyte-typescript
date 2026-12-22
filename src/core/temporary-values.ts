import Database from 'better-sqlite3';
import { chmodSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { deserialize, serialize } from 'node:v8';

interface TemporaryValueStoreOptions {
  memoryLimitBytes?: number;
  memoryLimitEntries?: number;
  temporaryParent?: string;
}

interface TemporaryValueDatabase {
  directory: string;
  database: Database.Database;
  insert: Database.Statement<[number, string, Buffer]>;
  read: Database.Statement<[string], { value: Buffer }>;
  remove: Database.Statement<[string]>;
  values: Database.Statement<[], { value: Buffer }>;
}

const DEFAULT_MEMORY_BYTES = 1024 * 1024;
const DEFAULT_MEMORY_ENTRIES = 256;

/** A bounded, temporary store for snapshots. */
export class TemporaryValueStore<T> implements Iterable<T>, Disposable {
  private readonly memory = new Map<string, Buffer>();
  private readonly memoryLimitBytes: number;
  private readonly memoryLimitEntries: number;
  private readonly temporaryParent: string;
  private memoryBytes = 0;
  private nextPosition = 0;
  private storage: TemporaryValueDatabase | undefined;
  private disposed = false;

  constructor(options: TemporaryValueStoreOptions = {}) {
    this.memoryLimitBytes = options.memoryLimitBytes ?? DEFAULT_MEMORY_BYTES;
    this.memoryLimitEntries = options.memoryLimitEntries ?? DEFAULT_MEMORY_ENTRIES;
    this.temporaryParent = options.temporaryParent ?? tmpdir();
    for (const limit of [this.memoryLimitBytes, this.memoryLimitEntries]) {
      if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError('Temporary value memory limits must be non-negative integers');
    }
  }

  set(key: string, value: T): void {
    this.assertOpen();
    const snapshot = serialize(value);
    if (this.storage === undefined) {
      const previous = this.memory.get(key);
      const bytes = this.memoryBytes - (previous === undefined ? 0 : previous.length + Buffer.byteLength(key))
        + snapshot.length + Buffer.byteLength(key);
      const entries = this.memory.size + (previous === undefined ? 1 : 0);
      if (bytes <= this.memoryLimitBytes && entries <= this.memoryLimitEntries) {
        this.memory.set(key, snapshot);
        this.memoryBytes = bytes;
        return;
      }
      this.spill();
    }
    this.storage!.insert.run(this.nextPosition++, key, snapshot);
  }

  get(key: string): T | undefined {
    this.assertOpen();
    const snapshot = this.storage === undefined ? this.memory.get(key) : this.storage.read.get(key)?.value;
    return snapshot === undefined ? undefined : deserialize(snapshot) as T;
  }

  delete(key: string): boolean {
    this.assertOpen();
    if (this.storage !== undefined) return this.storage.remove.run(key).changes > 0;
    const snapshot = this.memory.get(key);
    if (snapshot === undefined) return false;
    this.memoryBytes -= snapshot.length + Buffer.byteLength(key);
    return this.memory.delete(key);
  }

  *[Symbol.iterator](): IterableIterator<T> {
    this.assertOpen();
    if (this.storage === undefined) {
      for (const snapshot of this.memory.values()) yield deserialize(snapshot) as T;
    } else {
      for (const row of this.storage.values.iterate()) yield deserialize(row.value) as T;
    }
  }

  [Symbol.dispose](): void {
    if (this.disposed) return;
    this.disposed = true;
    this.memory.clear();
    if (this.storage !== undefined) {
      closeTemporaryDatabase(this.storage.database, this.storage.directory);
      this.storage = undefined;
    }
  }

  private assertOpen(): void {
    if (this.disposed) throw new Error('Temporary value store is closed');
  }

  private spill(): void {
    const directory = mkdtempSync(join(this.temporaryParent, 'airbyte-values-'));
    let database: Database.Database | undefined;
    try {
      const path = join(directory, 'values.db');
      database = new Database(path);
      chmodSync(path, 0o600);
      // This database is disposable and is never used to recover a sync after a crash.
      database.pragma('journal_mode = MEMORY');
      database.pragma('synchronous = OFF');
      database.exec('CREATE TABLE stored_values (position INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE, value BLOB NOT NULL)');
      const insert = database.prepare<[number, string, Buffer]>(`
        INSERT INTO stored_values (position, key, value) VALUES (?, ?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
      `);
      let position = 0;
      database.transaction(() => {
        for (const [key, snapshot] of this.memory) insert.run(position++, key, snapshot);
      })();
      this.storage = {
        directory,
        database,
        insert,
        read: database.prepare<[string], { value: Buffer }>('SELECT value FROM stored_values WHERE key = ?'),
        remove: database.prepare<[string]>('DELETE FROM stored_values WHERE key = ?'),
        values: database.prepare<[], { value: Buffer }>('SELECT value FROM stored_values ORDER BY position'),
      };
      this.nextPosition = position;
      this.memory.clear();
      this.memoryBytes = 0;
    } catch (error) {
      closeTemporaryDatabase(database, directory);
      throw error;
    }
  }
}

function closeTemporaryDatabase(database: Database.Database | undefined, directory: string): void {
  try {
    database?.close();
  } catch {
    process.emitWarning(`Could not close the temporary value database in ${directory}`);
  }
  try {
    rmSync(directory, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 });
  } catch {
    process.emitWarning(`Could not remove temporary value storage in ${directory}`);
  }
}
