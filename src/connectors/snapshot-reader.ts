import { createHash } from 'node:crypto';
import { posix } from 'node:path';
import { ConfigurationError } from '../core/errors.js';
import type { FileBasedFile, FileBasedStreamReader } from './file-based.js';

/** Structural subset of the OpenDAL receipt and reader APIs. */
export interface ObjectSnapshot {
  readonly store: string;
  readonly path: string;
  readonly size: number;
  readonly version: string | null;
  readonly etag: string | null;
}

export interface SnapshotSource extends AsyncIterable<Uint8Array> {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
}

export interface SnapshotStorage {
  openSnapshot(snapshot: ObjectSnapshot, options?: { signal?: AbortSignal }): SnapshotSource;
}

export interface SnapshotFile {
  readonly snapshot: ObjectSnapshot;
  readonly modifiedAt?: string | Date;
}

function digest(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

/** Read the exact revisions named by the caller. The caller owns the storage handle. */
export function snapshotFileReader(
  storage: SnapshotStorage,
  files: Iterable<SnapshotFile>,
): FileBasedStreamReader {
  const entries = new Map<string, { snapshot: ObjectSnapshot; file: FileBasedFile }>();
  for (const { snapshot, modifiedAt } of files) {
    if (!snapshot || typeof snapshot !== 'object') throw new ConfigurationError('Expected an OpenDAL snapshot');
    const { store, path, size, version, etag } = snapshot;
    if (typeof store !== 'string' || !store.trim() || typeof path !== 'string'
      || path.includes('\\') || path.includes('\0') || path.split('/').some(part => !part || part === '.' || part === '..')
      || !Number.isSafeInteger(size) || size < 0
      || version !== null && (typeof version !== 'string' || !version.trim() || /[\x00-\x1f\x7f]/u.test(version))
      || etag !== null && (typeof etag !== 'string' || !/^"[\x21\x23-\x7e\x80-\xff]*"$/u.test(etag))
      || (version === null || version === 'null') && etag === null) {
      throw new ConfigurationError('Expected an OpenDAL file snapshot with a size and version or strong ETag');
    }
    const timestamp = modifiedAt === undefined ? 0
      : modifiedAt instanceof Date ? modifiedAt.getTime() : typeof modifiedAt === 'string' ? Date.parse(modifiedAt) : NaN;
    if (!Number.isFinite(timestamp)) throw new ConfigurationError('Snapshot modifiedAt must be a valid datetime');
    // Keep storage roots private and the file URI stable across revisions.
    const uri = `opendal://${digest(store)}/${path.split('/').map(encodeURIComponent).join('/')}`;
    if (entries.has(uri)) throw new ConfigurationError(`Duplicate snapshot URI: ${uri}`);
    entries.set(uri, {
      snapshot: Object.freeze({ store, path, size, version, etag }),
      file: {
        uri, relativePath: path, name: posix.basename(path), sizeBytes: size,
        version: digest(JSON.stringify([version, etag])),
        modifiedAt: new Date(timestamp).toISOString(),
        modifiedAtReliable: modifiedAt !== undefined,
      },
    });
  }

  function lookup(file: FileBasedFile, signal?: AbortSignal): ObjectSnapshot {
    signal?.throwIfAborted();
    const entry = entries.get(file.uri);
    if (!entry || entry.file.version !== file.version || entry.snapshot.size !== file.sizeBytes
      || entry.snapshot.path !== file.relativePath || entry.file.name !== file.name) {
      throw new ConfigurationError('Snapshot file is unknown or changed during the sync');
    }
    return entry.snapshot;
  }

  function open(snapshot: ObjectSnapshot, signal?: AbortSignal): SnapshotSource {
    const source = storage.openSnapshot(snapshot, signal === undefined ? {} : { signal });
    if (source.size !== snapshot.size) throw new Error('Snapshot size changed during the sync');
    return source;
  }

  return {
    supportsUrls: false,
    async *listFiles(_configuration, stream, signal) {
      signal?.throwIfAborted();
      if (stream.urls !== undefined) throw new ConfigurationError('Snapshot file streams use globs');
      const patterns = stream.globs === undefined ? ['**/*'] : stream.globs;
      if (!Array.isArray(patterns) || !patterns.length || !patterns.every((pattern): pattern is string =>
        typeof pattern === 'string' && !!pattern.trim() && !pattern.startsWith('/') && !pattern.includes('\0')
        && !pattern.split(/[\\/]/u).includes('..'))) {
        throw new ConfigurationError('Snapshot streams require non-empty relative glob patterns');
      }
      for (const { file } of entries.values()) {
        signal?.throwIfAborted();
        if (patterns.some(pattern => posix.matchesGlob(file.relativePath, pattern))) yield { ...file };
      }
    },
    async *openFile(_configuration, file, signal) {
      const snapshot = lookup(file, signal);
      let remaining = snapshot.size;
      for await (const chunk of open(snapshot, signal)) {
        signal?.throwIfAborted();
        if (!(chunk instanceof Uint8Array) || chunk.byteLength > remaining) throw new Error('Invalid snapshot bytes');
        remaining -= chunk.byteLength;
        yield chunk;
      }
      signal?.throwIfAborted();
      if (remaining) throw new Error('Incomplete snapshot body');
    },
    async readFileRange(_configuration, file, startByte, endByte, signal) {
      const snapshot = lookup(file, signal);
      if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
        || startByte < 0 || endByte < startByte || endByte > snapshot.size) {
        throw new ConfigurationError('File byte range is outside the known file size');
      }
      const length = endByte - startByte;
      if (!length) return new Uint8Array();
      const bytes = await open(snapshot, signal).readRange(startByte, length, signal);
      signal?.throwIfAborted();
      if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) throw new Error('Incorrect snapshot range size');
      return bytes;
    },
  };
}
