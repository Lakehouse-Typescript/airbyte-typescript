import { createHash } from 'node:crypto';
import { open, type FileHandle } from 'node:fs/promises';
import { ConfigurationError } from '../core/errors.js';
import type { AirbyteStateMessage, JsonObject } from '../protocol/types.js';

export interface FileSnapshot {
  size_bytes: number;
  sha256: string;
  ends_with_newline: boolean;
  reader_sha256?: string;
}

export interface FileStamp {
  mtimeMs: number;
  ctimeMs: number;
  blockHashes: Buffer[];
}

const snapshotBlockBytes = 1024 * 1024;
const readerChunkBytes = 64 * 1024;
const hashBytes = 32;
const hashesPerGroup = 4096;

export function fileOffsetState(
  states: AirbyteStateMessage[] | undefined,
  name: string,
  namespace: string | undefined,
  offsetField: string,
): { offset: number; snapshot?: FileSnapshot } {
  const matches = (descriptor: { name: string; namespace?: string | null }): boolean =>
    descriptor.name === name && (descriptor.namespace ?? null) === (namespace ?? null);
  const stream = lastMatch(states, (state) => state.type === 'STREAM' && state.stream != null
    && matches(state.stream.stream_descriptor));
  const global = lastMatch(states, (state) => state.type === 'GLOBAL' && state.global != null);
  const legacy = lastMatch(states, (state) => state.type === undefined || state.type === 'LEGACY');
  const blob = stream?.stream != null ? stream.stream.stream_state
    : global?.global != null ? lastMatch(global.global.stream_states, (entry) => matches(entry.stream_descriptor))?.stream_state
      : legacy?.data;
  const offset = blob?.[offsetField];
  const rawSnapshot = blob?.file_snapshot;
  const validOffset = typeof offset === 'number' && Number.isSafeInteger(offset) && offset >= 0;
  if (blob != null && Object.hasOwn(blob, offsetField) && !validOffset) {
    throw new ConfigurationError('File checkpoint is invalid. Reset the stream with a fresh destination or reconcile existing output before replaying.');
  }
  if (rawSnapshot === undefined) {
    return { offset: validOffset ? offset : 0 };
  }
  if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || offset < 0
    || rawSnapshot === null || typeof rawSnapshot !== 'object' || Array.isArray(rawSnapshot)
    || typeof rawSnapshot.size_bytes !== 'number' || !Number.isSafeInteger(rawSnapshot.size_bytes)
    || rawSnapshot.size_bytes < 0 || typeof rawSnapshot.sha256 !== 'string'
    || !/^[a-f0-9]{64}$/u.test(rawSnapshot.sha256) || typeof rawSnapshot.ends_with_newline !== 'boolean'
    || (rawSnapshot.reader_sha256 !== undefined && (typeof rawSnapshot.reader_sha256 !== 'string'
      || !/^[a-f0-9]{64}$/u.test(rawSnapshot.reader_sha256)))) {
    throw new ConfigurationError('File checkpoint is invalid. Reset the stream with a fresh destination or reconcile existing output before replaying.');
  }
  return { offset, snapshot: {
    size_bytes: rawSnapshot.size_bytes,
    sha256: rawSnapshot.sha256,
    ends_with_newline: rawSnapshot.ends_with_newline,
    ...(rawSnapshot.reader_sha256 === undefined ? {} : { reader_sha256: rawSnapshot.reader_sha256 }),
  } };
}

export async function openFileSnapshot(
  path: string,
  previous: FileSnapshot | undefined,
  encoding: string,
  reader: string,
  signal?: AbortSignal,
): Promise<{ handle: FileHandle; snapshot: FileSnapshot; stamp: FileStamp }> {
  const handle = await open(path, 'r');
  try {
    const file = await handle.stat();
    if (!file.isFile() || !Number.isSafeInteger(file.size)) {
      throw new ConfigurationError(`Input must be a regular file with a supported size: ${path}`);
    }
    const changed = (): never => {
      throw new ConfigurationError(`Input file changed since the last checkpoint: ${path}. Reset the stream with a fresh destination or reconcile existing output before replaying.`);
    };
    const readerHash = createHash('sha256').update(reader).digest('hex');
    if (previous?.reader_sha256 !== undefined && previous.reader_sha256 !== readerHash) {
      throw new ConfigurationError(`Input format changed since the last checkpoint: ${path}. Reset the stream with a fresh destination or reconcile existing output before replaying.`);
    }
    if (previous !== undefined && file.size < previous.size_bytes) changed();
    const hash = createHash('sha256');
    const prefixHash = previous === undefined ? undefined : createHash('sha256');
    // Keep block hashes so changed bytes never reach the reader.
    const blockHashes: Buffer[] = [];
    const blockCount = Math.ceil(file.size / snapshotBlockBytes);
    const next = previous !== undefined && previous.size_bytes > 0 && !previous.ends_with_newline
      && file.size > previous.size_bytes ? Buffer.alloc(Math.min(8, file.size - previous.size_bytes)) : undefined;
    let tail = Buffer.alloc(0);
    for (let index = 0; index < blockCount; index += 1) {
      signal?.throwIfAborted();
      const position = index * snapshotBlockBytes;
      const chunk = await readFileBlock(handle, position, Math.min(snapshotBlockBytes, file.size - position), signal);
      if (index % hashesPerGroup === 0) {
        blockHashes.push(Buffer.allocUnsafe(Math.min(hashesPerGroup, blockCount - index) * hashBytes));
      }
      createHash('sha256').update(chunk).digest().copy(blockHashes[Math.floor(index / hashesPerGroup)]!,
        (index % hashesPerGroup) * hashBytes);
      hash.update(chunk);
      if (previous !== undefined && position < previous.size_bytes) {
        prefixHash!.update(chunk.subarray(0, Math.min(chunk.length, previous.size_bytes - position)));
      }
      if (next !== undefined && previous !== undefined) {
        const start = Math.max(position, previous.size_bytes);
        const end = Math.min(position + chunk.length, previous.size_bytes + next.length);
        if (start < end) chunk.copy(next, start - previous.size_bytes, start - position, end - position);
      }
      tail = Buffer.concat([tail, chunk.subarray(Math.max(0, chunk.length - 8))]).subarray(-8);
    }
    if (previous !== undefined) {
      if (prefixHash!.digest('hex') !== previous.sha256) changed();
      if (next !== undefined && !/^[\r\n]/u.test(new TextDecoder(encoding).decode(next))) changed();
    }
    const stamp: FileStamp = { mtimeMs: file.mtimeMs, ctimeMs: file.ctimeMs, blockHashes };
    const current = await handle.stat();
    if (current.size < file.size) changedDuringSync();
    if (current.size !== file.size || current.mtimeMs !== file.mtimeMs || current.ctimeMs !== file.ctimeMs) {
      await verifyFileBlocks(handle, file.size, stamp, signal);
    }
    const snapshot: FileSnapshot = {
      size_bytes: file.size,
      sha256: hash.digest('hex'),
      ends_with_newline: /[\r\n]$/u.test(new TextDecoder(encoding).decode(tail)),
      reader_sha256: readerHash,
    };
    return { handle, snapshot, stamp };
  } catch (error) {
    await handle.close();
    throw error;
  }
}

export function fileSnapshotJson(snapshot: FileSnapshot): JsonObject {
  return { ...snapshot };
}

// A parser may stop partway through a verified block. Feed it at most one
// physical line at a time so its cursor and the raw byte hash advance together.
// The CSV parser decides which line endings actually finish a record.
export class FileCheckpointPrefix {
  private readonly hash = createHash('sha256');
  private size = 0;
  private readonly encoding: string;

  constructor(private readonly snapshot: FileSnapshot, encoding: string) {
    this.encoding = new TextDecoder(encoding).encoding;
  }

  *segments(chunk: Buffer): Generator<Buffer> {
    const little = this.encoding === 'utf-16le';
    const wide = little || this.encoding === 'utf-16be';
    const width = wide ? 2 : 1;
    const unit = (i: number): number => wide
      ? (little ? chunk.readUInt16LE(i) : chunk.readUInt16BE(i)) : chunk[i]!;
    let start = 0;
    // Both block and reader chunk sizes are multiples of a UTF-16 code unit.
    for (let i = 0; i + width <= chunk.length; i += width) {
      const code = unit(i);
      if (code !== 10 && code !== 13) continue;
      if (code === 13 && i + 2 * width <= chunk.length && unit(i + width) === 10) i += width;
      yield this.consume(chunk.subarray(start, i + width));
      start = i + width;
    }
    if (start < chunk.length) yield this.consume(chunk.subarray(start));
  }

  private consume(bytes: Buffer): Buffer {
    this.hash.update(bytes);
    this.size += bytes.length;
    return bytes;
  }

  checkpoint(): FileSnapshot {
    if (this.size === this.snapshot.size_bytes) return this.snapshot;
    return { ...this.snapshot, size_bytes: this.size, sha256: this.hash.copy().digest('hex'), ends_with_newline: true };
  }
}

export async function* readFileSnapshot(
  handle: FileHandle,
  size: number,
  stamp: FileStamp,
  prefix: FileCheckpointPrefix | undefined,
  signal?: AbortSignal,
): AsyncGenerator<Buffer> {
  for (let position = 0; position < size; position += snapshotBlockBytes) {
    const block = await readVerifiedFileBlock(handle, position, Math.min(snapshotBlockBytes, size - position), stamp, signal);
    for (let offset = 0; offset < block.length; offset += readerChunkBytes) {
      signal?.throwIfAborted();
      const chunk = block.subarray(offset, offset + readerChunkBytes);
      if (prefix) yield* prefix.segments(chunk);
      else yield chunk;
    }
  }
}

async function readFileBlock(handle: FileHandle, position: number, length: number, signal?: AbortSignal): Promise<Buffer> {
  const block = Buffer.allocUnsafe(length);
  let offset = 0;
  while (offset < length) {
    signal?.throwIfAborted();
    const { bytesRead } = await handle.read(block, offset, length - offset, position + offset);
    if (bytesRead === 0) changedDuringSync();
    offset += bytesRead;
  }
  return block;
}

async function readVerifiedFileBlock(
  handle: FileHandle,
  position: number,
  length: number,
  stamp: FileStamp,
  signal?: AbortSignal,
): Promise<Buffer> {
  const block = await readFileBlock(handle, position, length, signal);
  const index = Math.floor(position / snapshotBlockBytes);
  const group = stamp.blockHashes[Math.floor(index / hashesPerGroup)];
  const offset = (index % hashesPerGroup) * hashBytes;
  const expected = group?.subarray(offset, offset + hashBytes);
  if (expected === undefined || !createHash('sha256').update(block).digest().equals(expected)) changedDuringSync();
  return block;
}

async function verifyFileBlocks(handle: FileHandle, size: number, stamp: FileStamp, signal?: AbortSignal): Promise<void> {
  for (let position = 0; position < size; position += snapshotBlockBytes) {
    await readVerifiedFileBlock(handle, position, Math.min(snapshotBlockBytes, size - position), stamp, signal);
  }
}

function changedDuringSync(): never {
  throw new ConfigurationError('Input file changed during the sync. Reset the stream with a fresh destination or reconcile existing output before replaying.');
}

export async function verifyFileSnapshot(
  handle: FileHandle,
  snapshot: FileSnapshot,
  stamp: FileStamp,
  signal?: AbortSignal,
): Promise<void> {
  const current = await handle.stat();
  if (current.size < snapshot.size_bytes) changedDuringSync();
  if (current.size === snapshot.size_bytes && current.mtimeMs === stamp.mtimeMs && current.ctimeMs === stamp.ctimeMs) return;
  await verifyFileBlocks(handle, snapshot.size_bytes, stamp, signal);
}

function lastMatch<T>(values: T[] | undefined, predicate: (value: T) => boolean): T | undefined {
  if (values === undefined) return undefined;
  for (let index = values.length - 1; index >= 0; index--) {
    const value = values[index];
    if (value !== undefined && predicate(value)) return value;
  }
  return undefined;
}
