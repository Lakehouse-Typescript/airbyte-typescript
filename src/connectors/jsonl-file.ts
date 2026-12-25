import { LocalAppendBatch } from '../core/local-append-batch.js';
import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { parseJsonWithNumberFidelity } from '../core/json.js';
import { readUtf8Lines } from '../core/utf8-lines.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import { access, mkdir, open, rename, rm, stat } from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { acquireLocalFileLock, localOutputLockPath } from '../core/local-file-lock.js';
import { canonicalLocalPath } from '../core/local-path.js';
import { syncLocalDirectory } from '../core/local-file-sync.js';
import { inspectLocalAppendTail } from '../core/local-append-tail.js';
import { FileCheckpointPrefix, fileOffsetState, fileSnapshotJson, openFileSnapshot, readFileSnapshot, verifyFileSnapshot, type FileSnapshot } from './file-checkpoint.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  AirbyteStateStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: { type: 'string', minLength: 1, description: 'Path to a newline-delimited JSON input file.' },
      stream_name: { type: 'string', default: 'records' },
      namespace: { type: 'string' },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 100 },
      max_line_bytes: { type: 'integer', minimum: 1, maximum: Number.MAX_SAFE_INTEGER,
        description: 'Maximum UTF-8 byte length for one record. Unset to allow records of any size.' },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: { type: 'string', minLength: 1, description: 'Path to a newline-delimited JSON output file.' },
      max_line_bytes: { type: 'integer', minimum: 1, maximum: Number.MAX_SAFE_INTEGER,
        description: 'Maximum UTF-8 byte length for one record. Unset to allow records of any size.' },
    },
  },
};

export class JsonlFileSource implements AirbyteSource {
  localFilePath(config: JsonObject): string {
    return requiredString(config, 'path');
  }

  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    const path = requiredString(config, 'path');
    try {
      const file = await stat(path);
      if (!file.isFile()) return { status: 'FAILED', message: `Input path is not a file: ${path}` };
      await access(path);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      return { status: 'FAILED', message: `Input file is not readable: ${path}` };
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    const status = await this.check(config, signal);
    if (status.status === 'FAILED') throw new ConfigurationError(status.message ?? 'Input file is unavailable');

    const streamName = optionalString(config, 'stream_name') ?? 'records';
    const namespace = optionalString(config, 'namespace');
    const stream: AirbyteStream = {
      name: streamName,
      json_schema: { type: 'object', additionalProperties: true },
      supported_sync_modes: ['full_refresh', 'incremental'],
      source_defined_cursor: true,
      default_cursor_field: [],
      is_resumable: true,
    };
    if (namespace !== undefined) stream.namespace = namespace;
    return { streams: [stream] };
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const path = requiredString(config, 'path');
    const streamName = optionalString(config, 'stream_name') ?? 'records';
    const namespace = optionalString(config, 'namespace');
    const configuredStream = catalog.streams.find((entry) => descriptorMatches(
      entry.stream.name,
      entry.stream.namespace,
      streamName,
      namespace,
    ));
    if (!configuredStream) return;

    const checkpoint = configuredStream.sync_mode === 'incremental'
      || configuredStream.stream.is_resumable === true && state !== undefined
      ? fileOffsetState(state, streamName, namespace, 'next_line')
      : { offset: 0, snapshot: undefined };
    const startLine = checkpoint.offset;
    const checkpointInterval = positiveInteger(config.checkpoint_interval, 100);
    const maxLineBytes = optionalMaxLineBytes(config);
    const { handle, snapshot, stamp } = await openFileSnapshot(path, checkpoint.snapshot, 'utf-8', 'jsonl', signal);
    try {
      if (snapshot.size_bytes === 0) {
        if (startLine > 0) throw new ConfigurationError(`Input file changed since the last checkpoint: ${path}. Reset the stream with a fresh destination or reconcile existing output before replaying.`);
        yield streamStateEnvelope(streamName, namespace, startLine, snapshot);
        return;
      }

      const prefix = new FileCheckpointPrefix(snapshot, 'utf-8');
      const lines = readUtf8Lines(readFileSnapshot(handle, snapshot.size_bytes, stamp, prefix, signal), path, signal, maxLineBytes);
      let lineNumber = 0;
      let recordsSinceCheckpoint = 0;
      let lastCheckpointLine = startLine;
      let emittedState = false;

      for await (const line of lines) {
        throwIfAborted(signal);
        lineNumber += 1;
        if (lineNumber <= startLine || line.trim().length === 0) continue;

        let data: unknown;
        try {
          data = parseJsonWithNumberFidelity(line);
        } catch (error) {
          const detail = error instanceof Error ? error.message : String(error);
          throw new SyntaxError(`Invalid JSON in ${path} at line ${lineNumber}: ${detail}`);
        }
        if (!isJsonObject(data)) throw new TypeError(`Record in ${path} at line ${lineNumber} must be an object`);

        yield {
          type: 'RECORD',
          record: {
            stream: streamName,
            data,
            emitted_at: Date.now(),
            ...(namespace === undefined ? {} : { namespace }),
          },
        };
        recordsSinceCheckpoint += 1;

        if (recordsSinceCheckpoint >= checkpointInterval) {
          yield streamStateEnvelope(streamName, namespace, lineNumber, prefix.checkpoint());
          recordsSinceCheckpoint = 0;
          lastCheckpointLine = lineNumber;
          emittedState = true;
        }
      }

      throwIfAborted(signal);
      await verifyFileSnapshot(handle, snapshot, stamp, signal);
      if (startLine > lineNumber) {
        throw new ConfigurationError(`Input file changed since the last checkpoint: ${path}. Reset the stream with a fresh destination or reconcile existing output before replaying.`);
      }
      if (!emittedState || lastCheckpointLine !== lineNumber) {
        yield streamStateEnvelope(streamName, namespace, Math.max(startLine, lineNumber), snapshot);
      }
    } finally {
      await handle.close();
    }
  }
}

export class JsonlFileDestination implements AirbyteDestination {
  localFilePath(config: JsonObject): string {
    return requiredString(config, 'path');
  }

  localFileLockPath(config: JsonObject): Promise<string> {
    return localOutputLockPath(requiredString(config, 'path'));
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    const release = await acquireLocalFileLock(path, signal);
    try {
      throwIfAborted(signal);
      await mkdir(dirname(resolve(path)), { recursive: true });
      const handle = await open(path, 'a', 0o600);
      await handle.close();
      return { status: 'SUCCEEDED' };
    } catch {
      throwIfAborted(signal);
      return { status: 'FAILED', message: `Output directory is not writable: ${dirname(resolve(path))}` };
    } finally {
      release();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    const maxLineBytes = optionalMaxLineBytes(config);
    const selectedStreams = new Set(catalog.streams.map((entry) => descriptorKey(
      entry.stream.name,
      entry.stream.namespace,
    )));
    if (selectedStreams.size === 0) return;

    const release = await acquireLocalFileLock(path, signal);
    const temporaryPath = `${path}.${process.pid}.${randomUUID()}.clear`;
    let output: Awaited<ReturnType<typeof open>> | undefined;
    let retained = false;
    try {
      try {
        await access(path);
      } catch (error) {
        if (isMissingFile(error)) return;
        throw error;
      }

      output = await open(temporaryPath, 'wx', 0o600);
      const lines = readUtf8Lines(createReadStream(path), path, signal, maxLineBytes);
      for await (const line of lines) {
        throwIfAborted(signal);
        let clearRecord = false;
        try {
          const message: unknown = JSON.parse(line);
          if (isJsonObject(message) && typeof message.stream === 'string') {
            clearRecord = selectedStreams.has(descriptorKey(
              message.stream,
              typeof message.namespace === 'string' || message.namespace === null
                ? message.namespace
                : undefined,
            ));
          }
        } catch {
          clearRecord = false;
        }
        if (clearRecord) continue;
        await output.writeFile(`${line}\n`, 'utf8');
        retained = true;
      }
      throwIfAborted(signal);
      await output.sync();
      await output.close();
      output = undefined;
      throwIfAborted(signal);
      if (retained) await rename(temporaryPath, path);
      else {
        await rm(temporaryPath, { force: true });
        throwIfAborted(signal);
        await rm(path, { force: true });
      }
      await syncLocalDirectory(dirname(path));
    } catch (error) {
      await output?.close().catch(() => undefined);
      await rm(temporaryPath, { force: true });
      throw error;
    } finally {
      release();
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    const maxLineBytes = optionalMaxLineBytes(config);
    if (catalog.streams.length === 0) return;
    const overwritten = new Set<string>();
    for (const configured of catalog.streams) {
      if (configured.destination_sync_mode === 'overwrite') {
        overwritten.add(descriptorKey(configured.stream.name, configured.stream.namespace));
      } else if (configured.destination_sync_mode !== 'append') {
        throw new ConfigurationError('JSONL output supports append and overwrite sync modes');
      }
    }
    const temporaryPath = overwritten.size > 0 ? `${path}.${process.pid}.${randomUUID()}.overwrite` : undefined;
    await mkdir(dirname(resolve(path)), { recursive: true });
    const release = await acquireLocalFileLock(path, signal);
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    using pendingStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    using batch = temporaryPath === undefined && catalog.streams.length === 1 && catalog.streams[0]!.sync_mode === 'incremental'
      ? new LocalAppendBatch() : undefined;
    let directorySynced = false;
    const syncOutput = async (): Promise<void> => {
      await batch?.flush(handle!);
      await handle!.sync();
      if (!directorySynced) {
        await syncLocalDirectory(dirname(path));
        directorySynced = true;
      }
    };
    const configuredStreams = new Map(catalog.streams.map((entry) => [
      descriptorKey(entry.stream.name, entry.stream.namespace),
      entry,
    ]));

    try {
      let needsSeparator: boolean;
      if (temporaryPath !== undefined) {
        handle = await open(temporaryPath, 'wx', 0o600);
        needsSeparator = await copyRetainedJsonlRecords(path, handle, overwritten, signal, maxLineBytes);
      } else {
        const tail = await inspectLocalAppendTail(path, true, signal, maxLineBytes);
        if (tail.lastLine !== undefined && tail.lastLine.trim().length > 0) {
          try {
            const value: unknown = JSON.parse(tail.lastLine);
            if (!isJsonObject(value)) throw new SyntaxError('Expected a JSON object');
          } catch (error) {
            throw new ConfigurationError('JSONL output ends with an incomplete or invalid record. Repair the file before appending.', { cause: error });
          }
        }
        needsSeparator = tail.needsSeparator;
        handle = await open(path, 'a', 0o600);
      }
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const record = message.record;
          const configured = configuredStreams.get(descriptorKey(record.stream, record.namespace));
          if (!configured) continue;
          const data = selectCatalogFields(record.data, configured.stream.json_schema);
          const outputRecord = { ...record, data };
          const serialized = JSON.stringify(outputRecord);
          if (maxLineBytes !== undefined && Buffer.byteLength(serialized, 'utf8') > maxLineBytes) {
            throw new ConfigurationError(`${path} output record exceeds the ${maxLineBytes}-byte limit`);
          }
          const text = `${needsSeparator ? '\n' : ''}${serialized}\n`;
          if (batch) batch.push(text);
          else await handle.writeFile(text, 'utf8');
          needsSeparator = false;
        } else if (message.type === 'STATE') {
          if (temporaryPath !== undefined) pendingStates.push(message.state);
          else {
            await syncOutput();
            yield message.state;
          }
        } else {
          await onMessage?.(message);
        }
      }
      throwIfAborted(signal);
      if (temporaryPath === undefined) {
        await syncOutput();
      } else {
        await handle.sync();
        await handle.close();
        handle = undefined;
        throwIfAborted(signal);
        await rename(temporaryPath, path);
        await syncLocalDirectory(dirname(path));
        for (const state of pendingStates) yield state;
      }
    } finally {
      try {
        await handle?.close();
      } finally {
        try {
          if (temporaryPath !== undefined) await rm(temporaryPath, { force: true });
        } finally {
          release();
        }
      }
    }
  }
}

async function copyRetainedJsonlRecords(
  path: string,
  output: Awaited<ReturnType<typeof open>>,
  overwritten: ReadonlySet<string>,
  signal?: AbortSignal,
  maxLineBytes?: number,
): Promise<boolean> {
  const input = await open(path, 'r').catch((error: unknown) => {
    if (isMissingFile(error)) return undefined;
    throw error;
  });
  if (input === undefined) return false;
  let needsSeparator = false;
  let lineNumber = 0;
  let buffered: Buffer[] = [];
  let bufferedBytes = 0;
  const flush = async (): Promise<void> => {
    if (bufferedBytes === 0) return;
    await output.writeFile(Buffer.concat(buffered, bufferedBytes));
    buffered = [];
    bufferedBytes = 0;
  };
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  try {
    if (!(await input.stat()).isFile()) throw new ConfigurationError(`JSONL output must be a regular file: ${path}`);
    for await (const bytes of rawJsonlLines(input, path, signal, maxLineBytes)) {
      throwIfAborted(signal);
      lineNumber += 1;
      let line: string;
      let value: unknown;
      try {
        line = decoder.decode(bytes);
        value = line.trim().length === 0 ? undefined : JSON.parse(line);
      } catch (error) {
        throw new ConfigurationError(`Invalid JSONL output at ${path}, line ${lineNumber}. Repair the file before overwriting.`, { cause: error });
      }
      if (isJsonObject(value) && typeof value.stream === 'string') {
        if (value.namespace !== undefined && value.namespace !== null && typeof value.namespace !== 'string') {
          throw new ConfigurationError(`Invalid JSONL stream namespace at ${path}, line ${lineNumber}`);
        }
        if (overwritten.has(descriptorKey(value.stream, value.namespace as string | null | undefined))) continue;
      }
      buffered.push(bytes);
      bufferedBytes += bytes.length;
      if (bufferedBytes >= 1024 * 1024) await flush();
      const lastByte = bytes[bytes.length - 1];
      needsSeparator = lastByte !== 0x0a && lastByte !== 0x0d;
    }
    await flush();
    return needsSeparator;
  } finally {
    await input.close();
  }
}

async function* rawJsonlLines(
  input: Awaited<ReturnType<typeof open>>,
  path: string,
  signal?: AbortSignal,
  maxLineBytes?: number,
): AsyncGenerator<Buffer> {
  let fragments: Buffer[] = [];
  let fragmentBytes = 0;
  let lineNumber = 1;
  let pendingCarriageReturn = false;
  const append = (fragment: Buffer): void => {
    if (fragment.length === 0) return;
    fragments.push(fragment);
    fragmentBytes += fragment.length;
  };
  const finishLine = (endingBytes: number): Buffer => {
    if (maxLineBytes !== undefined && fragmentBytes - endingBytes > maxLineBytes) {
      throw new ConfigurationError(`${path} line ${lineNumber} exceeds the ${maxLineBytes}-byte limit`);
    }
    const line = fragments.length === 1 ? fragments[0]! : Buffer.concat(fragments, fragmentBytes);
    fragments = [];
    fragmentBytes = 0;
    lineNumber += 1;
    return line;
  };
  while (true) {
    signal?.throwIfAborted();
    const chunk = Buffer.allocUnsafe(64 * 1024);
    const { bytesRead } = await input.read(chunk);
    if (bytesRead === 0) break;
    let start = 0;
    if (pendingCarriageReturn) {
      if (chunk[0] === 0x0a) {
        append(chunk.subarray(0, 1));
        start = 1;
      }
      yield finishLine(start === 1 ? 2 : 1);
      pendingCarriageReturn = false;
    }
    for (let index = start; index < bytesRead; index += 1) {
      const byte = chunk[index];
      if (byte !== 0x0a && byte !== 0x0d) continue;
      let end = index + 1;
      if (byte === 0x0d) {
        if (end === bytesRead) {
          append(chunk.subarray(start, end));
          pendingCarriageReturn = true;
          start = end;
          break;
        }
        if (chunk[end] === 0x0a) end += 1;
      }
      append(chunk.subarray(start, end));
      yield finishLine(end - index);
      start = end;
      index = end - 1;
    }
    if (start < bytesRead) {
      append(chunk.subarray(start, bytesRead));
    }
    if (maxLineBytes !== undefined && fragmentBytes - (pendingCarriageReturn ? 1 : 0) > maxLineBytes) {
      throw new ConfigurationError(`${path} line ${lineNumber} exceeds the ${maxLineBytes}-byte limit`);
    }
  }
  if (pendingCarriageReturn) yield finishLine(1);
  else if (fragments.length > 0) yield finishLine(0);
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field "${key}" must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`Configuration field "${key}" must be a string`);
  return value;
}

function positiveInteger(value: unknown, fallback: number): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1) {
    throw new ConfigurationError('Configuration field "checkpoint_interval" must be a positive integer');
  }
  return value;
}

function optionalMaxLineBytes(config: JsonObject): number | undefined {
  const value = config.max_line_bytes;
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError('Configuration field "max_line_bytes" must be a positive safe integer');
  }
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (!signal?.aborted) return;
  throw signal.reason instanceof Error ? signal.reason : new SyncError('Sync was cancelled');
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function descriptorMatches(
  actualName: string,
  actualNamespace: string | null | undefined,
  expectedName: string,
  expectedNamespace: string | undefined,
): boolean {
  return descriptorKey(actualName, actualNamespace) === descriptorKey(expectedName, expectedNamespace);
}

function streamStateEnvelope(
  name: string,
  namespace: string | undefined,
  nextLine: number,
  snapshot: FileSnapshot,
): AirbyteMessage {
  const stream: AirbyteStateStream = {
    stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
    stream_state: { next_line: nextLine, file_snapshot: fileSnapshotJson(snapshot) },
  };
  return { type: 'STATE', state: { type: 'STREAM', stream } };
}

function selectCatalogFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}

function isMissingFile(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}
