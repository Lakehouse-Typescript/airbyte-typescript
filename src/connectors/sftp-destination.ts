import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, posix } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteRecordMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import { ObjectStorageStreamWriter } from './object-storage-writer.js';
import type {
  ObjectStorageCompression,
  ObjectStorageFormat,
  ObjectStorageWriterSettings,
} from './object-storage-writer.js';
import { SftpFileStreamReader, parseSftpConfiguration } from './sftp-file.js';
import type { SftpFileConfiguration, SftpFileStreamReaderOptions, SftpSession } from './sftp-file.js';

interface SftpDestinationConfiguration {
  sftp: SftpFileConfiguration;
  destinationPath: string;
  format: ObjectStorageFormat;
  compression: ObjectStorageCompression;
  delimiter: string;
  maxFileSizeBytes: number;
  parquetRowGroupSize: number;
}

interface SftpDestinationStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  streamMarker: string;
  generationId: number;
  minimumGenerationId: number;
  remoteDirectory: string;
}

interface AirbyteEnvelope extends JsonObject {
  _airbyte_raw_id: string;
  _airbyte_extracted_at: number;
  _airbyte_generation_id: number;
  _airbyte_meta: JsonObject;
  _airbyte_data: JsonObject;
}

const sftpDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['host', 'user', 'destination_path', 'host_key_fingerprint'],
    additionalProperties: false,
    properties: {
      host: { type: 'string', minLength: 1, description: 'SFTP server hostname or IP address.' },
      user: { type: 'string', minLength: 1, description: 'Account name used to connect to the SFTP server.' },
      port: { type: 'integer', minimum: 1, maximum: 65535, default: 22 },
      destination_path: {
        type: 'string',
        minLength: 1,
        description: 'Remote directory where stream files are written.',
      },
      password: { type: 'string', minLength: 1, airbyte_secret: true },
      private_key: { type: 'string', minLength: 1, airbyte_secret: true },
      private_key_passphrase: { type: 'string', minLength: 1, airbyte_secret: true },
      host_key_fingerprint: {
        type: 'string',
        minLength: 1,
        description: 'Required SHA-256 SSH host-key fingerprint, formatted as SHA256:<base64>.',
      },
      format: { type: 'string', enum: ['csv', 'jsonl', 'avro', 'parquet'], default: 'jsonl' },
      compression_codec: {
        type: 'string',
        enum: [
          'gzip', 'none', 'deflate', 'null', 'bzip2', 'xz', 'zstandard', 'snappy',
          'UNCOMPRESSED', 'SNAPPY', 'GZIP', 'BROTLI', 'LZO', 'LZ4', 'LZ4_RAW', 'ZSTD',
        ],
      },
      csv_delimiter: { type: 'string', minLength: 1, maxLength: 1, default: ',' },
      max_file_size_mb: { type: 'integer', minimum: 1, default: 200 },
      parquet_row_group_size: { type: 'integer', minimum: 1, default: 10000 },
    },
  },
};

export interface SftpDestinationOptions extends SftpFileStreamReaderOptions {}

export class SftpDestination implements AirbyteDestination {
  private readonly reader: SftpFileStreamReader;

  constructor(options: SftpDestinationOptions = {}) {
    this.reader = new SftpFileStreamReader(options);
  }

  spec(): ConnectorSpecification {
    return sftpDestinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let session: SftpSession | undefined;
    let probePath: string | undefined;
    try {
      const settings = parseDestinationConfiguration(config);
      session = await this.reader.openSession(settings.sftp, signal);
      const directory = await resolveRemoteDirectory(session, settings.destinationPath, true);
      probePath = posix.join(directory, '.airbyte-check-' + randomUUID());
      await writeRemoteBuffer(session, probePath, Buffer.from('airbyte destination check'), signal);
      await readdir(session, directory);
      await unlink(session, probePath);
      probePath = undefined;
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'SFTP destination directory could not be accessed',
      };
    } finally {
      if (probePath !== undefined && session !== undefined) await unlink(session, probePath).catch(() => undefined);
      session?.close();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseDestinationConfiguration(config);
    const session = await this.reader.openSession(settings.sftp, signal);
    try {
      const root = await resolveRemoteDirectory(session, settings.destinationPath, false);
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const stream = createDestinationStream(configured, root);
        await deleteStreamFiles(session, stream, true, signal);
      }
    } finally {
      session.close();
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
    const settings = parseDestinationConfiguration(config);
    const syncStartedAt = new Date();
    const syncUuid = randomUUID();
    const syncId = catalogSyncId(catalog, syncStartedAt.getTime());
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-sftp-destination-'));
    const writers = new Map<string, ObjectStorageStreamWriter>();
    const streams: SftpDestinationStream[] = [];
    const previousFiles = new Set<string>();
    const uploadedFiles = new Set<string>();
    const byStream = new Map<string, SftpDestinationStream>();
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const hasOverwrite = catalog.streams.some((stream) => stream.destination_sync_mode === 'overwrite');
    let publicationStarted = false;
    let session: SftpSession | undefined;

    try {
      session = await this.reader.openSession(settings.sftp, signal);
      const root = await resolveRemoteDirectory(session, settings.destinationPath, true);
      for (const configured of catalog.streams) {
        const stream = createDestinationStream(configured, root);
        if (configured.destination_sync_mode !== 'append' && configured.destination_sync_mode !== 'overwrite') {
          throw new ConfigurationError('SFTP destination supports append and overwrite sync modes');
        }
        if (stream.minimumGenerationId > stream.generationId) {
          throw new ConfigurationError('minimum_generation_id cannot be greater than generation_id');
        }
        await ensureRemoteDirectory(session, stream.remoteDirectory);
        streams.push(stream);
        byStream.set(stream.key, stream);
        writers.set(stream.key, new ObjectStorageStreamWriter(writerSettings(settings), configured, tempDirectory));
      }
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        for (const entry of await readdir(session, stream.remoteDirectory)) {
          if (entry.attrs.isFile()) previousFiles.add(posix.join(stream.remoteDirectory, entry.filename));
        }
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byStream.get(key);
          const writer = writers.get(key);
          if (stream === undefined || writer === undefined) {
            throw new ConfigurationError('SFTP destination received an unconfigured stream: ' + message.record.stream);
          }
          await writer.append(createAirbyteEnvelope(message.record, stream), signal);
        } else if (message.type === 'STATE') {
          for (const writer of writers.values()) await writer.checkpoint(signal);
          await uploadCompletedSegments(session, settings, streams, writers, syncId, syncUuid, uploadedFiles, signal);
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      for (const writer of writers.values()) await writer.finish(signal);
      await uploadCompletedSegments(session, settings, streams, writers, syncId, syncUuid, uploadedFiles, signal);
      publicationStarted = true;
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        throwIfAborted(signal);
        await deleteStreamFiles(session, stream, syncUuid, signal, previousFiles);
      }
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (hasOverwrite && !publicationStarted && session !== undefined) {
        for (const path of uploadedFiles) await unlink(session, path).catch(() => undefined);
      }
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('SFTP destination write could not complete', { cause: error });
    } finally {
      await Promise.all([...writers.values()].map((writer) => writer.dispose()));
      await rm(tempDirectory, { recursive: true, force: true });
      session?.close();
    }
  }
}

async function uploadCompletedSegments(
  session: SftpSession,
  settings: SftpDestinationConfiguration,
  streams: SftpDestinationStream[],
  writers: Map<string, ObjectStorageStreamWriter>,
  syncId: number,
  syncUuid: string,
  uploadedFiles: Set<string>,
  signal?: AbortSignal,
): Promise<void> {
  for (const stream of streams) {
    throwIfAborted(signal);
    const writer = writers.get(stream.key);
    if (writer === undefined) continue;
    for (const segment of writer.takeCompletedSegments()) {
      throwIfAborted(signal);
      const filename = destinationFilename(settings, stream, syncId, syncUuid, segment.partNumber);
      const target = posix.join(stream.remoteDirectory, filename);
      const temporary = posix.join(stream.remoteDirectory, '.' + filename + '.upload-' + randomUUID());
      try {
        const output = session.sftp.createWriteStream(temporary, { flags: 'wx', mode: 0o600 });
        await pipeline(
          createReadStream(segment.path, signal === undefined ? undefined : { signal }),
          output,
          ...(signal === undefined ? [] : [{ signal }]),
        );
        throwIfAborted(signal);
        await rename(session, temporary, target);
        uploadedFiles.add(target);
        await rm(segment.path, { force: true });
      } catch (error) {
        await unlink(session, temporary).catch(() => undefined);
        throw error;
      }
    }
  }
}

async function deleteStreamFiles(
  session: SftpSession,
  stream: SftpDestinationStream,
  retainedSyncId: string | true,
  signal?: AbortSignal,
  previousFiles?: ReadonlySet<string>,
): Promise<void> {
  let entries;
  try {
    entries = await readdir(session, stream.remoteDirectory);
  } catch (error) {
    if (isRemotePathMissing(error)) return;
    throw error;
  }
  const filenamePrefix = 'airbyte-' + stream.streamMarker + '-g';
  for (const entry of entries) {
    throwIfAborted(signal);
    if (!entry.attrs.isFile() || !entry.filename.startsWith(filenamePrefix)) continue;
    const path = posix.join(stream.remoteDirectory, entry.filename);
    if (previousFiles !== undefined && !previousFiles.has(path)) continue;
    if (retainedSyncId !== true && entry.filename.includes(`-${retainedSyncId}-`)) continue;
    await unlink(session, path);
  }
}

function parseDestinationConfiguration(config: JsonObject): SftpDestinationConfiguration {
  const destinationPath = requiredString(config.destination_path, 'destination_path');
  if (destinationPath.trim().length === 0 || destinationPath.includes('\0')) {
    throw new ConfigurationError('destination_path must be a non-empty remote directory');
  }
  const sftp = parseSftpConfiguration({ ...config, root_directory: destinationPath });
  const formatValue = optionalString(config.format) ?? 'jsonl';
  if (formatValue !== 'csv' && formatValue !== 'jsonl' && formatValue !== 'avro' && formatValue !== 'parquet') {
    throw new ConfigurationError('format must be csv, jsonl, avro, or parquet');
  }
  const format = formatValue;
  const compression = parseCompression(format, optionalString(config.compression_codec));
  const delimiter = optionalString(config.csv_delimiter) ?? ',';
  if (delimiter.length !== 1 || /[\r\n"]/u.test(delimiter)) {
    throw new ConfigurationError('csv_delimiter must be one character other than a quote or line break');
  }
  const maxFileSizeMb = positiveInteger(config.max_file_size_mb, 200, 'max_file_size_mb');
  if (maxFileSizeMb > Math.floor(Number.MAX_SAFE_INTEGER / (1024 * 1024))) {
    throw new ConfigurationError('max_file_size_mb is too large');
  }
  return {
    sftp,
    destinationPath,
    format,
    compression,
    delimiter,
    maxFileSizeBytes: maxFileSizeMb * 1024 * 1024,
    parquetRowGroupSize: positiveInteger(config.parquet_row_group_size, 10000, 'parquet_row_group_size'),
  };
}

function writerSettings(settings: SftpDestinationConfiguration): ObjectStorageWriterSettings {
  return {
    format: settings.format,
    compression: settings.compression,
    delimiter: settings.delimiter,
    maxFileSizeBytes: settings.maxFileSizeBytes,
    parquetRowGroupSize: settings.parquetRowGroupSize,
    avroRecordName: 'AirbyteSftpRecord',
  };
}

function createDestinationStream(
  configured: ConfiguredAirbyteStream,
  root: string,
): SftpDestinationStream {
  const namespace = configured.stream.namespace ?? '';
  const streamName = configured.destination_object_name ?? configured.stream.name;
  if (streamName.trim().length === 0) {
    throw new ConfigurationError('SFTP destination stream names must be non-empty');
  }
  const streamMarker = createHash('sha256')
    .update(JSON.stringify([configured.stream.name, configured.stream.namespace ?? null]))
    .digest('hex')
    .slice(0, 32);
  const parts = [namespace, streamName].filter((part) => part.length > 0).map(safePathSegment);
  const remoteDirectory = posix.join(root, ...parts);
  return {
    configured,
    key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
    streamMarker,
    generationId: nonNegativeId(configured.generation_id),
    minimumGenerationId: nonNegativeId(configured.minimum_generation_id),
    remoteDirectory,
  };
}

function createAirbyteEnvelope(record: AirbyteRecordMessage, stream: SftpDestinationStream): AirbyteEnvelope {
  return {
    _airbyte_raw_id: randomUUID(),
    _airbyte_extracted_at: record.emitted_at,
    _airbyte_generation_id: stream.generationId,
    _airbyte_meta: {
      changes: (record.meta?.changes ?? []).map((change) => ({
        field: change.field,
        change: change.change,
        reason: change.reason,
      })),
      sync_id: stream.configured.sync_id ?? null,
    },
    _airbyte_data: projectAirbyteRecordData(record.data, stream.configured.stream.json_schema),
  };
}

function destinationFilename(
  settings: SftpDestinationConfiguration,
  stream: SftpDestinationStream,
  syncId: number,
  syncUuid: string,
  partNumber: number,
): string {
  const extension = fileExtension(settings);
  return `airbyte-${stream.streamMarker}-g${stream.generationId}-${syncId}-${syncUuid}-${partNumber}.${extension}`;
}

async function resolveRemoteDirectory(
  session: SftpSession,
  path: string,
  create: boolean,
): Promise<string> {
  const workingDirectory = await realpath(session, '.');
  const resolved = path.startsWith('/') ? posix.normalize(path) : posix.resolve(workingDirectory, path);
  if (create) await ensureRemoteDirectory(session, resolved);
  return resolved;
}

async function ensureRemoteDirectory(session: SftpSession, directory: string): Promise<void> {
  const normalized = posix.normalize(directory);
  const segments = normalized.split('/').filter((segment) => segment.length > 0);
  let current = normalized.startsWith('/') ? '/' : '';
  for (const segment of segments) {
    current = posix.join(current, segment);
    try {
      await mkdir(session, current);
    } catch (error) {
      try {
        const details = await stat(session, current);
        if (!details.isDirectory()) throw error;
      } catch {
        throw error;
      }
    }
  }
}

async function writeRemoteBuffer(
  session: SftpSession,
  path: string,
  value: Buffer,
  signal?: AbortSignal,
): Promise<void> {
  const output = session.sftp.createWriteStream(path, { flags: 'wx', mode: 0o600 });
  await pipeline(
    Readable.from([value]),
    output,
    ...(signal === undefined ? [] : [{ signal }]),
  );
}

function readdir(session: SftpSession, path: string) {
  return new Promise<import('ssh2').FileEntryWithStats[]>((resolve, reject) => {
    session.sftp.readdir(path, (error, entries) => {
      if (error !== undefined) reject(error);
      else resolve(entries);
    });
  });
}

function stat(session: SftpSession, path: string) {
  return new Promise<import('ssh2').Stats>((resolve, reject) => {
    session.sftp.stat(path, (error, details) => {
      if (error !== undefined) reject(error);
      else resolve(details);
    });
  });
}

function realpath(session: SftpSession, path: string): Promise<string> {
  return new Promise((resolve, reject) => {
    session.sftp.realpath(path, (error, resolvedPath) => {
      if (error !== undefined) reject(error);
      else resolve(resolvedPath);
    });
  });
}

function mkdir(session: SftpSession, path: string): Promise<void> {
  return new Promise((resolve, reject) => {
    session.sftp.mkdir(path, (error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}

function unlink(session: SftpSession, path: string): Promise<void> {
  return new Promise((resolve, reject) => {
    session.sftp.unlink(path, (error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}

function rename(session: SftpSession, source: string, destination: string): Promise<void> {
  return new Promise((resolve, reject) => {
    session.sftp.rename(source, destination, (error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}

function isRemotePathMissing(error: unknown): boolean {
  return error instanceof Error && /(?:no such file|not found|enoent)/iu.test(error.message);
}

function parseCompression(format: ObjectStorageFormat, configured: string | undefined): ObjectStorageCompression {
  if (format === 'csv' || format === 'jsonl') {
    const compression = (configured ?? 'gzip').toLowerCase();
    if (compression !== 'gzip' && compression !== 'none') {
      throw new ConfigurationError('CSV and JSONL compression_codec must be gzip or none');
    }
    return compression;
  }
  if (format === 'avro') {
    const compression = (configured ?? 'deflate').toLowerCase();
    if (!['deflate', 'null', 'none', 'bzip2', 'xz', 'zstandard', 'snappy'].includes(compression)) {
      throw new ConfigurationError('Avro compression_codec must be deflate, null, bzip2, xz, zstandard, or snappy');
    }
    return compression === 'none' ? 'null' : compression as ObjectStorageCompression;
  }
  const compression = (configured ?? 'UNCOMPRESSED').toUpperCase();
  if (compression === 'NONE') return 'UNCOMPRESSED';
  if (!['UNCOMPRESSED', 'SNAPPY', 'GZIP', 'BROTLI', 'LZO', 'LZ4', 'LZ4_RAW', 'ZSTD'].includes(compression)) {
    throw new ConfigurationError('Parquet compression_codec must be UNCOMPRESSED, SNAPPY, GZIP, BROTLI, LZO, LZ4, LZ4_RAW, or ZSTD');
  }
  return compression as ObjectStorageCompression;
}

function fileExtension(settings: SftpDestinationConfiguration): string {
  if (settings.format === 'csv') return 'csv' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'jsonl') return 'jsonl' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'avro') return 'avro';
  return 'parquet';
}

function positiveInteger(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(name + ' must be a positive safe integer');
  }
  return value;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(name + ' must be a non-empty string');
  }
  return value;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError('Configuration values must be strings');
  return value;
}

function nonNegativeId(value: number | null | undefined): number {
  if (value === undefined || value === null) return 0;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError('generation and sync IDs must be non-negative safe integers');
  }
  return value;
}

function catalogSyncId(catalog: ConfiguredAirbyteCatalog, fallback: number): number {
  const configured = catalog.streams.find((stream) => Number.isSafeInteger(stream.sync_id)
    && (stream.sync_id ?? -1) >= 0)?.sync_id;
  return configured ?? fallback;
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function safePathSegment(value: string): string {
  const encoded = value
    .replaceAll('%', '%25')
    .replaceAll('/', '%2F')
    .replaceAll('\\', '%5C')
    .replaceAll('\0', '%00');
  if (encoded === '.') return '%2E';
  if (encoded === '..') return '%2E%2E';
  return encoded;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('SFTP destination operation aborted');
}
