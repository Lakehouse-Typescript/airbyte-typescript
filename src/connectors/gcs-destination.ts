import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { Storage } from '@google-cloud/storage';
import type { StorageOptions } from '@google-cloud/storage';
import { createReadStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { createHash, randomUUID } from 'node:crypto';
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
import {
  createGcsStorageOptions,
  gcsBucketOptions,
  GCS_READ_WRITE_SCOPE,
  parseGcsConfiguration,
} from './gcs-file.js';
import type { GcsFileConfiguration } from './gcs-file.js';
import { isGzipObjectStorageOutput, ObjectStorageStreamWriter } from './object-storage-writer.js';
import { assertNewObjectKey, validateObjectFilenamePattern, validateObjectPathFormat, validateObjectStorageNames } from './object-storage-keys.js';
import type {
  ObjectStorageCompression,
  ObjectStorageFormat,
  ObjectStorageWriterSettings,
} from './object-storage-writer.js';

interface GcsDestinationConfiguration {
  gcs: GcsFileConfiguration;
  format: ObjectStorageFormat;
  compression: ObjectStorageCompression;
  delimiter: string;
  pathFormat: string;
  fileNamePattern: string;
  maxFileSizeBytes: number;
  parquetRowGroupSize: number;
}

interface GcsDestinationStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  streamMarker: string;
  generationId: number;
  minimumGenerationId: number;
}

interface AirbyteEnvelope extends JsonObject {
  _airbyte_raw_id: string;
  _airbyte_extracted_at: number;
  _airbyte_generation_id: number;
  _airbyte_meta: JsonObject;
  _airbyte_data: JsonObject;
}

const gcsDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['bucket'],
    additionalProperties: false,
    properties: {
      bucket: {
        type: 'string',
        minLength: 3,
        maxLength: 63,
        description: 'Google Cloud Storage bucket that receives destination objects.',
      },
      prefix: {
        type: 'string',
        default: '',
        description: 'Root object name prefix for destination files.',
      },
      project_id: {
        type: 'string',
        minLength: 1,
        description: 'Optional Google Cloud project ID for the storage client.',
      },
      user_project: {
        type: 'string',
        minLength: 1,
        description: 'Project charged for requests to a requester-pays bucket.',
      },
      user_agent: {
        type: 'string',
        minLength: 1,
        description: 'Optional user agent value sent with Google Cloud Storage requests.',
      },
      authentication: {
        type: 'object',
        default: { type: 'default' },
        required: ['type'],
        additionalProperties: false,
        properties: {
          type: { type: 'string', enum: ['default', 'service_account'], default: 'default' },
          service_account_json: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'JSON service-account key used to authenticate to Google Cloud Storage.',
          },
        },
      },
      format: {
        type: 'string',
        enum: ['csv', 'jsonl', 'avro', 'parquet'],
        default: 'jsonl',
        description: 'File format written for each configured stream.',
      },
      compression_codec: {
        type: 'string',
        enum: [
          'gzip', 'none', 'deflate', 'null', 'bzip2', 'xz', 'zstandard', 'snappy',
          'UNCOMPRESSED', 'SNAPPY', 'GZIP', 'BROTLI', 'LZO', 'LZ4', 'LZ4_RAW', 'ZSTD',
        ],
        description: 'Compression codec for the selected format.',
      },
      csv_delimiter: {
        type: 'string',
        minLength: 1,
        maxLength: 1,
        default: ',',
        description: 'Field delimiter used for CSV files.',
      },
      path_format: {
        type: 'string',
        default: '${NAMESPACE}/${STREAM_NAME}',
        description: 'Object path template using stream and UTC date variables.',
      },
      file_name_pattern: {
        type: 'string',
        default: '{date}_{timestamp}_{sync_id}_{sync_uuid}_{part_number}.{format_extension}',
        description: 'Filename template for each stream output file.',
      },
      max_file_size_mb: {
        type: 'integer',
        minimum: 1,
        default: 200,
        description: 'Approximate uncompressed target size for each output file.',
      },
      parquet_row_group_size: {
        type: 'integer',
        minimum: 1,
        default: 10000,
        description: 'Target row count for Parquet row groups.',
      },
    },
  },
};

export interface GcsDestinationOptions {
  storageFactory?: (options: StorageOptions) => Storage;
}

export class GcsDestination implements AirbyteDestination {
  private readonly storageFactory: (options: StorageOptions) => Storage;

  constructor(options: GcsDestinationOptions = {}) {
    this.storageFactory = options.storageFactory ?? ((storageOptions) => new Storage(storageOptions));
  }

  spec(): ConnectorSpecification {
    return gcsDestinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let probeFile: ReturnType<ReturnType<Storage['bucket']>['file']> | undefined;
    try {
      const settings = parseDestinationConfiguration(config);
      const storage = this.createStorage(settings.gcs);
      const bucket = storage.bucket(settings.gcs.bucket, gcsBucketOptions(settings.gcs));
      await bucket.getMetadata();
      const probeName = [settings.gcs.prefix.replace(/^\/+|\/+$/gu, ''), '.airbyte-check-' + randomUUID()]
        .filter((part) => part.length > 0)
        .join('/');
      probeFile = bucket.file(probeName);
      await probeFile.save('airbyte destination check', {
        resumable: false,
        metadata: { metadata: { 'ab-check': 'true' } },
      });
      await probeFile.getMetadata();
      await bucket.getFiles({
        prefix: probeName,
        maxResults: 1,
        autoPaginate: false,
        ...(settings.gcs.userProject === undefined ? {} : { userProject: settings.gcs.userProject }),
      });
      await probeFile.delete({ ignoreNotFound: true });
      probeFile = undefined;
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Google Cloud Storage destination bucket could not be accessed',
      };
    } finally {
      if (probeFile !== undefined) await probeFile.delete({ ignoreNotFound: true }).catch(() => undefined);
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
    const bucket = this.createStorage(settings.gcs).bucket(
      settings.gcs.bucket,
      gcsBucketOptions(settings.gcs),
    );
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      await deleteStreamObjects(bucket, settings, createDestinationStream(configured), new Set(), signal);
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
    const streams = catalog.streams.map(createDestinationStream);
    validateObjectStorageNames(catalog.streams, (stream) => destinationObjectName(
      settings, stream, 0, syncId, syncUuid, syncStartedAt,
    ));
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-gcs-destination-'));
    const writers = new Map<string, ObjectStorageStreamWriter>();
    const uploadedKeys = new Set<string>();
    const previousKeys = new Set<string>();
    const byStream = new Map(streams.map((stream) => [stream.key, stream]));
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const hasOverwrite = streams.some((stream) => (
      stream.configured.destination_sync_mode === 'overwrite'
    ));
    let publicationStarted = false;
    let bucket: ReturnType<Storage['bucket']> | undefined;

    try {
      bucket = this.createStorage(settings.gcs).bucket(
        settings.gcs.bucket,
        gcsBucketOptions(settings.gcs),
      );
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'append'
          && stream.configured.destination_sync_mode !== 'overwrite') {
          throw new ConfigurationError('GCS destination supports append and overwrite sync modes');
        }
        if (stream.minimumGenerationId > stream.generationId) {
          throw new ConfigurationError('minimum_generation_id cannot be greater than generation_id');
        }
        writers.set(
          stream.key,
          new ObjectStorageStreamWriter(writerSettings(settings), stream.configured, tempDirectory),
        );
      }
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        for await (const file of listObjects(bucket, settings, streamObjectListPrefix(settings, stream.configured), signal)) {
          previousKeys.add(file.name);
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
            throw new ConfigurationError('GCS destination received an unconfigured stream: ' + message.record.stream);
          }
          await writer.append(createAirbyteEnvelope(message.record, stream), signal);
        } else if (message.type === 'STATE') {
          for (const writer of writers.values()) await writer.checkpoint(signal);
          await uploadCompletedSegments(
            bucket,
            settings,
            streams,
            writers,
            syncId,
            syncUuid,
            syncStartedAt,
            uploadedKeys,
            signal,
          );
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      for (const writer of writers.values()) await writer.finish(signal);
      await uploadCompletedSegments(
        bucket,
        settings,
        streams,
        writers,
        syncId,
        syncUuid,
        syncStartedAt,
        uploadedKeys,
        signal,
      );

      publicationStarted = true;
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        throwIfAborted(signal);
        await deleteStreamObjects(bucket, settings, stream, uploadedKeys, signal, previousKeys);
      }
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (hasOverwrite && !publicationStarted && bucket !== undefined) {
        for (const name of uploadedKeys) await bucket.file(name).delete({ ignoreNotFound: true }).catch(() => undefined);
      }
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('GCS destination write could not complete', { cause: error });
    } finally {
      await Promise.all([...writers.values()].map((writer) => writer.dispose()));
      await rm(tempDirectory, { recursive: true, force: true });
    }
  }

  private createStorage(settings: GcsFileConfiguration): Storage {
    return this.storageFactory(createGcsStorageOptions(settings, GCS_READ_WRITE_SCOPE));
  }
}

async function uploadCompletedSegments(
  bucket: ReturnType<Storage['bucket']>,
  settings: GcsDestinationConfiguration,
  streams: GcsDestinationStream[],
  writers: Map<string, ObjectStorageStreamWriter>,
  syncId: number,
  syncUuid: string,
  syncStartedAt: Date,
  uploadedKeys: Set<string>,
  signal?: AbortSignal,
): Promise<void> {
  for (const stream of streams) {
    throwIfAborted(signal);
    const writer = writers.get(stream.key);
    if (writer === undefined) continue;
    const segments = writer.takeCompletedSegments();
    for (const segment of segments) {
      throwIfAborted(signal);
      const objectName = destinationObjectName(
        settings,
        stream.configured,
        segment.partNumber,
        syncId,
        syncUuid,
        syncStartedAt,
      );
      assertNewObjectKey(uploadedKeys, objectName);
      const object = bucket.file(objectName);
      const output = object.createWriteStream({
        resumable: true,
        preconditionOpts: { ifGenerationMatch: 0 },
        metadata: {
          contentType: contentType(settings.format),
          ...(isGzipObjectStorageOutput(settings) ? { contentEncoding: 'gzip' } : {}),
          metadata: {
            'ab-generation-id': String(stream.generationId),
            'ab-stream-key': stream.streamMarker,
          },
        },
      });
      await pipeline(
        createReadStream(segment.path, signal === undefined ? undefined : { signal }),
        output,
        ...(signal === undefined ? [] : [{ signal }]),
      );
      uploadedKeys.add(objectName);
      await rm(segment.path, { force: true });
    }
  }
}

async function deleteStreamObjects(
  bucket: ReturnType<Storage['bucket']>,
  settings: GcsDestinationConfiguration,
  stream: GcsDestinationStream,
  retainedKeys: ReadonlySet<string>,
  signal?: AbortSignal,
  previousKeys?: ReadonlySet<string>,
): Promise<void> {
  for await (const file of listObjects(bucket, settings, streamObjectListPrefix(settings, stream.configured), signal)) {
    throwIfAborted(signal);
    if (previousKeys !== undefined && !previousKeys.has(file.name)) continue;
    let metadata = file.metadata;
    if (metadata.metadata === undefined) [metadata] = await file.getMetadata();
    if (metadata.metadata?.['ab-stream-key'] !== stream.streamMarker) continue;
    if (retainedKeys.has(file.name)) continue;
    await file.delete({ ignoreNotFound: true });
  }
}

async function* listObjects(
  bucket: ReturnType<Storage['bucket']>,
  settings: GcsDestinationConfiguration,
  prefix: string,
  signal?: AbortSignal,
): AsyncGenerator<ReturnType<ReturnType<Storage['bucket']>['file']>> {
  let pageToken: string | undefined;
  const seenTokens = new Set<string>();
  do {
    throwIfAborted(signal);
    const [files, nextQuery] = await bucket.getFiles({
      prefix,
      maxResults: 1000,
      autoPaginate: false,
      ...(settings.gcs.userProject === undefined ? {} : { userProject: settings.gcs.userProject }),
      ...(pageToken === undefined ? {} : { pageToken }),
    });
    for (const file of files) yield file;
    const nextToken = typeof nextQuery?.pageToken === 'string' && nextQuery.pageToken.length > 0
      ? nextQuery.pageToken
      : undefined;
    if (nextToken !== undefined && seenTokens.has(nextToken)) {
      throw new SyncError('Google Cloud Storage returned a repeated object-list page token');
    }
    if (nextToken !== undefined) seenTokens.add(nextToken);
    pageToken = nextToken;
  } while (pageToken !== undefined);
}

function parseDestinationConfiguration(config: JsonObject): GcsDestinationConfiguration {
  const gcs = parseGcsConfiguration(config, 'GCS destination configuration');
  if (gcs.authenticationType === 'anonymous') {
    throw new ConfigurationError('GCS destinations require default credentials or service_account authentication');
  }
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
  const pathFormat = optionalString(config.path_format) ?? '${NAMESPACE}/${STREAM_NAME}';
  validateObjectPathFormat(pathFormat);
  const fileNamePattern = optionalString(config.file_name_pattern)
    ?? '{date}_{timestamp}_{sync_id}_{sync_uuid}_{part_number}.{format_extension}';
  if (/[\\/]/u.test(fileNamePattern)) {
    throw new ConfigurationError('file_name_pattern must not include a path separator');
  }
  validateObjectFilenamePattern(fileNamePattern);
  return {
    gcs,
    format,
    compression,
    delimiter,
    pathFormat,
    fileNamePattern,
    maxFileSizeBytes: positiveInteger(config.max_file_size_mb, 200, 'max_file_size_mb') * 1024 * 1024,
    parquetRowGroupSize: positiveInteger(config.parquet_row_group_size, 10000, 'parquet_row_group_size'),
  };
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

function writerSettings(settings: GcsDestinationConfiguration): ObjectStorageWriterSettings {
  return {
    format: settings.format,
    compression: settings.compression,
    delimiter: settings.delimiter,
    maxFileSizeBytes: settings.maxFileSizeBytes,
    parquetRowGroupSize: settings.parquetRowGroupSize,
    avroRecordName: 'AirbyteGcsRecord',
  };
}

function createDestinationStream(configured: ConfiguredAirbyteStream): GcsDestinationStream {
  const generationId = nonNegativeId(configured.generation_id);
  const minimumGenerationId = nonNegativeId(configured.minimum_generation_id);
  return {
    configured,
    key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
    streamMarker: createHash('sha256')
      .update(JSON.stringify([configured.stream.name, configured.stream.namespace ?? null]))
      .digest('hex')
      .slice(0, 32),
    generationId,
    minimumGenerationId,
  };
}

function createAirbyteEnvelope(record: AirbyteRecordMessage, stream: GcsDestinationStream): AirbyteEnvelope {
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

function destinationObjectName(
  settings: GcsDestinationConfiguration,
  configured: ConfiguredAirbyteStream,
  partNumber: number,
  syncId: number,
  syncUuid: string,
  now: Date,
): string {
  const pathValues: Record<string, string> = {
    NAMESPACE: safePathSegment(configured.stream.namespace ?? ''),
    STREAM_NAME: safePathSegment(configured.destination_object_name ?? configured.stream.name),
    YEAR: String(now.getUTCFullYear()),
    MONTH: padNumber(now.getUTCMonth() + 1),
    DAY: padNumber(now.getUTCDate()),
    HOUR: padNumber(now.getUTCHours()),
    MINUTE: padNumber(now.getUTCMinutes()),
    SECOND: padNumber(now.getUTCSeconds()),
    MILLISECOND: padNumber(now.getUTCMilliseconds(), 3),
    EPOCH: String(now.getTime()),
    UUID: syncUuid,
    SYNC_ID: String(syncId),
  };
  const path = settings.pathFormat.replace(/\$\{([^}]+)\}/gu, (_match, name: string) => {
    const value = pathValues[name];
    if (value === undefined) throw new ConfigurationError('Unsupported path_format variable: ' + name);
    return value;
  });
  const filenameValues: Record<string, string> = {
    date: now.toISOString().slice(0, 10).replaceAll('-', '_'),
    'date:yyyy_MM': now.getUTCFullYear() + '_' + padNumber(now.getUTCMonth() + 1),
    timestamp: String(now.getTime()),
    part_number: String(partNumber),
    sync_id: String(syncId),
    sync_uuid: syncUuid,
    format_extension: fileExtension(settings),
  };
  const filename = settings.fileNamePattern.replace(/\{([^{}]+)\}/gu, (_match, name: string) => {
    const value = filenameValues[name];
    if (value === undefined) throw new ConfigurationError('Unsupported file_name_pattern variable: {' + name + '}');
    return value;
  });
  const objectPath = [settings.gcs.prefix, path]
    .map((part) => part.replace(/^\/+|\/+$/gu, ''))
    .filter((part) => part.length > 0)
    .join('/');
  return objectPath.length === 0 ? filename : objectPath + '/' + filename;
}

function streamObjectListPrefix(
  settings: GcsDestinationConfiguration,
  configured: ConfiguredAirbyteStream,
): string {
  const dynamicVariable = /\$\{(?:YEAR|MONTH|DAY|HOUR|MINUTE|SECOND|MILLISECOND|EPOCH|UUID|SYNC_ID)\}/u;
  const dynamicMatch = dynamicVariable.exec(settings.pathFormat);
  const stableTemplate = dynamicMatch === null
    ? settings.pathFormat
    : settings.pathFormat.slice(0, dynamicMatch.index);
  const stableValues: Record<string, string> = {
    NAMESPACE: safePathSegment(configured.stream.namespace ?? ''),
    STREAM_NAME: safePathSegment(configured.destination_object_name ?? configured.stream.name),
  };
  const stablePath = stableTemplate.replace(/\$\{([^}]+)\}/gu, (_match, name: string) => {
    const value = stableValues[name];
    if (value === undefined) throw new ConfigurationError('Unsupported path_format variable: ' + name);
    return value;
  });
  const normalizedStablePath = stablePath.replace(/^\/+|\/+$/gu, '');
  const rootPrefix = settings.gcs.prefix.replace(/^\/+|\/+$/gu, '');
  const prefix = [rootPrefix, normalizedStablePath].filter((part) => part.length > 0).join('/');
  if (prefix.length === 0) return '';
  if (dynamicMatch === null || normalizedStablePath.length === 0 || stablePath.endsWith('/')) return prefix + '/';
  return prefix;
}

function catalogSyncId(catalog: ConfiguredAirbyteCatalog, fallback: number): number {
  const configured = catalog.streams.find((stream) => Number.isSafeInteger(stream.sync_id)
    && (stream.sync_id ?? -1) >= 0)?.sync_id;
  return configured ?? fallback;
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function nonNegativeId(value: number | null | undefined): number {
  if (value === undefined || value === null) return 0;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError('generation and sync IDs must be non-negative safe integers');
  }
  return value;
}

function safePathSegment(value: string): string {
  return value.replaceAll('/', '%2F').replaceAll('\\', '%5C');
}

function padNumber(value: number, width = 2): string {
  return String(value).padStart(width, '0');
}

function fileExtension(settings: GcsDestinationConfiguration): string {
  if (settings.format === 'csv') return 'csv' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'jsonl') return 'jsonl' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'avro') return 'avro';
  return 'parquet';
}

function contentType(format: ObjectStorageFormat): string {
  if (format === 'csv') return 'text/csv';
  if (format === 'jsonl') return 'application/x-ndjson';
  if (format === 'avro') return 'application/avro';
  return 'application/vnd.apache.parquet';
}

function positiveInteger(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(name + ' must be a positive safe integer');
  }
  return value;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError('Configuration values must be strings');
  return value;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('GCS destination operation aborted');
}
