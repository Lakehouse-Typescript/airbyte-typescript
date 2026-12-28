import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import {
  DeleteObjectCommand,
  DeleteObjectsCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdtemp, realpath, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteDestination,
  AirbyteFileTransferConfig,
  AirbyteMessage,
  AirbyteRecordMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import { createS3ClientOptions, parseS3Configuration } from './s3-file.js';
import type { S3FileConfiguration } from './s3-file.js';
import { assertNewObjectKey, validateObjectFilenamePattern, validateObjectPathFormat, validateObjectStorageNames } from './object-storage-keys.js';

import { ObjectStorageStreamWriter, isGzipObjectStorageOutput } from './object-storage-writer.js';
import type {
  AirbyteEnvelope, ObjectStorageFormat as S3DestinationFormat, ObjectStorageCompression as S3DestinationCompression,
  ObjectStorageParquetCompression as S3ParquetCompression, ObjectStorageWriterSettings,
} from './object-storage-writer.js';
export { ObjectStorageStreamWriter, isGzipObjectStorageOutput } from './object-storage-writer.js';
export type { ObjectStorageFormat, ObjectStorageCompression, ObjectStorageWriterSettings, ObjectStorageWriterSegment } from './object-storage-writer.js';

interface S3DestinationConfiguration {
  s3: S3FileConfiguration;
  format: S3DestinationFormat;
  compression: S3DestinationCompression;
  delimiter: string;
  pathFormat: string;
  fileNamePattern: string;
  maxFileSizeBytes: number;
  parquetRowGroupSize: number;
  multipartPartSizeBytes: number;
  multipartUploadConcurrency: number;
}

interface S3DestinationStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  streamMarker: string;
  generationId: number;
  minimumGenerationId: number;
}

const s3DestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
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
        description: 'S3 bucket that receives destination objects.',
      },
      region: {
        type: 'string',
        minLength: 1,
        description: 'AWS Region for the bucket. The AWS SDK configuration region is used when omitted.',
      },
      prefix: {
        type: 'string',
        default: '',
        description: 'Root object key prefix for destination files.',
      },
      endpoint: {
        type: 'string',
        format: 'uri',
        description: 'Optional endpoint for an S3-compatible object store.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow requests to use HTTP for trusted private or local storage endpoints.',
      },
      force_path_style: {
        type: 'boolean',
        description: 'Address the bucket in the URL path for S3-compatible endpoints.',
      },
      profile: {
        type: 'string',
        minLength: 1,
        description: 'AWS shared configuration profile used by the default credential chain.',
      },
      user_agent: {
        type: 'string',
        minLength: 1,
        description: 'Optional user agent value sent with AWS requests.',
      },
      authentication: {
        type: 'object',
        default: { type: 'default' },
        required: ['type'],
        additionalProperties: false,
        properties: {
          type: {
            type: 'string',
            enum: ['default', 'access_key'],
            default: 'default',
          },
          access_key_id: { type: 'string', minLength: 1, airbyte_secret: true },
          secret_access_key: { type: 'string', minLength: 1, airbyte_secret: true },
          session_token: { type: 'string', minLength: 1, airbyte_secret: true },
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
        description: 'Compression codec for the selected format. CSV and JSON Lines support gzip or none; Avro supports deflate, null, bzip2, xz, zstandard, or snappy; Parquet supports UNCOMPRESSED, SNAPPY, GZIP, BROTLI, LZO, LZ4, LZ4_RAW, or ZSTD.',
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
        description: 'Object path template. Supports Airbyte stream and UTC date variables.',
      },
      file_name_pattern: {
        type: 'string',
        default: '{date}_{timestamp}_{sync_id}_{sync_uuid}_{part_number}.{format_extension}',
        description: 'Object filename template for each stream file.',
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
      multipart_part_size_mb: {
        type: 'integer',
        minimum: 5,
        default: 8,
        description: 'Part size used for multipart object uploads.',
      },
      multipart_upload_concurrency: {
        type: 'integer',
        minimum: 1,
        default: 4,
        description: 'Number of multipart upload parts sent concurrently.',
      },
    },
  },
};

export interface S3DestinationOptions {
  clientFactory?: (options: S3ClientConfig) => S3Client;
}

export class S3Destination implements AirbyteDestination {
  readonly supportsFileTransfer = true;

  private readonly clientFactory: (options: S3ClientConfig) => S3Client;

  constructor(options: S3DestinationOptions = {}) {
    this.clientFactory = options.clientFactory
      ?? ((clientOptions) => new S3Client(clientOptions));
  }

  spec(): ConnectorSpecification {
    return s3DestinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: S3Client | undefined;
    let probeKey: string | undefined;
    let probeBucket: string | undefined;
    try {
      const settings = parseDestinationConfiguration(config);
      client = this.createClient(settings.s3);
      probeBucket = settings.s3.bucket;
      await client.send(
        new HeadBucketCommand({ Bucket: settings.s3.bucket }),
        sendOptions(signal),
      );
      probeKey = [settings.s3.prefix.replace(/\/+$/u, ''), '.airbyte-check-' + randomUUID()]
        .filter((part) => part.length > 0)
        .join('/');
      await client.send(
        new PutObjectCommand({
          Bucket: settings.s3.bucket,
          Key: probeKey,
          Body: 'airbyte destination check',
        }),
        sendOptions(signal),
      );
      await client.send(
        new HeadObjectCommand({ Bucket: settings.s3.bucket, Key: probeKey }),
        sendOptions(signal),
      );
      await client.send(
        new ListObjectsV2Command({
          Bucket: settings.s3.bucket,
          Prefix: probeKey,
          MaxKeys: 1,
        }),
        sendOptions(signal),
      );
      await client.send(
        new DeleteObjectCommand({ Bucket: settings.s3.bucket, Key: probeKey }),
        sendOptions(signal),
      );
      probeKey = undefined;
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'S3 destination bucket could not be accessed',
      };
    } finally {
      if (probeKey !== undefined && probeBucket !== undefined && client !== undefined) {
        await client.send(
          new DeleteObjectCommand({ Bucket: probeBucket, Key: probeKey }),
        ).catch(() => undefined);
      }
      client?.destroy();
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
    const client = this.createClient(settings.s3);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        await deleteStreamObjects(
          client,
          settings,
          createDestinationStream(configured),
          true,
          signal,
        );
      }
    } finally {
      client.destroy();
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
    _dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const settings = parseDestinationConfiguration(config);
    const syncStartedAt = new Date();
    const syncUuid = randomUUID();
    const syncId = catalogSyncId(catalog, syncStartedAt.getTime());
    const streams = catalog.streams.map(createDestinationStream);
    validateObjectStorageNames(catalog.streams, (stream) => destinationObjectKey(
      settings, stream, 0, syncId, syncUuid, syncStartedAt,
    ));
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-s3-destination-'));
    let client: S3Client | undefined;
    const writers = new Map<string, ObjectStorageStreamWriter>();
    const uploadedKeys = new Set<string>();
    const previousKeys = new Set<string>();
    const byStream = new Map(streams.map((stream) => [stream.key, stream]));
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const hasOverwrite = streams.some((stream) => (
      stream.configured.destination_sync_mode === 'overwrite'
    ));
    let publicationStarted = false;

    try {
      client = this.createClient(settings.s3);
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'append'
          && stream.configured.destination_sync_mode !== 'overwrite') {
          throw new ConfigurationError('S3 destination supports append and overwrite sync modes');
        }
        if (stream.minimumGenerationId > stream.generationId) {
          throw new ConfigurationError('minimum_generation_id cannot be greater than generation_id');
        }
        writers.set(
          stream.key,
          new ObjectStorageStreamWriter(objectStorageWriterSettings(settings), stream.configured, tempDirectory),
        );
      }
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        for await (const key of listObjectKeys(client, settings, streamObjectListPrefix(settings, stream.configured), signal)) {
          previousKeys.add(key);
        }
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const recordKey = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byStream.get(recordKey);
          const writer = writers.get(recordKey);
          if (stream === undefined || writer === undefined) {
            throw new ConfigurationError(
              'S3 destination received an unconfigured stream: ' + message.record.stream,
            );
          }
          if (message.record.file_reference !== undefined) {
            const key = await uploadReferencedFile(
              client,
              settings,
              stream,
              message.record,
              syncId,
              syncUuid,
              syncStartedAt,
              fileTransfer,
              uploadedKeys,
              signal,
            );
            uploadedKeys.add(key);
          }
          await writer.append(createAirbyteEnvelope(message.record, stream), signal);
        } else if (message.type === 'STATE') {
          for (const writer of writers.values()) await writer.checkpoint(signal);
          await this.uploadCompletedSegments(
            client,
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
      await this.uploadCompletedSegments(
        client,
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
        await deleteStreamObjects(client, settings, stream, uploadedKeys, signal, previousKeys);
      }
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (hasOverwrite && !publicationStarted && client !== undefined) {
        await deleteUploadedObjects(client, settings, uploadedKeys).catch(() => undefined);
      }
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('S3 destination write could not complete', { cause: error });
    } finally {
      await Promise.all([...writers.values()].map((writer) => writer.dispose()));
      await rm(tempDirectory, { recursive: true, force: true });
      client?.destroy();
    }
  }

  private createClient(settings: S3FileConfiguration): S3Client {
    return this.clientFactory(createS3ClientOptions(settings));
  }

  private async uploadCompletedSegments(
    client: S3Client,
    settings: S3DestinationConfiguration,
    streams: S3DestinationStream[],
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
        const key = destinationObjectKey(
          settings,
          stream.configured,
          segment.partNumber,
          syncId,
          syncUuid,
          syncStartedAt,
        );
        assertNewObjectKey(uploadedKeys, key);
        const uploadController = new AbortController();
        const abortUpload = (): void => uploadController.abort(signal?.reason);
        signal?.addEventListener('abort', abortUpload, { once: true });
        try {
          const upload = new Upload({
            client,
            params: {
              Bucket: settings.s3.bucket,
              Key: key,
              IfNoneMatch: '*',
              Body: createReadStream(segment.path, signal === undefined ? undefined : { signal }),
              ContentType: contentType(settings.format),
              ...(isGzipObjectStorageOutput(settings) ? { ContentEncoding: 'gzip' } : {}),
              Metadata: {
                'ab-generation-id': String(stream.generationId),
                'ab-stream-key': stream.streamMarker,
              },
            },
            partSize: settings.multipartPartSizeBytes,
            queueSize: settings.multipartUploadConcurrency,
            leavePartsOnError: false,
            abortController: uploadController,
          });
          await upload.done();
          uploadedKeys.add(key);
          throwIfAborted(signal);
          await rm(segment.path, { force: true });
        } finally {
          signal?.removeEventListener('abort', abortUpload);
          if (signal?.aborted) uploadController.abort(signal.reason);
        }
      }
    }
  }
}

function createAirbyteEnvelope(
  record: AirbyteRecordMessage,
  stream: S3DestinationStream,
): AirbyteEnvelope {
  const changes = (record.meta?.changes ?? []).map((change) => ({
    field: change.field,
    change: change.change,
    reason: change.reason,
  }));
  return {
    _airbyte_raw_id: randomUUID(),
    _airbyte_extracted_at: record.emitted_at,
    _airbyte_generation_id: stream.generationId,
    _airbyte_meta: {
      changes,
      sync_id: stream.configured.sync_id ?? null,
    },
    _airbyte_data: selectCatalogFields(record.data, stream.configured.stream.json_schema),
  };
}

async function uploadReferencedFile(
  client: S3Client,
  settings: S3DestinationConfiguration,
  stream: S3DestinationStream,
  record: AirbyteRecordMessage,
  syncId: number,
  syncUuid: string,
  syncStartedAt: Date,
  fileTransfer: AirbyteFileTransferConfig | undefined,
  uploadedKeys: ReadonlySet<string>,
  signal?: AbortSignal,
): Promise<string> {
  const reference = record.file_reference;
  if (reference === undefined) throw new SyncError('S3 destination file reference is missing');
  const stagingFileUrl = reference.staging_file_url;
  if (typeof stagingFileUrl !== 'string' || !isAbsolute(stagingFileUrl) || stagingFileUrl.includes('\0')) {
    throw new SyncError('S3 destination file references must point to an absolute staged file path');
  }
  if (fileTransfer === undefined) {
    throw new SyncError('S3 destination received a file reference without a staging directory');
  }

  let stagedFilePath: string;
  try {
    const stagingRoot = await realpath(resolve(fileTransfer.stagingDirectory));
    stagedFilePath = await realpath(stagingFileUrl);
    const stagedRelativePath = relative(stagingRoot, stagedFilePath);
    if (stagedRelativePath.length === 0
      || stagedRelativePath === '..'
      || stagedRelativePath.startsWith(`..${sep}`)
      || isAbsolute(stagedRelativePath)
      || !(await stat(stagedFilePath)).isFile()) {
      throw new Error('staged file is outside the staging directory');
    }
  } catch (error) {
    throw new SyncError('S3 destination file reference does not resolve to a staged file', { cause: error });
  }

  const filePath = sourceFilePath(
    reference.source_file_relative_path ?? basename(stagingFileUrl),
    stream.configured.stream.name,
  );
  const outputKey = destinationObjectKey(settings, stream.configured, 0, syncId, syncUuid, syncStartedAt);
  const lastSeparator = outputKey.lastIndexOf('/');
  const streamPrefix = lastSeparator < 0 ? '' : outputKey.slice(0, lastSeparator);
  const key = [streamPrefix, syncUuid, filePath].filter((part) => part.length > 0).join('/');
  assertNewObjectKey(uploadedKeys, key);
  const contentTypeValue = record.data.mime_type;
  const contentType = typeof contentTypeValue === 'string' && contentTypeValue.trim().length > 0
    ? contentTypeValue
    : 'application/octet-stream';
  const uploadController = new AbortController();
  const abortUpload = (): void => uploadController.abort(signal?.reason);
  signal?.addEventListener('abort', abortUpload, { once: true });
  try {
    const upload = new Upload({
      client,
      params: {
        Bucket: settings.s3.bucket,
        Key: key,
        IfNoneMatch: '*',
        Body: createReadStream(stagedFilePath, signal === undefined ? undefined : { signal }),
        ContentType: contentType,
        Metadata: {
          'ab-generation-id': String(stream.generationId),
          'ab-stream-key': stream.streamMarker,
        },
      },
      partSize: settings.multipartPartSizeBytes,
      queueSize: settings.multipartUploadConcurrency,
      leavePartsOnError: false,
      abortController: uploadController,
    });
    await upload.done();
    throwIfAborted(signal);
    return key;
  } finally {
    signal?.removeEventListener('abort', abortUpload);
    if (signal?.aborted) uploadController.abort(signal.reason);
  }
}

function sourceFilePath(value: string | undefined, streamName: string): string {
  if (typeof value !== 'string' || value.trim().length === 0 || value.includes('\0')
    || value.includes('\\') || isAbsolute(value)) {
    throw new SyncError('S3 destination file references need a relative source file path');
  }
  const parts = value.split('/');
  if (parts.some((part) => part.length === 0 || part === '.' || part === '..')) {
    throw new SyncError('S3 destination file path must stay inside the stream directory');
  }
  const streamParts = streamName.split('/').filter((part) => part.length > 0 && part !== '.');
  if (streamParts.some((part) => part === '..')) {
    throw new SyncError('S3 destination stream name cannot contain a parent path');
  }
  const includesStreamPrefix = streamParts.length > 0 && parts.length > streamParts.length
    && streamParts.every((part, index) => parts[index] === part);
  const fileParts = includesStreamPrefix ? parts.slice(streamParts.length) : parts;
  if (fileParts.length === 0) throw new SyncError('S3 destination file reference has no file name');
  return fileParts.join('/');
}

function parseDestinationConfiguration(config: JsonObject): S3DestinationConfiguration {
  const s3 = parseS3Configuration(config);
  if (s3.authenticationType === 'anonymous') {
    throw new ConfigurationError('S3 destinations require default AWS credentials or access_key authentication');
  }
  const format = stringOption(config.format, 'jsonl', 'format');
  if (format !== 'csv' && format !== 'jsonl' && format !== 'avro' && format !== 'parquet') {
    throw new ConfigurationError('format must be csv, jsonl, avro, or parquet');
  }
  const compression = parseCompression(format, optionalString(config.compression_codec));
  const delimiter = stringOption(config.csv_delimiter, ',', 'csv_delimiter');
  if (delimiter.length !== 1 || /[\r\n"]/u.test(delimiter)) {
    throw new ConfigurationError('csv_delimiter must be one character other than a quote or line break');
  }
  const pathFormat = stringOption(config.path_format, '${NAMESPACE}/${STREAM_NAME}', 'path_format');
  validateObjectPathFormat(pathFormat);
  const fileNamePattern = stringOption(
    config.file_name_pattern,
    '{date}_{timestamp}_{sync_id}_{sync_uuid}_{part_number}.{format_extension}',
    'file_name_pattern',
  );
  if (/[\\/]/u.test(fileNamePattern)) {
    throw new ConfigurationError('file_name_pattern must not include a path separator');
  }
  validateObjectFilenamePattern(fileNamePattern);
  return {
    s3,
    format,
    compression,
    delimiter,
    pathFormat,
    fileNamePattern,
    maxFileSizeBytes: positiveInteger(config.max_file_size_mb, 200, 'max_file_size_mb') * 1024 * 1024,
    parquetRowGroupSize: positiveInteger(config.parquet_row_group_size, 10000, 'parquet_row_group_size'),
    multipartPartSizeBytes: positiveInteger(
      config.multipart_part_size_mb,
      8,
      'multipart_part_size_mb',
      5,
    ) * 1024 * 1024,
    multipartUploadConcurrency: positiveInteger(
      config.multipart_upload_concurrency,
      4,
      'multipart_upload_concurrency',
    ),
  };
}

function objectStorageWriterSettings(
  settings: S3DestinationConfiguration,
): ObjectStorageWriterSettings {
  return {
    format: settings.format,
    compression: settings.compression,
    delimiter: settings.delimiter,
    maxFileSizeBytes: settings.maxFileSizeBytes,
    parquetRowGroupSize: settings.parquetRowGroupSize,
    avroRecordName: 'AirbyteS3Record',
  };
}

function parseCompression(
  format: S3DestinationFormat,
  configured: string | undefined,
): S3DestinationCompression {
  if (format === 'csv' || format === 'jsonl') {
    const compression = (configured ?? 'gzip').toLowerCase();
    if (compression !== 'gzip' && compression !== 'none') {
      throw new ConfigurationError('CSV and JSONL compression_codec must be gzip or none');
    }
    return compression as 'gzip' | 'none';
  }
  if (format === 'avro') {
    const compression = (configured ?? 'deflate').toLowerCase();
    if (!['deflate', 'null', 'none', 'bzip2', 'xz', 'zstandard', 'snappy'].includes(compression)) {
      throw new ConfigurationError('Avro compression_codec must be deflate, null, none, bzip2, xz, zstandard, or snappy');
    }
    return compression === 'none' ? 'null' : compression as S3DestinationCompression;
  }
  const compression = (configured ?? 'UNCOMPRESSED').toUpperCase();
  if (compression === 'NONE') return 'UNCOMPRESSED';
  if (!['UNCOMPRESSED', 'SNAPPY', 'GZIP', 'BROTLI', 'LZO', 'LZ4', 'LZ4_RAW', 'ZSTD'].includes(compression)) {
    throw new ConfigurationError('Parquet compression_codec must be UNCOMPRESSED, SNAPPY, GZIP, BROTLI, LZO, LZ4, LZ4_RAW, or ZSTD');
  }
  return compression as S3ParquetCompression;
}

function createDestinationStream(configured: ConfiguredAirbyteStream): S3DestinationStream {
  return {
    configured,
    key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
    streamMarker: createHash('sha256')
      .update(JSON.stringify([configured.stream.name, configured.stream.namespace ?? null]))
      .digest('hex')
      .slice(0, 32),
    generationId: nonNegativeId(configured.generation_id),
    minimumGenerationId: nonNegativeId(configured.minimum_generation_id),
  };
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function catalogSyncId(catalog: ConfiguredAirbyteCatalog, fallback: number): number {
  const configured = catalog.streams.find((stream) => Number.isSafeInteger(stream.sync_id)
    && (stream.sync_id ?? -1) >= 0)?.sync_id;
  return configured ?? fallback;
}

function nonNegativeId(value: number | null | undefined): number {
  if (value === undefined || value === null) return 0;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError('generation and sync IDs must be non-negative safe integers');
  }
  return value;
}

function destinationObjectKey(
  settings: S3DestinationConfiguration,
  configured: ConfiguredAirbyteStream,
  partNumber: number,
  syncId: number,
  syncUuid: string,
  now: Date,
): string {
  const configuredName = configured.destination_object_name ?? configured.stream.name;
  const pathValues: Record<string, string> = {
    NAMESPACE: safePathSegment(configured.stream.namespace ?? ''),
    STREAM_NAME: safePathSegment(configuredName),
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
    if (value === undefined) {
      throw new ConfigurationError('Unsupported file_name_pattern variable: {' + name + '}');
    }
    return value;
  });
  const pathPrefix = [settings.s3.prefix, path]
    .map((part) => part.replace(/^\/+|\/+$/gu, ''))
    .filter((part) => part.length > 0)
    .join('/');
  return pathPrefix.length === 0 ? filename : pathPrefix + '/' + filename;
}

function safePathSegment(value: string): string {
  return value.replaceAll('/', '%2F').replaceAll('\\', '%5C');
}

function padNumber(value: number, width = 2): string {
  return String(value).padStart(width, '0');
}

function fileExtension(settings: S3DestinationConfiguration): string {
  if (settings.format === 'csv') return 'csv' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'jsonl') return 'jsonl' + (settings.compression === 'gzip' ? '.gz' : '');
  if (settings.format === 'avro') return 'avro';
  return 'parquet';
}

function contentType(format: S3DestinationFormat): string {
  if (format === 'csv') return 'text/csv';
  if (format === 'jsonl') return 'application/x-ndjson';
  if (format === 'avro') return 'application/avro';
  return 'application/vnd.apache.parquet';
}

async function* listObjectKeys(
  client: S3Client,
  settings: S3DestinationConfiguration,
  prefix: string,
  signal?: AbortSignal,
): AsyncGenerator<string> {
  let continuationToken: string | undefined;
  const seenTokens = new Set<string>();
  do {
    throwIfAborted(signal);
    const response = await client.send(
      new ListObjectsV2Command({
        Bucket: settings.s3.bucket,
        Prefix: prefix,
        ...(continuationToken === undefined ? {} : { ContinuationToken: continuationToken }),
      }),
      sendOptions(signal),
    );
    for (const object of response.Contents ?? []) {
      if (object.Key !== undefined) yield object.Key;
    }
    if (response.IsTruncated === true && response.NextContinuationToken === undefined) {
      throw new SyncError('S3 returned a truncated listing without a continuation token');
    }
    const nextToken = response.IsTruncated === true ? response.NextContinuationToken : undefined;
    if (nextToken !== undefined && seenTokens.has(nextToken)) {
      throw new SyncError('S3 returned a repeated ListObjectsV2 continuation token');
    }
    if (nextToken !== undefined) seenTokens.add(nextToken);
    continuationToken = nextToken;
  } while (continuationToken !== undefined);
}

async function deleteStreamObjects(
  client: S3Client,
  settings: S3DestinationConfiguration,
  stream: S3DestinationStream,
  retainedKeys: ReadonlySet<string> | true,
  signal?: AbortSignal,
  previousKeys?: ReadonlySet<string>,
): Promise<void> {
  const deleteKeys: string[] = [];
  for await (const key of listObjectKeys(
    client,
    settings,
    streamObjectListPrefix(settings, stream.configured),
    signal,
  )) {
    throwIfAborted(signal);
    if (previousKeys !== undefined && !previousKeys.has(key)) continue;
    const head = await client.send(
      new HeadObjectCommand({ Bucket: settings.s3.bucket, Key: key }),
      sendOptions(signal),
    );
    if (head.Metadata?.['ab-stream-key'] !== stream.streamMarker) continue;
    if (retainedKeys === true || !retainedKeys.has(key)) deleteKeys.push(key);
  }

  for (let offset = 0; offset < deleteKeys.length; offset += 1000) {
    throwIfAborted(signal);
    const keys = deleteKeys.slice(offset, offset + 1000);
    const response = await client.send(
      new DeleteObjectsCommand({
        Bucket: settings.s3.bucket,
        Delete: { Objects: keys.map((Key) => ({ Key })), Quiet: true },
      }),
      sendOptions(signal),
    );
    if (response.Errors !== undefined && response.Errors.length > 0) {
      throw new SyncError('S3 could not remove all superseded destination objects');
    }
  }
}

async function deleteUploadedObjects(
  client: S3Client,
  settings: S3DestinationConfiguration,
  keys: ReadonlySet<string>,
): Promise<void> {
  const names = [...keys];
  for (let offset = 0; offset < names.length; offset += 1000) {
    await client.send(new DeleteObjectsCommand({
      Bucket: settings.s3.bucket,
      Delete: { Objects: names.slice(offset, offset + 1000).map((Key) => ({ Key })), Quiet: true },
    }));
  }
}

function streamObjectListPrefix(
  settings: S3DestinationConfiguration,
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
  const rootPrefix = settings.s3.prefix.replace(/^\/+|\/+$/gu, '');
  const prefix = [rootPrefix, normalizedStablePath]
    .filter((part) => part.length > 0)
    .join('/');
  if (prefix.length === 0) return '';
  if (dynamicMatch === null || normalizedStablePath.length === 0 || stablePath.endsWith('/')) {
    return prefix + '/';
  }
  return prefix;
}

function selectCatalogFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}

function stringOption(value: unknown, fallback: string, name: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string') {
    throw new ConfigurationError('Configuration field "' + name + '" must be a string');
  }
  if (value.length === 0) {
    throw new ConfigurationError('Configuration field "' + name + '" must not be empty');
  }
  return value;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError('Configuration field must be a string');
  return value;
}

function positiveInteger(value: unknown, fallback: number, name: string, minimum = 1): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < minimum) {
    throw new ConfigurationError(
      'Configuration field "' + name + '" must be an integer greater than or equal to ' + minimum,
    );
  }
  return value;
}

function sendOptions(signal?: AbortSignal): { abortSignal?: AbortSignal } {
  return signal === undefined ? {} : { abortSignal: signal };
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new Error('S3 destination operation was aborted');
}
