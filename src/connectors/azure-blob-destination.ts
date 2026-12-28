import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { BlobServiceClient } from '@azure/storage-blob';
import type { ContainerClient } from '@azure/storage-blob';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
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
  createAzureBlobServiceClient,
  parseAzureBlobConfiguration,
} from './azure-blob-file.js';
import type {
  AzureBlobClientFactory,
  AzureBlobFileConfiguration,
} from './azure-blob-file.js';
import { isGzipObjectStorageOutput, ObjectStorageStreamWriter } from './object-storage-writer.js';
import { assertNewObjectKey, validateObjectStorageNames } from './object-storage-keys.js';
import type {
  ObjectStorageCompression,
  ObjectStorageFormat,
  ObjectStorageWriterSettings,
} from './object-storage-writer.js';

interface AzureBlobDestinationConfiguration {
  azure: AzureBlobFileConfiguration;
  format: ObjectStorageFormat;
  compression: ObjectStorageCompression;
  delimiter: string;
  maxFileSizeBytes: number;
  parquetRowGroupSize: number;
}

interface AzureBlobDestinationStream {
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

const azureBlobDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['storage_account', 'container', 'authentication'],
    additionalProperties: false,
    properties: {
      storage_account: {
        type: 'string',
        minLength: 3,
        maxLength: 24,
        pattern: '^[a-z0-9]{3,24}$',
        description: 'Azure storage account that contains the destination container.',
      },
      container: {
        type: 'string',
        minLength: 3,
        maxLength: 63,
        pattern: '^[a-z0-9](?:[a-z0-9-]*[a-z0-9])$',
        description: 'Existing blob container that receives destination objects.',
      },
      prefix: {
        type: 'string',
        default: '',
        description: 'Root blob name prefix for destination files.',
      },
      endpoint: {
        type: 'string',
        format: 'uri',
        description: 'Optional Blob service endpoint for Azure-compatible storage.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow requests to use HTTP for trusted private or local storage endpoints.',
      },
      authentication: {
        type: 'object',
        required: ['type'],
        additionalProperties: false,
        properties: {
          type: {
            type: 'string',
            enum: ['shared_key', 'sas_token'],
          },
          shared_key: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'Storage account shared key.',
          },
          sas_token: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'SAS token with list, write, and delete permissions.',
          },
        },
        oneOf: [
          {
            required: ['type', 'shared_key'],
            properties: { type: { const: 'shared_key' } },
          },
          {
            required: ['type', 'sas_token'],
            properties: { type: { const: 'sas_token' } },
          },
        ],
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

export interface AzureBlobDestinationOptions {
  clientFactory?: AzureBlobClientFactory;
}

export class AzureBlobDestination implements AirbyteDestination {
  private readonly clientFactory: AzureBlobClientFactory;

  constructor(options: AzureBlobDestinationOptions = {}) {
    this.clientFactory = options.clientFactory
      ?? ((url, credential) => new BlobServiceClient(url, credential));
  }

  spec(): ConnectorSpecification {
    return azureBlobDestinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let probeContainer: ContainerClient | undefined;
    let probeName: string | undefined;
    try {
      const settings = parseDestinationConfiguration(config);
      probeContainer = this.createContainer(settings.azure);
      await probeContainer.getProperties(signal === undefined ? {} : { abortSignal: signal });
      probeName = [settings.azure.prefix.replace(/^\/+|\/+$/gu, ''), '.airbyte-check-' + randomUUID()]
        .filter((part) => part.length > 0)
        .join('/');
      const probeBlob = probeContainer.getBlockBlobClient(probeName);
      await probeBlob.uploadData(Buffer.from('airbyte destination check'), {
        metadata: { ab_check: 'true' },
        ...(signal === undefined ? {} : { abortSignal: signal }),
      });
      await probeBlob.getProperties(signal === undefined ? {} : { abortSignal: signal });
      for await (const _blob of probeContainer.listBlobsFlat({
        prefix: probeName,
        includeMetadata: true,
        ...(signal === undefined ? {} : { abortSignal: signal }),
      })) break;
      await probeContainer.deleteBlob(probeName, signal === undefined ? {} : { abortSignal: signal });
      probeName = undefined;
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Azure Blob destination container could not be accessed',
      };
    } finally {
      if (probeContainer !== undefined && probeName !== undefined) {
        await probeContainer.deleteBlob(probeName).catch(() => undefined);
      }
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
    const container = this.createContainer(settings.azure);
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      await deleteStreamBlobs(container, settings, createDestinationStream(configured), new Set(), signal);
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
    validateObjectStorageNames(catalog.streams, (stream) => destinationBlobName(
      settings, stream, 0, syncId, syncUuid, syncStartedAt,
    ));
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-azure-blob-destination-'));
    const writers = new Map<string, ObjectStorageStreamWriter>();
    const uploadedKeys = new Set<string>();
    const previousKeys = new Set<string>();
    const byStream = new Map(streams.map((stream) => [stream.key, stream]));
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const hasOverwrite = streams.some((stream) => (
      stream.configured.destination_sync_mode === 'overwrite'
    ));
    let publicationStarted = false;
    let container: ContainerClient | undefined;

    try {
      container = this.createContainer(settings.azure);
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'append'
          && stream.configured.destination_sync_mode !== 'overwrite') {
          throw new ConfigurationError('Azure Blob destination supports append and overwrite sync modes');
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
        for await (const blob of container.listBlobsFlat({
          prefix: streamBlobPrefix(settings, stream.configured),
          ...(signal === undefined ? {} : { abortSignal: signal }),
        })) previousKeys.add(blob.name);
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byStream.get(key);
          const writer = writers.get(key);
          if (stream === undefined || writer === undefined) {
            throw new ConfigurationError('Azure Blob destination received an unconfigured stream: ' + message.record.stream);
          }
          await writer.append(createAirbyteEnvelope(message.record, stream), signal);
        } else if (message.type === 'STATE') {
          for (const writer of writers.values()) await writer.checkpoint(signal);
          await uploadCompletedSegments(container, settings, streams, writers, syncId, syncUuid, syncStartedAt, uploadedKeys, signal);
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      for (const writer of writers.values()) await writer.finish(signal);
      await uploadCompletedSegments(container, settings, streams, writers, syncId, syncUuid, syncStartedAt, uploadedKeys, signal);
      publicationStarted = true;
      for (const stream of streams) {
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        throwIfAborted(signal);
        await deleteStreamBlobs(container, settings, stream, uploadedKeys, signal, previousKeys);
      }
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (hasOverwrite && !publicationStarted && container !== undefined) {
        for (const name of uploadedKeys) await container.deleteBlob(name).catch(() => undefined);
      }
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Azure Blob destination write could not complete', { cause: error });
    } finally {
      await Promise.all([...writers.values()].map((writer) => writer.dispose()));
      await rm(tempDirectory, { recursive: true, force: true });
    }
  }

  private createContainer(settings: AzureBlobFileConfiguration): ContainerClient {
    return createAzureBlobServiceClient(settings, this.clientFactory).getContainerClient(settings.container);
  }
}

async function uploadCompletedSegments(
  container: ContainerClient,
  settings: AzureBlobDestinationConfiguration,
  streams: AzureBlobDestinationStream[],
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
    for (const segment of writer.takeCompletedSegments()) {
      throwIfAborted(signal);
      const blobName = destinationBlobName(settings, stream.configured, segment.partNumber, syncId, syncUuid, syncStartedAt);
      assertNewObjectKey(uploadedKeys, blobName);
      await container.getBlockBlobClient(blobName).uploadFile(segment.path, {
        conditions: { ifNoneMatch: '*' },
        metadata: {
          ab_generation_id: String(stream.generationId),
          ab_stream_key: stream.streamMarker,
        },
        blobHTTPHeaders: {
          blobContentType: contentType(settings.format),
          ...(isGzipObjectStorageOutput(settings) ? { blobContentEncoding: 'gzip' } : {}),
        },
        ...(signal === undefined ? {} : { abortSignal: signal }),
      });
      uploadedKeys.add(blobName);
      await rm(segment.path, { force: true });
    }
  }
}

async function deleteStreamBlobs(
  container: ContainerClient,
  settings: AzureBlobDestinationConfiguration,
  stream: AzureBlobDestinationStream,
  retainedKeys: ReadonlySet<string>,
  signal?: AbortSignal,
  previousKeys?: ReadonlySet<string>,
): Promise<void> {
  const prefix = streamBlobPrefix(settings, stream.configured);
  for await (const blob of container.listBlobsFlat({
    prefix,
    includeMetadata: true,
    ...(signal === undefined ? {} : { abortSignal: signal }),
  })) {
    throwIfAborted(signal);
    if (previousKeys !== undefined && !previousKeys.has(blob.name)) continue;
    let metadata = blob.metadata;
    if (metadata === undefined) {
      metadata = (await container.getBlobClient(blob.name).getProperties(
        signal === undefined ? {} : { abortSignal: signal },
      )).metadata;
    }
    if ((metadata?.ab_stream_key ?? metadata?.['ab-stream-key']) !== stream.streamMarker) continue;
    if (retainedKeys.has(blob.name)) continue;
    await container.deleteBlob(blob.name, signal === undefined ? {} : { abortSignal: signal });
  }
}

function parseDestinationConfiguration(config: JsonObject): AzureBlobDestinationConfiguration {
  const azure = parseAzureBlobConfiguration(config);
  if (azure.authenticationType === 'anonymous') {
    throw new ConfigurationError('Azure Blob destinations require shared_key or sas_token authentication');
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
  const maxFileSizeMb = positiveInteger(config.max_file_size_mb, 200, 'max_file_size_mb');
  if (maxFileSizeMb > Math.floor(Number.MAX_SAFE_INTEGER / (1024 * 1024))) {
    throw new ConfigurationError('max_file_size_mb is too large');
  }
  return {
    azure,
    format,
    compression,
    delimiter,
    maxFileSizeBytes: maxFileSizeMb * 1024 * 1024,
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

function writerSettings(settings: AzureBlobDestinationConfiguration): ObjectStorageWriterSettings {
  return {
    format: settings.format,
    compression: settings.compression,
    delimiter: settings.delimiter,
    maxFileSizeBytes: settings.maxFileSizeBytes,
    parquetRowGroupSize: settings.parquetRowGroupSize,
    avroRecordName: 'AirbyteAzureBlobRecord',
  };
}

function createDestinationStream(configured: ConfiguredAirbyteStream): AzureBlobDestinationStream {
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

function createAirbyteEnvelope(record: AirbyteRecordMessage, stream: AzureBlobDestinationStream): AirbyteEnvelope {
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

function destinationBlobName(
  settings: AzureBlobDestinationConfiguration,
  configured: ConfiguredAirbyteStream,
  partNumber: number,
  syncId: number,
  syncUuid: string,
  now: Date,
): string {
  const namespace = safePathSegment(configured.stream.namespace ?? '');
  const streamName = safePathSegment(configured.destination_object_name ?? configured.stream.name);
  const extension = fileExtension(settings);
  const fileName = `${now.toISOString().slice(0, 10).replaceAll('-', '_')}_${syncId}_${syncUuid}_${partNumber}.${extension}`;
  return [settings.azure.prefix, namespace, streamName, fileName]
    .map((part) => part.replace(/^\/+|\/+$/gu, ''))
    .filter((part) => part.length > 0)
    .join('/');
}

function streamBlobPrefix(
  settings: AzureBlobDestinationConfiguration,
  configured: ConfiguredAirbyteStream,
): string {
  return [
    settings.azure.prefix.replace(/^\/+|\/+$/gu, ''),
    safePathSegment(configured.stream.namespace ?? ''),
    safePathSegment(configured.destination_object_name ?? configured.stream.name),
  ]
    .filter((part) => part.length > 0)
    .join('/') + '/';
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

function fileExtension(settings: AzureBlobDestinationConfiguration): string {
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
  return signal.reason instanceof Error ? signal.reason : new Error('Azure Blob destination operation aborted');
}
