import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import {
  DeleteObjectsCommand,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, posix } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { createGzip } from 'node:zlib';
import { Client } from 'pg';
import type { ClientConfig } from 'pg';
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
import { createS3ClientOptions, parseS3Configuration } from './s3-file.js';
import type { S3FileConfiguration } from './s3-file.js';
import { redshiftSslConfiguration } from './redshift-tls.js';
import type { RedshiftSslMode } from './redshift-tls.js';
import { openSshDatabaseTunnel, sshDatabaseTunnelSpecification } from './ssh-database-tunnel.js';
import type { SshDatabaseTunnel } from './ssh-database-tunnel.js';

interface RedshiftSettings {
  host: string;
  port: number;
  database: string;
  username: string;
  password: string;
  sslMode: RedshiftSslMode;
  caCertificate?: string;
  defaultSchema: string;
  connectionTimeoutMs: number;
  maxFileSizeBytes: number;
  s3: S3FileConfiguration;
  s3BucketPath: string;
  purgeStagingFiles: boolean;
}

interface RedshiftColumn {
  sourceName: string;
  name: string;
  schema: JsonObject;
  type: string;
  metadata: boolean;
}

interface RedshiftStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  streamMarker: string;
  schema: string;
  targetTable: string;
  writeTable: string;
  mode: 'append' | 'overwrite' | 'append_dedup';
  overwrite: boolean;
  deduplicate: boolean;
  cdc: boolean;
  truncateSequence: number | undefined;
  recordSequence: number;
  sequenceColumn: string;
  runColumn: string;
  signatureColumn: string;
  runNumber: number;
  lastSignature: string | undefined;
  generationId: number;
  minimumGenerationId: number;
  columns: RedshiftColumn[];
  primaryKey: string[];
  writer: RedshiftStageWriter;
}

interface RedshiftStageSegment {
  path: string;
  partNumber: number;
}

export interface RedshiftDestinationOptions {
  clientFactory?: (configuration: ClientConfig) => Client;
  s3ClientFactory?: (configuration: S3ClientConfig) => S3Client;
}

const redshiftDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: [
      'host', 'database', 'username', 'password', 's3_bucket', 's3_region',
      's3_access_key_id', 's3_secret_access_key',
    ],
    additionalProperties: false,
    properties: {
      host: { type: 'string', minLength: 1, description: 'Redshift cluster or serverless endpoint.' },
      port: { type: 'integer', minimum: 1, maximum: 65535, default: 5439 },
      database: { type: 'string', minLength: 1 },
      username: { type: 'string', minLength: 1 },
      password: { type: 'string', minLength: 1, airbyte_secret: true },
      ssl_mode: {
        type: 'string',
        enum: ['require', 'verify-ca', 'verify-full'],
        default: 'verify-full',
        description: 'Redshift connections always use TLS. Choose how the server certificate is validated.',
      },
      ssl_ca_certificate: { type: 'string', description: 'Optional CA certificate for Redshift TLS verification.' },
      default_schema: { type: 'string', minLength: 1, default: 'public' },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      s3_bucket: { type: 'string', minLength: 3, maxLength: 63 },
      s3_region: { type: 'string', minLength: 1 },
      s3_access_key_id: { type: 'string', minLength: 1, airbyte_secret: true },
      s3_secret_access_key: { type: 'string', minLength: 1, airbyte_secret: true },
      s3_session_token: { type: 'string', minLength: 1, airbyte_secret: true },
      s3_bucket_path: { type: 'string', default: '' },
      purge_staging_files: { type: 'boolean', default: true },
      max_file_size_mb: { type: 'integer', minimum: 1, default: 64 },
      tunnel_method: {
        ...sshDatabaseTunnelSpecification,
        description: 'Optional SSH tunnel for the Redshift database connection.',
      },
    },
  },
};

export class RedshiftDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = redshiftTarget(parseRedshiftConfiguration(config), stream);
    return JSON.stringify([target.schema, target.name]);
  }

  private readonly clientFactory: (configuration: ClientConfig) => Client;
  private readonly s3ClientFactory: (configuration: S3ClientConfig) => S3Client;

  constructor(options: RedshiftDestinationOptions = {}) {
    this.clientFactory = options.clientFactory ?? ((configuration) => new Client(configuration));
    this.s3ClientFactory = options.s3ClientFactory ?? ((configuration) => new S3Client(configuration));
  }

  spec(): ConnectorSpecification {
    return redshiftDestinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let settings: RedshiftSettings | undefined;
    let connection: RedshiftConnection | undefined;
    let s3Client: S3Client | undefined;
    let probeKey: string | undefined;
    try {
      settings = parseRedshiftConfiguration(config);
      connection = await connectRedshift(settings, config, this.clientFactory, signal);
      await connection.client.query('SELECT 1');
      s3Client = this.s3ClientFactory(createS3ClientOptions(settings.s3));
      probeKey = posix.join(settings.s3BucketPath, '.airbyte-check-' + randomUUID());
      await s3Client.send(new PutObjectCommand({
        Bucket: settings.s3.bucket,
        Key: probeKey,
        Body: Buffer.from('airbyte redshift destination check'),
      }), signal === undefined ? {} : { abortSignal: signal });
      await deleteS3Objects(s3Client, settings.s3.bucket, [probeKey], signal);
      probeKey = undefined;
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Redshift destination could not access the database and S3 staging bucket',
      };
    } finally {
      if (probeKey !== undefined && s3Client !== undefined && settings !== undefined) {
        await deleteS3Objects(s3Client, settings.s3.bucket, [probeKey]).catch(() => undefined);
      }
      s3Client?.destroy();
      await closeRedshiftConnection(connection);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseRedshiftConfiguration(config);
    const connection = await connectRedshift(settings, config, this.clientFactory, signal);
    try {
      await connection.client.query('BEGIN');
      try {
        for (const configured of catalog.streams) {
          throwIfAborted(signal);
          const target = redshiftTarget(settings, configured);
          if (await redshiftTableExists(connection.client, target.schema, target.name)) {
            await connection.client.query(`DELETE FROM ${qualifiedIdentifier(target)}`);
          }
        }
        await connection.client.query('COMMIT');
      } catch (error) {
        await connection.client.query('ROLLBACK').catch(() => undefined);
        throw error;
      }
    } finally {
      await closeRedshiftConnection(connection);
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
    const settings = parseRedshiftConfiguration(config);
    const syncUuid = randomUUID();
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-redshift-destination-'));
    const streams: RedshiftStream[] = [];
    const byStream = new Map<string, RedshiftStream>();
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const uploadedKeys: string[] = [];
    const hasDeferredState = catalog.streams.some((configured) => configured.destination_sync_mode === 'overwrite'
      || configured.destination_sync_mode === 'append_dedup');
    let connection: RedshiftConnection | undefined;
    let s3Client: S3Client | undefined;

    try {
      connection = await connectRedshift(settings, config, this.clientFactory, signal);
      s3Client = this.s3ClientFactory(createS3ClientOptions(settings.s3));
      const targetNames = new Set<string>();
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const stream = createRedshiftStream(settings, configured, tempDirectory);
        const targetKey = qualifiedName(stream.schema, stream.targetTable);
        if (targetNames.has(targetKey)) {
          throw new ConfigurationError('Multiple streams target the same Redshift table: ' + targetKey);
        }
        targetNames.add(targetKey);
        streams.push(stream);
        byStream.set(stream.key, stream);
        await prepareRedshiftStream(connection.client, stream, signal);
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byStream.get(key);
          if (stream === undefined) {
            throw new ConfigurationError('Redshift destination received an unconfigured stream: ' + message.record.stream);
          }
          const row = createRedshiftRow(stream, message.record);
          if (stream.deduplicate && stream.cdc && row._ab_cdc_truncate === true) {
            stream.truncateSequence = stream.recordSequence;
            stream.lastSignature = undefined;
            continue;
          }
          if (stream.deduplicate) {
            if (stream.primaryKey.some((column) => row[column] === undefined || row[column] === null)) {
              throw new ConfigurationError(`Redshift append_dedup record is missing a primary key for ${stream.configured.stream.name}`);
            }
            if (!Number.isSafeInteger(stream.recordSequence + 1)) {
              throw new ConfigurationError('Redshift append_dedup record sequence exceeded the supported range');
            }
            row[stream.sequenceColumn] = ++stream.recordSequence;
            const signature = row[stream.signatureColumn];
            if (typeof signature !== 'string') throw new Error('Redshift record signature was not created');
            // Batch adjacent records with the same fields so omitted values stay intact.
            if (signature !== stream.lastSignature) {
              stream.runNumber++;
              stream.lastSignature = signature;
            }
            row[stream.runColumn] = stream.runNumber;
          }
          await stream.writer.append(row, signal);
        } else if (message.type === 'STATE') {
          for (const stream of streams) await stream.writer.checkpoint(signal);
          await uploadAndCopyCompletedSegments(
            connection.client,
            s3Client,
            settings,
            streams,
            syncUuid,
            uploadedKeys,
            signal,
          );
          if (hasDeferredState) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      for (const stream of streams) await stream.writer.finish(signal);
      await uploadAndCopyCompletedSegments(
        connection.client,
        s3Client,
        settings,
        streams,
        syncUuid,
        uploadedKeys,
        signal,
      );
      await finalizeRedshiftStreams(connection.client, streams, signal);
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Redshift destination write could not complete', { cause: error });
    } finally {
      await Promise.all(streams.map((stream) => stream.writer.dispose()));
      if (connection !== undefined) {
        for (const stream of streams) {
          if (!stream.overwrite && !stream.deduplicate) continue;
          await connection.client.query(
            `DROP TABLE IF EXISTS ${qualifiedIdentifier({ schema: stream.schema, name: stream.writeTable })}`,
          ).catch(() => undefined);
        }
      }
      if (settings.purgeStagingFiles && s3Client !== undefined) {
        await deleteS3Objects(s3Client, settings.s3.bucket, uploadedKeys).catch(() => undefined);
      }
      s3Client?.destroy();
      await rm(tempDirectory, { recursive: true, force: true });
      await closeRedshiftConnection(connection);
    }
  }
}

class RedshiftStageWriter {
  private readonly tempDirectory: string;
  private readonly maxFileSizeBytes: number;
  private readonly completed: RedshiftStageSegment[] = [];
  private rows: string[] = [];
  private currentBytes = 0;
  private nextPartNumber = 0;

  constructor(tempDirectory: string, maxFileSizeBytes: number) {
    this.tempDirectory = tempDirectory;
    this.maxFileSizeBytes = maxFileSizeBytes;
  }

  async append(row: JsonObject, signal?: AbortSignal): Promise<void> {
    throwIfAborted(signal);
    const encoded = JSON.stringify(row);
    const rowBytes = Buffer.byteLength(encoded, 'utf8') + 1;
    if (this.rows.length > 0 && this.currentBytes + rowBytes > this.maxFileSizeBytes) {
      await this.seal(signal);
    }
    this.rows.push(encoded);
    this.currentBytes += rowBytes;
    if (this.currentBytes >= this.maxFileSizeBytes) await this.seal(signal);
  }

  async checkpoint(signal?: AbortSignal): Promise<void> {
    await this.seal(signal);
  }

  async finish(signal?: AbortSignal): Promise<void> {
    await this.seal(signal);
  }

  takeCompletedSegments(): RedshiftStageSegment[] {
    return this.completed.splice(0, this.completed.length);
  }

  async dispose(): Promise<void> {
    this.rows = [];
    this.currentBytes = 0;
  }

  private async seal(signal?: AbortSignal): Promise<void> {
    if (this.rows.length === 0) return;
    throwIfAborted(signal);
    const path = join(this.tempDirectory, randomUUID() + '.json.gz');
    const rows = this.rows;
    await pipeline(
      Readable.from(rows.map((row) => row + '\n')),
      createGzip(),
      createWriteStream(path, { flags: 'wx', mode: 0o600 }),
      ...(signal === undefined ? [] : [{ signal }]),
    );
    this.completed.push({ path, partNumber: this.nextPartNumber++ });
    this.rows = [];
    this.currentBytes = 0;
  }
}

interface RedshiftConnection {
  client: Client;
  tunnel?: SshDatabaseTunnel;
}

function parseRedshiftConfiguration(config: JsonObject): RedshiftSettings {
  const s3AccessKeyId = requiredString(config, 's3_access_key_id');
  const s3SecretAccessKey = requiredString(config, 's3_secret_access_key');
  const s3SessionToken = optionalString(config, 's3_session_token');
  const s3 = parseS3Configuration({
    bucket: requiredString(config, 's3_bucket'),
    region: requiredString(config, 's3_region'),
    authentication: {
      type: 'access_key',
      access_key_id: s3AccessKeyId,
      secret_access_key: s3SecretAccessKey,
      ...(s3SessionToken === undefined ? {} : { session_token: s3SessionToken }),
    },
  });
  const s3BucketPathValue = optionalString(config, 's3_bucket_path') ?? '';
  if (s3BucketPathValue.includes('\0')) {
    throw new ConfigurationError('s3_bucket_path must not contain a null character');
  }
  const s3BucketPath = s3BucketPathValue.replace(/^\/+|\/+$/gu, '');
  const defaultSchema = optionalString(config, 'default_schema') ?? 'public';
  if (defaultSchema.trim().length === 0) throw new ConfigurationError('default_schema must be non-empty');
  const host = requiredString(config, 'host').trim();
  if (host.length === 0 || /[\s/?#@\\]/u.test(host)) {
    throw new ConfigurationError('host must be a Redshift hostname or IP address');
  }
  const port = positiveInteger(config.port, 5439, 'port');
  if (port > 65535) throw new ConfigurationError('port must be an integer from 1 to 65535');
  const database = requiredString(config, 'database').trim();
  const username = requiredString(config, 'username').trim();
  if (database.length === 0 || username.length === 0) {
    throw new ConfigurationError('database and username must be non-empty');
  }
  const sslMode = optionalString(config, 'ssl_mode') ?? 'verify-full';
  if (sslMode !== 'require' && sslMode !== 'verify-ca' && sslMode !== 'verify-full') {
    throw new ConfigurationError('ssl_mode must be require, verify-ca, or verify-full');
  }
  const caCertificate = optionalString(config, 'ssl_ca_certificate');
  const purgeStagingFiles = config.purge_staging_files === undefined ? true : config.purge_staging_files;
  if (typeof purgeStagingFiles !== 'boolean') {
    throw new ConfigurationError('purge_staging_files must be a boolean');
  }
  const maxFileSizeMb = positiveInteger(config.max_file_size_mb, 64, 'max_file_size_mb');
  if (maxFileSizeMb > Math.floor(Number.MAX_SAFE_INTEGER / (1024 * 1024))) {
    throw new ConfigurationError('max_file_size_mb is too large');
  }
  return {
    host,
    port,
    database,
    username,
    password: requiredString(config, 'password'),
    sslMode,
    ...(caCertificate === undefined ? {} : { caCertificate }),
    defaultSchema,
    connectionTimeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    maxFileSizeBytes: maxFileSizeMb * 1024 * 1024,
    s3,
    s3BucketPath,
    purgeStagingFiles,
  };
}

async function connectRedshift(
  settings: RedshiftSettings,
  configuration: JsonObject,
  clientFactory: (configuration: ClientConfig) => Client,
  signal?: AbortSignal,
): Promise<RedshiftConnection> {
  throwIfAborted(signal);
  const tunnel = await openSshDatabaseTunnel(configuration, {
    host: settings.host,
    port: settings.port,
    timeoutMs: settings.connectionTimeoutMs,
  }, signal);
  const clientConfiguration: ClientConfig = {
    host: settings.host,
    port: settings.port,
    database: settings.database,
    user: settings.username,
    password: settings.password,
    ssl: redshiftSslConfiguration(settings.sslMode, settings.caCertificate),
    connectionTimeoutMillis: settings.connectionTimeoutMs,
    application_name: 'airbyte-typescript-redshift',
    ...(tunnel === undefined ? {} : { stream: tunnel.createPostgresStream }),
  };
  let client: Client | undefined;
  try {
    client = clientFactory(clientConfiguration);
    await client.connect();
    throwIfAborted(signal);
    return { client, ...(tunnel === undefined ? {} : { tunnel }) };
  } catch (error) {
    await client?.end().catch(() => undefined);
    tunnel?.close();
    throw error;
  }
}

async function closeRedshiftConnection(connection: RedshiftConnection | undefined): Promise<void> {
  if (connection === undefined) return;
  await connection.client.end().catch(() => undefined);
  connection.tunnel?.close();
}

function createRedshiftStream(
  settings: RedshiftSettings,
  configured: ConfiguredAirbyteStream,
  tempDirectory: string,
): RedshiftStream {
  const schemaName = configured.stream.namespace?.trim() || settings.defaultSchema;
  const streamName = configured.destination_object_name ?? configured.stream.name;
  if (streamName.trim().length === 0) {
    throw new ConfigurationError('Redshift destination stream names must be non-empty');
  }
  const schema = redshiftIdentifier(schemaName);
  const targetTable = redshiftIdentifier(streamName);
  const mode = configured.destination_sync_mode;
  if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
    throw new ConfigurationError('Redshift destination supports append, overwrite, and append_dedup sync modes');
  }
  const overwrite = mode === 'overwrite' || mode === 'append_dedup' && configured.sync_mode === 'full_refresh';
  const deduplicate = mode === 'append_dedup';
  const generationId = nonNegativeInteger(configured.generation_id, 'generation_id');
  const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 'minimum_generation_id');
  if (minimumGenerationId > generationId) {
    throw new ConfigurationError('minimum_generation_id cannot be greater than generation_id');
  }
  const properties = schemaProperties(configured.stream.json_schema);
  const columns = createRedshiftColumns(properties);
  const primaryKey = deduplicate ? configuredPrimaryKey(configured, properties) : [];
  const usedColumns = columns.map((column) => column.name);
  const sequenceColumn = unusedRedshiftColumn(usedColumns, 'airbyte_internal_sequence');
  const runColumn = unusedRedshiftColumn([...usedColumns, sequenceColumn], 'airbyte_internal_run');
  const signatureColumn = unusedRedshiftColumn([...usedColumns, sequenceColumn, runColumn], 'airbyte_internal_signature');
  const cdc = Object.hasOwn(properties, '_ab_cdc_deleted_at');
  const writeTable = overwrite || deduplicate ? temporaryTableName() : targetTable;
  return {
    configured,
    key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
    streamMarker: createHash('sha256')
      .update(JSON.stringify([configured.stream.name, configured.stream.namespace ?? null]))
      .digest('hex')
      .slice(0, 32),
    schema,
    targetTable,
    writeTable,
    mode,
    overwrite,
    deduplicate,
    cdc,
    truncateSequence: undefined,
    recordSequence: 0,
    sequenceColumn,
    runColumn,
    signatureColumn,
    runNumber: 0,
    lastSignature: undefined,
    generationId,
    minimumGenerationId,
    columns,
    primaryKey,
    writer: new RedshiftStageWriter(tempDirectory, settings.maxFileSizeBytes),
  };
}

function createRedshiftColumns(properties: Record<string, JsonObject>): RedshiftColumn[] {
  const columns: RedshiftColumn[] = [
    { sourceName: '_airbyte_raw_id', name: '_airbyte_raw_id', schema: { type: 'string' }, type: 'VARCHAR(36)', metadata: true },
    { sourceName: '_airbyte_extracted_at', name: '_airbyte_extracted_at', schema: { type: 'string' }, type: 'TIMESTAMPTZ', metadata: true },
    { sourceName: '_airbyte_generation_id', name: '_airbyte_generation_id', schema: { type: 'integer' }, type: 'BIGINT', metadata: true },
    { sourceName: '_airbyte_meta', name: '_airbyte_meta', schema: { type: 'object' }, type: 'SUPER', metadata: true },
  ];
  const names = new Set(columns.map((column) => column.name));
  for (const [sourceName, schema] of Object.entries(properties)) {
    const name = redshiftIdentifier(sourceName);
    if (names.has(name)) {
      throw new ConfigurationError(`Redshift stream column ${sourceName} conflicts with a reserved or normalized column name`);
    }
    names.add(name);
    columns.push({ sourceName, name, schema, type: redshiftSqlType(schema), metadata: false });
  }
  return columns;
}

function createRedshiftRow(stream: RedshiftStream, record: AirbyteRecordMessage): JsonObject {
  const emittedAt = new Date(record.emitted_at);
  if (!Number.isFinite(emittedAt.getTime())) {
    throw new ConfigurationError('Redshift destination received an invalid record emitted_at timestamp');
  }
  const sourceData = projectAirbyteRecordData(record.data, stream.configured.stream.json_schema);
  const row: JsonObject = {
    _airbyte_raw_id: randomUUID(),
    _airbyte_extracted_at: emittedAt.toISOString(),
    _airbyte_generation_id: stream.generationId,
    _airbyte_meta: {
      changes: (record.meta?.changes ?? []).map((change) => ({
        field: change.field,
        change: change.change,
        reason: change.reason,
      })),
      sync_id: stream.configured.sync_id ?? null,
    },
  };
  for (const column of stream.columns) {
    if (column.metadata) continue;
    setJsonProperty(row, column.name, getJsonProperty(sourceData, column.sourceName) ?? null);
  }
  if (stream.deduplicate) {
    row[stream.signatureColumn] = stream.cdc && row._ab_cdc_deleted_at != null ? 'D' : 'U' + stream.columns.map((column) => (
      column.metadata || Object.hasOwn(sourceData, column.sourceName)
        || stream.cdc && column.name === '_ab_cdc_deleted_at' ? '1' : '0'
    )).join('');
  }
  return row;
}

async function prepareRedshiftStream(client: Client, stream: RedshiftStream, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  await client.query(`CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(stream.schema)}`);
  const target = { schema: stream.schema, name: stream.targetTable };
  if (!stream.overwrite) await createOrUpdateRedshiftTable(client, target, stream.columns);
  if (stream.deduplicate) {
    await createOrUpdateRedshiftTable(
      client,
      { schema: stream.schema, name: stream.writeTable },
      [...stream.columns, {
        sourceName: stream.sequenceColumn,
        name: stream.sequenceColumn,
        schema: { type: 'integer' },
        type: 'BIGINT',
        metadata: true,
      }, {
        sourceName: stream.runColumn,
        name: stream.runColumn,
        schema: { type: 'integer' },
        type: 'BIGINT',
        metadata: true,
      }, {
        sourceName: stream.signatureColumn,
        name: stream.signatureColumn,
        schema: { type: 'string' },
        type: 'VARCHAR(65535)',
        metadata: true,
      }],
    );
  } else if (stream.overwrite) {
    await createOrUpdateRedshiftTable(client, { schema: stream.schema, name: stream.writeTable }, stream.columns);
  }
}

async function createOrUpdateRedshiftTable(
  client: Client,
  target: { schema: string; name: string },
  columns: RedshiftColumn[],
): Promise<void> {
  await client.query(
    `CREATE TABLE IF NOT EXISTS ${qualifiedIdentifier(target)} (${columns
      .map((column) => `${quoteIdentifier(column.name)} ${column.type}`)
      .join(', ')})`,
  );
  const existing = await redshiftTableColumns(client, target.schema, target.name);
  for (const column of columns) {
    if (existing.has(column.name)) continue;
    await client.query(
      `ALTER TABLE ${qualifiedIdentifier(target)} ADD COLUMN ${quoteIdentifier(column.name)} ${column.type}`,
    );
  }
}

async function redshiftTableExists(client: Client, schema: string, name: string): Promise<boolean> {
  const result = await client.query(
    'SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2 LIMIT 1',
    [schema, name],
  );
  return result.rowCount !== 0;
}

async function redshiftTableColumns(client: Client, schema: string, name: string): Promise<Set<string>> {
  const result = await client.query<{ column_name: string }>(
    'SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2',
    [schema, name],
  );
  return new Set(result.rows.map((row) => row.column_name));
}

function redshiftTarget(
  settings: RedshiftSettings,
  configured: ConfiguredAirbyteStream,
): { schema: string; name: string } {
  const namespace = configured.stream.namespace?.trim() || settings.defaultSchema;
  const name = configured.destination_object_name ?? configured.stream.name;
  return { schema: redshiftIdentifier(namespace), name: redshiftIdentifier(name) };
}

async function uploadAndCopyCompletedSegments(
  client: Client,
  s3Client: S3Client,
  settings: RedshiftSettings,
  streams: RedshiftStream[],
  syncUuid: string,
  uploadedKeys: string[],
  signal?: AbortSignal,
): Promise<void> {
  const batches: { stream: RedshiftStream; prefix: string; keys: string[] }[] = [];
  for (const stream of streams) {
    throwIfAborted(signal);
    const segments = stream.writer.takeCompletedSegments();
    if (segments.length === 0) continue;
    const batchUuid = randomUUID();
    const prefix = [settings.s3BucketPath, syncUuid, stream.streamMarker, batchUuid]
      .filter((part) => part.length > 0)
      .join('/') + '/';
    const keys: string[] = [];
    for (const segment of segments) {
      throwIfAborted(signal);
      const key = prefix + segment.partNumber + '.json.gz';
      const upload = new Upload({
        client: s3Client,
        params: {
          Bucket: settings.s3.bucket,
          Key: key,
          Body: createReadStream(segment.path, signal === undefined ? undefined : { signal }),
          ContentType: 'application/x-ndjson',
          ContentEncoding: 'gzip',
        },
        leavePartsOnError: false,
      });
      await upload.done();
      uploadedKeys.push(key);
      keys.push(key);
      await rm(segment.path, { force: true });
    }
    if (keys.length > 0) batches.push({ stream, prefix, keys });
  }
  if (batches.length === 0) return;

  throwIfAborted(signal);
  await client.query('BEGIN');
  try {
    for (const batch of batches) {
      throwIfAborted(signal);
      await copyRedshiftBatch(client, settings, batch.stream, batch.prefix);
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }

  if (settings.purgeStagingFiles) {
    for (const batch of batches) {
      try {
        await deleteS3Objects(s3Client, settings.s3.bucket, batch.keys);
        for (const key of batch.keys) {
          const index = uploadedKeys.indexOf(key);
          if (index >= 0) uploadedKeys.splice(index, 1);
        }
      } catch {
        continue;
      }
    }
  }
}

async function copyRedshiftBatch(
  client: Client,
  settings: RedshiftSettings,
  stream: RedshiftStream,
  prefix: string,
): Promise<void> {
  const s3Uri = `s3://${settings.s3.bucket}/${prefix}`;
  const credentials = redshiftCopyCredentials(settings.s3);
  const query = `COPY ${qualifiedIdentifier({ schema: stream.schema, name: stream.writeTable })}
    FROM ${sqlLiteral(s3Uri)}
    CREDENTIALS ${sqlLiteral(credentials)}
    FORMAT AS JSON 'auto' GZIP REGION ${sqlLiteral(settings.s3.region)} TIMEFORMAT 'auto'`;
  await client.query(query);
}

function redshiftCopyCredentials(s3: S3FileConfiguration): string {
  if (s3.accessKeyId === undefined || s3.secretAccessKey === undefined) {
    throw new ConfigurationError('Redshift S3 staging requires access_key authentication');
  }
  return `aws_access_key_id=${s3.accessKeyId};aws_secret_access_key=${s3.secretAccessKey}`
    + (s3.sessionToken === undefined ? '' : `;token=${s3.sessionToken}`);
}

async function finalizeRedshiftStreams(
  client: Client,
  streams: RedshiftStream[],
  signal?: AbortSignal,
): Promise<void> {
  const staged = streams.filter((stream) => stream.overwrite || stream.deduplicate);
  if (staged.length === 0) return;
  await client.query('BEGIN');
  try {
    for (const stream of staged) {
      throwIfAborted(signal);
      if (stream.deduplicate) {
        const destination = stream.overwrite ? temporaryTableName() : stream.targetTable;
        if (stream.overwrite) {
          await createOrUpdateRedshiftTable(client, { schema: stream.schema, name: destination }, stream.columns);
        } else if (stream.truncateSequence !== undefined) {
          await client.query(`DELETE FROM ${qualifiedIdentifier({ schema: stream.schema, name: destination })}`);
        }
        await applyRedshiftRuns(client, stream, destination, signal);
        if (stream.overwrite) await swapRedshiftTables(client, stream, destination);
      } else if (stream.overwrite) {
        await swapRedshiftTables(client, stream);
      }
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

async function swapRedshiftTables(
  client: Client,
  stream: RedshiftStream,
  replacementTable = stream.writeTable,
): Promise<void> {
  const target = { schema: stream.schema, name: stream.targetTable };
  const replacement = { schema: stream.schema, name: replacementTable };
  if (await redshiftTableExists(client, target.schema, target.name)) {
    const backupName = temporaryTableName();
    await client.query(`ALTER TABLE ${qualifiedIdentifier(target)} RENAME TO ${quoteIdentifier(backupName)}`);
    await client.query(`ALTER TABLE ${qualifiedIdentifier(replacement)} RENAME TO ${quoteIdentifier(target.name)}`);
    await client.query(`DROP TABLE ${qualifiedIdentifier({ schema: stream.schema, name: backupName })}`);
  } else {
    await client.query(`ALTER TABLE ${qualifiedIdentifier(replacement)} RENAME TO ${quoteIdentifier(target.name)}`);
  }
}

async function applyRedshiftRuns(
  client: Client,
  stream: RedshiftStream,
  destination: string,
  signal?: AbortSignal,
): Promise<void> {
  const target = qualifiedIdentifier({ schema: stream.schema, name: destination });
  const staging = qualifiedIdentifier({ schema: stream.schema, name: stream.writeTable });
  const run = quoteIdentifier(stream.runColumn);
  const signature = quoteIdentifier(stream.signatureColumn);
  const sequence = quoteIdentifier(stream.sequenceColumn);
  const source = quoteIdentifier(unusedRedshiftColumn([destination], 'airbyte_internal_source'));
  const cutoff = stream.truncateSequence === undefined ? '' : ` AND ${sequence} > ${stream.truncateSequence}`;
  const rank = quoteIdentifier(unusedRedshiftColumn(
    [...stream.columns.map((column) => column.name), stream.sequenceColumn, stream.runColumn, stream.signatureColumn],
    'airbyte_internal_rank',
  ));
  let lastRun = 0;
  while (true) {
    throwIfAborted(signal);
    const result = await client.query<{ run_id: string | number; signature: string }>(
      `SELECT DISTINCT ${run} AS run_id, ${signature} AS signature FROM ${staging}
       WHERE ${run} > ${lastRun}${cutoff} ORDER BY ${run} LIMIT 1000`,
    );
    if (result.rows.length === 0) break;
    for (const entry of result.rows) {
      throwIfAborted(signal);
      const runId = Number(entry.run_id);
      if (!Number.isSafeInteger(runId) || runId <= lastRun || typeof entry.signature !== 'string') {
        throw new SyncError('Redshift staging contains an invalid record sequence');
      }
      lastRun = runId;
      const predicate = `${run} = ${runId}${cutoff}`;
      const keys = stream.primaryKey.map(quoteIdentifier).join(', ');
      const keyMatch = stream.primaryKey.map((key) => (
        `${quoteIdentifier(destination)}.${quoteIdentifier(key)} = ${source}.${quoteIdentifier(key)}`
      )).join(' AND ');
      if (entry.signature === 'D' && stream.cdc) {
        const stageName = quoteIdentifier(stream.writeTable);
        const match = stream.primaryKey.map((key) => (
          `${quoteIdentifier(destination)}.${quoteIdentifier(key)} = ${stageName}.${quoteIdentifier(key)}`
        )).join(' AND ');
        const afterTruncate = stream.truncateSequence === undefined ? ''
          : ` AND ${stageName}.${sequence} > ${stream.truncateSequence}`;
        await client.query(
          `DELETE FROM ${target} USING ${staging} WHERE ${match}
           AND ${stageName}.${run} = ${runId}${afterTruncate}`,
        );
        continue;
      }
      if (!/^U[01]+$/u.test(entry.signature) || entry.signature.length !== stream.columns.length + 1) {
        throw new SyncError('Redshift staging contains an invalid field signature');
      }
      const columns = stream.columns.filter((_, index) => entry.signature[index + 1] === '1').map((column) => column.name);
      if (stream.primaryKey.some((key) => !columns.includes(key))) {
        throw new SyncError('Redshift staging is missing a primary key');
      }
      const names = columns.map(quoteIdentifier).join(', ');
      const updates = columns.filter((column) => !stream.primaryKey.includes(column))
        .map((column) => `${quoteIdentifier(column)} = ${source}.${quoteIdentifier(column)}`).join(', ');
      const values = columns.map((column) => `${source}.${quoteIdentifier(column)}`).join(', ');
      await client.query(
        `MERGE INTO ${target} USING (
           SELECT ${names} FROM (
             SELECT ${names}, ROW_NUMBER() OVER (
               PARTITION BY ${keys} ORDER BY ${sequence} DESC
             ) AS ${rank} FROM ${staging} WHERE ${predicate}
           ) AS ranked WHERE ${rank} = 1
         ) AS ${source} ON ${keyMatch}
         WHEN MATCHED THEN UPDATE SET ${updates}
         WHEN NOT MATCHED THEN INSERT (${names}) VALUES (${values})`,
      );
    }
  }
  if (!stream.overwrite && stream.minimumGenerationId > 0) {
    await client.query(
      `DELETE FROM ${target} WHERE ${quoteIdentifier('_airbyte_generation_id')} < $1
       OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL`,
      [stream.minimumGenerationId],
    );
  }
}

async function deleteS3Objects(
  client: S3Client,
  bucket: string,
  keys: string[],
  signal?: AbortSignal,
): Promise<void> {
  for (let offset = 0; offset < keys.length; offset += 1000) {
    throwIfAborted(signal);
    const batch = keys.slice(offset, offset + 1000);
    if (batch.length === 0) continue;
    const response = await client.send(new DeleteObjectsCommand({
      Bucket: bucket,
      Delete: { Objects: batch.map((Key) => ({ Key })), Quiet: true },
    }), signal === undefined ? {} : { abortSignal: signal });
    if (response.Errors !== undefined && response.Errors.length > 0) {
      throw new SyncError('Redshift destination could not remove S3 staging files');
    }
  }
}

function redshiftSqlType(schema: JsonObject): string {
  if (schema.contentEncoding === 'base64') return 'VARCHAR(65535)';
  const rawType = schema.type;
  const types = Array.isArray(rawType) ? rawType.filter((type) => type !== 'null') : [rawType];
  const type = types[0];
  const format = typeof schema.format === 'string' ? schema.format : '';
  const airbyteType = typeof schema.airbyte_type === 'string' ? schema.airbyte_type : '';
  if (type === 'object' || type === 'array') return 'SUPER';
  if (type === 'boolean') return 'BOOLEAN';
  if (type === 'integer') return 'BIGINT';
  if (type === 'number') return 'DECIMAL(38,9)';
  if (type === 'string') {
    if (format === 'date') return 'DATE';
    if (format === 'time' || airbyteType === 'time_without_timezone') return 'TIME';
    if (format === 'time-with-timezone' || airbyteType === 'time_with_timezone') return 'TIMETZ';
    if (format === 'date-time' || airbyteType === 'timestamp_with_timezone') return 'TIMESTAMPTZ';
    if (airbyteType === 'timestamp_without_timezone') return 'TIMESTAMP';
  }
  return 'VARCHAR(65535)';
}


function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (paths === undefined || paths.length === 0) {
    throw new ConfigurationError(`Redshift append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`Redshift primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const sourceName = path[0];
    const schema = properties[sourceName];
    if (schema === undefined) {
      throw new ConfigurationError(`Redshift primary key ${sourceName} is not present in ${configured.stream.name}`);
    }
    if (Array.isArray(schema.type) && schema.type.includes('null')) {
      throw new ConfigurationError(`Redshift primary key ${sourceName} must not be nullable`);
    }
    const key = redshiftIdentifier(sourceName);
    if (keys.includes(key)) throw new ConfigurationError(`Redshift primary key ${sourceName} is listed more than once`);
    keys.push(key);
  }
  return keys;
}

function redshiftIdentifier(value: string): string {
  const trimmed = value.trim();
  if (trimmed.length === 0 || trimmed.includes('\0')) {
    throw new ConfigurationError('Redshift table, schema, and column names must be non-empty');
  }
  let normalized = trimmed.toLowerCase().replace(/[^a-z0-9_]/gu, '_');
  if (!/^[a-z_]/u.test(normalized)) normalized = '_' + normalized;
  if (normalized.length > 127) {
    normalized = normalized.slice(0, 118) + '_' + createHash('sha256').update(trimmed).digest('hex').slice(0, 8);
  }
  return normalized;
}

function unusedRedshiftColumn(columns: string[], base: string): string {
  const used = new Set(columns);
  let name = base;
  for (let suffix = 1; used.has(name); suffix++) name = `${base}_${suffix}`;
  return name;
}

function quoteIdentifier(value: string): string {
  return '"' + value.replaceAll('"', '""') + '"';
}

function qualifiedIdentifier(value: { schema: string; name: string }): string {
  return quoteIdentifier(value.schema) + '.' + quoteIdentifier(value.name);
}

function sqlLiteral(value: string): string {
  return "'" + value.replaceAll("'", "''") + "'";
}

function qualifiedName(schema: string, name: string): string {
  return schema + '.' + name;
}

function temporaryTableName(): string {
  return 'airbyte_tmp_' + randomUUID().replaceAll('-', '');
}

function nonNegativeInteger(value: number | null | undefined, name: string): number {
  if (value === undefined || value === null) return 0;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(name + ' must be a non-negative safe integer');
  }
  return value;
}

function positiveInteger(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(name + ' must be a positive safe integer');
  }
  return value;
}

function requiredString(config: JsonObject, name: string): string {
  const value = config[name];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(name + ' must be a non-empty string');
  }
  return value;
}

function optionalString(config: JsonObject, name: string): string | undefined {
  const value = config[name];
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(name + ' must be a string');
  return value;
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Redshift destination operation aborted');
}
