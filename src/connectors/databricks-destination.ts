import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import type { DBSQLClient } from '@databricks/sql';
import type { JsonObject, JsonValue } from '../protocol/types.js';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { connectorDriverError } from '../runtime/drivers.js';
import { getJsonProperty } from '../core/json-value.js';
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
} from '../protocol/types.js';

type DatabricksSession = Awaited<ReturnType<DBSQLClient['openSession']>>;
type DatabricksStatementOptions = NonNullable<Parameters<DatabricksSession['executeStatement']>[1]>;

type DatabricksCredentials =
  | { authType: 'Personal Access Token'; token: string }
  | { authType: 'OAuth2.0'; clientId: string; clientSecret: string };

interface DatabricksSettings {
  hostname: string;
  port: number;
  httpPath: string;
  catalog: string;
  defaultSchema: string;
  credentials: DatabricksCredentials;
  requestTimeoutMs: number;
  writeBatchSize: number;
  purgeStagingData: boolean;
}

interface DatabricksConnection {
  session: DatabricksSession;
  close(): Promise<void>;
}

interface DatabricksField {
  name: string;
  sourceName?: string;
  type: string;
  valueKind: 'scalar' | 'json' | 'raw_id' | 'extracted_at' | 'meta' | 'generation' | 'sequence' | 'deleted' | 'truncate' | 'present';
}

interface DatabricksStream {
  configured: ConfiguredAirbyteStream;
  catalog: string;
  schema: string;
  table: string;
  targetTable: string;
  stageTable: string | undefined;
  mode: 'append' | 'overwrite' | 'append_dedup';
  fields: DatabricksField[];
  stageFields: DatabricksField[];
  primaryKey: string[];
  buffer: JsonObject[];
  sequence: number;
  generationId: number;
  minimumGenerationId: number;
  replaceDeduplicated: boolean;
  stagedFiles: Set<string>;
}

export interface DatabricksDestinationOptions {
  clientFactory?: () => DBSQLClient;
}

const databricksAuthenticationSpecification: JsonObject = {
  type: 'object',
  title: 'Authentication',
  oneOf: [
    {
      type: 'object',
      title: 'Personal Access Token',
      required: ['auth_type', 'personal_access_token'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['Personal Access Token'] },
        personal_access_token: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Databricks personal access token.',
        },
      },
    },
    {
      type: 'object',
      title: 'OAuth 2.0',
      required: ['auth_type', 'client_id', 'client_secret'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['OAuth2.0'] },
        client_id: { type: 'string', minLength: 1 },
        client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
      },
    },
  ],
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/databricks',
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['hostname', 'http_path', 'database', 'authentication'],
    additionalProperties: false,
    properties: {
      hostname: { type: 'string', minLength: 1, description: 'Databricks workspace hostname without a protocol prefix.' },
      port: { type: 'string', pattern: '^[0-9]+$', default: '443', description: 'SQL warehouse port, commonly 443.' },
      http_path: { type: 'string', minLength: 1, description: 'HTTP path for a SQL warehouse or all-purpose compute cluster.' },
      database: { type: 'string', minLength: 1, description: 'Unity Catalog name that receives synchronized schemas and tables.' },
      schema: { type: 'string', minLength: 1, default: 'default', description: 'Default schema for destination tables.' },
      authentication: databricksAuthenticationSpecification,
      request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      write_batch_size: { type: 'integer', minimum: 1, default: 1000 },
      purge_staging_data: {
        type: 'boolean',
        default: true,
        description: 'Remove staged data files from the Unity Catalog volume after loading.',
      },
    },
  },
};

export class DatabricksDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = databricksTarget(parseDatabricksConfiguration(config), stream);
    return JSON.stringify([target.catalog, target.schema, target.table]);
  }

  private readonly clientFactory: (() => DBSQLClient) | undefined;

  constructor(options: DatabricksDestinationOptions = {}) {
    this.clientFactory = options.clientFactory;
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: DatabricksConnection | undefined;
    try {
      const settings = parseDatabricksConfiguration(config);
      connection = await openDatabricksConnection(settings, this.clientFactory, signal);
      await executeDatabricksStatement(connection.session, 'SELECT 1 AS connected');
      const schema = normalizeIdentifier(settings.defaultSchema);
      await ensureDatabricksSchema(connection.session, settings.catalog, schema);
      await ensureDatabricksVolume(connection.session, settings.catalog, schema);
      await probeDatabricksVolumeAccess(connection.session, settings, schema);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Databricks destination could not connect to the workspace and prepare its target schema',
      };
    } finally {
      await connection?.close().catch(() => undefined);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseDatabricksConfiguration(config);
    const connection = await openDatabricksConnection(settings, this.clientFactory, signal);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const target = databricksTarget(settings, configured);
        if (await databricksTableExists(connection.session, target.catalog, target.schema, target.table)) {
          await executeDatabricksStatement(
            connection.session,
            `TRUNCATE TABLE ${qualifiedTable(target.catalog, target.schema, target.table)}`,
          );
        }
      }
    } finally {
      await connection.close();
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
    const settings = parseDatabricksConfiguration(config);
    const batchSize = settings.writeBatchSize;
    const syncId = randomUUID().replaceAll('-', '');
    const streams = catalog.streams.map((configured) => createDatabricksStream(settings, configured, syncId));
    const targetNames = new Set<string>();
    for (const stream of streams) {
      const targetName = `${stream.catalog}.${stream.schema}.${stream.table}`;
      if (targetNames.has(targetName)) {
        throw new ConfigurationError(`Databricks destination streams resolve to the same table: ${targetName}`);
      }
      targetNames.add(targetName);
    }
    const byStream = new Map(streams.map((stream) => [configuredStreamKey(stream.configured), stream]));
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const deferStateAcknowledgements = streams.some((stream) => stream.mode !== 'append');
    const tempDirectory = await mkdtemp(join(tmpdir(), 'airbyte-databricks-'));
    let connection: DatabricksConnection | undefined;

    try {
      connection = await openDatabricksConnection(settings, this.clientFactory, signal);
      const preparedSchemas = new Set<string>();
      for (const stream of streams) {
        throwIfAborted(signal);
        const schemaKey = `${stream.catalog}.${stream.schema}`;
        if (!preparedSchemas.has(schemaKey)) {
          await ensureDatabricksSchema(connection.session, stream.catalog, stream.schema);
          await ensureDatabricksVolume(connection.session, stream.catalog, stream.schema);
          preparedSchemas.add(schemaKey);
        }
        await prepareDatabricksStream(connection.session, stream, signal);
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const stream = byStream.get(streamDescriptorKey(message.record.stream, message.record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(`Databricks destination received an unconfigured stream: ${message.record.stream}`);
          }
          stream.buffer.push(databricksRecord(stream, message.record));
          if (stream.buffer.length >= batchSize) {
            await flushDatabricksStream(connection.session, stream, tempDirectory, settings, syncId, signal);
          }
          continue;
        }
        if (message.type !== 'STATE') {
          await onMessage?.(message);
          continue;
        }
        if (message.state.type === 'STREAM' && message.state.stream?.stream_descriptor) {
          const descriptor = message.state.stream.stream_descriptor;
          const stream = byStream.get(streamDescriptorKey(descriptor.name, descriptor.namespace));
          if (stream !== undefined) {
            await flushDatabricksStream(connection.session, stream, tempDirectory, settings, syncId, signal);
          } else {
            await flushDatabricksStreams(connection.session, streams, tempDirectory, settings, syncId, signal);
          }
        } else {
          await flushDatabricksStreams(connection.session, streams, tempDirectory, settings, syncId, signal);
        }
        if (deferStateAcknowledgements) deferredStates.push(message.state);
        else {
          await acknowledgeDatabricksState(message.state, onMessage);
          yield message.state;
        }
      }

      await flushDatabricksStreams(connection.session, streams, tempDirectory, settings, syncId, signal);
      for (const stream of streams) {
        throwIfAborted(signal);
        if (stream.mode === 'overwrite') {
          await finalizeDatabricksOverwrite(connection.session, stream, signal);
        } else if (stream.mode === 'append_dedup') {
          await finalizeDatabricksDeduplication(connection.session, stream, signal);
        }
      }
      for (const state of deferredStates) {
        throwIfAborted(signal);
        await acknowledgeDatabricksState(state, onMessage);
        yield state;
      }
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Databricks destination write could not complete', { cause: error });
    } finally {
      if (connection !== undefined) {
        for (const stream of streams) {
          if (stream.stageTable !== undefined) {
            await executeDatabricksStatement(
              connection.session,
              `DROP TABLE IF EXISTS ${qualifiedTable(stream.catalog, stream.schema, stream.stageTable)}`,
            ).catch(() => undefined);
          }
          if (settings.purgeStagingData) {
            for (const path of stream.stagedFiles) {
              await removeDatabricksVolumeFile(connection.session, path).catch(() => undefined);
            }
          }
        }
        await connection.close().catch(() => undefined);
      }
      await rm(tempDirectory, { recursive: true, force: true });
    }
  }
}

function parseDatabricksConfiguration(config: JsonObject): DatabricksSettings {
  const hostname = requiredString(config, 'hostname').trim();
  if (/[/\\?#@\s]/u.test(hostname)) {
    throw new ConfigurationError('hostname must be a workspace hostname without a protocol prefix');
  }
  const rawPort = config.port;
  const port = rawPort === undefined
    ? 443
    : typeof rawPort === 'string' && /^[0-9]+$/u.test(rawPort)
      ? Number(rawPort)
      : typeof rawPort === 'number'
        ? rawPort
        : Number.NaN;
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new ConfigurationError('port must be an integer from 1 to 65535');
  }
  const httpPath = requiredString(config, 'http_path').trim();
  if (!httpPath.startsWith('/')) throw new ConfigurationError('http_path must begin with /');
  const catalog = requiredString(config, 'database').trim();
  const defaultSchema = (optionalString(config, 'schema') ?? 'default').trim();
  if (catalog.length === 0 || defaultSchema.trim().length === 0) {
    throw new ConfigurationError('database and schema must be non-empty');
  }
  const authValue = config.authentication;
  if (!isObject(authValue)) throw new ConfigurationError('authentication must be an object');
  const authType = authValue.auth_type;
  let credentials: DatabricksCredentials;
  if (authType === 'Personal Access Token') {
    credentials = {
      authType,
      token: requiredString(authValue, 'personal_access_token'),
    };
  } else if (authType === 'OAuth2.0') {
    credentials = {
      authType,
      clientId: requiredString(authValue, 'client_id'),
      clientSecret: requiredString(authValue, 'client_secret'),
    };
  } else {
    throw new ConfigurationError('authentication.auth_type must be Personal Access Token or OAuth2.0');
  }
  const purgeStagingData = config.purge_staging_data ?? true;
  if (typeof purgeStagingData !== 'boolean') {
    throw new ConfigurationError('purge_staging_data must be a boolean');
  }
  return {
    hostname,
    port,
    httpPath,
    catalog,
    defaultSchema,
    credentials,
    requestTimeoutMs: positiveInteger(config.request_timeout_ms, 30000, 'request_timeout_ms'),
    writeBatchSize: positiveInteger(config.write_batch_size, 1000, 'write_batch_size'),
    purgeStagingData,
  };
}

async function openDatabricksConnection(
  settings: DatabricksSettings,
  clientFactory: (() => DBSQLClient) | undefined,
  signal?: AbortSignal,
): Promise<DatabricksConnection> {
  const client = clientFactory
    ? clientFactory()
    : new (await import('@databricks/sql').catch(connectorDriverError('databricks', 'destination'))).DBSQLClient();
  let session: DatabricksSession | undefined;
  let closePromise: Promise<void> | undefined;
  const close = (): Promise<void> => {
    if (closePromise !== undefined) return closePromise;
    signal?.removeEventListener('abort', abortConnection);
    closePromise = (async () => {
      try {
        await session?.close();
      } finally {
        await client.close();
      }
    })();
    return closePromise;
  };
  const abortConnection = (): void => {
    void close().catch(() => undefined);
  };
  signal?.addEventListener('abort', abortConnection, { once: true });
  try {
    throwIfAborted(signal);
    const connectionOptions = {
      host: settings.hostname,
      port: settings.port,
      path: settings.httpPath,
      userAgentEntry: 'airbyte-typescript',
      socketTimeout: settings.requestTimeoutMs,
      ...(settings.credentials.authType === 'Personal Access Token'
        ? { authType: 'access-token' as const, token: settings.credentials.token }
        : {
          authType: 'databricks-oauth' as const,
          oauthClientId: settings.credentials.clientId,
          oauthClientSecret: settings.credentials.clientSecret,
        }),
    };
    await client.connect(connectionOptions);
    throwIfAborted(signal);
    session = await client.openSession({
      initialCatalog: settings.catalog,
      configuration: { timezone: 'UTC' },
    });
    throwIfAborted(signal);
    return {
      session,
      close,
    };
  } catch (error) {
    if (session !== undefined && closePromise !== undefined) {
      await session.close().catch(() => undefined);
    }
    await close().catch(() => undefined);
    throw error;
  }
}

async function executeDatabricksStatement(
  session: DatabricksSession,
  statement: string,
  options: DatabricksStatementOptions = {},
): Promise<Array<Record<string, unknown>>> {
  const operation = await session.executeStatement(statement, {
    runAsync: true,
    maxRows: 10000,
    ...options,
  });
  try {
    await operation.finished();
    return await operation.fetchAll() as Array<Record<string, unknown>>;
  } finally {
    await operation.close().catch(() => undefined);
  }
}

async function ensureDatabricksSchema(session: DatabricksSession, catalog: string, schema: string): Promise<void> {
  await executeDatabricksStatement(
    session,
    `CREATE SCHEMA IF NOT EXISTS ${qualifiedSchema(catalog, schema)}`,
  );
}

async function ensureDatabricksVolume(session: DatabricksSession, catalog: string, schema: string): Promise<void> {
  await executeDatabricksStatement(
    session,
    `CREATE VOLUME IF NOT EXISTS ${qualifiedTable(catalog, schema, 'airbyte_staging')}`,
  );
}

async function probeDatabricksVolumeAccess(
  session: DatabricksSession,
  settings: DatabricksSettings,
  schema: string,
): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-databricks-check-'));
  const localFile = join(directory, `${randomUUID()}.jsonl`);
  const volumePath = databricksVolumePath(
    settings.catalog,
    schema,
    `_airbyte_check_${randomUUID().replaceAll('-', '')}.jsonl`,
  );
  let uploadAttempted = false;
  try {
    await writeFile(localFile, '{"connected":true}\n', { flag: 'wx' });
    uploadAttempted = true;
    await executeDatabricksStatement(
      session,
      `PUT '${escapeSqlString(localFile)}' INTO '${escapeSqlString(volumePath)}' OVERWRITE`,
      { stagingAllowedLocalPath: [directory] },
    );
    await removeDatabricksVolumeFile(session, volumePath);
    uploadAttempted = false;
  } finally {
    if (uploadAttempted) await removeDatabricksVolumeFile(session, volumePath).catch(() => undefined);
    await unlink(localFile).catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
}

function createDatabricksStream(
  settings: DatabricksSettings,
  configured: ConfiguredAirbyteStream,
  syncId: string,
): DatabricksStream {
  const mode = configured.destination_sync_mode;
  if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
    throw new ConfigurationError(`Databricks does not support destination sync mode ${mode}`);
  }
  const catalog = normalizeIdentifier(settings.catalog);
  const schema = normalizeIdentifier(configured.stream.namespace || settings.defaultSchema);
  const table = normalizeIdentifier(configured.destination_object_name ?? configured.stream.name);
  if (table.length === 0) throw new ConfigurationError('Databricks destination table names must be non-empty');
  const properties = schemaProperties(configured.stream.json_schema);
  const reservedNames = new Set([
    '_airbyte_raw_id',
    '_airbyte_extracted_at',
    '_airbyte_meta',
    '_airbyte_generation_id',
    '_airbyte_destination_sequence',
    '_airbyte_is_deleted',
    '_airbyte_is_truncate',
    '_airbyte_present_fields',
  ]);
  for (const name of Object.keys(properties)) {
    if (reservedNames.has(name.toLowerCase())) {
      throw new ConfigurationError(`Databricks stream ${configured.stream.name} uses reserved destination field ${name}`);
    }
  }
  const fields: DatabricksField[] = Object.entries(properties).map(([name, schemaValue]) => ({
    name,
    sourceName: name,
    ...databricksFieldType(schemaValue),
  }));
  fields.push(
    { name: '_airbyte_raw_id', type: 'STRING', valueKind: 'raw_id' },
    { name: '_airbyte_extracted_at', type: 'TIMESTAMP', valueKind: 'extracted_at' },
    { name: '_airbyte_meta', type: 'STRING', valueKind: 'meta' },
    { name: '_airbyte_generation_id', type: 'BIGINT', valueKind: 'generation' },
  );
  const primaryKey = mode === 'append_dedup' ? databricksPrimaryKey(configured, properties) : [];
  const stageFields = mode === 'append_dedup'
    ? [...fields,
      { name: '_airbyte_destination_sequence', type: 'BIGINT', valueKind: 'sequence' as const },
      { name: '_airbyte_is_deleted', type: 'BOOLEAN', valueKind: 'deleted' as const },
      { name: '_airbyte_is_truncate', type: 'BOOLEAN', valueKind: 'truncate' as const },
      { name: '_airbyte_present_fields', type: 'ARRAY<INT>', valueKind: 'present' as const }]
    : fields;
  const generationId = nonNegativeInteger(configured.generation_id, 'generation_id');
  const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 'minimum_generation_id');
  if (minimumGenerationId > generationId) {
    throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
  }
  const stageTable = mode === 'append' ? undefined : `_airbyte_stage_${syncId}_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  return {
    configured,
    catalog,
    schema,
    table,
    targetTable: table,
    stageTable,
    mode,
    fields,
    stageFields,
    primaryKey,
    buffer: [],
    sequence: 0,
    generationId,
    minimumGenerationId,
    replaceDeduplicated: mode === 'append_dedup' && configured.sync_mode === 'full_refresh',
    stagedFiles: new Set<string>(),
  };
}

function databricksFieldType(schema: JsonObject): Pick<DatabricksField, 'type' | 'valueKind'> {
  const rawType = schema.type;
  const types = Array.isArray(rawType)
    ? rawType.filter((type): type is string => typeof type === 'string' && type !== 'null')
    : [typeof rawType === 'string' ? rawType : ''];
  const type = types.length === 1 ? types[0] : '';
  if (type === 'string' && schema.format === 'date') return { type: 'DATE', valueKind: 'scalar' };
  if (type === 'string' && (schema.format === 'date-time' || schema.format === 'timestamp_with_timezone')) {
    return { type: 'TIMESTAMP', valueKind: 'scalar' };
  }
  if (type === 'string' && schema.format === 'timestamp_without_timezone') {
    return { type: 'TIMESTAMP_NTZ', valueKind: 'scalar' };
  }
  if (type === 'integer') return { type: 'BIGINT', valueKind: 'scalar' };
  if (type === 'number') return { type: 'DECIMAL(38, 10)', valueKind: 'scalar' };
  if (type === 'boolean') return { type: 'BOOLEAN', valueKind: 'scalar' };
  if (type === 'object' || type === 'array' || type === '') return { type: 'STRING', valueKind: 'json' };
  return { type: 'STRING', valueKind: 'scalar' };
}

function databricksPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`Databricks append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`Databricks primary keys for ${configured.stream.name} must be top-level fields`);
    }
    const field = path[0];
    const property = properties[field];
    if (property === undefined) {
      throw new ConfigurationError(`Databricks primary key ${field} is not present in ${configured.stream.name}`);
    }
    const rawType = property.type;
    const types = Array.isArray(rawType) ? rawType : [rawType];
    if (types.includes('null') || types.some((candidate) => typeof candidate !== 'string'
      || !['string', 'integer', 'number', 'boolean'].includes(candidate))) {
      throw new ConfigurationError(`Databricks primary key ${field} must be a non-null scalar field`);
    }
    if (keys.includes(field)) throw new ConfigurationError(`Databricks primary key ${field} is listed more than once`);
    keys.push(field);
  }
  return keys;
}

function databricksRecord(stream: DatabricksStream, record: AirbyteRecordMessage): JsonObject {
  const data = projectAirbyteRecordData(record.data, stream.configured.stream.json_schema);
  const cdcValue = (name: string): JsonValue | undefined => {
    const key = Object.keys(record.data).find((field) => field.toLowerCase() === name);
    return key === undefined ? undefined : record.data[key];
  };
  const deleted = cdcValue('_ab_cdc_deleted_at') != null;
  const truncate = cdcValue('_ab_cdc_truncate') === true;
  if (stream.mode === 'append_dedup' && !truncate) {
    for (const key of stream.primaryKey) {
      if (getJsonProperty(data, key) == null) throw new ConfigurationError(`Databricks append_dedup record is missing primary key ${key}`);
    }
  }
  const row = Object.create(null) as JsonObject;
  for (const field of stream.stageFields) {
    if (field.valueKind === 'raw_id') row[field.name] = randomUUID();
    else if (field.valueKind === 'extracted_at') row[field.name] = databricksTimestamp(record.emitted_at);
    else if (field.valueKind === 'meta') row[field.name] = JSON.stringify({ changes: record.meta?.changes ?? [] });
    else if (field.valueKind === 'generation') row[field.name] = stream.generationId;
    else if (field.valueKind === 'deleted') row[field.name] = deleted;
    else if (field.valueKind === 'truncate') row[field.name] = truncate;
    else if (field.valueKind === 'present') {
      row[field.name] = stream.fields.flatMap((entry, index) =>
        entry.sourceName === undefined || Object.hasOwn(data, entry.sourceName) ? [index] : []);
    }
    else if (field.valueKind === 'sequence') {
      stream.sequence += 1;
      row[field.name] = stream.sequence;
    } else {
      const value = getJsonProperty(data, field.sourceName ?? field.name);
      row[field.name] = value === undefined || value === null
        ? null
        : field.valueKind === 'json' || isObject(value) || Array.isArray(value)
          ? JSON.stringify(value)
          : value as JsonValue;
    }
  }
  return row;
}

async function prepareDatabricksStream(
  session: DatabricksSession,
  stream: DatabricksStream,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  if (stream.mode !== 'overwrite' && !stream.replaceDeduplicated) {
    await createDatabricksTable(session, stream.catalog, stream.schema, stream.targetTable, stream.fields);
    await evolveDatabricksTable(session, stream, stream.targetTable, stream.fields, signal);
  }
  if (stream.stageTable !== undefined) {
    await createDatabricksTable(session, stream.catalog, stream.schema, stream.stageTable, stream.stageFields);
  }
}

async function createDatabricksTable(
  session: DatabricksSession,
  catalog: string,
  schema: string,
  table: string,
  fields: DatabricksField[],
): Promise<void> {
  await executeDatabricksStatement(
    session,
    `CREATE TABLE IF NOT EXISTS ${qualifiedTable(catalog, schema, table)} (
      ${fields.map((field) => `${quoteIdentifier(field.name)} ${field.type}`).join(',\n      ')}
    ) USING DELTA`,
  );
}

async function evolveDatabricksTable(
  session: DatabricksSession,
  stream: DatabricksStream,
  table: string,
  fields: DatabricksField[],
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const rows = await executeDatabricksStatement(
    session,
    `SELECT column_name, full_data_type FROM ${quoteIdentifier(stream.catalog)}.information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position`,
    { ordinalParameters: [stream.schema, table] },
  );
  const columns = new Map<string, string>();
  for (const row of rows) {
    const name = row.column_name;
    const type = row.full_data_type ?? row.data_type;
    if (typeof name === 'string' && typeof type === 'string') columns.set(name.toLowerCase(), type);
  }
  for (const field of fields) {
    throwIfAborted(signal);
    const previousType = columns.get(field.name.toLowerCase());
    if (previousType === undefined) {
      await executeDatabricksStatement(
        session,
        `ALTER TABLE ${qualifiedTable(stream.catalog, stream.schema, table)} ADD COLUMNS (${quoteIdentifier(field.name)} ${field.type})`,
      );
    } else if (normalizeDatabricksType(previousType) !== normalizeDatabricksType(field.type)) {
      await executeDatabricksStatement(
        session,
        `ALTER TABLE ${qualifiedTable(stream.catalog, stream.schema, table)} ALTER COLUMN ${quoteIdentifier(field.name)} TYPE ${field.type}`,
      );
    }
  }
}

async function flushDatabricksStreams(
  session: DatabricksSession,
  streams: DatabricksStream[],
  tempDirectory: string,
  settings: DatabricksSettings,
  syncId: string,
  signal?: AbortSignal,
): Promise<void> {
  for (const stream of streams) {
    await flushDatabricksStream(session, stream, tempDirectory, settings, syncId, signal);
  }
}

async function flushDatabricksStream(
  session: DatabricksSession,
  stream: DatabricksStream,
  tempDirectory: string,
  settings: DatabricksSettings,
  syncId: string,
  signal?: AbortSignal,
): Promise<void> {
  if (stream.buffer.length === 0) return;
  throwIfAborted(signal);
  const batch = stream.buffer;
  const localFile = join(tempDirectory, `${randomUUID()}.jsonl`);
  const volumePath = databricksVolumePath(
    stream.catalog,
    stream.schema,
    `${syncId}_${randomUUID().replaceAll('-', '')}.jsonl`,
  );
  stream.stagedFiles.add(volumePath);
  try {
    await writeFile(localFile, `${batch.map((row) => JSON.stringify(row)).join('\n')}\n`, { flag: 'wx' });
    await executeDatabricksStatement(
      session,
      `PUT '${escapeSqlString(localFile)}' INTO '${escapeSqlString(volumePath)}' OVERWRITE`,
      { stagingAllowedLocalPath: [tempDirectory] },
    );
    throwIfAborted(signal);
    await executeDatabricksStatement(
      session,
      `COPY INTO ${qualifiedTable(stream.catalog, stream.schema, stream.stageTable ?? stream.targetTable)} FROM '${escapeSqlString(volumePath)}' FILEFORMAT = JSON FORMAT_OPTIONS ('multiLine' = 'false')`,
    );
    stream.buffer = [];
  } finally {
    await unlink(localFile).catch(() => undefined);
    if (settings.purgeStagingData) {
      await removeDatabricksVolumeFile(session, volumePath).then(() => {
        stream.stagedFiles.delete(volumePath);
      }).catch(() => undefined);
    }
  }
}

async function removeDatabricksVolumeFile(session: DatabricksSession, path: string): Promise<void> {
  await executeDatabricksStatement(
    session,
    `REMOVE '${escapeSqlString(path)}'`,
    { stagingAllowedLocalPath: [''] },
  );
}

async function finalizeDatabricksOverwrite(
  session: DatabricksSession,
  stream: DatabricksStream,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  if (stream.stageTable === undefined) throw new SyncError('Databricks overwrite stage table is unavailable');
  await executeDatabricksStatement(
    session,
    `CREATE OR REPLACE TABLE ${qualifiedTable(stream.catalog, stream.schema, stream.targetTable)} USING DELTA AS SELECT * FROM ${qualifiedTable(stream.catalog, stream.schema, stream.stageTable)}`,
  );
  await executeDatabricksStatement(
    session,
    `DROP TABLE IF EXISTS ${qualifiedTable(stream.catalog, stream.schema, stream.stageTable)}`,
  );
  stream.stageTable = undefined;
}

async function finalizeDatabricksDeduplication(
  session: DatabricksSession,
  stream: DatabricksStream,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  if (stream.stageTable === undefined) throw new SyncError('Databricks deduplication stage table is unavailable');
  const target = qualifiedTable(stream.catalog, stream.schema, stream.targetTable);
  const stage = qualifiedTable(stream.catalog, stream.schema, stream.stageTable);
  const prefix = `_airbyte_fold_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const lastDelete = quoteIdentifier(prefix + '_last_delete');
  const latestDeleted = quoteIdentifier(prefix + '_deleted');
  const reset = quoteIdentifier(prefix + '_reset');
  const folded = stream.fields.map((_, index) => quoteIdentifier(prefix + '_value_' + index));
  const present = stream.fields.map((_, index) => quoteIdentifier(prefix + '_present_' + index));
  const columns = stream.fields.map((field) => quoteIdentifier(field.name));
  const keys = new Set(stream.primaryKey);
  const assignments = columns.map((column, index) => keys.has(stream.fields[index]!.name)
    ? `target.${column} = source.${column}`
    : `target.${column} = CASE WHEN source.${reset} OR source.${present[index]} THEN source.${column} ELSE target.${column} END`,
  ).join(', ');
  const insertColumns = columns.join(', ');
  const insertValues = columns.map((column) => `source.${column}`).join(', ');
  const partitionBy = stream.primaryKey.map(quoteIdentifier).join(', ');
  const sequence = quoteIdentifier('_airbyte_destination_sequence');
  const deleted = quoteIdentifier('_airbyte_is_deleted');
  const truncate = quoteIdentifier('_airbyte_is_truncate');
  const presentFields = quoteIdentifier('_airbyte_present_fields');
  const hasTruncate = (await executeDatabricksStatement(
    session, `SELECT 1 AS found FROM ${stage} WHERE ${truncate} = TRUE LIMIT 1`,
  )).length > 0;
  const stageColumns = columns.map((column) => `stage.${column}`).join(', ');
  const targetColumns = columns.map((column) => `target.${column}`).join(', ');
  const candidates = hasTruncate
    ? `WITH boundary AS (SELECT MAX(${sequence}) AS cutoff FROM ${stage} WHERE ${truncate} = TRUE),
       candidates AS (
         SELECT ${stageColumns}, stage.${deleted}, stage.${sequence}, stage.${presentFields}
         FROM ${stage} AS stage CROSS JOIN boundary
         WHERE stage.${truncate} = FALSE AND stage.${sequence} > boundary.cutoff
         ${stream.replaceDeduplicated ? '' : `UNION ALL
         SELECT ${targetColumns}, TRUE AS ${deleted}, CAST(0 AS BIGINT) AS ${sequence},
           CAST(NULL AS ARRAY<INT>) AS ${presentFields} FROM ${target} AS target`}
       )`
    : `WITH candidates AS (
         SELECT ${stageColumns}, stage.${deleted}, stage.${sequence}, stage.${presentFields} FROM ${stage} AS stage
       )`;
  const included = (index: number): string =>
    `array_contains(marked.${presentFields}, ${index}) AND marked.${sequence} > marked.${lastDelete}`;
  // A struct preserves explicit nulls while selecting the latest supplied value.
  const values = stream.fields.flatMap((field, index) => {
    if (keys.has(field.name)) return [];
    const column = columns[index]!;
    return [
      `max_by(named_struct('value', marked.${column}), CASE WHEN ${included(index)} THEN marked.${sequence} END) AS ${folded[index]}`,
      `MAX(CASE WHEN ${included(index)} THEN 1 ELSE 0 END) = 1 AS ${present[index]}`,
    ];
  });
  const projected = stream.fields.flatMap((field, index) => keys.has(field.name)
    ? [`folded.${columns[index]}`]
    : [`folded.${folded[index]}.${quoteIdentifier('value')} AS ${columns[index]}`, `folded.${present[index]}`]);
  // A delete resets the baseline for later partial updates to the same key.
  const source = `${candidates}
    , marked AS (
      SELECT *, MAX(CASE WHEN ${deleted} THEN ${sequence} ELSE -1 END)
        OVER (PARTITION BY ${partitionBy}) AS ${lastDelete} FROM candidates
    ), folded AS (
      SELECT ${partitionBy}, max_by(${deleted}, ${sequence}) AS ${latestDeleted},
        MAX(${lastDelete}) AS ${lastDelete}${values.length ? ', ' + values.join(', ') : ''}
      FROM marked GROUP BY ${partitionBy}
    )
    SELECT ${projected.join(', ')}, folded.${latestDeleted} AS ${deleted},
      folded.${lastDelete} >= 0 AS ${reset} FROM folded`;
  if (stream.replaceDeduplicated) {
    await executeDatabricksStatement(
      session,
      `CREATE OR REPLACE TABLE ${target} USING DELTA AS
       SELECT ${columns.join(', ')} FROM (${source}) AS source WHERE source.${deleted} = FALSE`,
    );
  } else {
    await executeDatabricksStatement(
      session,
      `MERGE INTO ${target} AS target USING (${source}) AS source
       ON ${stream.primaryKey.map((key) => `target.${quoteIdentifier(key)} = source.${quoteIdentifier(key)}`).join(' AND ')}
       WHEN MATCHED AND source.${deleted} = TRUE THEN DELETE
       WHEN MATCHED THEN UPDATE SET ${assignments}
       WHEN NOT MATCHED AND source.${deleted} = FALSE THEN INSERT (${insertColumns}) VALUES (${insertValues})
       ${stream.minimumGenerationId > 0
         ? `WHEN NOT MATCHED BY SOURCE AND (target.${quoteIdentifier('_airbyte_generation_id')} < ${stream.minimumGenerationId}
              OR target.${quoteIdentifier('_airbyte_generation_id')} IS NULL) THEN DELETE`
         : ''}`,
    );
  }
  await executeDatabricksStatement(session, `DROP TABLE IF EXISTS ${stage}`);
  stream.stageTable = undefined;
}

async function databricksTableExists(
  session: DatabricksSession,
  catalog: string,
  schema: string,
  table: string,
): Promise<boolean> {
  const rows = await executeDatabricksStatement(
    session,
    `SELECT 1 AS found FROM ${quoteIdentifier(catalog)}.information_schema.tables WHERE table_schema = ? AND table_name = ? LIMIT 1`,
    { ordinalParameters: [schema, table] },
  );
  return rows.length > 0;
}

function databricksTarget(
  settings: DatabricksSettings,
  configured: ConfiguredAirbyteStream,
): { catalog: string; schema: string; table: string } {
  return {
    catalog: normalizeIdentifier(settings.catalog),
    schema: normalizeIdentifier(configured.stream.namespace || settings.defaultSchema),
    table: normalizeIdentifier(configured.destination_object_name ?? configured.stream.name),
  };
}


function qualifiedSchema(catalog: string, schema: string): string {
  return `${quoteIdentifier(catalog)}.${quoteIdentifier(schema)}`;
}

function qualifiedTable(catalog: string, schema: string, table: string): string {
  return `${qualifiedSchema(catalog, schema)}.${quoteIdentifier(table)}`;
}

function databricksVolumePath(catalog: string, schema: string, fileName: string): string {
  return `/Volumes/${[catalog, schema, 'airbyte_staging', fileName].map(encodeURIComponent).join('/')}`;
}

function quoteIdentifier(value: string): string {
  return `\`${value.replaceAll('`', '``')}\``;
}

function escapeSqlString(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll("'", "''");
}

function normalizeIdentifier(value: string): string {
  return value.trim().toLowerCase();
}

function normalizeDatabricksType(value: string): string {
  return value.replaceAll(/\s+/gu, '').toLowerCase();
}

function configuredStreamKey(configured: ConfiguredAirbyteStream): string {
  return streamDescriptorKey(configured.stream.name, configured.stream.namespace);
}

function streamDescriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

async function acknowledgeDatabricksState(
  state: AirbyteStateMessage,
  onMessage?: (message: AirbyteMessage) => void | Promise<void>,
): Promise<void> {
  await onMessage?.({ type: 'STATE', state: structuredClone(state) } as AirbyteMessage);
}

function requiredString(config: JsonObject, field: string): string {
  const value = config[field];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${field} must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, field: string): string | undefined {
  const value = config[field];
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${field} must be a non-empty string`);
  }
  return value;
}

function positiveInteger(value: JsonValue | undefined, fallback: number, field: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`${field} must be a positive integer`);
  }
  return value;
}

function nonNegativeInteger(value: JsonValue | undefined, field: string): number {
  const resolved = value ?? 0;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${field} must be a non-negative safe integer`);
  }
  return resolved;
}

function databricksTimestamp(value: number): string {
  return Number.isSafeInteger(value) && value > 0 ? new Date(value).toISOString() : new Date().toISOString();
}

function isObject(value: unknown): value is Record<string, JsonValue> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) return;
  if (signal.reason instanceof Error) throw signal.reason;
  throw new Error('The Databricks operation was cancelled');
}
