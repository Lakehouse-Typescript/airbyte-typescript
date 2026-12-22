import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { Client, types as pgTypes } from 'pg';
import type { ClientConfig, QueryResultRow } from 'pg';
import Cursor from 'pg-cursor';
import { ConfigurationError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { stateEnvelope } from '../protocol/messages.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { redshiftSslConfiguration } from './redshift-tls.js';
import type { RedshiftSslMode } from './redshift-tls.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

interface RedshiftRelation {
  schema: string;
  name: string;
  type: string;
}

interface RedshiftColumn extends QueryResultRow {
  column_name: string;
  data_type: string;
  is_nullable: 'YES' | 'NO';
  ordinal_position: number;
}

interface RedshiftSettings {
  host: string;
  port: number;
  database: string;
  username: string;
  password?: string;
  sslMode: RedshiftSslMode;
  caCertificate?: string;
  connectionTimeoutMs: number;
  fetchSize: number;
  checkpointInterval: number;
}

export interface RedshiftSourceOptions {
  clientFactory?: (configuration: ClientConfig) => Client;
}

const redshiftSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/redshift',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['host', 'database', 'username'],
    additionalProperties: false,
    properties: {
      host: { type: 'string', minLength: 1, description: 'Amazon Redshift cluster or serverless endpoint.' },
      port: { type: 'integer', minimum: 1, maximum: 65535, default: 5439 },
      database: { type: 'string', minLength: 1 },
      username: { type: 'string', minLength: 1 },
      password: { type: 'string', airbyte_secret: true },
      ssl_mode: {
        type: 'string',
        enum: ['require', 'verify-ca', 'verify-full'],
        default: 'verify-full',
        description: 'Redshift connections always use TLS. Choose whether the server certificate is validated.',
      },
      ssl_ca_certificate: { type: 'string', description: 'Optional CA certificate for Redshift TLS verification.' },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      schemas: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Schemas to discover. By default, accessible user schemas are included.',
      },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Optional qualified stream names in schema.table form.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor column for each qualified stream name.',
      },
      fetch_size: { type: 'integer', minimum: 1, default: 500 },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
    },
  },
};

const redshiftTextTypeOids = new Set([114, 3802, 1082, 1083, 1114, 1184, 1186, 1266]);

const redshiftPgTypes: NonNullable<ClientConfig['types']> = {
  getTypeParser(oid, format) {
    if (format === 'text' && redshiftTextTypeOids.has(oid)) return (value: string) => value;
    return pgTypes.getTypeParser(oid, format);
  },
};

export class RedshiftSource implements AirbyteSource {
  private readonly clientFactory: (configuration: ClientConfig) => Client;

  constructor(options: RedshiftSourceOptions = {}) {
    this.clientFactory = options.clientFactory ?? ((configuration) => new Client(configuration));
  }

  spec(): ConnectorSpecification {
    return redshiftSourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: Client | undefined;
    try {
      const settings = parseRedshiftSourceConfiguration(config);
      client = this.clientFactory(redshiftClientConfiguration(settings));
      await client.connect();
      throwIfAborted(signal);
      await client.query('SELECT 1');
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Redshift source connection could not be established',
      };
    } finally {
      await client?.end().catch(() => undefined);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseRedshiftSourceConfiguration(config);
    const client = this.clientFactory(redshiftClientConfiguration(settings));
    await client.connect();
    try {
      const relations = await listRedshiftRelations(client, config, signal);
      const selected = selectRedshiftRelations(config, relations);
      const cursorFields = resolveRedshiftCursorFields(config, relations);
      for (const relation of relations) {
        const fieldName = cursorFields.get(relationKey(relation));
        if (fieldName === undefined) continue;
        const streamName = qualifiedName(relation);
        const columns = await listRedshiftColumns(client, relation, signal);
        const column = columns.find((candidate) => candidate.column_name === fieldName);
        if (column === undefined) {
          throw new ConfigurationError(`Redshift cursor column ${fieldName} was not found in ${streamName}`);
        }
        validateRedshiftCursorColumn(column, streamName, fieldName);
      }

      const streams: AirbyteStream[] = [];
      for (const relation of selected) {
        throwIfAborted(signal);
        const columns = await listRedshiftColumns(client, relation, signal);
        const cursorField = cursorFields.get(relationKey(relation));
        const primaryKey = await listRedshiftPrimaryKey(client, relation, signal);
        streams.push(redshiftStream(relation, columns, cursorField, primaryKey));
      }
      return { streams };
    } finally {
      await client.end();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseRedshiftSourceConfiguration(config);
    const client = this.clientFactory(redshiftClientConfiguration(settings));
    await client.connect();
    const stateManager = new ConnectorStateManager(state ?? []);

    try {
      const relations = await listRedshiftRelations(client, config, signal);
      const relationByKey = new Map(relations.map((relation) => [relationKey(relation), relation]));
      const cursorFields = resolveRedshiftCursorFields(config, relations);

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const namespace = configured.stream.namespace ?? '';
        const relation = relationByKey.get(relationKey({ schema: namespace, name: configured.stream.name }));
        if (relation === undefined) {
          throw new ConfigurationError(`Redshift stream ${configured.stream.name} is not available`);
        }
        const streamKey = qualifiedName(relation);
        const columns = await listRedshiftColumns(client, relation, signal);
        const cursorField = configured.cursor_field?.[0]
          ?? configured.stream.default_cursor_field?.[0]
          ?? cursorFields.get(relationKey(relation));

        if (configured.sync_mode === 'incremental') {
          if (cursorField === undefined) {
            throw new ConfigurationError(`Redshift stream ${streamKey} requires a configured cursor field for incremental syncs`);
          }
          if (configured.cursor_field !== undefined
            && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
            throw new ConfigurationError(`Redshift stream ${streamKey} must use one configured cursor field`);
          }
          const cursorColumn = columns.find((column) => column.column_name === cursorField);
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`Redshift cursor column ${cursorField} was not found in ${streamKey}`);
          }
          validateRedshiftCursorColumn(cursorColumn, streamKey, cursorField);
        }

        const previousState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.schema)
          : {};
        let latestCursor: string | number | undefined;
        if (cursorField !== undefined && Object.hasOwn(previousState, cursorField)) {
          latestCursor = redshiftCursorValue(previousState[cursorField], streamKey, cursorField);
        }
        const cursorFieldSql = cursorField === undefined ? undefined : quoteIdentifier(cursorField);
        const queryText = configured.sync_mode === 'incremental' && cursorFieldSql !== undefined
          ? `SELECT * FROM ${qualifiedIdentifier(relation)}${latestCursor === undefined ? '' : ` WHERE (${cursorFieldSql} >= $1 OR ${cursorFieldSql} IS NULL)`} ORDER BY ${cursorFieldSql} ASC NULLS FIRST`
          : `SELECT * FROM ${qualifiedIdentifier(relation)}`;
        const queryValues = latestCursor === undefined ? [] : [latestCursor];
        const cursor = client.query(new Cursor<Record<string, unknown>>(queryText, queryValues));
        const nextState = { ...previousState };
        let recordsSinceCheckpoint = 0;
        let totalRecords = 0;
        let emittedCheckpoint = false;

        try {
          for (;;) {
            throwIfAborted(signal);
            const rows = await cursor.read(settings.fetchSize);
            if (rows.length === 0) break;
            for (const row of rows) {
              throwIfAborted(signal);
              const data = redshiftRowToJson(row, columns);
              const projectedData = projectAirbyteRecordData(data, configured.stream.json_schema);
              if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
                const value = redshiftCursorValue(getJsonProperty(data, cursorField), streamKey, cursorField);
                if (latestCursor !== undefined && typeof value !== typeof latestCursor) {
                  throw new ConfigurationError(`Redshift cursor ${streamKey}.${cursorField} must use one consistent type`);
                }
                latestCursor = value;
              }
              yield {
                type: 'RECORD',
                record: {
                  stream: relation.name,
                  namespace: relation.schema,
                  data: projectedData,
                  emitted_at: Date.now(),
                },
              };
              recordsSinceCheckpoint += 1;
              totalRecords += 1;

              if (configured.sync_mode === 'incremental'
                && cursorField !== undefined
                && latestCursor !== undefined
                && recordsSinceCheckpoint >= settings.checkpointInterval) {
                setJsonProperty(nextState, cursorField, latestCursor);
                stateManager.setStreamState(relation.name, relation.schema, nextState);
                yield redshiftStateMessage(relation, nextState, recordsSinceCheckpoint);
                recordsSinceCheckpoint = 0;
                emittedCheckpoint = true;
              }
            }
          }
        } finally {
          await cursor.close().catch(() => undefined);
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(nextState, cursorField, latestCursor);
        }
        stateManager.setStreamState(
          relation.name,
          relation.schema,
          configured.sync_mode === 'incremental' ? nextState : {},
        );
        if (configured.sync_mode !== 'incremental' || recordsSinceCheckpoint > 0 || !emittedCheckpoint) {
          yield redshiftStateMessage(
            relation,
            configured.sync_mode === 'incremental' ? nextState : {},
            configured.sync_mode === 'incremental' ? recordsSinceCheckpoint : totalRecords,
          );
        }
      }
    } finally {
      await client.end().catch(() => undefined);
    }
  }
}

async function listRedshiftRelations(
  client: Client,
  config: JsonObject,
  signal?: AbortSignal,
): Promise<RedshiftRelation[]> {
  throwIfAborted(signal);
  const schemas = redshiftSchemas(config);
  const schemaFilter = schemas.length === 0
    ? ''
    : ` AND table_schema IN (${schemas.map((_, index) => `$${index + 1}`).join(', ')})`;
  const result = await client.query<{
    table_schema: string;
    table_name: string;
    table_type: string;
  } & QueryResultRow>(
    `SELECT table_schema, table_name, table_type
     FROM information_schema.tables
     WHERE table_catalog = current_database()
       AND table_schema <> 'information_schema'
       AND table_schema NOT LIKE 'pg_%'
       AND table_type IN ('BASE TABLE', 'VIEW')${schemaFilter}
     ORDER BY table_schema, table_name`,
    schemas,
  );
  return result.rows.map((row) => ({ schema: row.table_schema, name: row.table_name, type: row.table_type }));
}

async function listRedshiftColumns(
  client: Client,
  relation: RedshiftRelation,
  signal?: AbortSignal,
): Promise<RedshiftColumn[]> {
  throwIfAborted(signal);
  const result = await client.query<RedshiftColumn>(
    `SELECT column_name, data_type, is_nullable, ordinal_position
     FROM information_schema.columns
     WHERE table_catalog = current_database() AND table_schema = $1 AND table_name = $2
     ORDER BY ordinal_position`,
    [relation.schema, relation.name],
  );
  if (result.rows.length === 0) {
    throw new ConfigurationError(`Redshift relation ${qualifiedName(relation)} has no readable columns`);
  }
  return result.rows;
}

async function listRedshiftPrimaryKey(
  client: Client,
  relation: RedshiftRelation,
  signal?: AbortSignal,
): Promise<string[]> {
  throwIfAborted(signal);
  const result = await client.query<{ column_name: string } & QueryResultRow>(
    `SELECT key_column.column_name
     FROM information_schema.table_constraints AS constraint_info
     JOIN information_schema.key_column_usage AS key_column
       ON key_column.constraint_catalog = constraint_info.constraint_catalog
       AND key_column.constraint_schema = constraint_info.constraint_schema
       AND key_column.constraint_name = constraint_info.constraint_name
       AND key_column.table_catalog = constraint_info.table_catalog
       AND key_column.table_schema = constraint_info.table_schema
       AND key_column.table_name = constraint_info.table_name
     WHERE constraint_info.constraint_type = 'PRIMARY KEY'
       AND constraint_info.table_catalog = current_database()
       AND constraint_info.table_schema = $1
       AND constraint_info.table_name = $2
     ORDER BY key_column.ordinal_position`,
    [relation.schema, relation.name],
  );
  return result.rows.map((row) => row.column_name);
}

function redshiftStream(
  relation: RedshiftRelation,
  columns: RedshiftColumn[],
  cursorField: string | undefined,
  primaryKey: string[],
): AirbyteStream {
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const column of columns) {
    properties[column.column_name] = redshiftColumnSchema(column);
    if (column.is_nullable === 'NO') required.push(column.column_name);
  }
  return {
    name: relation.name,
    namespace: relation.schema,
    json_schema: {
      type: 'object',
      properties,
      ...(required.length === 0 ? {} : { required }),
      additionalProperties: false,
    },
    supported_sync_modes: cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    ...(cursorField === undefined ? {} : { source_defined_cursor: true, default_cursor_field: [cursorField] }),
    ...(primaryKey.length === 0 ? {} : { source_defined_primary_key: primaryKey.map((column) => [column]) }),
  };
}

function redshiftColumnSchema(column: RedshiftColumn): JsonObject {
  const dataType = column.data_type.toLowerCase();
  const nullable = column.is_nullable === 'YES';
  if (dataType === 'super') return { type: redshiftJsonTypes(nullable) };
  const type = redshiftScalarType(dataType);
  return {
    type: nullable ? [type, 'null'] : type,
    ...(dataType === 'date' ? { format: 'date' } : {}),
    ...(dataType.startsWith('timestamp') ? { format: 'date-time' } : {}),
    ...(dataType === 'time' || dataType.startsWith('time ') ? { format: 'time' } : {}),
  };
}

function redshiftScalarType(dataType: string): string {
  switch (dataType) {
    case 'boolean': return 'boolean';
    case 'smallint':
    case 'integer': return 'integer';
    case 'real':
    case 'double precision': return 'number';
    case 'bigint':
    case 'numeric':
    case 'decimal':
    case 'varbyte': return 'string';
    default: return 'string';
  }
}

function redshiftJsonTypes(nullable: boolean): string[] {
  return ['object', 'array', 'string', 'number', 'integer', 'boolean', ...(nullable ? ['null'] : [])];
}

function redshiftRowToJson(row: Record<string, unknown>, columns: RedshiftColumn[]): JsonObject {
  const result = Object.create(null) as JsonObject;
  for (const column of columns) {
    const value = row[column.column_name];
    result[column.column_name] = redshiftValueToJson(value, column);
  }
  return result;
}

function redshiftValueToJson(value: unknown, column: RedshiftColumn): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    if (typeof value === 'string' && column.data_type.toLowerCase() === 'super') {
      try {
        return parseJsonWithNumberFidelity(value) as JsonValue;
      } catch (error) {
        if (error instanceof JsonNumberPrecisionError) {
          throw new ConfigurationError(`Redshift SUPER field ${column.column_name}: ${error.message}`, { cause: error });
        }
        return value;
      }
    }
    if (typeof value === 'string') return normalizeRedshiftTemporal(value, column.data_type.toLowerCase());
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('Redshift returned a non-finite number');
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConfigurationError('Redshift returned an invalid date');
    return value.toISOString();
  }
  if (Buffer.isBuffer(value)) {
    return column.data_type.toLowerCase() === 'varbyte' ? value.toString('hex') : value.toString('utf8');
  }
  if (Array.isArray(value)) return value.map((entry) => redshiftUnknownValueToJson(entry));
  if (isObject(value)) return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => [key, redshiftUnknownValueToJson(entry)]),
  ) as JsonObject;
  throw new ConfigurationError(`Redshift returned a value that cannot be represented as JSON for ${column.column_name}`);
}

function normalizeRedshiftTemporal(value: string, dataType: string): string {
  if (dataType === 'date') return value;
  if (!dataType.startsWith('timestamp') && !dataType.startsWith('time')) return value;
  let normalized = value.replace(/\s+UTC$/u, 'Z');
  if (dataType.startsWith('timestamp')) normalized = normalized.replace(' ', 'T');
  normalized = normalized.replace(/([+-]\d{2})(\d{2})$/u, '$1:$2');
  return normalized.replace(/([+-]\d{2})$/u, '$1:00');
}

function redshiftUnknownValueToJson(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('Redshift returned a non-finite number');
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConfigurationError('Redshift returned an invalid date');
    return value.toISOString();
  }
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (Array.isArray(value)) return value.map(redshiftUnknownValueToJson);
  if (isObject(value)) return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => [key, redshiftUnknownValueToJson(entry)]),
  ) as JsonObject;
  throw new ConfigurationError('Redshift returned a value that cannot be represented as JSON');
}

function validateRedshiftCursorColumn(column: RedshiftColumn, streamName: string, cursorField: string): void {
  const orderedTypes = new Set([
    'bigint', 'character', 'character varying', 'date', 'decimal', 'double precision', 'integer',
    'numeric', 'real', 'smallint', 'text', 'time', 'time without time zone', 'time with time zone',
    'timestamp', 'timestamp without time zone', 'timestamp with time zone', 'varchar',
  ]);
  if (!orderedTypes.has(column.data_type.toLowerCase())) {
    throw new ConfigurationError(`Redshift cursor ${streamName}.${cursorField} must use a text, numeric, date, or time column`);
  }
}

function parseRedshiftSourceConfiguration(config: JsonObject): RedshiftSettings {
  const host = requiredString(config, 'host').trim();
  const database = requiredString(config, 'database').trim();
  const username = requiredString(config, 'username').trim();
  if (host.length === 0 || /[\s/?#@\\]/u.test(host)) {
    throw new ConfigurationError('host must be a Redshift hostname or IP address');
  }
  if (database.length === 0 || username.length === 0) {
    throw new ConfigurationError('database and username must be non-empty');
  }
  const port = positiveInteger(config.port, 5439, 'port');
  if (port > 65535) throw new ConfigurationError('port must be an integer from 1 to 65535');
  const sslMode = optionalString(config, 'ssl_mode') ?? 'verify-full';
  if (sslMode !== 'require' && sslMode !== 'verify-ca' && sslMode !== 'verify-full') {
    throw new ConfigurationError('ssl_mode must be require, verify-ca, or verify-full');
  }
  const password = optionalString(config, 'password');
  const caCertificate = optionalString(config, 'ssl_ca_certificate');
  return {
    host,
    port,
    database,
    username,
    ...(password === undefined ? {} : { password }),
    sslMode,
    ...(caCertificate === undefined ? {} : { caCertificate }),
    connectionTimeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    fetchSize: positiveInteger(config.fetch_size, 500, 'fetch_size'),
    checkpointInterval: positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval'),
  };
}

function redshiftClientConfiguration(settings: RedshiftSettings): ClientConfig {
  return {
    host: settings.host,
    port: settings.port,
    database: settings.database,
    user: settings.username,
    ...(settings.password === undefined ? {} : { password: settings.password }),
    ssl: redshiftSslConfiguration(settings.sslMode, settings.caCertificate),
    connectionTimeoutMillis: settings.connectionTimeoutMs,
    application_name: 'airbyte-typescript-redshift-source',
    types: redshiftPgTypes,
  };
}

function redshiftSchemas(config: JsonObject): string[] {
  const value = config.schemas;
  if (value === undefined) return [];
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError('Configuration field schemas must be an array of non-empty strings');
  }
  return value as string[];
}

function selectRedshiftRelations(config: JsonObject, relations: RedshiftRelation[]): RedshiftRelation[] {
  const requested = config.table_names;
  if (requested === undefined) return relations;
  if (!Array.isArray(requested) || !requested.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of qualified stream names');
  }
  const names = redshiftRelationNames(relations);
  const selected = new Set<string>();
  return (requested as string[]).map((streamName) => {
    const relation = resolveRedshiftRelation(streamName, names);
    const key = relationKey(relation);
    if (selected.has(key)) throw new ConfigurationError(`Redshift stream ${streamName} is selected more than once`);
    selected.add(key);
    return relation;
  });
}

function redshiftRelationNames(relations: RedshiftRelation[]): Map<string, RedshiftRelation | null> {
  const names = new Map<string, RedshiftRelation | null>();
  for (const relation of relations) {
    const name = qualifiedName(relation);
    names.set(name, names.has(name) ? null : relation);
  }
  return names;
}

function resolveRedshiftRelation(name: string, names: Map<string, RedshiftRelation | null>): RedshiftRelation {
  const relation = names.get(name);
  if (relation === undefined) throw new ConfigurationError(`Redshift stream ${name} was not found`);
  if (relation === null) {
    throw new ConfigurationError(`Redshift stream ${name} is ambiguous. Narrow schemas or select streams in the catalog.`);
  }
  return relation;
}

function resolveRedshiftCursorFields(config: JsonObject, relations: RedshiftRelation[]): Map<string, string> {
  const fields = new Map<string, string>();
  const names = redshiftRelationNames(relations);
  for (const [name, field] of Object.entries(redshiftCursorFields(config))) {
    const relation = resolveRedshiftRelation(name, names);
    fields.set(relationKey(relation), field);
  }
  return fields;
}

function redshiftCursorFields(config: JsonObject): Record<string, string> {
  const value = config.cursor_fields;
  if (value === undefined) return {};
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field cursor_fields must map qualified stream names to column names');
  }
  const fields = Object.create(null) as Record<string, string>;
  for (const [streamName, fieldName] of Object.entries(value)) {
    if (streamName.length === 0 || typeof fieldName !== 'string' || fieldName.length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map qualified stream names to non-empty column names');
    }
    fields[streamName] = fieldName;
  }
  return fields;
}

function redshiftCursorValue(value: JsonValue | undefined, streamName: string, cursorField: string): string | number {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`Redshift cursor ${streamName}.${cursorField} must contain non-null strings or finite numbers`);
}

function redshiftStateMessage(relation: RedshiftRelation, state: JsonObject, recordCount: number): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name: relation.name, namespace: relation.schema },
      stream_state: structuredClone(state),
    },
    sourceStats: { recordCount },
  });
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function positiveInteger(value: JsonValue | undefined, fallback: number, name: string): number {
  const resolved = value === undefined ? fallback : value;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 1) {
    throw new ConfigurationError(`Configuration field ${name} must be a positive safe integer`);
  }
  return resolved;
}

function qualifiedName(relation: Pick<RedshiftRelation, 'schema' | 'name'>): string {
  return `${relation.schema}.${relation.name}`;
}

function relationKey(relation: Pick<RedshiftRelation, 'schema' | 'name'>): string {
  return JSON.stringify([relation.schema, relation.name]);
}

function qualifiedIdentifier(relation: RedshiftRelation): string {
  return `${quoteIdentifier(relation.schema)}.${quoteIdentifier(relation.name)}`;
}

function quoteIdentifier(value: string): string {
  if (value.length === 0) throw new ConfigurationError('Redshift identifiers must not be empty');
  return `"${value.replaceAll('"', '""')}"`;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Redshift source operation aborted');
}
