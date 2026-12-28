import { setJsonProperty } from '../core/json-value.js';
import { resolve } from 'node:path';
import type { DuckDBInstance } from '@duckdb/node-api';
import { duckDbDriver } from './duckdb-driver.js';
import type { DuckDBType, Json as DuckDBJson } from '@duckdb/node-api';
import { ConfigurationError } from '../core/errors.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: {
        type: 'string',
        minLength: 1,
        title: 'Database path',
        description: 'Path to a local DuckDB database file or a MotherDuck URI such as md:analytics.',
      },
      motherduck_api_key: {
        type: 'string',
        title: 'MotherDuck API key',
        airbyte_secret: true,
      },
      schema: {
        type: 'string',
        minLength: 1,
        title: 'Schema filter',
        description: 'Optional schema filter. By default, tables from every user schema are discovered.',
      },
      table_names: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string', minLength: 1 },
        title: 'Table filter',
        description: 'Optional table names to discover. Qualify names that occur in multiple schemas.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        title: 'Incremental cursor fields',
        description: 'Optional cursor column by table name or schema.table name.',
      },
    },
  },
};

interface DuckDbSourceTable {
  schema: string;
  name: string;
}

interface DuckDbColumn {
  name: string;
  type: string;
  nullable: boolean;
  primaryKey: boolean;
  logicalType: DuckDBType;
}

interface DuckDbSourceSession {
  instance: DuckDBInstance;
  connection: Awaited<ReturnType<DuckDBInstance['connect']>>;
}

export class DuckDbSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let session: DuckDbSourceSession | undefined;
    try {
      session = await openSourceDatabase(config, signal);
      const result = await session.connection.run('SELECT 1');
      result.closeSync();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError) return { status: 'FAILED', message: error.message };
      return { status: 'FAILED', message: 'DuckDB could not open the configured database for reading' };
    } finally {
      closeSourceDatabase(session);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const session = await openSourceDatabase(config, signal);
    try {
      const tables = await listSourceTables(session, optionalString(config.schema));
      const selected = selectSourceTables(config, tables);
      const cursorFields = resolveCursorFields(config, tables);
      const columnsByTable = new Map<string, DuckDbColumn[]>();
      const columnsFor = async (table: DuckDbSourceTable): Promise<DuckDbColumn[]> => {
        const key = tableKey(table);
        const existing = columnsByTable.get(key);
        if (existing !== undefined) return existing;
        const columns = await describeSourceTable(session, table);
        columnsByTable.set(key, columns);
        return columns;
      };

      for (const { table, field: fieldName } of cursorFields.values()) {
        const column = (await columnsFor(table)).find((candidate) => candidate.name === fieldName);
        if (column === undefined) {
          throw new ConfigurationError(`DuckDB cursor column ${fieldName} was not found in ${table.schema}.${table.name}`);
        }
        if (!isSupportedCursorType(column.type)) {
          throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${fieldName} must use a string or numeric column`);
        }
      }

      const streams: AirbyteStream[] = [];
      for (const table of selected) {
        throwIfAborted(signal);
        const columns = await columnsFor(table);
        const cursorField = cursorFields.get(tableKey(table))?.field;
        streams.push(sourceStream(table, columns, cursorField));
      }
      return { streams };
    } finally {
      closeSourceDatabase(session);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const session = await openSourceDatabase(config, signal);
    try {
      const schemaFilter = optionalString(config.schema);
      const availableTables = await listSourceTables(session, schemaFilter);
      const availableTableSet = new Set(availableTables.map(tableKey));
      const cursorFields = resolveCursorFields(config, availableTables);
      const stateManager = new ConnectorStateManager(state ?? []);

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const table = configuredSourceTable(configured, schemaFilter);
        if (!availableTableSet.has(tableKey(table))) {
          throw new ConfigurationError(`DuckDB table ${table.schema}.${table.name} is not available`);
        }
        const columns = await describeSourceTable(session, table);
        const cursorField = cursorFields.get(tableKey(table))?.field;
        if (configured.sync_mode === 'incremental' && cursorField === undefined) {
          throw new ConfigurationError(`DuckDB stream ${table.schema}.${table.name} requires a configured cursor_fields entry for incremental syncs`);
        }
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && configured.cursor_field !== undefined
          && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
          throw new ConfigurationError(`DuckDB stream ${table.schema}.${table.name} must use its configured cursor field ${cursorField}`);
        }
        const cursorColumn = cursorField === undefined
          ? undefined
          : columns.find((column) => column.name === cursorField);
        if (cursorField !== undefined && cursorColumn === undefined) {
          throw new ConfigurationError(`DuckDB cursor column ${cursorField} was not found in ${table.schema}.${table.name}`);
        }
        if (cursorColumn !== undefined && !isSupportedCursorType(cursorColumn.type)) {
          throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${cursorField} must use a string or numeric column`);
        }

        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(table.name, table.schema)
          : {};
        const blobCursor = cursorColumn !== undefined && /^BLOB\b/iu.test(cursorColumn.type);
        let previousCursor: string | number | undefined;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && Object.hasOwn(streamState, cursorField)) {
          const value = streamState[cursorField];
          previousCursor = blobCursor
            ? await restoreBlobCursor(session, value, table, cursorField)
            : supportedCursorValue(value, table, cursorField, cursorColumn?.type);
        }

        const cursorSql = cursorField === undefined ? undefined : quoteIdentifier(cursorField);
        const cursorParameter = blobCursor ? 'from_base64($cursor)' : '$cursor';
        const finiteCursor = configured.sync_mode === 'incremental' && cursorColumn !== undefined
          && /^(?:FLOAT|REAL|DOUBLE|DATE|TIMESTAMP)\b/iu.test(cursorColumn.type);
        let finiteAlias = '__airbyte_cursor_finite';
        if (finiteCursor) {
          const names = new Set(columns.map((column) => column.name.toLowerCase()));
          while (names.has(finiteAlias)) finiteAlias += '_';
        }
        const selection = finiteCursor && cursorSql !== undefined
          ? `*, isfinite(${cursorSql}) AS ${quoteIdentifier(finiteAlias)}` : '*';
        const query = cursorSql === undefined
          ? `SELECT ${selection} FROM ${qualifiedTable(table.schema, table.name)}`
          : `SELECT ${selection} FROM ${qualifiedTable(table.schema, table.name)}`
            + (previousCursor === undefined ? '' : ` WHERE (${cursorSql} >= ${cursorParameter} OR ${cursorSql} IS NULL)`)
            + ` ORDER BY ${cursorSql} ASC NULLS FIRST`;
        const result = await session.connection.stream(
          query,
          previousCursor === undefined ? undefined : { cursor: previousCursor },
        );
        let recordCount = 0;
        let latestCursor = previousCursor;
        const columnNames = result.columnNames().filter((name) => !finiteCursor || name !== finiteAlias);
        try {
          const { duckDbJsonValue } = await import('./duckdb-json.js');
          for await (const rows of result.yieldConvertedRows(duckDbJsonValue)) {
            throwIfAborted(signal);
            for (const row of rows) {
              throwIfAborted(signal);
              if (finiteCursor && row[columnNames.length] === false) {
                throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${cursorField} cannot contain NaN or infinity. Choose a finite cursor and reset the stream.`);
              }
              const data: JsonObject = Object.fromEntries(columnNames.map((name, index) => [name, row[index] ?? null]));
              if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
                const currentCursor = supportedCursorValue(data[cursorField], table, cursorField, cursorColumn?.type);
                if (latestCursor !== undefined && typeof currentCursor !== typeof latestCursor) {
                  throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${cursorField} must use one consistent type`);
                }
                latestCursor = currentCursor;
              }
              yield {
                type: 'RECORD',
                record: {
                  stream: table.name,
                  namespace: table.schema,
                  data,
                  emitted_at: Date.now(),
                },
              };
              recordCount += 1;
            }
          }
        } finally {
          result.closeSync();
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(streamState, cursorField, blobCursor ? { duckdb_blob_base64: latestCursor } : latestCursor);
        }
        yield stateEnvelope({
          type: 'STREAM',
          stream: {
            stream_descriptor: { name: table.name, namespace: table.schema },
            stream_state: configured.sync_mode === 'incremental' ? streamState : {},
          },
          sourceStats: { recordCount },
        });
      }
    } finally {
      closeSourceDatabase(session);
    }
  }
}

async function openSourceDatabase(config: JsonObject, signal?: AbortSignal): Promise<DuckDbSourceSession> {
  throwIfAborted(signal);
  const configuredPath = requiredString(config, 'path');
  const motherDuck = configuredPath.startsWith('md:') || configuredPath.startsWith('motherduck:');
  const path = motherDuck ? configuredPath : resolve(configuredPath);
  const options: Record<string, string> = motherDuck ? { custom_user_agent: 'airbyte' } : { access_mode: 'READ_ONLY' };
  const apiKey = optionalString(config.motherduck_api_key);
  if (apiKey !== undefined) options.motherduck_token = apiKey;

  const instance = await duckDbDriver().DuckDBInstance.fromCache(path, options);
  try {
    return { instance, connection: await instance.connect() };
  } catch (error) {
    instance.closeSync();
    throw error;
  }
}

function closeSourceDatabase(session: DuckDbSourceSession | undefined): void {
  if (session === undefined) return;
  session.connection.closeSync();
  session.instance.closeSync();
}

async function listSourceTables(
  session: DuckDbSourceSession,
  schemaFilter: string | undefined,
): Promise<DuckDbSourceTable[]> {
  const query = 'SELECT table_schema, table_name FROM information_schema.tables '
    + "WHERE table_catalog = current_database() AND table_type IN ('BASE TABLE', 'VIEW') "
    + "AND lower(table_schema) NOT IN ('information_schema', 'pg_catalog', 'temp', 'pg_temp') "
    + "AND NOT starts_with(lower(table_schema), 'pg_')"
    + (schemaFilter === undefined ? '' : ' AND lower(table_schema) = lower($schema)')
    + ' ORDER BY table_schema, table_name';
  const result = await session.connection.runAndReadAll(
    query,
    schemaFilter === undefined ? undefined : { schema: schemaFilter },
  );
  try {
    return result.getRowObjectsJson().map((row) => {
      if (typeof row.table_schema !== 'string' || typeof row.table_name !== 'string') {
        throw new ConfigurationError('DuckDB returned an invalid table catalog entry');
      }
      return { schema: row.table_schema, name: row.table_name };
    });
  } finally {
    result.closeSync();
  }
}

async function describeSourceTable(
  session: DuckDbSourceSession,
  table: DuckDbSourceTable,
): Promise<DuckDbColumn[]> {
  const result = await session.connection.runAndReadAll(`DESCRIBE ${qualifiedTable(table.schema, table.name)}`);
  try {
    const metadata = await session.connection.runAndReadAll(`SELECT * FROM ${qualifiedTable(table.schema, table.name)} LIMIT 0`);
    let types: DuckDBType[];
    try {
      types = metadata.columnTypes();
    } finally {
      metadata.closeSync();
    }
    return result.getRowObjectsJson().map((row, index) => {
      const logicalType = types[index];
      if (typeof row.column_name !== 'string' || typeof row.column_type !== 'string' || logicalType === undefined) {
        throw new ConfigurationError(`DuckDB returned an invalid description for ${table.schema}.${table.name}`);
      }
      return {
        name: row.column_name,
        type: row.column_type,
        nullable: row.null !== 'NO',
        primaryKey: row.key === 'PRI',
        logicalType,
      };
    });
  } finally {
    result.closeSync();
  }
}

function selectSourceTables(config: JsonObject, tables: DuckDbSourceTable[]): DuckDbSourceTable[] {
  const value = config.table_names;
  if (value === undefined) return tables;
  if (!Array.isArray(value) || value.some((name) => typeof name !== 'string' || name.trim().length === 0)) {
    throw new ConfigurationError('DuckDB table_names must be an array of non-empty table names');
  }
  const selected = new Set<string>();
  for (const name of value as string[]) {
    const key = tableKey(resolveSourceTable(name, tables));
    if (selected.has(key)) throw new ConfigurationError(`DuckDB table ${name} is selected more than once`);
    selected.add(key);
  }
  return tables.filter((table) => selected.has(tableKey(table)));
}

function sourceCursorFields(config: JsonObject): Record<string, string> {
  const value = config.cursor_fields;
  if (value === undefined) return {};
  if (!isObject(value)) {
    throw new ConfigurationError('DuckDB cursor_fields must map table names to column names');
  }
  const fields = Object.create(null) as Record<string, string>;
  for (const [tableName, fieldName] of Object.entries(value)) {
    if (tableName.length === 0 || typeof fieldName !== 'string' || fieldName.length === 0) {
      throw new ConfigurationError('DuckDB cursor_fields must map table names to non-empty column names');
    }
    fields[tableName] = fieldName;
  }
  return fields;
}

function resolveSourceTable(name: string, tables: DuckDbSourceTable[]): DuckDbSourceTable {
  const quoted = tables.filter((table) => qualifiedTable(table.schema, table.name) === name);
  const matches = quoted.length > 0 ? quoted : tables.filter((table) => (
    `${table.schema}.${table.name}` === name || table.name === name
  ));
  if (matches.length === 0) throw new ConfigurationError(`DuckDB table ${name} is not available`);
  if (matches.length > 1) throw new ConfigurationError(`DuckDB table ${name} is ambiguous. Quote both schema and table names.`);
  return matches[0] as DuckDbSourceTable;
}

function resolveCursorFields(
  config: JsonObject,
  tables: DuckDbSourceTable[],
): Map<string, { table: DuckDbSourceTable; field: string }> {
  const resolved = new Map<string, { table: DuckDbSourceTable; field: string }>();
  for (const [name, field] of Object.entries(sourceCursorFields(config))) {
    const table = resolveSourceTable(name, tables);
    const key = tableKey(table);
    if (resolved.has(key)) throw new ConfigurationError(`DuckDB cursor_fields repeats table ${name}`);
    resolved.set(key, { table, field });
  }
  return resolved;
}

function sourceStream(table: DuckDbSourceTable, columns: DuckDbColumn[], cursorField?: string): AirbyteStream {
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const column of columns) {
    const schema = schemaForDuckDbType(column.type, column.logicalType);
    properties[column.name] = column.nullable ? schemaWithNull(schema) : schema;
    if (!column.nullable) required.push(column.name);
  }
  const jsonSchema: AirbyteJsonSchema = {
    type: 'object',
    properties,
    ...(required.length === 0 ? {} : { required }),
    additionalProperties: false,
  };
  const primaryKey = columns.filter((column) => column.primaryKey).map((column) => [column.name]);
  return {
    name: table.name,
    namespace: table.schema,
    json_schema: jsonSchema,
    supported_sync_modes: cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    source_defined_cursor: cursorField !== undefined,
    default_cursor_field: cursorField === undefined ? [] : [cursorField],
    source_defined_primary_key: primaryKey,
  };
}

function schemaForDuckDbType(columnType: string, logicalType?: DuckDBType): JsonObject {
  const { DuckDBArrayType, DuckDBListType, DuckDBMapType, DuckDBStructType } = duckDbDriver();
  if (logicalType instanceof DuckDBStructType && !logicalType.isTuple) {
    const properties = Object.fromEntries(logicalType.entryNames.map((name, index) => {
      const type = logicalType.entryTypes[index];
      return [name, type === undefined ? {} : schemaWithNull(schemaForDuckDbType(type.toString(), type))];
    }));
    return { type: 'object', properties, additionalProperties: false };
  }
  if (logicalType instanceof DuckDBListType || logicalType instanceof DuckDBArrayType) {
    const type = logicalType.valueType;
    return { type: 'array', items: schemaWithNull(schemaForDuckDbType(type.toString(), type)) };
  }
  if (logicalType instanceof DuckDBMapType) {
    const key = logicalType.keyType;
    const value = logicalType.valueType;
    return { type: 'array', items: { type: 'object', properties: {
      key: schemaForDuckDbType(key.toString(), key), value: schemaWithNull(schemaForDuckDbType(value.toString(), value)),
    }, required: ['key', 'value'], additionalProperties: false } };
  }
  const type = columnType.trim().toUpperCase();
  if (/^(BOOLEAN|BOOL)\b/u.test(type)) return { type: 'boolean' };
  if (/^BLOB\b/u.test(type)) return { type: 'string', contentEncoding: 'base64' };
  if (/^(TINYINT|SMALLINT|INTEGER|INT|UTINYINT|USMALLINT|UINTEGER)\b/u.test(type)) {
    return { type: 'integer' };
  }
  if (/^(BIGINT|UBIGINT|HUGEINT|UHUGEINT|DECIMAL|NUMERIC|BIGNUM)\b/u.test(type)) {
    return { type: 'string' };
  }
  if (/^(FLOAT|REAL|DOUBLE)\b/u.test(type)) return { type: ['number', 'string'] };
  if (/^DATE\b/u.test(type)) return { type: 'string', format: 'date' };
  if (/^TIME\b/u.test(type)) return { type: 'string', format: 'time' };
  if (/^TIMESTAMP\b/u.test(type)) return { type: 'string', format: 'date-time' };
  if (/^(VARCHAR|CHAR|CHARACTER|TEXT|STRING|UUID|ENUM|BLOB|BIT|GEOMETRY)\b/u.test(type)) {
    return { type: 'string' };
  }
  if (/^INTERVAL\b/u.test(type)) {
    return {
      type: 'object',
      properties: {
        months: { type: 'integer' },
        days: { type: 'integer' },
        micros: { type: 'string' },
      },
      required: ['months', 'days', 'micros'],
      additionalProperties: false,
    };
  }
  if (/^(LIST|ARRAY)\b/u.test(type) || /\[\]$/u.test(type)) {
    return { type: 'array', items: {} };
  }
  if (/^MAP\b/u.test(type)) {
    return { type: 'array', items: { type: 'object', properties: { key: {}, value: {} }, required: ['key', 'value'] } };
  }
  if (/^(STRUCT|UNION)\b/u.test(type)) return { type: 'object' };
  if (/^(SQLNULL|NULL)\b/u.test(type)) return { type: 'null' };
  return {};
}

function isSupportedCursorType(type: string): boolean {
  const schema = schemaForDuckDbType(type);
  const schemaType = schema.type;
  if (schemaType === 'string' || schemaType === 'integer' || schemaType === 'number') return true;
  return Array.isArray(schemaType) && schemaType.some((value) => value === 'string' || value === 'number' || value === 'integer');
}

function schemaWithNull(schema: JsonObject): JsonObject {
  const type = schema.type;
  if (typeof type === 'string') return { ...schema, type: [type, 'null'] };
  if (Array.isArray(type)) {
    const types = type.filter((value): value is string => typeof value === 'string');
    return { ...schema, type: [...new Set([...types, 'null'])] };
  }
  return schema;
}

function configuredSourceTable(configured: ConfiguredAirbyteStream, schemaFilter: string | undefined): DuckDbSourceTable {
  const namespace = configured.stream.namespace;
  return {
    schema: typeof namespace === 'string' && namespace.length > 0
      ? namespace
      : schemaFilter ?? 'main',
    name: configured.stream.name,
  };
}

function tableKey(table: DuckDbSourceTable): string {
  return `${table.schema}\0${table.name}`;
}

function qualifiedTable(schema: string, table: string): string {
  return `${quoteIdentifier(schema)}.${quoteIdentifier(table)}`;
}

function quoteIdentifier(value: string): string {
  if (value.includes('\0')) throw new ConfigurationError('DuckDB identifiers cannot contain NUL characters');
  return `"${value.replaceAll('"', '""')}"`;
}

function supportedCursorValue(
  value: JsonValue | DuckDBJson | undefined,
  table: DuckDbSourceTable,
  cursorField: string,
  type: string | undefined,
): string | number {
  if (type !== undefined && /^(?:FLOAT|REAL|DOUBLE|DATE|TIMESTAMP)\b/iu.test(type)
    && (typeof value === 'number' && !Number.isFinite(value)
      || typeof value === 'string' && /^[+-]?(?:nan|infinity)$/iu.test(value))) {
    throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${cursorField} cannot contain NaN or infinity. Choose a finite cursor and reset the stream.`);
  }
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`DuckDB cursor ${table.schema}.${table.name}.${cursorField} must contain non-null strings or finite numbers`);
}

async function restoreBlobCursor(
  session: DuckDbSourceSession,
  value: JsonValue | undefined,
  table: DuckDbSourceTable,
  cursorField: string,
): Promise<string> {
  if (isObject(value) && typeof value.duckdb_blob_base64 === 'string') {
    const encoded = value.duckdb_blob_base64;
    if (Buffer.from(encoded, 'base64').toString('base64') === encoded) return encoded;
  } else if (typeof value === 'string') {
    // Older checkpoints contain DuckDB's BLOB-to-VARCHAR representation.
    const result = await session.connection.runAndReadAll('SELECT to_base64(CAST($cursor AS BLOB)) AS value', { cursor: value });
    try {
      const encoded = result.getRowObjectsJson()[0]?.value;
      if (typeof encoded === 'string') return encoded;
    } finally {
      result.closeSync();
    }
  }
  throw new ConfigurationError(`DuckDB BLOB cursor ${table.schema}.${table.name}.${cursorField} is invalid`);
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`DuckDB configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  return typeof value === 'string' && value.trim().length > 0 ? value : undefined;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}
