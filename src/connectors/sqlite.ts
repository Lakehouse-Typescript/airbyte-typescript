import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomUUID } from 'node:crypto';
import { mkdir } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import Database from 'better-sqlite3';
import { ConfigurationError } from '../core/errors.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { schemaTypeNames } from '../protocol/schema-fields.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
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
      path: { type: 'string', minLength: 1, not: { const: ':memory:' }, description: 'Path to a persistent SQLite database file.' },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Tables to expose as streams. By default, all user tables are included.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor column for each table, keyed by table name.',
      },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: { type: 'string', minLength: 1, not: { const: ':memory:' }, description: 'Path to a persistent SQLite database file.' },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

interface SqliteColumn {
  cid: number;
  name: string;
  type: string;
  notnull: number;
  dflt_value: unknown;
  pk: number;
}

interface SqliteIndex {
  name: string;
  unique: number;
  partial: number;
}

interface SqliteTableInfo {
  schema: string;
  name: string;
  type: string;
  wr: number;
  strict: number;
}

interface SqliteIndexColumn {
  seqno: number;
  cid: number;
  name: string | null;
}

type SqliteCursor = string | number | bigint;

interface DestinationStreamTable {
  configured: ConfiguredAirbyteStream;
  targetTable: string;
  writeTable: string;
  overwrite: boolean;
  stagedGenerationMerge: boolean;
  deduplicate: boolean;
  acceptsDeletes: boolean;
  acceptsTruncate: boolean;
  cdcTruncated: boolean;
  deletedKeys?: string;
  primaryKey: string[];
  generationId: number;
  minimumGenerationId: number;
  knownColumns: Set<string>;
  existingAffinities: Map<string, 'numeric' | 'text'>;
  numericText?: Database.Statement<[string, number]>;
  stagedTargetColumns: Set<string>;
  stagedColumnTypes: Map<string, string>;
  logicalColumns: Map<string, string>;
  propertySchemas: Record<string, JsonObject>;
}

interface PendingRecord {
  table: DestinationStreamTable;
  data: JsonObject;
}

export class SqliteSource implements AirbyteSource {
  localFilePath(config: JsonObject): string {
    return sqliteFilePath(config);
  }

  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  check(config: JsonObject, signal?: AbortSignal): AirbyteConnectionStatus {
    throwIfAborted(signal);
    let database: Database.Database | undefined;
    try {
      database = openSourceDatabase(sqliteFilePath(config));
      database.prepare('SELECT sqlite_version()').get();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError) return { status: 'FAILED', message: error.message };
      return { status: 'FAILED', message: 'SQLite database could not be opened for reading' };
    } finally {
      database?.close();
    }
  }

  discover(config: JsonObject, signal?: AbortSignal): AirbyteCatalog {
    throwIfAborted(signal);
    const database = openSourceDatabase(sqliteFilePath(config));
    try {
      const allTables = listTables(database);
      const selectedTables = selectedSourceTables(config, allTables);
      const cursorFields = sourceCursorFields(config);
      validateSourceCursorFields(database, allTables, cursorFields);
      return {
        streams: selectedTables.map((tableName) => sourceStream(database, tableName, cursorFields[tableName])),
      };
    } finally {
      database.close();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const database = openSourceDatabase(sqliteFilePath(config));
    try {
      const availableTables = listTables(database);
      const availableTableSet = new Set(availableTables);
      const cursorFields = sourceCursorFields(config);
      validateSourceCursorFields(database, availableTables, cursorFields);
      const stateManager = new ConnectorStateManager(_state ?? []);
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const tableName = configured.stream.name;
        if (!availableTableSet.has(tableName)) {
          throw new ConfigurationError(`SQLite table ${tableName} is not available`);
        }
        const cursorField = cursorFields[tableName];
        if (configured.sync_mode === 'incremental' && cursorField === undefined) {
          throw new ConfigurationError(`SQLite stream ${tableName} requires a configured cursor_fields entry for incremental syncs`);
        }
        if (configured.sync_mode === 'incremental'
          && configured.cursor_field !== undefined
          && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
          throw new ConfigurationError(`SQLite stream ${tableName} must use its configured cursor field ${cursorField}`);
        }
        const declaredTypes = new Map(sourceTableColumns(database, tableName).map((column) => [column.name, column.type]));
        const numberOnly = new Set<string>();
        const schema = configured.stream.json_schema;
        if (isObject(schema.properties)) {
          for (const [name, type] of declaredTypes) {
            if (sourceColumnType(type) !== 'numeric' || !Object.hasOwn(schema.properties, name)) continue;
            const types = schemaTypeNames(schema.properties[name], schema);
            if (types?.includes('number') && !types.includes('string')) numberOnly.add(name);
          }
        }
        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(tableName, configured.stream.namespace)
          : {};
        let previousCursor: SqliteCursor | undefined;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && Object.hasOwn(streamState, cursorField)) {
          previousCursor = restoreCursorValue(streamState[cursorField], tableName, cursorField);
        }
        if (previousCursor !== undefined && cursorField !== undefined) {
          // Check the skipped range in the same snapshot used by the read. SQLite
          // can store different types in one column, and sorts numbers before text.
          database.exec('BEGIN');
          validateSkippedCursorValues(database, tableName, cursorField, previousCursor);
        }
        const query = configured.sync_mode === 'incremental' && cursorField !== undefined
          ? database.prepare(
            `SELECT * FROM ${quoteIdentifier(tableName)}${previousCursor === undefined
              ? ''
              : ` WHERE (${quoteIdentifier(cursorField)} >= ? OR ${quoteIdentifier(cursorField)} IS NULL)`} ORDER BY ${quoteIdentifier(cursorField)}`,
          )
          : database.prepare(`SELECT * FROM ${quoteIdentifier(tableName)}`);
        query.safeIntegers(true);
        // Object-mode rows can omit a column named "__proto__".
        query.raw(true);
        const columnNames = query.columns().map((column) => column.name);
        const rows = previousCursor === undefined ? query.iterate() : query.iterate(previousCursor);
        let recordCount = 0;
        let latestCursor = previousCursor;
        for (const row of rows) {
          throwIfAborted(signal);
          const values = row as unknown[];
          const rowValues = Object.fromEntries(columnNames.map((name, index) => [name, values[index]]));
          if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
            const currentCursor = supportedCursorValue(rowValues[cursorField], tableName, cursorField);
            if (latestCursor !== undefined && (typeof currentCursor === 'string') !== (typeof latestCursor === 'string')) {
              throw new ConfigurationError(`SQLite cursor ${tableName}.${cursorField} must use one consistent type`);
            }
            latestCursor = currentCursor;
          }
          const data = Object.fromEntries(Object.entries(rowValues).map(([key, value]) => {
            const json = sqliteValueToJson(value, declaredTypes.get(key));
            // A saved number-only catalog would route this exact integer through REAL.
            if (typeof value === 'bigint' && typeof json === 'string' && numberOnly.has(key)) {
              throw new ConfigurationError(
                `SQLite column ${tableName}.${key} needs number and string types to preserve large integers. Rediscover the stream and refresh its catalog.`,
              );
            }
            return [key, json];
          })) as JsonObject;
          yield {
            type: 'RECORD',
            record: {
              stream: tableName,
              data,
              emitted_at: Date.now(),
              ...(configured.stream.namespace === undefined ? {} : { namespace: configured.stream.namespace }),
            },
          };
          recordCount += 1;
        }
        if (previousCursor !== undefined) database.exec('COMMIT');
        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(streamState, cursorField, cursorStateValue(latestCursor));
        }
        yield stateEnvelope({
          type: 'STREAM',
          stream: {
            stream_descriptor: {
              name: tableName,
              ...(configured.stream.namespace === undefined ? {} : { namespace: configured.stream.namespace }),
            },
            stream_state: configured.sync_mode === 'incremental' ? streamState : {},
          },
          sourceStats: { recordCount },
        });
      }
    } finally {
      database.close();
    }
  }
}

export class SqliteDestination implements AirbyteDestination {
  localFilePath(config: JsonObject): string {
    return sqliteFilePath(config);
  }

  destinationObjectKey(stream: ConfiguredAirbyteStream): string {
    return sqliteIdentifierKey(destinationTableName(stream));
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let database: Database.Database | undefined;
    try {
      const path = sqliteFilePath(config);
      await mkdir(dirname(resolve(path)), { recursive: true });
      database = new Database(path);
      database.prepare('SELECT sqlite_version()').get();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError) return { status: 'FAILED', message: error.message };
      return { status: 'FAILED', message: 'SQLite database could not be opened for writing' };
    } finally {
      database?.close();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const names = destinationTableNames(catalog);
    const database = await openDestinationDatabase(sqliteFilePath(config));
    try {
      const clearTables = database.transaction(() => {
        for (const name of names) {
          throwIfAborted(signal);
          if (tableExists(database, name)) database.prepare(`DELETE FROM ${quoteIdentifier(name)}`).run();
        }
      });
      clearTables();
    } finally {
      database.close();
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
    const path = sqliteFilePath(config);
    const batchSize = positiveInteger(config.write_batch_size, 500, 'write_batch_size');
    const database = await openDestinationDatabase(path);
    let streamTables: DestinationStreamTable[] = [];
    let committedStagedWork = false;
    const pending: PendingRecord[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();

    const flush = (): void => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      const records = pending.splice(0, pending.length);
      const transaction = database.transaction(() => {
        for (const entry of records) {
          throwIfAborted(signal);
          const table = entry.table;
          if (table.acceptsTruncate && isCdcTruncate(entry.data)) {
            database.prepare(`DELETE FROM ${quoteIdentifier(table.writeTable)}`).run();
            if (table.stagedGenerationMerge) table.cdcTruncated = true;
          } else if (table.acceptsDeletes && isCdcTombstone(entry.data)) {
            deleteDeduplicatedRecord(database, table, entry.data);
          } else {
            if (table.stagedGenerationMerge && !table.cdcTruncated) {
              seedSqliteStage(database, table, entry.data);
            }
            insertRecord(database, table, entry.data);
          }
        }
      });
      transaction();
    };

    try {
      streamTables = buildDestinationTables(database, catalog);
      const streams = new Map(streamTables.map((entry) => [descriptorKey(
        entry.configured.stream.name,
        entry.configured.stream.namespace,
      ), entry]));
      for (const table of streamTables) {
        throwIfAborted(signal);
        const stageGeneration = table.deduplicate && !table.overwrite && table.minimumGenerationId > 0
          && tableExists(database, table.targetTable) && hasOlderGeneration(database, table);
        if (stageGeneration) {
          const targetColumns = tableColumns(database, table.targetTable);
          validateFlexibleColumns(table.targetTable, targetColumns, table.propertySchemas,
            sqliteTableIsStrict(database, table.targetTable));
          table.stagedTargetColumns = new Set(targetColumns.map((column) => column.name));
          for (const [name, schema] of Object.entries(table.propertySchemas)) {
            if (!hasSqliteColumn(table.stagedTargetColumns, name)) table.stagedColumnTypes.set(name, sqlType(schema));
          }
          if (!hasSqliteColumn(table.stagedTargetColumns, '_airbyte_generation_id')) {
            table.stagedColumnTypes.set('_airbyte_generation_id', 'INTEGER NOT NULL DEFAULT 0');
          }
          table.writeTable = temporaryTableName(table.targetTable);
          table.stagedGenerationMerge = true;
          table.knownColumns = new Set<string>();
          createOrUpdateTable(database, table);
          ensureUniqueIndex(database, table);
        } else {
          createOrUpdateTable(database, table);
          if (table.deduplicate) ensureUniqueIndex(database, table);
        }
      }
      const hasStagedWork = streamTables.some((entry) => entry.overwrite || entry.stagedGenerationMerge);
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const table = streams.get(descriptorKey(message.record.stream, message.record.namespace));
          if (table === undefined) continue;
          const data = selectStreamFields(message.record.data, table.configured.stream.json_schema);
          ensureColumns(database, table, data);
          pending.push({ table, data });
          if (pending.length >= batchSize) flush();
        } else if (message.type === 'STATE') {
          flush();
          if (hasStagedWork) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }
      flush();
      if (hasStagedWork) {
        const swapTables = database.transaction(() => {
          for (const table of streamTables) {
            throwIfAborted(signal);
            if (table.overwrite) {
              database.prepare(`DROP TABLE IF EXISTS ${quoteIdentifier(table.targetTable)}`).run();
              database.prepare(
                `ALTER TABLE ${quoteIdentifier(table.writeTable)} RENAME TO ${quoteIdentifier(table.targetTable)}`,
              ).run();
              if (table.deduplicate) {
                database.prepare(`DROP INDEX IF EXISTS ${quoteIdentifier(primaryKeyIndexName(table.writeTable, table.primaryKey))}`).run();
                createUniqueIndex(database, table.targetTable, table.primaryKey);
              }
            } else if (table.stagedGenerationMerge) {
              mergeDeduplicatedStage(database, table);
              database.prepare(
                `DELETE FROM ${quoteIdentifier(table.targetTable)} WHERE ${quoteIdentifier('_airbyte_generation_id')} < ? OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL`,
              ).run(table.minimumGenerationId);
              database.prepare(`DROP TABLE ${quoteIdentifier(table.writeTable)}`).run();
            }
          }
        });
        swapTables();
        committedStagedWork = true;
        for (const state of deferredStates) yield state;
      }
    } finally {
      if (!committedStagedWork) {
        for (const table of streamTables) {
          if ((table.overwrite || table.stagedGenerationMerge) && tableExists(database, table.writeTable)) {
            database.prepare(`DROP TABLE IF EXISTS ${quoteIdentifier(table.writeTable)}`).run();
          }
        }
      }
      database.close();
    }
  }
}

function sourceStream(database: Database.Database, tableName: string, cursorField?: string): AirbyteStream {
  const columns = sourceTableColumns(database, tableName);
  const table = (database.pragma(`main.table_list(${quoteIdentifier(tableName)})`) as SqliteTableInfo[])
    .find((entry) => entry.schema === 'main' && entry.name === tableName);
  if (table === undefined) throw new ConfigurationError(`SQLite table ${tableName} is not available`);
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  const primaryKey = columns.filter((column) => column.pk > 0).sort((left, right) => left.pk - right.pk);
  const singleKey = primaryKey.length === 1 ? primaryKey[0] : undefined;
  // An INTEGER PRIMARY KEY aliases the rowid only when SQLite creates no primary-key index.
  let rowidKey: SqliteColumn | undefined;
  if (table.type === 'table' && table.wr === 0 && singleKey?.type.toUpperCase() === 'INTEGER') {
    const indexes = database.pragma(`index_list(${quoteIdentifier(tableName)})`) as Array<{ origin: string }>;
    if (!indexes.some((index) => index.origin === 'pk')) rowidKey = singleKey;
  }
  const isNonNullable = (column: SqliteColumn): boolean => column.notnull === 1
    || column.pk > 0 && (table.wr === 1 || table.strict === 1 || column === rowidKey);
  for (const column of columns) {
    properties[column.name] = schemaForColumn(column, !isNonNullable(column));
    if (column.notnull === 1 || column.pk > 0) required.push(column.name);
  }
  const jsonSchema: AirbyteJsonSchema = {
    type: 'object',
    properties,
    ...(required.length === 0 ? {} : { required }),
    additionalProperties: false,
  };
  return {
    name: tableName,
    json_schema: jsonSchema,
    supported_sync_modes: cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    source_defined_cursor: cursorField !== undefined,
    default_cursor_field: cursorField === undefined ? [] : [cursorField],
    source_defined_primary_key: table.type === 'table' && primaryKey.every(isNonNullable)
      ? primaryKey.map((column) => [column.name]) : [],
  };
}

function sourceCursorFields(config: JsonObject): Record<string, string> {
  const value = config.cursor_fields;
  const fields = Object.create(null) as Record<string, string>;
  if (value === undefined) return fields;
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field cursor_fields must be an object of table names to column names');
  }
  for (const [tableName, fieldName] of Object.entries(value)) {
    if (tableName.length === 0 || typeof fieldName !== 'string' || fieldName.length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map table names to non-empty column names');
    }
    fields[tableName] = fieldName;
  }
  return fields;
}

function validateSourceCursorFields(
  database: Database.Database,
  availableTables: string[],
  cursorFields: Record<string, string>,
): void {
  const tables = new Set(availableTables);
  for (const [tableName, fieldName] of Object.entries(cursorFields)) {
    if (!tables.has(tableName)) {
      throw new ConfigurationError(`SQLite cursor_fields refers to unavailable table ${tableName}`);
    }
    const column = sourceTableColumns(database, tableName).find((candidate) => candidate.name === fieldName);
    if (column === undefined) {
      throw new ConfigurationError(`SQLite cursor column ${fieldName} was not found in table ${tableName}`);
    }
    const declaredType = column.type.toUpperCase();
    if (declaredType.includes('BOOL') || declaredType.includes('BLOB')) {
      throw new ConfigurationError(`SQLite cursor ${tableName}.${fieldName} must use a text or numeric column`);
    }
  }
}

function supportedCursorValue(value: unknown, tableName: string, cursorField: string): SqliteCursor {
  if (typeof value === 'string' || typeof value === 'bigint'
    || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`SQLite cursor ${tableName}.${cursorField} must contain only non-null strings or finite numbers`);
}

function validateSkippedCursorValues(
  database: Database.Database,
  tableName: string,
  cursorField: string,
  previousCursor: SqliteCursor,
): void {
  const column = quoteIdentifier(cursorField);
  const expectedType = typeof previousCursor === 'string' ? "typeof(" + column + ") = 'text'"
    : "typeof(" + column + ") IN ('integer', 'real')";
  const invalid = database.prepare(
    `SELECT 1 FROM ${quoteIdentifier(tableName)} WHERE ${column} < ? AND (`
    + `NOT (${expectedType}) OR (typeof(${column}) = 'real' AND ${column} < -1.7976931348623157e308)) LIMIT 1`,
  ).get(previousCursor);
  if (invalid !== undefined) {
    throw new ConfigurationError(
      `SQLite cursor ${tableName}.${cursorField} contains inconsistent or non-finite values before the saved cursor. `
      + 'Choose a consistent, finite cursor and reset the stream.',
    );
  }
}

function restoreCursorValue(value: JsonValue | undefined, tableName: string, cursorField: string): SqliteCursor {
  if (isObject(value) && typeof value.sqlite_integer === 'string'
    && /^-?(?:0|[1-9]\d*)$/u.test(value.sqlite_integer)) {
    const integer = BigInt(value.sqlite_integer);
    if (integer >= -9223372036854775808n && integer <= 9223372036854775807n) return integer;
  }
  return supportedCursorValue(value, tableName, cursorField);
}

function cursorStateValue(value: SqliteCursor): JsonValue {
  if (typeof value !== 'bigint') return value;
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : { sqlite_integer: value.toString() };
}

function sourceColumnType(declaration: string) {
  const type = declaration.trim().toUpperCase();
  if (type === '' || type === 'ANY') return 'flexible';
  if (type.includes('BOOL')) return 'boolean';
  // SQLite checks these affinity markers in order, including in compound type names.
  if (type.includes('INT')) return 'integer';
  if (/CHAR|CLOB|TEXT/u.test(type)) return 'string';
  if (type.includes('BLOB')) return 'binary';
  if (/REAL|FLOA|DOUB/u.test(type)) return 'number';
  return type.includes('NUM') || /\bDECIMAL\b/u.test(type) ? 'numeric' : 'string';
}

function schemaForColumn(column: SqliteColumn, nullable: boolean): JsonObject {
  const type = sourceColumnType(column.type);
  if (type === 'flexible' || type === 'numeric') {
    return { type: ['number', 'string', ...(nullable ? ['null'] : [])] };
  }
  const types = type === 'integer' ? [type, 'string'] : [type === 'binary' ? 'string' : type];
  if (nullable) types.push('null');
  return {
    type: types.length === 1 ? types[0]! : types,
    ...(type === 'binary' ? { contentEncoding: 'base64' } : {}),
  };
}

function selectedSourceTables(config: JsonObject, allTables: string[]): string[] {
  const requested = config.table_names;
  if (requested === undefined) return allTables;
  if (!Array.isArray(requested) || !requested.every((name) => typeof name === 'string')) {
    throw new ConfigurationError('Configuration field table_names must be an array of strings');
  }
  const available = new Set(allTables);
  for (const name of requested) {
    if (!available.has(name)) throw new ConfigurationError(`SQLite table ${name} was not found`);
  }
  return requested as string[];
}

function buildDestinationTables(
  database: Database.Database,
  catalog: ConfiguredAirbyteCatalog,
): DestinationStreamTable[] {
  destinationTableNames(catalog);
  return catalog.streams.map((configured) => {
    if (configured.destination_sync_mode !== 'append'
      && configured.destination_sync_mode !== 'overwrite'
      && configured.destination_sync_mode !== 'append_dedup') {
      throw new ConfigurationError(`SQLite destination does not support ${configured.destination_sync_mode}`);
    }
    const targetTable = destinationTableName(configured);
    const deduplicate = configured.destination_sync_mode === 'append_dedup';
    const propertySchemas = schemaProperties(configured.stream.json_schema);
    const logicalColumns = new Map<string, string>();
    for (const name of Object.keys(propertySchemas)) {
      registerSqliteColumn(logicalColumns, name, configured.stream.name);
    }
    if (deduplicate && logicalColumns.has('_airbyte_generation_id')) {
      throw new ConfigurationError(`SQLite append_dedup stream ${configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    const primaryKey = deduplicate ? configuredPrimaryKey(configured, propertySchemas) : [];
    const acceptsDeletes = deduplicate && Object.hasOwn(propertySchemas, '_ab_cdc_deleted_at');
    const overwrite = configured.destination_sync_mode === 'overwrite'
      || deduplicate && configured.sync_mode === 'full_refresh';
    const generationId = nonNegativeInteger(configured.generation_id, 0, 'generation_id');
    const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 0, 'minimum_generation_id');
    if (minimumGenerationId > generationId) {
      throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
    }
    const writeTable = overwrite ? temporaryTableName(targetTable) : targetTable;
    const existing = !overwrite && tableExists(database, targetTable) ? tableColumns(database, targetTable) : [];
    const strict = existing.length > 0 && sqliteTableIsStrict(database, targetTable);
    const existingAffinities = new Map<string, 'numeric' | 'text'>();
    for (const column of existing) {
      const affinity = coerciveAffinity(column.type, strict);
      if (affinity) existingAffinities.set(sqliteIdentifierKey(column.name), affinity);
    }
    return {
      configured,
      targetTable,
      writeTable,
      overwrite,
      stagedGenerationMerge: false,
      deduplicate,
      acceptsDeletes,
      acceptsTruncate: acceptsDeletes || (deduplicate && Object.hasOwn(propertySchemas, '_ab_cdc_truncate')),
      cdcTruncated: false,
      primaryKey,
      generationId,
      minimumGenerationId,
      knownColumns: new Set(existing.map((column) => column.name)),
      existingAffinities,
      stagedTargetColumns: new Set(),
      stagedColumnTypes: new Map(),
      logicalColumns,
      propertySchemas,
    };
  });
}

function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`SQLite append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`SQLite primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const field = path[0];
    const property = Object.hasOwn(properties, field) ? properties[field] : undefined;
    if (property === undefined) {
      throw new ConfigurationError(`SQLite primary key ${field} is not present in stream ${configured.stream.name}`);
    }
    const rawType = property.type;
    const types = Array.isArray(rawType) ? rawType : [rawType];
    if (types.includes('null')) {
      throw new ConfigurationError(`SQLite primary key ${field} must not be nullable`);
    }
    if (types.includes('object') || types.includes('array')) {
      throw new ConfigurationError(`SQLite primary key ${field} must use a scalar type`);
    }
    if (keys.includes(field)) {
      throw new ConfigurationError(`SQLite primary key ${field} is listed more than once`);
    }
    keys.push(field);
  }
  return keys;
}

function ensureUniqueIndex(
  database: Database.Database,
  table: DestinationStreamTable,
  tableName = table.writeTable,
): void {
  const ensureIndex = database.transaction(() => {
    const expectedColumns = [...table.primaryKey];
    let hasExpectedIndex = false;
    const indexes = database.pragma(`index_list(${quoteIdentifier(tableName)})`) as SqliteIndex[];
    for (const index of indexes) {
      if (index.unique !== 1) continue;
      const indexColumns = database.pragma(`index_info(${quoteIdentifier(index.name)})`) as SqliteIndexColumn[];
      const columns = indexColumns.map((column) => column.name ?? '');
      if (index.partial !== 1 && JSON.stringify(columns.map(sqliteIdentifierKey))
        === JSON.stringify(expectedColumns.map(sqliteIdentifierKey))) {
        hasExpectedIndex = true;
        continue;
      }
      if (index.name.startsWith('airbyte_pk_')) {
        database.prepare(`DROP INDEX ${quoteIdentifier(index.name)}`).run();
        continue;
      }
      throw new ConfigurationError(
        `SQLite destination table ${tableName} has a unique index ${index.name} that differs from its configured primary key`,
      );
    }

    const nullPredicate = table.primaryKey.map((column) => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
    const missingKey = database.prepare(
      `SELECT 1 FROM ${quoteIdentifier(tableName)} WHERE ${nullPredicate} LIMIT 1`,
    ).get();
    if (missingKey !== undefined) {
      throw new ConfigurationError(`SQLite destination table ${tableName} contains a null primary key`);
    }
    const duplicates = database.prepare(
      `SELECT 1 FROM ${quoteIdentifier(tableName)} GROUP BY ${table.primaryKey.map(quoteIdentifier).join(', ')} HAVING COUNT(*) > 1 LIMIT 1`,
    ).get();
    if (duplicates !== undefined) {
      throw new ConfigurationError(`SQLite destination table ${tableName} contains duplicate primary keys`);
    }
    if (!hasExpectedIndex) createUniqueIndex(database, tableName, table.primaryKey);
  });
  ensureIndex.immediate();
}

function createUniqueIndex(database: Database.Database, tableName: string, primaryKey: string[]): void {
  const indexName = primaryKeyIndexName(tableName, primaryKey);
  const occupied = database.prepare(
    `SELECT 1 FROM sqlite_schema WHERE name = ? COLLATE NOCASE AND type IN ('table', 'index', 'view')`,
  ).get(indexName);
  if (occupied !== undefined) {
    throw new ConfigurationError(`SQLite destination index ${indexName} is already in use`);
  }
  database.prepare(
    `CREATE UNIQUE INDEX ${quoteIdentifier(indexName)}
     ON ${quoteIdentifier(tableName)} (${primaryKey.map(quoteIdentifier).join(', ')})`,
  ).run();
}

function primaryKeyIndexName(tableName: string, primaryKey: string[]): string {
  return `airbyte_pk_${createHash('sha256').update(JSON.stringify([tableName, primaryKey])).digest('hex').slice(0, 16)}`;
}

function hasOlderGeneration(database: Database.Database, table: DestinationStreamTable): boolean {
  if (!hasSqliteColumn(new Set(tableColumns(database, table.targetTable).map((column) => column.name)), '_airbyte_generation_id')) {
    return database.prepare(`SELECT 1 FROM ${quoteIdentifier(table.targetTable)} LIMIT 1`).get() !== undefined;
  }
  return database.prepare(
    `SELECT 1 FROM ${quoteIdentifier(table.targetTable)}
     WHERE ${quoteIdentifier('_airbyte_generation_id')} < ? OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL LIMIT 1`,
  ).get(table.minimumGenerationId) !== undefined;
}

function mergeDeduplicatedStage(database: Database.Database, table: DestinationStreamTable): void {
  const target = quoteIdentifier(table.targetTable);
  const stage = quoteIdentifier(table.writeTable);
  const existingColumns = tableColumns(database, table.targetTable);
  const strict = sqliteTableIsStrict(database, table.targetTable);
  validateFlexibleColumns(table.targetTable, existingColumns, table.propertySchemas, strict);
  const targetColumns = new Set(existingColumns.map((column) => column.name));
  for (const [name, type] of table.stagedColumnTypes) {
    if (hasSqliteColumn(targetColumns, name)) continue;
    database.prepare(`ALTER TABLE ${target} ADD COLUMN ${quoteIdentifier(name)} ${type === '' && strict ? 'ANY' : type}`).run();
    targetColumns.add(name);
  }
  ensureUniqueIndex(database, table, table.targetTable);
  if (table.cdcTruncated) {
    database.prepare(`DELETE FROM ${target}`).run();
  } else if (table.deletedKeys) {
    const keys = table.primaryKey.map(quoteIdentifier).join(', ');
    database.prepare(`DELETE FROM ${target} WHERE (${keys}) IN (SELECT ${keys} FROM ${quoteIdentifier(table.deletedKeys)})`).run();
  }

  // Leave target-only columns to their existing values or defaults.
  const columns = [...table.knownColumns].filter((name) => name === '_airbyte_generation_id'
    || table.logicalColumns.has(sqliteIdentifierKey(name)));
  const names = columns.map(quoteIdentifier).join(', ');
  const updates = columns
    .filter((column) => !table.primaryKey.includes(column))
    .map((column) => `${quoteIdentifier(column)} = excluded.${quoteIdentifier(column)}`);
  const conflict = ` ON CONFLICT (${table.primaryKey.map(quoteIdentifier).join(', ')}) DO ${updates.length > 0
    ? `UPDATE SET ${updates.join(', ')}`
    : 'NOTHING'}`;
  database.prepare(
    `INSERT INTO ${target} (${names}) SELECT ${names} FROM ${stage} WHERE 1${conflict}`,
  ).run();
}

function temporaryTableName(targetTable: string): string {
  return `${targetTable}__airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
}

function nonNegativeInteger(value: number | null | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${name} must be a non-negative safe integer`);
  }
  return resolved;
}

function createOrUpdateTable(database: Database.Database, table: DestinationStreamTable): void {
  const tableName = table.writeTable;
  const knownColumns = table.knownColumns;
  const properties = table.propertySchemas;
  const strict = sqliteTableIsStrict(database, tableName);
  const columns = Object.entries(properties).map(([name, propertySchema]) => (
    `${quoteIdentifier(name)} ${sqlType(propertySchema, strict)}`
  ));
  // An open stream may first mention a dynamic column after earlier rows have been staged.
  // Keep the original SQLite values available for those rows without applying type affinity.
  for (const name of table.stagedTargetColumns) {
    const key = sqliteIdentifierKey(name);
    if (key !== '_airbyte_generation_id' && !table.logicalColumns.has(key)) columns.push(quoteIdentifier(name));
  }
  if (columns.length === 0) columns.push(quoteIdentifier('_airbyte_payload'));
  if (table.deduplicate) {
    columns.push(`${quoteIdentifier('_airbyte_generation_id')} INTEGER NOT NULL DEFAULT 0`);
  }
  database.prepare(`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tableName)} (${columns.join(', ')})`).run();
  const existingColumns = tableColumns(database, tableName);
  validateFlexibleColumns(tableName, existingColumns, properties, strict);
  for (const column of existingColumns) knownColumns.add(column.name);
  for (const [name, propertySchema] of Object.entries(properties)) {
    if (hasSqliteColumn(knownColumns, name)) continue;
    database.prepare(
      `ALTER TABLE ${quoteIdentifier(tableName)} ADD COLUMN ${quoteIdentifier(name)} ${sqlType(propertySchema, strict)}`,
    ).run();
    knownColumns.add(name);
  }
  if (table.deduplicate && !hasSqliteColumn(knownColumns, '_airbyte_generation_id')) {
    database.prepare(
      `ALTER TABLE ${quoteIdentifier(tableName)} ADD COLUMN ${quoteIdentifier('_airbyte_generation_id')} INTEGER NOT NULL DEFAULT 0`,
    ).run();
    knownColumns.add('_airbyte_generation_id');
  }
}

function ensureColumns(database: Database.Database, table: DestinationStreamTable, data: JsonObject): void {
  const names = Object.keys(data);
  const truncate = table.acceptsTruncate && isCdcTruncate(data);
  const deleting = table.acceptsDeletes && isCdcTombstone(data);
  for (const name of names) {
    if (table.deduplicate && sqliteIdentifierKey(name) === '_airbyte_generation_id') {
      throw new ConfigurationError(`SQLite append_dedup stream ${table.configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    registerSqliteColumn(table.logicalColumns, name, table.configured.stream.name);
    if (table.existingAffinities.size && table.propertySchemas[name]?.type === undefined
      && !truncate && (!deleting || table.primaryKey.includes(name))) {
      validateDynamicValue(database, table, name, data[name]!);
    }
  }
  for (const name of names) {
    if (hasSqliteColumn(table.knownColumns, name)) continue;
    // A later row can supply a different JSON type, even after a restart.
    const type = sqlType(table.propertySchemas[name], sqliteTableIsStrict(database, table.writeTable));
    database.prepare(`ALTER TABLE ${quoteIdentifier(table.writeTable)} ADD COLUMN ${quoteIdentifier(name)} ${type}`).run();
    table.knownColumns.add(name);
    if (table.stagedGenerationMerge) table.stagedColumnTypes.set(name, type);
  }
}

function seedSqliteStage(database: Database.Database, table: DestinationStreamTable, data: JsonObject): void {
  const columns = [...table.stagedTargetColumns];
  if (columns.every((name) => Object.hasOwn(data, name) || name === '_airbyte_generation_id'
    || (name === '_ab_cdc_truncate' && table.acceptsTruncate)
    || (name === '_ab_cdc_deleted_at' && table.acceptsDeletes))) return;
  if (table.primaryKey.some((key) => getJsonProperty(data, key) == null)) return;
  const names = columns.map(quoteIdentifier).join(', ');
  const values = columns.map((name) => sqliteIdentifierKey(name) === '_airbyte_generation_id'
    ? `COALESCE(${quoteIdentifier(name)}, 0)` : quoteIdentifier(name)).join(', ');
  const predicate = table.primaryKey.map((key) => `${quoteIdentifier(key)} = ?`).join(' AND ');
  const keys = table.primaryKey.map(quoteIdentifier).join(', ');
  let live = '';
  if (table.deletedKeys) {
    const match = table.primaryKey.map((key) => `target.${quoteIdentifier(key)} = deleted.${quoteIdentifier(key)}`).join(' AND ');
    live = ` AND NOT EXISTS (SELECT 1 FROM ${quoteIdentifier(table.deletedKeys)} AS deleted WHERE ${match})`;
  }
  database.prepare(
    `INSERT INTO ${quoteIdentifier(table.writeTable)} (${names})
     SELECT ${values} FROM ${quoteIdentifier(table.targetTable)} AS target WHERE ${predicate}${live}
     ON CONFLICT (${keys}) DO NOTHING`,
  ).run(...table.primaryKey.map((key) => sqliteValue(getJsonProperty(data, key) ?? null)));
}

function insertRecord(database: Database.Database, table: DestinationStreamTable, data: JsonObject): void {
  const entries = Object.entries(data);
  const columns = entries.length === 0 ? ['_airbyte_payload'] : entries.map(([name]) => name);
  const values = entries.length === 0
    ? [JSON.stringify(data)]
    : entries.map(([name, value]) => {
      const schema = table.propertySchemas[name];
      if (schema?.type === undefined || isFlexibleScalarSchema(schema)) {
        if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
        if (typeof value === 'boolean') return value ? 1n : 0n;
      }
      return sqliteValue(value);
    });
  if (table.deduplicate) {
    for (const key of table.primaryKey) {
      if (!Object.hasOwn(data, key) || data[key] === null) {
        throw new ConfigurationError(`SQLite append_dedup record is missing primary key ${key}`);
      }
    }
    columns.push('_airbyte_generation_id');
    values.push(table.generationId);
  }
  const placeholders = columns.map(() => '?').join(', ');
  const names = columns.map(quoteIdentifier).join(', ');
  const updates = columns
    .filter((column) => !table.primaryKey.includes(column))
    .map((column) => `${quoteIdentifier(column)} = excluded.${quoteIdentifier(column)}`);
  const conflict = table.deduplicate
    ? ` ON CONFLICT (${table.primaryKey.map(quoteIdentifier).join(', ')}) DO ${updates.length > 0
      ? `UPDATE SET ${updates.join(', ')}`
      : 'NOTHING'}`
    : '';
  database.prepare(
    `INSERT INTO ${quoteIdentifier(table.writeTable)} (${names}) VALUES (${placeholders})${conflict}`,
  ).run(...values);
}

function deleteDeduplicatedRecord(database: Database.Database, table: DestinationStreamTable, data: JsonObject): void {
  for (const key of table.primaryKey) {
    if (!Object.hasOwn(data, key) || data[key] === null) {
      throw new ConfigurationError(`SQLite CDC delete record is missing primary key ${key}`);
    }
  }
  const values = table.primaryKey.map((key) => sqliteValue(data[key] ?? null));
  const predicate = table.primaryKey.map((key) => `${quoteIdentifier(key)} = ?`).join(' AND ');
  database.prepare(`DELETE FROM ${quoteIdentifier(table.writeTable)} WHERE ${predicate}`).run(...values);
  if (!table.stagedGenerationMerge || table.cdcTruncated) return;

  // A reinsert must start fresh even when the old row has columns absent from this refresh.
  // Keep just the deleted keys until publication, scoped to this connection.
  if (!table.deletedKeys) {
    table.deletedKeys = table.writeTable + '_deletes';
    const columns = table.primaryKey.map((key) => `${quoteIdentifier(key)} ${sqlType(table.propertySchemas[key]!)}`);
    const keys = table.primaryKey.map(quoteIdentifier).join(', ');
    database.prepare(
      `CREATE TEMP TABLE ${quoteIdentifier(table.deletedKeys)} (${columns.join(', ')}, PRIMARY KEY (${keys})) WITHOUT ROWID`,
    ).run();
  }
  database.prepare(
    `INSERT INTO ${quoteIdentifier(table.deletedKeys)} VALUES (${values.map(() => '?').join(', ')}) ON CONFLICT DO NOTHING`,
  ).run(...values);
}

function isCdcTombstone(data: JsonObject): boolean {
  return data._ab_cdc_deleted_at !== undefined && data._ab_cdc_deleted_at !== null;
}

function isCdcTruncate(data: JsonObject): boolean {
  return data._ab_cdc_truncate === true;
}

function selectStreamFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}

function coerciveAffinity(declaration: string, strict: boolean): 'numeric' | 'text' | undefined {
  const type = declaration.trim().toUpperCase();
  if (type === '' || (strict && type === 'ANY')) return undefined;
  if (type.includes('INT')) return 'numeric';
  if (/CHAR|CLOB|TEXT/u.test(type)) return 'text';
  return type.includes('BLOB') ? undefined : 'numeric';
}

function validateDynamicValue(
  database: Database.Database, table: DestinationStreamTable, name: string, value: JsonValue,
): void {
  const affinity = table.existingAffinities.get(sqliteIdentifierKey(name));
  let coerced = affinity === 'text' && (typeof value === 'number' || typeof value === 'boolean');
  if (affinity === 'numeric' && typeof value === 'string') {
    // CAST gives the comparison numeric affinity. SQLite sorts all remaining
    // text above every number, including positive infinity.
    table.numericText ??= database.prepare<[string, number]>('SELECT ? <= CAST(? AS NUMERIC)').pluck();
    coerced = table.numericText.get(value, Infinity) === 1;
  }
  if (coerced) {
    throw new ConfigurationError(
      `SQLite column ${table.targetTable}.${name} would change the value type. Use an untyped column or STRICT ANY, or run a full refresh with overwrite.`,
    );
  }
}

function sqlType(schema: JsonObject | undefined, strict = false): string {
  // An untyped column and STRICT ANY both preserve numbers and text without affinity conversion.
  if (schema?.type === undefined || isFlexibleScalarSchema(schema)) return strict ? 'ANY' : '';
  const rawType = schema.type;
  const types = Array.isArray(rawType) ? rawType.filter((type) => type !== 'null') : [rawType];
  const type = types[0];
  if (type === 'boolean') return 'BOOLEAN';
  if (type === 'integer') return 'INTEGER';
  if (type === 'number') return 'REAL';
  return 'TEXT';
}

function isFlexibleScalarSchema(schema: JsonObject): boolean {
  const types = schema.type;
  return Array.isArray(types) && types.includes('number') && types.includes('string')
    && types.every((type) => type === 'number' || type === 'integer' || type === 'string' || type === 'null');
}

function validateFlexibleColumns(
  tableName: string,
  columns: SqliteColumn[],
  schemas: Record<string, JsonObject>,
  strict: boolean,
): void {
  const byName = new Map(columns.map((column) => [sqliteIdentifierKey(column.name), column]));
  for (const [name, schema] of Object.entries(schemas)) {
    if (!isFlexibleScalarSchema(schema)) continue;
    const column = byName.get(sqliteIdentifierKey(name));
    if (column === undefined) continue;
    const preservesValues = strict ? column.type.trim().toUpperCase() === 'ANY' : !coerciveAffinity(column.type, strict);
    if (!preservesValues) {
      throw new ConfigurationError(`SQLite column ${tableName}.${name} needs an untyped column or STRICT ANY to preserve numbers and text`);
    }
  }
}

function sqliteValue(value: JsonValue): string | number | bigint | Buffer | null {
  if (value === null) return null;
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (typeof value === 'string' || typeof value === 'number') return value;
  return JSON.stringify(value);
}

function sqliteValueToJson(value: unknown, declaredType?: string): JsonValue {
  if (value === null || typeof value === 'string') return value;
  if (typeof value === 'bigint') {
    if (declaredType?.toUpperCase().includes('BOOL') && (value === 0n || value === 1n)) return value === 1n;
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value.toString();
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('SQLite returned a non-finite number');
    if (declaredType?.toUpperCase().includes('BOOL') && (value === 0 || value === 1)) return value === 1;
    return value;
  }
  if (Buffer.isBuffer(value)) return value.toString('base64');
  throw new ConfigurationError('SQLite returned a value that cannot be represented as JSON');
}

function tableColumns(database: Database.Database, tableName: string): SqliteColumn[] {
  return database.pragma(`table_info(${quoteIdentifier(tableName)})`) as SqliteColumn[];
}

function sqliteTableIsStrict(database: Database.Database, tableName: string): boolean {
  const tables = database.pragma(`main.table_list(${quoteIdentifier(tableName)})`) as SqliteTableInfo[];
  return tables.some((table) => table.schema === 'main'
    && sqliteIdentifierKey(table.name) === sqliteIdentifierKey(tableName) && table.strict === 1);
}

function sourceTableColumns(database: Database.Database, tableName: string): SqliteColumn[] {
  const columns = database.pragma(`table_xinfo(${quoteIdentifier(tableName)})`) as Array<SqliteColumn & { hidden: number }>;
  // SELECT * includes generated columns and omits hidden virtual-table columns.
  return columns.filter((column) => column.hidden !== 1);
}

function listTables(database: Database.Database): string[] {
  const rows = database.prepare(
    "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type IN ('table', 'virtual') " +
    "AND substr(name, 1, 7) != 'sqlite_' ORDER BY name",
  ).all() as Array<{ name: string }>;
  return rows.map((row) => row.name);
}

function tableExists(database: Database.Database, tableName: string): boolean {
  const row = database.prepare(
    "SELECT 1 AS found FROM sqlite_schema WHERE type = 'table' AND name = ? COLLATE NOCASE LIMIT 1",
  ).get(tableName);
  return row !== undefined;
}

function destinationTableName(configured: ConfiguredAirbyteStream): string {
  if (configured.destination_object_name !== undefined) return configured.destination_object_name;
  const namespace = configured.stream.namespace;
  return namespace ? `${namespace}__${configured.stream.name}` : configured.stream.name;
}

function destinationTableNames(catalog: ConfiguredAirbyteCatalog): string[] {
  const seen = new Set<string>();
  return catalog.streams.map((stream) => {
    const name = destinationTableName(stream);
    const key = sqliteIdentifierKey(name);
    if (name.length === 0 || key.startsWith('sqlite_')) {
      throw new ConfigurationError(`SQLite destination table name ${name} is reserved or empty`);
    }
    if (seen.has(key)) throw new ConfigurationError(`Multiple configured streams target SQLite table ${name}`);
    seen.add(key);
    return name;
  });
}

function sqliteIdentifierKey(name: string): string {
  return name.replace(/[A-Z]/gu, (letter) => letter.toLowerCase());
}

function hasSqliteColumn(columns: Set<string>, name: string): boolean {
  if (columns.has(name)) return true;
  const key = sqliteIdentifierKey(name);
  return [...columns].some((column) => sqliteIdentifierKey(column) === key);
}

function registerSqliteColumn(columns: Map<string, string>, name: string, stream: string): void {
  const key = sqliteIdentifierKey(name);
  const previous = columns.get(key);
  if (previous !== undefined && previous !== name) {
    throw new ConfigurationError(`SQLite stream ${stream} has conflicting columns ${previous} and ${name}`);
  }
  columns.set(key, name);
}

function openSourceDatabase(path: string): Database.Database {
  return new Database(path, { readonly: true, fileMustExist: true });
}

async function openDestinationDatabase(path: string): Promise<Database.Database> {
  await mkdir(dirname(resolve(path)), { recursive: true });
  return new Database(path);
}

function sqliteFilePath(config: JsonObject): string {
  const path = requiredString(config, 'path');
  if (path === ':memory:') {
    throw new ConfigurationError('SQLite connectors require a persistent database file');
  }
  return path;
}

function quoteIdentifier(value: string): string {
  if (value.length === 0) throw new ConfigurationError('SQLite identifiers must not be empty');
  return `"${value.replaceAll('"', '""')}"`;
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function positiveInteger(value: JsonValue | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 1) {
    throw new ConfigurationError(`Configuration field ${name} must be a positive integer`);
  }
  return resolved;
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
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
