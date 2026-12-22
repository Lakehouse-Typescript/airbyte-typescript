import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomBytes } from 'node:crypto';
import oracledb from 'oracledb';
import type { BindDefinition, BindParameter, Connection, ResultSet } from 'oracledb';
import { ConfigurationError } from '../core/errors.js';
import { reportCleanupWarning } from '../core/cleanup-warning.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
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
import { openSshDatabaseTunnel, sshDatabaseTunnelSpecification } from './ssh-database-tunnel.js';
import type { SshDatabaseTunnel } from './ssh-database-tunnel.js';

interface OracleRelation {
  owner: string;
  name: string;
  kind: 'TABLE' | 'VIEW';
}

interface OracleColumn {
  column_name: string;
  data_type: string;
  data_length: number;
  data_precision: number | null;
  data_scale: number | null;
  nullable: 'Y' | 'N';
  ordinal_position: number;
}

interface OracleClient {
  connection: Connection;
  tunnel?: SshDatabaseTunnel;
  removeAbortListener?: () => void;
}

interface OracleDestinationTable {
  configured: ConfiguredAirbyteStream;
  schema: string;
  targetTable: string;
  writeTable: string;
  overwrite: boolean;
  deduplicate: boolean;
  cdc: boolean;
  primaryKey: string[];
  generationId: number;
  minimumGenerationId: number;
  targetExists: boolean;
  createdWriteTable: boolean;
  propertySchemas: Record<string, JsonObject>;
  targetColumns: Map<string, OracleStorageColumn>;
}

interface OracleStorageColumn {
  column_name: string;
  data_type: string;
  data_precision: number | null;
  data_scale: number | null;
}

interface PendingRecord {
  table: OracleDestinationTable;
  data: JsonObject;
}

interface OracleEncryption {
  protocol: 'TCP' | 'TCPS';
  walletLocation?: string;
  walletPassword?: string;
  sslServerCertDN?: string;
}

const connectionProperties: Record<string, JsonObject> = {
  host: { type: 'string', minLength: 1, description: 'Oracle Database hostname.' },
  port: { type: 'integer', minimum: 1, maximum: 65535, default: 1521 },
  username: { type: 'string', minLength: 1 },
  password: { type: 'string', airbyte_secret: true },
  encryption: {
    type: 'object',
    description: 'Choose unencrypted transport or TLS with an Oracle wallet.',
    oneOf: [
      {
        type: 'object',
        title: 'Unencrypted',
        required: ['encryption_method'],
        properties: { encryption_method: { type: 'string', enum: ['unencrypted'] } },
        additionalProperties: false,
      },
      {
        type: 'object',
        title: 'TLS with Wallet',
        required: ['encryption_method', 'wallet_location'],
        properties: {
          encryption_method: { type: 'string', enum: ['tls_wallet'] },
          wallet_location: { type: 'string', minLength: 1, description: 'Directory containing the PEM ewallet.pem file.' },
          wallet_password: { type: 'string', airbyte_secret: true },
          ssl_server_cert_dn: { type: 'string', minLength: 1, description: 'Optional expected server certificate distinguished name.' },
        },
        additionalProperties: false,
      },
    ],
  },
  connection_data: {
    type: 'object',
    oneOf: [
      {
        type: 'object',
        title: 'Service Name',
        required: ['service_name'],
        properties: { service_name: { type: 'string', minLength: 1 } },
        additionalProperties: true,
      },
      {
        type: 'object',
        title: 'SID',
        required: ['sid'],
        properties: { sid: { type: 'string', minLength: 1 } },
        additionalProperties: true,
      },
    ],
    description: 'Oracle service name or system identifier (SID).',
  },
  sid: { type: 'string', minLength: 1, description: 'Oracle system identifier (SID).' },
  service_name: { type: 'string', minLength: 1, description: 'Oracle service name.' },
  connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
  tunnel_method: sshDatabaseTunnelSpecification,
};

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['host', 'username', 'encryption'],
    oneOf: [
      { required: ['connection_data'] },
      { required: ['sid'] },
      { required: ['service_name'] },
    ],
    additionalProperties: false,
    properties: {
      ...connectionProperties,
      schemas: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Schemas to discover. By default, the username schema is used.',
      },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Qualified stream names in schema.table form.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Incremental cursor column for each qualified stream name.',
      },
      fetch_size: { type: 'integer', minimum: 1, default: 500 },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['host', 'username', 'encryption'],
    oneOf: [
      { required: ['connection_data'] },
      { required: ['sid'] },
      { required: ['service_name'] },
    ],
    additionalProperties: false,
    properties: {
      ...connectionProperties,
      schema: { type: 'string', minLength: 1, description: 'Default destination schema.' },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class OracleSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: OracleClient | undefined;
    try {
      client = await connectOracle(config, signal);
      await client.connection.execute('SELECT 1 AS connected FROM dual');
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'Oracle source connection could not be established',
      };
    } finally {
      await closeOracle(client);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const client = await connectOracle(config, signal);
    try {
      const relations = await listRelations(client.connection, config, signal);
      const selected = selectedSourceRelations(config, relations);
      const cursorFields = sourceCursorFields(config, relations);
      for (const relation of relations) {
        const streamName = qualifiedRelationName(relation);
        const fieldName = cursorFields.get(relationKey(relation));
        if (fieldName === undefined) continue;
        const column = findOracleColumn(await listColumns(client.connection, relation, signal), fieldName, streamName);
        if (column === undefined) {
          throw new ConfigurationError(`Oracle cursor column ${fieldName} was not found in ${streamName}`);
        }
        validateCursorColumn(column, streamName, fieldName);
      }
      const streams: AirbyteStream[] = [];
      for (const relation of selected) {
        throwIfAborted(signal);
        streams.push(await sourceStream(
          client.connection,
          relation,
          cursorFields.get(relationKey(relation)),
          signal,
        ));
      }
      return { streams };
    } finally {
      await closeOracle(client);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const client = await connectOracle(config, signal);
    try {
      const relations = await listRelations(client.connection, config, signal);
      const cursorFields = sourceCursorFields(config, relations);
      const stateManager = new ConnectorStateManager(state ?? []);
      const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
      const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');
      let numericSessionConfigured = false;
      let calendarSessionConfigured = false;
      let timeZoneSessionConfigured = false;

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const qualifiedName = configured.stream.namespace == null
          ? configured.stream.name : `${configured.stream.namespace}.${configured.stream.name}`;
        const relation = findOracleRelation(relations, configured.stream.name, configured.stream.namespace);
        if (relation === undefined) {
          throw new ConfigurationError(`Oracle stream ${qualifiedName} is not available`);
        }
        const streamKey = qualifiedRelationName(relation);
        const requestedCursorField = cursorFields.get(relationKey(relation))
          ?? configured.cursor_field?.[0]
          ?? configured.stream.default_cursor_field?.[0];
        if (configured.sync_mode === 'incremental' && requestedCursorField === undefined) {
          throw new ConfigurationError(`Oracle stream ${streamKey} requires a cursor_fields entry for incremental syncs`);
        }
        const columns = await listColumns(client.connection, relation, signal);
        const cursorColumn = requestedCursorField === undefined
          ? undefined
          : findOracleColumn(columns, requestedCursorField, streamKey);
        if (requestedCursorField !== undefined && cursorColumn === undefined) {
          throw new ConfigurationError(`Oracle cursor column ${requestedCursorField} was not found in ${streamKey}`);
        }
        if (configured.sync_mode === 'incremental' && configured.cursor_field !== undefined) {
          const configuredColumn = configured.cursor_field.length === 1 && configured.cursor_field[0] !== undefined
            ? findOracleColumn(columns, configured.cursor_field[0], streamKey) : undefined;
          if (configuredColumn === undefined || configuredColumn !== cursorColumn) {
            throw new ConfigurationError(`Oracle stream ${streamKey} must use its configured cursor field ${requestedCursorField}`);
          }
        }
        const cursorField = cursorColumn?.column_name ?? requestedCursorField;
        if (cursorColumn !== undefined && cursorField !== undefined) validateCursorColumn(cursorColumn, streamKey, cursorField);

        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.owner)
          : {};
        const exactTimestamp = configured.sync_mode === 'incremental' && cursorColumn !== undefined
          && isDateType(cursorColumn.data_type);
        const exactNumeric = configured.sync_mode === 'incremental' && cursorColumn !== undefined
          && isNumericType(cursorColumn.data_type);
        const exactCursor = exactTimestamp || exactNumeric;
        const dateColumns = columns.filter((column) => isDateType(column.data_type));
        if (dateColumns.length > 0 && !calendarSessionConfigured) {
          await client.connection.execute("ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'");
          calendarSessionConfigured = true;
        }
        if (dateColumns.some((column) => column.data_type.toUpperCase().includes('LOCAL TIME ZONE'))
          && !timeZoneSessionConfigured) {
          await client.connection.execute("ALTER SESSION SET TIME_ZONE = '+00:00'");
          timeZoneSessionConfigured = true;
        }
        if ((exactNumeric || columns.some((column) => ['NUMBER', 'FLOAT'].includes(column.data_type.toUpperCase())))
          && !numericSessionConfigured) {
          await client.connection.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
          numericSessionConfigured = true;
        }
        const formatKey = cursorField === undefined ? undefined : oracleCursorFormatKey(cursorField);
        let previousCursor: JsonValue | undefined;
        const savedCursorField = cursorField === undefined ? undefined
          : findOracleIdentifier(Object.keys(streamState), cursorField, (name) => name, `cursor state for ${streamKey}`);
        if (exactCursor && formatKey !== undefined && getJsonProperty(streamState, formatKey) !== cursorField) {
          if (savedCursorField !== undefined) delete streamState[savedCursorField];
          delete streamState[formatKey];
        } else if (configured.sync_mode === 'incremental' && cursorField !== undefined && savedCursorField !== undefined) {
          previousCursor = supportedCursorValue(streamState[savedCursorField], streamKey, cursorField);
        }
        const selectedCursorColumn = cursorColumn?.column_name;
        const cursorAlias = exactTimestamp ? oracleCursorAlias(columns) : undefined;
        const dateAliases = new Set(columns.map((column) => column.column_name));
        const dateProjections = dateColumns.map((column) => ({
          column,
          alias: column.column_name === cursorField && cursorAlias !== undefined
            ? cursorAlias : oracleDateAlias(dateAliases),
        }));
        const cursorReference = selectedCursorColumn === undefined ? undefined
          : `${dateProjections.length > 0 ? 'ab_source.' : ''}${quoteIdentifier(selectedCursorColumn)}`;
        const predicate = configured.sync_mode === 'incremental'
          && previousCursor !== undefined
          && cursorReference !== undefined
          ? ` WHERE (${cursorReference} >= ${exactTimestamp ? oracleTimestampBind(cursorColumn!) : exactNumeric ? oracleNumericBind(cursorColumn!) : ':cursor_value'} OR ${cursorReference} IS NULL)`
          : '';
        const order = configured.sync_mode === 'incremental' && cursorReference !== undefined
          ? ` ORDER BY ${cursorReference} ASC NULLS FIRST`
          : '';
        const binds: Record<string, BindParameter> = {};
        if (predicate !== '') {
          const dataType = (cursorColumn as OracleColumn).data_type.toUpperCase();
          if (exactNumeric) {
            if (typeof previousCursor !== 'string' || !isOracleNumericCursor(previousCursor)) {
              throw new ConfigurationError(`Saved Oracle cursor ${streamKey}.${cursorField} must be an exact numeric string`);
            }
            binds.cursor_value = { val: previousCursor, type: oracledb.DB_TYPE_VARCHAR };
          } else if (exactTimestamp) {
            if (typeof previousCursor !== 'string' || !isOracleTimestampCursor(previousCursor)) {
              throw new ConfigurationError(`Saved Oracle cursor ${streamKey}.${cursorField} must use an exact UTC timestamp`);
            }
            binds.cursor_value = { val: previousCursor, type: oracledb.DB_TYPE_VARCHAR };
          } else if (isDateType(dataType)) {
            const date = new Date(String(previousCursor));
            if (!Number.isFinite(date.getTime())) {
              throw new ConfigurationError(`Saved Oracle cursor ${streamKey}.${cursorField} must be a valid date-time`);
            }
            binds.cursor_value = { val: date, type: oracledb.DB_TYPE_DATE };
          } else {
            binds.cursor_value = { val: previousCursor, type: oracledb.DB_TYPE_VARCHAR };
          }
        }
        const table = qualifiedIdentifier({ schema: relation.owner, name: relation.name });
        const selection = dateProjections.length === 0 ? `SELECT * FROM ${table}`
          : `SELECT ab_source.*, ${dateProjections.map(({ column, alias }) => (
            `${oracleTimestampProjection(`ab_source.${quoteIdentifier(column.column_name)}`, column)} AS ${quoteIdentifier(alias)}`
          )).join(', ')} FROM ${table} ab_source`;
        const sql = `${selection}${predicate}${order}`;
        const readOptions: oracledb.ExecuteOptions = {
          resultSet: true,
          outFormat: oracledb.OUT_FORMAT_OBJECT,
          fetchArraySize: fetchSize,
          fetchTypeHandler: oracleFetchTypeHandler,
        };
        const result = await client.connection.execute(sql, binds as oracledb.BindParameters, readOptions);
        const resultSet = result.resultSet as ResultSet<Record<string, unknown>> | undefined;
        if (resultSet === undefined) throw new ConfigurationError(`Oracle did not open a result set for ${streamKey}`);
        let recordCount = 0;
        let recordsSinceCheckpoint = 0;
        let latestCursor = previousCursor;
        try {
          for (;;) {
            throwIfAborted(signal);
            const rows = await resultSet.getRows(fetchSize);
            if (rows.length === 0) break;
            for (const row of rows) {
              throwIfAborted(signal);
              const data = oracleRowToJson(row, columns);
              if (exactNumeric && cursorField !== undefined) {
                const value = row[cursorField];
                const binary = cursorColumn?.data_type.toUpperCase().startsWith('BINARY_') === true;
                const numeric = typeof value === 'string' ? value.trim()
                  : binary && typeof value === 'number' && Number.isFinite(value) ? String(value) : undefined;
                if (value != null && (numeric === undefined || !isOracleNumericCursor(numeric))) {
                  throw new ConfigurationError(`Oracle cursor ${streamKey}.${cursorField} must be a finite numeric string`);
                }
                setJsonProperty(data, cursorField, numeric ?? null);
              }
              for (const { column, alias } of dateProjections) {
                if (!Object.hasOwn(row, alias)) {
                  throw new ConfigurationError(`Oracle did not return the exact timestamp for ${streamKey}.${column.column_name}`);
                }
                delete data[alias];
                const exact = row[alias];
                if (exact != null && (typeof exact !== 'string' || !isOracleTimestampCursor(exact))) {
                  throw new ConfigurationError(`Oracle timestamp ${streamKey}.${column.column_name} must use a supported UTC timestamp`);
                }
                setJsonProperty(data, column.column_name, exact == null ? null : exact as string);
              }
              if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
                const cursorName = cursorColumn?.column_name ?? cursorField;
                const cursor = supportedCursorValue(getJsonProperty(data, cursorName), streamKey, cursorField);
                if (latestCursor !== undefined && typeof cursor !== typeof latestCursor) {
                  throw new ConfigurationError(`Oracle cursor ${streamKey}.${cursorField} must use one consistent type`);
                }
                latestCursor = cursor;
                setJsonProperty(streamState, cursorField, latestCursor);
                if (exactCursor && formatKey !== undefined) setJsonProperty(streamState, formatKey, cursorField);
              }
              yield {
                type: 'RECORD',
                record: {
                  stream: relation.name,
                  namespace: relation.owner,
                  data,
                  emitted_at: Date.now(),
                },
              };
              recordCount += 1;
              recordsSinceCheckpoint += 1;
              if (configured.sync_mode === 'incremental' && recordsSinceCheckpoint >= checkpointInterval) {
                stateManager.setStreamState(relation.name, relation.owner, streamState);
                yield stateManager.createStreamStateMessage(relation.name, relation.owner);
                recordsSinceCheckpoint = 0;
              }
            }
          }
        } finally {
          await resultSet.close();
        }
        if (configured.sync_mode === 'incremental') {
          if (cursorField !== undefined && latestCursor !== undefined) {
            setJsonProperty(streamState, cursorField, latestCursor);
            if (exactCursor && formatKey !== undefined) setJsonProperty(streamState, formatKey, cursorField);
          }
          stateManager.setStreamState(relation.name, relation.owner, streamState);
        }
        yield stateEnvelope({
          type: 'STREAM',
          stream: {
            stream_descriptor: { name: relation.name, namespace: relation.owner },
            stream_state: structuredClone(streamState),
          },
          sourceStats: { recordCount },
        });
      }
    } finally {
      await closeOracle(client);
    }
  }
}

export class OracleDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = destinationTarget(config, stream);
    return JSON.stringify([target.schema, target.name]);
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: OracleClient | undefined;
    try {
      client = await connectOracle(config, signal);
      await client.connection.execute('SELECT 1 AS connected FROM dual');
      return { status: 'SUCCEEDED' };
    } catch {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: 'Oracle destination connection could not be established' };
    } finally {
      await closeOracle(client);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const targets = destinationTargets(config, catalog);
    const client = await connectOracle(config, signal);
    try {
      for (const target of targets) {
        throwIfAborted(signal);
        if (await destinationTableExists(client.connection, target.schema, target.name)) {
          await client.connection.execute(`DELETE FROM ${qualifiedIdentifier(target)}`);
        }
      }
      await client.connection.commit();
    } finally {
      await closeOracle(client);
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
    const batchSize = positiveInteger(config.write_batch_size, 500, 'write_batch_size');
    const targets = destinationTargets(config, catalog);
    const client = await connectOracle(config, signal);
    const pending: PendingRecord[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const onCleanupWarning = onMessage === undefined ? undefined
      : (message: string) => onMessage({ type: 'LOG', log: { level: 'WARN', message } });
    let tables: OracleDestinationTable[] = [];
    let overwriteCommitted = false;
    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      const entries = pending.splice(0, pending.length);
      const groups = new Map<OracleDestinationTable, PendingRecord[]>();
      for (const entry of entries) {
        const group = groups.get(entry.table) ?? [];
        group.push(entry);
        groups.set(entry.table, group);
      }
      try {
        for (const [table, group] of groups) {
          throwIfAborted(signal);
          await writeOracleBatch(client.connection, table, group);
        }
        await client.connection.commit();
      } catch (error) {
        await client.connection.rollback().catch(() => undefined);
        throw error;
      }
    };

    try {
      tables = await buildDestinationTables(client.connection, targets, signal);
      const schemas = tables.flatMap((table) => Object.values(table.propertySchemas));
      if (schemas.some((schema) => isOracleDecimalSchema(schema)) || tables.some((table) => table.deduplicate)) {
        await client.connection.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
      }
      if (schemas.some((schema) => isOracleTimestampSchema(schema))) {
        await client.connection.execute("ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'");
      }
      const byStream = new Map(tables.map((table) => [
        descriptorKey(table.configured.stream.name, table.configured.stream.namespace),
        table,
      ]));
      for (const table of tables) {
        throwIfAborted(signal);
        if (table.overwrite || !table.targetExists) {
          await createDestinationTable(client.connection, table, table.writeTable);
          table.createdWriteTable = table.overwrite;
        } else {
          await ensureDestinationColumns(
            client.connection,
            table.schema,
            table.targetTable,
            table.propertySchemas,
            table.deduplicate,
            table.primaryKey,
          );
        }
        if (table.deduplicate && !table.overwrite) {
          await ensureUniqueKey(client.connection, table.schema, table.writeTable, table.primaryKey, signal);
        }
      }
      const deferStates = tables.some((table) => table.overwrite
        || table.deduplicate && table.minimumGenerationId > 0);

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const table = byStream.get(descriptorKey(message.record.stream, message.record.namespace));
          if (table === undefined) continue;
          const data = selectStreamFields(message.record.data, table.configured.stream.json_schema);
          if (Object.keys(table.propertySchemas).length === 1 && Object.hasOwn(table.propertySchemas, '_AIRBYTE_PAYLOAD')) {
            data._AIRBYTE_PAYLOAD = JSON.stringify(data);
          }
          if (table.deduplicate && table.cdc && isCdcTruncate(data)) {
            await flush();
            await truncateDeduplicatedTable(client.connection, table);
            continue;
          }
          if (table.deduplicate && table.cdc && isCdcTombstone(data)) {
            validateDestinationPrecision(table, data, table.primaryKey);
            await flush();
            await deleteDeduplicatedRecord(client.connection, table, data);
            continue;
          }
          validateDestinationPrecision(table, data);
          pending.push({ table, data });
          if (pending.length >= batchSize) await flush();
        } else if (message.type === 'STATE') {
          await flush();
          if (deferStates) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }
      await flush();
      await publishStagedTables(client.connection, tables, signal, onCleanupWarning);
      if (deferStates) {
        overwriteCommitted = true;
        for (const state of deferredStates) yield state;
      }
    } finally {
      if (!overwriteCommitted) {
        for (const table of tables) {
          if (!table.createdWriteTable || !table.overwrite) continue;
          await discardOracleStage(client.connection, table, onCleanupWarning);
        }
      }
      await closeOracle(client);
    }
  }
}

async function writeOracleBatch(
  connection: Connection,
  table: OracleDestinationTable,
  records: PendingRecord[],
): Promise<void> {
  const columns = destinationColumnNames(table);
  const bindRows = records.map(({ data }) => {
    if (table.deduplicate) {
      for (const key of table.primaryKey) {
        if (!Object.hasOwn(data, key) || data[key] === null) {
          throw new ConfigurationError(`Oracle append_dedup record is missing primary key ${key}`);
        }
      }
    }
    return Object.fromEntries(columns.map((name, index) => [
      `c${index}`,
      table.deduplicate && name === '_AIRBYTE_GENERATION_ID'
        ? String(table.generationId)
        : oracleDestinationValue(getJsonProperty(data, name) ?? null, table.propertySchemas[name] ?? {}),
    ]));
  });
  const bindDefs = Object.fromEntries(columns.map((name, index) => {
    const schema = table.deduplicate && name === '_AIRBYTE_GENERATION_ID' ? { type: 'integer' } : table.propertySchemas[name] ?? {};
    const values = bindRows.map((row) => row[`c${index}`]);
    return [`c${index}`, oracleBindDefinition(schema, values, table.primaryKey.includes(name))];
  })) as Record<string, BindDefinition>;
  const target = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
  const quotedColumns = columns.map(quoteIdentifier).join(', ');
  const expressions = columns.map((name, index) => oracleBindExpression(
    table.deduplicate && name === '_AIRBYTE_GENERATION_ID' ? { type: 'integer' } : table.propertySchemas[name] ?? {}, `c${index}`,
  ));
  const placeholders = expressions.join(', ');
  let sql = `INSERT INTO ${target} (${quotedColumns}) VALUES (${placeholders})`;
  if (table.deduplicate) {
    const projection = columns.map((name, index) => `${expressions[index]} ${quoteIdentifier(name)}`).join(', ');
    const match = table.primaryKey
      .map((name) => `target.${quoteIdentifier(name)} = source.${quoteIdentifier(name)}`)
      .join(' AND ');
    const updates = columns
      .filter((name) => !table.primaryKey.includes(name))
      .map((name) => `target.${quoteIdentifier(name)} = source.${quoteIdentifier(name)}`);
    const insertValues = columns.map((name) => `source.${quoteIdentifier(name)}`).join(', ');
    sql = `MERGE INTO ${target} target
      USING (SELECT ${projection} FROM dual) source
      ON (${match})
      WHEN MATCHED THEN UPDATE SET ${updates.join(', ')}
      WHEN NOT MATCHED THEN INSERT (${quotedColumns}) VALUES (${insertValues})`;
  }
  await connection.executeMany(sql, bindRows, { bindDefs, autoCommit: false });
}

function destinationColumnNames(table: OracleDestinationTable): string[] {
  return [
    ...Object.keys(table.propertySchemas),
    ...(table.deduplicate ? ['_AIRBYTE_GENERATION_ID'] : []),
  ];
}

function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`Oracle append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`Oracle primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const field = path[0];
    const property = properties[field];
    if (property === undefined) {
      throw new ConfigurationError(`Oracle primary key ${field} is not present in stream ${configured.stream.name}`);
    }
    const rawType = property.type;
    if (Array.isArray(rawType) && rawType.includes('null')) {
      throw new ConfigurationError(`Oracle primary key ${field} must not be nullable`);
    }
    const type = schemaType(property);
    if (!['integer', 'number', 'string', 'boolean'].includes(type ?? '')
      || property.contentEncoding === 'base64'
      || type === 'string' && property.format !== 'date' && property.format !== 'date-time'
        && property.format !== 'uuid' && !validOracleKeyLength(property.maxLength)) {
      throw new ConfigurationError(`Oracle primary key ${field} must use a supported scalar type and a bounded string length`);
    }
    if (keys.includes(field)) {
      throw new ConfigurationError(`Oracle primary key ${field} is listed more than once`);
    }
    keys.push(field);
  }
  return keys;
}

function validOracleKeyLength(value: JsonValue | undefined): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 && value <= 4000;
}

async function ensureUniqueKey(
  connection: Connection,
  schema: string,
  tableName: string,
  primaryKey: string[],
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const rows = await queryRows<{ index_name: string; column_name: string }>(connection, `
    SELECT idx.index_name, indcol.column_name
    FROM all_indexes idx
    JOIN all_ind_columns indcol
      ON indcol.index_owner = idx.owner
     AND indcol.index_name = idx.index_name
     AND indcol.table_name = idx.table_name
    WHERE idx.table_owner = :owner
      AND idx.table_name = :table_name
      AND idx.uniqueness = 'UNIQUE'
    ORDER BY idx.index_name, indcol.column_position
  `, { owner: schema, table_name: tableName }, signal);
  const indexes = new Map<string, string[]>();
  for (const row of rows) {
    const columns = indexes.get(row.index_name) ?? [];
    columns.push(row.column_name);
    indexes.set(row.index_name, columns);
  }
  if ([...indexes.values()].some((columns) => JSON.stringify(columns) === JSON.stringify(primaryKey))) return;
  const indexName = oracleUniqueIndexName(schema, tableName, primaryKey);
  if (indexes.has(indexName)) {
    throw new ConfigurationError(`Oracle destination table ${schema}.${tableName} has an incompatible ${indexName} index`);
  }

  const relation = qualifiedIdentifier({ schema, name: tableName });
  const nullPredicate = primaryKey.map((column) => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
  const nullRows = await queryRows<{ found: number }>(connection,
    `SELECT 1 AS found FROM ${relation} WHERE (${nullPredicate}) AND ROWNUM <= 1`, {}, signal);
  if (nullRows.length > 0) {
    throw new ConfigurationError(`Oracle destination table ${schema}.${tableName} contains a null primary key`);
  }
  const duplicateRows = await queryRows<{ found: number }>(connection,
    `SELECT 1 AS found FROM (
       SELECT 1 FROM ${relation}
       GROUP BY ${primaryKey.map(quoteIdentifier).join(', ')}
       HAVING COUNT(*) > 1
     ) WHERE ROWNUM <= 1`, {}, signal);
  if (duplicateRows.length > 0) {
    throw new ConfigurationError(`Oracle destination table ${schema}.${tableName} contains duplicate primary keys`);
  }
  await connection.execute(
    `CREATE UNIQUE INDEX ${quoteIdentifier(schema)}.${quoteIdentifier(indexName)}
     ON ${relation} (${primaryKey.map(quoteIdentifier).join(', ')})`,
  );
}

function oracleUniqueIndexName(schema: string, tableName: string, primaryKey: string[]): string {
  const hash = createHash('sha256').update(JSON.stringify([schema, tableName, primaryKey])).digest('hex');
  return `AIRBYTEPK_${hash.slice(0, 20).toUpperCase()}`;
}

function validateExistingPrimaryKeyTypes(
  columns: Map<string, OracleStorageColumn>,
  schema: string,
  tableName: string,
  primaryKey: string[],
): void {
  for (const name of primaryKey) {
    const type = columns.get(name)?.data_type.toUpperCase();
    if (type === undefined) continue;
    const indexable = [
      'CHAR', 'NCHAR', 'VARCHAR', 'VARCHAR2', 'NVARCHAR2', 'NUMBER', 'FLOAT',
      'BINARY_FLOAT', 'BINARY_DOUBLE', 'DATE', 'BOOLEAN', 'RAW', 'ROWID', 'UROWID',
    ].includes(type) || type.startsWith('TIMESTAMP');
    if (!indexable) {
      throw new ConfigurationError(
        `Oracle append_dedup primary key ${name} in ${schema}.${tableName} must use an indexable column type`,
      );
    }
  }
}

async function destinationStorageColumns(
  connection: Connection, schema: string, tableName: string, signal?: AbortSignal,
): Promise<Map<string, OracleStorageColumn>> {
  const columns = await queryRows<OracleStorageColumn>(connection, `
    SELECT column_name, data_type, data_precision, data_scale
    FROM all_tab_columns
    WHERE owner = :owner AND table_name = :table_name
  `, { owner: schema, table_name: tableName }, signal);
  return new Map(columns.map((column) => [column.column_name, column]));
}

async function deleteDeduplicatedRecord(
  connection: Connection,
  table: OracleDestinationTable,
  data: JsonObject,
): Promise<void> {
  const binds: Record<string, BindParameter> = {};
  const predicates = table.primaryKey.map((name, index) => {
    if (!Object.hasOwn(data, name) || data[name] === null) {
      throw new ConfigurationError(`Oracle CDC delete record is missing primary key ${name}`);
    }
    const bindName = `key${index}`;
    const schema = table.propertySchemas[name] ?? {};
    const value = oracleDestinationValue(data[name] as JsonValue, schema);
    binds[bindName] = { type: oracleBindDefinition(schema, [value], true).type, val: value };
    return `${quoteIdentifier(name)} = ${oracleBindExpression(schema, bindName)}`;
  });
  try {
    await connection.execute(
      `DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}
       WHERE ${predicates.join(' AND ')}`,
      binds,
      { autoCommit: false },
    );
    await connection.commit();
  } catch (error) {
    await connection.rollback().catch(() => undefined);
    throw error;
  }
}

async function truncateDeduplicatedTable(connection: Connection, table: OracleDestinationTable): Promise<void> {
  try {
    await connection.execute(`DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}`);
    await connection.commit();
  } catch (error) {
    await connection.rollback().catch(() => undefined);
    throw error;
  }
}

function isCdcTombstone(data: JsonObject): boolean {
  return data._ab_cdc_deleted_at !== undefined && data._ab_cdc_deleted_at !== null;
}

function isCdcTruncate(data: JsonObject): boolean {
  return data._ab_cdc_truncate === true;
}

async function deleteOlderGenerations(connection: Connection, table: OracleDestinationTable): Promise<void> {
  await connection.execute(
    `DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
     WHERE ${quoteIdentifier('_AIRBYTE_GENERATION_ID')} < :minimum_generation_id
        OR ${quoteIdentifier('_AIRBYTE_GENERATION_ID')} IS NULL`,
    { minimum_generation_id: table.minimumGenerationId },
    { autoCommit: false },
  );
}

async function connectOracle(config: JsonObject, signal?: AbortSignal): Promise<OracleClient> {
  throwIfAborted(signal);
  const host = requiredString(config, 'host').trim();
  if (/[\s()\0]/u.test(host)) throw new ConfigurationError('Oracle host must be a hostname or IP address');
  const port = positiveInteger(config.port, 1521, 'port');
  if (port > 65535) throw new ConfigurationError('Configuration field port must be at most 65535');
  const connectionData = oracleConnectionData(config);
  const encryption = oracleEncryption(config);
  const username = requiredString(config, 'username');
  const password = optionalPassword(config.password);
  const timeoutMs = positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms');
  const tunnel = await openSshDatabaseTunnel(config, { host, port, timeoutMs }, signal);
  const connectString = oracleConnectString(
    tunnel?.localHost ?? host,
    tunnel?.localPort ?? port,
    connectionData,
    encryption.protocol,
  );
  let connection: Connection;
  try {
    connection = await oracledb.getConnection({
      user: username,
      ...(password === undefined ? {} : { password }),
      connectString,
      connectTimeout: Math.ceil(timeoutMs / 1000),
      ...(encryption.walletLocation === undefined ? {} : { walletLocation: encryption.walletLocation }),
      ...(encryption.walletPassword === undefined ? {} : { walletPassword: encryption.walletPassword }),
      ...(encryption.protocol === 'TCPS'
        ? {
          sslServerDNMatch: true,
          ...(encryption.sslServerCertDN === undefined ? {} : { sslServerCertDN: encryption.sslServerCertDN }),
        }
        : {}),
    });
  } catch (error) {
    tunnel?.close();
    throw error;
  }
  const onAbort = (): void => {
    void connection.break().catch(() => undefined);
  };
  signal?.addEventListener('abort', onAbort, { once: true });
  if (signal?.aborted) onAbort();
  return {
    connection,
    ...(tunnel === undefined ? {} : { tunnel }),
    ...(signal === undefined ? {} : { removeAbortListener: () => signal.removeEventListener('abort', onAbort) }),
  };
}

function oracleConnectionData(config: JsonObject): { kind: 'SID' | 'SERVICE_NAME'; value: string } {
  const nested = config.connection_data;
  let sid = optionalString(config, 'sid');
  let serviceName = optionalString(config, 'service_name');
  if (nested !== undefined) {
    if (!isObject(nested)) throw new ConfigurationError('Configuration field connection_data must be an object');
    sid ??= optionalString(nested, 'sid');
    serviceName ??= optionalString(nested, 'service_name');
  }
  if ((sid === undefined) === (serviceName === undefined)) {
    throw new ConfigurationError('Set exactly one of connection_data.service_name or connection_data.sid');
  }
  const value = sid ?? serviceName as string;
  if (/[\s()\0]/u.test(value)) throw new ConfigurationError('Oracle service name or SID contains unsupported characters');
  return sid === undefined ? { kind: 'SERVICE_NAME', value } : { kind: 'SID', value };
}

function oracleEncryption(config: JsonObject): OracleEncryption {
  const value = config.encryption;
  if (value === undefined) {
    throw new ConfigurationError('Configuration field encryption is required; choose a transport mode');
  }
  if (!isObject(value)) throw new ConfigurationError('Configuration field encryption must be an object');
  const method = value.encryption_method;
  if (method === 'unencrypted') return { protocol: 'TCP' };
  if (method !== 'tls_wallet') {
    throw new ConfigurationError('Configuration field encryption.encryption_method must be unencrypted or tls_wallet');
  }
  if (typeof value.wallet_location !== 'string' || value.wallet_location.trim().length === 0) {
    throw new ConfigurationError('Configuration field encryption.wallet_location is required for TLS wallet connections');
  }
  let walletPassword: string | undefined;
  if (value.wallet_password !== undefined) {
    if (typeof value.wallet_password === 'string') walletPassword = value.wallet_password;
    else if (isObject(value.wallet_password) && typeof value.wallet_password._secret === 'string') {
      walletPassword = value.wallet_password._secret;
    } else {
      throw new ConfigurationError('Configuration field encryption.wallet_password must be a string');
    }
  }
  if (value.ssl_server_cert_dn !== undefined
    && (typeof value.ssl_server_cert_dn !== 'string' || value.ssl_server_cert_dn.trim().length === 0)) {
    throw new ConfigurationError('Configuration field encryption.ssl_server_cert_dn must be a non-empty string');
  }
  return {
    protocol: 'TCPS',
    walletLocation: value.wallet_location.trim(),
    ...(walletPassword === undefined ? {} : { walletPassword }),
    ...(typeof value.ssl_server_cert_dn === 'string'
      ? { sslServerCertDN: value.ssl_server_cert_dn.trim() }
      : {}),
  };
}

function oracleConnectString(
  host: string,
  port: number,
  connectionData: { kind: 'SID' | 'SERVICE_NAME'; value: string },
  protocol: OracleEncryption['protocol'],
): string {
  const connectData = connectionData.kind === 'SID'
    ? `(SID=${connectionData.value})`
    : `(SERVICE_NAME=${connectionData.value})`;
  return `(DESCRIPTION=(ADDRESS=(PROTOCOL=${protocol})(HOST=${host})(PORT=${port}))(CONNECT_DATA=${connectData}))`;
}

async function closeOracle(client: OracleClient | undefined): Promise<void> {
  if (client === undefined) return;
  client.removeAbortListener?.();
  await client.connection.close().catch(() => undefined);
  client.tunnel?.close();
}

async function listRelations(
  connection: Connection,
  config: JsonObject,
  signal?: AbortSignal,
): Promise<OracleRelation[]> {
  throwIfAborted(signal);
  const schemas = sourceSchemas(config);
  if (schemas.length === 0) return [];
  const schemaNames = [...new Set(schemas.flatMap((schema) => [schema, schema.trim(), schema.toUpperCase(), schema.trim().toUpperCase()]))];
  const binds = Object.fromEntries(schemaNames.map((schema, index) => [`schema${index}`, schema]));
  const schemaList = schemaNames.map((_schema, index) => `:schema${index}`).join(', ');
  const rows = await queryRows<{
    owner: string;
    relation_name: string;
    relation_kind: 'TABLE' | 'VIEW';
  }>(connection, `
    SELECT owner, table_name AS relation_name, 'TABLE' AS relation_kind
    FROM all_tables WHERE owner IN (${schemaList}) OR UPPER(owner) IN (${schemaList})
    UNION ALL
    SELECT owner, view_name AS relation_name, 'VIEW' AS relation_kind
    FROM all_views WHERE owner IN (${schemaList}) OR UPPER(owner) IN (${schemaList})
    ORDER BY owner, relation_name
  `, binds, signal);
  const owners = [...new Set(rows.map((row) => row.owner))];
  const selectedOwners = new Set(schemas.map((schema) =>
    findOracleIdentifier(owners, schema, (owner) => owner, `schema ${schema}`)));
  return rows.filter((row) => selectedOwners.has(row.owner))
    .map((row) => ({ owner: row.owner, name: row.relation_name, kind: row.relation_kind }));
}

function sourceSchemas(config: JsonObject): string[] {
  const value = config.schemas;
  if (value === undefined) return [requiredString(config, 'username')];
  if (!Array.isArray(value) || !value.every((schema) => typeof schema === 'string' && schema.trim().length > 0)) {
    throw new ConfigurationError('Configuration field schemas must be an array of non-empty strings');
  }
  return [...new Set(value as string[])];
}

function selectedSourceRelations(config: JsonObject, relations: OracleRelation[]): OracleRelation[] {
  const value = config.table_names;
  if (value === undefined) return relations;
  if (!Array.isArray(value) || !value.every((name) => typeof name === 'string' && name.trim().length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of qualified stream names');
  }
  const selected = new Set<string>();
  for (const name of value as string[]) {
    const relation = findQualifiedOracleRelation(relations, name, 'table_names');
    if (relation === undefined) throw new ConfigurationError(`Oracle table_names refers to unavailable stream ${name}`);
    selected.add(relationKey(relation));
  }
  return relations.filter((relation) => selected.has(relationKey(relation)));
}

async function listColumns(
  connection: Connection,
  relation: OracleRelation,
  signal?: AbortSignal,
): Promise<OracleColumn[]> {
  throwIfAborted(signal);
  return queryRows<OracleColumn>(connection, `
    SELECT column_name, data_type, data_length, data_precision, data_scale,
           nullable, column_id AS ordinal_position
    FROM all_tab_columns
    WHERE owner = :owner AND table_name = :table_name
    ORDER BY column_id
  `, { owner: relation.owner, table_name: relation.name }, signal);
}

async function primaryKeyColumns(connection: Connection, relation: OracleRelation, signal?: AbortSignal): Promise<string[]> {
  throwIfAborted(signal);
  const rows = await queryRows<{ column_name: string }>(connection, `
    SELECT columns.column_name
    FROM all_constraints constraints
    JOIN all_cons_columns columns
      ON columns.owner = constraints.owner
     AND columns.constraint_name = constraints.constraint_name
     AND columns.table_name = constraints.table_name
    WHERE constraints.owner = :owner
      AND constraints.table_name = :table_name
      AND constraints.constraint_type = 'P'
    ORDER BY columns.position
  `, { owner: relation.owner, table_name: relation.name }, signal);
  return rows.map((row) => row.column_name);
}

async function sourceStream(
  connection: Connection,
  relation: OracleRelation,
  cursorField: string | undefined,
  signal?: AbortSignal,
): Promise<AirbyteStream> {
  const columns = await listColumns(connection, relation, signal);
  const primaryKey = relation.kind === 'TABLE' ? await primaryKeyColumns(connection, relation, signal) : [];
  const resolvedCursorField = cursorField === undefined
    ? undefined
    : findOracleColumn(columns, cursorField, qualifiedRelationName(relation))?.column_name;
  const properties: Record<string, JsonObject> = {};
  const required: string[] = [];
  for (const column of columns) {
    setJsonProperty(properties, column.column_name, oracleColumnSchema(column));
    if (column.nullable === 'N') required.push(column.column_name);
  }
  return {
    name: relation.name,
    namespace: relation.owner,
    json_schema: { type: 'object', properties, ...(required.length === 0 ? {} : { required }) },
    supported_sync_modes: resolvedCursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    ...(resolvedCursorField === undefined ? {} : { default_cursor_field: [resolvedCursorField], source_defined_cursor: true }),
    ...(primaryKey.length === 0 ? {} : { source_defined_primary_key: primaryKey.map((column) => [column]) }),
  };
}

function oracleColumnSchema(column: OracleColumn): JsonObject {
  const type = column.data_type.toUpperCase();
  if (isNumericType(type)) return { type: ['number', 'string'] };
  if (isDateType(type)) return { type: 'string', format: 'date-time' };
  if (type === 'BOOLEAN') return { type: 'boolean' };
  if (type === 'RAW' || type === 'LONG RAW' || type === 'BLOB' || type === 'BFILE') {
    return { type: 'string', contentEncoding: 'base64' };
  }
  if (type === 'JSON') return {};
  if (isTextCursorType(type)) return { type: 'string', maxLength: column.data_length };
  return { type: 'string' };
}

function oracleFetchTypeHandler(
  metadata: oracledb.Metadata<unknown>,
  _rowsetMetadata: ReadonlyArray<oracledb.Metadata<unknown>>,
): oracledb.FetchTypeResponse | undefined {
  const type = (metadata.dbTypeName ?? metadata.dbType?.name ?? '').toUpperCase();
  if (type === 'NUMBER' || type === 'FLOAT') return { type: oracledb.DB_TYPE_VARCHAR };
  if (type === 'CLOB' || type === 'NCLOB' || type === 'LONG' || type === 'LONG NVARCHAR') {
    return { type: oracledb.DB_TYPE_VARCHAR };
  }
  if (type === 'BLOB' || type === 'BFILE') return { type: oracledb.DB_TYPE_RAW };
  return undefined;
}

function oracleRowToJson(row: Record<string, unknown>, columns: OracleColumn[]): JsonObject {
  const columnsByName = new Map(columns.map((column) => [column.column_name, column]));
  return Object.fromEntries(Object.entries(row).map(([name, value]) => [
    name,
    oracleValueToJson(value, columnsByName.get(name)),
  ])) as JsonObject;
}

function oracleValueToJson(value: unknown, column?: OracleColumn): JsonValue {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string' && column !== undefined && isNumericType(column.data_type)) {
    const significantDigits = value.replace(/^[+-]?0*/u, '').replace(/[^0-9]/gu, '').length;
    const parsed = Number(value);
    if (Number.isFinite(parsed) && significantDigits <= 15) return parsed;
    return value;
  }
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value);
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'bigint') return value.toString();
  return JSON.stringify(value) ?? String(value);
}

async function queryRows<T extends object>(
  connection: Connection,
  sql: string,
  binds: Record<string, string | number | Date>,
  signal?: AbortSignal,
): Promise<T[]> {
  throwIfAborted(signal);
  const queryOptions: oracledb.ExecuteOptions = {
    outFormat: oracledb.OUT_FORMAT_OBJECT,
  };
  const result = await connection.execute<T>(sql, binds as oracledb.BindParameters, queryOptions);
  throwIfAborted(signal);
  return (result.rows ?? []).map((row) => Object.fromEntries(
    Object.entries(row).map(([name, value]) => [name.toLowerCase(), value]),
  ) as T);
}

function sourceCursorFields(config: JsonObject, relations: OracleRelation[]): Map<string, string> {
  const value = config.cursor_fields;
  const fields = new Map<string, string>();
  if (value === undefined) return fields;
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field cursor_fields must map qualified stream names to column names');
  }
  for (const [streamName, fieldName] of Object.entries(value)) {
    if (streamName.trim().length === 0 || typeof fieldName !== 'string' || fieldName.trim().length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map qualified stream names to non-empty column names');
    }
    const relation = findQualifiedOracleRelation(relations, streamName, 'cursor_fields');
    if (relation === undefined) throw new ConfigurationError(`Oracle cursor_fields refers to unavailable stream ${streamName}`);
    const key = relationKey(relation);
    if (fields.has(key)) throw new ConfigurationError(`Oracle cursor_fields specifies stream ${qualifiedRelationName(relation)} more than once`);
    fields.set(key, fieldName);
  }
  return fields;
}

function validateCursorColumn(column: OracleColumn, streamName: string, fieldName: string): void {
  const type = column.data_type.toUpperCase();
  if (!isNumericType(type) && !isDateType(type) && !isTextCursorType(type)) {
    throw new ConfigurationError(`Oracle cursor ${streamName}.${fieldName} must use a string, numeric, or date-time column`);
  }
}

function isNumericType(type: string): boolean {
  const normalized = type.toUpperCase();
  return normalized === 'NUMBER' || normalized === 'FLOAT' || normalized === 'BINARY_FLOAT' || normalized === 'BINARY_DOUBLE';
}

function isDateType(type: string): boolean {
  const normalized = type.toUpperCase();
  return normalized === 'DATE' || normalized.startsWith('TIMESTAMP');
}

function oracleCursorAlias(columns: OracleColumn[]): string {
  const names = new Set(columns.map((column) => column.column_name));
  let index = 0;
  while (names.has(`__AB_CURSOR_EXACT_${index}`)) index += 1;
  return `__AB_CURSOR_EXACT_${index}`;
}

function oracleDateAlias(names: Set<string>): string {
  let index = 0;
  while (names.has(`__AB_DATE_EXACT_${index}`)) index += 1;
  const alias = `__AB_DATE_EXACT_${index}`;
  names.add(alias);
  return alias;
}

function oracleCursorFormatKey(field: string): string {
  const key = '_ab_oracle_exact_cursor';
  return field.toUpperCase() === key.toUpperCase() ? `_${key}` : key;
}

function oracleTimestampProjection(reference: string, column: OracleColumn): string {
  const type = column.data_type.toUpperCase();
  const value = type.includes('TIME ZONE')
    ? `SYS_EXTRACT_UTC(CAST(${reference} AS TIMESTAMP(9) WITH TIME ZONE))`
    : type === 'DATE' ? `CAST(${reference} AS TIMESTAMP(9))` : reference;
  return `CASE WHEN ${reference} IS NULL THEN NULL ELSE `
    + `LTRIM(TO_CHAR(${value}, 'SYYYY-MM-DD')) || 'T' || TO_CHAR(${value}, 'HH24:MI:SS.FF9') || 'Z' END`;
}

function isOracleTimestampCursor(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{9}Z$/u.test(value);
}

function oracleTimestampBind(column: OracleColumn): string {
  const compact = `REPLACE(REPLACE(REPLACE(REPLACE(SUBSTR(:cursor_value, 1, 29), '-', ''), ':', ''), 'T', ''), '.', '')`;
  const timestamp = `TO_TIMESTAMP(${compact}, 'YYYYMMDDHH24MISSFF9')`;
  return column.data_type.toUpperCase().includes('TIME ZONE') ? `FROM_TZ(${timestamp}, '+00:00')` : timestamp;
}

function isOracleNumericCursor(value: string): boolean {
  return /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u.test(value);
}

function oracleNumericBind(column: OracleColumn): string {
  const type = column.data_type.toUpperCase();
  if (type === 'BINARY_FLOAT') return 'TO_BINARY_FLOAT(:cursor_value)';
  if (type === 'BINARY_DOUBLE') return 'TO_BINARY_DOUBLE(:cursor_value)';
  return 'TO_NUMBER(:cursor_value)';
}

function isTextCursorType(type: string): boolean {
  return ['CHAR', 'NCHAR', 'VARCHAR2', 'NVARCHAR2'].includes(type.toUpperCase());
}

function supportedCursorValue(value: JsonValue | undefined, streamName: string, fieldName: string): JsonValue {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`Oracle cursor ${streamName}.${fieldName} must contain non-null strings or finite numbers`);
}

function destinationTarget(
  config: JsonObject,
  configured: ConfiguredAirbyteStream,
): { schema: string; name: string } {
  const schema = (optionalString(config, 'schema')
    ?? configured.stream.namespace
    ?? requiredString(config, 'username')).toUpperCase();
  const name = (configured.destination_object_name ?? configured.stream.name).toUpperCase();
  assertOracleIdentifier(schema, 'schema');
  assertOracleIdentifier(name, 'table name');
  return { schema, name };
}

function destinationTargets(
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
): Array<{ configured: ConfiguredAirbyteStream; schema: string; name: string }> {
  const streams = new Set<string>();
  const targets = new Set<string>();
  return catalog.streams.map((configured) => {
    const stream = descriptorKey(configured.stream.name, configured.stream.namespace);
    if (streams.has(stream)) throw new ConfigurationError(`Oracle catalog repeats stream ${configured.stream.name}`);
    streams.add(stream);
    const target = destinationTarget(config, configured);
    const key = JSON.stringify([target.schema, target.name]);
    if (targets.has(key)) {
      throw new ConfigurationError(`Multiple configured streams target Oracle table ${target.schema}.${target.name}`);
    }
    targets.add(key);
    return { configured, ...target };
  });
}

async function buildDestinationTables(
  connection: Connection,
  targets: ReturnType<typeof destinationTargets>,
  signal?: AbortSignal,
): Promise<OracleDestinationTable[]> {
  const tables: OracleDestinationTable[] = [];
  for (const target of targets) {
    const { configured } = target;
    throwIfAborted(signal);
    if (configured.destination_sync_mode !== 'append'
      && configured.destination_sync_mode !== 'overwrite'
      && configured.destination_sync_mode !== 'append_dedup') {
      throw new ConfigurationError(`Oracle destination does not support ${configured.destination_sync_mode}`);
    }
    const propertySchemas = schemaProperties(configured.stream.json_schema);
    if (Object.keys(propertySchemas).length === 0) propertySchemas._AIRBYTE_PAYLOAD = { type: 'string' };
    for (const name of Object.keys(propertySchemas)) assertOracleIdentifier(name, 'column name');
    const deduplicate = configured.destination_sync_mode === 'append_dedup';
    if (deduplicate && Object.keys(propertySchemas).some((name) => name.toUpperCase() === '_AIRBYTE_GENERATION_ID')) {
      throw new ConfigurationError(`Stream ${configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    const primaryKey = deduplicate ? configuredPrimaryKey(configured, propertySchemas) : [];
    const generationId = nonNegativeInteger(configured.generation_id, 0, 'generation_id');
    const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 0, 'minimum_generation_id');
    if (minimumGenerationId > generationId) {
      throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
    }
    const overwrite = configured.destination_sync_mode === 'overwrite'
      || deduplicate && configured.sync_mode === 'full_refresh';
    const targetExists = await destinationTableExists(connection, target.schema, target.name);
    const targetColumns = targetExists
      ? await destinationStorageColumns(connection, target.schema, target.name, signal) : new Map<string, OracleStorageColumn>();
    if (deduplicate && targetExists) {
      validateExistingPrimaryKeyTypes(targetColumns, target.schema, target.name, primaryKey);
    }
    const writeTable = overwrite ? temporaryTableName() : target.name;
    tables.push({
      configured,
      schema: target.schema,
      targetTable: target.name,
      writeTable,
      overwrite,
      deduplicate,
      cdc: Object.hasOwn(propertySchemas, '_ab_cdc_deleted_at')
        || Object.hasOwn(propertySchemas, '_ab_cdc_truncate'),
      primaryKey,
      generationId,
      minimumGenerationId,
      targetExists,
      createdWriteTable: false,
      propertySchemas,
      targetColumns,
    });
  }
  return tables;
}

async function destinationTableExists(connection: Connection, schema: string, table: string): Promise<boolean> {
  const rows = await queryRows<{ table_name: string }>(connection, `
    SELECT table_name FROM all_tables WHERE owner = :owner AND table_name = :table_name
  `, { owner: schema.toUpperCase(), table_name: table.toUpperCase() });
  return rows.length > 0;
}

async function destinationColumns(connection: Connection, schema: string, table: string): Promise<Set<string>> {
  const rows = await queryRows<{ column_name: string }>(connection, `
    SELECT column_name FROM all_tab_columns WHERE owner = :owner AND table_name = :table_name
  `, { owner: schema.toUpperCase(), table_name: table.toUpperCase() });
  return new Set(rows.map((row) => row.column_name));
}

async function createDestinationTable(
  connection: Connection,
  destination: OracleDestinationTable,
  tableName: string,
): Promise<void> {
  const columns = Object.entries(destination.propertySchemas).map(([name, definition]) => (
    `${quoteIdentifier(name)} ${oracleSqlType(definition, destination.primaryKey.includes(name))}`
  ));
  if (destination.deduplicate) {
    columns.push(`${quoteIdentifier('_AIRBYTE_GENERATION_ID')} NUMBER DEFAULT 0 NOT NULL`);
  }
  await connection.execute(
    `CREATE TABLE ${qualifiedIdentifier({ schema: destination.schema, name: tableName })} (${columns.join(', ')})`,
  );
}

async function ensureDestinationColumns(
  connection: Connection,
  schema: string,
  table: string,
  properties: Record<string, JsonObject>,
  deduplicate = false,
  primaryKey: string[] = [],
): Promise<void> {
  const existing = await destinationColumns(connection, schema, table);
  for (const [name, definition] of Object.entries(properties)) {
    if (existing.has(name)) continue;
    await connection.execute(
      `ALTER TABLE ${qualifiedIdentifier({ schema, name: table })} ADD (${quoteIdentifier(name)} ${oracleSqlType(definition, primaryKey.includes(name))})`,
    );
    existing.add(name);
  }
  if (deduplicate && !existing.has('_AIRBYTE_GENERATION_ID')) {
    await connection.execute(
      `ALTER TABLE ${qualifiedIdentifier({ schema, name: table })}
       ADD (${quoteIdentifier('_AIRBYTE_GENERATION_ID')} NUMBER DEFAULT 0 NOT NULL)`,
    );
  }
}

async function publishStagedTables(
  connection: Connection,
  tables: OracleDestinationTable[],
  signal?: AbortSignal,
  onWarning?: (message: string) => void | Promise<void>,
): Promise<void> {
  const overwrites = tables.filter((table) => table.overwrite);
  const generations = tables.filter((table) => !table.overwrite && table.deduplicate && table.minimumGenerationId > 0);
  if (overwrites.length === 0 && generations.length === 0) return;
  const createdTargets: OracleDestinationTable[] = [];
  const preserveStages = (): string => {
    for (const table of overwrites) table.createdWriteTable = false;
    return overwrites.map((table) => `${table.schema}.${table.writeTable}`).join(', ') || 'none';
  };
  let commitStarted = false;
  try {
    // Oracle commits DDL implicitly, so prepare every target before changing any data.
    for (const table of overwrites) {
      throwIfAborted(signal);
      if (table.targetExists) {
        await ensureDestinationColumns(
          connection, table.schema, table.targetTable, table.propertySchemas, table.deduplicate, table.primaryKey,
        );
      } else {
        await createDestinationTable(connection, table, table.targetTable);
        createdTargets.push(table);
      }
    }
    for (const table of overwrites) {
      throwIfAborted(signal);
      const target = qualifiedIdentifier({ schema: table.schema, name: table.targetTable });
      const stage = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
      const columns = destinationColumnNames(table).map(quoteIdentifier).join(', ');
      await connection.execute(`DELETE FROM ${target}`, [], { autoCommit: false });
      await connection.execute(`INSERT INTO ${target} (${columns}) SELECT ${columns} FROM ${stage}`, [], { autoCommit: false });
    }
    for (const table of generations) {
      throwIfAborted(signal);
      await deleteOlderGenerations(connection, table);
    }
    throwIfAborted(signal);
    commitStarted = true;
    await connection.commit();
  } catch (error) {
    try {
      await connection.rollback();
    } catch (rollbackError) {
      const stages = preserveStages();
      throw new AggregateError([error, rollbackError],
        `Oracle publication could not be rolled back. Review staged tables ${stages} and target tables.`, { cause: error });
    }
    if (commitStarted) {
      const stages = preserveStages();
      throw new Error(`Oracle publication commit outcome is unknown. Review staged tables ${stages} and target tables.`, { cause: error });
    }
    if (createdTargets.length > 0) {
      const targets = createdTargets.map((table) => `${table.schema}.${table.targetTable}`).join(', ');
      const detail = error instanceof Error ? error.message : String(error);
      throw new Error(`${detail}. Prepared Oracle targets were retained for review: ${targets}.`, { cause: error });
    }
    throw error;
  }
  try {
    for (const table of overwrites) {
      if (table.deduplicate) await ensureUniqueKey(connection, table.schema, table.targetTable, table.primaryKey);
    }
  } catch (error) {
    const stages = preserveStages();
    throw new Error(`Oracle data was committed, but key setup failed. Review staged tables ${stages}.`, { cause: error });
  }
  for (const table of overwrites) await discardOracleStage(connection, table, onWarning);
}

async function discardOracleStage(
  connection: Connection,
  table: OracleDestinationTable,
  onWarning?: (message: string) => void | Promise<void>,
): Promise<void> {
  try {
    await dropDestinationTable(connection, table.schema, table.writeTable);
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    await reportCleanupWarning(`Could not remove Oracle staging table ${table.schema}.${table.writeTable} (${detail}).`, onWarning);
  }
  table.createdWriteTable = false;
}

async function dropDestinationTable(connection: Connection, schema: string, table: string): Promise<void> {
  try {
    await connection.execute(`DROP TABLE ${qualifiedIdentifier({ schema, name: table })} PURGE`);
  } catch (error) {
    if (!isOracleTableMissing(error)) throw error;
  }
}

function isOracleTableMissing(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const code = (error as { code?: unknown }).code;
  return code === 'ORA-00942';
}

function oracleSqlType(schema: JsonObject, primaryKey = false): string {
  if (schema.contentEncoding === 'base64') return 'BLOB';
  if (isOracleTimestampSchema(schema)) return 'TIMESTAMP(9) WITH TIME ZONE';
  const type = schemaType(schema);
  if (type === 'boolean' || type === 'integer' || type === 'number') return 'NUMBER';
  if (primaryKey && type === 'string') {
    const maxLength = schema.format === 'uuid' && schema.maxLength === undefined ? 36 : schema.maxLength;
    if (!validOracleKeyLength(maxLength)) {
      throw new ConfigurationError('Oracle string primary keys need a maximum length of 4000 bytes or less');
    }
    return `VARCHAR2(${maxLength} BYTE)`;
  }
  if (type === 'object' || type === 'array') return 'CLOB';
  return 'CLOB';
}

function isOracleTimestampSchema(schema: JsonObject): boolean {
  return schema.contentEncoding !== 'base64' && (schema.format === 'date' || schema.format === 'date-time');
}

function isOracleDecimalSchema(schema: JsonObject): boolean {
  const type = schemaType(schema);
  return schema.contentEncoding !== 'base64' && !isOracleTimestampSchema(schema)
    && (type === 'integer' || type === 'number');
}

function oracleBindExpression(schema: JsonObject, name: string): string {
  if (isOracleTimestampSchema(schema)) {
    return `TO_TIMESTAMP_TZ(:${name}, 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM')`;
  }
  if (isOracleDecimalSchema(schema)) return `TO_NUMBER(:${name})`;
  return `:${name}`;
}

function oracleTimestampValue(value: JsonValue): string {
  if (typeof value !== 'string') throw new ConfigurationError('Oracle destination received an invalid date-time value');
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})?)?$/u.exec(value);
  if (match === null) throw new ConfigurationError('Oracle destination received an invalid date-time value');
  const [, year, month, day, hour = '00', minute = '00', second = '00', fraction = '', zone = 'Z'] = match;
  const date = new Date(0);
  date.setUTCFullYear(Number(year), Number(month) - 1, Number(day));
  date.setUTCHours(Number(hour), Number(minute), Number(second), 0);
  const offset = zone === 'Z' ? '+00:00' : zone;
  const offsetHours = Number(offset.slice(1, 3));
  const offsetMinutes = Number(offset.slice(4, 6));
  if (Number(year) === 0 || date.getUTCFullYear() !== Number(year) || date.getUTCMonth() + 1 !== Number(month)
    || date.getUTCDate() !== Number(day) || date.getUTCHours() !== Number(hour)
    || date.getUTCMinutes() !== Number(minute) || date.getUTCSeconds() !== Number(second)
    || offsetHours > (offset[0] === '-' ? 12 : 14) || offsetMinutes > 59
    || offsetHours === (offset[0] === '-' ? 12 : 14) && offsetMinutes !== 0) {
    throw new ConfigurationError('Oracle destination received an invalid date-time value');
  }
  return `${year}-${month}-${day}T${hour}:${minute}:${second}.${fraction.padEnd(9, '0')}${offset}`;
}

function oracleDecimalValue(value: JsonValue): { text: string; high: number; low: number; zero: boolean } {
  const invalid = (): never => { throw new ConfigurationError('Oracle destination received an invalid numeric value'); };
  if (typeof value !== 'string' && typeof value !== 'number') return invalid();
  const input = String(value).trim();
  if (input.length > 4096 || !isOracleNumericCursor(input)) return invalid();
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(input);
  if (match === null) return invalid();
  const [, sign, whole, fraction = '', exponent = '0'] = match;
  const power = Number(exponent);
  if (!Number.isSafeInteger(power) || Math.abs(power) > 10000) return invalid();
  const digits = whole + fraction;
  const first = digits.search(/[1-9]/u);
  if (first === -1) return { text: '0', high: 0, low: 0, zero: true };
  const last = digits.search(/0*$/u) - 1;
  const high = power - fraction.length + digits.length - first - 1;
  const low = power - fraction.length + digits.length - last - 1;
  if (high < -130 || high > 125 || Math.floor(high / 2) - Math.floor(low / 2) + 1 > 20) return invalid();
  const significant = digits.slice(first, last + 1);
  const point = high + 1;
  const magnitude = point <= 0 ? '0.' + '0'.repeat(-point) + significant
    : point >= significant.length ? significant + '0'.repeat(point - significant.length)
      : significant.slice(0, point) + '.' + significant.slice(point);
  return { text: (sign === '-' ? '-' : '') + magnitude, high, low, zero: false };
}

function validateDestinationPrecision(table: OracleDestinationTable, data: JsonObject, names = Object.keys(table.propertySchemas)): void {
  if (table.targetColumns.size === 0) return;
  for (const name of names) {
    const schema = table.propertySchemas[name];
    const column = table.targetColumns.get(name);
    const value = getJsonProperty(data, name);
    if (schema === undefined || column === undefined || value == null) continue;
    const type = column.data_type.toUpperCase();
    const incompatible = (): never => {
      throw new ConfigurationError(
        `Oracle destination column ${table.schema}.${table.targetTable}.${name} cannot preserve the supplied value in ${type}`,
      );
    };
    if (isOracleTimestampSchema(schema)) {
      const timestamp = oracleTimestampValue(value);
      const precision = /^TIMESTAMP(?:\((\d+)\))? WITH TIME ZONE$/u.exec(type);
      const fraction = timestamp.slice(20, 29).replace(/0+$/u, '');
      if (precision === null || fraction.length > Number(precision[1] ?? 6)) incompatible();
    } else if (isOracleDecimalSchema(schema)) {
      const decimal = oracleDecimalValue(value);
      if (type !== 'NUMBER') incompatible();
      const precision = column.data_precision;
      const scale = column.data_scale;
      if (!decimal.zero && (precision != null || scale != null)) {
        const p = precision ?? 38;
        const s = scale ?? 0;
        if (decimal.high >= p - s || decimal.low < -s) incompatible();
      }
    }
  }
}

function oracleDestinationValue(value: JsonValue, schema: JsonObject): string | number | Buffer | null {
  if (value === null) return null;
  if (schema.contentEncoding === 'base64' && typeof value === 'string') return Buffer.from(value, 'base64');
  if (isOracleTimestampSchema(schema)) return oracleTimestampValue(value);
  if (isOracleDecimalSchema(schema)) return oracleDecimalValue(value).text;
  const type = schemaType(schema);
  if (type === 'boolean') return value === true ? 1 : value === false ? 0 : null;
  if (type === 'object' || type === 'array') return JSON.stringify(value);
  if (typeof value === 'object') return JSON.stringify(value);
  if (typeof value === 'boolean') return value ? 1 : 0;
  return value;
}

function oracleBindDefinition(schema: JsonObject, values: unknown[], primaryKey = false): BindDefinition {
  if (schema.contentEncoding === 'base64') {
    const maxSize = Math.max(1, ...values.map((value) => Buffer.isBuffer(value) ? value.byteLength : 0));
    return { type: oracledb.DB_TYPE_BLOB, maxSize };
  }
  const type = schemaType(schema);
  if (type === 'boolean' && !isOracleTimestampSchema(schema)) return { type: oracledb.DB_TYPE_NUMBER };
  const maxSize = Math.max(1, ...values.map((value) => typeof value === 'string' ? Buffer.byteLength(value, 'utf8') : 0));
  if (isOracleTimestampSchema(schema) || isOracleDecimalSchema(schema)) return { type: oracledb.DB_TYPE_VARCHAR, maxSize };
  if (primaryKey) return { type: oracledb.DB_TYPE_VARCHAR, maxSize };
  return { type: oracledb.DB_TYPE_CLOB, maxSize };
}

function selectStreamFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}


function schemaType(schema: JsonObject): string | undefined {
  const raw = schema.type;
  if (typeof raw === 'string') return raw;
  if (Array.isArray(raw)) return raw.find((type) => type !== 'null' && typeof type === 'string') as string | undefined;
  return undefined;
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function relationKey(relation: OracleRelation): string {
  return descriptorKey(relation.name, relation.owner);
}

function qualifiedRelationName(relation: OracleRelation): string {
  return `${relation.owner}.${relation.name}`;
}

function findOracleIdentifier<T>(
  candidates: T[],
  identifier: string,
  nameOf: (candidate: T) => string,
  label: string,
): T | undefined {
  const exact = candidates.filter((candidate) => nameOf(candidate) === identifier);
  const folded = identifier.toUpperCase();
  const caseMatches = candidates.filter((candidate) => nameOf(candidate).toUpperCase() === folded);
  const matches = exact.length > 0 ? exact : caseMatches.length > 0 ? caseMatches
    : candidates.filter((candidate) => nameOf(candidate).toUpperCase() === identifier.trim().toUpperCase());
  if (matches.length > 1) throw new ConfigurationError(`Oracle ${label} is ambiguous`);
  return matches[0];
}

function findOracleRelation(
  relations: OracleRelation[],
  name: string,
  namespace?: string | null,
): OracleRelation | undefined {
  const key = namespace == null ? name : descriptorKey(name, namespace);
  return findOracleIdentifier(
    relations, key,
    (relation) => namespace == null ? relation.name : relationKey(relation),
    `stream ${namespace == null ? name : `${namespace}.${name}`}`,
  );
}

function findQualifiedOracleRelation(
  relations: OracleRelation[],
  name: string,
  setting: string,
): OracleRelation | undefined {
  return findOracleIdentifier(relations, name, qualifiedRelationName, `${setting} stream ${name}`);
}

function findOracleColumn(columns: OracleColumn[], name: string, stream: string): OracleColumn | undefined {
  return findOracleIdentifier(columns, name, (column) => column.column_name, `cursor column ${name} in ${stream}`);
}

function qualifiedIdentifier(relation: { schema: string; name: string }): string {
  return `${quoteIdentifier(relation.schema)}.${quoteIdentifier(relation.name)}`;
}

function quoteIdentifier(value: string): string {
  return `"${value.replaceAll('"', '""')}"`;
}

function assertOracleIdentifier(value: string, label: string): void {
  if (value.length === 0 || Buffer.byteLength(value, 'utf8') > 128 || value.includes('\0')) {
    throw new ConfigurationError(`Oracle ${label} must contain 1 to 128 bytes and no null byte`);
  }
}

function temporaryTableName(): string {
  return `AB_TMP_${randomBytes(10).toString('hex').toUpperCase()}`;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value.trim();
}

function requiredString(config: JsonObject, key: string): string {
  const value = optionalString(config, key);
  if (value === undefined) throw new ConfigurationError(`Configuration field ${key} is required`);
  return value;
}

function optionalPassword(value: JsonValue | undefined): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value === 'string') return value;
  if (isObject(value) && typeof value._secret === 'string') return value._secret;
  throw new ConfigurationError('Configuration field password must be a string');
}

function positiveInteger(value: JsonValue | undefined, fallback: number, key: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`Configuration field ${key} must be a positive integer`);
  }
  return value;
}

function nonNegativeInteger(value: number | null | undefined, fallback: number, key: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${key} must be a non-negative safe integer`);
  }
  return resolved;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Oracle operation was aborted');
}
