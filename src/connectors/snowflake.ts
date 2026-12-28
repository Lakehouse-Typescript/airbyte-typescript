import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as snowflakeSchemaProperties, destinationRequiredFields } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import type { Connection, ConnectionOptions, DataType, RowStatement } from 'snowflake-sdk';
import { ConfigurationError } from '../core/errors.js';
import { connectorDriverError } from '../runtime/drivers.js';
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

type SnowflakeCredentials =
  | {
    authType: 'Key Pair Authentication';
    username: string;
    privateKey: string;
    privateKeyPassword?: string;
  }
  | { authType: 'Programmatic Access Token'; token: string }
  | { authType: 'username/password'; username: string; password: string };

interface SnowflakeSettings {
  host: string;
  role: string;
  warehouse: string;
  database: string;
  schema?: string;
  credentials: SnowflakeCredentials;
  connectionTimeoutMs: number;
  fetchSize: number;
  checkPrivileges: boolean;
  sessionParameters: Record<string, string>;
}

interface SnowflakeRelation {
  schema: string;
  name: string;
  type: string;
}

interface SnowflakeColumn {
  schema: string;
  table: string;
  name: string;
  dataType: string;
  nullable: boolean;
  ordinal: number;
  precision?: number;
  scale?: number;
}

interface SnowflakeSourceClient {
  connection: Connection;
}

const snowflakeCredentialsSpecification: JsonObject = {
  type: 'object',
  title: 'Authorization Method',
  oneOf: [
    {
      type: 'object',
      title: 'Key Pair Authentication',
      required: ['auth_type', 'username', 'private_key'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['Key Pair Authentication'] },
        username: { type: 'string', minLength: 1 },
        private_key: {
          type: 'string',
          minLength: 1,
          multiline: true,
          airbyte_secret: true,
          description: 'PKCS#8 private key registered with the Snowflake user.',
        },
        private_key_password: { type: 'string', airbyte_secret: true },
      },
    },
    {
      type: 'object',
      title: 'Programmatic Access Token',
      required: ['auth_type', 'programmatic_access_token'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['Programmatic Access Token'] },
        programmatic_access_token: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Snowflake programmatic access token.',
        },
      },
    },
    {
      type: 'object',
      title: 'Username and Password',
      required: ['auth_type', 'username', 'password'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['username/password'] },
        username: { type: 'string', minLength: 1 },
        password: { type: 'string', minLength: 1, airbyte_secret: true },
      },
    },
  ],
};

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'host', 'role', 'warehouse', 'database'],
    additionalProperties: false,
    properties: {
      credentials: snowflakeCredentialsSpecification,
      host: {
        type: 'string',
        minLength: 1,
        description: 'Snowflake account host, such as account.region.cloud.snowflakecomputing.com.',
      },
      role: { type: 'string', minLength: 1, description: 'Role used to read Snowflake data.' },
      warehouse: { type: 'string', minLength: 1, description: 'Warehouse used to run source queries.' },
      database: { type: 'string', minLength: 1, description: 'Database to discover and read.' },
      schema: {
        type: 'string',
        minLength: 1,
        description: 'Optional schema to discover. Leave empty to discover accessible schemas in the database.',
      },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Optional table or view names. Use schema.table when selecting across schemas.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional default cursor columns keyed by schema.table or table name.',
      },
      jdbc_url_params: {
        type: 'string',
        description: 'Optional Snowflake session parameters formatted as key=value pairs separated by &.',
      },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      fetch_size: { type: 'integer', minimum: 1, default: 1000 },
      check_privileges: {
        type: 'boolean',
        default: true,
        description: 'Check which tables and columns the configured role can read during discovery.',
      },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'host', 'role', 'warehouse', 'database', 'schema'],
    additionalProperties: false,
    properties: {
      credentials: snowflakeCredentialsSpecification,
      host: {
        type: 'string',
        minLength: 1,
        description: 'Snowflake account host, such as account.region.cloud.snowflakecomputing.com.',
      },
      role: { type: 'string', minLength: 1, description: 'Role used to write Snowflake data.' },
      warehouse: { type: 'string', minLength: 1, description: 'Warehouse used to load Snowflake data.' },
      database: { type: 'string', minLength: 1, description: 'Database that receives synchronized streams.' },
      schema: { type: 'string', minLength: 1, description: 'Default schema for destination tables.' },
      raw_data_schema: {
        type: 'string',
        default: 'AIRBYTE_INTERNAL',
        description: 'Schema for the internal stage used to load record batches.',
      },
      cdc_deletion_mode: {
        type: 'string',
        enum: ['Hard delete', 'Soft delete'],
        default: 'Hard delete',
        description: 'Hard delete removes CDC deleted rows; soft delete keeps them with a deletion timestamp.',
      },
      number_data_type: {
        type: 'string',
        enum: ['FLOAT', 'NUMBER(38,9)'],
        default: 'FLOAT',
        description: 'Snowflake type for Airbyte number fields.',
      },
      trim_space: {
        type: 'boolean',
        default: true,
        description: 'Trim leading and trailing whitespace from string fields during loading.',
      },
      retention_period_days: {
        type: 'integer',
        minimum: 0,
        maximum: 90,
        default: 1,
        description: 'Snowflake Time Travel retention for newly created destination tables.',
      },
      jdbc_url_params: {
        type: 'string',
        description: 'Optional Snowflake session parameters formatted as key=value pairs separated by &.',
      },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      fetch_size: { type: 'integer', minimum: 1, default: 1000 },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

interface SnowflakeDestinationSettings {
  connection: SnowflakeSettings;
  internalSchema: string;
  writeBatchSize: number;
  numberDataType: 'FLOAT' | 'NUMBER(38,9)';
  cdcDeletionMode: 'Hard delete' | 'Soft delete';
  trimSpace: boolean;
  retentionPeriodDays: number;
}

interface SnowflakeDestinationField {
  name: string;
  sqlType: string;
  nullable: boolean;
  isCdcDeletedAt: boolean;
  isCdcTruncate: boolean;
}

interface SnowflakeDestinationStream {
  configured: ConfiguredAirbyteStream;
  target: SnowflakeRelation;
  fields: SnowflakeDestinationField[];
  primaryKey: string[];
  generationId: number;
  minimumGenerationId: number;
  mode: ConfiguredAirbyteStream['destination_sync_mode'];
  fullRefresh: boolean;
  staged: boolean;
  stagingTable: string | undefined;
  pending: SnowflakePendingRecord[];
  sequence: number;
}

interface SnowflakePendingRecord {
  rawId: string;
  generationId: number;
  extractedAt: string;
  loadedAt: string;
  meta: JsonObject;
  data: JsonObject;
  sequence: number;
  isDeleted: boolean;
  isTruncate: boolean;
}

export class SnowflakeSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: SnowflakeSourceClient | undefined;
    try {
      const settings = parseSnowflakeConfiguration(config);
      client = await connectSnowflake(settings, signal);
      await executeStatement(client.connection, 'SELECT 1 AS CONNECTED', [], signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Snowflake source connection could not be established',
      };
    } finally {
      await closeSnowflake(client);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseSnowflakeConfiguration(config);
    const client = await connectSnowflake(settings, signal);
    try {
      const relations = await listRelations(client.connection, settings, signal);
      const selected = selectRelations(config, relations);
      const columns = await listColumns(client.connection, settings, signal);
      const columnsByRelation = groupColumns(columns);
      const primaryKeys = await listPrimaryKeys(client.connection, settings, signal);
      const configuredCursors = parseCursorFields(config.cursor_fields);
      const streams: AirbyteStream[] = [];

      for (const relation of selected) {
        throwIfAborted(signal);
        let relationColumns = columnsByRelation.get(relationKey(relation)) ?? [];
        if (settings.checkPrivileges) {
          relationColumns = await readableColumns(client.connection, settings.database, relation, relationColumns, signal);
        }
        if (relationColumns.length === 0) continue;

        const streamKey = relationKey(relation);
        const cursorField = configuredCursors[streamKey] ?? configuredCursors[relation.name];
        if (cursorField !== undefined) {
          const cursorColumn = findColumn(relationColumns, cursorField);
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`Snowflake cursor column ${cursorField} was not found in ${relation.schema}.${relation.name}`);
          }
          validateCursorColumn(cursorColumn, relation);
        }

        const primaryKey = (primaryKeys.get(streamKey) ?? [])
          .filter((name) => findColumn(relationColumns, name) !== undefined);
        streams.push({
          name: relation.name,
          namespace: relation.schema,
          json_schema: {
            type: 'object',
            additionalProperties: false,
            properties: Object.fromEntries(relationColumns.map((column) => [
              column.name,
              snowflakeColumnSchema(column),
            ])),
            required: relationColumns.filter((column) => !column.nullable).map((column) => column.name),
          },
          supported_sync_modes: ['full_refresh', 'incremental'],
          ...(cursorField === undefined ? {} : { default_cursor_field: [findColumn(relationColumns, cursorField)!.name] }),
          ...(primaryKey.length === 0 ? {} : { source_defined_primary_key: primaryKey.map((name) => [name]) }),
        });
      }
      return { streams };
    } finally {
      await closeSnowflake(client);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseSnowflakeConfiguration(config);
    const client = await connectSnowflake(settings, signal);
    try {
      const relations = await listRelations(client.connection, settings, signal);
      const relationByKey = new Map(relations.map((relation) => [relationKey(relation), relation]));
      const columnsByRelation = groupColumns(await listColumns(client.connection, settings, signal));
      const configuredCursors = parseCursorFields(config.cursor_fields);
      const stateManager = new ConnectorStateManager(state ?? []);

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const relation = configuredRelation(configured, relations, relationByKey);
        const key = relationKey(relation);
        const columns = columnsByRelation.get(key) ?? [];
        if (columns.length === 0) {
          throw new ConfigurationError(`Snowflake stream ${relation.schema}.${relation.name} has no readable columns`);
        }
        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.schema)
          : {};
        const selectedCursor = configured.cursor_field?.[0]
          ?? configured.stream.default_cursor_field?.[0]
          ?? configuredCursors[key]
          ?? configuredCursors[relation.name];
        let cursorColumn: SnowflakeColumn | undefined;
        let previousCursor: JsonValue | undefined;
        let upperBound: JsonValue | undefined;

        if (configured.sync_mode === 'incremental') {
          if (selectedCursor === undefined) {
            throw new ConfigurationError(`Snowflake stream ${relation.schema}.${relation.name} requires a cursor field for incremental syncs`);
          }
          cursorColumn = findColumn(columns, selectedCursor);
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`Snowflake cursor column ${selectedCursor} was not found in ${relation.schema}.${relation.name}`);
          }
          validateCursorColumn(cursorColumn, relation);
          const savedName = Object.keys(streamState).find((name) => name.toUpperCase() === cursorColumn!.name.toUpperCase());
          if (savedName !== undefined) {
            const savedValue = streamState[savedName];
            if (savedValue !== undefined) {
              previousCursor = supportedCursorValue(savedValue, relation, cursorColumn);
            }
          }
          const maximum = await maximumCursor(client.connection, settings.database, relation, cursorColumn, signal);
          if (maximum !== undefined) upperBound = snowflakeCursorValue(maximum, cursorColumn);
        }

        const bounds: (string | number | boolean | null)[] = [];
        let whereClause = '';
        if (configured.sync_mode === 'incremental'
          && previousCursor !== undefined
          && upperBound !== undefined
          && cursorColumn !== undefined) {
          if (compareCursorValues(previousCursor, upperBound, cursorColumn) > 0) {
            upperBound = previousCursor;
          }
          const cursorSql = quoteIdentifier(cursorColumn.name);
          whereClause = ` WHERE (${cursorSql} IS NULL OR (${cursorSql} >= CAST(? AS ${cursorSqlType(cursorColumn)})`
            + ` AND ${cursorSql} <= CAST(? AS ${cursorSqlType(cursorColumn)})))`;
          bounds.push(cursorBindValue(previousCursor, cursorColumn), cursorBindValue(upperBound, cursorColumn));
        }
        if (configured.sync_mode === 'incremental' && previousCursor !== undefined
          && upperBound === undefined && cursorColumn !== undefined) {
          whereClause = ` WHERE ${quoteIdentifier(cursorColumn.name)} IS NULL`;
        }
        let recordCount = 0;
        const statement = await executeStatement(
          client.connection,
          `SELECT * FROM ${qualifiedTable(settings.database, relation)}${whereClause}`,
          bounds,
          signal,
        );
        for await (const row of streamRows(statement, signal)) {
          throwIfAborted(signal);
          if (configured.sync_mode === 'incremental' && cursorColumn !== undefined
            && (Object.hasOwn(row, cursorColumn.name) ? row[cursorColumn.name] : rowValue(row, cursorColumn.name)) == null) {
            throw new ConfigurationError(
              `Snowflake cursor ${relation.schema}.${relation.name}.${cursorColumn.name} must contain non-null values`,
            );
          }
          yield {
            type: 'RECORD',
            record: {
              stream: relation.name,
              namespace: relation.schema,
              data: snowflakeRowToJson(row, columns),
              emitted_at: Date.now(),
            },
          };
          recordCount += 1;
        }

        if (configured.sync_mode === 'incremental' && cursorColumn !== undefined) {
          const cursorValue = upperBound;
          if (cursorValue !== undefined) setJsonProperty(streamState, cursorColumn.name, cursorValue);
        }
        stateManager.setStreamState(
          relation.name,
          relation.schema,
          configured.sync_mode === 'incremental' ? streamState : {},
        );
        yield stateEnvelope({
          type: 'STREAM',
          stream: {
            stream_descriptor: { name: relation.name, namespace: relation.schema },
            stream_state: configured.sync_mode === 'incremental' ? streamState : {},
          },
          sourceStats: { recordCount },
        });
      }
    } finally {
      await closeSnowflake(client);
    }
  }
}

export class SnowflakeDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const settings = parseSnowflakeDestinationConfiguration(config);
    return JSON.stringify([stream.stream.namespace ?? settings.connection.schema,
      stream.destination_object_name ?? stream.stream.name]);
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: SnowflakeSourceClient | undefined;
    try {
      const settings = parseSnowflakeDestinationConfiguration(config);
      client = await connectSnowflake(settings.connection, signal);
      await executeSnowflakeCommand(client.connection, 'SELECT 1 AS CONNECTED', [], signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Snowflake destination connection could not be established',
      };
    } finally {
      await closeSnowflake(client);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseSnowflakeDestinationConfiguration(config);
    const client = await connectSnowflake(settings.connection, signal);
    try {
      const streams = buildSnowflakeDestinationStreams(catalog, settings);
      for (const stream of streams) {
        throwIfAborted(signal);
        if (await snowflakeDestinationTableExists(client.connection, settings.connection.database, stream.target, signal)) {
          await executeSnowflakeCommand(
            client.connection,
            `TRUNCATE TABLE ${qualifiedSnowflakeTarget(settings.connection.database, stream.target)}`,
            [],
            signal,
          );
        }
      }
    } finally {
      await closeSnowflake(client);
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
    const settings = parseSnowflakeDestinationConfiguration(config);
    const streams = buildSnowflakeDestinationStreams(catalog, settings);
    const bySourceStream = new Map(streams.map((stream) => [
      snowflakeDescriptorKey(stream.configured.stream.name, stream.configured.stream.namespace),
      stream,
    ]));
    const generationId = randomUUID();
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const client = await connectSnowflake(settings.connection, signal);
    let temporaryDirectory: string | undefined;
    let committed = false;

    const flush = async (stream: SnowflakeDestinationStream): Promise<void> => {
      if (stream.pending.length === 0) return;
      throwIfAborted(signal);
      temporaryDirectory ??= await mkdtemp(join(tmpdir(), 'airbyte-snowflake-'));
      if (stream.stagingTable === undefined && stream.mode === 'append_dedup') {
        stream.stagingTable = snowflakeTemporaryTableName();
        await createSnowflakeDestinationTable(
          client.connection,
          settings,
          stream,
          stream.stagingTable,
        stream.mode === 'append_dedup',
          signal,
        );
      }
      const records = stream.pending.splice(0, stream.pending.length);
      const batchId = randomUUID().replaceAll('-', '');
      const filePath = join(temporaryDirectory, `${batchId}.json`);
      const stagePrefix = `${generationId}/${snowflakeStageSegment(stream)}`;
      const stageFileName = `${batchId}.json`;
      const stageLocation = snowflakeStageLocation(settings);
      await writeFile(filePath, `${records.map((record) => JSON.stringify(record)).join('\n')}\n`, { mode: 0o600 });
      try {
        await executeSnowflakeCommand(
          client.connection,
          `PUT ${quoteSnowflakeLiteral(pathToFileURL(filePath).href)} ${stageLocation}/${stagePrefix}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE`,
          [],
          signal,
        );
        const targetRelation = stream.stagingTable === undefined
          ? stream.target
          : { ...stream.target, name: stream.stagingTable };
        await executeSnowflakeCommand(
          client.connection,
          snowflakeCopyIntoSql(settings, stream, targetRelation, stageLocation, stagePrefix, stageFileName),
          [],
          signal,
        );
        if (stream.mode === 'append_dedup' && !stream.staged) {
          await mergeSnowflakeDeduplicatedBatch(client.connection, settings, stream, signal);
          await executeSnowflakeCommand(
            client.connection,
            `TRUNCATE TABLE ${qualifiedSnowflakeTarget(settings.connection.database, {
              ...stream.target,
              name: stream.stagingTable as string,
            })}`,
            [],
            signal,
          );
        }
      } finally {
        await rm(filePath, { force: true }).catch(() => undefined);
        await executeSnowflakeCommand(
          client.connection,
          `REMOVE ${stageLocation}/${stagePrefix}/${stageFileName}`,
          [],
        ).catch(() => undefined);
      }
    };

    const flushAll = async (only?: SnowflakeDestinationStream): Promise<void> => {
      for (const stream of only === undefined ? streams : [only]) await flush(stream);
    };

    try {
      if (streams.length > 0) {
        await ensureSnowflakeDestinationSchema(client.connection, settings.connection.database, settings.internalSchema, signal);
        await executeSnowflakeCommand(
          client.connection,
          `CREATE STAGE IF NOT EXISTS ${qualifiedSnowflakeTarget(settings.connection.database, {
            schema: settings.internalSchema,
            name: 'AIRBYTE_STAGE',
            type: 'STAGE',
          })}`,
          [],
          signal,
        );
      }
      for (const stream of streams) {
        throwIfAborted(signal);
        await ensureSnowflakeDestinationSchema(client.connection, settings.connection.database, stream.target.schema, signal);
        if (!stream.staged) {
          await createSnowflakeDestinationTable(client.connection, settings, stream, stream.target.name, false, signal);
        } else {
          stream.stagingTable = snowflakeTemporaryTableName();
          await createSnowflakeDestinationTable(
            client.connection,
            settings,
            stream,
            stream.stagingTable,
            stream.mode === 'append_dedup',
            signal,
          );
        }
      }

      const hasStagedWork = streams.some((stream) => stream.staged
        || stream.mode === 'append_dedup' && stream.minimumGenerationId > 0);
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const stream = bySourceStream.get(snowflakeDescriptorKey(message.record.stream, message.record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(`Snowflake destination received unconfigured stream ${message.record.stream}`);
          }
          const data = projectAirbyteRecordData(message.record.data, stream.configured.stream.json_schema);
          const isTruncate = snowflakeRecordIsTruncate(stream, data);
          if (stream.mode === 'append_dedup' && !isTruncate) assertSnowflakePrimaryKeyData(stream, data);
          stream.sequence += 1;
          stream.pending.push({
            rawId: randomUUID(),
            generationId: stream.generationId,
            extractedAt: snowflakeExtractedAt(message.record.emitted_at, stream),
            loadedAt: new Date().toISOString(),
            meta: (message.record.meta ?? {}) as unknown as JsonObject,
            data: snowflakeDestinationData(data, settings.trimSpace),
            sequence: stream.sequence,
            isDeleted: snowflakeRecordIsDeleted(stream, data),
            isTruncate,
          });
          if (stream.pending.length >= settings.writeBatchSize) await flush(stream);
          continue;
        }
        if (message.type !== 'STATE') {
          await onMessage?.(message);
          continue;
        }
        const streamDescriptor = message.state.type === 'STREAM'
          ? message.state.stream?.stream_descriptor
          : undefined;
        const stream = streamDescriptor === undefined
          ? undefined
          : bySourceStream.get(snowflakeDescriptorKey(streamDescriptor.name, streamDescriptor.namespace));
        await flushAll(stream);
        if (hasStagedWork) {
          deferredStates.push(message.state);
        } else {
          const acknowledgement = { type: 'STATE', state: message.state } as AirbyteMessage;
          await onMessage?.(structuredClone(acknowledgement));
          yield message.state;
        }
      }

      await flushAll();
      for (const stream of streams) {
        if (!stream.staged || stream.stagingTable === undefined) continue;
        await finalizeSnowflakeStagedStream(client.connection, settings, stream, signal);
        stream.stagingTable = undefined;
      }
      for (const stream of streams) {
        if (stream.staged || stream.mode !== 'append_dedup' || stream.minimumGenerationId === 0) continue;
        await executeSnowflakeCommand(
          client.connection,
          `DELETE FROM ${qualifiedSnowflakeTarget(settings.connection.database, stream.target)}
           WHERE ${quoteIdentifier('_AIRBYTE_GENERATION_ID')} < ${stream.minimumGenerationId}
              OR ${quoteIdentifier('_AIRBYTE_GENERATION_ID')} IS NULL`,
          [],
          signal,
        );
      }
      for (const stream of streams) {
        if (stream.staged || stream.stagingTable === undefined) continue;
        await executeSnowflakeCommand(
          client.connection,
          `DROP TABLE IF EXISTS ${qualifiedSnowflakeTarget(settings.connection.database, {
            ...stream.target,
            name: stream.stagingTable,
          })}`,
          [],
          signal,
        );
        stream.stagingTable = undefined;
      }
      for (const state of deferredStates) {
        const acknowledgement = { type: 'STATE', state } as AirbyteMessage;
        await onMessage?.(structuredClone(acknowledgement));
        yield state;
      }
      committed = true;
    } finally {
      if (!committed) {
        for (const stream of streams) {
          if (stream.stagingTable === undefined) continue;
          await executeSnowflakeCommand(
            client.connection,
            `DROP TABLE IF EXISTS ${qualifiedSnowflakeTarget(settings.connection.database, {
              ...stream.target,
              name: stream.stagingTable,
            })}`,
            [],
          ).catch(() => undefined);
        }
      }
      if (temporaryDirectory !== undefined) await rm(temporaryDirectory, { recursive: true, force: true }).catch(() => undefined);
      await closeSnowflake(client);
    }
  }
}

function parseSnowflakeDestinationConfiguration(config: JsonObject): SnowflakeDestinationSettings {
  const connection = parseSnowflakeConfiguration(config);
  connection.schema = requiredString(config, 'schema');
  const internalSchema = optionalString(config.raw_data_schema) ?? 'AIRBYTE_INTERNAL';
  const numberDataType = optionalString(config.number_data_type) ?? 'FLOAT';
  if (numberDataType !== 'FLOAT' && numberDataType !== 'NUMBER(38,9)') {
    throw new ConfigurationError('Configuration field number_data_type must be FLOAT or NUMBER(38,9)');
  }
  const cdcDeletionMode = optionalString(config.cdc_deletion_mode) ?? 'Hard delete';
  if (cdcDeletionMode !== 'Hard delete' && cdcDeletionMode !== 'Soft delete') {
    throw new ConfigurationError('Configuration field cdc_deletion_mode must be Hard delete or Soft delete');
  }
  const trimSpace = config.trim_space ?? true;
  if (typeof trimSpace !== 'boolean') {
    throw new ConfigurationError('Configuration field trim_space must be a boolean');
  }
  const retentionPeriodDays = nonNegativeInteger(config.retention_period_days, 1, 'retention_period_days');
  if (retentionPeriodDays > 90) {
    throw new ConfigurationError('Configuration field retention_period_days must not exceed 90');
  }
  return {
    connection,
    internalSchema,
    writeBatchSize: positiveInteger(config.write_batch_size, 500, 'write_batch_size'),
    numberDataType,
    cdcDeletionMode,
    trimSpace,
    retentionPeriodDays,
  };
}

function buildSnowflakeDestinationStreams(
  catalog: ConfiguredAirbyteCatalog,
  settings: SnowflakeDestinationSettings,
): SnowflakeDestinationStream[] {
  const usedTargets = new Set<string>();
  return catalog.streams.map((configured) => {
    const mode = configured.destination_sync_mode;
    if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
      throw new ConfigurationError(`Snowflake destination does not support ${mode}`);
    }
    const fullRefresh = configured.sync_mode === 'full_refresh';
    if (mode === 'overwrite' && !fullRefresh) {
      throw new ConfigurationError(`Snowflake overwrite stream ${configured.stream.name} must use full_refresh mode`);
    }
    const name = configured.destination_object_name ?? configured.stream.name;
    if (name.trim().length === 0 || name.includes('\0')) {
      throw new ConfigurationError(`Snowflake destination table name for ${configured.stream.name} is invalid`);
    }
    const schema = configured.stream.namespace ?? settings.connection.schema;
    if (schema === undefined || schema.trim().length === 0 || schema.includes('\0')) {
      throw new ConfigurationError(`Snowflake destination schema for ${configured.stream.name} is invalid`);
    }
    const target: SnowflakeRelation = { schema, name, type: 'BASE TABLE' };
    const targetKey = relationKey(target);
    if (usedTargets.has(targetKey)) {
      throw new ConfigurationError(`Multiple streams target Snowflake table ${schema}.${name}`);
    }
    usedTargets.add(targetKey);

    const properties = snowflakeSchemaProperties(configured.stream.json_schema);
    if (Object.keys(properties).length === 0) {
      throw new ConfigurationError(`Snowflake stream ${configured.stream.name} must include at least one schema field`);
    }
    const requiredFields = destinationRequiredFields(configured.stream.json_schema);
    const reservedNames = new Set([
      '_AIRBYTE_RAW_ID',
      '_AIRBYTE_GENERATION_ID',
      '_AIRBYTE_EXTRACTED_AT',
      '_AIRBYTE_LOADED_AT',
      '_AIRBYTE_META',
      '_AIRBYTE_SEQUENCE',
      '_AIRBYTE_IS_DELETED',
      '_AIRBYTE_IS_TRUNCATE',
    ]);
    for (const name of Object.keys(properties)) {
      if (name.length === 0 || name.includes('\0')) {
        throw new ConfigurationError(`Snowflake stream ${configured.stream.name} has an invalid field name`);
      }
      if (reservedNames.has(name.toUpperCase())) {
        throw new ConfigurationError(`Snowflake stream ${configured.stream.name} uses reserved field ${name}`);
      }
    }
    const fields = Object.entries(properties).map(([fieldName, schema]) => ({
      name: fieldName,
      sqlType: snowflakeDestinationSqlType(schema, settings.numberDataType),
      nullable: !requiredFields.has(fieldName) || snowflakeSchemaTypes(schema).includes('null'),
      isCdcDeletedAt: fieldName.toLowerCase() === '_ab_cdc_deleted_at',
      isCdcTruncate: fieldName.toLowerCase() === '_ab_cdc_truncate',
    }));
    const primaryKey = mode === 'append_dedup'
      ? snowflakeDestinationPrimaryKey(configured, properties)
      : [];
    const generationId = nonNegativeInteger(configured.generation_id, 0, 'generation_id');
    const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 0, 'minimum_generation_id');
    if (minimumGenerationId > generationId) {
      throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
    }
    const staged = mode === 'overwrite' || (mode === 'append_dedup' && fullRefresh);
    return {
      configured,
      target,
      fields,
      primaryKey,
      generationId,
      minimumGenerationId,
      mode,
      fullRefresh,
      staged,
      stagingTable: undefined,
      pending: [],
      sequence: 0,
    };
  });
}


function snowflakeSchemaTypes(schema: JsonObject): string[] {
  if (Array.isArray(schema.type)) {
    return schema.type.filter((type): type is string => typeof type === 'string');
  }
  return typeof schema.type === 'string' ? [schema.type] : [];
}

function snowflakeDestinationSqlType(schema: JsonObject, numberDataType: 'FLOAT' | 'NUMBER(38,9)'): string {
  const types = snowflakeSchemaTypes(schema).filter((type) => type !== 'null');
  if (types.length !== 1) return 'VARIANT';
  const type = types[0];
  if (type === 'object' || type === 'array') return 'VARIANT';
  if (type === 'boolean') return 'BOOLEAN';
  if (type === 'integer') return 'NUMBER(38,0)';
  if (type === 'number') return numberDataType;
  const airbyteType = typeof schema.airbyte_type === 'string' ? schema.airbyte_type.toLowerCase() : '';
  if (airbyteType === 'timestamp_with_timezone') return 'TIMESTAMP_TZ';
  if (airbyteType === 'timestamp_without_timezone') return 'TIMESTAMP_NTZ';
  if (airbyteType === 'time_without_timezone') return 'TIME';
  if (airbyteType === 'big_integer' || airbyteType === 'big_number' || airbyteType === 'time_with_timezone') return 'VARCHAR';
  if (schema.format === 'date') return 'DATE';
  if (schema.format === 'time') return 'TIME';
  if (schema.format === 'date-time') return 'TIMESTAMP_TZ';
  return 'VARCHAR';
}

function snowflakeDestinationPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (paths === undefined || paths.length === 0) {
    throw new ConfigurationError(`Snowflake append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`Snowflake primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const key = path[0];
    const schema = properties[key];
    if (schema === undefined) {
      throw new ConfigurationError(`Snowflake primary key ${key} is not present in stream ${configured.stream.name}`);
    }
    const types = snowflakeSchemaTypes(schema);
    if (types.includes('null') || types.includes('object') || types.includes('array') || types.length !== 1) {
      throw new ConfigurationError(`Snowflake primary key ${key} must use a non-null scalar type`);
    }
    if (keys.includes(key)) {
      throw new ConfigurationError(`Snowflake primary key ${key} is listed more than once`);
    }
    keys.push(key);
  }
  return keys;
}

function snowflakeDescriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([namespace ?? null, name]);
}

function snowflakeTemporaryTableName(): string {
  return `AIRBYTE_TMP_${randomUUID().replaceAll('-', '')}`;
}

function snowflakeStageSegment(stream: SnowflakeDestinationStream): string {
  const safeName = `${stream.target.schema}_${stream.target.name}`
    .replace(/[^A-Za-z0-9_-]/gu, '_')
    .slice(0, 120);
  return safeName.length === 0 ? 'stream' : safeName;
}

function snowflakeStageLocation(settings: SnowflakeDestinationSettings): string {
  return `@${qualifiedSnowflakeTarget(settings.connection.database, {
    schema: settings.internalSchema,
    name: 'AIRBYTE_STAGE',
    type: 'STAGE',
  })}`;
}

function quoteSnowflakeLiteral(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

function snowflakeVariantPathKey(key: string): string {
  return `[${JSON.stringify(key)}]`;
}

function qualifiedSnowflakeTarget(database: string, relation: SnowflakeRelation): string {
  return qualifiedTable(database, relation);
}

function snowflakeExtractedAt(emittedAt: number, stream: SnowflakeDestinationStream): string {
  if (!Number.isSafeInteger(emittedAt) || emittedAt < 0 || Number.isNaN(new Date(emittedAt).getTime())) {
    throw new ConfigurationError(`Snowflake stream ${stream.configured.stream.name} received an invalid emitted_at timestamp`);
  }
  return new Date(emittedAt).toISOString();
}

function snowflakeDestinationData(data: JsonObject, trimSpace: boolean): JsonObject {
  if (!trimSpace) return data;
  return Object.fromEntries(Object.entries(data).map(([name, value]) => [name, trimSnowflakeStringValues(value)])) as JsonObject;
}

function trimSnowflakeStringValues(value: JsonValue): JsonValue {
  if (typeof value === 'string') return value.trim();
  if (Array.isArray(value)) return value.map(trimSnowflakeStringValues);
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([name, item]) => [name, trimSnowflakeStringValues(item)])) as JsonObject;
  }
  return value;
}

function snowflakeRecordIsDeleted(stream: SnowflakeDestinationStream, data: JsonObject): boolean {
  const deletedAt = stream.fields.some((field) => field.isCdcDeletedAt)
    ? snowflakeCdcFieldValue(data, '_ab_cdc_deleted_at')
    : undefined;
  return deletedAt !== undefined && deletedAt !== null;
}

function snowflakeRecordIsTruncate(stream: SnowflakeDestinationStream, data: JsonObject): boolean {
  return stream.fields.some((field) => field.isCdcTruncate)
    && snowflakeCdcFieldValue(data, '_ab_cdc_truncate') === true;
}

function snowflakeCdcFieldValue(data: JsonObject, name: string): JsonValue | undefined {
  const exact = getJsonProperty(data, name);
  if (exact !== undefined) return exact;
  const actualName = Object.keys(data).find((field) => field.toUpperCase() === name.toUpperCase());
  return actualName === undefined ? undefined : getJsonProperty(data, actualName);
}

function assertSnowflakePrimaryKeyData(stream: SnowflakeDestinationStream, data: JsonObject): void {
  for (const key of stream.primaryKey) {
    if (!Object.hasOwn(data, key) || data[key] === null) {
      throw new ConfigurationError(`Snowflake append_dedup record is missing primary key ${key}`);
    }
  }
}

function nonNegativeInteger(value: JsonValue | number | null | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${name} must be a non-negative safe integer`);
  }
  return resolved;
}

async function executeSnowflakeCommand(
  connection: Connection,
  sqlText: string,
  binds: (string | number | boolean | null)[],
  signal?: AbortSignal,
): Promise<void> {
  const statement = await executeStatement(connection, sqlText, binds, signal);
  for await (const _row of streamRows(statement, signal)) {
    throwIfAborted(signal);
  }
}

async function ensureSnowflakeDestinationSchema(
  connection: Connection,
  database: string,
  schema: string,
  signal?: AbortSignal,
): Promise<void> {
  await executeSnowflakeCommand(
    connection,
    `CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(database)}.${quoteIdentifier(schema)}`,
    [],
    signal,
  );
}

async function snowflakeDestinationTableExists(
  connection: Connection,
  database: string,
  relation: SnowflakeRelation,
  signal?: AbortSignal,
): Promise<boolean> {
  const rows = await collectRows(
    await executeStatement(
      connection,
      `SELECT 1 AS TABLE_EXISTS FROM ${quoteIdentifier(database)}.INFORMATION_SCHEMA.TABLES
       WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE IN ('BASE TABLE', 'TEMPORARY TABLE') LIMIT 1`,
      [relation.schema, relation.name],
      signal,
    ),
    signal,
  );
  return rows.length > 0;
}

async function createSnowflakeDestinationTable(
  connection: Connection,
  settings: SnowflakeDestinationSettings,
  stream: SnowflakeDestinationStream,
  tableName: string,
  includeDedupColumns: boolean,
  signal?: AbortSignal,
): Promise<void> {
  const relation = { ...stream.target, name: tableName };
  const definitions = [
    `${quoteIdentifier('_AIRBYTE_RAW_ID')} VARCHAR`,
    `${quoteIdentifier('_AIRBYTE_GENERATION_ID')} NUMBER(38,0)`,
    `${quoteIdentifier('_AIRBYTE_EXTRACTED_AT')} TIMESTAMP_TZ`,
    `${quoteIdentifier('_AIRBYTE_LOADED_AT')} TIMESTAMP_TZ`,
    `${quoteIdentifier('_AIRBYTE_META')} VARIANT`,
    ...stream.fields.map((field) => `${quoteIdentifier(field.name)} ${field.sqlType}`),
    ...(includeDedupColumns
      ? [
        `${quoteIdentifier('_AIRBYTE_SEQUENCE')} NUMBER(38,0)`,
        `${quoteIdentifier('_AIRBYTE_IS_DELETED')} BOOLEAN`,
        `${quoteIdentifier('_AIRBYTE_IS_TRUNCATE')} BOOLEAN`,
      ]
      : []),
  ];
  await executeSnowflakeCommand(
    connection,
    `CREATE TABLE IF NOT EXISTS ${qualifiedSnowflakeTarget(settings.connection.database, relation)}
     (${definitions.join(', ')}) DATA_RETENTION_TIME_IN_DAYS = ${settings.retentionPeriodDays}`,
    [],
    signal,
  );
  const existingRows = await collectRows(
    await executeStatement(
      connection,
      `SELECT COLUMN_NAME FROM ${quoteIdentifier(settings.connection.database)}.INFORMATION_SCHEMA.COLUMNS
       WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`,
      [relation.schema, relation.name],
      signal,
    ),
    signal,
  );
  const existingNames = new Set(existingRows.map((row) => requiredRowString(row, 'COLUMN_NAME')));
  const expectedColumns = [
    { name: '_AIRBYTE_RAW_ID', type: 'VARCHAR' },
    { name: '_AIRBYTE_GENERATION_ID', type: 'NUMBER(38,0)' },
    { name: '_AIRBYTE_EXTRACTED_AT', type: 'TIMESTAMP_TZ' },
    { name: '_AIRBYTE_LOADED_AT', type: 'TIMESTAMP_TZ' },
    { name: '_AIRBYTE_META', type: 'VARIANT' },
    ...stream.fields.map((field) => ({ name: field.name, type: field.sqlType })),
    ...(includeDedupColumns
      ? [
        { name: '_AIRBYTE_SEQUENCE', type: 'NUMBER(38,0)' },
        { name: '_AIRBYTE_IS_DELETED', type: 'BOOLEAN' },
        { name: '_AIRBYTE_IS_TRUNCATE', type: 'BOOLEAN' },
      ]
      : []),
  ];
  for (const column of expectedColumns) {
    throwIfAborted(signal);
    if (existingNames.has(column.name)) continue;
    await executeSnowflakeCommand(
      connection,
      `ALTER TABLE ${qualifiedSnowflakeTarget(settings.connection.database, relation)}
       ADD COLUMN IF NOT EXISTS ${quoteIdentifier(column.name)} ${column.type}`,
      [],
      signal,
    );
  }
}

function snowflakeCopyIntoSql(
  settings: SnowflakeDestinationSettings,
  stream: SnowflakeDestinationStream,
  target: SnowflakeRelation,
  stageLocation: string,
  stagePrefix: string,
  stageFileName: string,
): string {
  const isDeduplicating = stream.mode === 'append_dedup';
  const targetColumns = [
    '_AIRBYTE_RAW_ID',
    '_AIRBYTE_GENERATION_ID',
    '_AIRBYTE_EXTRACTED_AT',
    '_AIRBYTE_LOADED_AT',
    '_AIRBYTE_META',
    ...stream.fields.map((field) => field.name),
    ...(isDeduplicating ? ['_AIRBYTE_SEQUENCE', '_AIRBYTE_IS_DELETED', '_AIRBYTE_IS_TRUNCATE'] : []),
  ];
  const dataPath = "GET_PATH($1, 'data')";
  const expressions = [
    "GET_PATH($1, 'rawId')::VARCHAR",
    "GET_PATH($1, 'generationId')::NUMBER(38,0)",
    "GET_PATH($1, 'extractedAt')::TIMESTAMP_TZ",
    "GET_PATH($1, 'loadedAt')::TIMESTAMP_TZ",
    "GET_PATH($1, 'meta')",
    ...stream.fields.map((field) => (
      `GET_PATH(${dataPath}, ${quoteSnowflakeLiteral(snowflakeVariantPathKey(field.name))})::${field.sqlType}`
    )),
    ...(isDeduplicating
      ? [
        "GET_PATH($1, 'sequence')::NUMBER(38,0)",
        "GET_PATH($1, 'isDeleted')::BOOLEAN",
        "GET_PATH($1, 'isTruncate')::BOOLEAN",
      ]
      : []),
  ];
  return `COPY INTO ${qualifiedSnowflakeTarget(settings.connection.database, target)}
    (${targetColumns.map(quoteIdentifier).join(', ')})
    FROM (SELECT ${expressions.join(', ')} FROM ${stageLocation}/${stagePrefix})
    FILES = (${quoteSnowflakeLiteral(stageFileName)})
    FILE_FORMAT = (TYPE = 'JSON')`;
}

async function mergeSnowflakeDeduplicatedBatch(
  connection: Connection,
  settings: SnowflakeDestinationSettings,
  stream: SnowflakeDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  const stagingName = stream.stagingTable;
  if (stagingName === undefined) throw new ConfigurationError('Snowflake deduplication stage was not created');
  const stage = { ...stream.target, name: stagingName };
  const target = qualifiedSnowflakeTarget(settings.connection.database, stream.target);
  const stageSql = qualifiedSnowflakeTarget(settings.connection.database, stage);
  if (stream.fields.some((field) => field.isCdcTruncate)) {
    const rows = await collectRows(
      await executeStatement(
        connection,
        `SELECT MAX(${quoteIdentifier('_AIRBYTE_SEQUENCE')}) AS LAST_TRUNCATE
         FROM ${stageSql} WHERE ${quoteIdentifier('_AIRBYTE_IS_TRUNCATE')} = TRUE`,
        [],
        signal,
      ),
      signal,
    );
    const rawSequence = rows.length === 0 ? undefined : rowValue(rows[0] as Record<string, unknown>, 'LAST_TRUNCATE');
    if (rawSequence !== undefined && rawSequence !== null) {
      const sequence = Number(rawSequence);
      await executeSnowflakeCommand(connection, `TRUNCATE TABLE ${target}`, [], signal);
      await executeSnowflakeCommand(
        connection,
        `DELETE FROM ${stageSql} WHERE ${quoteIdentifier('_AIRBYTE_SEQUENCE')} <= ${sequence}`,
        [],
        signal,
      );
    }
  }

  const primaryKey = stream.primaryKey.map((field) => `T.${quoteIdentifier(field)} = S.${quoteIdentifier(field)}`).join(' AND ');
  const columns = [
    '_AIRBYTE_RAW_ID',
    '_AIRBYTE_GENERATION_ID',
    '_AIRBYTE_EXTRACTED_AT',
    '_AIRBYTE_LOADED_AT',
    '_AIRBYTE_META',
    ...stream.fields.map((field) => field.name),
  ];
  const updates = columns
    .filter((column) => !stream.primaryKey.includes(column))
    .map((column) => `T.${quoteIdentifier(column)} = S.${quoteIdentifier(column)}`);
  const deletedPredicate = settings.cdcDeletionMode === 'Hard delete'
    ? `S.${quoteIdentifier('_AIRBYTE_IS_DELETED')} = TRUE`
    : undefined;
  const matched = deletedPredicate === undefined
    ? ''
    : ` WHEN MATCHED AND ${deletedPredicate} THEN DELETE`;
  const insertPredicate = deletedPredicate === undefined ? '' : ` AND NOT ${deletedPredicate}`;
  const source = `(SELECT * FROM ${stageSql}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY ${stream.primaryKey.map(quoteIdentifier).join(', ')}
      ORDER BY ${quoteIdentifier('_AIRBYTE_SEQUENCE')} DESC) = 1)`;
  await executeSnowflakeCommand(
    connection,
    `MERGE INTO ${target} T USING ${source} S ON ${primaryKey}
      ${matched}
      WHEN MATCHED THEN UPDATE SET ${updates.join(', ')}
      WHEN NOT MATCHED${insertPredicate} THEN INSERT (${columns.map(quoteIdentifier).join(', ')})
        VALUES (${columns.map((column) => `S.${quoteIdentifier(column)}`).join(', ')})`,
    [],
    signal,
  );
}

async function finalizeSnowflakeStagedStream(
  connection: Connection,
  settings: SnowflakeDestinationSettings,
  stream: SnowflakeDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  const stageName = stream.stagingTable;
  if (stageName === undefined) return;
  const stage = { ...stream.target, name: stageName };
  const stageSql = qualifiedSnowflakeTarget(settings.connection.database, stage);
  if (stream.mode === 'overwrite') {
    await replaceSnowflakeDestinationTable(connection, settings, stream.target, stage, signal);
    return;
  }

  const candidate = { ...stream.target, name: snowflakeTemporaryTableName() };
  let replacementInstalled = false;
  try {
    await createSnowflakeDestinationTable(connection, settings, stream, candidate.name, false, signal);
    const columns = [
      '_AIRBYTE_RAW_ID',
      '_AIRBYTE_GENERATION_ID',
      '_AIRBYTE_EXTRACTED_AT',
      '_AIRBYTE_LOADED_AT',
      '_AIRBYTE_META',
      ...stream.fields.map((field) => field.name),
    ];
    const truncateFilter = stream.fields.some((field) => field.isCdcTruncate)
      ? `WHERE ${quoteIdentifier('_AIRBYTE_SEQUENCE')} > COALESCE((
          SELECT MAX(${quoteIdentifier('_AIRBYTE_SEQUENCE')}) FROM ${stageSql}
          WHERE ${quoteIdentifier('_AIRBYTE_IS_TRUNCATE')} = TRUE
        ), -1)`
      : '';
    const hardDeleteFilter = settings.cdcDeletionMode === 'Hard delete'
      ? ` AND ${quoteIdentifier('_AIRBYTE_IS_DELETED')} = FALSE`
      : '';
    await executeSnowflakeCommand(
      connection,
      `INSERT INTO ${qualifiedSnowflakeTarget(settings.connection.database, candidate)}
       (${columns.map(quoteIdentifier).join(', ')})
       SELECT ${columns.map(quoteIdentifier).join(', ')} FROM ${stageSql}
       ${truncateFilter}
       QUALIFY ROW_NUMBER() OVER (PARTITION BY ${stream.primaryKey.map(quoteIdentifier).join(', ')}
         ORDER BY ${quoteIdentifier('_AIRBYTE_SEQUENCE')} DESC) = 1${hardDeleteFilter}`,
      [],
      signal,
    );
    await replaceSnowflakeDestinationTable(connection, settings, stream.target, candidate, signal);
    replacementInstalled = true;
  } finally {
    if (!replacementInstalled) {
      await executeSnowflakeCommand(
        connection,
        `DROP TABLE IF EXISTS ${qualifiedSnowflakeTarget(settings.connection.database, candidate)}`,
        [],
      ).catch(() => undefined);
    }
    await executeSnowflakeCommand(connection, `DROP TABLE IF EXISTS ${stageSql}`, [], signal).catch(() => undefined);
  }
}

async function replaceSnowflakeDestinationTable(
  connection: Connection,
  settings: SnowflakeDestinationSettings,
  target: SnowflakeRelation,
  candidate: SnowflakeRelation,
  signal?: AbortSignal,
): Promise<void> {
  if (await snowflakeDestinationTableExists(connection, settings.connection.database, target, signal)) {
    await executeSnowflakeCommand(
      connection,
      `ALTER TABLE ${qualifiedSnowflakeTarget(settings.connection.database, candidate)}
       SWAP WITH ${qualifiedSnowflakeTarget(settings.connection.database, target)}`,
      [],
      signal,
    );
    await executeSnowflakeCommand(
      connection,
      `DROP TABLE ${qualifiedSnowflakeTarget(settings.connection.database, candidate)}`,
      [],
      signal,
    );
  } else {
    await executeSnowflakeCommand(
      connection,
      `ALTER TABLE ${qualifiedSnowflakeTarget(settings.connection.database, candidate)}
       RENAME TO ${qualifiedSnowflakeTarget(settings.connection.database, target)}`,
      [],
      signal,
    );
  }
}

function parseSnowflakeConfiguration(config: JsonObject): SnowflakeSettings {
  const host = normalizeSnowflakeHost(requiredString(config, 'host'));
  const role = requiredString(config, 'role');
  const warehouse = requiredString(config, 'warehouse');
  const database = requiredString(config, 'database');
  const schemaValue = optionalString(config.schema);
  const credentialsValue = config.credentials;
  if (!isObject(credentialsValue)) {
    throw new ConfigurationError('Configuration field credentials must select a Snowflake authentication method');
  }
  const authType = requiredString(credentialsValue, 'auth_type');
  let credentials: SnowflakeCredentials;
  if (authType === 'Key Pair Authentication') {
    credentials = {
      authType,
      username: requiredString(credentialsValue, 'username'),
      privateKey: requiredString(credentialsValue, 'private_key'),
      ...(optionalString(credentialsValue.private_key_password) === undefined
        ? {}
        : { privateKeyPassword: optionalString(credentialsValue.private_key_password) as string }),
    };
  } else if (authType === 'Programmatic Access Token') {
    credentials = {
      authType,
      token: requiredString(credentialsValue, 'programmatic_access_token'),
    };
  } else if (authType === 'username/password') {
    credentials = {
      authType,
      username: requiredString(credentialsValue, 'username'),
      password: requiredString(credentialsValue, 'password'),
    };
  } else {
    throw new ConfigurationError(`Unsupported Snowflake authentication method ${authType}`);
  }

  const checkPrivileges = config.check_privileges === undefined
    ? true
    : config.check_privileges;
  if (typeof checkPrivileges !== 'boolean') {
    throw new ConfigurationError('Configuration field check_privileges must be a boolean');
  }

  return {
    host,
    role,
    warehouse,
    database,
    ...(schemaValue === undefined ? {} : { schema: schemaValue }),
    credentials,
    connectionTimeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    fetchSize: positiveInteger(config.fetch_size, 1000, 'fetch_size'),
    checkPrivileges,
    sessionParameters: parseSessionParameters(optionalString(config.jdbc_url_params)),
  };
}

function normalizeSnowflakeHost(raw: string): string {
  let host = raw.trim().replace(/^https?:\/\//iu, '').replace(/\/$/u, '').replace(/:443$/u, '');
  if (host.length === 0 || /[\s/@?#:]/u.test(host) || host.includes('://')) {
    throw new ConfigurationError('Snowflake host must contain only the account host domain');
  }
  host = host.toLowerCase();
  return host;
}

function parseSessionParameters(raw: string | undefined): Record<string, string> {
  if (raw === undefined || raw.trim().length === 0) return {};
  const parameters: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const item of raw.split('&')) {
    if (item.trim().length === 0) continue;
    const separator = item.indexOf('=');
    if (separator <= 0) throw new ConfigurationError('Snowflake session parameters must use key=value pairs');
    const name = decodeURIComponent(item.slice(0, separator).trim()).toUpperCase();
    const value = decodeURIComponent(item.slice(separator + 1).trim());
    if (!/^[A-Z][A-Z0-9_]*$/u.test(name)) {
      throw new ConfigurationError(`Snowflake session parameter ${name} contains unsupported characters`);
    }
    parameters[name] = value;
  }
  return parameters;
}

function snowflakeConnectionOptions(settings: SnowflakeSettings): ConnectionOptions {
  const common = {
    host: settings.host,
    role: settings.role,
    warehouse: settings.warehouse,
    database: settings.database,
    ...(settings.schema === undefined ? {} : { schema: settings.schema }),
    timeout: settings.connectionTimeoutMs,
    streamResult: true,
    rowStreamHighWaterMark: settings.fetchSize,
    rowMode: 'object' as const,
    fetchAsString: ['Number', 'Date', 'JSON'] as DataType[],
    validateDefaultParameters: true,
    application: 'airbyte-typescript',
  };
  if (settings.credentials.authType === 'Key Pair Authentication') {
    return {
      ...common,
      username: settings.credentials.username,
      authenticator: 'SNOWFLAKE_JWT',
      privateKey: settings.credentials.privateKey,
      ...(settings.credentials.privateKeyPassword === undefined
        ? {}
        : { privateKeyPass: settings.credentials.privateKeyPassword }),
    };
  }
  if (settings.credentials.authType === 'Programmatic Access Token') {
    return {
      ...common,
      authenticator: 'PROGRAMMATIC_ACCESS_TOKEN',
      token: settings.credentials.token,
    };
  }
  return {
    ...common,
    username: settings.credentials.username,
    password: settings.credentials.password,
    authenticator: 'SNOWFLAKE',
  };
}

async function connectSnowflake(
  settings: SnowflakeSettings,
  signal?: AbortSignal,
): Promise<SnowflakeSourceClient> {
  throwIfAborted(signal);
  const { default: snowflake } = await import('snowflake-sdk').catch(connectorDriverError('snowflake'));
  throwIfAborted(signal);
  const connection = snowflake.createConnection(snowflakeConnectionOptions(settings));
  const abortConnection = (): void => connection.destroy(() => undefined);
  signal?.addEventListener('abort', abortConnection, { once: true });
  try {
    await connection.connectAsync();
    throwIfAborted(signal);
    for (const [name, value] of Object.entries(settings.sessionParameters)) {
      throwIfAborted(signal);
      await executeStatement(
        connection,
        `ALTER SESSION SET ${name} = '${value.replaceAll("'", "''")}'`,
        [],
        signal,
      );
    }
    return { connection };
  } catch (error) {
    await closeSnowflake({ connection });
    throw error;
  } finally {
    signal?.removeEventListener('abort', abortConnection);
  }
}

async function closeSnowflake(client: SnowflakeSourceClient | undefined): Promise<void> {
  if (client === undefined) return;
  await new Promise<void>((resolveClose) => {
    client.connection.destroy(() => resolveClose());
  });
}

function executeStatement(
  connection: Connection,
  sqlText: string,
  binds: (string | number | boolean | null)[],
  signal?: AbortSignal,
): Promise<RowStatement> {
  throwIfAborted(signal);
  let statement: RowStatement | undefined;
  let resolveStatement: ((value: RowStatement) => void) | undefined;
  let rejectStatement: ((error: Error) => void) | undefined;
  const result = new Promise<RowStatement>((resolve, reject) => {
    resolveStatement = resolve;
    rejectStatement = reject;
  });
  const cancelStatement = (): void => statement?.cancel(() => undefined);
  signal?.addEventListener('abort', cancelStatement, { once: true });
  try {
    statement = connection.execute({
      sqlText,
      ...(binds.length === 0 ? {} : { binds }),
      complete: (error, completed) => {
        if (error !== undefined) rejectStatement?.(error);
        else resolveStatement?.(completed as RowStatement);
      },
    }) as RowStatement;
  } catch (error) {
    rejectStatement?.(asError(error));
  }
  if (signal?.aborted) cancelStatement();
  return result.finally(() => signal?.removeEventListener('abort', cancelStatement));
}

async function* streamRows(
  statement: RowStatement,
  signal?: AbortSignal,
): AsyncGenerator<Record<string, unknown>> {
  throwIfAborted(signal);
  const stream = statement.streamRows();
  const abortRead = (): void => {
    statement.cancel(() => undefined);
    stream.destroy(abortReason(signal));
  };
  signal?.addEventListener('abort', abortRead, { once: true });
  try {
    for await (const row of stream) {
      throwIfAborted(signal);
      if (!isObject(row)) throw new ConfigurationError('Snowflake returned a row that is not an object');
      yield row;
    }
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    throw error;
  } finally {
    signal?.removeEventListener('abort', abortRead);
    stream.destroy();
  }
}

async function listRelations(
  connection: Connection,
  settings: SnowflakeSettings,
  signal?: AbortSignal,
): Promise<SnowflakeRelation[]> {
  const schemaFilter = settings.schema === undefined ? '' : ' AND TABLE_SCHEMA = ?';
  const rows = await collectRows(
    await executeStatement(
      connection,
      `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE
       FROM ${quoteIdentifier(settings.database)}.INFORMATION_SCHEMA.TABLES
       WHERE UPPER(TABLE_SCHEMA) <> 'INFORMATION_SCHEMA'
         AND TABLE_TYPE IN ('BASE TABLE', 'VIEW')${schemaFilter}
       ORDER BY TABLE_SCHEMA, TABLE_NAME`,
      settings.schema === undefined ? [] : [settings.schema],
      signal,
    ),
    signal,
  );
  return rows.map((row) => ({
    schema: requiredRowString(row, 'TABLE_SCHEMA'),
    name: requiredRowString(row, 'TABLE_NAME'),
    type: requiredRowString(row, 'TABLE_TYPE'),
  }));
}

async function listColumns(
  connection: Connection,
  settings: SnowflakeSettings,
  signal?: AbortSignal,
): Promise<SnowflakeColumn[]> {
  const schemaFilter = settings.schema === undefined ? '' : ' AND TABLE_SCHEMA = ?';
  const rows = await collectRows(
    await executeStatement(
      connection,
      `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE,
              ORDINAL_POSITION, NUMERIC_PRECISION, NUMERIC_SCALE
       FROM ${quoteIdentifier(settings.database)}.INFORMATION_SCHEMA.COLUMNS
       WHERE UPPER(TABLE_SCHEMA) <> 'INFORMATION_SCHEMA'${schemaFilter}
       ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
      settings.schema === undefined ? [] : [settings.schema],
      signal,
    ),
    signal,
  );
  return rows.map((row) => {
    const precision = optionalNumericRowValue(row, 'NUMERIC_PRECISION');
    const scale = optionalNumericRowValue(row, 'NUMERIC_SCALE');
    return {
      schema: requiredRowString(row, 'TABLE_SCHEMA'),
      table: requiredRowString(row, 'TABLE_NAME'),
      name: requiredRowString(row, 'COLUMN_NAME'),
      dataType: requiredRowString(row, 'DATA_TYPE').toUpperCase(),
      nullable: String(rowValue(row, 'IS_NULLABLE')).toUpperCase() === 'YES',
      ordinal: numericRowValue(row, 'ORDINAL_POSITION'),
      ...(precision === undefined ? {} : { precision }),
      ...(scale === undefined ? {} : { scale }),
    };
  });
}

async function listPrimaryKeys(
  connection: Connection,
  settings: SnowflakeSettings,
  signal?: AbortSignal,
): Promise<Map<string, string[]>> {
  const schemaFilter = settings.schema === undefined ? '' : ' AND k.TABLE_SCHEMA = ?';
  const rows = await collectRows(
    await executeStatement(
      connection,
      `SELECT k.TABLE_SCHEMA, k.TABLE_NAME, k.COLUMN_NAME, k.ORDINAL_POSITION
       FROM ${quoteIdentifier(settings.database)}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
       JOIN ${quoteIdentifier(settings.database)}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
         ON tc.CONSTRAINT_CATALOG = k.CONSTRAINT_CATALOG
        AND tc.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA
        AND tc.CONSTRAINT_NAME = k.CONSTRAINT_NAME
        AND tc.TABLE_SCHEMA = k.TABLE_SCHEMA
        AND tc.TABLE_NAME = k.TABLE_NAME
       WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'${schemaFilter}
       ORDER BY k.TABLE_SCHEMA, k.TABLE_NAME, k.ORDINAL_POSITION`,
      settings.schema === undefined ? [] : [settings.schema],
      signal,
    ),
    signal,
  );
  const result = new Map<string, string[]>();
  for (const row of rows) {
    const key = relationKey({
      schema: requiredRowString(row, 'TABLE_SCHEMA'),
      name: requiredRowString(row, 'TABLE_NAME'),
    });
    const names = result.get(key) ?? [];
    names.push(requiredRowString(row, 'COLUMN_NAME'));
    result.set(key, names);
  }
  return result;
}

async function readableColumns(
  connection: Connection,
  database: string,
  relation: SnowflakeRelation,
  columns: SnowflakeColumn[],
  signal?: AbortSignal,
): Promise<SnowflakeColumn[]> {
  if (columns.length === 0) return [];
  const allColumns = columns.map((column) => quoteIdentifier(column.name)).join(', ');
  try {
    await executeStatement(
      connection,
      `SELECT ${allColumns} FROM ${qualifiedTable(database, relation)} LIMIT 0`,
      [],
      signal,
    );
    return columns;
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    const readable: SnowflakeColumn[] = [];
    for (const column of columns) {
      throwIfAborted(signal);
      try {
        await executeStatement(
          connection,
          `SELECT ${quoteIdentifier(column.name)} FROM ${qualifiedTable(database, relation)} LIMIT 0`,
          [],
          signal,
        );
        readable.push(column);
      } catch (columnError) {
        if (signal?.aborted) throw abortReason(signal);
        void columnError;
      }
    }
    if (readable.length === 0 && error instanceof ConfigurationError) throw error;
    return readable;
  }
}

function selectRelations(config: JsonObject, relations: SnowflakeRelation[]): SnowflakeRelation[] {
  const configured = config.table_names;
  if (configured === undefined) return relations;
  if (!Array.isArray(configured)
    || !configured.every((name) => typeof name === 'string' && name.trim().length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of non-empty table names');
  }
  return (configured as string[]).map((requested) => {
    const name = requested.trim();
    const separator = name.indexOf('.');
    const matches = separator < 0
      ? relations.filter((relation) => relation.name === name)
      : relations.filter((relation) => relation.schema === name.slice(0, separator)
        && relation.name === name.slice(separator + 1));
    if (matches.length === 0) throw new ConfigurationError(`Snowflake table or view ${name} was not found`);
    if (matches.length > 1) throw new ConfigurationError(`Snowflake table name ${name} is ambiguous; use schema.table`);
    return matches[0] as SnowflakeRelation;
  });
}

function configuredRelation(
  configured: ConfiguredAirbyteStream,
  relations: SnowflakeRelation[],
  relationByKey: Map<string, SnowflakeRelation>,
): SnowflakeRelation {
  const namespace = configured.stream.namespace;
  if (namespace !== undefined && namespace !== null) {
    const exact = relationByKey.get(relationKey({ schema: namespace, name: configured.stream.name }));
    if (exact !== undefined) return exact;
  }
  const matches = relations.filter((relation) => relation.name === configured.stream.name);
  if (matches.length === 1) return matches[0] as SnowflakeRelation;
  throw new ConfigurationError(`Snowflake stream ${configured.stream.name} is not available`);
}

function parseCursorFields(value: JsonValue | undefined): Record<string, string> {
  const result: Record<string, string> = Object.create(null) as Record<string, string>;
  if (value === undefined) return result;
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field cursor_fields must map stream names to column names');
  }
  for (const [stream, field] of Object.entries(value)) {
    if (stream.trim().length === 0 || typeof field !== 'string' || field.trim().length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map non-empty stream names to column names');
    }
    result[stream] = field.trim();
  }
  return result;
}

async function maximumCursor(
  connection: Connection,
  database: string,
  relation: SnowflakeRelation,
  column: SnowflakeColumn,
  signal?: AbortSignal,
): Promise<unknown> {
  const rows = await collectRows(
    await executeStatement(
      connection,
      `SELECT MAX(${quoteIdentifier(column.name)}) AS AIRBYTE_MAX_CURSOR FROM ${qualifiedTable(database, relation)}`,
      [],
      signal,
    ),
    signal,
  );
  return rows.length === 0 ? undefined : rowValue(rows[0] as Record<string, unknown>, 'AIRBYTE_MAX_CURSOR');
}

async function collectRows(
  statement: RowStatement,
  signal?: AbortSignal,
): Promise<Record<string, unknown>[]> {
  const rows: Record<string, unknown>[] = [];
  for await (const row of streamRows(statement, signal)) rows.push(row);
  return rows;
}

function groupColumns(columns: SnowflakeColumn[]): Map<string, SnowflakeColumn[]> {
  const grouped = new Map<string, SnowflakeColumn[]>();
  for (const column of columns) {
    const key = relationKey({ schema: column.schema, name: column.table });
    const values = grouped.get(key) ?? [];
    values.push(column);
    grouped.set(key, values);
  }
  return grouped;
}

function relationKey(relation: Pick<SnowflakeRelation, 'schema' | 'name'>): string {
  return JSON.stringify([relation.schema, relation.name]);
}

function findColumn(columns: SnowflakeColumn[], requested: string): SnowflakeColumn | undefined {
  return columns.find((column) => column.name === requested)
    ?? columns.find((column) => column.name.toUpperCase() === requested.toUpperCase());
}

function validateCursorColumn(column: SnowflakeColumn, relation: SnowflakeRelation): void {
  const type = normalizeDataType(column.dataType);
  const supported = new Set([
    'DATE', 'TIME', 'TIMESTAMP_NTZ', 'TIMESTAMP_LTZ', 'TIMESTAMP_TZ',
    'NUMBER', 'FLOAT', 'VARCHAR',
  ]);
  if (!supported.has(type)) {
    throw new ConfigurationError(
      `Snowflake cursor ${relation.schema}.${relation.name}.${column.name} must use a date, time, timestamp, numeric, or string column`,
    );
  }
  if (type === 'NUMBER') {
    snowflakeNumberCursorType(column);
  }
}

function snowflakeNumberCursorType(column: SnowflakeColumn): string {
  const { precision, scale } = column;
  if (precision === undefined || scale === undefined
    || !Number.isSafeInteger(precision) || !Number.isSafeInteger(scale)
    || precision < 1 || precision > 38 || scale < 0 || scale > 37 || scale > precision) {
    throw new ConfigurationError(
      `Snowflake cursor ${column.schema}.${column.table}.${column.name} requires valid numeric precision and scale metadata`,
    );
  }
  return `NUMBER(${precision}, ${scale})`;
}

function cursorSqlType(column: SnowflakeColumn): string {
  const type = normalizeDataType(column.dataType);
  if (type === 'NUMBER') return snowflakeNumberCursorType(column);
  if (type === 'FLOAT') return 'FLOAT';
  if (type === 'DATE') return 'DATE';
  if (type === 'TIME') return 'TIME';
  if (type === 'TIMESTAMP_NTZ') return 'TIMESTAMP_NTZ';
  if (type === 'TIMESTAMP_LTZ') return 'TIMESTAMP_LTZ';
  if (type === 'TIMESTAMP_TZ') return 'TIMESTAMP_TZ';
  return 'VARCHAR';
}

function cursorBindValue(value: JsonValue, column: SnowflakeColumn): string | number {
  if (typeof value === 'number') {
    return normalizeDataType(column.dataType) === 'NUMBER' ? String(value) : value;
  }
  if (typeof value === 'string') return value;
  throw new ConfigurationError('Saved Snowflake cursor must be a string or number');
}

function supportedCursorValue(
  value: JsonValue,
  relation: SnowflakeRelation,
  column: SnowflakeColumn,
): JsonValue {
  if (typeof value === 'string' || typeof value === 'number') return value;
  throw new ConfigurationError(`Saved Snowflake cursor for ${relation.schema}.${relation.name}.${column.name} must be a string or number`);
}

function snowflakeCursorValue(value: unknown, column: SnowflakeColumn): JsonValue | undefined {
  if (value === null || value === undefined) return undefined;
  const type = normalizeDataType(column.dataType);
  if (type === 'NUMBER' || type === 'FLOAT') return snowflakeNumericValue(value, column);
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string') return normalizeTemporalCursor(value);
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  return String(value);
}

function compareCursorValues(left: JsonValue, right: JsonValue, column: SnowflakeColumn): number {
  if (normalizeDataType(column.dataType) === 'NUMBER' || normalizeDataType(column.dataType) === 'FLOAT') {
    return compareNumericCursorValues(String(left), String(right));
  }
  const leftText = String(left);
  const rightText = String(right);
  return leftText < rightText ? -1 : leftText > rightText ? 1 : 0;
}

function compareNumericCursorValues(left: string, right: string): number {
  const leftDecimal = parseDecimal(left);
  const rightDecimal = parseDecimal(right);
  if (leftDecimal === undefined || rightDecimal === undefined) {
    const leftNumber = Number(left);
    const rightNumber = Number(right);
    if (leftNumber === rightNumber) return 0;
    if (Number.isNaN(leftNumber)) return Number.isNaN(rightNumber) ? 0 : 1;
    if (Number.isNaN(rightNumber)) return -1;
    return leftNumber < rightNumber ? -1 : 1;
  }
  if (leftDecimal.sign !== rightDecimal.sign) return leftDecimal.sign < rightDecimal.sign ? -1 : 1;
  if (leftDecimal.sign === 0) return 0;
  const leftMagnitude = leftDecimal.digits.length - leftDecimal.scale;
  const rightMagnitude = rightDecimal.digits.length - rightDecimal.scale;
  if (leftMagnitude !== rightMagnitude) {
    return leftMagnitude < rightMagnitude ? -leftDecimal.sign : leftDecimal.sign;
  }
  const targetScale = Math.max(leftDecimal.scale, rightDecimal.scale);
  const leftAligned = leftDecimal.digits.padEnd(
    leftDecimal.digits.length + targetScale - leftDecimal.scale,
    '0',
  );
  const rightAligned = rightDecimal.digits.padEnd(
    rightDecimal.digits.length + targetScale - rightDecimal.scale,
    '0',
  );
  const comparison = leftAligned < rightAligned ? -1 : leftAligned > rightAligned ? 1 : 0;
  return comparison * leftDecimal.sign;
}

function parseDecimal(value: string): { sign: -1 | 0 | 1; digits: string; scale: number } | undefined {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(value.trim());
  if (match === null) return undefined;
  const whole = match[2] ?? '';
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) return undefined;
  let digits = `${whole}${fraction}`.replace(/^0+/u, '');
  if (digits.length === 0) return { sign: 0, digits: '0', scale: 0 };
  let scale = fraction.length - exponent;
  while (digits.endsWith('0')) {
    digits = digits.slice(0, -1);
    scale -= 1;
  }
  return { sign: match[1] === '-' ? -1 : 1, digits, scale };
}

function snowflakeRowToJson(row: Record<string, unknown>, columns: SnowflakeColumn[]): JsonObject {
  const byName = new Map(columns.map((column) => [column.name.toUpperCase(), column]));
  return Object.fromEntries(Object.entries(row).map(([name, value]) => [
    name,
    snowflakeValueToJson(value, byName.get(name.toUpperCase())),
  ])) as JsonObject;
}

function snowflakeValueToJson(value: unknown, column?: SnowflakeColumn): JsonValue {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (column === undefined) return genericJsonValue(value);
  const type = normalizeDataType(column.dataType);
  if (type === 'NUMBER' || type === 'FLOAT') return snowflakeNumericValue(value, column);
  if (type === 'BOOLEAN') {
    if (typeof value === 'boolean') return value;
    return String(value).toLowerCase() === 'true';
  }
  if (type === 'DATE') return normalizeTemporalCursor(String(value));
  if (type === 'TIME') return normalizeTemporalCursor(String(value));
  if (type.startsWith('TIMESTAMP')) return normalizeTemporalCursor(String(value));
  if (['VARIANT', 'OBJECT', 'ARRAY', 'GEOGRAPHY', 'GEOMETRY', 'VECTOR', 'FILE'].includes(type)) {
    return typeof value === 'string' ? value : JSON.stringify(value) ?? String(value);
  }
  return typeof value === 'string' ? value : String(value);
}

function snowflakeNumericValue(value: unknown, column: SnowflakeColumn): JsonValue {
  const text = String(value);
  const significantDigits = text.replace(/[eE].*$/u, '').replace(/[^0-9]/gu, '').replace(/^0+/u, '').length;
  const number = Number(text);
  if (Number.isFinite(number) && significantDigits <= 15) return number;
  if (column.scale === 0 && Number.isSafeInteger(number)) return number;
  return text;
}

function normalizeTemporalCursor(value: string): string {
  return value.trim();
}

function snowflakeColumnSchema(column: SnowflakeColumn): JsonObject {
  const type = normalizeDataType(column.dataType);
  let schemaType: JsonValue = 'string';
  let format: string | undefined;
  if (type === 'BOOLEAN') schemaType = 'boolean';
  else if (type === 'NUMBER' || type === 'FLOAT') schemaType = ['number', 'string'];
  else if (type === 'DATE') format = 'date';
  else if (type === 'TIME') format = 'time';
  else if (type.startsWith('TIMESTAMP')) format = 'date-time';
  return {
    type: column.nullable
      ? Array.isArray(schemaType) ? [...schemaType, 'null'] : [schemaType, 'null']
      : schemaType,
    ...(format === undefined ? {} : { format }),
    ...(type === 'BINARY' || type === 'VARBINARY' ? { contentEncoding: 'base64' } : {}),
  };
}

function normalizeDataType(value: string): string {
  const type = value.toUpperCase().replace(/\s+/gu, ' ').trim().replace(/\s*\([^)]*\)$/u, '');
  if (['DECIMAL', 'DEC', 'NUMERIC', 'INT', 'INTEGER', 'BIGINT', 'SMALLINT', 'TINYINT', 'BYTEINT'].includes(type)) return 'NUMBER';
  if (['DOUBLE', 'DOUBLE PRECISION', 'REAL', 'FLOAT4', 'FLOAT8'].includes(type)) return 'FLOAT';
  if (['CHAR', 'CHARACTER', 'STRING', 'TEXT'].includes(type)) return 'VARCHAR';
  if (['TIMESTAMP', 'TIMESTAMPNTZ', 'DATETIME'].includes(type)) return 'TIMESTAMP_NTZ';
  if (type === 'TIMESTAMPLTZ') return 'TIMESTAMP_LTZ';
  if (type === 'TIMESTAMPTZ') return 'TIMESTAMP_TZ';
  if (['BINARY', 'VARBINARY'].includes(type)) return 'BINARY';
  return type;
}

function qualifiedTable(database: string | undefined, relation: SnowflakeRelation): string {
  return [database, relation.schema, relation.name]
    .filter((value): value is string => value !== undefined)
    .map(quoteIdentifier)
    .join('.');
}

function quoteIdentifier(identifier: string): string {
  return `"${identifier.replaceAll('"', '""')}"`;
}

function rowValue(row: Record<string, unknown>, name: string): unknown {
  const key = Object.keys(row).find((candidate) => candidate.toUpperCase() === name.toUpperCase());
  return key === undefined ? undefined : row[key];
}

function requiredRowString(row: Record<string, unknown>, name: string): string {
  const value = rowValue(row, name);
  if (value === null || value === undefined || String(value).length === 0) {
    throw new ConfigurationError(`Snowflake metadata is missing ${name}`);
  }
  return String(value);
}

function numericRowValue(row: Record<string, unknown>, name: string): number {
  const value = Number(rowValue(row, name));
  if (!Number.isSafeInteger(value) || value < 0) throw new ConfigurationError(`Snowflake metadata ${name} must be a non-negative integer`);
  return value;
}

function optionalNumericRowValue(row: Record<string, unknown>, name: string): number | undefined {
  const raw = rowValue(row, name);
  if (raw === null || raw === undefined || raw === '') return undefined;
  const value = Number(raw);
  return Number.isFinite(value) ? value : undefined;
}

function genericJsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') return value.toString();
  if (Array.isArray(value)) return value.map(genericJsonValue);
  if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, genericJsonValue(item)])) as JsonObject;
  return String(value);
}

function requiredString(config: JsonObject, key: string): string {
  const value = optionalString(config[key]);
  if (value === undefined) throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  return value;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) return undefined;
  return value.trim();
}

function positiveInteger(value: JsonValue | undefined, fallback: number, key: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`Configuration field ${key} must be a positive integer`);
  }
  return value;
}

function abortReason(signal?: AbortSignal): Error {
  if (signal?.reason instanceof Error) return signal.reason;
  return new Error('Snowflake source operation was aborted');
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
