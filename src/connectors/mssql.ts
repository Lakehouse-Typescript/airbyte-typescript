import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomUUID } from 'node:crypto';
import sql from 'mssql';
import type { config as MssqlConfig, ConnectionPool, Request, Transaction } from 'mssql';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { reportCleanupWarning } from '../core/cleanup-warning.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { openSshDatabaseTunnel, sshDatabaseTunnelSpecification } from './ssh-database-tunnel.js';
import type { SshDatabaseTunnel } from './ssh-database-tunnel.js';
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

interface MssqlRelation {
  schema: string;
  name: string;
  kind: 'table' | 'view';
}

interface MssqlCdcCapture {
  captureInstance: string;
  relation: MssqlRelation;
  columns: string[];
}

interface MssqlCdcStreamPlan {
  configured: ConfiguredAirbyteStream;
  relation: MssqlRelation;
  capture: MssqlCdcCapture;
  columns: MssqlColumn[];
  primaryKey: string[];
}

interface MssqlColumn {
  column_name: string;
  data_type: string;
  is_nullable: boolean;
  ordinal_position: number;
  max_length: number;
  numeric_precision: number;
  numeric_scale: number;
}

interface MssqlClient {
  pool: ConnectionPool;
  tunnel?: SshDatabaseTunnel;
  removeAbortListener?: () => void;
}

interface MssqlDestinationTable {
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
  knownColumns: Set<string>;
  knownTargetColumns: Set<string>;
  propertySchemas: Record<string, JsonObject>;
}

interface PendingRecord {
  table: MssqlDestinationTable;
  data: JsonObject;
}

class MssqlTransactionUncertainError extends SyncError {}

const connectionProperties: Record<string, JsonObject> = {
  host: { type: 'string', minLength: 1, description: 'Microsoft SQL Server hostname.' },
  port: { type: 'integer', minimum: 1, maximum: 65535, default: 1433 },
  database: { type: 'string', minLength: 1 },
  username: { type: 'string', minLength: 1 },
  password: { type: 'string', airbyte_secret: true },
  ssl_mode: {
    type: 'string',
    enum: ['disable', 'require', 'verify-full'],
    default: 'verify-full',
    description: 'Encrypt the connection and optionally validate the SQL Server certificate.',
  },
  ssl_ca_certificate: { type: 'string', description: 'PEM certificate authority used for certificate validation.' },
  connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
  request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
  tunnel_method: sshDatabaseTunnelSpecification,
};

const mssqlCdcMetadataSchema: Record<string, JsonObject> = {
  _ab_cdc_lsn: { type: 'string' },
  _ab_cdc_updated_at: { type: 'string', format: 'date-time' },
  _ab_cdc_deleted_at: { type: ['string', 'null'], format: 'date-time' },
};

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['host', 'database', 'username'],
    additionalProperties: false,
    properties: {
      ...connectionProperties,
      replication_method: {
        type: 'object',
        oneOf: [
          {
            type: 'object',
            properties: { method: { type: 'string', enum: ['STANDARD'], default: 'STANDARD' } },
            required: ['method'],
            additionalProperties: true,
          },
          {
            type: 'object',
            properties: { method: { type: 'string', enum: ['CDC'], default: 'CDC' } },
            required: ['method'],
            additionalProperties: true,
          },
        ],
        description: 'Use cursor-based reads or SQL Server Change Data Capture.',
      },
      schemas: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Schemas to discover. By default, user schemas are included.',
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
    required: ['host', 'database', 'username'],
    additionalProperties: false,
    properties: {
      ...connectionProperties,
      default_schema: { type: 'string', minLength: 1, default: 'dbo' },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class MssqlSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MssqlClient | undefined;
    try {
      client = await connectMssql(config, signal);
      await client.pool.request().query('SELECT 1 AS connected');
      if (mssqlReplicationMethod(config) === 'CDC') {
        await validateMssqlCdcEnvironment(client.pool, signal);
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Microsoft SQL Server source connection could not be established',
      };
    } finally {
      await closeMssql(client);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const client = await connectMssql(config, signal);
    try {
      const relations = await listRelations(client.pool, config, signal);
      const selected = selectedSourceRelations(config, relations);
      const replicationMethod = mssqlReplicationMethod(config);
      let cdcCaptures = new Map<string, MssqlCdcCapture>();
      if (replicationMethod === 'CDC') {
        await validateMssqlCdcEnvironment(client.pool, signal);
        cdcCaptures = await listMssqlCdcCaptures(client.pool, signal);
      }
      const cursorFields = replicationMethod === 'CDC' ? new Map<string, string>() : resolveMssqlCursorFields(config, relations);
      for (const relation of relations) {
        const fieldName = cursorFields.get(mssqlRelationKey(relation));
        if (fieldName === undefined) continue;
        const column = (await listColumns(client.pool, relation, signal))
          .find((entry) => entry.column_name === fieldName);
        if (column === undefined) {
          throw new ConfigurationError(`Microsoft SQL Server cursor column ${fieldName} was not found in ${qualifiedName(relation)}`);
        }
        validateCursorColumn(column, qualifiedName(relation), fieldName);
      }
      const streams: AirbyteStream[] = [];
      for (const relation of selected) {
        throwIfAborted(signal);
        streams.push(await sourceStream(
          client.pool,
          relation,
          cursorFields.get(mssqlRelationKey(relation)),
          signal,
          cdcCaptures.get(mssqlRelationKey(relation)),
        ));
      }
      return { streams };
    } finally {
      await closeMssql(client);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    if (mssqlReplicationMethod(config) === 'CDC') {
      yield* readMssqlCdc(config, catalog, state, signal);
      return;
    }
    const client = await connectMssql(config, signal);
    try {
      const relations = await listRelations(client.pool, config, signal);
      const relationByKey = new Map(relations.map((relation) => [mssqlRelationKey(relation), relation]));
      const cursorFields = resolveMssqlCursorFields(config, relations);
      const stateManager = new ConnectorStateManager(state ?? []);
      const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
      const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const relation = configuredMssqlRelation(relations, relationByKey, configured.stream);
        if (relation === undefined) {
          throw new ConfigurationError(`Microsoft SQL Server stream ${configured.stream.name} is not available`);
        }
        const streamKey = qualifiedName(relation);
        const cursorField = cursorFields.get(mssqlRelationKey(relation));
        if (configured.sync_mode === 'incremental' && cursorField === undefined) {
          throw new ConfigurationError(
            `Microsoft SQL Server stream ${streamKey} requires a configured cursor_fields entry for incremental syncs`,
          );
        }
        if (configured.sync_mode === 'incremental'
          && configured.cursor_field !== undefined
          && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
          throw new ConfigurationError(`Microsoft SQL Server stream ${streamKey} must use its configured cursor field ${cursorField}`);
        }

        const columns = await listColumns(client.pool, relation, signal);
        const cursorColumn = cursorField === undefined
          ? undefined
          : columns.find((column) => column.column_name === cursorField);
        if (cursorField !== undefined) {
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`Microsoft SQL Server cursor column ${cursorField} was not found in ${streamKey}`);
          }
          validateCursorColumn(cursorColumn, streamKey, cursorField);
        }
        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.schema)
          : {};
        if (cursorField !== undefined && mssqlNeedsExactCursor(cursorColumn)
          && streamState[mssqlCursorFormatKey(cursorField)] !== cursorField) {
          delete streamState[cursorField];
          delete streamState[mssqlCursorFormatKey(cursorField)];
        }
        let previousCursor: string | number | undefined;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && Object.hasOwn(streamState, cursorField)) {
          previousCursor = mssqlStoredCursor(
            supportedCursorValue(streamState[cursorField], streamKey, cursorField), cursorColumn,
          );
          if (previousCursor === undefined) {
            delete streamState[cursorField];
            delete streamState[mssqlCursorFormatKey(cursorField)];
          }
        }
        const selection = mssqlSourceProjection(columns, 'airbyte_source');
        const query = configured.sync_mode === 'incremental' && cursorField !== undefined
          ? `SELECT ${selection} FROM ${qualifiedIdentifier(relation)} AS airbyte_source${previousCursor === undefined
            ? ''
            : ` WHERE (airbyte_source.${quoteIdentifier(cursorField)} >= ${mssqlCursorParameter(cursorColumn)} OR airbyte_source.${quoteIdentifier(cursorField)} IS NULL)`}
             ORDER BY airbyte_source.${quoteIdentifier(cursorField)}`
          : `SELECT ${selection} FROM ${qualifiedIdentifier(relation)} AS airbyte_source`;
        const request = client.pool.request();
        if (previousCursor !== undefined) request.input('cursor', mssqlCursorBind(previousCursor, cursorColumn));
        let latestCursor = previousCursor;
        let recordsSinceCheckpoint = 0;
        let emittedCheckpoint = false;
        let totalRecords = 0;

        for await (const rawRow of streamQuery(request, query, fetchSize, columns.map((column) => column.column_name), signal)) {
          throwIfAborted(signal);
          const row = rawRow;
          const data = mssqlRowToJson(row, columns);
          if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
            const value = supportedCursorValue(getJsonProperty(data, cursorField), streamKey, cursorField);
            if (latestCursor !== undefined && typeof value !== typeof latestCursor) {
              throw new ConfigurationError(`Microsoft SQL Server cursor ${streamKey}.${cursorField} must use one consistent type`);
            }
            latestCursor = value;
          }
          yield {
            type: 'RECORD',
            record: {
              stream: relation.name,
              namespace: relation.schema,
              data,
              emitted_at: Date.now(),
            },
          };
          recordsSinceCheckpoint += 1;
          totalRecords += 1;
          if (configured.sync_mode === 'incremental' && recordsSinceCheckpoint >= checkpointInterval) {
            if (cursorField !== undefined && latestCursor !== undefined) {
              setMssqlCursorState(streamState, cursorField, latestCursor, cursorColumn);
            }
            yield streamStateEnvelope(relation, streamState, recordsSinceCheckpoint);
            recordsSinceCheckpoint = 0;
            emittedCheckpoint = true;
          }
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setMssqlCursorState(streamState, cursorField, latestCursor, cursorColumn);
        }
        if (configured.sync_mode !== 'incremental' || recordsSinceCheckpoint > 0 || !emittedCheckpoint) {
          yield streamStateEnvelope(
            relation,
            configured.sync_mode === 'incremental' ? streamState : {},
            configured.sync_mode === 'incremental' ? recordsSinceCheckpoint : totalRecords,
          );
        }
      }
    } finally {
      await closeMssql(client);
    }
  }
}

async function* readMssqlCdc(
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  state: AirbyteStateMessage[] | undefined,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const database = requiredString(config, 'database');
  const client = await connectMssql(config, signal);
  const stateManager = new ConnectorStateManager(state ?? []);
  try {
    await validateMssqlCdcEnvironment(client.pool, signal);
    const relations = await listRelations(client.pool, config, signal);
    const relationByKey = new Map(relations.map((relation) => [mssqlRelationKey(relation), relation]));
    const captures = await listMssqlCdcCaptures(client.pool, signal);
    const plans: MssqlCdcStreamPlan[] = [];
    const fullRefresh: MssqlRelation[] = [];

    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const relation = configuredMssqlRelation(relations, relationByKey, configured.stream);
      if (relation === undefined) {
        throw new ConfigurationError(`Microsoft SQL Server stream ${configured.stream.name} is not available`);
      }
      if (configured.sync_mode === 'full_refresh') {
        fullRefresh.push(relation);
        continue;
      }
      if (configured.sync_mode !== 'incremental') {
        throw new ConfigurationError(`Microsoft SQL Server stream ${qualifiedName(relation)} has an unsupported sync mode`);
      }
      if (relation.kind !== 'table') {
        throw new ConfigurationError(`Microsoft SQL Server CDC incremental stream ${qualifiedName(relation)} must be a base table`);
      }
      const capture = captures.get(mssqlRelationKey(relation));
      if (capture === undefined) {
        throw new ConfigurationError(`Microsoft SQL Server CDC capture is not available for ${qualifiedName(relation)}`);
      }
      const columns = await listColumns(client.pool, relation, signal);
      if (!mssqlCdcCapturesAll(columns, capture.columns)) {
        throw new ConfigurationError(
          `Microsoft SQL Server CDC capture ${capture.captureInstance} must include every column in ${qualifiedName(relation)}; refresh the source schema after updating the capture.`,
        );
      }
      const primaryKey = await primaryKeyColumns(client.pool, relation, signal);
      if (primaryKey.length === 0) {
        throw new ConfigurationError(`Microsoft SQL Server CDC incremental stream ${qualifiedName(relation)} requires a primary key`);
      }
      const properties = schemaProperties(configured.stream.json_schema);
      for (const name of Object.keys(mssqlCdcMetadataSchema)) {
        if (!Object.hasOwn(properties, name)) {
          throw new ConfigurationError(
            `Rediscover Microsoft SQL Server streams with replication_method CDC before syncing ${qualifiedName(relation)}`,
          );
        }
      }
      for (const column of columns) {
        if (!Object.hasOwn(properties, column.column_name)) {
          throw new ConfigurationError(
            `Microsoft SQL Server column ${column.column_name} is not present in the discovered stream ${qualifiedName(relation)}; refresh the source schema.`,
          );
        }
      }
      for (const key of primaryKey) {
        if (!Object.hasOwn(properties, key)) {
          throw new ConfigurationError(
            `Microsoft SQL Server CDC primary key ${key} is not present in stream ${qualifiedName(relation)}`,
          );
        }
      }
      for (const name of Object.keys(mssqlCdcMetadataSchema)) {
        if (columns.some((column) => column.column_name === name)) {
          throw new ConfigurationError(`Microsoft SQL Server table ${qualifiedName(relation)} uses reserved CDC column ${name}`);
        }
      }
      plans.push({ configured, relation, capture, columns, primaryKey });
    }

    const plansToSnapshot = plans.filter((plan) => {
      const saved = readMssqlCdcStreamState(
        stateManager.getStreamState(plan.relation.name, plan.relation.schema),
        database,
        plan.capture,
      );
      return saved?.snapshotComplete !== true;
    });

    if (plansToSnapshot.length > 0) {
      await validateMssqlSnapshotIsolation(client.pool, signal);
      const currentMaxLsn = await mssqlCdcMaxLsn(client.pool, signal);
      const fromLsnByStream = new Map<string, Buffer>();
      for (const plan of plansToSnapshot) {
        const minimumLsn = await mssqlCdcMinLsn(client.pool, plan.capture, signal);
        const afterMaxLsn = await mssqlCdcIncrementLsn(client.pool, currentMaxLsn, signal);
        fromLsnByStream.set(mssqlRelationKey(plan.relation),
          compareMssqlLsn(afterMaxLsn, minimumLsn) < 0 ? minimumLsn : afterMaxLsn);
      }

      const snapshotTransaction = new sql.Transaction(client.pool);
      let snapshotCommitted = false;
      try {
        await snapshotTransaction.begin(sql.ISOLATION_LEVEL.SNAPSHOT);
        const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
        const snapshotTime = new Date().toISOString();
        for (const plan of plansToSnapshot) {
          throwIfAborted(signal);
          const currentColumns = await listColumns(snapshotTransaction, plan.relation, signal);
          assertMssqlCdcColumnLayout(plan.columns, currentColumns, plan.relation);
          const selectColumns = mssqlSourceProjection(plan.columns);
          const request = snapshotTransaction.request();
          let recordCount = 0;
          for await (const rawRow of streamQuery(
            request,
            `SELECT ${selectColumns} FROM ${qualifiedIdentifier(plan.relation)}`,
            fetchSize,
            plan.columns.map((column) => column.column_name),
            signal,
          )) {
            throwIfAborted(signal);
            const data = mssqlCdcSourceRow(rawRow as Record<string, unknown>, plan.columns);
            yield mssqlCdcRecordEnvelope(
              plan,
              data,
              currentMaxLsn,
              snapshotTime,
              false,
            );
            recordCount += 1;
          }
          const fromLsn = fromLsnByStream.get(mssqlRelationKey(plan.relation));
          if (fromLsn === undefined) throw new ConfigurationError('Microsoft SQL Server CDC snapshot position is unavailable');
          yield mssqlCdcStateEnvelope(stateManager, plan, database, fromLsn, recordCount);
        }
        await snapshotTransaction.commit();
        snapshotCommitted = true;
      } finally {
        if (!snapshotCommitted) await snapshotTransaction.rollback().catch(() => undefined);
      }
    }

    const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
    let fullRefreshRecordCount = 0;
    for (const relation of fullRefresh) {
      throwIfAborted(signal);
      const columns = await listColumns(client.pool, relation, signal);
      const request = client.pool.request();
      for await (const rawRow of streamQuery(
        request,
        `SELECT ${mssqlSourceProjection(columns)} FROM ${qualifiedIdentifier(relation)}`,
        fetchSize,
        columns.map((column) => column.column_name),
        signal,
      )) {
        throwIfAborted(signal);
        yield {
          type: 'RECORD',
          record: {
            stream: relation.name,
            namespace: relation.schema,
            data: mssqlRowToJson(rawRow as Record<string, unknown>, columns),
            emitted_at: Date.now(),
          },
        };
        fullRefreshRecordCount += 1;
      }
      yield streamStateEnvelope(
        relation,
        stateManager.getStreamState(relation.name, relation.schema),
        fullRefreshRecordCount,
      );
      fullRefreshRecordCount = 0;
    }

    const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');
    const upperBound = plans.length === 0 ? undefined : await mssqlCdcMaxLsn(client.pool, signal);
    for (const plan of plans) {
      throwIfAborted(signal);
      if (upperBound === undefined) break;
      let saved = readMssqlCdcStreamState(
        stateManager.getStreamState(plan.relation.name, plan.relation.schema),
        database,
        plan.capture,
      );
      if (saved?.snapshotComplete !== true) {
        throw new ConfigurationError(`Microsoft SQL Server CDC snapshot is incomplete for ${qualifiedName(plan.relation)}`);
      }
      let fromLsn = saved.fromLsn;
      const minimumLsn = await mssqlCdcMinLsn(client.pool, plan.capture, signal);
      if (compareMssqlLsn(fromLsn, minimumLsn) < 0) {
        throw new ConfigurationError(
          `The saved Microsoft SQL Server CDC position for ${qualifiedName(plan.relation)} has expired from the change table; reset the source state and run a new snapshot.`,
        );
      }

      let recordsSinceCheckpoint = 0;
      let transactionLsn: Buffer | undefined;
      let pendingUpdateBefore: { lsn: Buffer; sequence: Buffer; data: JsonObject; updatedAt: string } | undefined;
      if (compareMssqlLsn(fromLsn, upperBound) <= 0) {
        const timeAlias = mssqlCdcTimeAlias(plan.columns);
        const selectColumns = mssqlSourceProjection(plan.columns, 'cdc_change');
        const functionName = `fn_cdc_get_all_changes_${plan.capture.captureInstance}`;
        const request = client.pool.request()
          .input('from_lsn', sql.VarBinary(10), fromLsn)
          .input('to_lsn', sql.VarBinary(10), upperBound);
        const query = `SELECT ${selectColumns},
                              cdc_change.[__$start_lsn], cdc_change.[__$seqval], cdc_change.[__$operation],
                              sys.fn_cdc_map_lsn_to_time(cdc_change.[__$start_lsn]) AS ${quoteIdentifier(timeAlias)}
                       FROM ${quoteIdentifier('cdc')}.${quoteIdentifier(functionName)}(@from_lsn, @to_lsn, N'all update old') AS cdc_change
                       ORDER BY cdc_change.[__$start_lsn], cdc_change.[__$seqval], cdc_change.[__$operation]`;

        const resultColumns = [
          ...plan.columns.map((column) => column.column_name),
          '__$start_lsn', '__$seqval', '__$operation', timeAlias,
        ];
        for await (const rawRow of streamQuery(request, query, fetchSize, resultColumns, signal)) {
          throwIfAborted(signal);
          const row = rawRow;
          const rowLsn = mssqlBinaryLsn(row['__$start_lsn'], 'CDC start LSN');
          if (transactionLsn !== undefined && compareMssqlLsn(transactionLsn, rowLsn) !== 0) {
            if (pendingUpdateBefore !== undefined) {
              throw new SyncError(`Microsoft SQL Server CDC returned an incomplete update for ${qualifiedName(plan.relation)}`);
            }
            if (recordsSinceCheckpoint >= checkpointInterval) {
              fromLsn = await mssqlCdcIncrementLsn(client.pool, transactionLsn, signal);
              yield mssqlCdcStateEnvelope(stateManager, plan, database, fromLsn, recordsSinceCheckpoint);
              recordsSinceCheckpoint = 0;
            }
          }
          transactionLsn = rowLsn;
          const sequence = mssqlBinaryLsn(row['__$seqval'], 'CDC sequence value');
          const operation = row['__$operation'];
          if (typeof operation !== 'number') {
            throw new SyncError(`Microsoft SQL Server CDC returned an invalid operation for ${qualifiedName(plan.relation)}`);
          }
          const data = mssqlCdcSourceRow(row, plan.columns);
          const updatedAt = mssqlCdcTimestamp(row[timeAlias]);

          if (operation === 3) {
            if (pendingUpdateBefore !== undefined) {
              throw new SyncError(`Microsoft SQL Server CDC returned overlapping updates for ${qualifiedName(plan.relation)}`);
            }
            pendingUpdateBefore = { lsn: rowLsn, sequence, data, updatedAt };
            continue;
          }
          if (operation === 4) {
            if (pendingUpdateBefore === undefined
              || compareMssqlLsn(pendingUpdateBefore.lsn, rowLsn) !== 0
              || compareMssqlLsn(pendingUpdateBefore.sequence, sequence) !== 0) {
              throw new SyncError(`Microsoft SQL Server CDC returned an update without its before image for ${qualifiedName(plan.relation)}`);
            }
            if (mssqlCdcPrimaryKeyChanged(pendingUpdateBefore.data, data, plan.primaryKey)) {
              yield mssqlCdcRecordEnvelope(
                plan,
                pendingUpdateBefore.data,
                rowLsn,
                updatedAt,
                true,
              );
              recordsSinceCheckpoint += 1;
            }
            pendingUpdateBefore = undefined;
            yield mssqlCdcRecordEnvelope(plan, data, rowLsn, updatedAt, false);
            recordsSinceCheckpoint += 1;
            continue;
          }
          if (pendingUpdateBefore !== undefined) {
            throw new SyncError(`Microsoft SQL Server CDC returned an update without its after image for ${qualifiedName(plan.relation)}`);
          }
          if (operation === 1 || operation === 2) {
            yield mssqlCdcRecordEnvelope(plan, data, rowLsn, updatedAt, operation === 1);
            recordsSinceCheckpoint += 1;
            continue;
          }
          throw new SyncError(`Microsoft SQL Server CDC returned unsupported operation ${operation}`);
        }
      }
      if (pendingUpdateBefore !== undefined) {
        throw new SyncError(`Microsoft SQL Server CDC returned an incomplete update for ${qualifiedName(plan.relation)}`);
      }
      const nextFromLsn = compareMssqlLsn(upperBound, fromLsn) >= 0
        ? await mssqlCdcIncrementLsn(client.pool, upperBound, signal)
        : fromLsn;
      if (compareMssqlLsn(nextFromLsn, fromLsn) > 0 || recordsSinceCheckpoint > 0) {
        yield mssqlCdcStateEnvelope(stateManager, plan, database, nextFromLsn, recordsSinceCheckpoint);
      }
    }
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
    if (mssqlCdcSqlErrorNumber(error) === 313) {
      throw new ConfigurationError(
        'The saved Microsoft SQL Server CDC position is outside the retained change-table range; reset the source state and run a new snapshot.',
      );
    }
    throw new SyncError('Microsoft SQL Server CDC could not complete the source sync', { cause: error });
  } finally {
    await closeMssql(client);
  }
}

export class MssqlDestination implements AirbyteDestination {
  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MssqlClient | undefined;
    try {
      client = await connectMssql(config, signal);
      await client.pool.request().query('SELECT 1 AS connected');
      return { status: 'SUCCEEDED' };
    } catch {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: 'Microsoft SQL Server destination connection could not be established' };
    } finally {
      await closeMssql(client);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const client = await connectMssql(config, signal);
    try {
      const targets = await resolveMssqlDestinationTargets(client.pool, config, catalog, signal);
      const existing = targets.filter((target) => target.objectId !== undefined);
      if (existing.length > 0) {
        await runMssqlTransaction(client.pool, 'reset', `targets ${existing.map(qualifiedIdentifier).join(', ')}`, async (transaction) => {
          for (const target of existing) {
            throwIfAborted(signal);
            await new sql.Request(transaction).query(`DELETE FROM ${qualifiedIdentifier(target)}`);
          }
        }, signal);
      }
    } finally {
      await closeMssql(client);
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
    const client = await connectMssql(config, signal);
    let tables: MssqlDestinationTable[] = [];
    let stagedWorkCommitted = false;
    let preserveStages = false;
    const pending: PendingRecord[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const onCleanupWarning = onMessage === undefined ? undefined
      : (message: string) => onMessage({ type: 'LOG', log: { level: 'WARN', message } });
    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      const entries = pending.splice(0, pending.length);
      const transaction = new sql.Transaction(client.pool);
      await transaction.begin();
      try {
        for (const entry of entries) {
          throwIfAborted(signal);
          await writeRecord(transaction, entry.table, entry.data);
        }
        await transaction.commit();
      } catch (error) {
        await transaction.rollback().catch(() => undefined);
        throw error;
      }
    };

    try {
      tables = await buildDestinationTables(client.pool, config, catalog, signal);
      const byStream = new Map(tables.map((table) => [
        descriptorKey(table.configured.stream.name, table.configured.stream.namespace),
        table,
      ]));
      for (const table of tables) {
        throwIfAborted(signal);
        await ensureSchema(client.pool, table.schema);
        await createOrUpdateTable(client.pool, table, signal);
        if (table.deduplicate) {
          await ensureUniqueKey(client.pool, table, table.writeTable, signal);
        }
      }
      const deferStateUntilComplete = tables.some((table) => table.overwrite
        || table.deduplicate && table.minimumGenerationId > 0);

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const table = byStream.get(descriptorKey(message.record.stream, message.record.namespace));
          if (table === undefined) continue;
          const data = selectStreamFields(message.record.data, table.configured.stream.json_schema);
          await ensureColumns(client.pool, table, data, signal);
          pending.push({ table, data });
          if (pending.length >= batchSize) await flush();
        } else if (message.type === 'STATE') {
          await flush();
          if (deferStateUntilComplete) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }
      await flush();
      try {
        await publishMssqlTables(client.pool, tables, signal);
      } catch (error) {
        preserveStages = error instanceof MssqlTransactionUncertainError;
        throw error;
      }
      stagedWorkCommitted = true;
      for (const table of tables) {
        if (table.overwrite && table.targetExists) await discardMssqlStage(client.pool, table, onCleanupWarning);
      }
      if (deferStateUntilComplete) {
        for (const state of deferredStates) yield state;
      }
    } finally {
      if (!stagedWorkCommitted && !preserveStages) {
        for (const table of tables) {
          if (!table.overwrite || !table.createdWriteTable) continue;
          await discardMssqlStage(client.pool, table, onCleanupWarning);
        }
      }
      await closeMssql(client);
    }
  }
}

async function connectMssql(config: JsonObject, signal?: AbortSignal): Promise<MssqlClient> {
  throwIfAborted(signal);
  const host = requiredString(config, 'host');
  const port = positiveInteger(config.port, 1433, 'port');
  const timeoutMs = positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms');
  const database = requiredString(config, 'database');
  const username = requiredString(config, 'username');
  const password = config.password === undefined ? undefined : passwordValue(config.password);
  const requestTimeout = positiveInteger(config.request_timeout_ms, 30000, 'request_timeout_ms');
  const sslMode = optionalString(config, 'ssl_mode') ?? 'verify-full';
  if (!['disable', 'require', 'verify-full'].includes(sslMode)) {
    throw new ConfigurationError('Configuration field ssl_mode must be disable, require, or verify-full');
  }
  const ca = optionalString(config, 'ssl_ca_certificate');
  const tunnel = await openSshDatabaseTunnel(config, { host, port, timeoutMs }, signal);
  let pool: ConnectionPool | undefined;
  const onAbort = (): void => {
    void pool?.close().catch(() => undefined);
  };
  try {
    throwIfAborted(signal);
    const connectionConfig: MssqlConfig = {
      server: host,
      port,
      database,
      user: username,
      ...(password === undefined ? {} : { password }),
      connectionTimeout: timeoutMs,
      requestTimeout,
      pool: { min: 0, max: 1, idleTimeoutMillis: 30000 },
      options: {
        encrypt: sslMode !== 'disable',
        trustServerCertificate: sslMode === 'require',
        useUTC: true,
        ...(ca === undefined ? {} : { cryptoCredentialsDetails: { ca } }),
        ...(tunnel === undefined ? {} : { connector: async () => tunnel.createStream() }),
        ...(sslMode === 'verify-full' ? { serverName: host } : {}),
      },
    };
    pool = new sql.ConnectionPool(connectionConfig);
    signal?.addEventListener('abort', onAbort, { once: true });
    await pool.connect();
    throwIfAborted(signal);
    return {
      pool,
      ...(tunnel === undefined ? {} : { tunnel }),
      ...(signal === undefined ? {} : { removeAbortListener: () => signal.removeEventListener('abort', onAbort) }),
    };
  } catch (error) {
    signal?.removeEventListener('abort', onAbort);
    await pool?.close().catch(() => undefined);
    tunnel?.close();
    throwIfAborted(signal);
    throw error;
  }
}

async function closeMssql(client: MssqlClient | undefined): Promise<void> {
  if (client === undefined) return;
  client.removeAbortListener?.();
  try {
    await client.pool.close();
  } finally {
    client.tunnel?.close();
  }
}

async function* streamQuery(
  request: Request,
  query: string,
  fetchSize: number,
  columns: readonly string[],
  signal?: AbortSignal,
): AsyncGenerator<Record<string, unknown>> {
  throwIfAborted(signal);
  // Object-mode driver rows can lose columns named like inherited properties.
  request.arrayRowMode = true;
  const readable = request.toReadableStream({ highWaterMark: fetchSize });
  const execution = request.query(query);
  void execution.catch(() => undefined);
  const onAbort = (): void => {
    request.cancel();
    readable.destroy(abortReason(signal));
  };
  signal?.addEventListener('abort', onAbort, { once: true });
  try {
    for await (const row of readable) {
      throwIfAborted(signal);
      if (!Array.isArray(row) || row.length !== columns.length) {
        throw new SyncError('Microsoft SQL Server returned an unexpected row layout');
      }
      yield Object.fromEntries(columns.map((column, index) => [column, row[index]]));
    }
    await execution;
  } catch (error) {
    request.cancel();
    await execution.catch(() => undefined);
    throw error;
  } finally {
    signal?.removeEventListener('abort', onAbort);
    if (!readable.destroyed) readable.destroy();
  }
}

async function listRelations(
  pool: ConnectionPool,
  config: JsonObject,
  signal?: AbortSignal,
): Promise<MssqlRelation[]> {
  throwIfAborted(signal);
  const result = await pool.request().query<{
    schema_name: string;
    table_name: string;
    relation_kind: 'table' | 'view';
  }>(
    `SELECT schemas.name AS schema_name, tables.name AS table_name, CAST('table' AS nvarchar(10)) AS relation_kind
       FROM sys.tables AS tables
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
       WHERE tables.is_ms_shipped = 0
     UNION ALL
     SELECT schemas.name AS schema_name, views.name AS table_name, CAST('view' AS nvarchar(10)) AS relation_kind
       FROM sys.views AS views
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = views.schema_id
       WHERE views.is_ms_shipped = 0
     ORDER BY schema_name, table_name`,
  );
  throwIfAborted(signal);
  const relations = result.recordset.map((row) => ({
    schema: row.schema_name,
    name: row.table_name,
    kind: row.relation_kind,
  }));
  const requestedSchemas = stringArray(config, 'schemas');
  const schemaFiltered = requestedSchemas === undefined
    ? relations.filter((relation) => !['sys', 'INFORMATION_SCHEMA'].includes(relation.schema))
    : relations.filter((relation) => requestedSchemas.includes(relation.schema));
  return schemaFiltered;
}

function selectedSourceRelations(
  config: JsonObject,
  relations: MssqlRelation[],
): MssqlRelation[] {
  const requested = stringArray(config, 'table_names');
  if (requested === undefined) return relations;
  const byName = qualifiedMssqlRelationNames(relations);
  return requested.map((streamName) => {
    const relation = namedMssqlRelation(byName, streamName, 'table_names');
    if (relation === undefined) throw new ConfigurationError(`Microsoft SQL Server stream ${streamName} was not found`);
    return relation;
  });
}

function resolveMssqlCursorFields(config: JsonObject, relations: MssqlRelation[]): Map<string, string> {
  const byName = qualifiedMssqlRelationNames(relations);
  const fields = new Map<string, string>();
  for (const [name, field] of Object.entries(sourceCursorFields(config))) {
    const relation = namedMssqlRelation(byName, name, 'cursor_fields');
    if (relation === undefined) {
      throw new ConfigurationError(`Microsoft SQL Server cursor_fields refers to unavailable stream ${name}`);
    }
    fields.set(mssqlRelationKey(relation), field);
  }
  return fields;
}

function qualifiedMssqlRelationNames(relations: MssqlRelation[]): Map<string, MssqlRelation | null> {
  const names = new Map<string, MssqlRelation | null>();
  for (const relation of relations) {
    const name = qualifiedName(relation);
    names.set(name, names.has(name) ? null : relation);
  }
  return names;
}

function namedMssqlRelation(
  names: Map<string, MssqlRelation | null>, name: string, setting: string,
): MssqlRelation | undefined {
  const relation = names.get(name);
  if (relation === null) {
    throw new ConfigurationError(
      `Microsoft SQL Server ${setting} entry ${name} is ambiguous. Narrow schemas or select streams in the catalog.`,
    );
  }
  return relation;
}

function configuredMssqlRelation(
  relations: MssqlRelation[], byKey: Map<string, MssqlRelation>, stream: Pick<AirbyteStream, 'name' | 'namespace'>,
): MssqlRelation | undefined {
  if (stream.namespace == null) return findUnqualifiedRelation(relations, stream.name);
  return byKey.get(mssqlRelationKey({ schema: stream.namespace, name: stream.name }));
}

async function listColumns(
  pool: ConnectionPool | Transaction,
  relation: MssqlRelation,
  signal?: AbortSignal,
): Promise<MssqlColumn[]> {
  throwIfAborted(signal);
  const result = await pool.request()
    .input('schemaName', sql.NVarChar(128), relation.schema)
    .input('tableName', sql.NVarChar(128), relation.name)
    .query<MssqlColumn>(
      `SELECT columns.name AS column_name,
              TYPE_NAME(columns.system_type_id) AS data_type,
              columns.is_nullable AS is_nullable,
              columns.column_id AS ordinal_position,
              columns.max_length AS max_length,
              columns.precision AS numeric_precision,
              columns.scale AS numeric_scale
       FROM sys.columns AS columns
       INNER JOIN sys.tables AS tables ON tables.object_id = columns.object_id
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
       WHERE schemas.name = @schemaName AND tables.name = @tableName
       UNION ALL
       SELECT columns.name AS column_name,
              TYPE_NAME(columns.system_type_id) AS data_type,
              columns.is_nullable AS is_nullable,
              columns.column_id AS ordinal_position,
              columns.max_length AS max_length,
              columns.precision AS numeric_precision,
              columns.scale AS numeric_scale
       FROM sys.columns AS columns
       INNER JOIN sys.views AS views ON views.object_id = columns.object_id
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = views.schema_id
       WHERE schemas.name = @schemaName AND views.name = @tableName
       ORDER BY ordinal_position`,
    );
  return result.recordset;
}

async function validateMssqlCdcEnvironment(
  pool: ConnectionPool,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const result = await pool.request().query<{ is_cdc_enabled: boolean | number }>(
    `SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()`,
  );
  const cdcEnabled = result.recordset[0]?.is_cdc_enabled;
  if (cdcEnabled !== true && cdcEnabled !== 1) {
    throw new ConfigurationError(
      'Microsoft SQL Server CDC requires change data capture to be enabled on the configured database. Run sys.sp_cdc_enable_db before syncing.',
    );
  }
}

async function validateMssqlSnapshotIsolation(
  pool: ConnectionPool,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const result = await pool.request().query<{ snapshot_isolation_state: number }>(
    `SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()`,
  );
  if (result.recordset[0]?.snapshot_isolation_state !== 1) {
    throw new ConfigurationError(
      'Microsoft SQL Server CDC initial snapshots require ALLOW_SNAPSHOT_ISOLATION ON for the configured database.',
    );
  }
}

async function listMssqlCdcCaptures(
  pool: ConnectionPool,
  signal?: AbortSignal,
): Promise<Map<string, MssqlCdcCapture>> {
  throwIfAborted(signal);
  const metadata = await pool.request().query<{
    capture_instance: string;
    source_schema: string;
    source_name: string;
    start_lsn: Buffer | Uint8Array | null;
    end_lsn: Buffer | Uint8Array | null;
    has_drop_pending?: boolean;
  }>('EXEC sys.sp_cdc_help_change_data_capture');
  const selected = new Map<string, {
    captureInstance: string;
    relation: MssqlRelation;
    startLsn: Buffer;
  }>();
  for (const row of metadata.recordset) {
    throwIfAborted(signal);
    if (row.end_lsn !== null || row.has_drop_pending === true) continue;
    const startLsn = row.start_lsn === null
      ? undefined
      : mssqlBinaryLsn(row.start_lsn, 'CDC capture start LSN');
    if (startLsn === undefined) continue;
    const relation = { schema: row.source_schema, name: row.source_name, kind: 'table' as const };
    const key = mssqlRelationKey(relation);
    const current = selected.get(key);
    if (current === undefined || compareMssqlLsn(startLsn, current.startLsn) > 0) {
      selected.set(key, { captureInstance: row.capture_instance, relation, startLsn });
    }
  }

  const captures = new Map<string, MssqlCdcCapture>();
  for (const [key, entry] of selected) {
    throwIfAborted(signal);
    const result = await pool.request()
      .input('captureInstance', sql.NVarChar(128), entry.captureInstance)
      .query<{ column_name: string }>(
        'EXEC sys.sp_cdc_get_captured_columns @capture_instance = @captureInstance',
      );
    captures.set(key, {
      captureInstance: entry.captureInstance,
      relation: entry.relation,
      columns: result.recordset.map((row) => row.column_name),
    });
  }
  return captures;
}

async function primaryKeyColumns(
  pool: ConnectionPool,
  relation: MssqlRelation,
  signal?: AbortSignal,
): Promise<string[]> {
  throwIfAborted(signal);
  const result = await pool.request()
    .input('schemaName', sql.NVarChar(128), relation.schema)
    .input('tableName', sql.NVarChar(128), relation.name)
    .query<{ column_name: string }>(
      `SELECT columns.name AS column_name
       FROM sys.indexes AS indexes
       INNER JOIN sys.index_columns AS indexColumns
         ON indexColumns.object_id = indexes.object_id AND indexColumns.index_id = indexes.index_id
       INNER JOIN sys.columns AS columns
         ON columns.object_id = indexColumns.object_id AND columns.column_id = indexColumns.column_id
       INNER JOIN sys.tables AS tables ON tables.object_id = indexes.object_id
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
       WHERE indexes.is_primary_key = 1 AND schemas.name = @schemaName AND tables.name = @tableName
       ORDER BY indexColumns.key_ordinal`,
    );
  return result.recordset.map((row) => row.column_name);
}

async function sourceStream(
  pool: ConnectionPool,
  relation: MssqlRelation,
  cursorField: string | undefined,
  signal?: AbortSignal,
  cdcCapture?: MssqlCdcCapture,
): Promise<AirbyteStream> {
  const columns = await listColumns(pool, relation, signal);
  const primaryKey = relation.kind === 'table' ? await primaryKeyColumns(pool, relation, signal) : [];
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const column of columns) {
    properties[column.column_name] = mssqlColumnSchema(column);
    if (!column.is_nullable) required.push(column.column_name);
  }
  const cdcCapable = relation.kind === 'table'
    && cdcCapture !== undefined
    && primaryKey.length > 0
    && mssqlCdcCapturesAll(columns, cdcCapture.columns);
  if (cdcCapable) {
    for (const [name, schema] of Object.entries(mssqlCdcMetadataSchema)) {
      if (Object.hasOwn(properties, name)) {
        throw new ConfigurationError(`Microsoft SQL Server table ${qualifiedName(relation)} uses reserved CDC column ${name}`);
      }
      properties[name] = schema;
    }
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
    supported_sync_modes: cdcCapture !== undefined
      ? cdcCapable ? ['full_refresh', 'incremental'] : ['full_refresh']
      : cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    source_defined_cursor: cdcCapture !== undefined ? cdcCapable : cursorField !== undefined,
    default_cursor_field: cdcCapture !== undefined
      ? []
      : cursorField === undefined ? [] : [cursorField],
    source_defined_primary_key: primaryKey.map((column) => [column]),
  };
}

function mssqlCdcCapturesAll(columns: MssqlColumn[], capturedColumns: string[]): boolean {
  return columns.length === capturedColumns.length
    && columns.every((column) => capturedColumns.includes(column.column_name));
}

function mssqlColumnSchema(column: MssqlColumn): JsonObject {
  const dataType = column.data_type.toLowerCase();
  let type = 'string';
  let extra: JsonObject = {};
  if (dataType === 'bit') type = 'boolean';
  else if (['tinyint', 'smallint', 'int'].includes(dataType)) type = 'integer';
  else if (mssqlExactNumericType(dataType)) {
    type = 'string';
    extra = { maxLength: mssqlExactNumericLengths[dataType]! };
  } else if (['float', 'real'].includes(dataType)) type = 'number';
  else if (['binary', 'varbinary', 'image', 'timestamp', 'rowversion'].includes(dataType)) {
    extra = { contentEncoding: 'base64' };
    if (dataType !== 'image' && Number.isSafeInteger(column.max_length) && column.max_length > 0) {
      extra.maxLength = 4 * Math.ceil(column.max_length / 3);
    }
  } else if (dataType === 'date') extra = { format: 'date', maxLength: 10 };
  else if (dataType === 'time') extra = { format: 'time', maxLength: 16 };
  else if (['datetime', 'datetime2', 'smalldatetime', 'datetimeoffset'].includes(dataType)) {
    const maxLength = dataType === 'datetimeoffset' ? 33 : dataType === 'datetime2' ? 28 : 24;
    extra = { format: 'date-time', maxLength };
  } else if (dataType === 'uniqueidentifier') extra = { format: 'uuid' };
  const length = characterLength(column);
  if (length !== undefined && type === 'string' && extra.contentEncoding === undefined) {
    extra = { ...extra, maxLength: length };
  }
  return { type: column.is_nullable ? [type, 'null'] : type, ...extra };
}

// Include the sign and decimal point, plus the leading zero for decimal(38,38).
const mssqlExactNumericLengths: Record<string, number> = {
  bigint: 20, decimal: 41, numeric: 41, money: 21, smallmoney: 12,
};

function mssqlExactNumericType(type: string): boolean {
  return Object.hasOwn(mssqlExactNumericLengths, type);
}

function mssqlSourceProjection(columns: MssqlColumn[], tableAlias?: string): string {
  return columns.map((column) => {
    const name = quoteIdentifier(column.column_name);
    const expression = tableAlias === undefined ? name : `${tableAlias}.${name}`;
    const type = column.data_type.toLowerCase();
    if (mssqlExactNumericType(type)) {
      const style = type === 'money' || type === 'smallmoney' ? ', 2' : '';
      return `CONVERT(varchar(100), ${expression}${style}) AS ${name}`;
    }
    if (type === 'datetime2' || type === 'time' || type === 'datetimeoffset') {
      const style = type === 'datetimeoffset' ? 127 : 126;
      return `CONVERT(varchar(48), ${expression}, ${style}) AS ${name}`;
    }
    return expression;
  }).join(', ');
}

function mssqlStoredCursor(value: string | number, column: MssqlColumn | undefined): string | number | undefined {
  if (typeof value !== 'number' || column === undefined || !mssqlExactNumericType(column.data_type.toLowerCase())) {
    return value;
  }
  return column.data_type.toLowerCase() === 'bigint' && Number.isSafeInteger(value) ? String(value) : undefined;
}

function mssqlNeedsExactCursor(column: MssqlColumn | undefined): boolean {
  return column !== undefined && ['decimal', 'numeric', 'money', 'smallmoney', 'datetime2', 'time', 'datetimeoffset']
    .includes(column.data_type.toLowerCase());
}

function mssqlCursorFormatKey(field: string): string {
  const key = '_ab_mssql_exact_cursor';
  return field === key ? `_${key}` : key;
}

function setMssqlCursorState(state: JsonObject, field: string, value: string | number, column: MssqlColumn | undefined): void {
  setJsonProperty(state, field, value);
  if (mssqlNeedsExactCursor(column)) state[mssqlCursorFormatKey(field)] = field;
}

function mssqlCursorBind(value: string | number, column: MssqlColumn | undefined): string | number {
  const type = column?.data_type.toLowerCase();
  return typeof value === 'string' && ['datetime', 'datetime2', 'smalldatetime'].includes(type ?? '')
    ? value.replace(/Z$/u, '') : value;
}

function mssqlCursorParameter(column: MssqlColumn | undefined): string {
  if (column === undefined) return '@cursor';
  const type = column.data_type.toLowerCase();
  if (type === 'decimal' || type === 'numeric') {
    const { numeric_precision: precision, numeric_scale: scale } = column;
    if (!Number.isSafeInteger(precision) || !Number.isSafeInteger(scale)
      || precision < 1 || precision > 38 || scale < 0 || scale > precision) {
      throw new ConfigurationError(`Microsoft SQL Server cursor ${column.column_name} requires valid numeric precision and scale`);
    }
    return `CONVERT(decimal(${precision}, ${scale}), @cursor)`;
  }
  if (['bigint', 'money', 'smallmoney'].includes(type)) return `CONVERT(${type}, @cursor)`;
  if (['datetime2', 'time', 'datetimeoffset'].includes(type)) {
    const scale = column.numeric_scale;
    if (!Number.isSafeInteger(scale) || scale < 0 || scale > 7) {
      throw new ConfigurationError(`Microsoft SQL Server cursor ${column.column_name} requires valid time precision`);
    }
    return `CONVERT(${type}(${scale}), @cursor)`;
  }
  return '@cursor';
}

function characterLength(column: MssqlColumn): number | undefined {
  const type = column.data_type.toLowerCase();
  if (!['char', 'varchar', 'nchar', 'nvarchar', 'binary', 'varbinary'].includes(type)) return undefined;
  if (column.max_length < 0) return undefined;
  return type.startsWith('n') ? Math.floor(column.max_length / 2) : column.max_length;
}

function mssqlRowToJson(row: Record<string, unknown>, columns: MssqlColumn[]): JsonObject {
  const columnByName = new Map(columns.map((column) => [column.column_name, column]));
  const entries = Object.entries(row).map(([key, value]) => [key, mssqlValueToJson(value, columnByName.get(key))]);
  return Object.fromEntries(entries) as JsonObject;
}

function mssqlValueToJson(value: unknown, column?: MssqlColumn): JsonValue {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (column?.data_type.toLowerCase() === 'date') return value.toISOString().slice(0, 10);
    if (column?.data_type.toLowerCase() === 'time') return value.toISOString().slice(11, 23);
    return value.toISOString();
  }
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string' && column?.data_type.toLowerCase() === 'datetime2') {
    return value.endsWith('Z') ? value : `${value}Z`;
  }
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (Array.isArray(value)) return value.map((entry) => mssqlValueToJson(entry));
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, mssqlValueToJson(entry)]));
  }
  return String(value);
}

async function buildDestinationTables(
  pool: ConnectionPool,
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  signal?: AbortSignal,
): Promise<MssqlDestinationTable[]> {
  const tables: MssqlDestinationTable[] = [];
  const targets = await resolveMssqlDestinationTargets(pool, config, catalog, signal);
  for (const target of targets) {
    const { configured } = target;
    throwIfAborted(signal);
    if (configured.destination_sync_mode !== 'append'
      && configured.destination_sync_mode !== 'overwrite'
      && configured.destination_sync_mode !== 'append_dedup') {
      throw new ConfigurationError(`Microsoft SQL Server destination does not support ${configured.destination_sync_mode}`);
    }
    const deduplicate = configured.destination_sync_mode === 'append_dedup';
    const propertySchemas = schemaProperties(configured.stream.json_schema);
    for (const fieldName of Object.keys(propertySchemas)) assertSqlServerIdentifier(fieldName, 'column name');
    const primaryKey = deduplicate ? configuredPrimaryKey(configured, propertySchemas) : [];
    if (deduplicate && Object.hasOwn(propertySchemas, '_airbyte_generation_id')) {
      throw new ConfigurationError(`Stream ${configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    const overwrite = configured.destination_sync_mode === 'overwrite'
      || deduplicate && configured.sync_mode === 'full_refresh';
    const generationId = nonNegativeInteger(configured.generation_id, 0, 'generation_id');
    const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 0, 'minimum_generation_id');
    if (minimumGenerationId > generationId) {
      throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
    }
    const targetExists = target.objectId !== undefined;
    const writeTable = overwrite ? temporaryTableName() : target.name;
    const knownColumns = targetExists && !overwrite
      ? await listDestinationColumns(pool, target.schema, target.name)
      : new Set<string>();
    const knownTargetColumns = targetExists
      ? await listDestinationColumns(pool, target.schema, target.name)
      : new Set<string>();
    tables.push({
      configured,
      schema: target.schema,
      targetTable: target.name,
      writeTable,
      overwrite,
      deduplicate,
      cdc: Object.hasOwn(propertySchemas, '_ab_cdc_deleted_at') || Object.hasOwn(propertySchemas, '_ab_cdc_truncate'),
      primaryKey,
      generationId,
      minimumGenerationId,
      targetExists,
      createdWriteTable: false,
      knownColumns,
      knownTargetColumns,
      propertySchemas,
    });
  }
  return tables;
}

async function ensureSchema(pool: ConnectionPool, schemaName: string): Promise<void> {
  await pool.request().input('schemaName', sql.NVarChar(128), schemaName).query(
    `IF SCHEMA_ID(@schemaName) IS NULL
       EXEC(N'CREATE SCHEMA ' + QUOTENAME(@schemaName))`,
  );
}

async function createOrUpdateTable(
  pool: ConnectionPool,
  table: MssqlDestinationTable,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const target = { schema: table.schema, name: table.writeTable };
  const columns = Object.entries(table.propertySchemas).map(([name, schema]) => (
    `${quoteIdentifier(name)} ${mssqlSqlType(schema, table.primaryKey.includes(name))} NULL`
  ));
  if (columns.length === 0) columns.push(`${quoteIdentifier('_airbyte_payload')} NVARCHAR(MAX) NULL`);
  if (table.deduplicate) columns.push(`${quoteIdentifier('_airbyte_generation_id')} BIGINT NOT NULL DEFAULT (0)`);
  if (table.overwrite || !table.targetExists) {
    await pool.request().query(`CREATE TABLE ${qualifiedIdentifier(target)} (${columns.join(', ')})`);
    table.createdWriteTable = table.overwrite;
    for (const name of Object.keys(table.propertySchemas)) table.knownColumns.add(name);
    if (Object.keys(table.propertySchemas).length === 0) table.knownColumns.add('_airbyte_payload');
    if (table.deduplicate) table.knownColumns.add('_airbyte_generation_id');
  } else {
    for (const name of await listDestinationColumns(pool, table.schema, table.writeTable)) table.knownColumns.add(name);
    for (const [name, schema] of Object.entries(table.propertySchemas)) {
      if (table.knownColumns.has(name)) continue;
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier(target)}
         ADD ${quoteIdentifier(name)} ${mssqlSqlType(schema, table.primaryKey.includes(name))} NULL`,
      );
      table.knownColumns.add(name);
    }
    if (table.deduplicate && !table.knownColumns.has('_airbyte_generation_id')) {
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier(target)}
         ADD [_airbyte_generation_id] BIGINT NOT NULL CONSTRAINT ${quoteIdentifier(temporaryDefaultName())} DEFAULT (0)`,
      );
      table.knownColumns.add('_airbyte_generation_id');
    }
  }
  if (table.overwrite) {
    for (const name of Object.keys(table.propertySchemas)) table.knownColumns.add(name);
    if (Object.keys(table.propertySchemas).length === 0) table.knownColumns.add('_airbyte_payload');
    if (table.deduplicate) table.knownColumns.add('_airbyte_generation_id');
  }
  if (Object.keys(table.propertySchemas).length === 0 && !table.knownColumns.has('_airbyte_payload')) {
    await pool.request().query(
      `ALTER TABLE ${qualifiedIdentifier(target)} ADD [_airbyte_payload] NVARCHAR(MAX) NULL`,
    );
    table.knownColumns.add('_airbyte_payload');
  }
  if (table.targetExists) {
    table.knownTargetColumns = await listDestinationColumns(pool, table.schema, table.targetTable);
    for (const [name, schema] of Object.entries(table.propertySchemas)) {
      if (table.knownTargetColumns.has(name)) continue;
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
         ADD ${quoteIdentifier(name)} ${mssqlSqlType(schema, table.primaryKey.includes(name))} NULL`,
      );
      table.knownTargetColumns.add(name);
    }
    if (table.deduplicate && !table.knownTargetColumns.has('_airbyte_generation_id')) {
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
         ADD [_airbyte_generation_id] BIGINT NOT NULL CONSTRAINT ${quoteIdentifier(temporaryDefaultName())} DEFAULT (0)`,
      );
      table.knownTargetColumns.add('_airbyte_generation_id');
    }
    if (Object.keys(table.propertySchemas).length === 0 && !table.knownTargetColumns.has('_airbyte_payload')) {
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
         ADD [_airbyte_payload] NVARCHAR(MAX) NULL`,
      );
      table.knownTargetColumns.add('_airbyte_payload');
      if (!table.overwrite) table.knownColumns.add('_airbyte_payload');
    }
  }
}

async function ensureColumns(
  pool: ConnectionPool,
  table: MssqlDestinationTable,
  data: JsonObject,
  signal?: AbortSignal,
): Promise<void> {
  for (const [name, value] of Object.entries(data)) {
    assertSqlServerIdentifier(name, 'column name');
    const schema = table.propertySchemas[name] ?? inferSchema(value);
    if (!table.knownColumns.has(name)) {
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}
         ADD ${quoteIdentifier(name)} ${mssqlSqlType(schema, false)} NULL`,
      );
      table.knownColumns.add(name);
    }
    if (table.overwrite && table.targetExists && !table.knownTargetColumns.has(name)) {
      throwIfAborted(signal);
      await pool.request().query(
        `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
         ADD ${quoteIdentifier(name)} ${mssqlSqlType(schema, false)} NULL`,
      );
      table.knownTargetColumns.add(name);
    }
  }
}

async function ensureUniqueKey(
  pool: ConnectionPool,
  table: MssqlDestinationTable,
  tableName: string,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const relation = { schema: table.schema, name: tableName };
  const nullPredicate = table.primaryKey.map((column) => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
  const nullRows = await pool.request().query(
    `SELECT TOP (1) 1 AS found FROM ${qualifiedIdentifier(relation)} WHERE ${nullPredicate}`,
  );
  if (nullRows.recordset.length > 0) {
    throw new ConfigurationError(`Microsoft SQL Server destination table ${table.schema}.${tableName} contains a null primary key`);
  }
  const duplicateRows = await pool.request().query(
    `SELECT TOP (1) 1 AS found FROM ${qualifiedIdentifier(relation)}
     GROUP BY ${table.primaryKey.map(quoteIdentifier).join(', ')} HAVING COUNT(*) > 1`,
  );
  if (duplicateRows.recordset.length > 0) {
    throw new ConfigurationError(`Microsoft SQL Server destination table ${table.schema}.${tableName} contains duplicate primary keys`);
  }
  const indexName = uniqueIndexName(table.primaryKey);
  const request = pool.request()
    .input('schemaName', sql.NVarChar(128), table.schema)
    .input('tableName', sql.NVarChar(128), tableName)
    .input('indexName', sql.NVarChar(128), indexName);
  const result = await request.query<{
    index_name: string;
    is_unique: boolean;
    is_disabled: boolean;
    is_hypothetical: boolean;
    has_filter: boolean;
    ignore_dup_key: boolean;
    column_name: string | null;
    key_ordinal: number | null;
  }>(
    `SELECT indexes.name AS index_name, indexes.is_unique, indexes.is_disabled,
            indexes.is_hypothetical, indexes.has_filter, indexes.ignore_dup_key,
            columns.name AS column_name, indexColumns.key_ordinal
     FROM sys.indexes AS indexes
     INNER JOIN sys.tables AS tables ON tables.object_id = indexes.object_id
     INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
     LEFT JOIN sys.index_columns AS indexColumns
       ON indexColumns.object_id = indexes.object_id AND indexColumns.index_id = indexes.index_id
       AND indexColumns.key_ordinal > 0
     LEFT JOIN sys.columns AS columns
       ON columns.object_id = indexColumns.object_id AND columns.column_id = indexColumns.column_id
     WHERE schemas.name = @schemaName AND tables.name = @tableName AND indexes.name = @indexName
     ORDER BY indexColumns.key_ordinal`,
  );
  const index = result.recordset[0];
  if (index !== undefined) {
    const columns = new Set(result.recordset.map((row) => row.column_name));
    if (!index.is_unique || index.is_disabled || index.is_hypothetical || index.has_filter || index.ignore_dup_key
      || result.recordset.length !== table.primaryKey.length
      || !table.primaryKey.every((column) => columns.has(column))) {
      throw new ConfigurationError(
        `Microsoft SQL Server index ${indexName} on ${table.schema}.${tableName} must be unique, enabled, unfiltered, `
        + 'and cover exactly the configured primary key without ignoring duplicates.',
      );
    }
    return;
  }
  await pool.request().query(
    `CREATE UNIQUE INDEX ${quoteIdentifier(indexName)} ON ${qualifiedIdentifier(relation)}
     (${table.primaryKey.map(quoteIdentifier).join(', ')})`,
  );
}

async function writeRecord(transaction: Transaction, table: MssqlDestinationTable, data: JsonObject): Promise<void> {
  const qualified = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
  if (table.deduplicate && table.cdc && isCdcTruncate(data)) {
    await new sql.Request(transaction).query(`DELETE FROM ${qualified}`);
    return;
  }
  if (table.deduplicate && table.cdc && isCdcTombstone(data)) {
    await deleteDeduplicatedRecord(transaction, table, data);
    return;
  }
  const entries = Object.entries(data);
  const columns = entries.length === 0 ? ['_airbyte_payload'] : entries.map(([name]) => name);
  const values: JsonValue[] = entries.length === 0 ? [JSON.stringify(data)] : entries.map(([, value]) => value);
  if (table.deduplicate) {
    for (const key of table.primaryKey) {
      if (!Object.hasOwn(data, key) || data[key] === null) {
        throw new ConfigurationError(`Microsoft SQL Server append_dedup record is missing primary key ${key}`);
      }
    }
    columns.push('_airbyte_generation_id');
    values.push(table.generationId);
  }
  const request = new sql.Request(transaction);
  const parameters = columns.map((name, index) => {
    const parameterName = `p${index}`;
    const schema = table.propertySchemas[name] ?? (name === '_airbyte_generation_id' ? { type: 'integer' } : inferSchema(values[index] ?? null));
    request.input(parameterName, mssqlInputType(schema, values[index] ?? null, table.primaryKey.includes(name)),
      mssqlDestinationValue(values[index] ?? null, schema));
    return { name, parameterName };
  });
  if (!table.deduplicate) {
    await request.query(
      `INSERT INTO ${qualified} (${parameters.map(({ name }) => quoteIdentifier(name)).join(', ')})
       VALUES (${parameters.map(({ parameterName }) => `@${parameterName}`).join(', ')})`,
    );
    return;
  }
  const sourceProjection = parameters
    .map(({ name, parameterName }) => `@${parameterName} AS ${quoteIdentifier(name)}`)
    .join(', ');
  const match = table.primaryKey
    .map((name) => `target.${quoteIdentifier(name)} = source.${quoteIdentifier(name)}`)
    .join(' AND ');
  const updates = parameters
    .filter(({ name }) => !table.primaryKey.includes(name))
    .map(({ name }) => `target.${quoteIdentifier(name)} = source.${quoteIdentifier(name)}`);
  const insertColumns = parameters.map(({ name }) => quoteIdentifier(name)).join(', ');
  const insertValues = parameters.map(({ name }) => `source.${quoteIdentifier(name)}`).join(', ');
  await request.query(
    `MERGE ${qualified} WITH (HOLDLOCK) AS target
     USING (SELECT ${sourceProjection}) AS source ON ${match}
     ${updates.length === 0 ? '' : `WHEN MATCHED THEN UPDATE SET ${updates.join(', ')}`}
     WHEN NOT MATCHED THEN INSERT (${insertColumns}) VALUES (${insertValues});`,
  );
}

async function deleteDeduplicatedRecord(
  transaction: Transaction,
  table: MssqlDestinationTable,
  data: JsonObject,
): Promise<void> {
  const request = new sql.Request(transaction);
  const predicates = table.primaryKey.map((name, index) => {
    if (!Object.hasOwn(data, name) || data[name] === null) {
      throw new ConfigurationError(`Microsoft SQL Server CDC delete record is missing primary key ${name}`);
    }
    const parameterName = `key${index}`;
    const schema = table.propertySchemas[name] ?? {};
    const value = data[name] as JsonValue;
    request.input(parameterName, mssqlInputType(schema, value, true), mssqlDestinationValue(value, schema));
    return `${quoteIdentifier(name)} = @${parameterName}`;
  });
  await request.query(
    `DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}
     WHERE ${predicates.join(' AND ')}`,
  );
}

function isCdcTombstone(data: JsonObject): boolean {
  return data._ab_cdc_deleted_at !== undefined && data._ab_cdc_deleted_at !== null;
}

function isCdcTruncate(data: JsonObject): boolean {
  return data._ab_cdc_truncate === true;
}

async function replaceMssqlTable(transaction: Transaction, table: MssqlDestinationTable): Promise<void> {
  const stage = { schema: table.schema, name: table.writeTable };
  const target = { schema: table.schema, name: table.targetTable };
  if (!table.targetExists) {
    await new sql.Request(transaction)
      .input('objname', sql.NVarChar(260), `${quoteIdentifier(table.schema)}.${quoteIdentifier(table.writeTable)}`)
      .input('newname', sql.NVarChar(128), table.targetTable)
      .input('objtype', sql.NVarChar(10), 'OBJECT')
      .execute('sys.sp_rename');
    return;
  }
  const columns = [...table.knownColumns].filter((column) => table.knownTargetColumns.has(column));
  await new sql.Request(transaction).query(`DELETE FROM ${qualifiedIdentifier(target)}`);
  if (columns.length > 0) {
    const names = columns.map(quoteIdentifier).join(', ');
    await new sql.Request(transaction).query(
      `INSERT INTO ${qualifiedIdentifier(target)} (${names})
       SELECT ${names} FROM ${qualifiedIdentifier(stage)}`,
    );
  }
}

async function publishMssqlTables(
  pool: ConnectionPool, tables: MssqlDestinationTable[], signal?: AbortSignal,
): Promise<void> {
  const overwrites = tables.filter((table) => table.overwrite);
  const generations = tables.filter((table) => !table.overwrite && table.deduplicate && table.minimumGenerationId > 0);
  if (overwrites.length === 0 && generations.length === 0) return;
  const stages = overwrites.map((table) => `${table.schema}.${table.writeTable}`).join(', ') || 'none';
  const targets = [...overwrites, ...generations].map((table) => `${table.schema}.${table.targetTable}`).join(', ');
  await runMssqlTransaction(pool, 'publication', `stages ${stages} and targets ${targets}`, async (transaction) => {
    for (const table of overwrites) {
      throwIfAborted(signal);
      await replaceMssqlTable(transaction, table);
    }
    for (const table of generations) {
      throwIfAborted(signal);
      await new sql.Request(transaction).input('minimumGenerationId', sql.BigInt, BigInt(table.minimumGenerationId)).query(
        `DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
         WHERE [_airbyte_generation_id] < @minimumGenerationId OR [_airbyte_generation_id] IS NULL`,
      );
    }
  }, signal);
}

async function runMssqlTransaction(
  pool: ConnectionPool, operation: string, recovery: string,
  work: (transaction: Transaction) => Promise<void>, signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const transaction = new sql.Transaction(pool);
  await transaction.begin();
  let commitStarted = false;
  try {
    await work(transaction);
    throwIfAborted(signal);
    commitStarted = true;
    await transaction.commit();
  } catch (error) {
    try {
      await transaction.rollback();
    } catch (rollbackError) {
      const detail = commitStarted ? 'commit outcome is unknown and rollback failed' : 'could not be rolled back';
      throw new MssqlTransactionUncertainError(
        `SQL Server ${operation} ${detail}. Review ${recovery}.`,
        { cause: new AggregateError([error, rollbackError]) },
      );
    }
    if (commitStarted) {
      throw new MssqlTransactionUncertainError(
        `SQL Server ${operation} commit outcome is unknown. Review ${recovery}.`,
        { cause: error },
      );
    }
    throw error;
  }
}

async function discardMssqlStage(
  pool: ConnectionPool, table: MssqlDestinationTable, onWarning?: (message: string) => void | Promise<void>,
): Promise<void> {
  try {
    await pool.request().query(`DROP TABLE IF EXISTS ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}`);
    table.createdWriteTable = false;
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    await reportCleanupWarning(`Could not remove SQL Server staging table ${table.schema}.${table.writeTable} (${detail}).`, onWarning);
  }
}

type MssqlInputType = (() => sql.ISqlType) | sql.ISqlType;

function mssqlInputType(schema: JsonObject, value: JsonValue, primaryKey: boolean): MssqlInputType {
  if (schema.contentEncoding === 'base64') {
    if (!primaryKey) return sql.VarBinary(sql.MAX);
    const length = mssqlBinaryKeyLength(schema);
    const encodedLength = schema.maxLength as number;
    if (typeof value !== 'string' || value.length > encodedLength) {
      throw new ConfigurationError('Microsoft SQL Server binary primary key exceeds its declared length or is not base64');
    }
    const canonical = Buffer.from(value, 'base64').toString('base64');
    if (value !== canonical && value !== canonical.replace(/=+$/u, '')) {
      throw new ConfigurationError('Microsoft SQL Server binary primary key must contain valid base64');
    }
    return sql.VarBinary(length);
  }
  if (schema.format === 'uuid') return sql.UniqueIdentifier;
  const type = nonNullSchemaType(schema.type) ?? inferSchema(value).type;
  if (type === 'boolean') return sql.Bit;
  if (type === 'integer') return sql.BigInt;
  if (type === 'number') return sql.Float;
  if (type === 'object' || type === 'array') return sql.NVarChar(sql.MAX);
  if (primaryKey) {
    const maxLength = schema.maxLength;
    if (typeof maxLength !== 'number' || !Number.isSafeInteger(maxLength) || maxLength < 1 || maxLength > 450) {
      throw new ConfigurationError('Microsoft SQL Server string primary key fields need a maximum length of 450 characters or less');
    }
    return sql.NVarChar(maxLength);
  }
  const maxLength = schema.maxLength;
  return sql.NVarChar(typeof maxLength === 'number' && maxLength >= 1 && maxLength <= 4000 ? maxLength : sql.MAX);
}

function mssqlDestinationValue(value: JsonValue, schema: JsonObject): unknown {
  if (value === null) return null;
  if (schema.contentEncoding === 'base64' && typeof value === 'string') return Buffer.from(value, 'base64');
  const type = nonNullSchemaType(schema.type);
  if (type === 'integer') {
    if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
    if (typeof value === 'string' && /^-?\d+$/u.test(value)) return BigInt(value);
    throw new ConfigurationError('Microsoft SQL Server integer fields must contain whole numbers');
  }
  if (typeof value === 'object') return JSON.stringify(value);
  return value;
}

function mssqlSqlType(schema: JsonObject, primaryKey: boolean): string {
  if (schema.contentEncoding === 'base64') {
    if (primaryKey) return `VARBINARY(${mssqlBinaryKeyLength(schema)})`;
    return 'VARBINARY(MAX)';
  }
  if (schema.format === 'uuid') return 'UNIQUEIDENTIFIER';
  const type = nonNullSchemaType(schema.type);
  if (type === 'object' || type === 'array') {
    if (primaryKey) throw new ConfigurationError('Microsoft SQL Server primary key fields must use scalar types');
    return 'NVARCHAR(MAX)';
  }
  if (type === 'boolean') return 'BIT';
  if (type === 'integer') return 'BIGINT';
  if (type === 'number') return 'FLOAT';
  if (primaryKey) {
    const maxLength = schema.maxLength;
    if (typeof maxLength !== 'number' || !Number.isSafeInteger(maxLength) || maxLength < 1 || maxLength > 450) {
      throw new ConfigurationError('Microsoft SQL Server string primary key fields need a maximum length of 450 characters or less');
    }
    return `NVARCHAR(${maxLength})`;
  }
  const maxLength = schema.maxLength;
  return typeof maxLength === 'number' && Number.isSafeInteger(maxLength) && maxLength > 0 && maxLength <= 4000
    ? `NVARCHAR(${maxLength})`
    : 'NVARCHAR(MAX)';
}

function mssqlBinaryKeyLength(schema: JsonObject): number {
  const length = schema.maxLength;
  if (typeof length !== 'number' || !Number.isSafeInteger(length) || length < 2 || length > 1200) {
    throw new ConfigurationError('Microsoft SQL Server binary primary keys need a base64 length bound of 1,200 characters or less');
  }
  // A base64 string represents at most three bytes per four characters.
  return Math.ceil(length * 3 / 4);
}


function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`Microsoft SQL Server append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`Microsoft SQL Server primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const field = path[0];
    const property = properties[field];
    if (property === undefined) {
      throw new ConfigurationError(`Microsoft SQL Server primary key ${field} is not present in stream ${configured.stream.name}`);
    }
    const rawType = property.type;
    if (Array.isArray(rawType) && rawType.includes('null')) {
      throw new ConfigurationError(`Microsoft SQL Server primary key ${field} must not be nullable`);
    }
    const type = nonNullSchemaType(rawType);
    if (!['integer', 'number', 'string', 'boolean'].includes(type ?? '')) {
      throw new ConfigurationError(`Microsoft SQL Server primary key ${field} must use an integer, number, string, or boolean type`);
    }
    if (keys.includes(field)) {
      throw new ConfigurationError(`Microsoft SQL Server primary key ${field} is listed more than once`);
    }
    keys.push(field);
  }
  return keys;
}

function destinationTarget(config: JsonObject, configured: ConfiguredAirbyteStream): { schema: string; name: string } {
  return {
    schema: configured.stream.namespace ?? optionalString(config, 'default_schema') ?? 'dbo',
    name: configured.destination_object_name ?? configured.stream.name,
  };
}

async function resolveMssqlDestinationTargets(
  pool: ConnectionPool, config: JsonObject, catalog: ConfiguredAirbyteCatalog, signal?: AbortSignal,
): Promise<Array<{ configured: ConfiguredAirbyteStream; schema: string; name: string; objectId: number | undefined }>> {
  const targets: Array<{ configured: ConfiguredAirbyteStream; schema: string; name: string; objectId: number | undefined }> = [];
  const names = new Set<string>();
  const objectIds = new Set<number>();
  const streams = new Set<string>();
  for (const configured of catalog.streams) {
    throwIfAborted(signal);
    const target = destinationTarget(config, configured);
    assertSqlServerIdentifier(target.schema, 'schema');
    assertSqlServerIdentifier(target.name, 'table name');
    const name = JSON.stringify([target.schema, target.name]);
    const stream = descriptorKey(configured.stream.name, configured.stream.namespace);
    if (streams.has(stream)) {
      throw new ConfigurationError(`Microsoft SQL Server catalog repeats stream ${configured.stream.name}`);
    }
    streams.add(stream);
    if (names.has(name)) {
      throw new ConfigurationError(`Multiple streams target Microsoft SQL Server table ${target.schema}.${target.name}`);
    }
    names.add(name);
    const objectId = await destinationTableId(pool, target.schema, target.name);
    if (objectId !== undefined && objectIds.has(objectId)) {
      throw new ConfigurationError(`Multiple streams target Microsoft SQL Server table ${target.schema}.${target.name}`);
    }
    if (objectId !== undefined) objectIds.add(objectId);
    targets.push({ configured, ...target, objectId });
  }
  await assertMssqlTargetNamesUnique(pool, targets, signal);
  return targets;
}

async function assertMssqlTargetNamesUnique(
  pool: ConnectionPool, targets: Array<{ schema: string; name: string }>, signal?: AbortSignal,
): Promise<void> {
  // Catalog collation controls identifier equality, including for tables that do not exist yet.
  // Compare bounded groups to stay below SQL Server's 2,100 parameter limit.
  const groupSize = 500;
  for (let left = 0; left < targets.length; left += groupSize) {
    for (let right = left; right < targets.length; right += groupSize) {
      throwIfAborted(signal);
      const group = [
        ...targets.slice(left, left + groupSize),
        ...(right === left ? [] : targets.slice(right, right + groupSize)),
      ];
      if (group.length < 2) continue;
      const request = pool.request();
      const values = group.map((target, index) => {
        request.input(`schema${index}`, sql.NVarChar(128), target.schema);
        request.input(`table${index}`, sql.NVarChar(128), target.name);
        return `(@schema${index} COLLATE CATALOG_DEFAULT, @table${index} COLLATE CATALOG_DEFAULT)`;
      });
      const result = await request.query<{ schema_name: string; table_name: string }>(
        `SELECT TOP (1) schema_name, table_name
         FROM (VALUES ${values.join(', ')}) AS targets(schema_name, table_name)
         GROUP BY schema_name, table_name HAVING COUNT(*) > 1`,
      );
      const collision = result.recordset[0];
      if (collision !== undefined) {
        throw new ConfigurationError(`Multiple streams target Microsoft SQL Server table ${collision.schema_name}.${collision.table_name}`);
      }
    }
  }
}

async function destinationTableId(pool: ConnectionPool, schemaName: string, tableName: string): Promise<number | undefined> {
  const result = await pool.request()
    .input('schemaName', sql.NVarChar(128), schemaName)
    .input('tableName', sql.NVarChar(128), tableName)
    .query<{ object_id: number }>(
      `SELECT TOP (1) tables.object_id AS object_id FROM sys.tables AS tables
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
       WHERE schemas.name = @schemaName AND tables.name = @tableName`,
    );
  return result.recordset[0]?.object_id as number | undefined;
}

async function listDestinationColumns(pool: ConnectionPool, schemaName: string, tableName: string): Promise<Set<string>> {
  const result = await pool.request()
    .input('schemaName', sql.NVarChar(128), schemaName)
    .input('tableName', sql.NVarChar(128), tableName)
    .query<{ column_name: string }>(
      `SELECT columns.name AS column_name
       FROM sys.columns AS columns
       INNER JOIN sys.tables AS tables ON tables.object_id = columns.object_id
       INNER JOIN sys.schemas AS schemas ON schemas.schema_id = tables.schema_id
       WHERE schemas.name = @schemaName AND tables.name = @tableName`,
    );
  return new Set(result.recordset.map((row) => row.column_name));
}

function selectStreamFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}

function inferSchema(value: JsonValue): JsonObject {
  if (typeof value === 'boolean') return { type: 'boolean' };
  if (typeof value === 'number') return { type: Number.isInteger(value) ? 'integer' : 'number' };
  if (typeof value === 'object' && value !== null) return { type: Array.isArray(value) ? 'array' : 'object' };
  return { type: 'string' };
}

function sourceCursorFields(config: JsonObject): Record<string, string> {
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

function mssqlReplicationMethod(config: JsonObject): 'STANDARD' | 'CDC' {
  const value = config.replication_method;
  if (value === undefined) return 'STANDARD';
  const method = isObject(value) ? value.method : value;
  if (method === 'STANDARD' || method === 'CDC') return method;
  throw new ConfigurationError('Configuration field replication_method.method must be STANDARD or CDC');
}

function readMssqlCdcStreamState(
  value: JsonObject,
  database: string,
  capture: MssqlCdcCapture,
): { snapshotComplete: boolean; fromLsn: Buffer } | undefined {
  if (value.connector !== 'mssql_cdc') return undefined;
  if (value.version !== 1
    || typeof value.database !== 'string'
    || typeof value.capture_instance !== 'string'
    || typeof value.snapshot_complete !== 'boolean') {
    throw new ConfigurationError('Saved Microsoft SQL Server CDC state is invalid; reset the source state and run a new snapshot.');
  }
  if (value.database !== database || value.capture_instance !== capture.captureInstance) {
    throw new ConfigurationError(
      `Saved Microsoft SQL Server CDC state does not match database ${database} and capture instance ${capture.captureInstance}; reset the source state and run a new snapshot.`,
    );
  }
  return {
    snapshotComplete: value.snapshot_complete,
    fromLsn: parseMssqlCdcLsn(value.from_lsn),
  };
}

function mssqlCdcStateEnvelope(
  stateManager: ConnectorStateManager,
  plan: MssqlCdcStreamPlan,
  database: string,
  fromLsn: Buffer,
  recordCount: number,
): AirbyteMessage {
  const state: JsonObject = {
    connector: 'mssql_cdc',
    version: 1,
    database,
    capture_instance: plan.capture.captureInstance,
    snapshot_complete: true,
    from_lsn: formatMssqlCdcLsn(fromLsn),
  };
  stateManager.setStreamState(plan.relation.name, plan.relation.schema, state);
  return streamStateEnvelope(plan.relation, state, recordCount);
}

function mssqlCdcRecordEnvelope(
  plan: MssqlCdcStreamPlan,
  data: JsonObject,
  lsn: Buffer,
  timestamp: string,
  deleted: boolean,
): AirbyteMessage {
  const recordData: JsonObject = {
    ...data,
    _ab_cdc_lsn: formatMssqlCdcLsn(lsn),
    _ab_cdc_updated_at: timestamp,
    _ab_cdc_deleted_at: deleted ? timestamp : null,
  };
  return {
    type: 'RECORD',
    record: {
      stream: plan.relation.name,
      namespace: plan.relation.schema,
      data: selectStreamFields(recordData, plan.configured.stream.json_schema),
      emitted_at: Date.now(),
    },
  };
}

function mssqlCdcSourceRow(row: Record<string, unknown>, columns: MssqlColumn[]): JsonObject {
  const data = Object.create(null) as JsonObject;
  for (const column of columns) {
    if (!Object.hasOwn(row, column.column_name)) {
      throw new SyncError(`Microsoft SQL Server CDC row is missing column ${column.column_name}`);
    }
    data[column.column_name] = mssqlValueToJson(row[column.column_name], column);
  }
  return data;
}

function mssqlCdcTimeAlias(columns: MssqlColumn[]): string {
  const names = new Set(columns.map((column) => column.column_name));
  let alias = '__airbyte_cdc_commit_time';
  while (names.has(alias)) alias = `_${alias}`;
  return alias;
}

function mssqlCdcTimestamp(value: unknown): string {
  const timestamp = value instanceof Date
    ? value
    : typeof value === 'string' ? new Date(value) : undefined;
  if (timestamp === undefined || Number.isNaN(timestamp.getTime())) {
    throw new SyncError('Microsoft SQL Server CDC returned an invalid commit timestamp');
  }
  return timestamp.toISOString();
}

function mssqlCdcPrimaryKeyChanged(before: JsonObject, after: JsonObject, primaryKey: string[]): boolean {
  return primaryKey.some((key) => JSON.stringify(before[key]) !== JSON.stringify(after[key]));
}

function assertMssqlCdcColumnLayout(
  expected: MssqlColumn[],
  actual: MssqlColumn[],
  relation: MssqlRelation,
): void {
  if (expected.length !== actual.length
    || expected.some((column, index) => column.column_name !== actual[index]?.column_name)) {
    throw new ConfigurationError(
      `Microsoft SQL Server table schema changed during the CDC snapshot for ${qualifiedName(relation)}; refresh the source schema.`,
    );
  }
}

function parseMssqlCdcLsn(value: JsonValue | undefined): Buffer {
  if (typeof value !== 'string' || !/^0x[0-9a-f]{20}$/i.test(value)) {
    throw new ConfigurationError('Saved Microsoft SQL Server CDC position is invalid; reset the source state and run a new snapshot.');
  }
  return Buffer.from(value.slice(2), 'hex');
}

function formatMssqlCdcLsn(value: Buffer): string {
  return `0x${value.toString('hex').toUpperCase()}`;
}

function mssqlBinaryLsn(value: unknown, label: string): Buffer {
  if (!(Buffer.isBuffer(value) || value instanceof Uint8Array) || value.byteLength !== 10) {
    throw new SyncError(`Microsoft SQL Server returned an invalid ${label}`);
  }
  return Buffer.from(value);
}

function compareMssqlLsn(left: Buffer, right: Buffer): number {
  return Buffer.compare(left, right);
}

function mssqlIsZeroLsn(value: Buffer): boolean {
  return value.every((byte) => byte === 0);
}

function mssqlCdcSqlErrorNumber(error: unknown): number | undefined {
  if (!isObject(error)) return undefined;
  return typeof error.number === 'number' ? error.number : undefined;
}

async function mssqlCdcMaxLsn(pool: ConnectionPool, signal?: AbortSignal): Promise<Buffer> {
  throwIfAborted(signal);
  const result = await pool.request().query<{ max_lsn: Buffer | Uint8Array | null }>(
    'SELECT sys.fn_cdc_get_max_lsn() AS max_lsn',
  );
  const lsn = mssqlBinaryLsn(result.recordset[0]?.max_lsn, 'maximum CDC LSN');
  return lsn;
}

async function mssqlCdcMinLsn(
  pool: ConnectionPool,
  capture: MssqlCdcCapture,
  signal?: AbortSignal,
): Promise<Buffer> {
  throwIfAborted(signal);
  const result = await pool.request()
    .input('captureInstance', sql.NVarChar(128), capture.captureInstance)
    .query<{ min_lsn: Buffer | Uint8Array | null }>(
      'SELECT sys.fn_cdc_get_min_lsn(@captureInstance) AS min_lsn',
    );
  const lsn = mssqlBinaryLsn(result.recordset[0]?.min_lsn, 'minimum CDC LSN');
  if (mssqlIsZeroLsn(lsn)) {
    throw new ConfigurationError(
      `Microsoft SQL Server CDC capture ${capture.captureInstance} is unavailable to this user. Grant SELECT on all captured columns and membership in its CDC role.`,
    );
  }
  return lsn;
}

async function mssqlCdcIncrementLsn(
  pool: ConnectionPool,
  lsn: Buffer,
  signal?: AbortSignal,
): Promise<Buffer> {
  throwIfAborted(signal);
  const result = await pool.request()
    .input('lsn', sql.VarBinary(10), lsn)
    .query<{ next_lsn: Buffer | Uint8Array | null }>(
      'SELECT sys.fn_cdc_increment_lsn(@lsn) AS next_lsn',
    );
  return mssqlBinaryLsn(result.recordset[0]?.next_lsn, 'incremented CDC LSN');
}

function validateCursorColumn(column: MssqlColumn, streamName: string, fieldName: string): void {
  const dataType = column.data_type.toLowerCase();
  if (!['tinyint', 'smallint', 'int', 'bigint', 'float', 'real', 'decimal', 'numeric', 'money', 'smallmoney',
    'char', 'varchar', 'nchar', 'nvarchar', 'date', 'time', 'datetime', 'datetime2', 'smalldatetime', 'datetimeoffset',
  ].includes(dataType)) {
    throw new ConfigurationError(`Microsoft SQL Server cursor ${streamName}.${fieldName} must use a string, numeric, or date-time column`);
  }
  mssqlCursorParameter(column);
}

function supportedCursorValue(value: JsonValue | undefined, streamName: string, fieldName: string): string | number {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`Microsoft SQL Server cursor ${streamName}.${fieldName} must contain non-null strings or finite numbers`);
}

function streamStateEnvelope(relation: MssqlRelation, state: JsonObject, recordCount: number): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name: relation.name, namespace: relation.schema },
      stream_state: structuredClone(state),
    },
    sourceStats: { recordCount },
  });
}

function nonNullSchemaType(value: JsonValue | undefined): string | undefined {
  if (Array.isArray(value)) return value.find((entry) => entry !== 'null') as string | undefined;
  return typeof value === 'string' ? value : undefined;
}

function stringArray(config: JsonObject, key: string): string[] | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError(`Configuration field ${key} must be an array of non-empty strings`);
  }
  if (new Set(value).size !== value.length) throw new ConfigurationError(`Configuration field ${key} cannot contain duplicates`);
  return value as string[];
}

function findUnqualifiedRelation(relations: MssqlRelation[], name: string): MssqlRelation | undefined {
  const matches = relations.filter((relation) => relation.name === name);
  return matches.length === 1 ? matches[0] : undefined;
}

function mssqlRelationKey(relation: Pick<MssqlRelation, 'schema' | 'name'>): string {
  return JSON.stringify([relation.schema, relation.name]);
}

function qualifiedName(relation: Pick<MssqlRelation, 'schema' | 'name'>): string {
  return `${relation.schema}.${relation.name}`;
}

function qualifiedIdentifier(relation: { schema: string; name: string }): string {
  return `${quoteIdentifier(relation.schema)}.${quoteIdentifier(relation.name)}`;
}

function quoteIdentifier(value: string): string {
  return `[${value.replaceAll(']', ']]')}]`;
}

function assertSqlServerIdentifier(value: string, label: string): void {
  if (value.length === 0 || value.length > 128 || value.includes('\0')) {
    throw new ConfigurationError(`Microsoft SQL Server ${label} must contain 1 to 128 characters and no null byte`);
  }
}

function uniqueIndexName(primaryKey: string[]): string {
  return `airbyte_pk_${createHash('sha256').update(JSON.stringify([...primaryKey].sort())).digest('hex').slice(0, 16)}`;
}

function temporaryTableName(): string {
  return `airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
}

function temporaryDefaultName(): string {
  return `airbyte_df_${randomUUID().replaceAll('-', '')}`;
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`Configuration field ${key} must be a string`);
  return value;
}

function requiredString(config: JsonObject, key: string): string {
  const value = optionalString(config, key);
  if (value === undefined || value.length === 0) throw new ConfigurationError(`Configuration field ${key} is required`);
  return value;
}

function passwordValue(value: JsonValue): string {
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
  if (value === undefined || value === null) return fallback;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-negative safe integer`);
  }
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal | undefined): Error {
  if (signal?.reason instanceof Error) return signal.reason;
  return new Error('Operation aborted', { cause: signal?.reason });
}
