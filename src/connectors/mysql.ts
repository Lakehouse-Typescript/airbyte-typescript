import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomInt, randomUUID } from 'node:crypto';
import type { Readable } from 'node:stream';
import ZongJi from '@vlasky/zongji';
import type {
  AnyBinlogEvent,
  DeleteRowsEvent,
  TableMapEntry,
  UpdateRowsEvent,
  WriteRowsEvent,
} from '@vlasky/zongji';
import { createConnection, escapeId } from 'mysql2';
import type {
  Connection as MysqlConnection,
  ConnectionOptions,
  QueryValues,
  RowDataPacket,
} from 'mysql2';
import type { Connection as MysqlPromiseConnection } from 'mysql2/promise';
import { ConfigurationError, SyncError } from '../core/errors.js';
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

interface MysqlColumn extends RowDataPacket {
  column_name: string;
  data_type: string;
  column_type: string;
  is_nullable: 'YES' | 'NO';
  ordinal_position: number;
  character_maximum_length: number | null;
  numeric_precision: number | null;
}

interface MysqlRelation {
  database: string;
  name: string;
  kind?: 'table' | 'view';
  engine?: string;
}

interface MysqlClient {
  connection: MysqlConnection;
  promise: MysqlPromiseConnection;
  tunnel?: SshDatabaseTunnel;
  signal?: AbortSignal;
  removeAbortListener?: () => void;
}

interface MysqlBinlogPosition {
  file: string;
  position: number;
}

interface MysqlBinlogStatus extends MysqlBinlogPosition {
  files: string[];
}

interface MysqlCdcIdentity {
  database: string;
  serverUuid: string;
  streams: string[];
  schemaHash: string;
}

interface MysqlBinlogEventQueue {
  push(event: AnyBinlogEvent): void;
  fail(error: Error): void;
  next(): Promise<AnyBinlogEvent>;
  readonly size: number;
}

interface MysqlDestinationTable {
  configured: ConfiguredAirbyteStream;
  database: string;
  targetTable: string;
  writeTable: string;
  overwrite: boolean;
  stagedGenerationMerge: boolean;
  acceptsDeletes: boolean;
  acceptsTruncate: boolean;
  cdcTruncated: boolean;
  deletedKeys?: string;
  deduplicate: boolean;
  primaryKey: string[];
  generationId: number;
  minimumGenerationId: number;
  targetExists: boolean;
  knownColumns: Set<string>;
  stagedColumnTypes: Map<string, string>;
  stagedTargetColumns: Set<string>;
  stagedWriteColumns: Set<string>;
  propertySchemas: Record<string, JsonObject>;
}

interface PendingRecord {
  table: MysqlDestinationTable;
  data: JsonObject;
}

const connectionProperties: Record<string, JsonObject> = {
  host: { type: 'string', minLength: 1, description: 'MySQL server hostname.' },
  port: { type: 'integer', minimum: 1, maximum: 65535, default: 3306 },
  database: { type: 'string', minLength: 1 },
  username: { type: 'string', minLength: 1 },
  password: { type: 'string', airbyte_secret: true },
  ssl_mode: {
    type: 'string',
    enum: ['disable', 'require', 'verify_ca', 'verify_identity'],
    default: 'verify_identity',
  },
  ssl_ca_certificate: { type: 'string' },
  connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
  tunnel_method: sshDatabaseTunnelSpecification,
};

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['host', 'database', 'username'],
    additionalProperties: false,
    properties: {
      ...connectionProperties,
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Tables and views to expose as streams. By default, all accessible relations are included.',
      },
      replication_method: {
        type: 'string',
        enum: ['STANDARD', 'CDC'],
        default: 'STANDARD',
        description: 'Use cursor-based reads or MySQL binary-log change data capture.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor column for each table, keyed by table name.',
      },
      fetch_size: { type: 'integer', minimum: 1, default: 500 },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
      treat_tinyint1_as_integer: { type: 'boolean', default: false },
      cdc_server_id: { type: 'integer', minimum: 1, maximum: 4294967295 },
    },
  },
};

const mysqlCdcMetadataSchema: Record<string, JsonObject> = {
  _ab_cdc_log_file: { type: 'string' },
  _ab_cdc_log_pos: { type: 'integer' },
  _ab_cdc_updated_at: { type: 'string', format: 'date-time' },
  _ab_cdc_deleted_at: { type: ['string', 'null'], format: 'date-time' },
  _ab_cdc_truncate: { type: 'boolean' },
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
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class MysqlSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MysqlClient | undefined;
    try {
      client = await connectMysql(config, signal);
      await client.promise.query('SELECT 1');
      if (mysqlReplicationMethod(config) === 'CDC') {
        await validateMysqlCdcEnvironment(client);
        await currentMysqlBinlogPosition(client);
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'MySQL source connection could not be established',
      };
    } finally {
      await closeMysql(client);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const database = requiredString(config, 'database');
    const client = await connectMysql(config, signal);
    try {
      const relations = await listRelations(client, database, signal);
      const selected = selectedSourceRelations(config, relations);
      const cdcEnabled = mysqlReplicationMethod(config) === 'CDC';
      const cursorFields = cdcEnabled ? {} : sourceCursorFields(config);
      const relationByName = new Map(relations.map((relation) => [relation.name, relation]));
      for (const [tableName, fieldName] of Object.entries(cursorFields)) {
        const relation = relationByName.get(tableName);
        if (relation === undefined) {
          throw new ConfigurationError(`MySQL cursor_fields refers to unavailable table ${tableName}`);
        }
        const column = (await listColumns(client, relation, signal))
          .find((entry) => entry.column_name === fieldName);
        if (column === undefined) {
          throw new ConfigurationError(`MySQL cursor column ${fieldName} was not found in ${tableName}`);
        }
        validateCursorColumn(column, tableName, fieldName);
      }
      const streams: AirbyteStream[] = [];
      for (const relation of selected) {
        throwIfAborted(signal);
        streams.push(await sourceStream(
          client,
          relation,
          cursorFields[relation.name],
          config.treat_tinyint1_as_integer === true,
          cdcEnabled,
          signal,
        ));
      }
      return { streams };
    } finally {
      await closeMysql(client);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    if (mysqlReplicationMethod(config) === 'CDC'
      && catalog.streams.some((configured) => configured.sync_mode === 'incremental')) {
      yield* readMysqlCdc(config, catalog, state, signal);
      return;
    }
    const database = requiredString(config, 'database');
    const client = await connectMysql(config, signal);
    try {
      const relations = await listRelations(client, database, signal);
      const relationByName = new Map(relations.map((relation) => [relation.name, relation]));
      const cursorFields = sourceCursorFields(config);
      const stateManager = new ConnectorStateManager(state ?? []);
      const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
      const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');
      const treatTinyint1AsInteger = config.treat_tinyint1_as_integer === true;

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        if (configured.stream.namespace !== undefined && configured.stream.namespace !== database) {
          throw new ConfigurationError(`MySQL stream ${configured.stream.name} belongs to another database`);
        }
        const relation = relationByName.get(configured.stream.name);
        if (relation === undefined) {
          throw new ConfigurationError(`MySQL table ${configured.stream.name} is not available`);
        }
        const cursorField = cursorFields[relation.name];
        if (configured.sync_mode === 'incremental' && cursorField === undefined) {
          throw new ConfigurationError(`MySQL stream ${relation.name} requires a configured cursor_fields entry for incremental syncs`);
        }
        if (configured.sync_mode === 'incremental'
          && configured.cursor_field !== undefined
          && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
          throw new ConfigurationError(`MySQL stream ${relation.name} must use its configured cursor field ${cursorField}`);
        }

        const columns = await listColumns(client, relation, signal);
        if (cursorField !== undefined) {
          const cursorColumn = columns.find((column) => column.column_name === cursorField);
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`MySQL cursor column ${cursorField} was not found in ${relation.name}`);
          }
          validateCursorColumn(cursorColumn, relation.name, cursorField);
        }
        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, database)
          : {};
        let previousCursor: string | number | undefined;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && Object.hasOwn(streamState, cursorField)) {
          previousCursor = supportedCursorValue(streamState[cursorField], relation.name, cursorField);
        }

        // mysql2 rejects some object property names as result fields. Use safe
        // aliases for those columns and restore the original names after reading.
        const aliases = mysqlResultAliases(columns);
        const selection = mysqlResultSelection(columns, aliases);
        const orderBy = cursorField === undefined ? '' : ` ORDER BY ${quoteIdentifier(cursorField)}`;
        const queryText = configured.sync_mode === 'incremental' && cursorField !== undefined
          ? `SELECT ${selection} FROM ${qualifiedIdentifier(relation)}${previousCursor === undefined
            ? ''
            : ` WHERE (${quoteIdentifier(cursorField)} >= ? OR ${quoteIdentifier(cursorField)} IS NULL)`}${orderBy}`
          : `SELECT ${selection} FROM ${qualifiedIdentifier(relation)}`;
        const queryValues: QueryValues[] = previousCursor === undefined ? [] : [previousCursor];
        const query = client.connection.query(queryText, queryValues);
        // mysql2 removes its stream error listener when the stream closes.
        query.on('error', () => undefined);
        const rowStream = query.stream({ highWaterMark: fetchSize });
        const removeStreamAbort = cancelMysqlRowStream(rowStream, signal);
        let latestCursor = previousCursor;
        let recordsSinceCheckpoint = 0;
        let emittedCheckpoint = false;
        let totalRecords = 0;
        try {
          for await (const rawRow of rowStream) {
            throwIfAborted(signal);
            const row = mysqlResultRow(rawRow as Record<string, unknown>, columns, aliases);
            const data = mysqlRowToJson(row, columns, treatTinyint1AsInteger);
            if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
              const value = supportedCursorValue(getJsonProperty(data, cursorField), relation.name, cursorField);
              if (latestCursor !== undefined && typeof value !== typeof latestCursor) {
                throw new ConfigurationError(`MySQL cursor ${relation.name}.${cursorField} must use one consistent type`);
              }
              latestCursor = value;
            }
            yield {
              type: 'RECORD',
              record: {
                stream: relation.name,
                namespace: database,
                data,
                emitted_at: Date.now(),
              },
            };
            recordsSinceCheckpoint += 1;
            totalRecords += 1;
            if (configured.sync_mode === 'incremental' && recordsSinceCheckpoint >= checkpointInterval) {
              if (cursorField !== undefined && latestCursor !== undefined) setJsonProperty(streamState, cursorField, latestCursor);
              yield streamStateEnvelope(relation, streamState, recordsSinceCheckpoint);
              recordsSinceCheckpoint = 0;
              emittedCheckpoint = true;
            }
          }
        } finally {
          removeStreamAbort();
          rowStream.destroy();
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(streamState, cursorField, latestCursor);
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
      await closeMysql(client);
    }
  }
}

interface MysqlCdcStreamPlan {
  configured: ConfiguredAirbyteStream;
  relation: MysqlRelation;
  columns: MysqlColumn[];
  primaryKey: string[];
}

interface MysqlCdcSnapshot {
  client: MysqlClient;
  position: MysqlBinlogPosition;
}

interface MysqlCdcBinlogReader {
  zongji: ZongJi;
  queue: MysqlBinlogEventQueue;
  tunnel?: SshDatabaseTunnel;
  removeAbortListener?: () => void;
}

class MysqlBinlogEventBuffer implements MysqlBinlogEventQueue {
  private readonly events: AnyBinlogEvent[] = [];
  private readonly waiters: Array<{
    resolve: (event: AnyBinlogEvent) => void;
    reject: (error: Error) => void;
  }> = [];
  private failure: Error | undefined;

  get size(): number {
    return this.events.length;
  }

  push(event: AnyBinlogEvent): void {
    if (this.failure) return;
    const waiter = this.waiters.shift();
    if (waiter) waiter.resolve(event);
    else this.events.push(event);
  }

  fail(error: Error): void {
    if (this.failure) return;
    this.failure = error;
    this.events.length = 0;
    for (const waiter of this.waiters.splice(0)) waiter.reject(error);
  }

  next(): Promise<AnyBinlogEvent> {
    if (this.failure) return Promise.reject(this.failure);
    const event = this.events.shift();
    if (event) return Promise.resolve(event);
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }
}

async function* readMysqlCdc(
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  state: AirbyteStateMessage[] | undefined,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const database = requiredString(config, 'database');
  const client = await connectMysql(config, signal);
  let snapshotClient: MysqlClient | undefined;
  let binlogReader: MysqlCdcBinlogReader | undefined;
  try {
    const serverUuid = await validateMysqlCdcEnvironment(client);
    const relations = await listRelations(client, database, signal);
    const relationByName = new Map(relations.map((relation) => [relation.name, relation]));
    const plans: MysqlCdcStreamPlan[] = [];
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      if (configured.stream.namespace !== undefined && configured.stream.namespace !== database) {
        throw new ConfigurationError('MySQL CDC streams must belong to the configured database');
      }
      const relation = relationByName.get(configured.stream.name);
      if (!relation) {
        throw new ConfigurationError('MySQL CDC stream ' + configured.stream.name + ' is not available');
      }
      if (configured.sync_mode !== 'incremental') continue;
      if (relation.kind !== 'table') {
        throw new ConfigurationError('MySQL CDC incremental syncs require base tables');
      }
      if (relation.engine?.toLowerCase() !== 'innodb') {
        throw new ConfigurationError('MySQL CDC consistent snapshots require InnoDB tables: ' + relation.name);
      }
      const columns = await listColumns(client, relation, signal);
      const primaryKey = await primaryKeyColumns(client, relation, signal);
      if (primaryKey.length === 0) {
        throw new ConfigurationError('MySQL CDC incremental stream ' + relation.name + ' requires a primary key');
      }
      const properties = schemaProperties(configured.stream.json_schema);
      for (const name of Object.keys(mysqlCdcMetadataSchema)) {
        if (!Object.hasOwn(properties, name)) {
          throw new ConfigurationError(
            'Rediscover MySQL streams with replication_method CDC before syncing ' + relation.name,
          );
        }
      }
      for (const key of primaryKey) {
        if (!Object.hasOwn(properties, key)) {
          throw new ConfigurationError(
            'MySQL CDC primary key ' + key + ' is not present in stream ' + relation.name,
          );
        }
      }
      for (const name of Object.keys(mysqlCdcMetadataSchema)) {
        if (columns.some((column) => column.column_name === name)) {
          throw new ConfigurationError('MySQL table ' + relation.name + ' uses reserved CDC column ' + name);
        }
      }
      plans.push({ configured, relation, columns, primaryKey });
    }

    if (plans.length === 0) return;

    if (state?.some((entry) => entry.type !== 'GLOBAL')) {
      throw new ConfigurationError('Saved MySQL CDC state must be GLOBAL. Reset the source state and run a new snapshot.');
    }
    const identity: MysqlCdcIdentity = {
      database,
      serverUuid,
      streams: plans.map((plan) => plan.relation.name).sort(),
      schemaHash: createHash('sha256').update(JSON.stringify(plans.map((plan) => ({
        name: plan.relation.name,
        columns: plan.columns.map((column) => [column.column_name, column.column_type, column.is_nullable]),
        primaryKey: plan.primaryKey,
        fields: Object.keys(schemaProperties(plan.configured.stream.json_schema)).sort(),
      })).sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0))).digest('hex'),
    };
    const stateManager = new ConnectorStateManager(state ?? []);
    if (state?.length && stateManager.getSharedState() === undefined) {
      throw new ConfigurationError('Saved MySQL CDC state is incomplete. Reset the source state and run a new snapshot.');
    }
    let position = readMysqlCdcPosition(stateManager.getSharedState(), identity);
    const checkpoint = (at: MysqlBinlogPosition, recordCount: number): AirbyteMessage =>
      mysqlCdcStateEnvelope(stateManager, at, identity, recordCount);
    let upperBound: MysqlBinlogStatus;
    let emittedState = false;

    if (position === undefined) {
      const snapshot = await beginMysqlConsistentSnapshot(config, signal);
      snapshotClient = snapshot.client;
      let snapshotRecordCount = 0;
      const snapshotTime = new Date().toISOString();
      try {
        const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
        const treatTinyint1AsInteger = config.treat_tinyint1_as_integer === true;
        for (const plan of plans) {
          throwIfAborted(signal);
          const columns = await listColumns(snapshot.client, plan.relation, signal);
          assertMysqlCdcColumnLayout(plan.columns, columns, plan.relation);
          const primaryKey = await primaryKeyColumns(snapshot.client, plan.relation, signal);
          if (JSON.stringify(primaryKey) !== JSON.stringify(plan.primaryKey)) {
            throw new ConfigurationError('MySQL primary key changed during the CDC snapshot for ' + plan.relation.name);
          }
          for await (const rawData of readMysqlRelationRows(
            snapshot.client,
            plan.relation,
            columns,
            fetchSize,
            treatTinyint1AsInteger,
            signal,
          )) {
            throwIfAborted(signal);
            yield mysqlCdcRecordEnvelope(
              plan.configured,
              plan.relation,
              rawData,
              snapshot.position,
              snapshotTime,
              false,
            );
            snapshotRecordCount += 1;
          }
        }
        await snapshot.client.promise.commit();
      } catch (error) {
        await snapshot.client.promise.rollback().catch(() => undefined);
        throw error;
      } finally {
        await closeMysql(snapshot.client);
        snapshotClient = undefined;
      }

      upperBound = await currentMysqlBinlogPosition(client);
      ensureMysqlBinlogPositionAvailable(snapshot.position, upperBound);
      position = snapshot.position;
      yield checkpoint(position, snapshotRecordCount);
      emittedState = true;
    } else {
      upperBound = await currentMysqlBinlogPosition(client);
      ensureMysqlBinlogPositionAvailable(position, upperBound);
    }

    const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
    const treatTinyint1AsInteger = config.treat_tinyint1_as_integer === true;
    let fullRefreshRecordCount = 0;
    for (const configured of catalog.streams) {
      if (configured.sync_mode !== 'full_refresh') continue;
      throwIfAborted(signal);
      const relation = relationByName.get(configured.stream.name);
      if (!relation) throw new ConfigurationError('MySQL table ' + configured.stream.name + ' is not available');
      const columns = await listColumns(client, relation, signal);
      for await (const data of readMysqlRelationRows(
        client,
        relation,
        columns,
        fetchSize,
        treatTinyint1AsInteger,
        signal,
      )) {
        throwIfAborted(signal);
        yield {
          type: 'RECORD',
          record: {
            stream: relation.name,
            namespace: database,
            data,
            emitted_at: Date.now(),
          },
        };
        fullRefreshRecordCount += 1;
      }
    }
    if (fullRefreshRecordCount > 0) {
      yield checkpoint(position, fullRefreshRecordCount);
      emittedState = true;
    }

    if (compareMysqlBinlogPositions(position, upperBound, upperBound.files) >= 0) {
      if (!emittedState) {
        yield checkpoint(position, 0);
      }
      return;
    }

    const planByStream = new Map(plans.map((plan) => [
      descriptorKey(plan.relation.name, plan.relation.database),
      plan,
    ]));
    binlogReader = await startMysqlCdcBinlogReader(
      config,
      position,
      { [database]: plans.map((plan) => plan.relation.name) },
      signal,
    );
    let lastCheckpoint = position;
    let eventFile = position.file;
    let recordsSinceCheckpoint = 0;
    let reachedUpperBound = false;
    while (!reachedUpperBound) {
      throwIfAborted(signal);
      const event = await binlogReader.queue.next();
      if (binlogReader.queue.size < 8) binlogReader.zongji.connection?.resume();
      const eventType = event.getTypeName();
      if (eventType === 'TransactionPayload' || eventType === 'PartialUpdateRows') {
        throw new ConfigurationError(
          'MySQL CDC requires uncompressed transactions and complete JSON row images',
        );
      }

      const eventPosition = mysqlBinlogEventPosition(event, eventFile);
      if (eventType === 'Rotate' && eventPosition) eventFile = eventPosition.file;
      if (eventPosition !== undefined
        && compareMysqlBinlogPositions(eventPosition, upperBound, upperBound.files) > 0) {
        reachedUpperBound = true;
        break;
      }

      const truncate = mysqlCdcTruncateTarget(event);
      if (truncate !== undefined) {
        const plan = planByStream.get(descriptorKey(truncate.name, truncate.database));
        if (plan === undefined && plans.some((entry) => entry.relation.name.toLowerCase() === truncate.name.toLowerCase()
          && entry.relation.database.toLowerCase() === truncate.database.toLowerCase())) {
          throw new ConfigurationError('MySQL CDC cannot resolve the case of a TRUNCATE target. Reset the source state and run a new snapshot.');
        }
        if (plan !== undefined) {
          yield mysqlCdcRecordEnvelope(
            plan.configured, plan.relation, { _ab_cdc_truncate: true }, eventPosition ?? position,
            mysqlBinlogEventTime(event), false,
          );
          recordsSinceCheckpoint += 1;
        }
      } else {
        assertMysqlCdcQuerySupported(event, database);
      }

      const rowEvent = mysqlRowsEvent(event);
      if (rowEvent) {
        const plan = planByStream.get(descriptorKey(rowEvent.relation.name, rowEvent.relation.database));
        if (plan) {
          assertMysqlCdcColumnNames(plan.columns, rowEvent.columnNames, plan.relation);
          const eventTime = mysqlBinlogEventTime(event);
          for (const change of rowEvent.changes) {
            throwIfAborted(signal);
            const raw = mysqlRowToJson(
              change.data,
              plan.columns,
              treatTinyint1AsInteger,
            );
            if (change.before !== undefined) {
              const before = mysqlRowToJson(
                change.before,
                plan.columns,
                treatTinyint1AsInteger,
              );
              if (mysqlPrimaryKeyChanged(before, raw, plan.primaryKey)) {
                yield mysqlCdcRecordEnvelope(
                  plan.configured,
                  plan.relation,
                  before,
                  eventPosition ?? position,
                  eventTime,
                  true,
                );
                recordsSinceCheckpoint += 1;
              }
            }
            yield mysqlCdcRecordEnvelope(
              plan.configured,
              plan.relation,
              raw,
              eventPosition ?? position,
              eventTime,
              change.deleted,
            );
            recordsSinceCheckpoint += 1;
          }
        }
      }

      if (isMysqlCdcCheckpointEvent(event) && eventPosition) {
        const safePosition = eventPosition;
        const comparison = compareMysqlBinlogPositions(safePosition, upperBound, upperBound.files);
        if (comparison > 0) {
          reachedUpperBound = true;
          break;
        }
        if (compareMysqlBinlogPositions(safePosition, lastCheckpoint, upperBound.files) > 0) {
          lastCheckpoint = safePosition;
          yield checkpoint(lastCheckpoint, recordsSinceCheckpoint);
          recordsSinceCheckpoint = 0;
          emittedState = true;
        }
        if (comparison >= 0) reachedUpperBound = true;
      }
    }

    if (!emittedState && recordsSinceCheckpoint === 0) {
      yield checkpoint(lastCheckpoint, 0);
    }
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    if (error instanceof ConfigurationError) throw error;
    throw new SyncError('MySQL CDC could not complete the source sync', { cause: error });
  } finally {
    if (binlogReader) await closeMysqlCdcBinlogReader(binlogReader);
    await closeMysql(snapshotClient);
    await closeMysql(client);
  }
}

async function* readMysqlRelationRows(
  client: MysqlClient,
  relation: MysqlRelation,
  columns: MysqlColumn[],
  fetchSize: number,
  treatTinyint1AsInteger: boolean,
  signal?: AbortSignal,
): AsyncGenerator<JsonObject> {
  const aliases = mysqlResultAliases(columns);
  const selection = mysqlResultSelection(columns, aliases);
  const query = client.connection.query('SELECT ' + selection + ' FROM ' + qualifiedIdentifier(relation));
  query.on('error', () => undefined);
  const rowStream = query.stream({ highWaterMark: fetchSize });
  const removeStreamAbort = cancelMysqlRowStream(rowStream, signal);
  try {
    for await (const rawRow of rowStream) {
      throwIfAborted(signal);
      yield mysqlRowToJson(mysqlResultRow(rawRow as Record<string, unknown>, columns, aliases), columns, treatTinyint1AsInteger);
    }
  } finally {
    removeStreamAbort();
    rowStream.destroy();
  }
}

function cancelMysqlRowStream(stream: Readable, signal: AbortSignal | undefined): () => void {
  if (signal === undefined) return () => undefined;
  const onAbort = (): void => { stream.destroy(abortReason(signal)); };
  if (signal.aborted) onAbort();
  else signal.addEventListener('abort', onAbort, { once: true });
  return () => signal.removeEventListener('abort', onAbort);
}

function mysqlCdcRecordEnvelope(
  configured: ConfiguredAirbyteStream,
  relation: MysqlRelation,
  data: JsonObject,
  position: MysqlBinlogPosition,
  timestamp: string,
  deleted: boolean,
): AirbyteMessage {
  const cdcData: JsonObject = {
    ...data,
    _ab_cdc_log_file: position.file,
    _ab_cdc_log_pos: position.position,
    _ab_cdc_updated_at: timestamp,
    ...(deleted ? { _ab_cdc_deleted_at: timestamp } : {}),
  };
  return {
    type: 'RECORD',
    record: {
      stream: relation.name,
      namespace: relation.database,
      data: selectStreamFields(cdcData, configured.stream.json_schema),
      emitted_at: Date.now(),
    },
  };
}

function mysqlCdcStateEnvelope(
  stateManager: ConnectorStateManager,
  position: MysqlBinlogPosition,
  identity: MysqlCdcIdentity,
  recordCount: number,
): AirbyteMessage {
  stateManager.setSharedState(mysqlCdcSharedState(position, identity));
  const message = stateManager.createGlobalStateMessage();
  if (message.type !== 'STATE') throw new ConfigurationError('MySQL CDC could not create a global checkpoint');
  return {
    ...message,
    state: {
      ...message.state,
      sourceStats: { recordCount },
    },
  };
}

function mysqlCdcSharedState(position: MysqlBinlogPosition, identity: MysqlCdcIdentity): JsonObject {
  return {
    connector: 'mysql_cdc',
    version: 2,
    snapshot_complete: true,
    database: identity.database,
    server_uuid: identity.serverUuid,
    streams: identity.streams,
    schema_hash: identity.schemaHash,
    binlog_file: position.file,
    binlog_position: position.position,
  };
}

function readMysqlCdcPosition(
  sharedState: JsonObject | null | undefined,
  identity: MysqlCdcIdentity,
): MysqlBinlogPosition | undefined {
  if (sharedState === undefined) return undefined;
  if (!sharedState || sharedState.connector !== 'mysql_cdc' || sharedState.version !== 2
    || sharedState.snapshot_complete !== true
    || sharedState.database !== identity.database
    || sharedState.server_uuid !== identity.serverUuid
    || JSON.stringify(sharedState.streams) !== JSON.stringify(identity.streams)
    || sharedState.schema_hash !== identity.schemaHash
    || typeof sharedState.binlog_file !== 'string'
    || sharedState.binlog_file.length === 0
    || typeof sharedState.binlog_position !== 'number'
    || !Number.isSafeInteger(sharedState.binlog_position)
    || sharedState.binlog_position < 4) {
    throw new ConfigurationError('Saved MySQL CDC state does not match this source configuration. Reset the source state and run a new snapshot.');
  }
  return { file: sharedState.binlog_file, position: sharedState.binlog_position };
}

async function beginMysqlConsistentSnapshot(
  config: JsonObject,
  signal?: AbortSignal,
): Promise<MysqlCdcSnapshot> {
  const lockClient = await connectMysql(config, signal);
  let snapshotClient: MysqlClient | undefined;
  let lockAcquired = false;
  try {
    await lockClient.promise.query('FLUSH TABLES WITH READ LOCK');
    lockAcquired = true;
    const position = await currentMysqlBinlogPosition(lockClient);
    snapshotClient = await connectMysql(config, signal);
    await snapshotClient.promise.query('SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ');
    await snapshotClient.promise.query('START TRANSACTION WITH CONSISTENT SNAPSHOT');
    await lockClient.promise.query('UNLOCK TABLES');
    lockAcquired = false;
    await closeMysql(lockClient);
    return { client: snapshotClient, position };
  } catch (error) {
    if (lockAcquired) await lockClient.promise.query('UNLOCK TABLES').catch(() => undefined);
    await closeMysql(snapshotClient);
    await closeMysql(lockClient);
    if (signal?.aborted) throw abortReason(signal);
    if (isMysqlAccessDenied(error)) {
      throw new ConfigurationError(
        'MySQL CDC consistent snapshots require RELOAD and SELECT access for the source account.',
        { cause: error },
      );
    }
    throw new SyncError('MySQL CDC could not open a consistent snapshot.', { cause: error });
  }
}

async function validateMysqlCdcEnvironment(client: MysqlClient): Promise<string> {
  const [versionRows] = await client.promise.query<(RowDataPacket & { server_version: string; server_uuid: string })[]>(
    'SELECT VERSION() AS server_version, @@server_uuid AS server_uuid',
  );
  const version = versionRows[0]?.server_version ?? '';
  if (/mariadb/iu.test(version)) {
    throw new ConfigurationError('MySQL CDC currently targets MySQL servers.');
  }
  const serverUuid = versionRows[0]?.server_uuid;
  if (!serverUuid) throw new ConfigurationError('MySQL CDC requires a server UUID.');
  const [rows] = await client.promise.query<
    (RowDataPacket & { Variable_name: string; Value: string })[]
  >(
    "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_metadata', 'binlog_transaction_compression', 'binlog_row_value_options', 'server_id')",
  );
  const variables = new Map(rows.map((row) => [row.Variable_name.toLowerCase(), row.Value]));
  if (variables.get('log_bin')?.toLowerCase() !== 'on') {
    throw new ConfigurationError('MySQL CDC requires log_bin=ON.');
  }
  if (variables.get('binlog_format')?.toLowerCase() !== 'row') {
    throw new ConfigurationError('MySQL CDC requires binlog_format=ROW.');
  }
  if (variables.get('binlog_row_image')?.toLowerCase() !== 'full') {
    throw new ConfigurationError('MySQL CDC requires binlog_row_image=FULL.');
  }
  if (variables.get('binlog_row_metadata')?.toLowerCase() !== 'full') {
    throw new ConfigurationError('MySQL CDC requires binlog_row_metadata=FULL.');
  }
  if (variables.get('binlog_transaction_compression')?.toLowerCase() === 'on') {
    throw new ConfigurationError('Set binlog_transaction_compression=OFF for MySQL CDC.');
  }
  if ((variables.get('binlog_row_value_options') ?? '').toUpperCase().includes('PARTIAL_JSON')) {
    throw new ConfigurationError('MySQL CDC requires complete JSON row images.');
  }
  const serverId = Number(variables.get('server_id'));
  if (!Number.isSafeInteger(serverId) || serverId < 1) {
    throw new ConfigurationError('MySQL CDC requires a non-zero MySQL server_id.');
  }
  return serverUuid;
}

async function currentMysqlBinlogPosition(client: MysqlClient): Promise<MysqlBinlogStatus> {
  let statusRows: (RowDataPacket & { File?: string; Position?: number | string; Log_name?: string })[];
  try {
    [statusRows] = await client.promise.query<
      (RowDataPacket & { File?: string; Position?: number | string; Log_name?: string })[]
    >('SHOW BINARY LOG STATUS');
  } catch {
    try {
      [statusRows] = await client.promise.query<
        (RowDataPacket & { File?: string; Position?: number | string; Log_name?: string })[]
      >('SHOW MASTER STATUS');
    } catch (error) {
      if (isMysqlAccessDenied(error)) {
        throw new ConfigurationError('MySQL CDC requires REPLICATION CLIENT access to binary log status.', {
          cause: error,
        });
      }
      throw new SyncError('MySQL CDC could not read the binary log status.', { cause: error });
    }
  }
  const status = statusRows[0];
  const file = status?.File ?? status?.Log_name;
  const position = Number(status?.Position);
  if (!file || !Number.isSafeInteger(position) || position < 4) {
    throw new ConfigurationError('MySQL binary logging is unavailable or has no current log position.');
  }
  let files: string[];
  try {
    const [rows] = await client.promise.query<
      (RowDataPacket & { Log_name?: string; File?: string })[]
    >('SHOW BINARY LOGS');
    files = rows
      .map((row) => row.Log_name ?? row.File)
      .filter((name): name is string => typeof name === 'string');
  } catch (error) {
    if (isMysqlAccessDenied(error)) {
      throw new ConfigurationError('MySQL CDC requires REPLICATION CLIENT access to the binary log file list.', {
        cause: error,
      });
    }
    throw new SyncError('MySQL CDC could not read the binary log file list.', { cause: error });
  }
  if (!files.includes(file)) files.push(file);
  return { file, position, files };
}

function ensureMysqlBinlogPositionAvailable(
  position: MysqlBinlogPosition,
  current: MysqlBinlogStatus,
): void {
  if (!current.files.includes(position.file)) {
    throw new ConfigurationError(
      'The saved MySQL binlog file has expired. Refresh the MySQL source to establish a new CDC snapshot.',
    );
  }
  if (compareMysqlBinlogPositions(position, current, current.files) > 0) {
    throw new ConfigurationError('The saved MySQL CDC position is ahead of the server binlog.');
  }
}

function compareMysqlBinlogPositions(
  left: MysqlBinlogPosition,
  right: MysqlBinlogPosition,
  knownFiles: string[],
): number {
  if (left.file === right.file) return Math.sign(left.position - right.position);
  const leftIndex = knownFiles.indexOf(left.file);
  const rightIndex = knownFiles.indexOf(right.file);
  if (leftIndex >= 0 && rightIndex >= 0) return Math.sign(leftIndex - rightIndex);
  const leftFile = /^(.*?)([0-9]+)$/u.exec(left.file);
  const rightFile = /^(.*?)([0-9]+)$/u.exec(right.file);
  if (leftFile && rightFile && leftFile[1] === rightFile[1] && leftFile[2] && rightFile[2]) {
    const leftSequence = BigInt(leftFile[2]);
    const rightSequence = BigInt(rightFile[2]);
    return leftSequence < rightSequence ? -1 : leftSequence > rightSequence ? 1 : 0;
  }
  throw new ConfigurationError('MySQL CDC cannot order binlog files from different filename patterns.');
}

function mysqlBinlogEventPosition(
  event: AnyBinlogEvent,
  file: string,
): MysqlBinlogPosition | undefined {
  if (event.getTypeName() === 'Rotate') {
    const rotate = event as Extract<AnyBinlogEvent, { getTypeName(): 'Rotate' }>;
    return { file: rotate.binlogName, position: rotate.position };
  }
  return event.nextPosition > 0 ? { file, position: event.nextPosition } : undefined;
}

function mysqlRowsEvent(event: AnyBinlogEvent): {
  relation: MysqlRelation;
  columnNames: string[];
  changes: Array<{ data: Record<string, unknown>; before?: Record<string, unknown>; deleted: boolean }>;
} | undefined {
  const eventType = event.getTypeName();
  if (eventType !== 'WriteRows' && eventType !== 'UpdateRows' && eventType !== 'DeleteRows') return undefined;
  const rowsEvent = event as WriteRowsEvent | UpdateRowsEvent | DeleteRowsEvent;
  const tableMap = rowsEvent.tableMap[rowsEvent.tableId];
  if (!tableMap) throw new ConfigurationError('MySQL CDC row event has no table metadata.');
  const relation: MysqlRelation = {
    database: tableMap.parentSchema,
    name: tableMap.tableName,
    kind: 'table',
  };
  const columnNames = tableMapColumnNames(tableMap);
  const restoreRow = (row: Record<string, unknown>): Record<string, unknown> => {
    if (!columnNames.includes('__proto__')) return row;
    const alias = mysqlCdcProtoAlias(columnNames);
    if (!Object.hasOwn(row, alias)) {
      throw new ConfigurationError('MySQL CDC could not decode the __proto__ column in ' + relation.name);
    }
    return Object.fromEntries(Object.entries(row).map(([name, value]) =>
      [name === alias ? '__proto__' : name, value]));
  };
  if (eventType === 'UpdateRows') {
    const updates = (event as UpdateRowsEvent).rows;
    return {
      relation,
      columnNames,
      changes: updates.map((row) => ({
        data: restoreRow(row.after),
        before: restoreRow(row.before),
        deleted: false,
      })),
    };
  }
  if (eventType === 'DeleteRows') {
    return {
      relation,
      columnNames,
      changes: (event as DeleteRowsEvent).rows.map((row) => ({ data: restoreRow(row), deleted: true })),
    };
  }
  return {
    relation,
    columnNames,
    changes: (event as WriteRowsEvent).rows.map((row) => ({ data: restoreRow(row), deleted: false })),
  };
}

function mysqlCdcProtoAlias(columnNames: string[]): string {
  let index = 0;
  while (columnNames.includes('__airbyte_cdc_proto_' + index)) index += 1;
  return '__airbyte_cdc_proto_' + index;
}

function prepareMysqlCdcTableMap(tableMap: TableMapEntry | undefined): void {
  if (!tableMap) throw new ConfigurationError('MySQL CDC table map is missing.');
  const names = tableMapColumnNames(tableMap);
  const index = names.indexOf('__proto__');
  if (index < 0) return;
  const column = tableMap.columns?.[index];
  if (!column) throw new ConfigurationError('MySQL CDC column metadata is missing for ' + tableMap.tableName);
  // The binlog decoder assigns names to a plain object. Use a safe name while it reads rows.
  column.name = mysqlCdcProtoAlias(names);
}

function tableMapColumnNames(tableMap: TableMapEntry): string[] {
  if (tableMap.columnSchemas.length > 0) {
    return tableMap.columnSchemas.map((column) => column.COLUMN_NAME);
  }
  return tableMap.columns?.map((column) => column.name) ?? [];
}

function assertMysqlCdcColumnLayout(
  expected: MysqlColumn[],
  actual: MysqlColumn[],
  relation: MysqlRelation,
): void {
  const layout = (columns: MysqlColumn[]): string => JSON.stringify(columns.map((column) =>
    [column.column_name, column.column_type, column.is_nullable]));
  if (layout(expected) !== layout(actual)) {
    throw new ConfigurationError(
      'MySQL table schema changed during the CDC snapshot for ' + relation.name + '; refresh the source schema.',
    );
  }
}

function assertMysqlCdcColumnNames(
  columns: MysqlColumn[],
  eventColumnNames: string[],
  relation: MysqlRelation,
): void {
  const expectedNames = columns.map((column) => column.column_name);
  const actualNames = eventColumnNames;
  if (JSON.stringify(expectedNames) !== JSON.stringify(actualNames)) {
    throw new ConfigurationError(
      'MySQL table schema changed during CDC for ' + relation.name + '; refresh the source schema.',
    );
  }
}

function mysqlPrimaryKeyChanged(before: JsonObject, after: JsonObject, primaryKey: string[]): boolean {
  return primaryKey.some((key) => before[key] !== after[key]);
}

function mysqlBinlogEventTime(event: AnyBinlogEvent): string {
  return Number.isFinite(event.timestamp) && event.timestamp > 0
    ? new Date(event.timestamp).toISOString()
    : new Date().toISOString();
}

function isMysqlCdcCheckpointEvent(event: AnyBinlogEvent): boolean {
  const eventType = event.getTypeName();
  if (eventType === 'Xid' || eventType === 'Rotate'
    || eventType === 'Format' || eventType === 'PreviousGtids') return true;
  if (eventType !== 'Query') return false;
  const query = mysqlCdcQueryText((event as Extract<AnyBinlogEvent, { getTypeName(): 'Query' }>).query);
  return /^(COMMIT|ROLLBACK)\b/iu.test(query)
    || /^(CREATE|ALTER|DROP|RENAME|TRUNCATE)\b/iu.test(query);
}

function mysqlCdcQueryText(query: string): string {
  let sql = query.trim();
  while (true) {
    const comment = /^(?:\/\*(?![!+]|M!)[\s\S]*?\*\/|--(?=[\x00-\x20])[^\r\n]*(?:\r\n?|\n|$)|#[^\r\n]*(?:\r\n?|\n|$))/iu.exec(sql);
    if (comment === null) break;
    sql = sql.slice(comment[0].length).trimStart();
  }
  if (sql.startsWith('/*')) {
    throw new ConfigurationError('MySQL CDC cannot interpret an executable or incomplete query comment. Reset the source state and run a new snapshot.');
  }
  return sql;
}

function mysqlCdcTruncateTarget(event: AnyBinlogEvent): MysqlRelation | undefined {
  if (event.getTypeName() !== 'Query') return undefined;
  const query = event as Extract<AnyBinlogEvent, { getTypeName(): 'Query' }>;
  const sql = mysqlCdcQueryText(query.query);
  if (!/^TRUNCATE\b/iu.test(sql)) return undefined;
  const match = /^TRUNCATE\s+(?:TABLE\s+)?(`(?:``|[^`\\])+`|[A-Za-z_$][A-Za-z0-9_$]*)(?:\s*\.\s*(`(?:``|[^`\\])+`|[A-Za-z_$][A-Za-z0-9_$]*))?\s*;?\s*$/iu.exec(sql);
  if (match === null || query.errorCode !== 0 || (match[2] === undefined && !query.schema)) {
    throw new ConfigurationError('MySQL CDC cannot identify a TRUNCATE target safely. Reset the source state and run a new snapshot.');
  }
  const identifier = (value: string): string => value.startsWith('`')
    ? value.slice(1, -1).replaceAll('``', '`') : value;
  return {
    database: match[2] === undefined ? query.schema : identifier(match[1]!),
    name: identifier(match[2] ?? match[1]!),
  };
}

function assertMysqlCdcQuerySupported(event: AnyBinlogEvent, database: string): void {
  const type = event.getTypeName();
  if (type === 'XaPrepare') {
    throw new ConfigurationError('MySQL CDC requires transactions without XA.');
  }
  if (type !== 'Query') return;
  const query = event as Extract<AnyBinlogEvent, { getTypeName(): 'Query' }>;
  const sql = mysqlCdcQueryText(query.query);
  if (/^XA\b/iu.test(sql)) {
    throw new ConfigurationError('MySQL CDC requires transactions without XA.');
  }
  if (!/^(CREATE|ALTER|DROP|RENAME|TRUNCATE)\b/iu.test(sql)) return;
  const escapedDatabase = database.replaceAll('`', '``');
  if (query.schema.toLowerCase() === database.toLowerCase()
    || sql.toLowerCase().includes(database.toLowerCase())
    || sql.toLowerCase().includes(escapedDatabase.toLowerCase())) {
    throw new ConfigurationError('MySQL database schema changed during CDC. Reset the source state and run a new snapshot.');
  }
}

async function startMysqlCdcBinlogReader(
  config: JsonObject,
  position: MysqlBinlogPosition,
  includeSchema: Record<string, string[]>,
  signal?: AbortSignal,
): Promise<MysqlCdcBinlogReader> {
  const options = mysqlConnectionOptions(config);
  const tunnel = await openSshDatabaseTunnel(config, {
    host: requiredString(config, 'host'),
    port: positiveInteger(config.port, 3306, 'port'),
    timeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
  }, signal);
  if (tunnel !== undefined) options.stream = tunnel.createStream;
  let zongji: ZongJi;
  try {
    zongji = new ZongJi(options);
  } catch (error) {
    tunnel?.close();
    throw error;
  }
  const queue = new MysqlBinlogEventBuffer();
  let readyResolve: (() => void) | undefined;
  let readyReject: ((error: Error) => void) | undefined;
  let readySettled = false;
  const ready = new Promise<void>((resolve, reject) => {
    readyResolve = resolve;
    readyReject = reject;
  });
  const fail = (error: Error): void => {
    queue.fail(error);
    if (!readySettled) {
      readySettled = true;
      readyReject?.(error);
    }
  };
  const onAbort = (): void => {
    fail(abortReason(signal as AbortSignal));
    zongji.stop();
  };
  zongji.on('error', fail);
  zongji.on('ready', () => {
    if (readySettled) return;
    readySettled = true;
    readyResolve?.();
  });
  zongji.on('binlog', (event) => {
    if (event.getTypeName() === 'TableMap') {
      try {
        const tableMapEvent = event as import('@vlasky/zongji').TableMapEvent;
        prepareMysqlCdcTableMap(tableMapEvent.tableMap[tableMapEvent.tableId]);
      } catch (error) {
        fail(error instanceof Error ? error : new SyncError('MySQL CDC could not prepare table metadata.'));
        zongji.stop();
        return;
      }
    }
    queue.push(event);
    if (queue.size >= 32) zongji.connection?.pause();
  });
  signal?.addEventListener('abort', onAbort, { once: true });
  const timeout = setTimeout(() => {
    fail(new SyncError('MySQL CDC could not open the binary log stream before the connection timeout.'));
  }, positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'));
  try {
    zongji.start({
      filename: position.file,
      position: position.position,
      serverId: mysqlCdcServerId(config),
      includeSchema,
    });
    await ready;
    return {
      zongji,
      queue,
      ...(tunnel === undefined ? {} : { tunnel }),
      ...(signal === undefined ? {} : { removeAbortListener: () => signal.removeEventListener('abort', onAbort) }),
    };
  } catch (error) {
    signal?.removeEventListener('abort', onAbort);
    zongji.stop();
    tunnel?.close();
    if (signal?.aborted) throw abortReason(signal);
    if (error instanceof ConfigurationError) throw error;
    if (isMysqlAccessDenied(error)) {
      throw new ConfigurationError(
        'MySQL CDC replication requires REPLICATION SLAVE or REPLICATION REPLICA access.',
        { cause: error },
      );
    }
    throw new SyncError('MySQL could not start binary log replication.', { cause: error });
  } finally {
    clearTimeout(timeout);
  }
}

async function closeMysqlCdcBinlogReader(reader: MysqlCdcBinlogReader): Promise<void> {
  reader.removeAbortListener?.();
  try {
    if (reader.zongji.stopped) return;
    await new Promise<void>((resolve) => {
      let timeout: ReturnType<typeof setTimeout>;
      const finish = (): void => {
        clearTimeout(timeout);
        resolve();
      };
      reader.zongji.once('stopped', finish);
      timeout = setTimeout(finish, 5000);
      reader.zongji.stop();
    });
  } finally {
    reader.tunnel?.close();
  }
}

function mysqlCdcServerId(config: JsonObject): number {
  const configured = config.cdc_server_id;
  if (configured === undefined) return randomInt(1, 0xffff_ffff);
  if (typeof configured !== 'number'
    || !Number.isSafeInteger(configured)
    || configured < 1
    || configured > 0xffff_ffff) {
    throw new ConfigurationError('Configuration field cdc_server_id must be between 1 and 4294967295.');
  }
  return configured;
}

export class MysqlDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = destinationTarget(config, stream);
    return JSON.stringify([target.database, target.name]);
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MysqlClient | undefined;
    try {
      client = await connectMysql(config, signal);
      await client.promise.query('SELECT 1');
      return { status: 'SUCCEEDED' };
    } catch {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: 'MySQL destination connection could not be established' };
    } finally {
      await closeMysql(client);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const client = await connectMysql(config, signal);
    try {
      await client.promise.beginTransaction();
      try {
        for (const configured of catalog.streams) {
          throwIfAborted(signal);
          const target = destinationTarget(config, configured);
          if (await destinationTableExists(client, target.database, target.name)) {
            await client.promise.query(`DELETE FROM ${qualifiedIdentifier(target)}`);
          }
        }
        await client.promise.commit();
      } catch (error) {
        await client.promise.rollback().catch(() => undefined);
        throw error;
      }
    } finally {
      await closeMysql(client);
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
    const client = await connectMysql(config, signal);
    let tables: MysqlDestinationTable[] = [];
    let stagedWorkCommitted = false;
    const pending: PendingRecord[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      const entries = pending.splice(0, pending.length);
      await client.promise.beginTransaction();
      try {
        for (const entry of entries) {
          throwIfAborted(signal);
          if (entry.table.acceptsTruncate && entry.data._ab_cdc_truncate === true) {
            await client.promise.query(
              `DELETE FROM ${qualifiedIdentifier({ database: entry.table.database, name: entry.table.writeTable })}`,
            );
            if (entry.table.stagedGenerationMerge) entry.table.cdcTruncated = true;
            continue;
          }
          if (entry.table.acceptsDeletes && isCdcTombstone(entry.data)) {
            await deleteDeduplicatedRecord(client, entry.table, entry.data);
          } else {
            if (entry.table.stagedGenerationMerge && !entry.table.cdcTruncated) {
              await seedMysqlStage(client, entry.table, entry.data);
            }
            await insertRecord(client, entry.table, entry.data);
          }
        }
        await client.promise.commit();
      } catch (error) {
        await client.promise.rollback().catch(() => undefined);
        throw error;
      }
    };

    try {
      tables = await buildDestinationTables(client, config, catalog, signal);
      const byStream = new Map(tables.map((table) => [
        descriptorKey(table.configured.stream.name, table.configured.stream.namespace),
        table,
      ]));
      for (const table of tables) {
        throwIfAborted(signal);
        await createOrUpdateTable(client, table, signal);
        if (table.deduplicate) {
          await ensureUniqueKey(client, table.database, table.writeTable, table.primaryKey, signal);
          if (!table.overwrite && table.minimumGenerationId > 0
            && await hasOlderGeneration(client, table, signal)) {
            await createMysqlStage(client, table);
          }
        }
      }
      const hasStagedWork = tables.some((table) => table.overwrite || table.stagedGenerationMerge);

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const table = byStream.get(descriptorKey(message.record.stream, message.record.namespace));
          if (table === undefined) continue;
          const data = selectStreamFields(message.record.data, table.configured.stream.json_schema);
          await ensureColumns(client, table, data);
          pending.push({ table, data });
          if (pending.length >= batchSize) await flush();
        } else if (message.type === 'STATE') {
          await flush();
          if (hasStagedWork) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }
      await flush();
      if (hasStagedWork) {
        for (const table of tables) {
          throwIfAborted(signal);
          if (table.stagedGenerationMerge) {
            await mergeDeduplicatedStage(client, table);
            await client.promise.query(
              `DROP TABLE ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}`,
            );
          }
        }
        await replaceMysqlTables(client, tables.filter((table) => table.overwrite), onMessage, signal);
        stagedWorkCommitted = true;
        for (const state of deferredStates) yield state;
      }
    } finally {
      if (!stagedWorkCommitted) {
        const stagedTables = tables.filter((table) => table.overwrite || table.stagedGenerationMerge);
        if (stagedTables.length > 0) {
          const cleanupClient = signal?.aborted
            ? await connectMysql(config, AbortSignal.timeout(5000)).catch(() => undefined)
            : client;
          if (cleanupClient !== undefined) {
            try {
              for (const table of stagedTables) {
                await cleanupClient.promise.query(
                  `DROP TABLE IF EXISTS ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}`,
                ).catch(() => undefined);
              }
            } finally {
              if (cleanupClient !== client) await closeMysql(cleanupClient);
            }
          }
        }
      }
      await closeMysql(client);
    }
  }
}

async function connectMysql(config: JsonObject, signal?: AbortSignal): Promise<MysqlClient> {
  throwIfAborted(signal);
  const options = mysqlConnectionOptions(config);
  const tunnel = await openSshDatabaseTunnel(config, {
    host: requiredString(config, 'host'),
    port: positiveInteger(config.port, 3306, 'port'),
    timeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
  }, signal);
  if (tunnel !== undefined) options.stream = tunnel.createStream;
  let connection: MysqlConnection;
  try {
    connection = createConnection(options);
  } catch (error) {
    tunnel?.close();
    throw error;
  }
  let rejectConnection: ((error: Error) => void) | undefined;
  const onAbort = (): void => {
    connection.destroy();
    rejectConnection?.(abortReason(signal));
  };
  signal?.addEventListener('abort', onAbort, { once: true });
  try {
    await new Promise<void>((resolve, reject) => {
      rejectConnection = reject;
      if (signal?.aborted) {
        onAbort();
        return;
      }
      connection.connect((error) => error ? reject(error) : resolve());
    });
    rejectConnection = undefined;
    throwIfAborted(signal);
    return {
      connection,
      promise: cancellableMysqlPromise(connection.promise(), signal),
      ...(tunnel === undefined ? {} : { tunnel }),
      ...(signal === undefined ? {} : { signal }),
      ...(signal === undefined ? {} : { removeAbortListener: () => signal.removeEventListener('abort', onAbort) }),
    };
  } catch (error) {
    signal?.removeEventListener('abort', onAbort);
    connection.destroy();
    tunnel?.close();
    throw error;
  }
}

function cancellableMysqlPromise(connection: MysqlPromiseConnection, signal: AbortSignal | undefined): MysqlPromiseConnection {
  if (signal === undefined) return connection;
  const operations = new Set<PropertyKey>(['query', 'beginTransaction', 'commit', 'rollback']);
  return new Proxy(connection, {
    get(target, property, receiver) {
      const method: unknown = Reflect.get(target, property, receiver);
      if (!operations.has(property) || typeof method !== 'function') return method;
      return (...args: unknown[]) => {
        if (signal.aborted) return Promise.reject(abortReason(signal));
        return new Promise<unknown>((resolve, reject) => {
          const onAbort = (): void => reject(abortReason(signal));
          signal.addEventListener('abort', onAbort, { once: true });
          try {
            const result: unknown = Reflect.apply(method, target, args);
            Promise.resolve(result).then(
              (value) => { signal.removeEventListener('abort', onAbort); resolve(value); },
              (error: unknown) => { signal.removeEventListener('abort', onAbort); reject(error); },
            );
          } catch (error) {
            signal.removeEventListener('abort', onAbort);
            reject(error);
          }
        });
      };
    },
  });
}

function mysqlConnectionOptions(config: JsonObject): ConnectionOptions {
  const ssl = mysqlSsl(config);
  return {
    host: requiredString(config, 'host'),
    port: positiveInteger(config.port, 3306, 'port'),
    database: requiredString(config, 'database'),
    user: requiredString(config, 'username'),
    ...(config.password === undefined ? {} : { password: passwordValue(config.password) }),
    ...(ssl === undefined ? {} : { ssl }),
    connectTimeout: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    supportBigNumbers: true,
    bigNumberStrings: true,
    dateStrings: true,
    jsonStrings: true,
    charset: 'utf8mb4',
  };
}

function mysqlSsl(config: JsonObject): ConnectionOptions['ssl'] {
  const mode = optionalString(config, 'ssl_mode') ?? 'verify_identity';
  const ca = optionalString(config, 'ssl_ca_certificate');
  switch (mode) {
    case 'disable':
      return undefined;
    case 'require':
      return { rejectUnauthorized: false, ...(ca === undefined ? {} : { ca }) };
    case 'verify_ca':
      return {
        rejectUnauthorized: true,
        checkServerIdentity: () => undefined,
        ...(ca === undefined ? {} : { ca }),
      } as NonNullable<ConnectionOptions['ssl']>;
    case 'verify_identity':
      return { rejectUnauthorized: true, ...(ca === undefined ? {} : { ca }) };
    default:
      throw new ConfigurationError('Configuration field ssl_mode must be disable, require, verify_ca, or verify_identity');
  }
}

async function closeMysql(client: MysqlClient | undefined): Promise<void> {
  if (client === undefined) return;
  client.removeAbortListener?.();
  try {
    if (client.signal?.aborted) client.connection.destroy();
    else await client.promise.end().catch(() => client.connection.destroy());
  } finally {
    client.tunnel?.close();
  }
}

async function listRelations(
  client: MysqlClient,
  database: string,
  signal?: AbortSignal,
): Promise<MysqlRelation[]> {
  throwIfAborted(signal);
  const rows = await queryRows<{ table_name: string; table_type: string; engine: string | null } & RowDataPacket>(
    client,
    `SELECT TABLE_NAME AS table_name, TABLE_TYPE AS table_type, ENGINE AS engine
     FROM information_schema.TABLES
     WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN ('BASE TABLE', 'VIEW')
     ORDER BY TABLE_NAME`,
    [database],
  );
  return rows.map((row) => ({
    database,
    name: row.table_name,
    kind: row.table_type === 'BASE TABLE' ? 'table' : 'view',
    ...(row.engine === null ? {} : { engine: row.engine }),
  }));
}

async function listColumns(
  client: MysqlClient,
  relation: MysqlRelation,
  signal?: AbortSignal,
): Promise<MysqlColumn[]> {
  throwIfAborted(signal);
  return queryRows<MysqlColumn>(
    client,
    `SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type, COLUMN_TYPE AS column_type,
            IS_NULLABLE AS is_nullable, ORDINAL_POSITION AS ordinal_position,
            CHARACTER_MAXIMUM_LENGTH AS character_maximum_length,
            NUMERIC_PRECISION AS numeric_precision
     FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
     ORDER BY ORDINAL_POSITION`,
    [relation.database, relation.name],
  );
}

function mysqlResultAliases(columns: MysqlColumn[]): string[] | undefined {
  if (!columns.some((column) => Object.hasOwn(Object.prototype, column.column_name))) return undefined;
  const names = new Set(columns.map((column) => column.column_name.toLowerCase()));
  let group = 0;
  let aliases: string[];
  do {
    aliases = columns.map((_, index) => `__airbyte_col_${group}_${index}`);
    group += 1;
  } while (aliases.some((alias) => names.has(alias)));
  return aliases;
}

function mysqlResultSelection(columns: MysqlColumn[], aliases: string[] | undefined): string {
  return aliases === undefined ? '*' : columns.map((column, index) =>
    `${quoteIdentifier(column.column_name)} AS ${quoteIdentifier(aliases[index]!)}`).join(', ');
}

function mysqlResultRow(
  raw: Record<string, unknown>, columns: MysqlColumn[], aliases: string[] | undefined,
): Record<string, unknown> {
  return aliases === undefined ? raw : Object.fromEntries(
    columns.map((column, index) => [column.column_name, raw[aliases[index]!]]),
  );
}

async function primaryKeyColumns(client: MysqlClient, relation: MysqlRelation, signal?: AbortSignal): Promise<string[]> {
  throwIfAborted(signal);
  const rows = await queryRows<{ column_name: string } & RowDataPacket>(
    client,
    `SELECT COLUMN_NAME AS column_name
     FROM information_schema.KEY_COLUMN_USAGE
     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
     ORDER BY ORDINAL_POSITION`,
    [relation.database, relation.name],
  );
  return rows.map((row) => row.column_name);
}

async function sourceStream(
  client: MysqlClient,
  relation: MysqlRelation,
  cursorField: string | undefined,
  treatTinyint1AsInteger: boolean,
  cdcEnabled = false,
  signal?: AbortSignal,
): Promise<AirbyteStream> {
  const columns = await listColumns(client, relation, signal);
  const primaryKey = await primaryKeyColumns(client, relation, signal);
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const column of columns) {
    properties[column.column_name] = mysqlColumnSchema(column, treatTinyint1AsInteger);
    if (column.is_nullable === 'NO') required.push(column.column_name);
  }
  const cdcCapable = cdcEnabled && relation.kind === 'table'
    && relation.engine?.toLowerCase() === 'innodb' && primaryKey.length > 0;
  if (cdcCapable) {
    for (const [name, schema] of Object.entries(mysqlCdcMetadataSchema)) {
      if (Object.hasOwn(properties, name)) {
        throw new ConfigurationError(`MySQL table ${relation.name} uses reserved CDC column ${name}`);
      }
      properties[name] = schema;
    }
  }
  return {
    name: relation.name,
    namespace: relation.database,
    json_schema: {
      type: 'object',
      properties,
      ...(required.length === 0 ? {} : { required }),
      additionalProperties: false,
    },
    supported_sync_modes: cdcEnabled
      ? cdcCapable ? ['incremental'] : ['full_refresh']
      : cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    source_defined_cursor: cdcEnabled ? cdcCapable : cursorField !== undefined,
    default_cursor_field: cdcEnabled
      ? []
      : cursorField === undefined ? [] : [cursorField],
    source_defined_primary_key: primaryKey.map((column) => [column]),
  };
}

function mysqlColumnSchema(column: MysqlColumn, treatTinyint1AsInteger: boolean): JsonObject {
  const dataType = column.data_type.toLowerCase();
  const columnType = column.column_type.toLowerCase();
  let type = 'string';
  let extra: JsonObject = {};
  if (dataType === 'bit') {
    if (/^bit\(1\)$/u.test(columnType)) type = 'boolean';
    else extra = { contentEncoding: 'base64' };
  } else if (dataType === 'tinyint' && /^tinyint\(1\)(?: unsigned)?$/u.test(columnType) && !treatTinyint1AsInteger) {
    type = 'boolean';
  } else if (['tinyint', 'smallint', 'mediumint', 'int', 'integer', 'year'].includes(dataType)) {
    type = 'integer';
  } else if (['float', 'double', 'real'].includes(dataType)) {
    type = 'number';
  } else if (['binary', 'varbinary', 'tinyblob', 'blob', 'mediumblob', 'longblob', 'geometry'].includes(dataType)) {
    extra = { contentEncoding: 'base64' };
  }
  const maxLength = mysqlColumnMaxLength(column);
  if (maxLength !== undefined && type === 'string' && extra.contentEncoding === undefined) {
    extra = { ...extra, maxLength };
  }
  return {
    type: column.is_nullable === 'YES' ? [type, 'null'] : type,
    ...extra,
  };
}

function mysqlColumnMaxLength(column: MysqlColumn): number | undefined {
  if (column.character_maximum_length !== null && Number.isSafeInteger(Number(column.character_maximum_length))) {
    return Number(column.character_maximum_length);
  }
  const dataType = column.data_type.toLowerCase();
  if (dataType === 'bigint') return 20;
  if (dataType === 'decimal' || dataType === 'numeric') {
    const precision = Number(column.numeric_precision);
    return Number.isSafeInteger(precision) ? precision + 2 : undefined;
  }
  return undefined;
}

function validateCursorColumn(column: MysqlColumn, tableName: string, fieldName: string): void {
  const orderedTypes = new Set([
    'bigint',
    'char',
    'date',
    'datetime',
    'decimal',
    'double',
    'float',
    'int',
    'integer',
    'enum',
    'longtext',
    'mediumint',
    'mediumtext',
    'numeric',
    'set',
    'smallint',
    'text',
    'tinytext',
    'time',
    'timestamp',
    'tinyint',
    'varchar',
    'year',
  ]);
  if (!orderedTypes.has(column.data_type.toLowerCase())) {
    throw new ConfigurationError(`MySQL cursor ${tableName}.${fieldName} must use a text, numeric, date, or time column`);
  }
}

function mysqlRowToJson(
  row: Record<string, unknown>,
  columns: MysqlColumn[],
  treatTinyint1AsInteger: boolean,
): JsonObject {
  const columnByName = new Map(columns.map((column) => [column.column_name, column]));
  return Object.fromEntries(Object.entries(row).map(([name, value]) => [
    name,
    mysqlValueToJson(value, columnByName.get(name), treatTinyint1AsInteger),
  ])) as JsonObject;
}

function mysqlValueToJson(value: unknown, column: MysqlColumn | undefined, treatTinyint1AsInteger: boolean): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('MySQL returned a non-finite number');
    if (column?.data_type.toLowerCase() === 'bit' && /^bit\(1\)$/u.test(column.column_type.toLowerCase())) {
      return value !== 0;
    }
    if (column?.data_type.toLowerCase() === 'tinyint'
      && /^tinyint\(1\)(?: unsigned)?$/u.test(column.column_type.toLowerCase())
      && !treatTinyint1AsInteger) return value !== 0;
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConfigurationError('MySQL returned an invalid date');
    return value.toISOString();
  }
  if (Buffer.isBuffer(value)) {
    if (column?.data_type.toLowerCase() === 'bit' && /^bit\(1\)$/u.test(column.column_type.toLowerCase())) {
      return value.some((byte) => byte !== 0);
    }
    return value.toString('base64');
  }
  if (Array.isArray(value)) return value.map((entry) => mysqlValueToJson(entry, undefined, treatTinyint1AsInteger));
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [
      key,
      mysqlValueToJson(entry, undefined, treatTinyint1AsInteger),
    ])) as JsonObject;
  }
  throw new ConfigurationError('MySQL returned a value that cannot be represented as JSON');
}

function selectedSourceRelations(config: JsonObject, relations: MysqlRelation[]): MysqlRelation[] {
  const requested = config.table_names;
  if (requested === undefined) return relations;
  if (!Array.isArray(requested) || !requested.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of non-empty table names');
  }
  const byName = new Map(relations.map((relation) => [relation.name, relation]));
  return (requested as string[]).map((tableName) => {
    const relation = byName.get(tableName);
    if (relation === undefined) throw new ConfigurationError(`MySQL table ${tableName} was not found`);
    return relation;
  });
}

function sourceCursorFields(config: JsonObject): Record<string, string> {
  const value = config.cursor_fields;
  const fields = Object.create(null) as Record<string, string>;
  if (value === undefined) return fields;
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field cursor_fields must map table names to column names');
  }
  for (const [tableName, fieldName] of Object.entries(value)) {
    if (tableName.length === 0 || typeof fieldName !== 'string' || fieldName.length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map table names to non-empty column names');
    }
    fields[tableName] = fieldName;
  }
  return fields;
}

function supportedCursorValue(value: JsonValue | undefined, tableName: string, fieldName: string): string | number {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`MySQL cursor ${tableName}.${fieldName} must contain non-null strings or finite numbers`);
}

function streamStateEnvelope(relation: MysqlRelation, state: JsonObject, recordCount: number): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name: relation.name, namespace: relation.database },
      stream_state: structuredClone(state),
    },
    sourceStats: { recordCount },
  });
}

async function buildDestinationTables(
  client: MysqlClient,
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  signal?: AbortSignal,
): Promise<MysqlDestinationTable[]> {
  const defaultDatabase = requiredString(config, 'database');
  const usedNames = new Set<string>();
  const tables: MysqlDestinationTable[] = [];
  for (const configured of catalog.streams) {
    throwIfAborted(signal);
    if (configured.destination_sync_mode !== 'append'
      && configured.destination_sync_mode !== 'overwrite'
      && configured.destination_sync_mode !== 'append_dedup') {
      throw new ConfigurationError(`MySQL destination does not support ${configured.destination_sync_mode}`);
    }
    const target = destinationTarget(config, configured, defaultDatabase);
    const key = JSON.stringify([target.database, target.name]);
    if (usedNames.has(key)) throw new ConfigurationError(`Multiple streams target MySQL table ${target.database}.${target.name}`);
    usedNames.add(key);
    const deduplicate = configured.destination_sync_mode === 'append_dedup';
    const propertySchemas = schemaProperties(configured.stream.json_schema);
    const acceptsDeletes = deduplicate && Object.hasOwn(propertySchemas, '_ab_cdc_deleted_at');
    for (const fieldName of Object.keys(propertySchemas)) assertMysqlIdentifier(fieldName, 'column name');
    const primaryKey = deduplicate ? configuredPrimaryKey(configured, propertySchemas) : [];
    if (deduplicate && Object.keys(propertySchemas).some((name) => name.toLowerCase() === '_airbyte_generation_id')) {
      throw new ConfigurationError(`Stream ${configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    const overwrite = configured.destination_sync_mode === 'overwrite'
      || deduplicate && configured.sync_mode === 'full_refresh';
    const generationId = nonNegativeInteger(configured.generation_id, 0, 'generation_id');
    const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 0, 'minimum_generation_id');
    if (minimumGenerationId > generationId) {
      throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
    }
    assertMysqlIdentifier(target.database, 'database');
    assertMysqlIdentifier(target.name, 'table name');
    const targetExists = await destinationTableExists(client, target.database, target.name);
    const writeTable = overwrite ? temporaryTableName() : target.name;
    const knownColumns = targetExists && !overwrite
      ? await listDestinationColumns(client, target.database, target.name)
      : new Set<string>();
    tables.push({
      configured,
      database: target.database,
      targetTable: target.name,
      writeTable,
      overwrite,
      stagedGenerationMerge: false,
      acceptsDeletes,
      acceptsTruncate: acceptsDeletes || (deduplicate && Object.hasOwn(propertySchemas, '_ab_cdc_truncate')),
      cdcTruncated: false,
      deduplicate,
      primaryKey,
      generationId,
      minimumGenerationId,
      targetExists,
      knownColumns,
      stagedColumnTypes: new Map(),
      stagedTargetColumns: new Set(),
      stagedWriteColumns: new Set(),
      propertySchemas,
    });
  }
  return tables;
}

async function createOrUpdateTable(
  client: MysqlClient,
  table: MysqlDestinationTable,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  await client.promise.query(`CREATE DATABASE IF NOT EXISTS ${quoteIdentifier(table.database)}`);
  const columns = Object.entries(table.propertySchemas).map(([name, schema]) => (
    `${quoteIdentifier(name)} ${mysqlSqlType(schema, table.primaryKey.includes(name))}`
  ));
  if (columns.length === 0) columns.push(`${quoteIdentifier('_airbyte_payload')} JSON`);
  if (table.deduplicate) {
    columns.push(`${quoteIdentifier('_airbyte_generation_id')} BIGINT NOT NULL DEFAULT 0`);
  }
  await client.promise.query(
    `CREATE TABLE IF NOT EXISTS ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}
     (${columns.join(', ')}) ENGINE=InnoDB`,
  );
  for (const name of await listDestinationColumns(client, table.database, table.writeTable)) table.knownColumns.add(name);
  for (const [name, schema] of Object.entries(table.propertySchemas)) {
    if (table.knownColumns.has(name)) continue;
    await client.promise.query(
      `ALTER TABLE ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}
       ADD COLUMN ${quoteIdentifier(name)} ${mysqlSqlType(schema, table.primaryKey.includes(name))}`,
    );
    table.knownColumns.add(name);
  }
  if (table.deduplicate && !table.knownColumns.has('_airbyte_generation_id')) {
    await client.promise.query(
      `ALTER TABLE ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}
       ADD COLUMN ${quoteIdentifier('_airbyte_generation_id')} BIGINT NOT NULL DEFAULT 0`,
    );
    table.knownColumns.add('_airbyte_generation_id');
  }
}

async function ensureUniqueKey(
  client: MysqlClient,
  database: string,
  tableName: string,
  primaryKey: string[],
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const relation = { database, name: tableName };
  const indexRows = await queryRows<{
    index_name: string;
    column_name: string | null;
    sub_part: number | null;
  } & RowDataPacket>(
    client,
    `SELECT INDEX_NAME AS index_name, COLUMN_NAME AS column_name, SUB_PART AS sub_part
     FROM information_schema.STATISTICS
     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND NON_UNIQUE = 0
     ORDER BY INDEX_NAME, SEQ_IN_INDEX`,
    [database, tableName],
  );
  const uniqueIndexes = new Map<string, Array<{ name: string; prefix: boolean }>>();
  for (const row of indexRows) {
    const columns = uniqueIndexes.get(row.index_name) ?? [];
    columns.push({ name: row.column_name ?? '', prefix: row.sub_part !== null });
    uniqueIndexes.set(row.index_name, columns);
  }
  const expectedColumns = [...primaryKey].sort();
  let hasExpectedIndex = false;
  for (const [name, columns] of uniqueIndexes) {
    if (columns.every((column) => !column.prefix)
      && JSON.stringify(columns.map((column) => column.name).sort()) === JSON.stringify(expectedColumns)) {
      hasExpectedIndex = true;
      continue;
    }
    if (name.startsWith('airbyte_pk_')) {
      await client.promise.query(
        `ALTER TABLE ${qualifiedIdentifier(relation)} DROP INDEX ${quoteIdentifier(name)}`,
      );
      continue;
    }
    throw new ConfigurationError(
      `MySQL destination table ${database}.${tableName} has a unique index ${name} that differs from its configured primary key`,
    );
  }
  if (hasExpectedIndex) return;
  const nullPredicate = primaryKey.map((column) => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
  const [missingKey] = await client.promise.query<RowDataPacket[]>(
    `SELECT 1 FROM ${qualifiedIdentifier(relation)} WHERE ${nullPredicate} LIMIT 1`,
  );
  if (missingKey.length > 0) {
    throw new ConfigurationError(`MySQL destination table ${database}.${tableName} contains a null primary key`);
  }
  const duplicateRows = await queryRows<RowDataPacket>(
    client,
    `SELECT 1 FROM ${qualifiedIdentifier(relation)}
     GROUP BY ${primaryKey.map(quoteIdentifier).join(', ')} HAVING COUNT(*) > 1 LIMIT 1`,
  );
  if (duplicateRows.length > 0) {
    throw new ConfigurationError(`MySQL destination table ${database}.${tableName} contains duplicate primary keys`);
  }
  const indexName = uniqueIndexName(primaryKey);
  await client.promise.query(
    `ALTER TABLE ${qualifiedIdentifier(relation)} ADD UNIQUE KEY ${quoteIdentifier(indexName)}
     (${primaryKey.map(quoteIdentifier).join(', ')})`,
  );
}

async function hasOlderGeneration(
  client: MysqlClient,
  table: MysqlDestinationTable,
  signal?: AbortSignal,
): Promise<boolean> {
  throwIfAborted(signal);
  const [rows] = await client.promise.query<RowDataPacket[]>(
    `SELECT 1 FROM ${qualifiedIdentifier({ database: table.database, name: table.targetTable })}
     WHERE ${quoteIdentifier('_airbyte_generation_id')} < ? OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL LIMIT 1`,
    [table.minimumGenerationId],
  );
  return rows.length > 0;
}

async function createMysqlStage(client: MysqlClient, table: MysqlDestinationTable): Promise<void> {
  table.writeTable = temporaryTableName();
  table.stagedGenerationMerge = true;
  table.stagedTargetColumns = new Set(table.knownColumns);
  table.stagedWriteColumns = new Set([...Object.keys(table.propertySchemas), '_airbyte_generation_id']);
  // A later batch may supply an open-schema column that an earlier partial update omitted.
  // Mirror the original types and key collations, then publish only the stream's columns.
  const columns = [...table.stagedTargetColumns].map(quoteIdentifier).join(', ');
  const keys = table.primaryKey.map(quoteIdentifier).join(', ');
  const stage = qualifiedIdentifier({ database: table.database, name: table.writeTable });
  const target = qualifiedIdentifier({ database: table.database, name: table.targetTable });
  await client.promise.query(
    `CREATE TABLE ${stage} (PRIMARY KEY (${keys})) ENGINE=InnoDB AS SELECT ${columns} FROM ${target} WHERE FALSE`,
  );
}

async function mergeDeduplicatedStage(client: MysqlClient, table: MysqlDestinationTable): Promise<void> {
  if (table.stagedColumnTypes.size > 0) {
    const targetColumns = await listDestinationColumns(client, table.database, table.targetTable);
    for (const [name, type] of table.stagedColumnTypes) {
      if (targetColumns.has(name)) continue;
      await client.promise.query(`ALTER TABLE ${qualifiedIdentifier({ database: table.database, name: table.targetTable })} ADD COLUMN ${quoteIdentifier(name)} ${type}`);
    }
  }
  const columns = [...table.stagedWriteColumns];
  const names = columns.map(quoteIdentifier).join(', ');
  const updates = columns
    .filter((column) => !table.primaryKey.includes(column))
    .map((column) => `${quoteIdentifier(column)} = VALUES(${quoteIdentifier(column)})`);
  if (updates.length === 0) throw new ConfigurationError('MySQL append_dedup requires writable columns');
  await client.promise.beginTransaction();
  try {
    const target = qualifiedIdentifier({ database: table.database, name: table.targetTable });
    const stage = qualifiedIdentifier({ database: table.database, name: table.writeTable });
    if (table.cdcTruncated) {
      await client.promise.query(`DELETE FROM ${target}`);
    } else if (table.deletedKeys) {
      const keys = table.primaryKey.map(quoteIdentifier).join(', ');
      await client.promise.query(`DELETE target FROM ${target} AS target JOIN ${table.deletedKeys} AS deleted USING (${keys})`);
    }
    await client.promise.query(
      `INSERT INTO ${target} (${names})
       SELECT ${names} FROM ${stage}
       ON DUPLICATE KEY UPDATE ${updates.join(', ')}`,
    );
    await client.promise.query(
      `DELETE FROM ${qualifiedIdentifier({ database: table.database, name: table.targetTable })}
       WHERE ${quoteIdentifier('_airbyte_generation_id')} < ? OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL`,
      [table.minimumGenerationId],
    );
    await client.promise.commit();
  } catch (error) {
    await client.promise.rollback().catch(() => undefined);
    throw error;
  }
}

async function replaceMysqlTables(
  client: MysqlClient,
  tables: MysqlDestinationTable[],
  onMessage?: (message: AirbyteMessage) => void | Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  if (tables.length === 0) return;
  const renames: string[] = [];
  const backups: MysqlRelation[] = [];
  for (const table of tables) {
    throwIfAborted(signal);
    const target = { database: table.database, name: table.targetTable };
    const staged = { database: table.database, name: table.writeTable };
    const [rows] = await client.promise.query<(RowDataPacket & { ENGINE: string | null; TABLE_TYPE: string })[]>(
      'SELECT ENGINE, TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?',
      [target.database, target.name],
    );
    if ((rows.length > 0) !== table.targetExists) {
      throw new ConfigurationError('MySQL overwrite target changed during the sync: ' + target.database + '.' + target.name);
    }
    if (rows.length > 0) {
      if (rows[0]?.ENGINE?.toLowerCase() !== 'innodb' || rows[0]?.TABLE_TYPE !== 'BASE TABLE') {
        throw new ConfigurationError('MySQL overwrite publication requires InnoDB target tables: ' + target.name);
      }
      const backup = { database: table.database, name: temporaryTableName() };
      backups.push(backup);
      renames.push(`${qualifiedIdentifier(target)} TO ${qualifiedIdentifier(backup)}`);
    }
    renames.push(`${qualifiedIdentifier(staged)} TO ${qualifiedIdentifier(target)}`);
  }
  throwIfAborted(signal);
  await client.promise.query(`RENAME TABLE ${renames.join(', ')}`);
  for (const backup of backups) {
    try {
      await client.promise.query(`DROP TABLE ${qualifiedIdentifier(backup)}`);
    } catch {
      await onMessage?.({ type: 'LOG', log: { level: 'WARN',
        message: 'MySQL overwrite published. Remove backup table ' + backup.database + '.' + backup.name + ' when ready.' } });
    }
  }
}

async function ensureColumns(
  client: MysqlClient,
  table: MysqlDestinationTable,
  data: JsonObject,
): Promise<void> {
  for (const [name, value] of Object.entries(data)) {
    if (table.deduplicate && name.toLowerCase() === '_airbyte_generation_id') {
      throw new ConfigurationError(`Stream ${table.configured.stream.name} uses the reserved column _airbyte_generation_id`);
    }
    if (table.stagedGenerationMerge) table.stagedWriteColumns.add(name);
    if (table.knownColumns.has(name)) continue;
    const schema = Object.hasOwn(table.propertySchemas, name) ? table.propertySchemas[name] ?? {} : inferSchema(value);
    await client.promise.query(
      `ALTER TABLE ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}
       ADD COLUMN ${quoteIdentifier(name)} ${mysqlSqlType(schema, false)}`,
    );
    if (table.stagedGenerationMerge) table.stagedColumnTypes.set(name, mysqlSqlType(schema, false));
    table.knownColumns.add(name);
  }
}

function selectStreamFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
}

async function seedMysqlStage(client: MysqlClient, table: MysqlDestinationTable, data: JsonObject): Promise<void> {
  const columns = [...table.stagedTargetColumns];
  if (columns.every((name) => Object.hasOwn(data, name) || name === '_airbyte_generation_id'
    || (name === '_ab_cdc_truncate' && table.acceptsTruncate)
    || (name === '_ab_cdc_deleted_at' && table.acceptsDeletes))) return;
  if (table.primaryKey.some((key) => getJsonProperty(data, key) == null)) return;
  const stage = qualifiedIdentifier({ database: table.database, name: table.writeTable });
  const target = qualifiedIdentifier({ database: table.database, name: table.targetTable });
  const predicate = table.primaryKey.map((key) => `${quoteIdentifier(key)} = ?`).join(' AND ');
  const values = table.primaryKey.map((key) => mysqlDestinationValue(getJsonProperty(data, key) ?? null, table.propertySchemas[key]));
  if ((await queryRows<RowDataPacket>(client, `SELECT 1 FROM ${stage} WHERE ${predicate} LIMIT 1`, values)).length > 0) return;
  const names = columns.map(quoteIdentifier).join(', ');
  const selected = columns.map((name) => name === '_airbyte_generation_id'
    ? `COALESCE(${quoteIdentifier(name)}, 0)` : quoteIdentifier(name)).join(', ');
  let live = '';
  if (table.deletedKeys) {
    const match = table.primaryKey.map((key) => `target.${quoteIdentifier(key)} = deleted.${quoteIdentifier(key)}`).join(' AND ');
    live = ` AND NOT EXISTS (SELECT 1 FROM ${table.deletedKeys} AS deleted WHERE ${match})`;
  }
  await client.promise.query(`INSERT INTO ${stage} (${names}) SELECT ${selected} FROM ${target} AS target WHERE ${predicate}${live}`, values);
}

async function insertRecord(client: MysqlClient, table: MysqlDestinationTable, data: JsonObject): Promise<void> {
  const entries = Object.entries(data);
  const columns = entries.length === 0 ? ['_airbyte_payload'] : entries.map(([name]) => name);
  const values: QueryValues[] = entries.length === 0
    ? [JSON.stringify(data)]
    : entries.map(([name, value]) => mysqlDestinationValue(value,
      Object.hasOwn(table.propertySchemas, name) ? table.propertySchemas[name] : undefined));
  if (table.deduplicate) {
    for (const key of table.primaryKey) {
      if (!Object.hasOwn(data, key) || data[key] === null) {
        throw new ConfigurationError(`MySQL append_dedup record is missing primary key ${key}`);
      }
    }
    columns.push('_airbyte_generation_id');
    values.push(table.generationId);
  }
  const placeholders = columns.map(() => '?').join(', ');
  const updates = table.deduplicate
    ? ` ON DUPLICATE KEY UPDATE ${columns
      .filter((column) => !table.primaryKey.includes(column))
      .map((column) => `${quoteIdentifier(column)} = VALUES(${quoteIdentifier(column)})`)
      .join(', ')}`
    : '';
  await client.promise.query(
    `INSERT INTO ${qualifiedIdentifier({ database: table.database, name: table.writeTable })}
     (${columns.map(quoteIdentifier).join(', ')}) VALUES (${placeholders})${updates}`,
    values,
  );
}

async function deleteDeduplicatedRecord(
  client: MysqlClient,
  table: MysqlDestinationTable,
  data: JsonObject,
): Promise<void> {
  for (const key of table.primaryKey) {
    if (!Object.hasOwn(data, key) || data[key] === null) {
      throw new ConfigurationError(`MySQL CDC delete record is missing primary key ${key}`);
    }
  }
  const predicate = table.primaryKey.map((key) => `${quoteIdentifier(key)} = ?`).join(' AND ');
  const values = table.primaryKey.map((key) => mysqlDestinationValue(data[key] ?? null, table.propertySchemas[key]));
  const stage = qualifiedIdentifier({ database: table.database, name: table.writeTable });
  await client.promise.query(`DELETE FROM ${stage} WHERE ${predicate}`, values);
  if (!table.stagedGenerationMerge || table.cdcTruncated) return;

  // A reinsert starts fresh, including target columns omitted from the entire refresh.
  // Keep the deleted keys on this connection until the publication transaction.
  const keys = table.primaryKey.map(quoteIdentifier).join(', ');
  if (!table.deletedKeys) {
    table.deletedKeys = qualifiedIdentifier({ database: table.database, name: table.writeTable + '_deletes' });
    await client.promise.query(
      `CREATE TEMPORARY TABLE ${table.deletedKeys} (PRIMARY KEY (${keys})) ENGINE=InnoDB AS SELECT ${keys} FROM ${stage} WHERE FALSE`,
    );
  }
  const firstKey = quoteIdentifier(table.primaryKey[0]!);
  await client.promise.query(
    `INSERT INTO ${table.deletedKeys} (${keys}) VALUES (${values.map(() => '?').join(', ')})
     ON DUPLICATE KEY UPDATE ${firstKey} = ${firstKey}`,
    values,
  );
}

function isCdcTombstone(data: JsonObject): boolean {
  const deletedAt = data._ab_cdc_deleted_at;
  return deletedAt !== undefined && deletedAt !== null;
}

function mysqlDestinationValue(value: JsonValue, schema?: JsonObject): QueryValues {
  if (value === null) return null;
  if (schema?.contentEncoding === 'base64' && typeof value === 'string') return Buffer.from(value, 'base64');
  if (typeof value === 'object') return JSON.stringify(value);
  return value;
}

function mysqlSqlType(schema: JsonObject, primaryKey: boolean): string {
  if (schema.contentEncoding === 'base64') {
    if (primaryKey) throw new ConfigurationError('MySQL primary key fields cannot use binary contentEncoding');
    return 'LONGBLOB';
  }
  const rawType = schema.type;
  const types = Array.isArray(rawType) ? rawType.filter((type) => type !== 'null') : [rawType];
  if (types.includes('object') || types.includes('array')) {
    if (primaryKey) throw new ConfigurationError('MySQL primary key fields must use scalar types');
    return 'JSON';
  }
  const type = types[0];
  if (type === 'boolean') return 'TINYINT(1)';
  if (type === 'integer') return 'BIGINT';
  if (type === 'number') return 'DOUBLE';
  if (primaryKey) {
    const maxLength = schema.maxLength;
    if (typeof maxLength !== 'number' || !Number.isSafeInteger(maxLength) || maxLength < 1 || maxLength > 768) {
      throw new ConfigurationError('MySQL string primary key fields need a maximum length of 768 characters or less');
    }
    return `VARCHAR(${maxLength})`;
  }
  return 'LONGTEXT';
}


function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`MySQL append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`MySQL primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const field = path[0];
    const property = properties[field];
    if (property === undefined) {
      throw new ConfigurationError(`MySQL primary key ${field} is not present in stream ${configured.stream.name}`);
    }
    const rawType = property.type;
    if (Array.isArray(rawType) && rawType.includes('null')) {
      throw new ConfigurationError(`MySQL primary key ${field} must not be nullable`);
    }
    if (keys.includes(field)) {
      throw new ConfigurationError(`MySQL primary key ${field} is listed more than once`);
    }
    keys.push(field);
  }
  return keys;
}

function inferSchema(value: JsonValue): JsonObject {
  if (typeof value === 'boolean') return { type: 'boolean' };
  if (typeof value === 'number') return { type: Number.isInteger(value) ? 'integer' : 'number' };
  if (typeof value === 'object' && value !== null) return { type: Array.isArray(value) ? 'array' : 'object' };
  return { type: 'string' };
}

function destinationTarget(
  config: JsonObject,
  configured: ConfiguredAirbyteStream,
  defaultDatabase = requiredString(config, 'database'),
): MysqlRelation {
  return {
    database: configured.stream.namespace ?? defaultDatabase,
    name: configured.destination_object_name ?? configured.stream.name,
  };
}

async function destinationTableExists(client: MysqlClient, database: string, tableName: string): Promise<boolean> {
  const [rows] = await client.promise.query<RowDataPacket[]>(
    'SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? LIMIT 1',
    [database, tableName],
  );
  return rows.length > 0;
}

async function listDestinationColumns(client: MysqlClient, database: string, tableName: string): Promise<Set<string>> {
  const rows = await queryRows<{ column_name: string } & RowDataPacket>(
    client,
    'SELECT COLUMN_NAME AS column_name FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?',
    [database, tableName],
  );
  return new Set(rows.map((row) => row.column_name));
}

async function queryRows<T extends RowDataPacket>(
  client: MysqlClient,
  sql: string,
  values: QueryValues[] = [],
): Promise<T[]> {
  const [rows] = await client.promise.query<T[]>(sql, values);
  return rows;
}

function uniqueIndexName(primaryKey: string[]): string {
  return `airbyte_pk_${createHash('sha256').update(JSON.stringify([...primaryKey].sort())).digest('hex').slice(0, 16)}`;
}

function temporaryTableName(): string {
  return `airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
}

function qualifiedIdentifier(relation: MysqlRelation): string {
  return `${quoteIdentifier(relation.database)}.${quoteIdentifier(relation.name)}`;
}

function quoteIdentifier(value: string): string {
  return escapeId(value, true);
}

function assertMysqlIdentifier(value: string, label: string): void {
  if (Array.from(value).length > 64 || /[\u{10000}-\u{10FFFF}]/u.test(value) || value.includes('\0')) {
    throw new ConfigurationError(`MySQL ${label} must use supported characters and contain no more than 64 characters`);
  }
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function mysqlReplicationMethod(config: JsonObject): 'STANDARD' | 'CDC' {
  const value = config.replication_method;
  if (value === undefined || value === 'STANDARD') return 'STANDARD';
  if (value === 'CDC') return 'CDC';
  throw new ConfigurationError('Configuration field replication_method must be STANDARD or CDC.');
}

function isMysqlAccessDenied(error: unknown): boolean {
  if (!isObject(error)) return false;
  const codes = new Set([
    'ER_ACCESS_DENIED_ERROR',
    'ER_DBACCESS_DENIED_ERROR',
    'ER_TABLEACCESS_DENIED_ERROR',
    'ER_SPECIFIC_ACCESS_DENIED_ERROR',
  ]);
  return typeof error.code === 'string' && codes.has(error.code)
    || error.errno === 1044
    || error.errno === 1045
    || error.errno === 1142
    || error.errno === 1227;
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
