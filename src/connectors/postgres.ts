import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { Client, Connection } from 'pg';
import type { ClientConfig, QueryResultRow } from 'pg';
import Cursor from 'pg-cursor';
import { LogicalReplicationService, PgoutputPlugin } from 'pg-logical-replication';
import type { Pgoutput } from 'pg-logical-replication';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { needsStagedRecordBaseline } from '../core/staged-record.js';
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { openSshDatabaseTunnel, sshDatabaseTunnelSpecification } from './ssh-database-tunnel.js';
import type { SshDatabaseTunnel } from './ssh-database-tunnel.js';
import { PostgresJsonValue, PostgresSourceTypes } from './postgres-types.js';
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

interface PostgresRelation {
  schema: string;
  name: string;
  oid?: number;
  kind?: string;
  replicaIdentity?: string;
  rowSecurityActive?: boolean;
}

interface PostgresColumn extends QueryResultRow {
  column_name: string;
  data_type: string;
  udt_name: string;
  is_nullable: 'YES' | 'NO';
  is_generated: 'ALWAYS' | 'NEVER';
  ordinal_position: number;
  type_oid: string;
  type_modifier: number;
}

interface PostgresPublishedTable {
  relationOid: number;
  primaryKey: string[];
  primaryKeyDeferrable: boolean;
  columnNames: string[] | null | undefined;
  hasRowFilter: boolean;
  generatedColumnsSupported: boolean;
}

interface PostgresDestinationTable {
  configured: ConfiguredAirbyteStream;
  schema: string;
  targetTable: string;
  writeTable: string;
  overwrite: boolean;
  stagedGenerationMerge: boolean;
  deduplicate: boolean;
  cdc: boolean;
  cdcTruncated: boolean;
  deletedKeys?: string;
  primaryKey: string[];
  generationId: number;
  minimumGenerationId: number;
  knownColumns: Set<string>;
  stagedColumnTypes: Map<string, string>;
  stagedTargetColumns: Set<string>;
  stagedWriteColumns: Set<string>;
  stagedDefaults?: { field: string; columns: Set<string> };
  propertySchemas: Record<string, JsonObject>;
}

interface PendingRecord {
  table: PostgresDestinationTable;
  data: JsonObject;
}

interface PostgresCdcPosition {
  lsn: string;
}

interface PostgresCdcStreamPlan {
  configured: ConfiguredAirbyteStream;
  relation: PostgresRelation;
  columns: PostgresColumn[];
  primaryKey: string[];
}

interface PostgresCdcReader {
  service: LogicalReplicationService;
  queue: PostgresCdcEventBuffer;
  slotName: string;
  backendPid?: number;
  tunnel?: SshDatabaseTunnel;
  removeAbortListener?: () => void;
}

type PostgresCdcQueuedEvent =
  | { kind: 'data'; lsn: string; message: Pgoutput.Message }
  | { kind: 'heartbeat'; lsn: string; timestamp: number; shouldRespond: boolean };

const postgresCdcMetadataSchema: Record<string, JsonObject> = {
  _ab_cdc_lsn: { type: 'string' },
  _ab_cdc_updated_at: { type: 'string', format: 'date-time' },
  _ab_cdc_deleted_at: { type: ['string', 'null'], format: 'date-time' },
  _ab_cdc_truncate: { type: 'boolean' },
};

const postgresXidModulus = 1n << 32n;
const postgresXidHalfRange = 1n << 31n;

class PostgresSourcePgoutputPlugin extends PgoutputPlugin {
  constructor(options: ConstructorParameters<typeof PgoutputPlugin>[0], private readonly sourceTypes: PostgresSourceTypes) {
    super(options);
  }

  override parse(buffer: Buffer): Pgoutput.Message {
    const message = super.parse(buffer);
    if (message.tag === 'relation') {
      // The decoder caches this relation and uses its column parsers for subsequent tuples.
      for (const column of message.columns) {
        const parser = this.sourceTypes.parser(column.typeOid);
        if (parser !== undefined) column.parser = parser;
      }
    }
    return message;
  }
}

const postgresReplicationMethodSchema: JsonObject = {
  type: 'object',
  description: 'Choose cursor-based replication, PostgreSQL Xmin replication, or logical replication CDC.',
  oneOf: [
    {
      type: 'object',
      properties: { method: { type: 'string', enum: ['Standard'], default: 'Standard' } },
      required: ['method'],
      additionalProperties: true,
    },
    {
      type: 'object',
      properties: { method: { type: 'string', enum: ['Xmin'], default: 'Xmin' } },
      required: ['method'],
      additionalProperties: true,
    },
    {
      type: 'object',
      properties: {
        method: { type: 'string', enum: ['CDC'], default: 'CDC' },
        replication_slot: { type: 'string', minLength: 1 },
        publication: { type: 'string', minLength: 1 },
      },
      required: ['method', 'replication_slot', 'publication'],
      additionalProperties: true,
    },
  ],
};

const connectionProperties: Record<string, JsonObject> = {
  host: { type: 'string', minLength: 1, description: 'PostgreSQL server hostname.' },
  port: { type: 'integer', minimum: 1, maximum: 65535, default: 5432 },
  database: { type: 'string', minLength: 1 },
  username: { type: 'string', minLength: 1 },
  password: { type: 'string', airbyte_secret: true },
  ssl_mode: {
    type: 'string',
    enum: ['disable', 'require', 'verify-ca', 'verify-full'],
    default: 'verify-full',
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
      schemas: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Schemas to discover. By default, user schemas with readable relations are included.',
      },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Qualified stream names in schema.table or "schema"."table" form.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor column for each qualified stream name.',
      },
      replication_method: postgresReplicationMethodSchema,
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
      default_schema: { type: 'string', minLength: 1, default: 'public' },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class PostgresSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: Client | undefined;
    try {
      client = await connectPostgres(config, signal);
      await client.query('SELECT 1');
      if (postgresReplicationMethod(config) === 'CDC') {
        await validatePostgresCdcEnvironment(client, config, signal);
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'PostgreSQL source connection could not be established',
      };
    } finally {
      await client?.end().catch(() => undefined);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const client = await connectPostgres(config, signal);
    try {
      const replicationMethod = postgresReplicationMethod(config);
      const publicationTables = replicationMethod === 'CDC'
        ? await validatePostgresCdcEnvironment(client, config, signal)
        : undefined;
      const relations = await listRelations(client, config, signal);
      const selectedRelations = selectedSourceRelations(config, relations);
      const cursorFields = replicationMethod === 'Standard' ? resolveSourceCursorFields(config, relations) : new Map();
      for (const { relation, field: fieldName } of cursorFields.values()) {
        const streamName = qualifiedName(relation);
        const columns = await listColumns(client, relation, signal);
        const cursorColumn = columns.find((column) => column.column_name === fieldName);
        if (cursorColumn === undefined) {
          throw new ConfigurationError(`PostgreSQL cursor column ${fieldName} was not found in ${streamName}`);
        }
        validateCursorColumn(cursorColumn, streamName, fieldName);
      }
      const streams: AirbyteStream[] = [];
      const xminEnabled = replicationMethod === 'Xmin';
      for (const relation of selectedRelations) {
        throwIfAborted(signal);
        const publishedTable = publicationTables?.get(relationKey(relation));
        streams.push(await sourceStream(
          client,
          relation,
          cursorFields.get(relationKey(relation))?.field,
          signal,
          publishedTable,
          xminEnabled,
        ));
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
    const replicationMethod = postgresReplicationMethod(config);
    if (replicationMethod === 'CDC'
      && catalog.streams.some((configured) => configured.sync_mode === 'incremental')) {
      yield* readPostgresCdc(config, catalog, state, signal);
      return;
    }
    const sourceTypes = new PostgresSourceTypes();
    const client = await connectPostgres(config, signal, sourceTypes);
    try {
      const relations = await listRelations(client, config, signal);
      const relationByName = new Map(relations.map((relation) => [relationKey(relation), relation]));
      const cursorFields = replicationMethod === 'Standard' ? resolveSourceCursorFields(config, relations) : new Map();
      const stateManager = new ConnectorStateManager(state ?? []);
      const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
      const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');

      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const namespace = configured.stream.namespace ?? undefined;
        const relation = relationByName.get(relationKey({ schema: namespace ?? '', name: configured.stream.name }));
        if (relation === undefined) {
          throw new ConfigurationError(`PostgreSQL stream ${configured.stream.name} is not available`);
        }
        const streamKey = qualifiedName(relation);
        const cursorField = cursorFields.get(relationKey(relation))?.field;
        const xminSync = replicationMethod === 'Xmin' && configured.sync_mode === 'incremental';
        if (xminSync && !isPostgresXminRelation(relation)) {
          throw new ConfigurationError(
            `PostgreSQL Xmin incremental stream ${streamKey} must be a table, partitioned table, or materialized view`,
          );
        }
        if (configured.sync_mode === 'incremental' && !xminSync && cursorField === undefined) {
          throw new ConfigurationError(`PostgreSQL stream ${streamKey} requires a configured cursor_fields entry for incremental syncs`);
        }
        if (configured.sync_mode === 'incremental' && !xminSync
          && configured.cursor_field !== undefined
          && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
          throw new ConfigurationError(`PostgreSQL stream ${streamKey} must use its configured cursor field ${cursorField}`);
        }

        const columns = await listColumns(client, relation, signal);
        const cursorColumn = cursorField === undefined
          ? undefined
          : columns.find((column) => column.column_name === cursorField);
        if (cursorField !== undefined) {
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`PostgreSQL cursor column ${cursorField} was not found in ${streamKey}`);
          }
          validateCursorColumn(cursorColumn, streamKey, cursorField);
        }
        const streamState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.schema)
          : {};
        const xminBoundary = xminSync
          ? await readPostgresXminBoundary(client, signal)
          : undefined;
        const previousXmin = xminSync
          ? postgresXminStateValue(streamState.xmin, streamKey)
          : undefined;
        if (xminBoundary !== undefined && previousXmin !== undefined) {
          assertPostgresXminEpoch(previousXmin, xminBoundary, streamKey);
        }
        const xminAlias = xminSync ? postgresInternalColumnAlias(columns, '__airbyte_xmin_internal') : undefined;
        const temporalCursor = configured.sync_mode === 'incremental' && cursorColumn !== undefined
          ? postgresTemporalCursorType(cursorColumn.data_type)
          : undefined;
        const temporalAlias = temporalCursor === undefined
          ? undefined
          : postgresInternalColumnAlias(columns, '__airbyte_cursor_internal');
        let previousCursor: string | number | undefined;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined
          && Object.hasOwn(streamState, cursorField)) {
          previousCursor = supportedCursorValue(streamState[cursorField], streamKey, cursorField, cursorColumn?.data_type);
        }

        const extraSelection = xminAlias !== undefined
          ? `, xmin::text AS ${quoteIdentifier(xminAlias)}`
          : temporalAlias !== undefined && cursorField !== undefined
            ? `, ${quoteIdentifier(cursorField)}::text AS ${quoteIdentifier(temporalAlias)}`
            : '';
        const selection = `SELECT *${extraSelection} FROM ${qualifiedIdentifier(relation)}`;
        const legacyTemporalCursor = (temporalCursor === 'date' || temporalCursor === 'timestamp')
          && typeof previousCursor === 'string'
          && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u.test(previousCursor);
        // Older checkpoints used the runtime's local timezone when converting these values to UTC.
        const cursorBoundary = legacyTemporalCursor
          ? `(($1::timestamptz AT TIME ZONE 'UTC') - INTERVAL '48 hours')${temporalCursor === 'date' ? '::date' : ''}`
          : '$1';
        const queryText = xminSync
          ? `${selection}${previousXmin === undefined ? '' : ` WHERE xmin::text::bigint >= $1::bigint`} ORDER BY xmin::text::bigint, ctid`
          : configured.sync_mode === 'incremental' && cursorField !== undefined
            ? `${selection}${previousCursor === undefined ? '' : ` WHERE (${quoteIdentifier(cursorField)} >= ${cursorBoundary} OR ${quoteIdentifier(cursorField)} IS NULL)`} ORDER BY ${quoteIdentifier(cursorField)} ASC NULLS FIRST`
            : selection;
        const queryValues = xminSync
          ? previousXmin === undefined ? [] : [(previousXmin % postgresXidModulus).toString()]
          : previousCursor === undefined ? [] : [previousCursor];
        const cursor = client.query(new Cursor<Record<string, unknown>>(
          queryText,
          queryValues,
        ));
        let latestCursor = previousCursor;
        let latestXminCheckpoint: bigint | undefined;
        let recordsSinceCheckpoint = 0;
        let emittedCheckpoint = false;
        let totalRecords = 0;
        let cursorFailed = false;
        try {
          for (;;) {
            throwIfAborted(signal);
            const rows = await cursor.read(fetchSize);
            if (rows.length === 0) break;
            for (const row of rows) {
              throwIfAborted(signal);
              let recordData: Record<string, unknown> = row;
              if (xminSync && xminAlias !== undefined && xminBoundary !== undefined) {
                const rawXmin = postgresRawXid(row[xminAlias], streamKey);
                if (previousXmin !== undefined) {
                  const safePosition = postgresSafeXminCheckpoint(
                    rawXmin,
                    xminBoundary,
                    previousXmin,
                    streamKey,
                  );
                  if (safePosition !== undefined) latestXminCheckpoint = safePosition;
                }
                const { [xminAlias]: _xmin, ...sourceRow } = row;
                recordData = sourceRow;
              }
              if (temporalAlias !== undefined) {
                const { [temporalAlias]: _cursor, ...sourceRow } = recordData;
                recordData = sourceRow;
              }
              if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
                const rawCursor = temporalAlias === undefined ? recordData[cursorField] : row[temporalAlias];
                const value = supportedCursorValue(typeof rawCursor === 'bigint' ? rawCursor.toString() : rawCursor,
                  streamKey, cursorField, cursorColumn?.data_type);
                if (latestCursor !== undefined && typeof value !== typeof latestCursor) {
                  throw new ConfigurationError(`PostgreSQL cursor ${streamKey}.${cursorField} must use one consistent type`);
                }
                latestCursor = value;
              }
              yield {
                type: 'RECORD',
                record: {
                  stream: relation.name,
                  data: postgresRowToJson(recordData),
                  emitted_at: Date.now(),
                  namespace: relation.schema,
                },
              };
              recordsSinceCheckpoint += 1;
              totalRecords += 1;

              if (configured.sync_mode === 'incremental' && recordsSinceCheckpoint >= checkpointInterval) {
                if (cursorField !== undefined && latestCursor !== undefined) setJsonProperty(streamState, cursorField, latestCursor);
                if (xminSync && latestXminCheckpoint !== undefined) {
                  streamState.xmin = latestXminCheckpoint.toString();
                }
                yield streamStateEnvelope(relation, streamState, recordsSinceCheckpoint);
                recordsSinceCheckpoint = 0;
                emittedCheckpoint = true;
              }
            }
          }
        } catch (error) {
          cursorFailed = true;
          throw error;
        } finally {
          if (!cursorFailed) await closePostgresCursor(cursor, signal);
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(streamState, cursorField, latestCursor);
        }
        if (xminSync && xminBoundary !== undefined) {
          const finalXminBoundary = await readPostgresXminBoundary(client, signal);
          assertPostgresXminEpoch(xminBoundary, finalXminBoundary, streamKey);
          streamState.xmin = xminBoundary.toString();
        }
        if (configured.sync_mode !== 'incremental' || xminSync || recordsSinceCheckpoint > 0 || !emittedCheckpoint) {
          yield streamStateEnvelope(
            relation,
            configured.sync_mode === 'incremental' ? streamState : {},
            configured.sync_mode === 'incremental' ? recordsSinceCheckpoint : totalRecords,
          );
        }
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      throw error;
    } finally {
      await client.end();
    }
  }
}

class PostgresCdcEventBuffer {
  private readonly events: PostgresCdcQueuedEvent[] = [];
  private readonly readers: Array<{
    resolve: (event: PostgresCdcQueuedEvent) => void;
    reject: (error: Error) => void;
  }> = [];
  private readonly writers: Array<() => void> = [];
  private failure: Error | undefined;

  constructor(private readonly capacity: number) {}

  async push(event: PostgresCdcQueuedEvent): Promise<void> {
    while (this.events.length >= this.capacity && this.failure === undefined) {
      await new Promise<void>((resolve) => this.writers.push(resolve));
    }
    if (this.failure) throw this.failure;
    this.pushImmediate(event);
  }

  pushImmediate(event: PostgresCdcQueuedEvent): void {
    if (this.failure) return;
    const reader = this.readers.shift();
    if (reader) reader.resolve(event);
    else this.events.push(event);
  }

  next(): Promise<PostgresCdcQueuedEvent> {
    if (this.failure) return Promise.reject(this.failure);
    const event = this.events.shift();
    if (event) {
      this.writers.shift()?.();
      return Promise.resolve(event);
    }
    return new Promise((resolve, reject) => this.readers.push({ resolve, reject }));
  }

  fail(error: Error): void {
    if (this.failure) return;
    this.failure = error;
    this.events.length = 0;
    for (const reader of this.readers.splice(0)) reader.reject(error);
    for (const writer of this.writers.splice(0)) writer();
  }
}

async function* readPostgresCdc(
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  state: AirbyteStateMessage[] | undefined,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const sourceTypes = new PostgresSourceTypes();
  const client = await connectPostgres(config, signal, sourceTypes);
  let snapshotClient: Client | undefined;
  let reader: PostgresCdcReader | undefined;
  let failed = false;
  try {
    const cdcConfig = postgresCdcConfiguration(config);
    const publicationTables = await validatePostgresCdcEnvironment(client, config, signal);
    const relations = await listRelations(client, config, signal);
    const relationByName = new Map(relations.map((relation) => [relationKey(relation), relation]));
    const plans: PostgresCdcStreamPlan[] = [];
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      if (configured.sync_mode !== 'incremental') continue;
      const descriptor = {
        schema: configured.stream.namespace ?? '',
        name: configured.stream.name,
      };
      const relation = relationByName.get(relationKey(descriptor));
      if (!relation) {
        throw new ConfigurationError(`PostgreSQL stream ${configured.stream.name} is not available`);
      }
      if (relation.kind !== 'r') {
        throw new ConfigurationError(`PostgreSQL CDC incremental stream ${qualifiedName(relation)} must be a base table`);
      }
      if (relation.replicaIdentity === 'n' || relation.replicaIdentity === 'i') {
        throw new ConfigurationError(
          `PostgreSQL CDC stream ${qualifiedName(relation)} requires REPLICA IDENTITY DEFAULT or FULL`,
        );
      }
      const publishedTable = publicationTables.get(relationKey(relation));
      if (publishedTable === undefined) {
        throw new ConfigurationError(
          `PostgreSQL CDC publication ${cdcConfig.publication} does not include ${qualifiedName(relation)}`,
        );
      }
      const columns = await listColumns(client, relation, signal);
      assertPostgresCdcTable(relation, publishedTable, columns);
      if (relation.rowSecurityActive) {
        throw new ConfigurationError(`PostgreSQL CDC requires unfiltered row access to ${qualifiedName(relation)}`);
      }
      const primaryKey = await primaryKeyColumns(client, relation, signal);
      if (primaryKey.length === 0) {
        throw new ConfigurationError(`PostgreSQL CDC incremental stream ${qualifiedName(relation)} requires a primary key`);
      }
      if (!samePostgresColumnNames(primaryKey, publishedTable.primaryKey)) {
        throw new ConfigurationError(`PostgreSQL primary key changed for ${qualifiedName(relation)}; refresh the source schema.`);
      }
      const properties = schemaProperties(configured.stream.json_schema);
      for (const name of Object.keys(postgresCdcMetadataSchema)) {
        if (!Object.hasOwn(properties, name)) {
          throw new ConfigurationError(
            `Rediscover PostgreSQL streams with replication_method CDC before syncing ${qualifiedName(relation)}`,
          );
        }
      }
      for (const key of primaryKey) {
        if (!Object.hasOwn(properties, key)) {
          throw new ConfigurationError(
            `PostgreSQL CDC primary key ${key} is not present in stream ${qualifiedName(relation)}`,
          );
        }
      }
      for (const name of Object.keys(postgresCdcMetadataSchema)) {
        if (columns.some((column) => column.column_name === name)) {
          throw new ConfigurationError(`PostgreSQL table ${qualifiedName(relation)} uses reserved CDC column ${name}`);
        }
      }
      plans.push({ configured, relation, columns, primaryKey });
    }
    if (plans.length === 0) return;

    if (state?.some((entry) => entry.type !== 'GLOBAL')) {
      throw new ConfigurationError(
        'Saved PostgreSQL CDC state must be GLOBAL. Reset the source state and run a new snapshot.',
      );
    }
    const stateManager = new ConnectorStateManager(state ?? []);
    const savedPosition = readPostgresCdcPosition(
      stateManager.getSharedState(),
      requiredString(config, 'database'),
      cdcConfig.replicationSlot,
      cdcConfig.publication,
    );
    const slot = await readPostgresCdcSlot(client, cdcConfig.replicationSlot, cdcConfig.database);
    let position: PostgresCdcPosition;
    if (savedPosition) {
      position = savedPosition;
      ensurePostgresCdcPositionAvailable(position, slot, await currentPostgresWalPosition(client));
    } else {
      position = await currentPostgresWalPosition(client);
      ensurePostgresCdcPositionAvailable(position, slot, position);
    }

    const acknowledgedLsn = position.lsn;
    let emittedState = false;
    const plansToSnapshot = savedPosition
      ? plans.filter((plan) => stateManager.getStreamState(
        plan.relation.name,
        plan.relation.schema,
      ).snapshot_complete !== true)
      : plans;
    if (plansToSnapshot.length > 0) {
      snapshotClient = await connectPostgres(config, signal, sourceTypes);
      await snapshotClient.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      let snapshotRecordCount = 0;
      const snapshotTime = new Date().toISOString();
      try {
        await snapshotClient.query('SET LOCAL row_security = off');
        const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
        for (const plan of plansToSnapshot) {
          throwIfAborted(signal);
          const columns = await listColumns(snapshotClient, plan.relation, signal);
          assertPostgresCdcColumnLayout(plan.columns, columns, plan.relation);
          for await (const data of readPostgresRelationRows(
            snapshotClient,
            plan.relation,
            fetchSize,
            signal,
            true,
          )) {
            throwIfAborted(signal);
            yield postgresCdcRecordEnvelope(
              plan,
              postgresRowToJson(data),
              position.lsn,
              snapshotTime,
              false,
            );
            snapshotRecordCount += 1;
          }
          stateManager.setStreamState(plan.relation.name, plan.relation.schema, { snapshot_complete: true });
        }
        await snapshotClient.query('COMMIT');
      } catch (error) {
        await snapshotClient.query('ROLLBACK').catch(() => undefined);
        throw error;
      } finally {
        await snapshotClient.end().catch(() => undefined);
        snapshotClient = undefined;
      }
      await assertPostgresCdcPublication(client, config, plans, signal);
      yield postgresCdcStateEnvelope(stateManager, position, cdcConfig, snapshotRecordCount);
      emittedState = true;
    }

    let fullRefreshRecordCount = 0;
    const fetchSize = positiveInteger(config.fetch_size, 500, 'fetch_size');
    for (const configured of catalog.streams) {
      if (configured.sync_mode !== 'full_refresh') continue;
      throwIfAborted(signal);
      const descriptor = {
        schema: configured.stream.namespace ?? '',
        name: configured.stream.name,
      };
      const relation = relationByName.get(relationKey(descriptor));
      if (!relation) throw new ConfigurationError(`PostgreSQL stream ${configured.stream.name} is not available`);
      for await (const data of readPostgresRelationRows(client, relation, fetchSize, signal)) {
        throwIfAborted(signal);
        yield {
          type: 'RECORD',
          record: {
            stream: relation.name,
            data: postgresRowToJson(data),
            emitted_at: Date.now(),
            namespace: relation.schema,
          },
        };
        fullRefreshRecordCount += 1;
      }
    }
    if (fullRefreshRecordCount > 0) {
      await assertPostgresCdcPublication(client, config, plans, signal);
      yield postgresCdcStateEnvelope(stateManager, position, cdcConfig, fullRefreshRecordCount);
      emittedState = true;
    }

    const upperBound = await currentPostgresWalPosition(client);
    ensurePostgresCdcPositionAvailable(position, slot, upperBound);
    let recordsSinceCheckpoint = 0;
    let lastEmittedPosition = emittedState ? position : undefined;
    let done = comparePostgresLsn(position.lsn, upperBound.lsn) >= 0;
    let transaction: { commitLsn: string; updatedAt: string; skip: boolean } | undefined;
    const planByName = new Map(plans.map((plan) => [relationKey(plan.relation), plan]));
    let boundaryMarker: string | undefined;
    if (!done) {
      boundaryMarker = randomUUID();
      await client.query('SELECT pg_logical_emit_message(true, $1, $2)', ['airbyte_cdc_boundary', boundaryMarker]);
      reader = await startPostgresCdcReader(config, cdcConfig, position.lsn, sourceTypes, signal);
      const activeSlot = await readPostgresCdcSlot(client, cdcConfig.replicationSlot, cdcConfig.database, true);
      if (activeSlot?.activePid != null) reader.backendPid = activeSlot.activePid;
      ensurePostgresCdcPositionAvailable(position, activeSlot, upperBound);
      await reader.service.acknowledge(acknowledgedLsn, true);
    }

    const checkpointInterval = positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval');
    while (!done && reader) {
      throwIfAborted(signal);
      const event = await reader.queue.next();
      if (event.kind === 'heartbeat') {
        if (event.shouldRespond) {
          // Source checkpoints may still be waiting for destination acknowledgement.
          await reader.service.acknowledge(acknowledgedLsn, true);
        }
        continue;
      }

      const message = event.message;
      if (message.tag === 'message' && message.prefix === 'airbyte_cdc_boundary'
        && Buffer.from(message.content).toString('utf8') === boundaryMarker) {
        position = upperBound;
        done = true;
        continue;
      }
      if (message.tag === 'begin') {
        if (!message.commitLsn) throw new ConfigurationError('PostgreSQL CDC received a transaction without a commit LSN');
        transaction = {
          commitLsn: message.commitLsn,
          updatedAt: postgresCommitTime(BigInt(message.commitTime.toString())),
          skip: comparePostgresLsn(message.commitLsn, upperBound.lsn) > 0,
        };
        continue;
      }
      if (message.tag === 'commit') {
        if (!transaction) continue;
        if (transaction.skip) {
          transaction = undefined;
          position = upperBound;
          done = true;
          continue;
        }
        position = { lsn: message.commitEndLsn ?? message.commitLsn ?? transaction.commitLsn };
        transaction = undefined;
        if (recordsSinceCheckpoint >= checkpointInterval) {
          await assertPostgresCdcPublication(client, config, plans, signal);
          yield postgresCdcStateEnvelope(stateManager, position, cdcConfig, recordsSinceCheckpoint);
          recordsSinceCheckpoint = 0;
          emittedState = true;
          lastEmittedPosition = position;
        }
        continue;
      }
      if (!transaction || transaction.skip) continue;
      if (message.tag === 'truncate') {
        for (const relation of message.relations as Pgoutput.MessageRelation[]) {
          const plan = planByName.get(relationKey(relation));
          if (!plan) continue;
          assertPostgresCdcRelationLayout(plan, relation);
          yield postgresCdcRecordEnvelope(
            plan,
            { _ab_cdc_truncate: true },
            transaction.commitLsn,
            transaction.updatedAt,
            false,
            true,
          );
          recordsSinceCheckpoint += 1;
        }
        continue;
      }
      if (message.tag !== 'insert' && message.tag !== 'update' && message.tag !== 'delete') continue;
      const plan = planByName.get(relationKey(message.relation));
      if (!plan) continue;
      assertPostgresCdcRelationLayout(plan, message.relation);
      for (const change of postgresCdcChanges(message, plan)) {
        yield postgresCdcRecordEnvelope(
          plan,
          change.data,
          transaction.commitLsn,
          transaction.updatedAt,
          change.deleted,
        );
        recordsSinceCheckpoint += 1;
      }
    }

    if (!emittedState || lastEmittedPosition === undefined
      || comparePostgresLsn(position.lsn, lastEmittedPosition.lsn) > 0
      || recordsSinceCheckpoint > 0) {
      await assertPostgresCdcPublication(client, config, plans, signal);
      yield postgresCdcStateEnvelope(stateManager, position, cdcConfig, recordsSinceCheckpoint);
    }
  } catch (error) {
    failed = true;
    if (signal?.aborted) throw abortReason(signal);
    if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
    throw new SyncError('PostgreSQL CDC could not complete the source sync', { cause: error });
  } finally {
    try {
      if (reader) await closePostgresCdcReader(reader, client, signal);
    } catch (error) {
      if (!failed && !signal?.aborted) throw error;
    } finally {
      await snapshotClient?.end().catch(() => undefined);
      await client.end().catch(() => undefined);
    }
  }
}

interface PostgresCdcConfiguration {
  database: string;
  replicationSlot: string;
  publication: string;
}

interface PostgresCdcSlot {
  database: string | null;
  activePid: number | null;
  restartLsn: string | null;
  confirmedFlushLsn: string | null;
}

function postgresReplicationMethod(config: JsonObject): 'Standard' | 'Xmin' | 'CDC' {
  const value = config.replication_method;
  if (value === undefined) return 'Standard';
  if (!isObject(value)) {
    throw new ConfigurationError('Configuration field replication_method must be an object');
  }
  const method = value.method;
  if (method === 'Standard') return 'Standard';
  if (method === 'Xmin') return 'Xmin';
  if (method === 'CDC') return 'CDC';
  throw new ConfigurationError('Configuration field replication_method.method must be Standard, Xmin, or CDC');
}

function isPostgresXminRelation(relation: PostgresRelation): boolean {
  return relation.kind === 'r' || relation.kind === 'p' || relation.kind === 'm';
}

async function readPostgresXminBoundary(client: Client, signal?: AbortSignal): Promise<bigint> {
  throwIfAborted(signal);
  const version = await client.query<{ server_version_num: number }>(
    `SELECT current_setting('server_version_num')::integer AS server_version_num`,
  );
  const serverVersion = version.rows[0]?.server_version_num;
  if (typeof serverVersion !== 'number') {
    throw new SyncError('PostgreSQL did not return its server version');
  }
  throwIfAborted(signal);
  const result = serverVersion >= 130000
    ? await client.query<{ current_xmin: string }>(
      `SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS current_xmin`,
    )
    : await client.query<{ current_xmin: string }>(
      `SELECT txid_snapshot_xmin(txid_current_snapshot())::text AS current_xmin`,
    );
  const value = result.rows[0]?.current_xmin;
  if (typeof value !== 'string' || !/^\d+$/u.test(value)) {
    throw new SyncError('PostgreSQL did not return a valid Xmin transaction boundary');
  }
  return BigInt(value);
}

function postgresXminStateValue(value: JsonValue | undefined, streamName: string): bigint | undefined {
  if (value === undefined) return undefined;
  if (typeof value === 'string' && /^\d+$/u.test(value)) return BigInt(value);
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  throw new ConfigurationError(`PostgreSQL Xmin state for ${streamName} must be a non-negative transaction ID`);
}

function postgresRawXid(value: unknown, streamName?: string): bigint {
  const name = streamName === undefined ? 'PostgreSQL Xmin' : `PostgreSQL Xmin for ${streamName}`;
  let xid: bigint;
  if (typeof value === 'bigint') xid = value;
  else if (typeof value === 'string' && /^\d+$/u.test(value)) xid = BigInt(value);
  else if (typeof value === 'number' && Number.isSafeInteger(value)) xid = BigInt(value);
  else throw new ConfigurationError(`${name} must be a valid 32-bit transaction ID`);
  if (xid < 0n || xid >= postgresXidModulus) {
    throw new ConfigurationError(`${name} must be a valid 32-bit transaction ID`);
  }
  return xid;
}

function assertPostgresXminEpoch(previous: bigint, current: bigint, streamName: string): void {
  const previousEpoch = previous / postgresXidModulus;
  const currentEpoch = current / postgresXidModulus;
  if (previousEpoch !== currentEpoch || current < previous) {
    throw new ConfigurationError(
      `PostgreSQL Xmin transaction ID wraparound or epoch change was detected for ${streamName}. Switch to CDC or reset the stream and run a full resync.`,
    );
  }
}

function postgresSafeXminCheckpoint(
  rawXid: bigint,
  boundary: bigint,
  previous: bigint,
  streamName: string,
): bigint | undefined {
  if (rawXid < 3n) return undefined;
  const boundaryRaw = boundary % postgresXidModulus;
  const distance = (rawXid - boundaryRaw + postgresXidModulus) % postgresXidModulus;
  let position: bigint;
  if (distance < postgresXidHalfRange) {
    position = boundary + distance;
  } else if (distance > postgresXidHalfRange) {
    position = boundary - (postgresXidModulus - distance);
  } else {
    throw new ConfigurationError(
      `PostgreSQL Xmin for ${streamName} is outside the safe transaction ID comparison window. Switch to CDC or reset the stream and run a full resync.`,
    );
  }
  if (position < previous) return undefined;
  return position < boundary ? position : boundary;
}

function postgresInternalColumnAlias(columns: PostgresColumn[], base: string): string {
  const names = new Set(columns.map((column) => column.column_name));
  let alias = base;
  while (names.has(alias)) alias += '_';
  return alias;
}

function postgresTemporalCursorType(dataType: string): 'date' | 'timestamp' | 'timestamptz' | undefined {
  switch (dataType.toLowerCase()) {
    case 'date': return 'date';
    case 'timestamp without time zone': return 'timestamp';
    case 'timestamp with time zone': return 'timestamptz';
    default: return undefined;
  }
}

function postgresCdcConfiguration(config: JsonObject): PostgresCdcConfiguration {
  const method = config.replication_method;
  if (!isObject(method) || method.method !== 'CDC') {
    throw new ConfigurationError('PostgreSQL CDC requires replication_method.method to be CDC');
  }
  const replicationSlot = requiredString(method, 'replication_slot');
  const publication = requiredString(method, 'publication');
  validatePostgresReplicationName(replicationSlot, 'replication_method.replication_slot');
  validatePostgresReplicationName(publication, 'replication_method.publication');
  return {
    database: requiredString(config, 'database'),
    replicationSlot,
    publication,
  };
}

function validatePostgresReplicationName(value: string, field: string): void {
  if (!/^[a-z_][a-z0-9_]{0,62}$/u.test(value)) {
    throw new ConfigurationError(
      `Configuration field ${field} must use lowercase letters, digits, and underscores and start with a letter or underscore`,
    );
  }
}

async function validatePostgresCdcEnvironment(
  client: Client,
  config: JsonObject,
  signal?: AbortSignal,
): Promise<Map<string, PostgresPublishedTable>> {
  throwIfAborted(signal);
  const cdcConfig = postgresCdcConfiguration(config);
  const server = await client.query<{ wal_level: string; server_version_num: number }>(
    `SELECT current_setting('wal_level') AS wal_level,
            current_setting('server_version_num')::integer AS server_version_num`,
  );
  const serverSettings = server.rows[0];
  if (!serverSettings || serverSettings.server_version_num < 140000) {
    throw new ConfigurationError('PostgreSQL CDC requires PostgreSQL 14 or later');
  }
  if (serverSettings.wal_level !== 'logical') {
    throw new ConfigurationError('PostgreSQL CDC requires wal_level=logical');
  }

  const role = await client.query<{ rolsuper: boolean; rolreplication: boolean; can_emit_message: boolean | null }>(
    `SELECT rolsuper, rolreplication,
            has_function_privilege(current_user, COALESCE(
              to_regprocedure('pg_catalog.pg_logical_emit_message(boolean,text,text)'),
              to_regprocedure('pg_catalog.pg_logical_emit_message(boolean,text,text,boolean)')
            ), 'EXECUTE') AS can_emit_message
     FROM pg_catalog.pg_roles WHERE rolname = current_user`,
  );
  if (!role.rows[0] || (!role.rows[0].rolsuper && !role.rows[0].rolreplication)) {
    throw new ConfigurationError('PostgreSQL CDC requires the current user to have REPLICATION privilege');
  }
  if (!role.rows[0].can_emit_message) {
    throw new ConfigurationError('PostgreSQL CDC requires EXECUTE on the text overload of pg_logical_emit_message');
  }

  const slot = await readPostgresCdcSlot(client, cdcConfig.replicationSlot, cdcConfig.database);
  if (slot === undefined) {
    throw new ConfigurationError(`PostgreSQL logical replication slot ${cdcConfig.replicationSlot} was not found`);
  }
  return postgresPublicationTables(client, config, signal);
}

async function readPostgresCdcSlot(
  client: Client,
  slotName: string,
  database: string,
  allowActive = false,
): Promise<PostgresCdcSlot | undefined> {
  const result = await client.query<{
    slot_name: string;
    slot_type: string;
    plugin: string | null;
    database: string | null;
    active: boolean;
    active_pid: number | null;
    restart_lsn: string | null;
    confirmed_flush_lsn: string | null;
  }>(
    `SELECT slot_name, slot_type, plugin, database, active, active_pid,
            restart_lsn::text AS restart_lsn,
            confirmed_flush_lsn::text AS confirmed_flush_lsn
     FROM pg_catalog.pg_replication_slots WHERE slot_name = $1`,
    [slotName],
  );
  const slot = result.rows[0];
  if (!slot) return undefined;
  if (slot.slot_type !== 'logical' || slot.plugin !== 'pgoutput') {
    throw new ConfigurationError(`PostgreSQL CDC slot ${slotName} must be a logical pgoutput slot`);
  }
  if (slot.database !== database) {
    throw new ConfigurationError(`PostgreSQL CDC slot ${slotName} belongs to another database`);
  }
  if (slot.active && !allowActive) {
    throw new ConfigurationError(`PostgreSQL CDC slot ${slotName} is already active`);
  }
  return {
    database: slot.database,
    activePid: slot.active_pid,
    restartLsn: slot.restart_lsn,
    confirmedFlushLsn: slot.confirmed_flush_lsn,
  };
}

async function postgresPublicationTables(
  client: Client,
  config: JsonObject,
  signal?: AbortSignal,
  relations?: PostgresRelation[],
): Promise<Map<string, PostgresPublishedTable>> {
  throwIfAborted(signal);
  const cdcConfig = postgresCdcConfiguration(config);
  const result = await client.query<{
    pubinsert: boolean; pubupdate: boolean; pubdelete: boolean; pubtruncate: boolean;
    schema_name: string | null; table_name: string | null;
    relation_oid: string | null; primary_key: string[]; primary_key_deferrable: boolean;
    has_column_metadata: boolean | null; column_names: unknown;
    has_row_filter: boolean; generated_columns_supported: boolean;
  }>(
    `SELECT pub.pubinsert, pub.pubupdate, pub.pubdelete, pub.pubtruncate,
            tables.schemaname AS schema_name, tables.tablename AS table_name,
            relation.oid::text AS relation_oid,
            ARRAY(
              SELECT attribute.attname::text
              FROM pg_catalog.pg_constraint AS key_constraint
              CROSS JOIN LATERAL unnest(key_constraint.conkey) WITH ORDINALITY AS key_column(attnum, ordinal)
              JOIN pg_catalog.pg_attribute AS attribute
                ON attribute.attrelid = key_constraint.conrelid AND attribute.attnum = key_column.attnum
              WHERE key_constraint.conrelid = relation.oid AND key_constraint.contype = 'p'
              ORDER BY key_column.ordinal
            ) AS primary_key,
            EXISTS (
              SELECT 1 FROM pg_catalog.pg_constraint AS key_constraint
              WHERE key_constraint.conrelid = relation.oid AND key_constraint.contype = 'p'
                AND key_constraint.condeferrable
            ) AS primary_key_deferrable,
            to_jsonb(tables) ? 'attnames' AS has_column_metadata,
            CASE WHEN jsonb_typeof(to_jsonb(tables)->'attnames') = 'array'
              THEN ARRAY(SELECT jsonb_array_elements_text(to_jsonb(tables)->'attnames'))
              ELSE NULL END AS column_names,
            to_jsonb(tables)->>'rowfilter' IS NOT NULL AS has_row_filter,
            current_setting('server_version_num')::integer >= 180000 AS generated_columns_supported
     FROM pg_catalog.pg_publication AS pub
     LEFT JOIN pg_catalog.pg_publication_tables AS tables ON tables.pubname = pub.pubname
       AND ($2::text[] IS NULL OR EXISTS (
         SELECT 1 FROM unnest($2::text[], $3::text[]) AS selected(schema_name, table_name)
         WHERE selected.schema_name = tables.schemaname AND selected.table_name = tables.tablename
       ))
     LEFT JOIN pg_catalog.pg_namespace AS namespace ON namespace.nspname = tables.schemaname
     LEFT JOIN pg_catalog.pg_class AS relation
       ON relation.relnamespace = namespace.oid AND relation.relname = tables.tablename
     WHERE pub.pubname = $1`,
    [cdcConfig.publication, relations?.map((relation) => relation.schema) ?? null,
      relations?.map((relation) => relation.name) ?? null],
  );
  const publication = result.rows[0];
  if (publication === undefined) throw new ConfigurationError(`PostgreSQL publication ${cdcConfig.publication} was not found`);
  if (!publication.pubinsert || !publication.pubupdate || !publication.pubdelete || !publication.pubtruncate) {
    throw new ConfigurationError(
      `PostgreSQL publication ${cdcConfig.publication} must publish inserts, updates, deletes, and truncates`,
    );
  }
  const tables = new Map<string, PostgresPublishedTable>();
  for (const row of result.rows) {
    if (row.schema_name === null || row.table_name === null) continue;
    if (row.relation_oid === null) {
      throw new ConfigurationError(`PostgreSQL published table ${row.schema_name}.${row.table_name} is unavailable`);
    }
    const names = Array.isArray(row.column_names) && row.column_names.every((name: unknown) => typeof name === 'string')
      ? row.column_names as string[] : null;
    tables.set(relationKey({ schema: row.schema_name, name: row.table_name }), {
      relationOid: Number(row.relation_oid),
      primaryKey: row.primary_key,
      primaryKeyDeferrable: row.primary_key_deferrable,
      columnNames: row.has_column_metadata ? names : undefined,
      hasRowFilter: row.has_row_filter,
      generatedColumnsSupported: row.generated_columns_supported,
    });
  }
  return tables;
}

function postgresCdcTableIssue(table: PostgresPublishedTable, columns: PostgresColumn[]): string | undefined {
  if (table.primaryKeyDeferrable) return 'the primary key is deferrable';
  if (table.hasRowFilter) return 'the publication has a row filter';
  if (!table.generatedColumnsSupported && columns.some((column) => column.is_generated === 'ALWAYS')) {
    return 'generated columns require PostgreSQL 18 and publication of those columns';
  }
  if (table.columnNames !== undefined) {
    const published = table.columnNames === null ? undefined : new Set(table.columnNames);
    if (published === undefined || published.size !== columns.length || columns.some((column) => !published.has(column.column_name))) {
      return 'the published columns differ from the table columns';
    }
  }
  return undefined;
}

function samePostgresColumnNames(left: string[], right: string[]): boolean {
  return left.length === right.length && left.every((name, index) => name === right[index]);
}

function assertPostgresCdcTable(
  relation: PostgresRelation,
  table: PostgresPublishedTable,
  columns: PostgresColumn[],
): void {
  if (relation.oid !== table.relationOid) {
    throw new ConfigurationError(`PostgreSQL table identity changed for ${qualifiedName(relation)}; refresh the source schema.`);
  }
  const issue = postgresCdcTableIssue(table, columns);
  if (issue !== undefined) {
    throw new ConfigurationError(`PostgreSQL CDC cannot replicate ${qualifiedName(relation)} because ${issue}.`);
  }
}

async function assertPostgresCdcPublication(
  client: Client,
  config: JsonObject,
  plans: PostgresCdcStreamPlan[],
  signal?: AbortSignal,
): Promise<void> {
  const tables = await postgresPublicationTables(client, config, signal, plans.map((plan) => plan.relation));
  for (const plan of plans) {
    const table = tables.get(relationKey(plan.relation));
    if (table === undefined) {
      throw new ConfigurationError(`PostgreSQL CDC publication no longer includes ${qualifiedName(plan.relation)}`);
    }
    assertPostgresCdcTable(plan.relation, table, plan.columns);
    if (!samePostgresColumnNames(plan.primaryKey, table.primaryKey)) {
      throw new ConfigurationError(`PostgreSQL primary key changed for ${qualifiedName(plan.relation)}; refresh the source schema.`);
    }
  }
}

async function currentPostgresWalPosition(client: Client): Promise<PostgresCdcPosition> {
  const result = await client.query<{ lsn: string | null }>(
    `SELECT pg_current_wal_flush_lsn()::text AS lsn`,
  );
  const lsn = result.rows[0]?.lsn;
  if (!lsn) throw new ConfigurationError('PostgreSQL did not return a WAL flush position');
  parsePostgresLsn(lsn);
  return { lsn };
}

function readPostgresCdcPosition(
  value: JsonObject | null | undefined,
  database: string,
  replicationSlot: string,
  publication: string,
): PostgresCdcPosition | undefined {
  if (!value) return undefined;
  if (value.connector !== 'postgres_cdc' || value.version !== 1
    || value.snapshot_complete !== true
    || value.database !== database
    || value.replication_slot !== replicationSlot
    || value.publication !== publication
    || typeof value.lsn !== 'string') {
    throw new ConfigurationError('Saved PostgreSQL CDC state does not match this source configuration. Reset the source state and run a new snapshot.');
  }
  parsePostgresLsn(value.lsn);
  return { lsn: value.lsn };
}

function ensurePostgresCdcPositionAvailable(
  position: PostgresCdcPosition,
  slot: PostgresCdcSlot | undefined,
  upperBound: PostgresCdcPosition,
): void {
  if (!slot) throw new ConfigurationError('PostgreSQL CDC replication slot is unavailable');
  if (slot.confirmedFlushLsn && comparePostgresLsn(position.lsn, slot.confirmedFlushLsn) < 0) {
    throw new ConfigurationError(
      'The PostgreSQL CDC slot has advanced beyond the saved position; reset the source state and run a new snapshot.',
    );
  }
  if (slot.restartLsn && comparePostgresLsn(position.lsn, slot.restartLsn) < 0) {
    throw new ConfigurationError(
      'The saved PostgreSQL CDC position has expired from the replication slot; reset the source state and run a new snapshot.',
    );
  }
  if (comparePostgresLsn(position.lsn, upperBound.lsn) > 0) {
    throw new ConfigurationError('The saved PostgreSQL CDC position is ahead of the server WAL position');
  }
}

function parsePostgresLsn(lsn: string): bigint {
  const match = /^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/iu.exec(lsn);
  if (!match) throw new ConfigurationError(`PostgreSQL returned an invalid LSN: ${lsn}`);
  const [upper, lower] = lsn.split('/');
  if (upper === undefined || lower === undefined) {
    throw new ConfigurationError(`PostgreSQL returned an invalid LSN: ${lsn}`);
  }
  return (BigInt(`0x${upper}`) << 32n) + BigInt(`0x${lower}`);
}

function comparePostgresLsn(left: string, right: string): number {
  const leftValue = parsePostgresLsn(left);
  const rightValue = parsePostgresLsn(right);
  return leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
}

function postgresCommitTime(value: bigint): string {
  const milliseconds = Number(value / 1000n) + 946684800000;
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) {
    throw new ConfigurationError('PostgreSQL CDC returned an invalid commit timestamp');
  }
  return date.toISOString();
}

async function* readPostgresRelationRows(
  client: Client,
  relation: PostgresRelation,
  fetchSize: number,
  signal?: AbortSignal,
  only = false,
): AsyncGenerator<Record<string, unknown>> {
  throwIfAborted(signal);
  const cursor = client.query(new Cursor<Record<string, unknown>>(
    `SELECT * FROM ${only ? 'ONLY ' : ''}${qualifiedIdentifier(relation)}`,
  ));
  let cursorFailed = false;
  try {
    for (;;) {
      throwIfAborted(signal);
      const rows = await cursor.read(fetchSize);
      if (rows.length === 0) return;
      for (const row of rows) {
        throwIfAborted(signal);
        yield row;
      }
    }
  } catch (error) {
    cursorFailed = true;
    throw error;
  } finally {
    if (!cursorFailed) await closePostgresCursor(cursor, signal);
  }
}

async function closePostgresCursor(cursor: Cursor<Record<string, unknown>>, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return;
  const closing = cursor.close().catch(() => undefined);
  if (signal === undefined) {
    await closing;
    return;
  }
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<void>((resolve) => {
    onAbort = resolve;
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) resolve();
  });
  try {
    await Promise.race([closing, aborted]);
  } finally {
    if (onAbort !== undefined) signal.removeEventListener('abort', onAbort);
  }
}

function postgresCdcRecordEnvelope(
  plan: PostgresCdcStreamPlan,
  data: JsonObject,
  lsn: string,
  timestamp: string,
  deleted: boolean,
  truncated = false,
): AirbyteMessage {
  const cdcData: JsonObject = {
    ...data,
    _ab_cdc_lsn: lsn,
    _ab_cdc_updated_at: timestamp,
    _ab_cdc_deleted_at: deleted ? timestamp : null,
    ...(truncated ? { _ab_cdc_truncate: true } : {}),
  };
  return {
    type: 'RECORD',
    record: {
      stream: plan.relation.name,
      namespace: plan.relation.schema,
      data: selectStreamFields(cdcData, plan.configured.stream.json_schema),
      emitted_at: Date.now(),
    },
  };
}

function postgresCdcStateEnvelope(
  stateManager: ConnectorStateManager,
  position: PostgresCdcPosition,
  config: PostgresCdcConfiguration,
  recordCount: number,
): AirbyteMessage {
  stateManager.setSharedState({
    connector: 'postgres_cdc',
    version: 1,
    snapshot_complete: true,
    database: config.database,
    replication_slot: config.replicationSlot,
    publication: config.publication,
    lsn: position.lsn,
  });
  const message = stateManager.createGlobalStateMessage();
  if (message.type !== 'STATE') throw new ConfigurationError('PostgreSQL CDC could not create a global checkpoint');
  return {
    ...message,
    state: {
      ...message.state,
      sourceStats: { recordCount },
    },
  };
}

function assertPostgresCdcColumnLayout(
  expected: PostgresColumn[],
  actual: PostgresColumn[],
  relation: PostgresRelation,
): void {
  if (expected.length !== actual.length
    || expected.some((column, index) => {
      const current = actual[index];
      return current === undefined || column.column_name !== current.column_name
        || column.type_oid !== current.type_oid || column.type_modifier !== current.type_modifier
        || column.is_nullable !== current.is_nullable || column.is_generated !== current.is_generated;
    })) {
    throw new ConfigurationError(
      `PostgreSQL table schema changed during the CDC snapshot for ${qualifiedName(relation)}; refresh the source schema.`,
    );
  }
}

function assertPostgresCdcRelationLayout(
  plan: PostgresCdcStreamPlan,
  relation: Pgoutput.MessageRelation,
): void {
  const expected = plan.columns.map((column) => column.column_name);
  const actual = relation.columns.map((column) => column.name);
  if (relationKey(relation) !== relationKey(plan.relation)
    || (relation.relationOid >>> 0) !== plan.relation.oid
    || (relation.replicaIdentity !== 'default' && relation.replicaIdentity !== 'full')
    || !samePostgresColumnNames(expected, actual)
    || relation.columns.some((column, index) => {
      const expectedColumn = plan.columns[index];
      return expectedColumn === undefined || (column.typeOid >>> 0) !== Number(expectedColumn.type_oid)
        || column.typeMod !== expectedColumn.type_modifier;
    })) {
    throw new ConfigurationError(
      `PostgreSQL table schema changed during CDC for ${qualifiedName(plan.relation)}; refresh the source schema.`,
    );
  }
}

function postgresCdcChanges(
  message: Pgoutput.MessageInsert | Pgoutput.MessageUpdate | Pgoutput.MessageDelete,
  plan: PostgresCdcStreamPlan,
): Array<{ data: JsonObject; deleted: boolean }> {
  if (message.tag === 'insert') {
    return [{ data: postgresRowToJson(message.new), deleted: false }];
  }
  if (message.tag === 'delete') {
    const oldValues = message.key ?? message.old;
    if (!oldValues) {
      throw new ConfigurationError(
        `PostgreSQL CDC delete for ${qualifiedName(plan.relation)} requires a replica identity`,
      );
    }
    return [{ data: postgresCdcKeyData(oldValues, plan), deleted: true }];
  }

  const oldValues = message.key ?? message.old;
  const data = postgresPartialRowToJson(message.new);
  let primaryKeyChanged = false;
  for (const key of plan.primaryKey) {
    const oldValue = oldValues !== undefined && oldValues !== null && Object.hasOwn(oldValues, key)
      ? oldValues[key]
      : undefined;
    const newValue = Object.hasOwn(data, key) ? data[key] : undefined;
    if (newValue === undefined && oldValue !== undefined) setJsonProperty(data, key, pgValueToJson(oldValue));
    if (!Object.hasOwn(data, key) || data[key] === null) {
      throw new ConfigurationError(
        `PostgreSQL CDC update for ${qualifiedName(plan.relation)} is missing primary key ${key}`,
      );
    }
    if (oldValue !== undefined && JSON.stringify(pgValueToJson(oldValue)) !== JSON.stringify(data[key])) {
      primaryKeyChanged = true;
    }
  }
  const changes: Array<{ data: JsonObject; deleted: boolean }> = [];
  if (primaryKeyChanged) {
    if (Object.keys(data).length !== plan.columns.length) {
      throw new ConfigurationError(
        `PostgreSQL CDC primary-key updates for ${qualifiedName(plan.relation)} require complete row images`,
      );
    }
    if (!oldValues) {
      throw new ConfigurationError(
        `PostgreSQL CDC primary-key updates for ${qualifiedName(plan.relation)} require a replica identity`,
      );
    }
    changes.push({ data: postgresCdcKeyData(oldValues, plan), deleted: true });
  }
  changes.push({ data, deleted: false });
  return changes;
}

function postgresCdcKeyData(values: Record<string, unknown>, plan: PostgresCdcStreamPlan): JsonObject {
  const data: JsonObject = {};
  for (const key of plan.primaryKey) {
    const value = Object.hasOwn(values, key) ? values[key] : undefined;
    if (value === undefined || value === null) {
      throw new ConfigurationError(
        `PostgreSQL CDC delete record for ${qualifiedName(plan.relation)} is missing primary key ${key}`,
      );
    }
    setJsonProperty(data, key, pgValueToJson(value));
  }
  return data;
}

function postgresPartialRowToJson(row: Record<string, unknown>): JsonObject {
  const defined = Object.fromEntries(Object.entries(row).filter(([, value]) => value !== undefined));
  return postgresRowToJson(defined);
}

async function startPostgresCdcReader(
  config: JsonObject,
  cdcConfig: PostgresCdcConfiguration,
  startLsn: string,
  sourceTypes: PostgresSourceTypes,
  signal?: AbortSignal,
): Promise<PostgresCdcReader> {
  const clientConfig = postgresSourceClientConfig(config, sourceTypes);
  clientConfig.options = [clientConfig.options, '-c row_security=off'].filter(Boolean).join(' ');
  const tunnel = await openSshDatabaseTunnel(config, {
    host: requiredString(config, 'host'),
    port: positiveInteger(config.port, 5432, 'port'),
    timeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
  }, signal);
  if (tunnel !== undefined) clientConfig.stream = tunnel.createPostgresStream;
  let service: LogicalReplicationService;
  try {
    service = new LogicalReplicationService(clientConfig, {
      acknowledge: { auto: false, timeoutSeconds: 0 },
      flowControl: { enabled: true },
    });
  } catch (error) {
    tunnel?.close();
    throw error;
  }
  const plugin = new PostgresSourcePgoutputPlugin({
    protoVersion: 1,
    publicationNames: [cdcConfig.publication],
    messages: true,
  }, sourceTypes);
  const queue = new PostgresCdcEventBuffer(256);
  let readyResolve: (() => void) | undefined;
  let readyReject: ((error: Error) => void) | undefined;
  let readySettled = false;
  const ready = new Promise<void>((resolve, reject) => {
    readyResolve = resolve;
    readyReject = reject;
  });
  const fail = (error: unknown): void => {
    const reason = error instanceof Error ? error : new Error(String(error));
    const failure = reason instanceof ConfigurationError || reason instanceof SyncError
      ? reason
      : new SyncError('PostgreSQL logical replication stream failed', { cause: reason });
    queue.fail(failure);
    if (!readySettled) {
      readySettled = true;
      readyReject?.(failure);
    }
  };
  const onAbort = (): void => {
    fail(abortReason(signal as AbortSignal));
    void service.stop().catch(() => undefined);
  };
  service.on('data', async (lsn, message) => {
    try {
      await queue.push({ kind: 'data', lsn, message: message as Pgoutput.Message });
    } catch (error) {
      fail(error);
    }
  });
  service.on('heartbeat', (lsn, timestamp, shouldRespond) => {
    queue.pushImmediate({ kind: 'heartbeat', lsn, timestamp, shouldRespond });
  });
  service.once('start', () => {
    if (readySettled) return;
    readySettled = true;
    readyResolve?.();
  });
  service.on('error', fail);
  signal?.addEventListener('abort', onAbort, { once: true });
  const timeout = setTimeout(() => {
    fail(new SyncError('PostgreSQL CDC could not open the logical replication stream before the connection timeout'));
  }, positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'));
  try {
    const subscription = service.subscribe(plugin, cdcConfig.replicationSlot, startLsn);
    void subscription.catch(fail);
    await ready;
    if (signal?.aborted) throw abortReason(signal);
    return {
      service,
      queue,
      slotName: cdcConfig.replicationSlot,
      ...(tunnel === undefined ? {} : { tunnel }),
      ...(signal === undefined ? {} : { removeAbortListener: () => signal.removeEventListener('abort', onAbort) }),
    };
  } catch (error) {
    signal?.removeEventListener('abort', onAbort);
    queue.fail(error instanceof Error ? error : new Error(String(error)));
    await service.stop().catch(() => undefined);
    tunnel?.close();
    if (signal?.aborted) throw abortReason(signal);
    throw error;
  } finally {
    clearTimeout(timeout);
  }
}

async function closePostgresCdcReader(
  reader: PostgresCdcReader,
  client: Client,
  signal?: AbortSignal,
): Promise<void> {
  reader.removeAbortListener?.();
  let timeout: ReturnType<typeof setTimeout> | undefined;
  await Promise.race([
    reader.service.stop().catch(() => undefined),
    new Promise<void>((resolve) => {
      timeout = setTimeout(resolve, 5000);
    }),
  ]);
  if (timeout) clearTimeout(timeout);
  reader.tunnel?.close();
  if (reader.backendPid === undefined || signal?.aborted) return;

  // The server can retain the slot briefly after the client socket closes.
  const deadline = performance.now() + 5000;
  while (true) {
    const result = await client.query<{ active_pid: number | null }>(
      'SELECT active_pid FROM pg_catalog.pg_replication_slots WHERE slot_name = $1',
      [reader.slotName],
    );
    if (result.rows[0]?.active_pid !== reader.backendPid) return;
    if (performance.now() >= deadline) {
      throw new SyncError(`PostgreSQL CDC slot ${reader.slotName} was not released in time`);
    }
    await delay(20);
  }
}

export class PostgresDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = destinationTarget(config, stream);
    return JSON.stringify([target.schema, target.name]);
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: Client | undefined;
    try {
      client = await connectPostgres(config, signal);
      await client.query('SELECT 1');
      return { status: 'SUCCEEDED' };
    } catch {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: 'PostgreSQL destination connection could not be established' };
    } finally {
      await client?.end().catch(() => undefined);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const client = await connectPostgres(config, signal);
    try {
      const targets = await validateDestinationTargets(client, config, catalog, false);
      await client.query('BEGIN');
      try {
        for (const table of targets) {
          throwIfAborted(signal);
          const exists = await destinationTableExists(client, table.schema, table.name);
          if (exists) await client.query(`DELETE FROM ${qualifiedIdentifier(table)}`);
        }
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
        throw error;
      }
    } finally {
      await client.end();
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
    const client = await connectPostgres(config, signal);
    let tables: PostgresDestinationTable[] = [];
    let overwriteCommitted = false;
    const pending: PendingRecord[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      const entries = pending.splice(0, pending.length);
      await client.query('BEGIN');
      try {
        for (const entry of entries) {
          throwIfAborted(signal);
          await insertRecord(client, entry.table, entry.data);
        }
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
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
          await ensureUniqueIndex(client, { schema: table.schema, name: table.writeTable }, table.primaryKey, signal);
          if (!table.overwrite && table.minimumGenerationId > 0
            && await hasOlderGeneration(client, { schema: table.schema, name: table.targetTable }, table.minimumGenerationId)) {
            await createPostgresStage(client, table);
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
        await client.query('BEGIN');
        try {
          for (const table of tables) {
            throwIfAborted(signal);
            if (table.overwrite) {
              await client.query(`DROP TABLE IF EXISTS ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}`);
              await client.query(
                `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} RENAME TO ${quoteIdentifier(table.targetTable)}`,
              );
              if (table.deduplicate) {
                await renameUniqueIndex(
                  client,
                  { schema: table.schema, name: table.writeTable },
                  { schema: table.schema, name: table.targetTable },
                  table.primaryKey,
                );
              }
            } else if (table.stagedGenerationMerge) {
              await mergeDeduplicatedStage(client, table);
              await client.query(
                `DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })}
                 WHERE ${quoteIdentifier('_airbyte_generation_id')} < $1 OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL`,
                [table.minimumGenerationId],
              );
              await client.query(`DROP TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}`);
            }
          }
          await client.query('COMMIT');
          overwriteCommitted = true;
        } catch (error) {
          await client.query('ROLLBACK').catch(() => undefined);
          throw error;
        }
        for (const state of deferredStates) yield state;
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      throw error;
    } finally {
      if (!overwriteCommitted) {
        const staged = tables.filter((table) => table.overwrite || table.stagedGenerationMerge);
        if (staged.length > 0) {
          let cleanupClient: Client | undefined;
          try {
            // Cancellation closes the write connection, so remove its staging tables on a fresh one.
            cleanupClient = signal?.aborted
              ? await connectPostgres(config, AbortSignal.timeout(5000))
              : client;
            for (const table of staged) {
              await cleanupClient.query(
                `DROP TABLE IF EXISTS ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}`,
              ).catch(() => undefined);
            }
          } catch {
            // Preserve the original failure if the database is unavailable during cleanup.
          } finally {
            if (cleanupClient !== undefined && cleanupClient !== client) await cleanupClient.end().catch(() => undefined);
          }
        }
      }
      await client.end();
    }
  }
}

async function connectPostgres(
  config: JsonObject,
  signal?: AbortSignal,
  sourceTypes?: PostgresSourceTypes,
): Promise<Client> {
  throwIfAborted(signal);
  const clientConfig = sourceTypes === undefined
    ? postgresClientConfig(config)
    : postgresSourceClientConfig(config, sourceTypes);
  const tunnelStartup = new AbortController();
  const abortTunnelStartup = (): void => tunnelStartup.abort(signal?.reason);
  signal?.addEventListener('abort', abortTunnelStartup, { once: true });
  if (signal?.aborted) abortTunnelStartup();
  let tunnel: SshDatabaseTunnel | undefined;
  try {
    tunnel = await openSshDatabaseTunnel(config, {
      host: requiredString(config, 'host'),
      port: positiveInteger(config.port, 5432, 'port'),
      timeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    }, tunnelStartup.signal);
  } finally {
    signal?.removeEventListener('abort', abortTunnelStartup);
  }
  if (signal?.aborted) {
    tunnel?.close();
    throw abortReason(signal);
  }
  if (tunnel !== undefined) clientConfig.stream = tunnel.createPostgresStream;
  let client: Client | undefined;
  let connected = false;
  const onAbort = (): void => {
    if (!client) return;
    if (connected) {
      const activeClient = client;
      void cancelPostgresRequest(activeClient, clientConfig)
        .catch(() => undefined)
        .finally(() => activeClient.end().catch(() => undefined));
    }
    else client.connection.stream.destroy(new Error('PostgreSQL connection cancelled'));
  };
  const cleanup = (): void => {
    signal?.removeEventListener('abort', onAbort);
    tunnel?.close();
  };
  try {
    client = new Client(clientConfig);
    const connecting = client.connect();
    signal?.addEventListener('abort', onAbort, { once: true });
    client.once('end', cleanup);
    if (signal?.aborted) onAbort();
    await connecting;
    connected = true;
    await sourceTypes?.load(client);
    throwIfAborted(signal);
    return client;
  } catch (error) {
    cleanup();
    await client?.end().catch(() => undefined);
    if (signal?.aborted) throw abortReason(signal);
    throw error;
  }
}

async function cancelPostgresRequest(client: Client, config: ClientConfig): Promise<void> {
  const { processID, secretKey } = client as Client & { processID?: number | null; secretKey?: number | null };
  if (processID == null || secretKey == null || config.host === undefined || config.port === undefined) return;

  // PostgreSQL sends cancellation over a separate connection using the session's key.
  const connection = new Connection(config) as Connection & {
    connect(portOrPath: number | string, host?: string): void;
    requestSsl(): void;
    cancel(processID: number, secretKey: number): void;
  };
  await new Promise<void>((resolve) => {
    const finish = (): void => {
      clearTimeout(timeout);
      connection.stream.destroy();
      resolve();
    };
    const timeout = setTimeout(finish, 1500);
    const sendCancel = (): void => {
      try { connection.cancel(processID, secretKey); } catch { finish(); }
    };
    connection.on('error', finish);
    connection.once('end', finish);
    connection.once('connect', () => {
      if (config.ssl) {
        try { connection.requestSsl(); } catch { finish(); }
      } else sendCancel();
    });
    connection.once('sslconnect', sendCancel);
    try {
      if (config.host?.startsWith('/')) connection.connect(`${config.host}/.s.PGSQL.${config.port}`);
      else connection.connect(config.port!, config.host);
    } catch { finish(); }
  });
}

function postgresSourceClientConfig(config: JsonObject, sourceTypes: PostgresSourceTypes): ClientConfig {
  return {
    ...postgresClientConfig(config),
    types: sourceTypes,
    options: [process.env.PGOPTIONS, '-c DateStyle=ISO,YMD -c TimeZone=UTC'].filter(Boolean).join(' '),
  };
}

function postgresClientConfig(config: JsonObject): ClientConfig {
  const sslMode = optionalString(config, 'ssl_mode') ?? 'verify-full';
  const ca = optionalString(config, 'ssl_ca_certificate');
  let ssl: ClientConfig['ssl'];
  switch (sslMode) {
    case 'disable':
      ssl = false;
      break;
    case 'require':
      ssl = { rejectUnauthorized: false, ...(ca === undefined ? {} : { ca }) };
      break;
    case 'verify-ca':
      ssl = {
        rejectUnauthorized: true,
        checkServerIdentity: () => undefined,
        ...(ca === undefined ? {} : { ca }),
      };
      break;
    case 'verify-full':
      ssl = { rejectUnauthorized: true, ...(ca === undefined ? {} : { ca }) };
      break;
    default:
      throw new ConfigurationError('Configuration field ssl_mode must be disable, require, verify-ca, or verify-full');
  }
  return {
    host: requiredString(config, 'host'),
    port: positiveInteger(config.port, 5432, 'port'),
    database: requiredString(config, 'database'),
    user: requiredString(config, 'username'),
    ...(config.password === undefined ? {} : { password: passwordValue(config.password) }),
    ssl,
    connectionTimeoutMillis: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    application_name: 'airbyte-typescript',
  };
}

async function listRelations(client: Client, config: JsonObject, signal?: AbortSignal): Promise<PostgresRelation[]> {
  throwIfAborted(signal);
  const excludedSchemas = ['pg_catalog', 'information_schema'];
  const schemas = sourceSchemas(config);
  const rows = await client.query<{
    schema_name: string;
    relation_name: string;
    relation_oid: string;
    relation_kind: string;
    replica_identity: string;
    row_security_active: boolean;
  }>(
    `SELECT namespace.nspname AS schema_name, relation.relname AS relation_name, relation.oid::text AS relation_oid,
            relation.relkind::text AS relation_kind,
            relation.relreplident::text AS replica_identity,
            CASE WHEN relation.relkind = 'r' THEN pg_catalog.row_security_active(relation.oid)
                 ELSE false END AS row_security_active
     FROM pg_catalog.pg_class AS relation
     JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = relation.relnamespace
     WHERE relation.relkind IN ('r', 'p', 'v', 'm')
       AND relation.relpersistence IN ('p', 'u')
       AND namespace.nspname <> ALL($1::text[])
       AND namespace.nspname NOT LIKE 'pg_toast%'
       AND has_table_privilege(relation.oid, 'SELECT')
       AND ($2::text[] IS NULL OR namespace.nspname = ANY($2::text[]))
     ORDER BY namespace.nspname, relation.relname`,
    [excludedSchemas, schemas.length === 0 ? null : schemas],
  );
  return rows.rows.map((row) => ({
    schema: row.schema_name,
    name: row.relation_name,
    oid: Number(row.relation_oid),
    kind: row.relation_kind,
    replicaIdentity: row.replica_identity,
    rowSecurityActive: row.row_security_active,
  }));
}

async function listColumns(client: Client, relation: PostgresRelation, signal?: AbortSignal): Promise<PostgresColumn[]> {
  throwIfAborted(signal);
  const result = await client.query<PostgresColumn>(
    `SELECT columns.column_name, columns.data_type, columns.udt_name, columns.is_nullable,
            columns.is_generated, columns.ordinal_position,
            attribute.atttypid::text AS type_oid, attribute.atttypmod AS type_modifier
     FROM information_schema.columns AS columns
     JOIN pg_catalog.pg_namespace AS namespace ON namespace.nspname = columns.table_schema
     JOIN pg_catalog.pg_class AS relation
       ON relation.relnamespace = namespace.oid AND relation.relname = columns.table_name
     JOIN pg_catalog.pg_attribute AS attribute
       ON attribute.attrelid = relation.oid AND attribute.attname = columns.column_name
       AND attribute.attnum > 0 AND NOT attribute.attisdropped
     WHERE columns.table_schema = $1 AND columns.table_name = $2
     ORDER BY columns.ordinal_position`,
    [relation.schema, relation.name],
  );
  return result.rows;
}

async function sourceStream(
  client: Client,
  relation: PostgresRelation,
  cursorField: string | undefined,
  signal?: AbortSignal,
  publishedTable: PostgresPublishedTable | undefined = undefined,
  xminEnabled = false,
): Promise<AirbyteStream> {
  const columns = await listColumns(client, relation, signal);
  const primaryKey = await primaryKeyColumns(client, relation, signal);
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const column of columns) {
    properties[column.column_name] = postgresColumnSchema(column);
    if (column.is_nullable === 'NO') required.push(column.column_name);
  }
  const cdcEnabled = publishedTable !== undefined;
  const cdcCapable = publishedTable !== undefined
    && relation.kind === 'r'
    && relation.oid === publishedTable.relationOid
    && relation.replicaIdentity !== 'n'
    && relation.replicaIdentity !== 'i'
    && !relation.rowSecurityActive
    && postgresCdcTableIssue(publishedTable, columns) === undefined
    && samePostgresColumnNames(primaryKey, publishedTable.primaryKey)
    && primaryKey.length > 0;
  const xminCapable = xminEnabled && isPostgresXminRelation(relation);
  if (cdcCapable) {
    for (const [name, schema] of Object.entries(postgresCdcMetadataSchema)) {
      if (Object.hasOwn(properties, name)) {
        throw new ConfigurationError(`PostgreSQL table ${qualifiedName(relation)} uses reserved CDC column ${name}`);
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
      ...(required.length === 0 || cdcCapable ? {} : { required }),
      additionalProperties: false,
    },
    supported_sync_modes: cdcEnabled
      ? cdcCapable ? ['incremental'] : ['full_refresh']
      : xminEnabled
        ? xminCapable ? ['full_refresh', 'incremental'] : ['full_refresh']
        : cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    source_defined_cursor: cdcEnabled ? cdcCapable : xminEnabled ? xminCapable : cursorField !== undefined,
    default_cursor_field: cdcEnabled || xminEnabled || cursorField === undefined ? [] : [cursorField],
    source_defined_primary_key: primaryKey.map((column) => [column]),
  };
}

async function primaryKeyColumns(
  client: Client,
  relation: PostgresRelation,
  signal?: AbortSignal,
): Promise<string[]> {
  throwIfAborted(signal);
  const result = await client.query<{ column_name: string }>(
    `SELECT attribute.attname AS column_name
     FROM pg_catalog.pg_constraint AS key_constraint
     JOIN pg_catalog.pg_class AS relation ON relation.oid = key_constraint.conrelid
     JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = relation.relnamespace
     CROSS JOIN LATERAL unnest(key_constraint.conkey) WITH ORDINALITY AS key_column(attnum, ordinal)
     JOIN pg_catalog.pg_attribute AS attribute
       ON attribute.attrelid = relation.oid AND attribute.attnum = key_column.attnum
     WHERE key_constraint.contype = 'p' AND namespace.nspname = $1 AND relation.relname = $2
     ORDER BY key_column.ordinal`,
    [relation.schema, relation.name],
  );
  return result.rows.map((row) => row.column_name);
}

function postgresColumnSchema(column: PostgresColumn): JsonObject {
  const dataType = column.data_type.toLowerCase();
  if (dataType === 'array' || column.udt_name.startsWith('_')) {
    return {
      type: column.is_nullable === 'YES' ? ['array', 'null'] : 'array',
      items: postgresArrayElementSchema(column.udt_name.replace(/^_/u, '')),
    };
  }
  if (dataType === 'json' || dataType === 'jsonb') {
    return { type: jsonValueTypes(column.is_nullable === 'YES') };
  }
  const type = postgresScalarType(dataType, column.udt_name);
  return {
    type: nullableType(type, column.is_nullable === 'YES'),
    ...(dataType === 'bytea' ? { contentEncoding: 'base64' } : {}),
  };
}

function postgresScalarType(dataType: string, udtName: string): string {
  switch (dataType) {
    case 'boolean': return 'boolean';
    case 'smallint':
    case 'integer': return 'integer';
    case 'real':
    case 'double precision': return 'number';
    case 'bigint':
    case 'numeric':
    case 'decimal': return 'string';
    case 'bytea': return 'string';
    default:
      if (udtName === 'int2' || udtName === 'int4') return 'integer';
      if (udtName === 'float4' || udtName === 'float8') return 'number';
      return 'string';
  }
}

function postgresArrayElementSchema(udtName: string): JsonObject {
  if (udtName === 'json' || udtName === 'jsonb') return { type: jsonValueTypes(true) };
  if (udtName === 'bytea') return { type: ['string', 'null'], contentEncoding: 'base64' };
  if (udtName.startsWith('_')) {
    return { type: ['array', 'null'], items: postgresArrayElementSchema(udtName.replace(/^_/u, '')) };
  }
  return { type: nullableType(postgresElementType(udtName), true) };
}

function postgresElementType(udtName: string): string {
  switch (udtName) {
    case 'bool': return 'boolean';
    case 'int2':
    case 'int4': return 'integer';
    case 'float4':
    case 'float8': return 'number';
    default: return 'string';
  }
}

function jsonValueTypes(nullable: boolean): string[] {
  return ['object', 'array', 'string', 'number', 'boolean', ...(nullable ? ['null'] : [])];
}

function nullableType(type: string, nullable: boolean): string | string[] {
  return nullable ? [type, 'null'] : type;
}

function validateCursorColumn(column: PostgresColumn, streamName: string, cursorField: string): void {
  const orderedTypes = new Set([
    'bigint',
    'character',
    'character varying',
    'date',
    'double precision',
    'integer',
    'name',
    'numeric',
    'real',
    'smallint',
    'text',
    'time without time zone',
    'time with time zone',
    'timestamp without time zone',
    'timestamp with time zone',
    'uuid',
  ]);
  if (!orderedTypes.has(column.data_type.toLowerCase())) {
    throw new ConfigurationError(`PostgreSQL cursor ${streamName}.${cursorField} must use a text, numeric, date, or time column`);
  }
}

function postgresRowToJson(row: Record<string, unknown>): JsonObject {
  return Object.fromEntries(Object.entries(row).map(([key, value]) => [key, pgValueToJson(value)])) as JsonObject;
}

function pgValueToJson(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (value instanceof PostgresJsonValue) return value.toJson();
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('PostgreSQL returned a non-finite number');
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConfigurationError('PostgreSQL returned an invalid date');
    return value.toISOString();
  }
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (Array.isArray(value)) return value.map(pgValueToJson);
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, pgValueToJson(entry)])) as JsonObject;
  }
  throw new ConfigurationError('PostgreSQL returned a value that cannot be represented as JSON');
}

function sourceSchemas(config: JsonObject): string[] {
  const value = config.schemas;
  if (value === undefined) return [];
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError('Configuration field schemas must be an array of non-empty strings');
  }
  return value as string[];
}

function selectedSourceRelations(config: JsonObject, relations: PostgresRelation[]): PostgresRelation[] {
  const requested = config.table_names;
  if (requested === undefined) return relations;
  if (!Array.isArray(requested) || !requested.every((entry) => typeof entry === 'string' && entry.length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of qualified stream names');
  }
  const selected = new Set<string>();
  return (requested as string[]).map((streamName) => {
    const relation = resolveSourceRelation(streamName, relations);
    const key = relationKey(relation);
    if (selected.has(key)) throw new ConfigurationError(`PostgreSQL stream ${streamName} is selected more than once`);
    selected.add(key);
    return relation;
  });
}

function resolveSourceRelation(name: string, relations: PostgresRelation[]): PostgresRelation {
  const quotedMatches = relations.filter((relation) => qualifiedIdentifier(relation) === name);
  const matches = quotedMatches.length > 0
    ? quotedMatches
    : relations.filter((relation) => qualifiedName(relation) === name);
  if (matches.length === 0) throw new ConfigurationError(`PostgreSQL stream ${name} was not found`);
  if (matches.length > 1) {
    throw new ConfigurationError(`PostgreSQL stream ${name} is ambiguous. Quote both schema and table names.`);
  }
  return matches[0] as PostgresRelation;
}

function resolveSourceCursorFields(
  config: JsonObject,
  relations: PostgresRelation[],
): Map<string, { relation: PostgresRelation; field: string }> {
  const resolved = new Map<string, { relation: PostgresRelation; field: string }>();
  for (const [name, field] of Object.entries(sourceCursorFields(config))) {
    const relation = resolveSourceRelation(name, relations);
    const key = relationKey(relation);
    if (resolved.has(key)) throw new ConfigurationError(`PostgreSQL cursor_fields repeats stream ${name}`);
    resolved.set(key, { relation, field });
  }
  return resolved;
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

function supportedCursorValue(
  value: unknown,
  streamName: string,
  cursorField: string,
  dataType: string | undefined,
): string | number {
  const type = dataType?.toLowerCase();
  const numericOrTemporal = type !== undefined && /^(?:numeric|real|double precision|date|timestamp (?:with|without) time zone|time (?:with|without) time zone)$/u.test(type);
  if (numericOrTemporal && (typeof value === 'number' && !Number.isFinite(value)
    || typeof value === 'string' && /^[+-]?(?:nan|infinity)$/iu.test(value))) {
    throw new ConfigurationError(
      `PostgreSQL cursor ${streamName}.${cursorField} cannot contain NaN or infinity. Choose a finite cursor and reset the stream.`,
    );
  }
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`PostgreSQL cursor ${streamName}.${cursorField} must contain non-null strings or finite numbers`);
}

function streamStateEnvelope(relation: PostgresRelation, state: JsonObject, recordCount: number): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name: relation.name, namespace: relation.schema },
      stream_state: structuredClone(state),
    },
    sourceStats: { recordCount },
  });
}

async function buildDestinationTables(
  client: Client,
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  signal?: AbortSignal,
): Promise<PostgresDestinationTable[]> {
  const targets = await validateDestinationTargets(client, config, catalog, true);
  const tables: PostgresDestinationTable[] = [];
  for (const [index, configured] of catalog.streams.entries()) {
    throwIfAborted(signal);
    if (configured.destination_sync_mode !== 'append'
      && configured.destination_sync_mode !== 'overwrite'
      && configured.destination_sync_mode !== 'append_dedup') {
      throw new ConfigurationError(`PostgreSQL destination does not support ${configured.destination_sync_mode}`);
    }
    const target = targets[index];
    if (!target) throw new Error('PostgreSQL destination target was not validated');
    const deduplicate = configured.destination_sync_mode === 'append_dedup';
    const propertySchemas = schemaProperties(configured.stream.json_schema);
    const cdc = Object.hasOwn(propertySchemas, '_ab_cdc_deleted_at');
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
    const writeTable = overwrite ? temporaryTableName() : target.name;
    if (overwrite) await validatePostgresIdentifiers(client, [writeTable]);
    if (deduplicate) await validatePostgresIdentifiers(client, [uniqueIndexName(target, primaryKey)]);
    const knownColumns = overwrite ? new Set<string>() : await listDestinationColumns(client, target.schema, target.name);
    tables.push({
      configured,
      schema: target.schema,
      targetTable: target.name,
      writeTable,
      overwrite,
      stagedGenerationMerge: false,
      deduplicate,
      cdc,
      cdcTruncated: false,
      primaryKey,
      generationId,
      minimumGenerationId,
      knownColumns,
      stagedColumnTypes: new Map(),
      stagedTargetColumns: new Set(),
      stagedWriteColumns: new Set(),
      propertySchemas,
    });
  }
  return tables;
}

async function validateDestinationTargets(
  client: Client,
  config: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  includeColumns: boolean,
): Promise<PostgresRelation[]> {
  const targets = catalog.streams.map((configured) => destinationTarget(config, configured));
  const seen = new Set<string>();
  for (const target of targets) {
    const key = JSON.stringify([target.schema, target.name]);
    if (seen.has(key)) throw new ConfigurationError(`Multiple streams target PostgreSQL table ${qualifiedName(target)}`);
    seen.add(key);
  }
  const names = targets.flatMap((target) => [target.schema, target.name]);
  if (includeColumns) {
    for (const configured of catalog.streams) {
      names.push(...Object.keys(schemaProperties(configured.stream.json_schema)));
    }
  }
  await validatePostgresIdentifiers(client, names);
  return targets;
}

async function validatePostgresIdentifiers(client: Client, names: string[]): Promise<void> {
  if (names.length === 0) return;
  if (names.some((name) => name.length === 0 || name.includes('\0') || /[\uD800-\uDFFF]/u.test(name))) {
    throw new ConfigurationError('PostgreSQL identifiers must be non-empty and contain valid Unicode without null bytes');
  }
  const result = await client.query<{ name: string; bytes: number; maximum: number }>(
    `SELECT name, octet_length(name) AS bytes, current_setting('max_identifier_length')::integer AS maximum
     FROM unnest($1::text[]) AS identifiers(name)
     WHERE octet_length(name) > current_setting('max_identifier_length')::integer LIMIT 1`,
    [names],
  );
  const invalid = result.rows[0];
  if (invalid) {
    throw new ConfigurationError(
      `PostgreSQL identifier ${invalid.name} uses ${invalid.bytes} bytes, exceeding the server limit of ${invalid.maximum}`,
    );
  }
}

async function createOrUpdateTable(
  client: Client,
  table: PostgresDestinationTable,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  await client.query(`CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(table.schema)}`);
  const columns = Object.entries(table.propertySchemas).map(([name, schema]) => (
    `${quoteIdentifier(name)} ${postgresSqlType(schema)}`
  ));
  if (columns.length === 0) columns.push(`${quoteIdentifier('_airbyte_payload')} JSONB`);
  if (table.deduplicate) {
    columns.push(`${quoteIdentifier('_airbyte_generation_id')} BIGINT NOT NULL DEFAULT 0`);
  }
  await client.query(
    `CREATE TABLE IF NOT EXISTS ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} (${columns.join(', ')})`,
  );
  for (const name of await listDestinationColumns(client, table.schema, table.writeTable)) table.knownColumns.add(name);
  for (const [name, schema] of Object.entries(table.propertySchemas)) {
    if (table.knownColumns.has(name)) continue;
    await client.query(
      `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} ADD COLUMN ${quoteIdentifier(name)} ${postgresSqlType(schema)}`,
    );
    table.knownColumns.add(name);
  }
  if (table.deduplicate && !table.knownColumns.has('_airbyte_generation_id')) {
    await client.query(
      `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} ADD COLUMN ${quoteIdentifier('_airbyte_generation_id')} BIGINT NOT NULL DEFAULT 0`,
    );
    table.knownColumns.add('_airbyte_generation_id');
  }
}

async function ensureUniqueIndex(
  client: Client,
  relation: PostgresRelation,
  primaryKey: string[],
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const keyColumns = primaryKey.map(quoteIdentifier);
  await validatePostgresIdentifiers(client, [uniqueIndexName(relation, primaryKey)]);
  await client.query('BEGIN');
  try {
    const indexName = uniqueIndexName(relation, primaryKey);
    const readIndex = () => client.query<{
      matches_table: boolean | null;
      is_unique: boolean | null;
      is_valid: boolean | null;
      is_unconditional: boolean;
      columns: string[];
    }>(
      `SELECT i.indrelid = to_regclass($2) AS matches_table, i.indisunique AS is_unique,
              i.indisvalid AS is_valid, i.indpred IS NULL AND i.indexprs IS NULL AS is_unconditional,
              ARRAY(SELECT a.attname::text
                    FROM unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, position)
                    JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                    WHERE k.position <= i.indnkeyatts ORDER BY k.position) AS columns
       FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
       LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
       WHERE n.nspname = $1 AND c.relname = $3`,
      [relation.schema, qualifiedIdentifier(relation), indexName],
    );
    let existing = await readIndex();
    if (existing.rows.length === 0) {
      await client.query(`LOCK TABLE ${qualifiedIdentifier(relation)} IN SHARE ROW EXCLUSIVE MODE`);
      existing = await readIndex();
    }
    const nullPredicate = primaryKey.map((column) => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
    const missingKey = await client.query(
      `SELECT 1 FROM ${qualifiedIdentifier(relation)} WHERE ${nullPredicate} LIMIT 1`,
    );
    if (missingKey.rowCount !== 0) {
      throw new ConfigurationError(`PostgreSQL destination table ${qualifiedName(relation)} contains a null primary key`);
    }
    const index = existing.rows[0];
    if (index) {
      if (!index.matches_table || !index.is_unique || !index.is_valid || !index.is_unconditional
        || JSON.stringify(index.columns) !== JSON.stringify(primaryKey)) {
        throw new ConfigurationError(`PostgreSQL index ${relation.schema}.${indexName} does not match the configured primary key`);
      }
      await client.query('COMMIT');
      return;
    }
    const duplicates = await client.query(
      `SELECT 1 FROM ${qualifiedIdentifier(relation)}
       GROUP BY ${keyColumns.join(', ')} HAVING COUNT(*) > 1 LIMIT 1`,
    );
    if (duplicates.rowCount !== 0) {
      throw new ConfigurationError(`PostgreSQL destination table ${qualifiedName(relation)} contains duplicate primary keys`);
    }
    await client.query(
      `CREATE UNIQUE INDEX ${quoteIdentifier(indexName)}
       ON ${qualifiedIdentifier(relation)} (${keyColumns.join(', ')})`,
    );
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

async function renameUniqueIndex(
  client: Client,
  stagedTable: PostgresRelation,
  targetTable: PostgresRelation,
  primaryKey: string[],
): Promise<void> {
  await client.query(
    `ALTER INDEX ${qualifiedIdentifier({ schema: stagedTable.schema, name: uniqueIndexName(stagedTable, primaryKey) })}
     RENAME TO ${quoteIdentifier(uniqueIndexName(targetTable, primaryKey))}`,
  );
}

function uniqueIndexName(relation: PostgresRelation, primaryKey: string[]): string {
  return `airbyte_pk_${createHash('sha256')
    .update(JSON.stringify([relation.schema, relation.name, primaryKey]))
    .digest('hex')
    .slice(0, 16)}`;
}

function temporaryTableName(): string {
  return `airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
}

async function hasOlderGeneration(client: Client, relation: PostgresRelation, minimumGenerationId: number): Promise<boolean> {
  const result = await client.query(
    `SELECT 1 FROM ${qualifiedIdentifier(relation)}
     WHERE ${quoteIdentifier('_airbyte_generation_id')} < $1 OR ${quoteIdentifier('_airbyte_generation_id')} IS NULL LIMIT 1`,
    [minimumGenerationId],
  );
  return result.rowCount !== 0;
}

async function createPostgresStage(client: Client, table: PostgresDestinationTable): Promise<void> {
  table.writeTable = temporaryTableName();
  await validatePostgresIdentifiers(client, [table.writeTable]);
  table.stagedGenerationMerge = true;
  table.stagedTargetColumns = new Set(table.knownColumns);
  table.stagedWriteColumns = new Set([...Object.keys(table.propertySchemas), '_airbyte_generation_id']);
  const target = qualifiedIdentifier({ schema: table.schema, name: table.targetTable });
  const stage = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
  // A later batch may mention an existing column that the first update omitted.
  // Keep its type and baseline in the stage, and publish only stream fields.
  const columns = [...table.stagedTargetColumns].map(quoteIdentifier);
  const defaults = await client.query<{ column_name: string }>(
    `SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2
       AND column_name <> '_airbyte_generation_id' AND (column_default IS NOT NULL OR identity_generation = 'BY DEFAULT')`,
    [table.schema, table.targetTable],
  );
  if (defaults.rows.length) {
    // NULL identifies a copied baseline. For new rows, track explicit fields,
    // including nulls, so defaults run only when the destination receives them.
    const field = temporaryTableName();
    table.stagedDefaults = { field, columns: new Set(defaults.rows.map(row => row.column_name)) };
    columns.push(`NULL::jsonb AS ${quoteIdentifier(field)}`);
  }
  await client.query(`CREATE TABLE ${stage} AS SELECT ${columns.join(', ')} FROM ${target} WITH NO DATA`);
  await client.query(`ALTER TABLE ${stage} ADD PRIMARY KEY (${table.primaryKey.map(quoteIdentifier).join(', ')})`);
}

async function mergeDeduplicatedStage(client: Client, table: PostgresDestinationTable): Promise<void> {
  if (table.stagedColumnTypes.size > 0) {
    const targetColumns = await listDestinationColumns(client, table.schema, table.targetTable);
    for (const [name, type] of table.stagedColumnTypes) {
      if (targetColumns.has(name)) continue;
      await client.query(`ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })} ADD COLUMN ${quoteIdentifier(name)} ${type}`);
    }
  }
  const target = qualifiedIdentifier({ schema: table.schema, name: table.targetTable });
  const stage = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
  if (table.cdcTruncated) {
    await client.query(`DELETE FROM ${target}`);
  } else if (table.deletedKeys) {
    const keyJoin = table.primaryKey
      .map((column) => `target.${quoteIdentifier(column)} = deleted.${quoteIdentifier(column)}`)
      .join(' AND ');
    await client.query(
      `DELETE FROM ${target} AS target USING ${table.deletedKeys} AS deleted WHERE ${keyJoin}`,
    );
  }
  const defaults = table.stagedDefaults;
  const field = defaults && quoteIdentifier(defaults.field);
  const groups = field
    ? (await client.query<{ supplied: JsonObject | null }>(`SELECT DISTINCT ${field} AS supplied FROM ${stage}`)).rows
    : [{ supplied: null }];
  for (const { supplied } of groups) {
    const columns = [...table.stagedWriteColumns].filter(name =>
      !defaults || supplied === null || !defaults.columns.has(name) || Object.hasOwn(supplied, name));
    const updates = columns
      .filter((column) => !table.primaryKey.includes(column))
      .map((column) => `${quoteIdentifier(column)} = EXCLUDED.${quoteIdentifier(column)}`);
    // Pass existing defaulted values through the INSERT without updating them.
    // Otherwise even the conflict path would consume a sequence value.
    if (defaults && supplied === null) {
      for (const name of defaults.columns) if (!table.stagedWriteColumns.has(name)) columns.push(name);
    }
    const names = columns.map(quoteIdentifier).join(', ');
    const where = field ? ` WHERE ${field} ${supplied === null ? 'IS NULL' : '= $1'}` : '';
    await client.query(
      `INSERT INTO ${target} (${names})
       SELECT ${names} FROM ${stage}${where}
       ON CONFLICT (${table.primaryKey.map(quoteIdentifier).join(', ')})
       DO UPDATE SET ${updates.join(', ')}`,
      supplied === null ? [] : [JSON.stringify(supplied)],
    );
  }
}

async function ensureColumns(
  client: Client,
  table: PostgresDestinationTable,
  data: JsonObject,
): Promise<void> {
  if (table.deduplicate && Object.hasOwn(data, '_airbyte_generation_id')) {
    throw new ConfigurationError(`Stream ${table.configured.stream.name} uses the reserved column _airbyte_generation_id`);
  }
  const newNames = Object.keys(data).filter((name) => !table.knownColumns.has(name));
  if (newNames.length > 0) {
    await validatePostgresIdentifiers(client, newNames);
  }
  for (const [name, value] of Object.entries(data)) {
    if (table.knownColumns.has(name)) continue;
    const schema = Object.hasOwn(table.propertySchemas, name) ? table.propertySchemas[name] ?? {} : inferSchema(value);
    await client.query(
      `ALTER TABLE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} ADD COLUMN ${quoteIdentifier(name)} ${postgresSqlType(schema)}`,
    );
    if (table.stagedGenerationMerge) table.stagedColumnTypes.set(name, postgresSqlType(schema));
    table.knownColumns.add(name);
  }
}

async function seedPostgresStage(client: Client, table: PostgresDestinationTable, data: JsonObject): Promise<void> {
  const columns = [...table.stagedTargetColumns];
  if (columns.every((name) => Object.hasOwn(data, name) || name === '_airbyte_generation_id'
    || (table.cdc && (name === '_ab_cdc_deleted_at' || name === '_ab_cdc_truncate')))) return;
  const names = columns.map(quoteIdentifier).join(', ');
  const selected = columns.map((name) => name === '_airbyte_generation_id'
    ? `COALESCE(${quoteIdentifier(name)}, 0)` : quoteIdentifier(name)).join(', ');
  const predicate = table.primaryKey.map((key, index) => `${quoteIdentifier(key)} = $${index + 1}`).join(' AND ');
  const values = table.primaryKey.map((key) => postgresValue(getJsonProperty(data, key) ?? null, table.propertySchemas[key]));
  let live = '';
  if (table.deletedKeys) {
    const match = table.primaryKey.map((key) => `target.${quoteIdentifier(key)} = deleted.${quoteIdentifier(key)}`).join(' AND ');
    live = ` AND NOT EXISTS (SELECT 1 FROM ${table.deletedKeys} AS deleted WHERE ${match})`;
  }
  await client.query(
    `INSERT INTO ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} (${names})
     SELECT ${selected} FROM ${qualifiedIdentifier({ schema: table.schema, name: table.targetTable })} AS target
     WHERE ${predicate}${live} ON CONFLICT (${table.primaryKey.map(quoteIdentifier).join(', ')}) DO NOTHING`,
    values,
  );
}

function suppliedDefaults(defaults: NonNullable<PostgresDestinationTable['stagedDefaults']>, data: JsonObject): string {
  return JSON.stringify(Object.fromEntries([...defaults.columns].filter(name => Object.hasOwn(data, name)).map(name => [name, true])));
}

async function insertRecord(client: Client, table: PostgresDestinationTable, data: JsonObject): Promise<void> {
  if (table.deduplicate && table.cdc && isPostgresCdcTruncate(data)) {
    await client.query(`DELETE FROM ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}`);
    if (table.stagedGenerationMerge) table.cdcTruncated = true;
    return;
  }
  if (table.deduplicate && table.cdc && isPostgresCdcTombstone(data)) {
    await deletePostgresDeduplicatedRecord(client, table, data);
    return;
  }
  if (table.deduplicate) {
    for (const key of table.primaryKey) {
      if (!Object.hasOwn(data, key) || data[key] === null) {
        throw new ConfigurationError(`PostgreSQL append_dedup record is missing primary key ${key}`);
      }
    }
    if (table.stagedGenerationMerge) {
      for (const name of Object.keys(data)) table.stagedWriteColumns.add(name);
      if (!table.cdcTruncated) await seedPostgresStage(client, table, data);
    }
    if (table.cdc
      && needsStagedRecordBaseline(data, Object.keys(table.propertySchemas).filter((name) => !isCdcMetadata(name)))) {
      await updatePostgresPartialRecord(client, table, data);
      return;
    }
  }
  const entries = Object.entries(data);
  const columns = entries.length === 0 ? ['_airbyte_payload'] : entries.map(([name]) => name);
  const values = entries.length === 0
    ? [JSON.stringify(data)]
    : entries.map(([name, value]) => postgresValue(value,
      Object.hasOwn(table.propertySchemas, name) ? table.propertySchemas[name] : undefined));
  if (table.deduplicate) {
    columns.push('_airbyte_generation_id');
    values.push(table.generationId);
  }
  if (table.stagedDefaults) {
    columns.push(table.stagedDefaults.field);
    values.push(suppliedDefaults(table.stagedDefaults, data));
  }
  const placeholders = columns.map((_, index) => `$${index + 1}`).join(', ');
  const conflict = table.deduplicate
    ? ` ON CONFLICT (${table.primaryKey.map(quoteIdentifier).join(', ')}) DO UPDATE SET ${columns
      .filter((column) => !table.primaryKey.includes(column))
      .map((column) => column === table.stagedDefaults?.field
        ? `${quoteIdentifier(column)} = staged.${quoteIdentifier(column)} || EXCLUDED.${quoteIdentifier(column)}`
        : `${quoteIdentifier(column)} = EXCLUDED.${quoteIdentifier(column)}`)
      .join(', ')}`
    : '';
  await client.query(
    `INSERT INTO ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })} AS staged (${columns.map(quoteIdentifier).join(', ')}) VALUES (${placeholders})${conflict}`,
    values,
  );
}

async function updatePostgresPartialRecord(client: Client, table: PostgresDestinationTable, data: JsonObject): Promise<void> {
  const entries = Object.entries(data).filter(([name]) => !table.primaryKey.includes(name));
  const columns = [...entries.map(([name]) => name), '_airbyte_generation_id'];
  const values = entries.map(([name, value]) => postgresValue(value,
    Object.hasOwn(table.propertySchemas, name) ? table.propertySchemas[name] : undefined));
  values.push(table.generationId);
  const assignments = columns.map((name, index) => `${quoteIdentifier(name)} = $${index + 1}`);
  if (table.stagedDefaults) {
    const field = quoteIdentifier(table.stagedDefaults.field);
    values.push(suppliedDefaults(table.stagedDefaults, data));
    assignments.push(`${field} = ${field} || $${values.length}::jsonb`);
  }
  const predicate = table.primaryKey.map((key) => {
    values.push(postgresValue(data[key] ?? null, table.propertySchemas[key]));
    return `${quoteIdentifier(key)} = $${values.length}`;
  });
  const result = await client.query(
    `UPDATE ${qualifiedIdentifier({ schema: table.schema, name: table.writeTable })}
     SET ${assignments.join(', ')} WHERE ${predicate.join(' AND ')}`,
    values,
  );
  if (result.rowCount !== 1) {
    throw new ConfigurationError(
      `PostgreSQL CDC update for ${table.schema}.${table.targetTable} has no destination baseline. Reset the source state and run a new snapshot.`,
    );
  }
}

async function deletePostgresDeduplicatedRecord(
  client: Client,
  table: PostgresDestinationTable,
  data: JsonObject,
): Promise<void> {
  for (const key of table.primaryKey) {
    if (!Object.hasOwn(data, key) || data[key] === null) {
      throw new ConfigurationError(`PostgreSQL CDC delete record is missing primary key ${key}`);
    }
  }
  const predicate = table.primaryKey.map((key, index) => `${quoteIdentifier(key)} = $${index + 1}`);
  const values = table.primaryKey.map((key) => postgresValue(data[key] ?? null, table.propertySchemas[key]));
  const stage = qualifiedIdentifier({ schema: table.schema, name: table.writeTable });
  await client.query(`DELETE FROM ${stage} WHERE ${predicate.join(' AND ')}`, values);
  if (!table.stagedGenerationMerge || table.cdcTruncated) return;

  // A later insert starts from the destination defaults, even for fields omitted
  // throughout this refresh. Remember the delete until the publication transaction.
  const keys = table.primaryKey.map(quoteIdentifier).join(', ');
  if (!table.deletedKeys) {
    table.deletedKeys = qualifiedIdentifier({ schema: 'pg_temp', name: table.writeTable });
    await client.query(`CREATE TEMP TABLE ${table.deletedKeys} AS SELECT ${keys} FROM ${stage} WITH NO DATA`);
    await client.query(`ALTER TABLE ${table.deletedKeys} ADD PRIMARY KEY (${keys})`);
  }
  await client.query(
    `INSERT INTO ${table.deletedKeys} (${keys}) VALUES (${values.map((_, index) => `$${index + 1}`).join(', ')}) ON CONFLICT DO NOTHING`,
    values,
  );
}

function isPostgresCdcTombstone(data: JsonObject): boolean {
  const deletedAt = data._ab_cdc_deleted_at;
  return deletedAt !== undefined && deletedAt !== null;
}

function isCdcMetadata(name: string): boolean {
  return name === '_ab_cdc_lsn' || name === '_ab_cdc_updated_at'
    || name === '_ab_cdc_log_pos' || name === '_ab_cdc_log_file' || name === '_ab_cdc_cursor';
}

function isPostgresCdcTruncate(data: JsonObject): boolean {
  return data._ab_cdc_truncate === true;
}

function postgresValue(value: JsonValue, schema?: JsonObject): unknown {
  if (value === null) return null;
  if (schema?.contentEncoding === 'base64' && typeof value === 'string') return Buffer.from(value, 'base64');
  if (typeof value === 'object') return JSON.stringify(value);
  return value;
}

function postgresSqlType(schema: JsonObject): string {
  if (schema.contentEncoding === 'base64') return 'BYTEA';
  const rawType = schema.type;
  const types = Array.isArray(rawType) ? rawType.filter((type) => type !== 'null') : [rawType];
  if (types.includes('object') || types.includes('array')) return 'JSONB';
  const type = types[0];
  if (type === 'boolean') return 'BOOLEAN';
  if (type === 'integer') return 'BIGINT';
  if (type === 'number') return 'DOUBLE PRECISION';
  return 'TEXT';
}


function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`PostgreSQL append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`PostgreSQL primary keys for ${configured.stream.name} must be top-level columns`);
    }
    const field = path[0];
    const property = Object.hasOwn(properties, field) ? properties[field] : undefined;
    if (property === undefined) {
      throw new ConfigurationError(`PostgreSQL primary key ${field} is not present in stream ${configured.stream.name}`);
    }
    const rawType = property.type;
    if (Array.isArray(rawType) && rawType.includes('null')) {
      throw new ConfigurationError(`PostgreSQL primary key ${field} must not be nullable`);
    }
    if (keys.includes(field)) {
      throw new ConfigurationError(`PostgreSQL primary key ${field} is listed more than once`);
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
  defaultSchema = optionalString(config, 'default_schema') ?? 'public',
): PostgresRelation {
  return {
    schema: configured.stream.namespace ?? defaultSchema,
    name: configured.destination_object_name ?? configured.stream.name,
  };
}

async function destinationTableExists(client: Client, schema: string, tableName: string): Promise<boolean> {
  const result = await client.query(
    'SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2 LIMIT 1',
    [schema, tableName],
  );
  return result.rowCount !== 0;
}

async function listDestinationColumns(client: Client, schema: string, tableName: string): Promise<Set<string>> {
  const result = await client.query<{ column_name: string }>(
    'SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2',
    [schema, tableName],
  );
  return new Set(result.rows.map((row) => row.column_name));
}

function selectStreamFields(data: JsonObject, schema: JsonObject): JsonObject {
  return projectAirbyteRecordData(data, schema);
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

function passwordValue(value: JsonValue): string {
  if (typeof value !== 'string') throw new ConfigurationError('Configuration field password must be a string');
  return value;
}

function positiveInteger(value: JsonValue | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 1) {
    throw new ConfigurationError(`Configuration field ${name} must be a positive integer`);
  }
  return resolved;
}

function nonNegativeInteger(value: number | null | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`Configuration field ${name} must be a non-negative safe integer`);
  }
  return resolved;
}

function qualifiedName(relation: PostgresRelation): string {
  return `${relation.schema}.${relation.name}`;
}

function relationKey(relation: PostgresRelation): string {
  return JSON.stringify([relation.schema, relation.name]);
}

function qualifiedIdentifier(relation: PostgresRelation): string {
  return `${quoteIdentifier(relation.schema)}.${quoteIdentifier(relation.name)}`;
}

function quoteIdentifier(value: string): string {
  if (value.length === 0 || value.includes('\0') || /[\uD800-\uDFFF]/u.test(value)) {
    throw new ConfigurationError('PostgreSQL identifiers must be non-empty and contain valid Unicode without null bytes');
  }
  return `"${value.replaceAll('"', '""')}"`;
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
