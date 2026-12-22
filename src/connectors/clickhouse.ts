import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationSchemaProperties as schemaProperties, destinationRequiredFields } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createClient } from '@clickhouse/client';
import type { ClickHouseClientConfigOptions } from '@clickhouse/client';
import { randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { Agent as HttpAgent } from 'node:http';
import { Agent as HttpsAgent } from 'node:https';
import { connect as connectTls } from 'node:tls';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { logEnvelope, stateEnvelope } from '../protocol/messages.js';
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

type ClickHouseClient = ReturnType<typeof createClient>;
type ClickHouseClientFactory = (configuration: ClickHouseClientConfigOptions) => ClickHouseClient;

interface ClickHouseConnection {
  client: ClickHouseClient;
  close(): Promise<void>;
}

interface ClickHouseSettings {
  protocol: 'http' | 'https';
  host: string;
  port: number;
  database: string;
  username: string;
  password?: string;
  caCertificate?: string;
  timeoutMs: number;
  fetchSize: number;
  checkpointInterval: number;
  clusterName?: string;
  useReplicatedEngines: boolean;
}

interface ClickHouseColumn {
  name: string;
  type: string;
  default_kind: string;
}

interface ClickHouseRelation {
  database: string;
  name: string;
  engine: string;
}

interface ClickHouseDestinationColumn {
  name: string;
  schema: JsonObject;
  type: string;
  acceptsStructuredValue: boolean;
}

interface ClickHouseDestinationStream {
  configured: ConfiguredAirbyteStream;
  database: string;
  table: string;
  writeTable: string;
  mode: 'append' | 'overwrite' | 'append_dedup';
  overwrite: boolean;
  stageCreated: boolean;
  deduplicate: boolean;
  clusterName?: string;
  useReplicatedEngines: boolean;
  primaryKey: string[];
  columns: ClickHouseDestinationColumn[];
  buffer: JsonObject[];
  sequence: bigint;
  lastVersion: bigint;
  generationId: number;
  minimumGenerationId: number;
  pendingByKey: Map<string, JsonObject | null>;
}

export interface ClickHouseConnectorOptions {
  clientFactory?: ClickHouseClientFactory;
}

class ClickHouseOverwriteRecoveryError extends SyncError {}

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/clickhouse',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['host', 'username'],
    additionalProperties: false,
    properties: {
      host: { type: 'string', minLength: 1, description: 'ClickHouse server hostname or IP address, without a protocol prefix.' },
      port: { type: 'integer', minimum: 1, maximum: 65535, default: 8443, description: 'HTTP interface port. HTTPS commonly uses 8443 and HTTP commonly uses 8123.' },
      protocol: { type: 'string', enum: ['https', 'http'], default: 'https' },
      database: { type: 'string', minLength: 1, default: 'default' },
      username: { type: 'string', minLength: 1 },
      password: { type: 'string', airbyte_secret: true },
      ssl_ca_certificate: { type: 'string', multiline: true, description: 'Optional certificate authority used to verify the HTTPS server.' },
      request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      tunnel_method: {
        ...sshDatabaseTunnelSpecification,
        description: 'Optional SSH tunnel for a ClickHouse server reachable through a bastion host.',
      },
      fetch_size: { type: 'integer', minimum: 1, default: 1000 },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Table names to expose. Exact names take precedence over database-qualified names.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Incremental cursor columns keyed by exact or database-qualified table name.',
      },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/clickhouse',
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['host', 'username'],
    additionalProperties: false,
    properties: {
      host: { type: 'string', minLength: 1, description: 'ClickHouse server hostname or IP address, without a protocol prefix.' },
      port: { type: 'integer', minimum: 1, maximum: 65535, default: 8443, description: 'HTTP interface port. HTTPS commonly uses 8443 and HTTP commonly uses 8123.' },
      protocol: { type: 'string', enum: ['https', 'http'], default: 'https' },
      database: { type: 'string', minLength: 1, default: 'default' },
      username: { type: 'string', minLength: 1 },
      password: { type: 'string', airbyte_secret: true },
      ssl_ca_certificate: { type: 'string', multiline: true, description: 'Optional certificate authority used to verify the HTTPS server.' },
      request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      tunnel_method: {
        ...sshDatabaseTunnelSpecification,
        description: 'Optional SSH tunnel for a ClickHouse server reachable through a bastion host.',
      },
      write_batch_size: { type: 'integer', minimum: 1, default: 1000 },
      enable_json: { type: 'boolean', default: false, description: 'Store object fields with ClickHouse JSON columns when the server supports them.' },
      use_replicated_engines: {
        type: 'boolean',
        default: false,
        description: 'Use replicated table engines with ClickHouse Keeper or ZooKeeper on self-managed clusters.',
      },
      cluster_name: {
        type: 'string',
        minLength: 1,
        description: 'Optional ClickHouse cluster name for cluster-wide database and table DDL.',
      },
    },
  },
};

export class ClickHouseSource implements AirbyteSource {
  private readonly clientFactory: ClickHouseClientFactory;

  constructor(options: ClickHouseConnectorOptions = {}) {
    this.clientFactory = options.clientFactory ?? createClient;
  }

  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: ClickHouseConnection | undefined;
    try {
      const settings = parseClickHouseConfiguration(config);
      connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
      const result = await connection.client.query({
        query: `EXISTS DATABASE ${quoteIdentifier(settings.database)}`,
        format: 'JSONEachRow',
        ...abortParams(signal),
      });
      const rows = await result.json<{ result: number }>();
      if (rows[0]?.result !== 1) {
        return { status: 'FAILED', message: `ClickHouse database ${settings.database} is not available` };
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'ClickHouse source connection could not be established',
      };
    } finally {
      await connection?.close().catch(() => undefined);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseClickHouseConfiguration(config);
    const connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
    const client = connection.client;
    try {
      const available = await listClickHouseRelations(client, settings.database, signal);
      const relations = selectClickHouseRelations(config, available);
      const cursorFields = clickHouseCursorFields(config, available);
      const relationNames = new Set(relations.map((relation) => relation.name));
      for (const tableName of Object.keys(cursorFields)) {
        if (!relationNames.has(tableName)) {
          throw new ConfigurationError(`ClickHouse cursor_fields refers to unavailable table ${tableName}`);
        }
      }

      const streams: AirbyteStream[] = [];
      for (const relation of relations) {
        throwIfAborted(signal);
        const columns = await listClickHouseColumns(client, relation.database, relation.name, signal);
        const cursorField = cursorFields[relation.name];
        if (cursorField !== undefined) {
          const column = columns.find((candidate) => candidate.name === cursorField);
          if (column === undefined) {
            throw new ConfigurationError(`ClickHouse cursor column ${cursorField} was not found in ${relation.name}`);
          }
          validateClickHouseCursorType(column.type, relation.name, cursorField);
        }
        streams.push(clickHouseStream(relation, columns, cursorField));
      }
      return { streams };
    } finally {
      await connection.close();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseClickHouseConfiguration(config);
    const stateManager = new ConnectorStateManager(state ?? []);
    const connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
    const client = connection.client;

    try {
      const relations = await listClickHouseRelations(client, settings.database, signal);
      const relationByName = new Map(relations.map((relation) => [relation.name, relation]));
      const cursorFields = clickHouseCursorFields(config, relations);
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const relation = relationByName.get(configured.stream.name);
        if (relation === undefined) {
          throw new ConfigurationError(`ClickHouse table ${configured.stream.name} is not available in ${settings.database}`);
        }
        const columns = await listClickHouseColumns(client, relation.database, relation.name, signal);
        const streamKey = relation.name;
        const cursorField = configured.cursor_field?.[0]
          ?? configured.stream.default_cursor_field?.[0]
          ?? cursorFields[streamKey];
        let cursorColumn: ClickHouseColumn | undefined;
        if (configured.sync_mode === 'incremental') {
          if (cursorField === undefined) {
            throw new ConfigurationError(`ClickHouse table ${streamKey} requires a configured cursor field for incremental syncs`);
          }
          if (configured.cursor_field !== undefined
            && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
            throw new ConfigurationError(`ClickHouse table ${streamKey} must use one configured cursor field`);
          }
          cursorColumn = columns.find((column) => column.name === cursorField);
          if (cursorColumn === undefined) {
            throw new ConfigurationError(`ClickHouse cursor column ${cursorField} was not found in ${streamKey}`);
          }
          validateClickHouseCursorType(cursorColumn.type, streamKey, cursorField);
        }

        const previousState = configured.sync_mode === 'incremental'
          ? stateManager.getStreamState(relation.name, relation.database)
          : {};
        let latestCursor: string | number | undefined;
        if (cursorField !== undefined && Object.hasOwn(previousState, cursorField)) {
          latestCursor = clickHouseCursorValue(previousState[cursorField], streamKey, cursorField);
        }
        const schema = clickHouseStream(relation, columns, cursorField).json_schema;
        const cursorSql = cursorColumn === undefined ? undefined : quoteIdentifier(cursorColumn.name);
        const cursorParameter = cursorColumn === undefined ? undefined : cursorParameterType(unwrapClickHouseType(cursorColumn.type));
        const query = `SELECT * FROM ${qualifiedIdentifier(relation.database, relation.name)}`
          + (configured.sync_mode === 'incremental' && cursorSql !== undefined && cursorParameter !== undefined
            ? (latestCursor === undefined ? ''
              : ` WHERE (${cursorSql} >= CAST({cursor_value:String}, '${escapeSqlString(cursorParameter)}') OR ${cursorSql} IS NULL)`)
              + ` ORDER BY ${cursorSql} ASC`
            : '');
        const result = await client.query({
          query,
          format: 'JSONEachRow',
          clickhouse_settings: { max_block_size: String(settings.fetchSize) },
          ...(latestCursor === undefined ? {} : { query_params: { cursor_value: String(latestCursor) } }),
          ...abortParams(signal),
        });
        const nextState = { ...previousState };
        let recordsSinceCheckpoint = 0;
        let totalRecords = 0;
        let emittedCheckpoint = false;
        try {
          for await (const batch of result.stream()) {
            for (const row of batch) {
              throwIfAborted(signal);
              const raw = row.json<Record<string, unknown>>();
              const data = clickHouseRowToJson(raw, columns);
              const projectedData = projectAirbyteRecordData(data, schema);
              if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
                const value = clickHouseCursorValue(getJsonProperty(data, cursorField), streamKey, cursorField);
                if (latestCursor !== undefined && typeof value !== typeof latestCursor) {
                  throw new ConfigurationError(`ClickHouse cursor ${streamKey}.${cursorField} must use one consistent type`);
                }
                latestCursor = value;
              }
              yield {
                type: 'RECORD',
                record: {
                  stream: relation.name,
                  namespace: relation.database,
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
                stateManager.setStreamState(relation.name, relation.database, nextState);
                yield clickHouseStateMessage(relation, nextState, recordsSinceCheckpoint);
                recordsSinceCheckpoint = 0;
                emittedCheckpoint = true;
              }
            }
          }
        } finally {
          result.close();
        }

        if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
          setJsonProperty(nextState, cursorField, latestCursor);
        }
        stateManager.setStreamState(
          relation.name,
          relation.database,
          configured.sync_mode === 'incremental' ? nextState : {},
        );
        if (configured.sync_mode !== 'incremental' || recordsSinceCheckpoint > 0 || !emittedCheckpoint) {
          yield clickHouseStateMessage(
            relation,
            configured.sync_mode === 'incremental' ? nextState : {},
            configured.sync_mode === 'incremental' ? recordsSinceCheckpoint : totalRecords,
          );
        }
      }
    } finally {
      await connection.close().catch(() => undefined);
    }
  }
}

export class ClickHouseDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const target = clickHouseTarget(parseClickHouseConfiguration(config), stream);
    return JSON.stringify([target.database, target.table]);
  }

  private readonly clientFactory: ClickHouseClientFactory;

  constructor(options: ClickHouseConnectorOptions = {}) {
    this.clientFactory = options.clientFactory ?? createClient;
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: ClickHouseConnection | undefined;
    try {
      const settings = parseClickHouseConfiguration(config);
      connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
      const result = await connection.client.query({
        query: 'SELECT 1 AS connected',
        format: 'JSONEachRow',
        ...abortParams(signal),
      });
      await result.json();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'ClickHouse destination connection could not be established',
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
    const settings = parseClickHouseConfiguration(config);
    validateClickHouseTargets(settings, catalog);
    const connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
    const client = connection.client;
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const target = clickHouseTarget(settings, configured);
        if (await clickHouseTableExists(client, target.database, target.table, signal)) {
          await client.command({
            query: `TRUNCATE TABLE ${qualifiedIdentifier(target.database, target.table)}${clickHouseClusterClause(settings.clusterName)}`,
            ...abortParams(signal),
          });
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
    const settings = parseClickHouseConfiguration(config);
    validateClickHouseTargets(settings, catalog);
    const batchSize = positiveInteger(config.write_batch_size, 1000, 'write_batch_size');
    const streams = catalog.streams.map((configured) => createClickHouseDestinationStream(settings, configured, config));
    const byStream = new Map(streams.map((stream) => [configuredStreamKey(stream.configured), stream]));
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const deferStateAcknowledgements = streams.some((stream) => stream.overwrite || stream.minimumGenerationId > 0);
    const connection = await openClickHouseConnection(config, settings, this.clientFactory, signal);
    const client = connection.client;
    let preserveOverwriteStages = false;

    try {
      for (const stream of streams) {
        throwIfAborted(signal);
        await prepareClickHouseStream(client, stream, signal);
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byStream.get(key);
          if (stream === undefined) {
            throw new ConfigurationError(`ClickHouse destination received an unconfigured stream: ${message.record.stream}`);
          }
          if (stream.deduplicate && message.record.data._ab_cdc_truncate === true) {
            await flushClickHouseStream(client, stream, signal);
            await client.command({
              query: `TRUNCATE TABLE ${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)}`,
              ...abortParams(signal),
            });
          } else {
            stream.buffer.push(await prepareClickHouseRow(client, stream, message.record, config, signal));
          }
          if (stream.buffer.length >= batchSize) await flushClickHouseStream(client, stream, signal);
          continue;
        }
        if (message.type !== 'STATE') {
          await onMessage?.(message);
          continue;
        }
        if (message.state.type === 'STREAM' && message.state.stream?.stream_descriptor) {
          const descriptor = message.state.stream.stream_descriptor;
          const stream = byStream.get(streamDescriptorKey(descriptor.name, descriptor.namespace));
          if (stream !== undefined) await flushClickHouseStream(client, stream, signal);
          else await flushClickHouseStreams(client, streams, signal);
        } else {
          await flushClickHouseStreams(client, streams, signal);
        }
        if (deferStateAcknowledgements) deferredStates.push(message.state);
        else {
          const acknowledgement = { type: 'STATE', state: message.state } as AirbyteMessage;
          await onMessage?.(structuredClone(acknowledgement));
          yield message.state;
        }
      }

      await flushClickHouseStreams(client, streams, signal);
      if (deferStateAcknowledgements) {
        for (const stream of streams) {
          if (!stream.overwrite && stream.deduplicate && stream.minimumGenerationId > 0) {
            await client.command({
              query: `ALTER TABLE ${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)}
                DELETE WHERE _airbyte_generation_id < ${stream.minimumGenerationId} OR _airbyte_generation_id IS NULL`,
              clickhouse_settings: { mutations_sync: '2' },
              ...abortParams(signal),
            });
          }
        }
        try {
          const warnings = await publishClickHouseOverwrites(client, streams.filter((stream) => stream.overwrite), signal);
          for (const warning of warnings) await onMessage?.(logEnvelope(warning, 'WARN'));
        } catch (error) {
          if (error instanceof ClickHouseOverwriteRecoveryError) preserveOverwriteStages = true;
          throw error;
        }
        for (const state of deferredStates) {
          const acknowledgement = { type: 'STATE', state } as AirbyteMessage;
          await onMessage?.(structuredClone(acknowledgement));
          yield state;
        }
      }
    } catch (error) {
      if (error instanceof ClickHouseOverwriteRecoveryError) throw error;
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('ClickHouse destination write could not complete', { cause: error });
    } finally {
      for (const stream of streams) {
        if (!stream.overwrite || !stream.stageCreated || preserveOverwriteStages) continue;
        await client.command({
          query: `DROP TABLE IF EXISTS ${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)}`,
        }).catch(() => undefined);
      }
      await connection.close().catch(() => undefined);
    }
  }
}

function parseClickHouseConfiguration(config: JsonObject): ClickHouseSettings {
  const host = requiredString(config, 'host').trim();
  if (/[/\\?#@\s]/u.test(host)) {
    throw new ConfigurationError('host must be a hostname or IP address without a protocol prefix');
  }
  const protocol = optionalString(config, 'protocol') ?? 'https';
  if (protocol !== 'http' && protocol !== 'https') {
    throw new ConfigurationError('protocol must be http or https');
  }
  const port = positiveInteger(config.port, 8443, 'port');
  if (port > 65535) throw new ConfigurationError('port must be an integer from 1 to 65535');
  const database = optionalString(config, 'database') ?? 'default';
  const username = requiredString(config, 'username');
  const password = optionalString(config, 'password');
  const caCertificate = optionalString(config, 'ssl_ca_certificate');
  const rawClusterName = config.cluster_name;
  const clusterName = rawClusterName === undefined || rawClusterName === ''
    ? undefined
    : optionalString(config, 'cluster_name');
  if (clusterName !== undefined && !/^[A-Za-z0-9_.-]+$/u.test(clusterName)) {
    throw new ConfigurationError('cluster_name may contain only letters, numbers, underscore, dot, and hyphen');
  }
  const useReplicatedEngines = config.use_replicated_engines ?? false;
  if (typeof useReplicatedEngines !== 'boolean') {
    throw new ConfigurationError('use_replicated_engines must be a boolean');
  }
  return {
    protocol,
    host,
    port,
    database,
    username,
    ...(password === undefined ? {} : { password }),
    ...(caCertificate === undefined ? {} : { caCertificate }),
    ...(clusterName === undefined ? {} : { clusterName }),
    timeoutMs: positiveInteger(config.request_timeout_ms, 30000, 'request_timeout_ms'),
    fetchSize: positiveInteger(config.fetch_size, 1000, 'fetch_size'),
    checkpointInterval: positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval'),
    useReplicatedEngines,
  };
}

function clickHouseClientConfiguration(
  settings: ClickHouseSettings,
  agent?: HttpAgent | HttpsAgent,
): ClickHouseClientConfigOptions {
  const url = new URL(`${settings.protocol}://${settings.host}`);
  url.port = String(settings.port);
  return {
    url,
    username: settings.username,
    ...(settings.password === undefined ? {} : { password: settings.password }),
    request_timeout: settings.timeoutMs,
    application: 'airbyte-typescript',
    clickhouse_settings: {
      date_time_input_format: 'best_effort',
      output_format_json_quote_64bit_integers: 1,
      output_format_json_quote_decimals: 1,
    },
    ...(agent === undefined ? {} : { http_agent: agent }),
    ...(agent !== undefined || settings.caCertificate === undefined
      ? {}
      : { tls: { ca_cert: Buffer.from(settings.caCertificate) } }),
  };
}

async function openClickHouseConnection(
  configuration: JsonObject,
  settings: ClickHouseSettings,
  clientFactory: ClickHouseClientFactory,
  signal?: AbortSignal,
): Promise<ClickHouseConnection> {
  const tunnel = await openSshDatabaseTunnel(configuration, {
    host: settings.host,
    port: settings.port,
    timeoutMs: settings.timeoutMs,
  }, signal);
  let agent: HttpAgent | HttpsAgent | undefined;
  try {
    agent = tunnel === undefined ? undefined : createClickHouseTunnelAgent(settings, tunnel);
    const client = clientFactory(clickHouseClientConfiguration(settings, agent));
    return {
      client,
      async close() {
        try {
          await client.close();
        } finally {
          agent?.destroy();
          tunnel?.close();
        }
      },
    };
  } catch (error) {
    agent?.destroy();
    tunnel?.close();
    throw error;
  }
}

function createClickHouseTunnelAgent(settings: ClickHouseSettings, tunnel: SshDatabaseTunnel): HttpAgent | HttpsAgent {
  if (settings.protocol === 'http') {
    const agent = new HttpAgent({ keepAlive: true });
    agent.createConnection = (() => tunnel.createStream()) as typeof agent.createConnection;
    return agent;
  }

  const agent = new HttpsAgent({ keepAlive: true });
  agent.createConnection = ((options) => {
    const servername = options.servername ?? (isIP(settings.host) === 0 ? settings.host : undefined);
    return connectTls({
      socket: tunnel.createStream(),
      host: settings.host,
      port: settings.port,
      ...(servername === undefined ? {} : { servername }),
      ...(settings.caCertificate === undefined ? {} : { ca: Buffer.from(settings.caCertificate) }),
    });
  }) as typeof agent.createConnection;
  return agent;
}

async function listClickHouseRelations(
  client: ClickHouseClient,
  database: string,
  signal?: AbortSignal,
): Promise<ClickHouseRelation[]> {
  const result = await client.query({
    query: `SELECT database, name, engine
      FROM system.tables
      WHERE database = {database:String}
        AND is_temporary = 0
        AND name NOT LIKE '.inner_id.%'
        AND engine NOT IN ('View', 'MaterializedView', 'LiveView', 'WindowView')
      ORDER BY name`,
    format: 'JSONEachRow',
    query_params: { database },
    ...abortParams(signal),
  });
  return await result.json<ClickHouseRelation>();
}

async function listClickHouseColumns(
  client: ClickHouseClient,
  database: string,
  table: string,
  signal?: AbortSignal,
): Promise<ClickHouseColumn[]> {
  const result = await client.query({
    query: `SELECT name, type, default_kind
      FROM system.columns
      WHERE database = {database:String} AND table = {table:String}
      ORDER BY position`,
    format: 'JSONEachRow',
    query_params: { database, table },
    ...abortParams(signal),
  });
  const columns = await result.json<ClickHouseColumn>();
  if (columns.length === 0) throw new ConfigurationError(`ClickHouse table ${database}.${table} has no readable columns`);
  return columns;
}

function selectClickHouseRelations(config: JsonObject, relations: ClickHouseRelation[]): ClickHouseRelation[] {
  const requested = config.table_names;
  if (requested === undefined) return relations;
  if (!Array.isArray(requested) || !requested.every((entry) => typeof entry === 'string' && entry.trim().length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of table names');
  }
  const byName = clickHouseRelationNames(relations);
  const selected = new Set<string>();
  return (requested as string[]).map((name) => {
    const relation = byName.get(name);
    if (relation === undefined) throw new ConfigurationError(`ClickHouse table ${name} was not found`);
    if (selected.has(relation.name)) throw new ConfigurationError(`ClickHouse table ${relation.name} was selected more than once`);
    selected.add(relation.name);
    return relation;
  });
}

function clickHouseRelationNames(relations: ClickHouseRelation[]): Map<string, ClickHouseRelation> {
  const names = new Map(relations.map((relation) => [`${relation.database}.${relation.name}`, relation]));
  for (const relation of relations) names.set(relation.name, relation);
  return names;
}

function clickHouseCursorFields(config: JsonObject, relations: ClickHouseRelation[]): Record<string, string> {
  const value = config.cursor_fields;
  const result = Object.create(null) as Record<string, string>;
  if (value === undefined) return result;
  if (!isObject(value)) throw new ConfigurationError('Configuration field cursor_fields must map table names to column names');
  const names = clickHouseRelationNames(relations);
  for (const [table, field] of Object.entries(value)) {
    if (table.length === 0 || typeof field !== 'string' || field.length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map table names to non-empty column names');
    }
    const relation = names.get(table);
    if (relation === undefined) throw new ConfigurationError(`ClickHouse cursor_fields refers to unavailable table ${table}`);
    if (Object.hasOwn(result, relation.name)) {
      throw new ConfigurationError(`ClickHouse cursor_fields repeats table ${relation.name}`);
    }
    result[relation.name] = field;
  }
  return result;
}

function clickHouseStream(
  relation: ClickHouseRelation,
  columns: ClickHouseColumn[],
  cursorField: string | undefined,
): AirbyteStream {
  const properties = Object.create(null) as Record<string, JsonObject>;
  for (const column of columns) properties[column.name] = clickHouseColumnSchema(column.type);
  const required = columns
    .filter((column) => column.default_kind.length === 0 && !isNullableClickHouseType(column.type))
    .map((column) => column.name);
  return {
    name: relation.name,
    namespace: relation.database,
    json_schema: {
      type: 'object',
      properties,
      ...(required.length === 0 ? {} : { required }),
      additionalProperties: false,
    },
    supported_sync_modes: ['full_refresh', 'incremental'],
    ...(cursorField === undefined ? {} : { source_defined_cursor: true, default_cursor_field: [cursorField] }),
  };
}

function clickHouseColumnSchema(type: string): JsonObject {
  const nullable = isNullableClickHouseType(type);
  const rawType = unwrapClickHouseType(type);
  const array = unwrapClickHouseArray(rawType);
  if (array !== undefined) {
    const result: JsonObject = {
      type: nullable ? ['array', 'null'] : 'array',
      items: clickHouseColumnSchema(array),
    };
    return result;
  }
  const map = unwrapClickHouseMap(rawType);
  if (map !== undefined) {
    return {
      type: nullable ? ['object', 'null'] : 'object',
      additionalProperties: clickHouseColumnSchema(map.value),
    };
  }
  let schemaType: string;
  let format: string | undefined;
  if (/^(?:Bool|Boolean)$/iu.test(rawType)) schemaType = 'boolean';
  else if (/^(?:UInt|Int)(?:8|16|32)$/u.test(rawType)) schemaType = 'integer';
  else if (/^(?:UInt|Int)(?:64|128|256)$/u.test(rawType) || /^Decimal(?:32|64|128|256)?\(/u.test(rawType)) schemaType = 'string';
  else if (/^(?:Float32|Float64)$/u.test(rawType)) schemaType = 'number';
  else if (/^Date(?:32)?$/u.test(rawType)) { schemaType = 'string'; format = 'date'; }
  else if (/^DateTime(?:64)?(?:\(|$)/u.test(rawType)) { schemaType = 'string'; format = 'date-time'; }
  else if (/^(?:String|FixedString\(|UUID|IPv4|IPv6|Enum8\(|Enum16\()/u.test(rawType)) schemaType = 'string';
  else if (rawType === 'JSON' || rawType.startsWith('Object(') || rawType.startsWith('Tuple(')) schemaType = 'object';
  else schemaType = 'string';
  return {
    type: nullable ? [schemaType, 'null'] : schemaType,
    ...(format === undefined ? {} : { format }),
  };
}

function clickHouseRowToJson(row: Record<string, unknown>, columns: ClickHouseColumn[]): JsonObject {
  const result = Object.create(null) as JsonObject;
  for (const column of columns) {
    result[column.name] = clickHouseValueToJson(row[column.name], column.type);
  }
  return result;
}

function clickHouseValueToJson(value: unknown, type: string): JsonValue {
  if (value === undefined || value === null) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('ClickHouse returned a non-finite number');
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConfigurationError('ClickHouse returned an invalid date');
    return value.toISOString();
  }
  if (Buffer.isBuffer(value)) return value.toString('hex');
  const arrayType = unwrapClickHouseArray(unwrapClickHouseType(type));
  if (Array.isArray(value)) {
    return value.map((entry) => clickHouseValueToJson(entry, arrayType ?? 'String'));
  }
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, clickHouseValueToJson(entry, 'String')])) as JsonObject;
  }
  throw new ConfigurationError('ClickHouse returned a value that cannot be represented as JSON');
}

function validateClickHouseCursorType(type: string, tableName: string, fieldName: string): void {
  const resolved = unwrapClickHouseType(type);
  if (!cursorParameterType(resolved)) {
    throw new ConfigurationError(`ClickHouse cursor ${tableName}.${fieldName} must use a text, numeric, date, or time column`);
  }
}

function cursorParameterType(type: string): string | undefined {
  if (/^(?:U?Int)(?:8|16|32|64|128|256)$/u.test(type)) return type;
  if (/^Float(?:32|64)$/u.test(type)) return type;
  if (/^Decimal(?:32|64|128|256)?\(\d{1,3},\s*\d{1,3}\)$/u.test(type)) return type;
  if (type === 'Date' || type === 'Date32' || type === 'DateTime') return type;
  if (/^DateTime\('[^']{1,64}'\)$/u.test(type)) return type;
  if (/^DateTime64\(\d(?:,\s*'[^']{1,64}')?\)$/u.test(type)) return type;
  if (type === 'String' || /^FixedString\(\d+\)$/u.test(type)) return type;
  return undefined;
}

function clickHouseCursorValue(value: JsonValue | undefined, tableName: string, fieldName: string): string | number {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`ClickHouse cursor ${tableName}.${fieldName} must contain non-null strings or finite numbers`);
}

function clickHouseStateMessage(relation: ClickHouseRelation, state: JsonObject, recordCount: number): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name: relation.name, namespace: relation.database },
      stream_state: structuredClone(state),
    },
    sourceStats: { recordCount },
  });
}

function createClickHouseDestinationStream(
  settings: ClickHouseSettings,
  configured: ConfiguredAirbyteStream,
  config: JsonObject,
): ClickHouseDestinationStream {
  const mode = configured.destination_sync_mode;
  if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
    throw new ConfigurationError('ClickHouse destination supports append, overwrite, and append_dedup sync modes');
  }
  const overwrite = mode === 'overwrite' || mode === 'append_dedup' && configured.sync_mode === 'full_refresh';
  const deduplicate = mode === 'append_dedup';
  const properties = schemaProperties(configured.stream.json_schema);
  const columns = clickHouseDestinationColumns(properties, configured.stream.json_schema, config, deduplicate);
  const primaryKey = deduplicate ? clickHousePrimaryKey(configured, properties) : [];
  if (deduplicate) {
    for (const column of columns) {
      if (primaryKey.includes(column.name)) column.type = unwrapClickHouseType(column.type);
    }
    for (const name of ['_airbyte_version', '_airbyte_is_deleted', '_airbyte_generation_id']) {
      if (Object.hasOwn(properties, name)) {
        throw new ConfigurationError(`ClickHouse append_dedup stream ${configured.stream.name} uses reserved field ${name}`);
      }
      columns.push({ name, schema: { type: 'integer' }, type: name === '_airbyte_is_deleted' ? 'UInt8' : 'UInt64',
        acceptsStructuredValue: false });
    }
  }
  const generationId = nonNegativeInteger(configured.generation_id, 'generation_id');
  const minimumGenerationId = nonNegativeInteger(configured.minimum_generation_id, 'minimum_generation_id');
  if (minimumGenerationId > generationId) {
    throw new ConfigurationError(`minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`);
  }
  if (columns.length === 0) {
    columns.push({
      name: '_airbyte_placeholder',
      schema: { type: 'integer' },
      type: 'UInt8 DEFAULT 0',
      acceptsStructuredValue: false,
    });
  }
  const { database, table } = clickHouseTarget(settings, configured);
  return {
    configured,
    database,
    table,
    writeTable: overwrite ? `_airbyte_stage_${randomUUID().replaceAll('-', '')}` : table,
    mode,
    overwrite,
    stageCreated: false,
    deduplicate,
    ...(settings.clusterName === undefined ? {} : { clusterName: settings.clusterName }),
    useReplicatedEngines: settings.useReplicatedEngines,
    primaryKey,
    columns,
    buffer: [],
    sequence: 0n,
    lastVersion: 0n,
    generationId,
    minimumGenerationId,
    pendingByKey: new Map(),
  };
}

function clickHouseDestinationColumns(
  properties: Record<string, JsonObject>,
  schema: JsonObject,
  config: JsonObject,
  deduplicate: boolean,
): ClickHouseDestinationColumn[] {
  const required = destinationRequiredFields(schema);
  return Object.entries(properties).map(([name, property]) => {
    if (deduplicate && name === '_airbyte_version') {
      throw new ConfigurationError('ClickHouse stream schemas cannot use reserved field _airbyte_version with append_dedup');
    }
    const mapping = clickHouseDestinationType(property, required.has(name), config);
    return { name, schema: property, ...mapping };
  });
}

function clickHouseDestinationType(
  schema: JsonObject,
  required: boolean,
  config: JsonObject,
): Pick<ClickHouseDestinationColumn, 'type' | 'acceptsStructuredValue'> {
  const rawType = schema.type;
  const types = Array.isArray(rawType)
    ? rawType.filter((type): type is string => typeof type === 'string')
    : [typeof rawType === 'string' ? rawType : ''];
  const nonNullTypes = types.filter((type) => type !== 'null');
  const type = nonNullTypes.length === 1 ? nonNullTypes[0] : '';
  let clickhouseType: string;
  let acceptsStructuredValue = false;
  if (type === 'boolean') clickhouseType = 'Bool';
  else if (type === 'integer') clickhouseType = 'Int64';
  else if (type === 'number') clickhouseType = 'Decimal(38, 9)';
  else if (type === 'string' && schema.format === 'date') clickhouseType = 'Date32';
  else if (type === 'string' && schema.format === 'date-time') clickhouseType = "DateTime64(3, 'UTC')";
  else if (type === 'object' && config.enable_json === true && required && !types.includes('null')) {
    clickhouseType = 'JSON';
    acceptsStructuredValue = true;
  } else {
    clickhouseType = 'String';
  }
  if (!required || types.includes('null')) clickhouseType = `Nullable(${clickhouseType})`;
  return { type: clickhouseType, acceptsStructuredValue };
}

function clickHousePrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) {
    throw new ConfigurationError(`ClickHouse append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`ClickHouse primary keys for ${configured.stream.name} must be top-level fields`);
    }
    const field = path[0];
    const property = properties[field];
    if (!property) throw new ConfigurationError(`ClickHouse primary key ${field} is not present in ${configured.stream.name}`);
    const rawType = property.type;
    const types = Array.isArray(rawType) ? rawType : [rawType];
    if (types.includes('null') || types.some((candidate) => typeof candidate !== 'string'
      || !['string', 'integer', 'number', 'boolean'].includes(candidate))) {
      throw new ConfigurationError(`ClickHouse primary key ${field} must be a non-null scalar field`);
    }
    if (keys.includes(field)) throw new ConfigurationError(`ClickHouse primary key ${field} is listed more than once`);
    keys.push(field);
  }
  return keys;
}

function clickHouseTarget(settings: ClickHouseSettings, configured: ConfiguredAirbyteStream): { database: string; table: string } {
  return {
    database: configured.stream.namespace || settings.database,
    table: configured.destination_object_name ?? configured.stream.name,
  };
}

function validateClickHouseTargets(settings: ClickHouseSettings, catalog: ConfiguredAirbyteCatalog): void {
  const targets = new Set<string>();
  const streams = new Set<string>();
  for (const configured of catalog.streams) {
    const { database, table } = clickHouseTarget(settings, configured);
    if (database.trim().length === 0 || table.trim().length === 0 || database.includes('\0') || table.includes('\0')) {
      throw new ConfigurationError('ClickHouse destination database and table names must be non-empty and contain no null bytes');
    }
    const target = JSON.stringify([database, table]);
    if (targets.has(target)) throw new ConfigurationError(`Multiple streams target ClickHouse table ${database}.${table}`);
    targets.add(target);
    const stream = configuredStreamKey(configured);
    if (streams.has(stream)) throw new ConfigurationError(`ClickHouse catalog repeats stream ${stream}`);
    streams.add(stream);
  }
}

async function prepareClickHouseStream(
  client: ClickHouseClient,
  stream: ClickHouseDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  await client.command({
    query: `CREATE DATABASE IF NOT EXISTS ${quoteIdentifier(stream.database)}${clickHouseClusterClause(stream.clusterName)}`,
    ...abortParams(signal),
  });
  const targetExists = await clickHouseTableExists(client, stream.database, stream.writeTable, signal);
  const baseEngine = stream.deduplicate ? 'ReplacingMergeTree' : 'MergeTree';
  const engine = `${stream.useReplicatedEngines ? 'Replicated' : ''}${baseEngine}`
    + (stream.deduplicate ? '(_airbyte_version, _airbyte_is_deleted)' : '');
  const orderBy = stream.deduplicate
    ? `(${stream.primaryKey.map(quoteIdentifier).join(', ')})`
    : 'tuple()';
  await client.command({
    query: `CREATE TABLE ${stream.overwrite ? '' : 'IF NOT EXISTS '}${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)} (
      ${stream.columns.map((column) => `${quoteIdentifier(column.name)} ${column.type}`).join(',\n      ')}
    ) ENGINE = ${engine} ORDER BY ${orderBy}`,
    ...abortParams(signal),
  });
  if (stream.overwrite) stream.stageCreated = true;
  if (!targetExists && stream.writeTable !== stream.table) return;
  if (stream.deduplicate) {
    const definition = await clickHouseTableDefinition(client, stream.database, stream.writeTable, signal);
    const engine = definition?.engine_full.replaceAll('`', '');
    const sortingKey = definition === undefined ? undefined : parseClickHouseSortingKey(definition.sorting_key);
    if (!definition?.engine.endsWith('ReplacingMergeTree')
      || !engine || !/_airbyte_version\s*,\s*_airbyte_is_deleted\s*\)/u.test(engine)
      || sortingKey === undefined || sortingKey.length !== stream.primaryKey.length
      || sortingKey.some((key, index) => key !== stream.primaryKey[index])) {
      throw new ConfigurationError(
        `ClickHouse append_dedup stream ${stream.configured.stream.name} requires ReplacingMergeTree with version, deletion, and primary-key sorting columns. Run a full refresh to recreate the table.`,
      );
    }
    const result = await client.query({
      query: `SELECT toString(max(_airbyte_version)) AS version FROM ${qualifiedIdentifier(stream.database, stream.writeTable)}`,
      format: 'JSONEachRow',
      ...abortParams(signal),
    });
    const version = (await result.json<{ version: string }>())[0]?.version;
    if (version === undefined || !/^\d+$/u.test(version)) throw new SyncError('ClickHouse returned an invalid version');
    stream.lastVersion = BigInt(version);
  }
  const existingColumns = await clickHouseDestinationTableColumns(client, stream.database, stream.writeTable, signal);
  for (const column of stream.columns) {
    const existingType = existingColumns.get(column.name);
    if (existingType === undefined) {
      await client.command({
        query: `ALTER TABLE ${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)} ADD COLUMN ${quoteIdentifier(column.name)} ${column.type}`,
        ...abortParams(signal),
      });
      continue;
    }
    if (normalizeClickHouseType(existingType) !== normalizeClickHouseType(column.type)) {
      await client.command({
        query: `ALTER TABLE ${qualifiedIdentifier(stream.database, stream.writeTable)}${clickHouseClusterClause(stream.clusterName)} MODIFY COLUMN ${quoteIdentifier(column.name)} ${column.type}`,
        ...abortParams(signal),
      });
    }
  }
}

async function flushClickHouseStreams(
  client: ClickHouseClient,
  streams: ClickHouseDestinationStream[],
  signal?: AbortSignal,
): Promise<void> {
  for (const stream of streams) await flushClickHouseStream(client, stream, signal);
}

async function flushClickHouseStream(
  client: ClickHouseClient,
  stream: ClickHouseDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  if (stream.buffer.length === 0) return;
  throwIfAborted(signal);
  const values = stream.buffer;
  await client.insert({
    table: qualifiedIdentifier(stream.database, stream.writeTable),
    columns: stream.columns.map((column) => quoteIdentifier(column.name)) as [string, ...string[]],
    values,
    format: 'JSONEachRow',
    ...abortParams(signal),
  });
  stream.buffer = [];
  stream.pendingByKey.clear();
}

interface ClickHouseTableMove {
  database: string;
  from: string;
  to: string;
  uuid: string | undefined;
  clusterName: string | undefined;
}

async function publishClickHouseOverwrites(
  client: ClickHouseClient,
  streams: ClickHouseDestinationStream[],
  signal?: AbortSignal,
): Promise<string[]> {
  const moves: ClickHouseTableMove[] = [];
  const backups: { database: string; table: string; clusterName: string | undefined }[] = [];
  async function move(database: string, from: string, to: string, clusterName?: string): Promise<void> {
    throwIfAborted(signal);
    const source = await clickHouseTableIdentity(client, database, from, signal);
    if (source === undefined) throw new SyncError(`ClickHouse table ${qualifiedIdentifier(database, from)} is missing`);
    const entry = { database, from, to, uuid: source.uuid, clusterName };
    // Record the move before sending it because a failed response can follow a successful rename.
    moves.push(entry);
    await renameClickHouseTable(client, database, from, to, clusterName, signal);
  }

  try {
    for (const stream of streams) {
      throwIfAborted(signal);
      if (await clickHouseTableExists(client, stream.database, stream.table, signal)) {
        const backup = `_airbyte_previous_${randomUUID().replaceAll('-', '')}`;
        backups.push({ database: stream.database, table: backup, clusterName: stream.clusterName });
        await move(stream.database, stream.table, backup, stream.clusterName);
      }
      await move(stream.database, stream.writeTable, stream.table, stream.clusterName);
    }
    throwIfAborted(signal);
  } catch (error) {
    const unresolved: string[] = [];
    for (const entry of moves.reverse()) {
      try {
        await restoreClickHouseTableMove(client, entry);
      } catch {
        unresolved.push(`${qualifiedIdentifier(entry.database, entry.from)} and ${qualifiedIdentifier(entry.database, entry.to)}`);
      }
    }
    if (unresolved.length > 0) {
      const stages = streams.map((stream) => qualifiedIdentifier(stream.database, stream.writeTable));
      throw new ClickHouseOverwriteRecoveryError(
        `ClickHouse overwrite recovery needs attention. Inspect ${unresolved.join(', ')}. Staging tables were retained (${stages.join(', ')}).`,
        { cause: error },
      );
    }
    throw error;
  }

  for (const stream of streams) stream.overwrite = false;
  const warnings: string[] = [];
  for (const backup of backups) {
    try {
      await client.command({
        query: `DROP TABLE IF EXISTS ${qualifiedIdentifier(backup.database, backup.table)}${clickHouseClusterClause(backup.clusterName)}`,
      });
    } catch {
      warnings.push(`ClickHouse overwrite completed. Check backup cleanup for ${qualifiedIdentifier(backup.database, backup.table)}.`);
    }
  }
  return warnings;
}

async function renameClickHouseTable(
  client: ClickHouseClient,
  database: string,
  from: string,
  to: string,
  clusterName?: string,
  signal?: AbortSignal,
): Promise<void> {
  await client.command({
    query: `RENAME TABLE ${qualifiedIdentifier(database, from)} TO ${qualifiedIdentifier(database, to)}${clickHouseClusterClause(clusterName)}`,
    ...abortParams(signal),
  });
}

async function restoreClickHouseTableMove(client: ClickHouseClient, move: ClickHouseTableMove): Promise<void> {
  const { database, from, to, uuid, clusterName } = move;
  const original = await clickHouseTableIdentity(client, database, from);
  const destination = await clickHouseTableIdentity(client, database, to);
  if (uuid ? original?.uuid === uuid : original !== undefined && destination === undefined) return;
  if (original !== undefined || destination === undefined || (uuid && destination.uuid !== uuid)) {
    throw new SyncError('ClickHouse table identities changed during overwrite recovery');
  }
  try {
    await renameClickHouseTable(client, database, to, from, clusterName);
  } catch (error) {
    // A response can be lost after the recovery rename has completed as well.
    const restored = await clickHouseTableIdentity(client, database, from);
    const remaining = await clickHouseTableIdentity(client, database, to);
    if (uuid ? restored?.uuid !== uuid : restored === undefined || remaining !== undefined) throw error;
  }
}

async function clickHouseTableIdentity(
  client: ClickHouseClient,
  database: string,
  table: string,
  signal?: AbortSignal,
): Promise<{ uuid?: string } | undefined> {
  const result = await client.query({
    query: 'SELECT toString(uuid) AS uuid FROM system.tables WHERE database = {database:String} AND name = {table:String} LIMIT 1',
    format: 'JSONEachRow',
    query_params: { database, table },
    ...abortParams(signal),
  });
  const row = (await result.json<{ uuid: string }>())[0];
  if (row === undefined) return undefined;
  return row.uuid === '00000000-0000-0000-0000-000000000000' ? {} : { uuid: row.uuid };
}

async function clickHouseTableExists(
  client: ClickHouseClient,
  database: string,
  table: string,
  signal?: AbortSignal,
): Promise<boolean> {
  const result = await client.query({
    query: 'SELECT 1 AS found FROM system.tables WHERE database = {database:String} AND name = {table:String} LIMIT 1',
    format: 'JSONEachRow',
    query_params: { database, table },
    ...abortParams(signal),
  });
  const rows = await result.json<JsonObject[]>();
  return rows.length > 0;
}

async function clickHouseTableDefinition(
  client: ClickHouseClient,
  database: string,
  table: string,
  signal?: AbortSignal,
): Promise<{ engine: string; engine_full: string; sorting_key: string } | undefined> {
  const result = await client.query({
    query: 'SELECT engine, engine_full, sorting_key FROM system.tables WHERE database = {database:String} AND name = {table:String} LIMIT 1',
    format: 'JSONEachRow',
    query_params: { database, table },
    ...abortParams(signal),
  });
  const rows = await result.json<{ engine: string; engine_full: string; sorting_key: string }>();
  return rows[0];
}

async function clickHouseDestinationTableColumns(
  client: ClickHouseClient,
  database: string,
  table: string,
  signal?: AbortSignal,
): Promise<Map<string, string>> {
  const result = await client.query({
    query: 'SELECT name, type FROM system.columns WHERE database = {database:String} AND table = {table:String}',
    format: 'JSONEachRow',
    query_params: { database, table },
    ...abortParams(signal),
  });
  const rows = await result.json<{ name: string; type: string }>();
  return new Map(rows.map((row) => [row.name, row.type]));
}

async function prepareClickHouseRow(
  client: ClickHouseClient,
  stream: ClickHouseDestinationStream,
  record: { data: JsonObject; emitted_at: number },
  config: JsonObject,
  signal?: AbortSignal,
): Promise<JsonObject> {
  const data = projectAirbyteRecordData(record.data, stream.configured.stream.json_schema);
  const deleted = record.data._ab_cdc_deleted_at != null;
  if (stream.deduplicate) {
    for (const key of stream.primaryKey) {
      const value = getJsonProperty(data, key);
      if (value == null || typeof value === 'object') {
        throw new ConfigurationError(`ClickHouse append_dedup record is missing scalar primary key ${key}`);
      }
    }
  }
  let row = clickHouseDestinationRow(stream, data, record.emitted_at, deleted, config);
  if (!stream.deduplicate) return row;
  const key = JSON.stringify(stream.primaryKey.map((name) => {
    const column = stream.columns.find((entry) => entry.name === name)!;
    const value = String(row[name]);
    if (column.type === "DateTime64(3, 'UTC')") {
      const utcValue = /[T ]/u.test(value) && !/(?:Z|[+-]\d{2}:?\d{2})$/iu.test(value)
        ? value.replace(' ', 'T') + 'Z' : value;
      const timestamp = Date.parse(utcValue);
      if (!Number.isFinite(timestamp)) {
        throw new ConfigurationError(`ClickHouse append_dedup primary key ${name} must be a valid date-time`);
      }
      return String(timestamp);
    }
    if (column.type === 'Int64' && /^[+-]?\d+$/u.test(value)) return BigInt(value).toString();
    if (column.type === 'Decimal(38, 9)') return clickHouseDecimalKey(value, name);
    return value;
  }));
  const userColumns = stream.columns.filter((column) =>
    !['_airbyte_version', '_airbyte_is_deleted', '_airbyte_generation_id'].includes(column.name));
  const partial = userColumns.some((column) => !Object.hasOwn(data, column.name));
  if (!deleted && partial) {
    let baseline: JsonObject | null | undefined = stream.pendingByKey.get(key);
    if (!stream.pendingByKey.has(key)) {
      const queryParams: Record<string, unknown> = {};
      const predicates = stream.primaryKey.map((name, index) => {
        const column = stream.columns.find((entry) => entry.name === name)!;
        if (column.type === 'String') {
          queryParams[`key${index}`] = Buffer.from(String(row[name]), 'utf8').toString('base64');
          return `${quoteIdentifier(name)} = base64Decode({key${index}:String})`;
        }
        if (column.type === "DateTime64(3, 'UTC')") {
          queryParams[`key${index}`] = String(row[name]);
          return `${quoteIdentifier(name)} = parseDateTime64BestEffort({key${index}:String}, 3, 'UTC')`;
        }
        queryParams[`key${index}`] = row[name];
        return `${quoteIdentifier(name)} = {key${index}:${column.type}}`;
      });
      const result = await client.query({
        query: `SELECT ${stream.columns.map((column) => quoteIdentifier(column.name)).join(', ')}
          FROM ${qualifiedIdentifier(stream.database, stream.writeTable)} FINAL WHERE ${predicates.join(' AND ')} LIMIT 1`,
        query_params: queryParams,
        format: 'JSONEachRow',
        ...abortParams(signal),
      });
      baseline = (await result.json<JsonObject>())[0];
    }
    if (baseline) row = { ...baseline, ...row };
  }
  stream.pendingByKey.set(key, deleted ? null : row);
  return row;
}

function clickHouseDecimalKey(value: string, name: string): string {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(value);
  const exponent = Number(match?.[4] ?? 0);
  if (!match || value.length > 512 || !Number.isSafeInteger(exponent) || Math.abs(exponent) > 512) {
    throw new ConfigurationError(`ClickHouse append_dedup primary key ${name} must be a valid decimal`);
  }
  const fraction = match[3] ?? '';
  const digits = BigInt(match[2]! + fraction);
  const shift = exponent + 9 - fraction.length;
  const scaled = shift >= 0 ? digits * 10n ** BigInt(shift) : digits / 10n ** BigInt(-shift);
  return (match[1] === '-' ? -scaled : scaled).toString();
}

function clickHouseDestinationRow(
  stream: ClickHouseDestinationStream,
  data: JsonObject,
  emittedAt: number,
  deleted: boolean,
  config: JsonObject,
): JsonObject {
  const row = Object.create(null) as JsonObject;
  for (const column of stream.columns) {
    if (column.name === '_airbyte_version') {
      stream.sequence += 1n;
      const timestamp = Number.isSafeInteger(emittedAt) && emittedAt > 0 ? BigInt(emittedAt) : BigInt(Date.now());
      let version = timestamp * 1_000_000n + stream.sequence;
      if (version <= stream.lastVersion) version = stream.lastVersion + 1n;
      if (version > 0xffff_ffff_ffff_ffffn) throw new SyncError('ClickHouse version exceeds UInt64');
      stream.lastVersion = version;
      row[column.name] = version.toString();
      continue;
    }
    if (column.name === '_airbyte_is_deleted') { row[column.name] = deleted ? 1 : 0; continue; }
    if (column.name === '_airbyte_generation_id') { row[column.name] = stream.generationId; continue; }
    if (column.name === '_airbyte_placeholder') {
      row[column.name] = 0;
      continue;
    }
    const value = getJsonProperty(data, column.name);
    if (value === undefined && stream.deduplicate) continue;
    if (value === undefined || value === null) {
      row[column.name] = null;
    } else if (column.acceptsStructuredValue) {
      row[column.name] = value;
    } else if (column.type.includes('String') && (Array.isArray(value) || isObject(value))) {
      row[column.name] = JSON.stringify(value);
    } else if (config.enable_json === true && isObject(value)) {
      row[column.name] = value;
    } else {
      row[column.name] = value;
    }
  }
  return row;
}


function isNullableClickHouseType(type: string): boolean {
  let result = type.trim();
  while (result.startsWith('LowCardinality(') && result.endsWith(')')) {
    result = result.slice('LowCardinality('.length, -1).trim();
  }
  return result.startsWith('Nullable(');
}

function unwrapClickHouseType(type: string): string {
  let result = type.trim();
  while (/^(?:Nullable|LowCardinality)\(/u.test(result) && result.endsWith(')')) {
    result = result.slice(result.indexOf('(') + 1, -1).trim();
  }
  return result;
}

function unwrapClickHouseArray(type: string): string | undefined {
  if (!type.startsWith('Array(') || !type.endsWith(')')) return undefined;
  return type.slice('Array('.length, -1).trim();
}

function unwrapClickHouseMap(type: string): { key: string; value: string } | undefined {
  if (!type.startsWith('Map(') || !type.endsWith(')')) return undefined;
  const inner = type.slice('Map('.length, -1);
  const comma = findClickHouseTypeSeparator(inner);
  if (comma < 0) return undefined;
  return { key: inner.slice(0, comma).trim(), value: inner.slice(comma + 1).trim() };
}

function findClickHouseTypeSeparator(type: string): number {
  let depth = 0;
  for (let index = 0; index < type.length; index += 1) {
    if (type[index] === '(') depth += 1;
    else if (type[index] === ')') depth -= 1;
    else if (type[index] === ',' && depth === 0) return index;
  }
  return -1;
}

function parseClickHouseSortingKey(value: string): string[] | undefined {
  const input = value.trim().replace(/^\((.*)\)$/su, '$1');
  const keys: string[] = [];
  let position = 0;
  while (position < input.length) {
    while (/\s/u.test(input[position] ?? '') && position < input.length) position++;
    const delimiter = input[position];
    let key = '';
    if (delimiter?.charCodeAt(0) === 96 || delimiter === '"') {
      position++;
      let closed = false;
      while (position < input.length) {
        const character = input[position++]!;
        if (character === delimiter) {
          if (input[position] === delimiter) { key += delimiter; position++; }
          else { closed = true; break; }
        } else if (character === '\\') {
          if (position >= input.length) return undefined;
          const escaped = input[position++]!;
          const escapes: Record<string, string> = { n: '\n', r: '\r', t: '\t', b: '\b', f: '\f', '0': '\0' };
          if (escaped === 'x' && /^[\da-f]{2}$/iu.test(input.slice(position, position + 2))) {
            key += String.fromCharCode(parseInt(input.slice(position, position + 2), 16));
            position += 2;
          } else key += escapes[escaped] ?? escaped;
        } else key += character;
      }
      if (!closed) return undefined;
    } else {
      const match = /^[A-Za-z_][A-Za-z_0-9]*/u.exec(input.slice(position));
      if (!match) return undefined;
      key = match[0];
      position += key.length;
    }
    keys.push(key);
    while (/\s/u.test(input[position] ?? '') && position < input.length) position++;
    if (position === input.length) return keys;
    if (input[position++] !== ',' || position === input.length) return undefined;
  }
  return undefined;
}

function quoteIdentifier(value: string): string {
  return `\`${value.replaceAll('\\', '\\\\').replaceAll('`', '``')}\``;
}

function qualifiedIdentifier(database: string, table: string): string {
  return `${quoteIdentifier(database)}.${quoteIdentifier(table)}`;
}

function clickHouseClusterClause(clusterName?: string): string {
  return clusterName === undefined ? '' : ` ON CLUSTER ${quoteIdentifier(clusterName)}`;
}

function escapeSqlString(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll("'", "\\'");
}

function normalizeClickHouseType(type: string): string {
  return type.replaceAll(/\s+/gu, '').toLowerCase();
}

function configuredStreamKey(configured: ConfiguredAirbyteStream): string {
  return streamDescriptorKey(configured.stream.name, configured.stream.namespace);
}

function streamDescriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function positiveInteger(value: JsonValue | undefined, fallback: number, field: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`${field} must be a positive integer`);
  }
  return value;
}

function nonNegativeInteger(value: JsonValue | number | null | undefined, field: string): number {
  const resolved = value ?? 0;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${field} must be a non-negative safe integer`);
  }
  return resolved;
}

function requiredString(config: JsonObject, field: string): string {
  const value = config[field];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field ${field} must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, field: string): string | undefined {
  const value = config[field];
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field ${field} must be a non-empty string`);
  }
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function abortParams(signal?: AbortSignal): { abort_signal?: AbortSignal } {
  return signal === undefined ? {} : { abort_signal: signal };
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('ClickHouse connector operation was aborted');
}
