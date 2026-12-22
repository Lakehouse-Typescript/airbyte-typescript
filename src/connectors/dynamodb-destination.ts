import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import {
  BatchWriteItemCommand,
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  PutItemCommand,
  ScanCommand,
} from '@aws-sdk/client-dynamodb';
import type {
  AttributeValue,
  DynamoDBClientConfig,
  TableDescription,
  WriteRequest,
} from '@aws-sdk/client-dynamodb';
import { randomUUID } from 'node:crypto';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { TemporaryValueStore } from '../core/temporary-values.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';

interface DynamoDBDestinationConfiguration {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  region: string;
  tableNamePrefix: string;
  overwriteStrategy: 'preserve_table' | 'replace_table';
  endpoint?: string;
}

interface DynamoDBDestinationStream {
  configured: ConfiguredAirbyteStream;
  tableName: string;
}

interface StagedDynamoDBWrite {
  tableName: string;
  request: WriteRequest;
  bytes: number;
}

interface DynamoDBItemKey {
  tableName: string;
  key: Record<string, AttributeValue>;
}

export interface DynamoDBDestinationOptions {
  clientFactory?: (options: DynamoDBClientConfig) => DynamoDBClient;
}

const PARTITION_KEY = '_airbyte_ab_id';
const SORT_KEY = 'sync_time';
const MAX_BATCH_ITEMS = 25;
const MAX_BATCH_BYTES = 12 * 1024 * 1024;
const MAX_ITEM_BYTES = 400 * 1024;
const MAX_ATTRIBUTE_NAME_BYTES = 65_535;
const MAX_ATTRIBUTE_DEPTH = 32;
const MAX_UNPROCESSED_RETRIES = 8;
const dynamoDBDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/dynamodb',
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: [
      'access_key_id',
      'secret_access_key',
      'dynamodb_region',
      'dynamodb_table_name_prefix',
    ],
    additionalProperties: false,
    properties: {
      access_key_id: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'AWS access key used to write DynamoDB records.',
      },
      secret_access_key: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Secret key paired with the AWS access key.',
      },
      session_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Optional AWS session token for temporary credentials.',
      },
      dynamodb_region: {
        type: 'string',
        minLength: 1,
        description: 'AWS Region containing the destination tables.',
      },
      dynamodb_table_name_prefix: {
        type: 'string',
        minLength: 1,
        description: 'Prefix for the table created for each configured stream.',
      },
      overwrite_strategy: {
        type: 'string',
        enum: ['preserve_table', 'replace_table'],
        default: 'preserve_table',
        description: 'Preserve existing table settings or explicitly replace the entire table during overwrite.',
      },
      dynamodb_endpoint: {
        type: 'string',
        format: 'uri',
        minLength: 1,
        description: 'Optional DynamoDB-compatible endpoint, such as DynamoDB Local.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow requests to use HTTP for trusted private or local DynamoDB endpoints.',
      },
    },
  },
};

/** Writes each configured Airbyte stream to its own DynamoDB table. */
export class DynamoDBDestination implements AirbyteDestination {
  private readonly clientFactory: (options: DynamoDBClientConfig) => DynamoDBClient;

  constructor(options: DynamoDBDestinationOptions = {}) {
    this.clientFactory = options.clientFactory ?? ((clientOptions) => new DynamoDBClient(clientOptions));
  }

  spec(): ConnectorSpecification {
    return structuredClone(dynamoDBDestinationSpecification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: DynamoDBClient | undefined;
    let testTable: string | undefined;
    let failure: unknown;
    try {
      const settings = parseConfiguration(config);
      client = this.createClient(settings);
      testTable = makeTestTableName(settings.tableNamePrefix);
      await client.send(new CreateTableCommand(createTableInput(testTable)), requestOptions(signal));
      await waitForTable(client, testTable, true, signal);
      const timestamp = Date.now();
      await client.send(new PutItemCommand({
        TableName: testTable,
        Item: {
          [PARTITION_KEY]: { S: randomUUID() },
          [SORT_KEY]: { N: String(timestamp) },
        },
      }), requestOptions(signal));
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      failure = error;
    } finally {
      try {
        if (client !== undefined && testTable !== undefined) {
          try {
            await deleteTableIfExists(client, testTable, signal);
          } catch (error) {
            if (signal?.aborted) throw abortReason(signal);
            if (failure === undefined) failure = error;
          }
        }
      } finally {
        client?.destroy();
      }
    }
    return failure === undefined
      ? { status: 'SUCCEEDED' }
      : {
        status: 'FAILED',
        message: 'DynamoDB destination connection could not be established: ' + errorMessage(failure),
      };
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseConfiguration(config);
    const streams = buildStreams(catalog, settings);
    const client = this.createClient(settings);
    try {
      if (settings.overwriteStrategy === 'preserve_table') {
        await clearTableItems(client, streams.map((stream) => stream.tableName), signal);
      } else {
        for (const stream of streams) {
          throwIfAborted(signal);
          await deleteTableIfExists(client, stream.tableName, signal);
        }
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('DynamoDB destination clear could not complete', { cause: error });
    } finally {
      client.destroy();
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
    const settings = parseConfiguration(config);
    const streams = buildStreams(catalog, settings);
    for (const stream of streams) {
      if (stream.configured.destination_sync_mode !== 'append'
        && stream.configured.destination_sync_mode !== 'overwrite') {
        throw new ConfigurationError(
          'DynamoDB destination supports append and overwrite modes for ' + stream.configured.stream.name,
        );
      }
    }
    const client = this.createClient(settings);
    const byDescriptor = new Map(streams.map((stream) => [
      descriptorKey(stream.configured.stream.name, stream.configured.stream.namespace),
      stream,
    ]));
    const byTableName = new Map(streams.map((stream) => [stream.tableName, stream]));
    const appendTables = new Map<string, TableDescription>();
    const pending = new Map(streams.map((stream) => [stream.tableName, [] as WriteRequest[]]));
    const pendingBytes = new Map(streams.map((stream) => [stream.tableName, 0]));
    const hasOverwrite = streams.some((stream) => stream.configured.destination_sync_mode === 'overwrite');
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    using stagedWrites = new TemporaryValueStore<StagedDynamoDBWrite>();
    let stagedSequence = 0;
    const syncTime = Date.now();

    const flushStream = async (stream: DynamoDBDestinationStream): Promise<void> => {
      const entries = pending.get(stream.tableName);
      if (entries === undefined || entries.length === 0) return;
      pending.set(stream.tableName, []);
      pendingBytes.set(stream.tableName, 0);
      await writeBatch(client, stream.tableName, entries, signal);
    };

    const flushAll = async (): Promise<void> => {
      for (const stream of streams) {
        throwIfAborted(signal);
        await flushStream(stream);
      }
    };

    const queueWrite = async (stream: DynamoDBDestinationStream, request: WriteRequest, bytes: number): Promise<void> => {
      if ((pending.get(stream.tableName)?.length ?? 0) > 0
        && (pendingBytes.get(stream.tableName) ?? 0) + bytes > MAX_BATCH_BYTES) {
        await flushStream(stream);
      }
      const queue = pending.get(stream.tableName);
      if (queue === undefined) throw new ConfigurationError('DynamoDB destination stream queue was not initialized');
      queue.push(request);
      pendingBytes.set(stream.tableName, (pendingBytes.get(stream.tableName) ?? 0) + bytes);
      if (queue.length >= MAX_BATCH_ITEMS || (pendingBytes.get(stream.tableName) ?? 0) >= MAX_BATCH_BYTES) {
        await flushStream(stream);
      }
    };

    try {
      for (const stream of streams) {
        throwIfAborted(signal);
        if (stream.configured.destination_sync_mode === 'append') {
          appendTables.set(stream.tableName, await createTableIfNotExists(client, stream.tableName, signal));
        }
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const record = message.record;
          const stream = byDescriptor.get(descriptorKey(record.stream, record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(
              'DynamoDB destination received unconfigured stream ' + record.stream,
            );
          }
          const data = projectAirbyteRecordData(record.data, stream.configured.stream.json_schema);
          const item = createRecordItem(data, record.emitted_at, syncTime);
          const writeRequest: WriteRequest = { PutRequest: { Item: item } };
          const requestBytes = Buffer.byteLength(JSON.stringify(writeRequest), 'utf8');
          if (requestBytes > MAX_BATCH_BYTES) {
            throw new SyncError('DynamoDB record request exceeds the 12 MiB batch request limit');
          }
          if (stream.configured.destination_sync_mode === 'overwrite') {
            stagedWrites.set(String(stagedSequence++), { tableName: stream.tableName, request: writeRequest, bytes: requestBytes });
          } else {
            const table = appendTables.get(stream.tableName);
            if (table !== undefined && (table.LocalSecondaryIndexes?.length ?? 0) > 0) {
              assertLocalIndexSize(item, table, stream.tableName);
            }
            await queueWrite(stream, writeRequest, requestBytes);
          }
          continue;
        }
        if (message.type === 'STATE') {
          await flushAll();
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
          continue;
        }
        await onMessage?.(message);
      }

      await flushAll();
      if (hasOverwrite) {
        const overwriteTables = streams.filter((stream) => stream.configured.destination_sync_mode === 'overwrite')
          .map((stream) => stream.tableName);
        // Keep existing data until the source has finished.
        if (settings.overwriteStrategy === 'preserve_table') {
          const descriptions = new Map<string, TableDescription>();
          for (const tableName of overwriteTables) {
            descriptions.set(tableName, await createTableIfNotExists(client, tableName, signal));
          }
          if ([...descriptions.values()].some((table) => (table.LocalSecondaryIndexes?.length ?? 0) > 0)) {
            for (const staged of stagedWrites) {
              throwIfAborted(signal);
              const table = descriptions.get(staged.tableName);
              const item = staged.request.PutRequest?.Item;
              if (table === undefined || item === undefined) throw new SyncError('DynamoDB staged write is incomplete');
              assertLocalIndexSize(item, table, staged.tableName);
            }
          }
          await clearTableItems(client, overwriteTables, signal);
        } else {
          for (const tableName of overwriteTables) {
            throwIfAborted(signal);
            await deleteTableIfExists(client, tableName, signal);
            await createTableIfNotExists(client, tableName, signal);
          }
        }
        for (const staged of stagedWrites) {
          throwIfAborted(signal);
          const stream = byTableName.get(staged.tableName);
          if (stream === undefined) throw new SyncError('DynamoDB staged write has no configured stream');
          await queueWrite(stream, staged.request, staged.bytes);
        }
        await flushAll();
        throwIfAborted(signal);
        for (const state of deferredStates) yield state;
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('DynamoDB destination write could not complete', { cause: error });
    } finally {
      client.destroy();
    }
  }

  private createClient(settings: DynamoDBDestinationConfiguration): DynamoDBClient {
    return this.clientFactory({
      region: settings.region,
      credentials: {
        accessKeyId: settings.accessKeyId,
        secretAccessKey: settings.secretAccessKey,
        ...(settings.sessionToken === undefined ? {} : { sessionToken: settings.sessionToken }),
      },
      ...(settings.endpoint === undefined ? {} : { endpoint: settings.endpoint }),
    });
  }
}

function parseConfiguration(config: JsonObject): DynamoDBDestinationConfiguration {
  const accessKeyId = requiredString(config.access_key_id, 'access_key_id');
  const secretAccessKey = requiredString(config.secret_access_key, 'secret_access_key');
  const sessionToken = optionalString(config.session_token, 'session_token');
  const region = requiredString(config.dynamodb_region, 'dynamodb_region');
  const tableNamePrefix = requiredString(config.dynamodb_table_name_prefix, 'dynamodb_table_name_prefix');
  const overwriteStrategy = config.overwrite_strategy === undefined ? 'preserve_table' : config.overwrite_strategy;
  if (overwriteStrategy !== 'preserve_table' && overwriteStrategy !== 'replace_table') {
    throw new ConfigurationError('Configuration field overwrite_strategy must be preserve_table or replace_table');
  }
  const endpoint = optionalString(config.dynamodb_endpoint, 'dynamodb_endpoint');
  if (endpoint !== undefined) {
    let parsed: URL;
    try {
      parsed = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Configuration field dynamodb_endpoint must be an http or https URL');
    }
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      throw new ConfigurationError('Configuration field dynamodb_endpoint must be an http or https URL');
    }
    if (parsed.username || parsed.password || parsed.search || parsed.hash) {
      throw new ConfigurationError('Configuration field dynamodb_endpoint cannot include credentials, a query, or a fragment');
    }
    assertSecureApiUrl(parsed, config, 'dynamodb_endpoint');
  }
  return {
    accessKeyId,
    secretAccessKey,
    region,
    tableNamePrefix,
    overwriteStrategy,
    ...(sessionToken === undefined ? {} : { sessionToken }),
    ...(endpoint === undefined ? {} : { endpoint }),
  };
}

function buildStreams(
  catalog: ConfiguredAirbyteCatalog,
  settings: DynamoDBDestinationConfiguration,
): DynamoDBDestinationStream[] {
  const result: DynamoDBDestinationStream[] = [];
  const seenDescriptors = new Set<string>();
  const seenTables = new Set<string>();
  for (const configured of catalog.streams) {
    const descriptor = descriptorKey(configured.stream.name, configured.stream.namespace);
    if (seenDescriptors.has(descriptor)) {
      throw new ConfigurationError('DynamoDB destination catalog contains a duplicate stream descriptor');
    }
    seenDescriptors.add(descriptor);
    const tableName = outputTableName(settings.tableNamePrefix, configured);
    if (seenTables.has(tableName)) {
      throw new ConfigurationError('DynamoDB stream names resolve to the same output table: ' + tableName);
    }
    seenTables.add(tableName);
    result.push({ configured, tableName });
  }
  return result;
}

function outputTableName(prefix: string, configured: ConfiguredAirbyteStream): string {
  const parts = [prefix];
  const namespace = configured.stream.namespace;
  if (namespace !== undefined && namespace !== null && namespace.length > 0) {
    parts.push(normalizeNamePart(namespace));
  }
  parts.push(normalizeNamePart(configured.stream.name));
  const tableName = parts.join('_');
  validateTableName(tableName);
  return tableName;
}

function makeTestTableName(prefix: string): string {
  const tableName = prefix + '_airbyte_connection_test_' + randomUUID().replaceAll('-', '');
  validateTableName(tableName);
  return tableName;
}

function normalizeNamePart(value: string): string {
  const normalized = value.replace(/[^A-Za-z0-9_.-]+/g, '_');
  if (normalized.length === 0) throw new ConfigurationError('DynamoDB stream names must contain an ASCII letter or digit');
  return normalized;
}

function validateTableName(tableName: string): void {
  if (!/^[A-Za-z0-9][A-Za-z0-9_.-]{2,254}$/.test(tableName)) {
    throw new ConfigurationError(
      'DynamoDB table name must contain 3 to 255 ASCII letters, digits, underscores, hyphens, or periods and start with a letter or digit',
    );
  }
}

function createTableInput(tableName: string) {
  return {
    TableName: tableName,
    AttributeDefinitions: [
      { AttributeName: PARTITION_KEY, AttributeType: 'S' as const },
      { AttributeName: SORT_KEY, AttributeType: 'N' as const },
    ],
    KeySchema: [
      { AttributeName: PARTITION_KEY, KeyType: 'HASH' as const },
      { AttributeName: SORT_KEY, KeyType: 'RANGE' as const },
    ],
    BillingMode: 'PAY_PER_REQUEST' as const,
  };
}

async function createTableIfNotExists(
  client: DynamoDBClient,
  tableName: string,
  signal?: AbortSignal,
): Promise<TableDescription> {
  let table = await describeTable(client, tableName, signal);
  if (table?.TableStatus === 'DELETING') {
    await waitForTable(client, tableName, false, signal);
    table = undefined;
  }
  if (table === undefined) {
    try {
      await client.send(new CreateTableCommand(createTableInput(tableName)), requestOptions(signal));
    } catch (error) {
      if (!isNamedError(error, 'ResourceInUseException')) throw error;
    }
  }
  await waitForTable(client, tableName, true, signal);
  table = await describeTable(client, tableName, signal);
  if (table === undefined) {
    throw new SyncError('DynamoDB table did not become available: ' + tableName);
  }
  assertTableSchema(table, tableName);
  return table;
}

async function deleteTableIfExists(
  client: DynamoDBClient,
  tableName: string,
  signal?: AbortSignal,
): Promise<void> {
  let table = await describeTable(client, tableName, signal);
  if (table === undefined) return;
  if (table.TableStatus === 'DELETING') {
    await waitForTable(client, tableName, false, signal);
    return;
  }
  if (table.TableStatus !== 'ACTIVE') {
    await waitForTable(client, tableName, true, signal);
    table = await describeTable(client, tableName, signal);
    if (table === undefined) return;
  }
  try {
    await client.send(new DeleteTableCommand({ TableName: tableName }), requestOptions(signal));
  } catch (error) {
    if (!isNamedError(error, 'ResourceNotFoundException')) throw error;
  }
  await waitForTable(client, tableName, false, signal);
}

async function clearTableItems(
  client: DynamoDBClient,
  tableNames: string[],
  signal?: AbortSignal,
): Promise<void> {
  using keys = new TemporaryValueStore<DynamoDBItemKey>();

  // Collect every key before deleting anything so a failed scan leaves existing data intact.
  for (const tableName of tableNames) {
    throwIfAborted(signal);
    let table = await describeTable(client, tableName, signal);
    if (table === undefined) continue;
    if (table.TableStatus === 'DELETING') {
      await waitForTable(client, tableName, false, signal);
      continue;
    }
    if (table.TableStatus !== 'ACTIVE') {
      await waitForTable(client, tableName, true, signal);
      table = await describeTable(client, tableName, signal);
      if (table === undefined) throw new SyncError('DynamoDB table disappeared during overwrite: ' + tableName);
    }
    assertTableSchema(table, tableName);

    let startKey: Record<string, AttributeValue> | undefined;
    const seenCursors = new Set<string>();
    for (;;) {
      throwIfAborted(signal);
      const response = await client.send(new ScanCommand({
        TableName: tableName,
        ConsistentRead: true,
        ProjectionExpression: '#partition, #sort',
        ExpressionAttributeNames: { '#partition': PARTITION_KEY, '#sort': SORT_KEY },
        ...(startKey === undefined ? {} : { ExclusiveStartKey: startKey }),
      }), requestOptions(signal));
      const items = response.Items ?? [];
      if (response.Count !== undefined && response.Count !== items.length) {
        throw new SyncError('DynamoDB scan returned an incomplete page for ' + tableName);
      }
      for (const item of items) {
        throwIfAborted(signal);
        const partition = item[PARTITION_KEY]?.S;
        const sort = item[SORT_KEY]?.N;
        if (typeof partition !== 'string' || partition.length === 0 || typeof sort !== 'string' || sort.length === 0) {
          throw new SyncError('DynamoDB scan returned an invalid primary key for ' + tableName);
        }
        keys.set(JSON.stringify([tableName, partition, sort]), {
          tableName, key: { [PARTITION_KEY]: { S: partition }, [SORT_KEY]: { N: sort } },
        });
      }
      const next = response.LastEvaluatedKey;
      if (next === undefined || Object.keys(next).length === 0) break;
      const token = JSON.stringify(Object.keys(next).sort().map((name) => [name, next[name]]));
      if (seenCursors.has(token)) throw new SyncError('DynamoDB scan repeated a cursor for ' + tableName);
      seenCursors.add(token);
      startKey = next;
    }
  }

  let batchTable: string | undefined;
  let batch: WriteRequest[] = [];
  const flush = async (): Promise<void> => {
    if (batchTable !== undefined && batch.length > 0) await writeBatch(client, batchTable, batch, signal);
    batch = [];
  };
  for (const entry of keys) {
    throwIfAborted(signal);
    if (entry.tableName !== batchTable || batch.length >= MAX_BATCH_ITEMS) await flush();
    batchTable = entry.tableName;
    batch.push({ DeleteRequest: { Key: entry.key } });
  }
  await flush();
}

async function waitForTable(
  client: DynamoDBClient,
  tableName: string,
  shouldExist: boolean,
  signal?: AbortSignal,
): Promise<void> {
  const deadline = Date.now() + 60_000;
  let delayMs = 100;
  while (Date.now() < deadline) {
    throwIfAborted(signal);
    const table = await describeTable(client, tableName, signal);
    if (shouldExist && table?.TableStatus === 'ACTIVE') return;
    if (!shouldExist && table === undefined) return;
    await abortableDelay(delayMs, signal);
    delayMs = Math.min(delayMs * 2, 1000);
  }
  throw new SyncError(
    'Timed out waiting for DynamoDB table ' + tableName + (shouldExist ? ' to become active' : ' to be deleted'),
  );
}

async function describeTable(
  client: DynamoDBClient,
  tableName: string,
  signal?: AbortSignal,
): Promise<TableDescription | undefined> {
  try {
    const response = await client.send(
      new DescribeTableCommand({ TableName: tableName }),
      requestOptions(signal),
    );
    return response.Table;
  } catch (error) {
    if (isNamedError(error, 'ResourceNotFoundException')) return undefined;
    throw error;
  }
}

function assertTableSchema(table: TableDescription, tableName: string): void {
  const keys = table.KeySchema ?? [];
  const partition = keys.find((key) => key.KeyType === 'HASH')?.AttributeName;
  const sort = keys.find((key) => key.KeyType === 'RANGE')?.AttributeName;
  const types = new Map((table.AttributeDefinitions ?? []).map((definition) => [
    definition.AttributeName,
    definition.AttributeType,
  ]));
  if (partition !== PARTITION_KEY || sort !== SORT_KEY
    || types.get(PARTITION_KEY) !== 'S' || types.get(SORT_KEY) !== 'N') {
    throw new ConfigurationError(
      'Existing DynamoDB table ' + tableName + ' must use a string ' + PARTITION_KEY
      + ' partition key and a numeric ' + SORT_KEY + ' sort key',
    );
  }
  for (const [name, expected] of [['_airbyte_emitted_at', 'N'], ['_airbyte_data', 'M']] as const) {
    const indexedType = types.get(name);
    if (indexedType !== undefined && indexedType !== expected) {
      throw new ConfigurationError(`DynamoDB table ${tableName} indexes ${name} with an incompatible type`);
    }
  }
}

function createRecordItem(data: JsonObject, emittedAtValue: number | undefined, syncTime: number): Record<string, AttributeValue> {
  const emittedAt = emittedAtValue ?? Date.now();
  const item: Record<string, AttributeValue> = {
    [PARTITION_KEY]: { S: randomUUID() },
    _airbyte_emitted_at: { N: dynamoNumber(emittedAt) },
    _airbyte_data: { M: jsonObjectToAttributes(data, 1) },
    [SORT_KEY]: { N: dynamoNumber(syncTime) },
  };
  const size = dynamoItemBytes(item);
  if (size > MAX_ITEM_BYTES) {
    throw new SyncError('DynamoDB record exceeds the 400 KiB item size limit');
  }
  return item;
}

function assertLocalIndexSize(item: Record<string, AttributeValue>, table: TableDescription, tableName: string): void {
  let size = dynamoItemBytes(item);
  for (const index of table.LocalSecondaryIndexes ?? []) {
    const indexKeys = (index.KeySchema ?? []).map((key) => key.AttributeName);
    if (indexKeys.length === 0 || indexKeys.some((key) => key === undefined)) {
      throw new ConfigurationError(`DynamoDB table ${tableName} has an incomplete local index definition`);
    }
    if (indexKeys.some((key) => !Object.hasOwn(item, key!))) continue;
    const projection = index.Projection;
    if (projection?.ProjectionType === 'ALL') size += dynamoItemBytes(item);
    else if (projection?.ProjectionType === 'KEYS_ONLY' || projection?.ProjectionType === 'INCLUDE') {
      const names = new Set([
        PARTITION_KEY, SORT_KEY, ...indexKeys as string[], ...(projection.NonKeyAttributes ?? []),
      ]);
      const projected = Object.fromEntries([...names].flatMap((name) => (
        Object.hasOwn(item, name) ? [[name, item[name]!]] : []
      )));
      size += dynamoItemBytes(projected);
    } else throw new ConfigurationError(`DynamoDB table ${tableName} has an incomplete local index projection`);
    if (size > MAX_ITEM_BYTES) {
      throw new SyncError(`DynamoDB record and local index entries exceed the 400 KiB limit for ${tableName}`);
    }
  }
}

function dynamoItemBytes(item: Record<string, AttributeValue>): number {
  let size = 0;
  for (const [name, value] of Object.entries(item)) {
    size += Buffer.byteLength(name, 'utf8') + dynamoAttributeBytes(value);
  }
  return size;
}

function dynamoAttributeBytes(value: AttributeValue): number {
  if (value.S !== undefined) return Buffer.byteLength(value.S, 'utf8');
  if (value.N !== undefined) {
    const coefficient = value.N.split(/[eE]/u)[0]!.replace(/[^0-9]/gu, '').replace(/^0+|0+$/gu, '');
    // DynamoDB's number size is approximate. Allow an extra byte for the sign and encoding.
    return Math.ceil(Math.max(1, coefficient.length) / 2) + 2;
  }
  if (value.BOOL !== undefined || value.NULL !== undefined) return 1;
  if (value.L !== undefined) return 3 + value.L.length + value.L.reduce((sum, child) => sum + dynamoAttributeBytes(child), 0);
  if (value.M !== undefined) return 3 + Object.keys(value.M).length + dynamoItemBytes(value.M);
  throw new SyncError('DynamoDB record contains an unsupported attribute type');
}

function jsonObjectToAttributes(value: JsonObject, depth: number): Record<string, AttributeValue> {
  if (depth >= MAX_ATTRIBUTE_DEPTH) throw new SyncError('DynamoDB records exceed the 32-level attribute nesting limit');
  const entries: Array<[string, AttributeValue]> = [];
  for (const [key, child] of Object.entries(value)) {
    const bytes = Buffer.byteLength(key, 'utf8');
    if (bytes === 0 || bytes > MAX_ATTRIBUTE_NAME_BYTES) {
      throw new SyncError('DynamoDB attribute names must contain 1 to 65535 UTF-8 bytes');
    }
    entries.push([key, jsonValueToAttribute(child, depth + 1)]);
  }
  return Object.fromEntries(entries);
}

function jsonValueToAttribute(value: JsonValue, depth: number): AttributeValue {
  if (value === null) return { NULL: true };
  if (typeof value === 'string') return { S: value };
  if (typeof value === 'boolean') return { BOOL: value };
  if (typeof value === 'number') return { N: dynamoNumber(value) };
  if (Array.isArray(value)) {
    if (depth >= MAX_ATTRIBUTE_DEPTH) throw new SyncError('DynamoDB records exceed the 32-level attribute nesting limit');
    return { L: value.map((child) => jsonValueToAttribute(child, depth + 1)) };
  }
  return { M: jsonObjectToAttributes(value, depth) };
}

function dynamoNumber(value: number): string {
  const magnitude = Math.abs(value);
  if (!Number.isFinite(value) || (magnitude !== 0 && (magnitude < 1e-130 || magnitude >= 1e126))) {
    throw new SyncError('DynamoDB numbers must be finite and within the supported numeric range');
  }
  return String(value);
}

async function writeBatch(
  client: DynamoDBClient,
  tableName: string,
  requests: WriteRequest[],
  signal?: AbortSignal,
): Promise<void> {
  let pending = requests;
  let retryCount = 0;
  while (pending.length > 0) {
    throwIfAborted(signal);
    const response = await client.send(new BatchWriteItemCommand({
      RequestItems: { [tableName]: pending },
    }), requestOptions(signal));
    pending = response.UnprocessedItems?.[tableName] ?? [];
    if (pending.length === 0) return;
    if (retryCount >= MAX_UNPROCESSED_RETRIES) {
      throw new SyncError(
        'DynamoDB left ' + pending.length + ' write requests unprocessed after '
        + MAX_UNPROCESSED_RETRIES + ' retries',
      );
    }
    const backoffMs = Math.min(100 * (2 ** retryCount), 5000);
    await abortableDelay(Math.floor(Math.random() * backoffMs) + 1, signal);
    retryCount += 1;
  }
}

function descriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function requiredString(value: JsonValue | undefined, fieldName: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError('Configuration field ' + fieldName + ' must be a non-empty string');
  }
  return value;
}

function optionalString(value: JsonValue | undefined, fieldName: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') {
    throw new ConfigurationError('Configuration field ' + fieldName + ' must be a string');
  }
  return value.length === 0 ? undefined : value;
}

function isNamedError(error: unknown, name: string): boolean {
  return error !== null && typeof error === 'object' && (error as { name?: unknown }).name === name;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}

function requestOptions(signal?: AbortSignal): { abortSignal?: AbortSignal } {
  return signal === undefined ? {} : { abortSignal: signal };
}

async function abortableDelay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(abortReason(signal as AbortSignal));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
  throwIfAborted(signal);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Operation aborted');
}

