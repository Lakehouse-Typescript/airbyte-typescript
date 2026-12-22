import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import { EJSON } from 'bson';
import { MongoClient, Timestamp } from 'mongodb';
import type {
  ChangeStreamOptions,
  ClientSession,
  Collection,
  Document,
  MongoClientOptions,
} from 'mongodb';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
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

interface MongoClientSettings {
  connectionString: string;
  connectionTimeoutMs: number;
}

interface MongoConfiguration extends MongoClientSettings {
  databases: string[];
  collectionNames?: string[];
  sampleSize: number;
  fetchSize: number;
  checkpointInterval: number;
  maxEventsPerSync: number;
  maxAwaitTimeMs: number;
}

interface MongoDestinationConfiguration extends MongoClientSettings {
  database: string;
  collectionPrefix: string;
  writeBatchSize: number;
}

interface MongoDestinationStream {
  configured: ConfiguredAirbyteStream;
  database: string;
  collectionName: string;
  stagingCollectionName?: string;
  pending: Document[];
}

interface MongoRelation {
  database: string;
  collection: string;
}

interface MongoStreamState {
  phase?: 'snapshot' | 'cdc';
  startAtOperationTime?: string;
  snapshotCursor?: string;
  resumeToken?: string;
  resumeMode?: 'resumeAfter' | 'startAfter';
}

interface MongoChangeEvent extends Document {
  _id?: Document;
  operationType?: string;
  fullDocument?: Document | null;
  documentKey?: Document;
  clusterTime?: Timestamp;
}

const CDC_SCHEMA: Record<string, JsonObject> = {
  _ab_cdc_updated_at: { type: 'string', format: 'date-time' },
  _ab_cdc_deleted_at: { type: ['string', 'null'], format: 'date-time' },
  _ab_cdc_cursor: { type: 'string' },
};

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['connection_string'],
    additionalProperties: false,
    properties: {
      connection_string: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'MongoDB connection string, including authentication and TLS options when required.',
      },
      database: { type: 'string', minLength: 1, description: 'Database to read. Defaults to the database in the connection string.' },
      databases: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        minItems: 1,
        uniqueItems: true,
        description: 'Databases to read when the source spans more than one database.',
      },
      collection_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Collections to read. Use database.collection when several databases are selected.',
      },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      sample_size: { type: 'integer', minimum: 1, default: 1000, description: 'Maximum documents sampled per collection for schema discovery.' },
      fetch_size: { type: 'integer', minimum: 1, default: 500 },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
      max_events_per_sync: { type: 'integer', minimum: 1, default: 10000, description: 'Maximum change-stream events read per incremental sync.' },
      max_await_time_ms: { type: 'integer', minimum: 1, default: 1000, description: 'Wait time for the change stream when the oplog has no new events.' },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['connection_string'],
    additionalProperties: false,
    properties: {
      connection_string: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'MongoDB connection string, including authentication and TLS options when required.',
      },
      database: { type: 'string', minLength: 1, description: 'Default database for streams without a namespace. Defaults to the database in the connection string.' },
      collection_prefix: { type: 'string', default: '', description: 'Prefix added to each stream collection name.' },
      connection_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class MongoDbSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MongoClient | undefined;
    try {
      const settings = parseMongoConfiguration(config);
      client = createMongoClient(settings);
      await client.connect();
      selectRelations(config, await listRelations(client, settings, signal));
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'MongoDB source connection could not be established',
      };
    } finally {
      await client?.close().catch(() => undefined);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseMongoConfiguration(config);
    const client = createMongoClient(settings);
    await client.connect();
    try {
      const relations = selectRelations(config, await listRelations(client, settings, signal));
      const streams: AirbyteStream[] = [];
      for (const relation of relations) {
        throwIfAborted(signal);
        const collection = client.db(relation.database).collection(relation.collection);
        const sample = await collection.find({}, { sort: { _id: 1 }, limit: settings.sampleSize }).toArray();
        const properties = schemaPropertiesForDocuments(sample);
        for (const reservedName of Object.keys(CDC_SCHEMA)) {
          if (Object.hasOwn(properties, reservedName)) {
            throw new ConfigurationError(`MongoDB collection ${relation.database}.${relation.collection} uses reserved field ${reservedName}`);
          }
        }
        if (!Object.hasOwn(properties, '_id')) properties._id = {};
        Object.assign(properties, structuredClone(CDC_SCHEMA));
        streams.push({
          name: relation.collection,
          namespace: relation.database,
          json_schema: {
            type: 'object',
            properties,
            additionalProperties: true,
          },
          supported_sync_modes: ['full_refresh', 'incremental'],
          source_defined_cursor: true,
          default_cursor_field: [],
          source_defined_primary_key: [['_id']],
          is_resumable: true,
        });
      }
      return { streams };
    } finally {
      await client.close();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseMongoConfiguration(config);
    const client = createMongoClient(settings);
    await client.connect();
    const stateManager = new ConnectorStateManager(state ?? []);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const relation = configuredRelation(configured, settings);
        if (settings.collectionNames !== undefined
          && !settings.collectionNames.includes(relation.collection)
          && !settings.collectionNames.includes(`${relation.database}.${relation.collection}`)) {
          throw new ConfigurationError(`MongoDB stream ${relation.database}.${relation.collection} is outside collection_names`);
        }
        const collection = client.db(relation.database).collection(relation.collection);
        let streamState = configured.sync_mode === 'incremental'
          ? readMongoStreamState(stateManager.getStreamState(relation.collection, relation.database), relation)
          : {};

        if (configured.sync_mode === 'incremental' && streamState.phase !== 'cdc') {
          await validateChangeStreamDeployment(client, signal);
          if (streamState.startAtOperationTime === undefined) {
            const operationTime = await currentOperationTime(client, signal);
            streamState = {
              phase: 'snapshot',
              startAtOperationTime: serializeBson(operationTime),
            };
            stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(streamState));
            yield mongoStreamStateEnvelope(stateManager, relation, streamState, 0);
          }
          yield* readMongoSnapshot(
            collection,
            relation,
            configured,
            stateManager,
            streamState,
            settings,
            true,
            signal,
          );
          const startAtOperationTime = streamState.startAtOperationTime;
          if (startAtOperationTime === undefined) {
            throw new ConfigurationError(`MongoDB snapshot state for ${relation.database}.${relation.collection} is missing its start time`);
          }
          streamState = { phase: 'cdc', startAtOperationTime };
          stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(streamState));
          yield mongoStreamStateEnvelope(stateManager, relation, streamState, 0);
        } else if (configured.sync_mode === 'full_refresh') {
          const saved = readMongoStreamState(stateManager.getStreamState(relation.collection, relation.database), relation);
          const snapshotState = saved.phase === 'snapshot' && saved.startAtOperationTime === undefined ? saved : {};
          yield* readMongoSnapshot(
            collection,
            relation,
            configured,
            stateManager,
            snapshotState,
            settings,
            false,
            signal,
          );
        }

        if (configured.sync_mode === 'incremental') {
          yield* readMongoChanges(
            collection,
            relation,
            configured,
            stateManager,
            streamState,
            settings,
            signal,
          );
        }
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('MongoDB source sync could not complete', { cause: error });
    } finally {
      await client.close().catch(() => undefined);
    }
  }
}

export class MongoDbDestination implements AirbyteDestination {
  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let client: MongoClient | undefined;
    try {
      const settings = parseMongoDestinationConfiguration(config);
      client = createMongoClient(settings);
      await client.connect();
      await client.db(settings.database).command({ ping: 1 });
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'MongoDB destination connection could not be established',
      };
    } finally {
      await client?.close().catch(() => undefined);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseMongoDestinationConfiguration(config);
    const client = createMongoClient(settings);
    await client.connect();
    try {
      const streams = buildMongoDestinationStreams(catalog, settings);
      for (const stream of streams) {
        throwIfAborted(signal);
        await client.db(stream.database).collection(stream.collectionName).deleteMany({});
      }
    } finally {
      await client.close();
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
    const settings = parseMongoDestinationConfiguration(config);
    const client = createMongoClient(settings);
    await client.connect();
    let streams: MongoDestinationStream[] = [];
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    let overwriteCommitted = false;
    const flush = async (stream?: MongoDestinationStream): Promise<void> => {
      for (const target of stream === undefined ? streams : [stream]) {
        throwIfAborted(signal);
        if (target.pending.length === 0) continue;
        const records = target.pending.splice(0, target.pending.length);
        const writeCollection = target.stagingCollectionName ?? target.collectionName;
        await client.db(target.database).collection(writeCollection).insertMany(records, { ordered: false });
      }
    };

    try {
      streams = buildMongoDestinationStreams(catalog, settings);
      const byStream = new Map(streams.map((stream) => [
        mongoDestinationStreamKey(stream.configured.stream.name, stream.configured.stream.namespace),
        stream,
      ]));
      const hasOverwrite = streams.some((stream) => stream.configured.destination_sync_mode === 'overwrite');
      for (const stream of streams) {
        throwIfAborted(signal);
        if (stream.configured.destination_sync_mode !== 'overwrite') continue;
        const stagingName = `_airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
        await client.db(stream.database).createCollection(stagingName);
        stream.stagingCollectionName = stagingName;
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const stream = byStream.get(mongoDestinationStreamKey(message.record.stream, message.record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(`MongoDB destination received unconfigured stream ${message.record.stream}`);
          }
          const data = projectAirbyteRecordData(message.record.data, stream.configured.stream.json_schema);
          stream.pending.push({
            _id: randomUUID(),
            _airbyte_emitted_at: mongoEmittedAtTimestamp(message.record.emitted_at),
            _airbyte_data: data,
          });
          if (stream.pending.length >= settings.writeBatchSize) await flush(stream);
          continue;
        }
        if (message.type === 'STATE') {
          await flush();
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
          continue;
        }
        await onMessage?.(message);
      }

      await flush();
      for (const stream of streams) {
        const stagingName = stream.stagingCollectionName;
        if (stagingName === undefined) continue;
        await client.db(stream.database).collection(stagingName).rename(stream.collectionName, { dropTarget: true });
        delete stream.stagingCollectionName;
      }
      overwriteCommitted = true;
      for (const state of deferredStates) yield state;
    } finally {
      if (!overwriteCommitted) {
        for (const stream of streams) {
          const stagingName = stream.stagingCollectionName;
          if (stagingName === undefined) continue;
          await client.db(stream.database).collection(stagingName).drop().catch(() => undefined);
        }
      }
      await client.close();
    }
  }
}

async function* readMongoSnapshot(
  collection: Collection,
  relation: MongoRelation,
  configured: ConfiguredAirbyteStream,
  stateManager: ConnectorStateManager,
  state: MongoStreamState,
  settings: MongoConfiguration,
  incremental: boolean,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const startingCursor = state.snapshotCursor;
  const lastId = startingCursor === undefined ? undefined : deserializeBson(startingCursor, 'MongoDB snapshot cursor');
  // Expression comparisons follow BSON sort order across different _id types.
  const filter: Document = lastId === undefined ? {} : { $expr: { $gt: ['$_id', { $literal: lastId }] } };
  const cursor = collection.find(filter, { sort: { _id: 1 }, batchSize: settings.fetchSize });
  const abortCursor = (): void => { void cursor.close().catch(() => undefined); };
  signal?.addEventListener('abort', abortCursor, { once: true });
  let latestId = lastId;
  let recordsSinceCheckpoint = 0;
  let latestSnapshotState: MongoStreamState = { ...state };
  const snapshotTime = new Date().toISOString();
  try {
    for await (const document of cursor) {
      throwIfAborted(signal);
      if (!Object.hasOwn(document, '_id')) {
        throw new ConfigurationError(`MongoDB document in ${relation.database}.${relation.collection} is missing _id`);
      }
      latestId = document._id;
      const data = mongoDocumentToJson(document);
      if (incremental) {
        addCdcMetadata(data, {
          cursor: latestSnapshotState.startAtOperationTime ?? '',
          updatedAt: snapshotTime,
          deleted: false,
        }, relation);
      }
      yield mongoRecordEnvelope(relation, configured, data);
      recordsSinceCheckpoint += 1;
      if (recordsSinceCheckpoint >= settings.checkpointInterval) {
        latestSnapshotState = incremental
          ? {
            phase: 'snapshot',
            ...(state.startAtOperationTime === undefined ? {} : { startAtOperationTime: state.startAtOperationTime }),
            snapshotCursor: serializeBson(latestId),
          }
          : { phase: 'snapshot', snapshotCursor: serializeBson(latestId) };
        stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(latestSnapshotState));
        yield mongoStreamStateEnvelope(stateManager, relation, latestSnapshotState, recordsSinceCheckpoint);
        recordsSinceCheckpoint = 0;
      }
    }
  } finally {
    signal?.removeEventListener('abort', abortCursor);
    await cursor.close().catch(() => undefined);
  }

  if (incremental) {
    latestSnapshotState = {
      phase: 'snapshot',
      ...(state.startAtOperationTime === undefined ? {} : { startAtOperationTime: state.startAtOperationTime }),
      ...(latestId === undefined ? {} : { snapshotCursor: serializeBson(latestId) }),
    };
  } else {
    latestSnapshotState = {
      phase: 'snapshot',
      ...(latestId === undefined ? {} : { snapshotCursor: serializeBson(latestId) }),
    };
  }
  stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(latestSnapshotState));
  yield mongoStreamStateEnvelope(stateManager, relation, latestSnapshotState, recordsSinceCheckpoint);
}

async function* readMongoChanges(
  collection: Collection,
  relation: MongoRelation,
  configured: ConfiguredAirbyteStream,
  stateManager: ConnectorStateManager,
  initialState: MongoStreamState,
  settings: MongoConfiguration,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const state: MongoStreamState = { ...initialState, phase: 'cdc' };
  const changeOptions: ChangeStreamOptions = {
    fullDocument: 'updateLookup',
    maxAwaitTimeMS: settings.maxAwaitTimeMs,
    batchSize: settings.fetchSize,
  };
  if (state.resumeToken !== undefined) {
    const token = deserializeBson(state.resumeToken, 'MongoDB change stream resume token') as Document;
    if (state.resumeMode === 'startAfter') changeOptions.startAfter = token;
    else changeOptions.resumeAfter = token;
  } else if (state.startAtOperationTime !== undefined) {
    changeOptions.startAtOperationTime = deserializeBson(state.startAtOperationTime, 'MongoDB change stream start time') as Timestamp;
  } else {
    throw new ConfigurationError(`MongoDB incremental state for ${relation.database}.${relation.collection} is missing its change stream start point`);
  }

  const changeStream = collection.watch([], changeOptions);
  const abortStream = (): void => { void changeStream.close().catch(() => undefined); };
  signal?.addEventListener('abort', abortStream, { once: true });
  const previousState = JSON.stringify(toJsonStreamState(state));
  let recordsSinceCheckpoint = 0;
  let eventsSinceCheckpoint = 0;
  let emittedCheckpoint = false;
  let invalidateSeen = false;
  try {
    for (let index = 0; index < settings.maxEventsPerSync; index += 1) {
      throwIfAborted(signal);
      const change = await changeStream.tryNext() as MongoChangeEvent | null;
      if (change === null) break;
      const resumeToken = change._id;
      if (!resumeToken) throw new ConfigurationError('MongoDB change event did not include a resume token');
      state.resumeToken = serializeBson(resumeToken);
      state.resumeMode = change.operationType === 'invalidate' ? 'startAfter' : 'resumeAfter';
      invalidateSeen = change.operationType === 'invalidate';
      const record = mongoChangeRecord(change, relation);
      if (record !== undefined) {
        yield mongoRecordEnvelope(relation, configured, record);
        recordsSinceCheckpoint += 1;
      }
      eventsSinceCheckpoint += 1;
      if (eventsSinceCheckpoint >= settings.checkpointInterval) {
        stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(state));
        yield mongoStreamStateEnvelope(stateManager, relation, state, recordsSinceCheckpoint);
        recordsSinceCheckpoint = 0;
        eventsSinceCheckpoint = 0;
        emittedCheckpoint = true;
      }
      if (invalidateSeen) break;
    }

    const postBatchToken = changeStream.resumeToken;
    if (postBatchToken !== undefined && postBatchToken !== null) {
      state.resumeToken = serializeBson(postBatchToken);
      if (!invalidateSeen) state.resumeMode = 'resumeAfter';
    }
  } finally {
    signal?.removeEventListener('abort', abortStream);
    await changeStream.close().catch(() => undefined);
  }

  const finalState = toJsonStreamState(state);
  if (!emittedCheckpoint || JSON.stringify(finalState) !== previousState || recordsSinceCheckpoint > 0) {
    stateManager.setStreamState(relation.collection, relation.database, finalState);
    yield mongoStreamStateEnvelope(stateManager, relation, state, recordsSinceCheckpoint);
  }
}

function mongoChangeRecord(change: MongoChangeEvent, relation: MongoRelation): JsonObject | undefined {
  const operationType = change.operationType;
  if (operationType !== 'insert' && operationType !== 'update' && operationType !== 'replace' && operationType !== 'delete') {
    return undefined;
  }
  const deleted = operationType === 'delete' || change.fullDocument === null;
  const document = change.fullDocument ?? (isObject(change.documentKey) && Object.hasOwn(change.documentKey, '_id')
    ? { _id: change.documentKey._id }
    : undefined);
  if (!isObject(document)) {
    throw new ConfigurationError(`MongoDB ${operationType} event for ${relation.database}.${relation.collection} did not include a document key`);
  }
  const data = mongoDocumentToJson(document);
  if (data._id === undefined && isObject(change.documentKey) && Object.hasOwn(change.documentKey, '_id')) {
    data._id = mongoValueToJson(change.documentKey._id);
  }
  if (data._id === undefined) {
    throw new ConfigurationError(`MongoDB ${operationType} event for ${relation.database}.${relation.collection} did not include _id`);
  }
  const token = change._id;
  if (token === undefined) throw new ConfigurationError('MongoDB change event did not include a resume token');
  addCdcMetadata(data, {
    cursor: serializeBson(token),
    updatedAt: mongoTimestamp(change.clusterTime),
    deleted,
  }, relation);
  return data;
}

function addCdcMetadata(
  data: JsonObject,
  metadata: { cursor: string; updatedAt: string; deleted: boolean },
  relation: MongoRelation,
): void {
  for (const field of Object.keys(CDC_SCHEMA)) {
    if (Object.hasOwn(data, field)) {
      throw new ConfigurationError(`MongoDB collection ${relation.database}.${relation.collection} uses reserved CDC field ${field}`);
    }
  }
  data._ab_cdc_updated_at = metadata.updatedAt;
  data._ab_cdc_deleted_at = metadata.deleted ? metadata.updatedAt : null;
  data._ab_cdc_cursor = metadata.cursor;
}

function mongoRecordEnvelope(
  relation: MongoRelation,
  configured: ConfiguredAirbyteStream,
  data: JsonObject,
): AirbyteMessage {
  return {
    type: 'RECORD',
    record: {
      stream: configured.stream.name,
      namespace: relation.database,
      data,
      emitted_at: Date.now(),
    },
  };
}

function mongoStreamStateEnvelope(
  stateManager: ConnectorStateManager,
  relation: MongoRelation,
  state: MongoStreamState,
  recordCount: number,
): AirbyteMessage {
  stateManager.setStreamState(relation.collection, relation.database, toJsonStreamState(state));
  const message = stateManager.createStreamStateMessage(relation.collection, relation.database);
  if (message.type !== 'STATE' || message.state === undefined) {
    throw new ConfigurationError('MongoDB source could not create a stream checkpoint');
  }
  return {
    ...message,
    state: {
      ...message.state,
      sourceStats: { recordCount },
    },
  };
}

async function listRelations(
  client: MongoClient,
  settings: MongoConfiguration,
  signal?: AbortSignal,
): Promise<MongoRelation[]> {
  const relations: MongoRelation[] = [];
  for (const database of settings.databases) {
    throwIfAborted(signal);
    const names = await client.db(database).listCollections({}, { nameOnly: true }).toArray();
    for (const item of names) {
      if (typeof item.name !== 'string' || item.type === 'view') continue;
      relations.push({ database, collection: item.name });
    }
  }
  return relations;
}

function selectRelations(config: JsonObject, relations: MongoRelation[]): MongoRelation[] {
  const requested = stringArray(config.collection_names, 'collection_names');
  if (requested === undefined) return relations;
  const selected: MongoRelation[] = [];
  const used = new Set<string>();
  for (const name of requested) {
    const matches = name.includes('.')
      ? relations.filter((relation) => `${relation.database}.${relation.collection}` === name)
      : relations.filter((relation) => relation.collection === name);
    if (matches.length === 0) throw new ConfigurationError(`MongoDB collection ${name} was not found`);
    if (matches.length > 1) throw new ConfigurationError(`MongoDB collection ${name} is ambiguous; use database.collection`);
    const relation = matches[0] as MongoRelation;
    const key = relationKey(relation.database, relation.collection);
    if (used.has(key)) throw new ConfigurationError(`MongoDB collection ${name} is listed more than once`);
    used.add(key);
    selected.push(relation);
  }
  return selected;
}

function configuredRelation(configured: ConfiguredAirbyteStream, settings: MongoConfiguration): MongoRelation {
  const database = configured.stream.namespace ?? (settings.databases.length === 1 ? settings.databases[0] : undefined);
  if (!database) {
    throw new ConfigurationError(`MongoDB stream ${configured.stream.name} must include its database namespace`);
  }
  if (!settings.databases.includes(database)) {
    throw new ConfigurationError(`MongoDB stream ${database}.${configured.stream.name} is outside the configured databases`);
  }
  return { database, collection: configured.stream.name };
}

function schemaPropertiesForDocuments(documents: Document[]): Record<string, JsonObject> {
  const properties: Record<string, JsonObject> = Object.create(null) as Record<string, JsonObject>;
  const names = new Set(documents.flatMap((document) => Object.keys(document)));
  for (const name of names) {
    properties[name] = inferMongoSchema(documents.map((document) => (
      Object.hasOwn(document, name) ? document[name] : null
    )));
  }
  return properties;
}

function inferMongoSchema(values: unknown[]): JsonObject {
  if (values.length === 0) return {};
  const nonNull = values.filter((value) => value !== null && value !== undefined);
  if (nonNull.length === 0) return { type: 'null' };
  const hasNull = nonNull.length !== values.length;
  if (nonNull.every(isPlainDocument)) {
    const documents = nonNull as Document[];
    const names = new Set(documents.flatMap((document) => Object.keys(document)));
    const properties: Record<string, JsonObject> = Object.create(null) as Record<string, JsonObject>;
    for (const name of names) {
      properties[name] = inferMongoSchema(documents.map((document) => (
        Object.hasOwn(document, name) ? document[name] : null
      )));
    }
    return {
      type: hasNull ? ['object', 'null'] : 'object',
      properties,
      additionalProperties: true,
    };
  }
  if (nonNull.every(Array.isArray)) {
    return {
      type: hasNull ? ['array', 'null'] : 'array',
      items: inferMongoSchema((nonNull as unknown[][]).flat()),
    };
  }

  const schemas = nonNull.map(mongoAtomicSchema);
  const types = [...new Set(schemas.flatMap((schema) => (
    Array.isArray(schema.type)
      ? schema.type.filter((type): type is string => typeof type === 'string' && type !== 'null')
      : typeof schema.type === 'string' ? [schema.type] : []
  )))];
  if (hasNull) types.push('null');
  const result: JsonObject = {
    ...(types.length === 0 ? {} : { type: types.length === 1 ? types[0] as string : types }),
  };
  const formats = [...new Set(schemas.map((schema) => schema.format).filter((format): format is string => typeof format === 'string'))];
  if (formats.length === 1) result.format = formats[0] as string;
  const bsonTypes = [...new Set(schemas.map((schema) => schema['x-mongodb-bson-type']).filter((type): type is string => typeof type === 'string'))];
  if (bsonTypes.length === 1) result['x-mongodb-bson-type'] = bsonTypes[0] as string;
  const encodings = [...new Set(schemas.map((schema) => schema.contentEncoding).filter((encoding): encoding is string => typeof encoding === 'string'))];
  if (encodings.length === 1) result.contentEncoding = encodings[0] as string;
  return result;
}

function mongoAtomicSchema(value: unknown): JsonObject {
  if (value instanceof Date) return { type: 'string', format: 'date-time', 'x-mongodb-bson-type': 'Date' };
  if (Buffer.isBuffer(value)) return { type: 'string', contentEncoding: 'base64', 'x-mongodb-bson-type': 'Binary' };
  if (Array.isArray(value)) return { type: 'array', items: inferMongoSchema(value) };
  if (typeof value === 'string') return { type: 'string' };
  if (typeof value === 'boolean') return { type: 'boolean' };
  if (typeof value === 'number') return { type: Number.isInteger(value) ? 'integer' : 'number' };
  if (value === null || value === undefined) return { type: 'null' };

  const object = value as Record<string, unknown>;
  const bsonType = typeof object._bsontype === 'string' ? object._bsontype : undefined;
  if (bsonType === 'ObjectId' || bsonType === 'ObjectID') {
    return { type: 'string', format: 'objectid', 'x-mongodb-bson-type': 'ObjectId' };
  }
  if (bsonType === 'Long' || bsonType === 'Int64') {
    return { type: ['integer', 'string'], 'x-mongodb-bson-type': 'Long' };
  }
  if (bsonType === 'Decimal128') {
    return { type: ['number', 'string'], 'x-mongodb-bson-type': 'Decimal128' };
  }
  if (bsonType === 'Int32') return { type: 'integer', 'x-mongodb-bson-type': 'Int32' };
  if (bsonType === 'Double') return { type: 'number', 'x-mongodb-bson-type': 'Double' };
  if (bsonType === 'Binary') return { type: 'string', contentEncoding: 'base64', 'x-mongodb-bson-type': 'Binary' };
  if (bsonType === 'Timestamp') return { type: 'string', 'x-mongodb-bson-type': 'Timestamp' };
  if (bsonType === 'BSONRegExp') return { type: 'string', 'x-mongodb-bson-type': 'BSONRegExp' };
  if (bsonType === 'BSONSymbol' || bsonType === 'Code') return { type: 'string', 'x-mongodb-bson-type': bsonType };
  if (isPlainDocument(value)) return { type: 'object', properties: schemaPropertiesForDocuments([value as Document]) };
  return { type: 'string', 'x-mongodb-bson-type': bsonType ?? value.constructor?.name ?? 'Object' };
}

function mongoDocumentToJson(document: Document): JsonObject {
  return Object.fromEntries(Object.entries(document).map(([key, value]) => [key, mongoValueToJson(value)])) as JsonObject;
}

function mongoValueToJson(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value.toString();
  }
  if (value === undefined) return null;
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (Array.isArray(value)) return value.map((item) => mongoValueToJson(item));
  if (isObject(value)) {
    const bsonType = typeof value._bsontype === 'string' ? value._bsontype : undefined;
    if (bsonType === 'ObjectId' || bsonType === 'ObjectID') {
      const toHexString = value.toHexString;
      if (typeof toHexString === 'function') return String(toHexString.call(value));
    }
    if (bsonType === 'Long' || bsonType === 'Int64') {
      const integer = Number(String(value));
      return Number.isSafeInteger(integer) ? integer : String(value);
    }
    if (bsonType === 'Int32' || bsonType === 'Double') {
      const number = Number(value.valueOf());
      return Number.isFinite(number) ? number : null;
    }
    if (bsonType === 'Decimal128') return String(value);
    if (bsonType === 'Binary') {
      const bytes = value.value;
      if (typeof bytes === 'function') {
        const binary = bytes.call(value);
        if (Buffer.isBuffer(binary)) return binary.toString('base64');
      }
    }
    if (bsonType === 'BSONRegExp') return `/${String(value.pattern ?? '')}/${String(value.options ?? '')}`;
    if (bsonType === 'Timestamp') return String(value);
    if (bsonType === 'BSONSymbol') return String(value);
    if (bsonType === 'Code') return typeof value.code === 'string' ? value.code : String(value.code ?? '');
    if (isPlainDocument(value)) {
      return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, mongoValueToJson(item)])) as JsonObject;
    }
    return String(value);
  }
  return String(value);
}

function parseMongoConfiguration(config: JsonObject): MongoConfiguration {
  const connectionString = requiredString(config, 'connection_string');
  let databases: string[] | undefined;
  if (config.databases !== undefined) databases = stringArray(config.databases, 'databases');
  const database = optionalString(config, 'database');
  if (database !== undefined && databases !== undefined) {
    throw new ConfigurationError('Set either database or databases, not both');
  }
  if (database !== undefined) databases = [database];
  databases ??= [databaseFromConnectionString(connectionString) ?? ''];
  if (databases.length === 0 || databases.some((name) => name.length === 0)) {
    throw new ConfigurationError('Set database or databases, or include a database name in the MongoDB connection string');
  }
  if (new Set(databases).size !== databases.length) {
    throw new ConfigurationError('Configuration field databases must not contain duplicate names');
  }
  const collectionNames = stringArray(config.collection_names, 'collection_names');
  return {
    connectionString,
    databases,
    ...(collectionNames === undefined ? {} : { collectionNames }),
    connectionTimeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    sampleSize: positiveInteger(config.sample_size, 1000, 'sample_size'),
    fetchSize: positiveInteger(config.fetch_size, 500, 'fetch_size'),
    checkpointInterval: positiveInteger(config.checkpoint_interval, 1000, 'checkpoint_interval'),
    maxEventsPerSync: positiveInteger(config.max_events_per_sync, 10000, 'max_events_per_sync'),
    maxAwaitTimeMs: positiveInteger(config.max_await_time_ms, 1000, 'max_await_time_ms'),
  };
}

function parseMongoDestinationConfiguration(config: JsonObject): MongoDestinationConfiguration {
  const connectionString = requiredString(config, 'connection_string');
  const database = optionalString(config, 'database') ?? databaseFromConnectionString(connectionString);
  if (database === undefined) {
    throw new ConfigurationError('Set database or include a database name in the MongoDB connection string');
  }
  const rawPrefix = config.collection_prefix;
  if (rawPrefix !== undefined && rawPrefix !== null && typeof rawPrefix !== 'string') {
    throw new ConfigurationError('Configuration field collection_prefix must be a string');
  }
  return {
    connectionString,
    database,
    collectionPrefix: typeof rawPrefix === 'string' ? rawPrefix : '',
    connectionTimeoutMs: positiveInteger(config.connection_timeout_ms, 30000, 'connection_timeout_ms'),
    writeBatchSize: positiveInteger(config.write_batch_size, 500, 'write_batch_size'),
  };
}

function buildMongoDestinationStreams(
  catalog: ConfiguredAirbyteCatalog,
  settings: MongoDestinationConfiguration,
): MongoDestinationStream[] {
  const targets = new Set<string>();
  return catalog.streams.map((configured) => {
    if (configured.destination_sync_mode !== 'append' && configured.destination_sync_mode !== 'overwrite') {
      throw new ConfigurationError(`MongoDB destination does not support ${configured.destination_sync_mode}`);
    }
    const database = configured.stream.namespace ?? settings.database;
    const collectionName = configured.destination_object_name ?? `${settings.collectionPrefix}${configured.stream.name}`;
    validateMongoDestinationCollectionName(collectionName);
    const target = relationKey(database, collectionName);
    if (targets.has(target)) {
      throw new ConfigurationError(`Multiple streams target MongoDB collection ${database}.${collectionName}`);
    }
    targets.add(target);
    return { configured, database, collectionName, pending: [] };
  });
}

function validateMongoDestinationCollectionName(name: string): void {
  if (name.length === 0 || name.includes('\0') || name.includes('$') || name.startsWith('system.')) {
    throw new ConfigurationError(`MongoDB collection name ${name || '(empty)'} is invalid`);
  }
}

function mongoDestinationStreamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([namespace ?? null, name]);
}

function mongoEmittedAtTimestamp(emittedAt: number): Timestamp {
  if (!Number.isSafeInteger(emittedAt) || emittedAt < 0) {
    throw new ConfigurationError('MongoDB destination received an invalid record emission timestamp');
  }
  const seconds = Math.floor(emittedAt / 1000);
  if (seconds > 0xffff_ffff) {
    throw new ConfigurationError('MongoDB destination record emission timestamp is outside the BSON Timestamp range');
  }
  return new Timestamp({ t: seconds, i: emittedAt % 1000 });
}

function createMongoClient(settings: MongoClientSettings): MongoClient {
  const options: MongoClientOptions = { serverSelectionTimeoutMS: settings.connectionTimeoutMs };
  return new MongoClient(settings.connectionString, options);
}

function databaseFromConnectionString(connectionString: string): string | undefined {
  try {
    const database = decodeURIComponent(new URL(connectionString).pathname.replace(/^\//u, ''));
    return database.length > 0 ? database : undefined;
  } catch (error) {
    throw new ConfigurationError('MongoDB connection_string must be a valid MongoDB URI', { cause: error });
  }
}

function readMongoStreamState(state: JsonObject, relation: MongoRelation): MongoStreamState {
  if (state.phase === undefined) {
    return {
      ...(typeof state.start_at_operation_time === 'string' ? { startAtOperationTime: state.start_at_operation_time } : {}),
      ...(typeof state.snapshot_cursor === 'string' ? { snapshotCursor: state.snapshot_cursor } : {}),
      ...(typeof state.resume_token === 'string' ? { resumeToken: state.resume_token } : {}),
      ...(state.resume_mode === 'startAfter' ? { resumeMode: 'startAfter' as const } : {}),
    };
  }
  if (state.phase !== 'snapshot' && state.phase !== 'cdc') {
    throw new ConfigurationError(`Saved MongoDB state for ${relation.database}.${relation.collection} has an unsupported phase`);
  }
  if (state.phase === 'cdc' && typeof state.start_at_operation_time !== 'string') {
    throw new ConfigurationError(`Saved MongoDB state for ${relation.database}.${relation.collection} is missing its change stream start time`);
  }
  return {
    phase: state.phase,
    ...(typeof state.start_at_operation_time === 'string' ? { startAtOperationTime: state.start_at_operation_time } : {}),
    ...(typeof state.snapshot_cursor === 'string' ? { snapshotCursor: state.snapshot_cursor } : {}),
    ...(typeof state.resume_token === 'string' ? { resumeToken: state.resume_token } : {}),
    ...(state.resume_mode === 'startAfter' ? { resumeMode: 'startAfter' } : {}),
  };
}

function toJsonStreamState(state: MongoStreamState): JsonObject {
  return {
    connector: 'mongodb',
    version: 1,
    ...(state.phase === undefined ? {} : { phase: state.phase }),
    ...(state.startAtOperationTime === undefined ? {} : { start_at_operation_time: state.startAtOperationTime }),
    ...(state.snapshotCursor === undefined ? {} : { snapshot_cursor: state.snapshotCursor }),
    ...(state.resumeToken === undefined ? {} : { resume_token: state.resumeToken }),
    ...(state.resumeMode === undefined ? {} : { resume_mode: state.resumeMode }),
  };
}

async function validateChangeStreamDeployment(client: MongoClient, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  const hello = await client.db('admin').command({ hello: 1 });
  if (typeof hello.setName !== 'string' && hello.msg !== 'isdbgrid') {
    throw new ConfigurationError('MongoDB incremental syncs require a replica set or sharded cluster');
  }
}

async function currentOperationTime(client: MongoClient, signal?: AbortSignal): Promise<Timestamp> {
  throwIfAborted(signal);
  const session: ClientSession = client.startSession();
  try {
    await client.db('admin').command({ ping: 1 }, { session });
    if (!session.operationTime) {
      throw new ConfigurationError('MongoDB did not return an operation time for the initial snapshot');
    }
    return session.operationTime;
  } finally {
    await session.endSession();
  }
}

function mongoTimestamp(value: unknown): string {
  if (value instanceof Timestamp) {
    return new Date(value.getHighBits() * 1000).toISOString();
  }
  if (value instanceof Date) return value.toISOString();
  return new Date().toISOString();
}

function serializeBson(value: unknown): string {
  try {
    return EJSON.stringify(value, { relaxed: false });
  } catch (error) {
    throw new ConfigurationError('MongoDB state value could not be serialized as Extended JSON', { cause: error });
  }
}

function deserializeBson(value: string, label: string): unknown {
  try {
    return EJSON.parse(value, { relaxed: false });
  } catch (error) {
    throw new ConfigurationError(`${label} is not valid Extended JSON`, { cause: error });
  }
}

function relationKey(database: string, collection: string): string {
  return JSON.stringify([database, collection]);
}

function isPlainDocument(value: unknown): value is Document {
  if (!isObject(value)) return false;
  if (typeof value._bsontype === 'string') return false;
  const prototype = Object.getPrototypeOf(value) as object | null;
  return prototype === Object.prototype || prototype === null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function stringArray(value: JsonValue | undefined, label: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((item) => typeof item === 'string' && item.trim().length > 0)) {
    throw new ConfigurationError(`Configuration field ${label} must be an array of non-empty strings`);
  }
  return value.map((item) => (item as string).trim());
}

function requiredString(config: JsonObject, key: string): string {
  const value = optionalString(config, key);
  if (value === undefined) throw new ConfigurationError(`Configuration field ${key} is required`);
  return value;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value.trim();
}

function positiveInteger(value: JsonValue | undefined, fallback: number, label: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`Configuration field ${label} must be a positive whole number`);
  }
  return value;
}

function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}

function abortReason(signal?: AbortSignal): Error {
  if (signal?.reason instanceof Error) return signal.reason;
  return new Error('MongoDB source operation was aborted');
}
