import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { destinationFieldSchema, destinationSchemaProperties as schemaProperties } from '../core/sql-schema.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import type { BigQuery, Dataset, Table, TableField } from '@google-cloud/bigquery';
import { Storage } from '@google-cloud/storage';
import type { File, StorageOptions } from '@google-cloud/storage';
import type { JWTInput } from 'google-auth-library';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { Writable } from 'node:stream';
import { finished } from 'node:stream/promises';
import { ConfigurationError } from '../core/errors.js';
import { connectorDriverError } from '../runtime/drivers.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { ConnectorStateManager } from '../core/state-manager.js';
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
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';

interface BigQueryConfiguration {
  projectId: string;
  jobProjectId: string;
  datasetId?: string;
  location?: string;
  credentials?: JWTInput;
}

interface BigQueryRelation {
  datasetId: string;
  tableId: string;
  fields: BigQueryField[];
  primaryKey: string[];
  type: string;
}

interface BigQueryField {
  name: string;
  type: string;
  mode: string;
  description?: string;
  fields: BigQueryField[];
  rangeElementType?: string;
}

interface BigQueryMetadata {
  etag?: string;
  type?: string;
  schema?: { fields?: unknown[] };
  tableConstraints?: { primaryKey?: { columns?: string[] } };
  tableReference?: { datasetId?: string; tableId?: string };
}

interface DestinationStream {
  configured: ConfiguredAirbyteStream;
  table: Table;
  tableId: string;
  fields: TableField[];
  destinationFields: TableField[] | undefined;
  transportFields: TableField[];
  encodeTransport: ((data: JsonObject) => JsonObject) | undefined;
  primaryKey: string[];
  overwrite: boolean;
  fullRefreshDedup: boolean;
  cdc: boolean;
  activeChange: { columns: string[]; deleted: boolean; signature: string } | undefined;
  replacement: { table: Table; tableId: string } | undefined;
  resetDone: boolean;
  overwriteLoaded: boolean;
  sequence: number;
  temporaryTable: Table | undefined;
  temporaryExpiresAt: number | undefined;
}

interface StagedFile {
  file: File;
  stream: Writable;
  done: Promise<void>;
  rows: number;
  removeAbortListener?: () => void;
}

const stagingLifetimeMs = 7 * 24 * 60 * 60 * 1000;

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['project_id'],
    additionalProperties: false,
    properties: {
      project_id: { type: 'string', minLength: 1, description: 'Google Cloud project that contains the source datasets.' },
      dataset_id: { type: 'string', minLength: 1, description: 'Optional dataset to read. By default, accessible datasets in the project are discovered.' },
      job_project_id: { type: 'string', minLength: 1, description: 'Project used to run and bill BigQuery jobs.' },
      dataset_location: { type: 'string', minLength: 1, description: 'Location for BigQuery query jobs, such as US or EU.' },
      credentials_json: { type: 'string', minLength: 1, airbyte_secret: true, description: 'Optional Google Cloud service-account key as JSON.' },
      table_names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        uniqueItems: true,
        description: 'Tables, views, and snapshots to expose. Use dataset.table when reading multiple datasets.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor columns keyed by dataset.table or table name.',
      },
      fetch_size: { type: 'integer', minimum: 1, default: 1000 },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['project_id', 'dataset_id', 'dataset_location'],
    additionalProperties: false,
    properties: {
      project_id: { type: 'string', minLength: 1, description: 'Google Cloud project that contains the destination dataset.' },
      dataset_id: { type: 'string', minLength: 1, description: 'BigQuery dataset to receive records.' },
      job_project_id: { type: 'string', minLength: 1, description: 'Project used to run and bill BigQuery jobs.' },
      dataset_location: { type: 'string', minLength: 1, description: 'Location used when creating the dataset and running load jobs.' },
      credentials_json: { type: 'string', minLength: 1, airbyte_secret: true, description: 'Optional Google Cloud service-account key as JSON.' },
      loading_method: {
        type: 'string',
        enum: ['gcs_staging', 'batched_inserts'],
        default: 'gcs_staging',
        description: 'Load through a Cloud Storage staging bucket or use streaming inserts for smaller volumes.',
      },
      gcs_bucket: { type: 'string', minLength: 3, description: 'Cloud Storage bucket in a location compatible with the destination dataset.' },
      gcs_path_prefix: { type: 'string', default: 'airbyte/bigquery', description: 'Object prefix for temporary load files.' },
      write_batch_size: { type: 'integer', minimum: 1, default: 500 },
    },
  },
};

export class BigQuerySource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    try {
      const settings = parseBigQueryConfiguration(config);
      const client = await createBigQueryClient(settings, signal);
      if (settings.datasetId) {
        await client.dataset(settings.datasetId, { projectId: settings.projectId }).getMetadata();
      } else {
        await client.getDatasets({ projectId: settings.projectId, maxResults: 1 });
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'BigQuery source access could not be verified',
      };
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseBigQueryConfiguration(config);
    const client = await createBigQueryClient(settings, signal);
    const relations = await listRelations(client, settings, signal);
    const selected = selectRelations(config, relations);
    const cursorFields = cursorFieldConfiguration(config);
    for (const [streamName, fieldName] of Object.entries(cursorFields)) {
      const relation = relationForConfiguredName(streamName, relations, settings.datasetId);
      if (!relation) throw new ConfigurationError(`BigQuery cursor_fields refers to unavailable stream ${streamName}`);
      const field = relation.fields.find((candidate) => candidate.name === fieldName);
      if (!field) throw new ConfigurationError(`BigQuery cursor column ${fieldName} was not found in ${streamName}`);
      validateCursorType(field.type, `${relation.datasetId}.${relation.tableId}`, fieldName);
    }

    const streams = selected.map((relation): AirbyteStream => {
      const cursorField = cursorFields[relationKey(relation.datasetId, relation.tableId)]
        ?? cursorFields[relation.tableId];
      return {
        name: relation.tableId,
        namespace: relation.datasetId,
        json_schema: bigQueryObjectSchema(relation.fields),
        supported_sync_modes: cursorField === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
        ...(cursorField === undefined ? {} : { source_defined_cursor: true, default_cursor_field: [cursorField] }),
        ...(relation.primaryKey.length === 0 ? {} : { source_defined_primary_key: relation.primaryKey.map((field) => [field]) }),
      };
    });
    return { streams };
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseBigQueryConfiguration(config);
    const client = await createBigQueryClient(settings, signal);
    const stateManager = new ConnectorStateManager(state ?? []);
    const cursorFields = cursorFieldConfiguration(config);
    const fetchSize = positiveInteger(config.fetch_size, 1000, 'fetch_size');

    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const datasetId = configured.stream.namespace ?? settings.datasetId;
      if (!datasetId) {
        throw new ConfigurationError(`BigQuery stream ${configured.stream.name} must include its dataset namespace`);
      }
      const dataset = client.dataset(datasetId, {
        projectId: settings.projectId,
        ...(settings.location === undefined ? {} : { location: settings.location }),
      });
      const [datasetMetadata] = await dataset.getMetadata();
      const metadataLocation = (datasetMetadata as { location?: unknown }).location;
      const jobLocation = settings.location ?? (typeof metadataLocation === 'string' ? metadataLocation : undefined);
      const table = dataset.table(configured.stream.name);
      const [metadataValue] = await table.getMetadata();
      const metadata = metadataValue as BigQueryMetadata;
      const fields = parseFields(metadata.schema?.fields);
      const decodeRow = bigQueryRowDecoder(fields, `${datasetId}.${configured.stream.name}`);
      const cursorField = cursorFields[relationKey(datasetId, configured.stream.name)]
        ?? cursorFields[configured.stream.name]
        ?? configured.cursor_field?.[0]
        ?? configured.stream.default_cursor_field?.[0];
      if (configured.sync_mode === 'incremental' && cursorField === undefined) {
        throw new ConfigurationError(`BigQuery stream ${datasetId}.${configured.stream.name} requires a configured cursor field`);
      }
      if (configured.sync_mode === 'incremental' && configured.cursor_field !== undefined
        && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== cursorField)) {
        throw new ConfigurationError(`BigQuery stream ${datasetId}.${configured.stream.name} must use cursor field ${cursorField}`);
      }

      const cursorColumn = cursorField === undefined
        ? undefined
        : fields.find((field) => field.name === cursorField);
      if (cursorField !== undefined && cursorColumn === undefined) {
        throw new ConfigurationError(`BigQuery cursor column ${cursorField} was not found in ${datasetId}.${configured.stream.name}`);
      }
      if (cursorColumn) validateCursorType(cursorColumn.type, `${datasetId}.${configured.stream.name}`, cursorColumn.name);

      const streamState = configured.sync_mode === 'incremental'
        ? stateManager.getStreamState(configured.stream.name, datasetId)
        : {};
      let latestCursor: string | number | undefined;
      if (configured.sync_mode === 'incremental' && cursorField !== undefined
        && Object.hasOwn(streamState, cursorField)) {
        latestCursor = supportedCursorValue(streamState[cursorField], `${datasetId}.${configured.stream.name}`, cursorField, cursorColumn?.type);
      }

      const tableSql = qualifiedTable(settings.projectId, datasetId, configured.stream.name);
      const cursorSql = cursorColumn === undefined ? undefined : `_airbyte_source.${quoteIdentifier(cursorColumn.name)}`;
      const whereClause = latestCursor === undefined || cursorColumn === undefined
        ? ''
        : ` WHERE (${cursorSql} >= CAST(@airbyte_cursor AS ${bigQueryType(cursorColumn.type)}) OR ${cursorSql} IS NULL)`;
      const orderClause = configured.sync_mode === 'incremental' && cursorSql !== undefined
        ? ` ORDER BY ${cursorSql} ASC`
        : '';
      const [job] = await client.createQueryJob({
        query: `SELECT ${bigQuerySourceProjection(fields)} FROM ${tableSql} AS _airbyte_source${whereClause}${orderClause}`,
        useLegacySql: false,
        ...(latestCursor === undefined ? {} : { params: { airbyte_cursor: String(latestCursor) } }),
        ...(jobLocation === undefined ? {} : { location: jobLocation }),
      });

      let recordCount = 0;
      const rows = job.getQueryResultsStream({ maxResults: fetchSize, wrapIntegers: true, parseJSON: false });
      const abortRead = (): void => { rows.destroy(abortReason(signal)); };
      signal?.addEventListener('abort', abortRead, { once: true });
      try {
        for await (const rawRow of rows) {
          throwIfAborted(signal);
          const data = decodeRow(rawRow);
          if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
            latestCursor = supportedCursorValue(getJsonProperty(data, cursorField), `${datasetId}.${configured.stream.name}`, cursorField, cursorColumn?.type);
          }
          yield {
            type: 'RECORD',
            record: {
              stream: configured.stream.name,
              namespace: datasetId,
              data,
              emitted_at: Date.now(),
            },
          };
          recordCount += 1;
        }
      } finally {
        signal?.removeEventListener('abort', abortRead);
        rows.destroy();
      }

      if (configured.sync_mode === 'incremental' && cursorField !== undefined && latestCursor !== undefined) {
        setJsonProperty(streamState, cursorField, latestCursor);
      }
      stateManager.setStreamState(
        configured.stream.name,
        datasetId,
        configured.sync_mode === 'incremental' ? streamState : {},
      );
      yield stateEnvelope({
        type: 'STREAM',
        stream: {
          stream_descriptor: {
            name: configured.stream.name,
            namespace: datasetId,
          },
          stream_state: configured.sync_mode === 'incremental' ? streamState : {},
        },
        sourceStats: { recordCount },
      });
    }
  }
}

export class BigQueryDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream): string {
    return stream.destination_object_name ?? stream.stream.name;
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    try {
      const settings = parseBigQueryConfiguration(config, true);
      const client = await createBigQueryClient(settings, signal);
      const dataset = client.dataset(settings.datasetId as string, {
        projectId: settings.projectId,
        ...(settings.location === undefined ? {} : { location: settings.location }),
      });
      await dataset.getMetadata();
      const [job] = await client.createQueryJob({
        query: 'SELECT 1 AS connected',
        useLegacySql: false,
        ...(settings.location === undefined ? {} : { location: settings.location }),
      });
      await job.getQueryResults({ maxResults: 1 });
      if (loadingMethod(config) === 'gcs_staging') {
        const storage = createStorageClient(settings);
        await storage.bucket(requiredString(config, 'gcs_bucket')).getMetadata();
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'BigQuery destination access could not be verified',
      };
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    const settings = parseBigQueryConfiguration(config, true);
    const method = loadingMethod(config);
    const batchSize = positiveInteger(config.write_batch_size, 500, 'write_batch_size');
    const client = await createBigQueryClient(settings, signal);
    const dataset = await ensureDataset(client, settings, settings.datasetId as string);
    const plans = buildDestinationStreams(catalog, dataset);
    const planByKey = new Map(plans.map((plan) => [streamKey(plan.configured.stream.name, plan.configured.stream.namespace), plan]));
    const staging = method === 'gcs_staging' ? createStorageClient(settings) : undefined;
    const bucket = method === 'gcs_staging' ? requiredString(config, 'gcs_bucket') : undefined;
    const prefix = gcsObjectPrefix(optionalString(config, 'gcs_path_prefix') ?? 'airbyte/bigquery');
    const pendingStages = new Map<string, StagedFile>();
    const pendingRows = new Map<string, JsonObject[]>();
    const replacements = plans.filter((plan) => plan.overwrite || plan.fullRefreshDedup);
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    if (replacements.length > 100) {
      throw new ConfigurationError('BigQuery can publish at most 100 replacement tables in one transaction. Split this sync into smaller connections.');
    }

    try {
      for (const plan of replacements) {
        throwIfAborted(signal);
        const tableId = `_airbyte_replace_${randomUUID().replaceAll('-', '')}`;
        const [table] = await dataset.createTable(tableId, {
          schema: { fields: plan.fields },
          expirationTime: String(Date.now() + stagingLifetimeMs),
        });
        plan.replacement = { table, tableId };
      }
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamKey(message.record.stream, message.record.namespace);
          const plan = planByKey.get(key);
          if (!plan) throw new ConfigurationError(`BigQuery destination received unconfigured stream ${message.record.stream}`);
          let data = projectAirbyteRecordData(message.record.data, plan.configured.stream.json_schema);
          if (plan.configured.destination_sync_mode === 'append_dedup') {
            if (plan.cdc && data._ab_cdc_truncate === true) {
              await flushDestinationStream(client, settings, plan, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
              await ensureDestinationTable(plan);
              await runQuery(client, settings, `TRUNCATE TABLE ${destinationTableSql(settings, plan)}`);
              plan.resetDone = true;
              plan.activeChange = undefined;
              continue;
            }
            assertPrimaryKeyData(plan, data);
            if (plan.cdc) {
              const deleted = data._ab_cdc_deleted_at != null;
              if (!deleted) data = { ...data, _ab_cdc_deleted_at: null };
              const columns = plan.fields.map(tableFieldName).filter((name) => Object.hasOwn(data, name));
              const signature = deleted ? 'delete' : JSON.stringify(columns);
              if (plan.activeChange !== undefined && plan.activeChange.signature !== signature) {
                await flushDestinationStream(client, settings, plan, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
              }
              plan.activeChange = { columns, deleted, signature };
            }
          }
          if (plan.encodeTransport !== undefined) data = plan.encodeTransport(data);
          if (method === 'gcs_staging') {
            let stage = pendingStages.get(key);
            if (!stage) {
              stage = createStagedFile(staging as Storage, bucket as string, prefix, plan, signal);
              pendingStages.set(key, stage);
            }
            const record = plan.configured.destination_sync_mode === 'append_dedup'
              ? { ...data, _airbyte_sequence: plan.sequence++ }
              : data;
            await writeStagedRecord(stage, record, signal);
          } else {
            const rows = pendingRows.get(key) ?? [];
            rows.push(data);
            if (rows.length >= batchSize) {
              await writeInsertBatch(client, settings, plan, rows);
              pendingRows.set(key, []);
            } else {
              pendingRows.set(key, rows);
            }
          }
          continue;
        }
        if (message.type !== 'STATE') continue;
        if (message.state.type === 'STREAM' && message.state.stream?.stream_descriptor) {
          const descriptor = message.state.stream.stream_descriptor;
          const plan = planByKey.get(streamKey(descriptor.name, descriptor.namespace));
          if (plan) {
            await flushDestinationStream(client, settings, plan, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
          } else {
            await flushAllDestinationStreams(client, settings, plans, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
          }
        } else {
          await flushAllDestinationStreams(client, settings, plans, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
        }
        if (replacements.length > 0) {
          deferredStates.push(message.state);
        } else {
          const acknowledgement = { type: 'STATE', state: message.state } as AirbyteMessage;
          await onMessage?.(structuredClone(acknowledgement));
          yield message.state;
        }
      }
      await flushAllDestinationStreams(client, settings, plans, method, pendingStages, pendingRows, staging, bucket, prefix, signal);
      if (replacements.length > 0) {
        await publishReplacements(client, settings, replacements, signal);
        for (const state of deferredStates) {
          const acknowledgement = { type: 'STATE', state } as AirbyteMessage;
          await onMessage?.(structuredClone(acknowledgement));
          yield state;
        }
      }
    } finally {
      for (const stage of pendingStages.values()) {
        stage.stream.destroy();
        await stage.done.catch(() => undefined);
        await stage.file.delete({ ignoreNotFound: true }).catch(() => undefined);
      }
      for (const plan of plans) {
        if (!plan.temporaryTable) continue;
        await plan.temporaryTable.delete({ ignoreNotFound: true }).catch(() => undefined);
        plan.temporaryTable = undefined;
      }
      for (const plan of replacements) {
        await plan.replacement?.table.delete({ ignoreNotFound: true }).catch(() => undefined);
      }
    }
  }
}

async function listRelations(
  client: BigQuery,
  settings: BigQueryConfiguration,
  signal?: AbortSignal,
): Promise<BigQueryRelation[]> {
  const datasets: Dataset[] = settings.datasetId
    ? [client.dataset(settings.datasetId, {
      projectId: settings.projectId,
      ...(settings.location === undefined ? {} : { location: settings.location }),
    })]
    : (await client.getDatasets({ projectId: settings.projectId, maxResults: 1000 }))[0];
  const relations: BigQueryRelation[] = [];
  for (const dataset of datasets) {
    throwIfAborted(signal);
    const datasetId = dataset.id;
    if (!datasetId) continue;
    const [tables] = await dataset.getTables({ maxResults: 1000 });
    for (const table of tables) {
      throwIfAborted(signal);
      const [rawMetadata] = await table.getMetadata();
      const metadata = rawMetadata as BigQueryMetadata;
      const tableId = table.id;
      if (!tableId) continue;
      const fields = parseFields(metadata.schema?.fields);
      relations.push({
        datasetId,
        tableId,
        fields,
        primaryKey: (metadata.tableConstraints?.primaryKey?.columns ?? []).filter((column) => fields.some((field) => field.name === column)),
        type: metadata.type ?? 'TABLE',
      });
    }
  }
  return relations;
}

function selectRelations(config: JsonObject, relations: BigQueryRelation[]): BigQueryRelation[] {
  if (config.table_names === undefined) return relations;
  if (!Array.isArray(config.table_names) || !config.table_names.every((name) => typeof name === 'string' && name.trim().length > 0)) {
    throw new ConfigurationError('Configuration field table_names must be an array of non-empty strings');
  }
  const selected = new Set<string>();
  const result: BigQueryRelation[] = [];
  for (const requested of config.table_names as string[]) {
    const matches = requested.includes('.')
      ? relations.filter((relation) => `${relation.datasetId}.${relation.tableId}` === requested)
      : relations.filter((relation) => relation.tableId === requested);
    if (matches.length === 0) throw new ConfigurationError(`BigQuery table ${requested} was not found`);
    if (matches.length > 1) throw new ConfigurationError(`BigQuery table ${requested} is ambiguous; use dataset.table`);
    const relation = matches[0] as BigQueryRelation;
    const key = relationKey(relation.datasetId, relation.tableId);
    if (selected.has(key)) throw new ConfigurationError(`BigQuery table ${requested} is listed more than once`);
    selected.add(key);
    result.push(relation);
  }
  return result;
}

function cursorFieldConfiguration(config: JsonObject): Record<string, string> {
  const fields: Record<string, string> = Object.create(null) as Record<string, string>;
  if (config.cursor_fields === undefined) return fields;
  if (!isObject(config.cursor_fields)) {
    throw new ConfigurationError('Configuration field cursor_fields must map stream names to column names');
  }
  for (const [streamName, fieldName] of Object.entries(config.cursor_fields)) {
    if (streamName.trim().length === 0 || typeof fieldName !== 'string' || fieldName.trim().length === 0) {
      throw new ConfigurationError('Configuration field cursor_fields must map non-empty stream and column names');
    }
    fields[streamName] = fieldName.trim();
  }
  return fields;
}

function relationForConfiguredName(
  value: string,
  relations: BigQueryRelation[],
  datasetFilter?: string,
): BigQueryRelation | undefined {
  if (value.includes('.')) {
    const [datasetId, ...tableParts] = value.split('.');
    return relations.find((relation) => relation.datasetId === datasetId && relation.tableId === tableParts.join('.'));
  }
  const candidates = relations.filter((relation) => relation.tableId === value
    && (datasetFilter === undefined || relation.datasetId === datasetFilter));
  return candidates.length === 1 ? candidates[0] : undefined;
}

function parseFields(value: unknown): BigQueryField[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((field) => {
    if (!isObject(field) || typeof field.name !== 'string' || typeof field.type !== 'string') return [];
    const children = parseFields(field.fields);
    return [{
      name: field.name,
      type: field.type.toUpperCase(),
      mode: typeof field.mode === 'string' ? field.mode.toUpperCase() : 'NULLABLE',
      ...(typeof field.description === 'string' ? { description: field.description } : {}),
      ...(isObject(field.rangeElementType) && typeof field.rangeElementType.type === 'string'
        ? { rangeElementType: field.rangeElementType.type.toUpperCase() } : {}),
      fields: children,
    }];
  });
}

function bigQueryObjectSchema(fields: BigQueryField[]): JsonObject {
  return {
    type: 'object',
    additionalProperties: false,
    properties: Object.fromEntries(fields.map((field) => [field.name, bigQueryFieldSchema(field)])) as JsonObject,
  };
}

function bigQueryFieldSchema(field: BigQueryField): JsonObject {
  let schema: JsonObject;
  if (field.type === 'RANGE') {
    const elementType = bigQueryRangeElementType(field.rangeElementType, field.name);
    const endpoint: JsonObject = {
      type: ['string', 'null'],
      format: elementType === 'DATE' ? 'date' : 'date-time',
    };
    schema = {
      type: 'object',
      properties: { start: endpoint, end: endpoint },
      required: ['start', 'end'],
      additionalProperties: false,
      'x-bigquery-type': 'RANGE',
      'x-bigquery-range-element-type': elementType,
    };
  } else if (field.type === 'RECORD' || field.type === 'STRUCT') {
    schema = bigQueryObjectSchema(field.fields);
  } else if (field.type === 'JSON') {
    schema = {
      type: 'object',
      properties: { value: {} },
      required: ['value'],
      additionalProperties: false,
      'x-bigquery-type': 'JSON',
      'x-bigquery-json-envelope': true,
    };
  } else {
    schema = {
      type: field.type === 'INT64' || field.type === 'INTEGER'
        ? ['integer', 'string']
        : field.type === 'NUMERIC' || field.type === 'BIGNUMERIC'
          ? ['number', 'string']
          : field.type === 'FLOAT64' || field.type === 'FLOAT'
            ? ['number', 'string'] : bigQueryJsonType(field.type),
      'x-bigquery-type': field.type,
      ...(field.type === 'DATE' ? { format: 'date' } : {}),
      ...(field.type === 'TIME' ? { format: 'time' } : {}),
      ...(field.type === 'DATETIME' || field.type === 'TIMESTAMP' ? { format: 'date-time' } : {}),
      ...(field.type === 'BYTES' ? { contentEncoding: 'base64' } : {}),
    };
  }
  if (field.mode === 'REPEATED') return { type: 'array', items: schema };
  if (field.mode !== 'REQUIRED' && schema.type !== undefined) {
    const schemaType = schema.type;
    return { ...schema, type: Array.isArray(schemaType) ? [...schemaType, 'null'] : [schemaType, 'null'] };
  }
  return schema;
}

function bigQueryJsonType(type: string): string {
  switch (type.toUpperCase()) {
    case 'BOOL':
    case 'BOOLEAN': return 'boolean';
    case 'INT64':
    case 'INTEGER': return 'integer';
    case 'FLOAT64':
    case 'FLOAT':
    case 'NUMERIC':
    case 'BIGNUMERIC': return 'number';
    case 'DATE': return 'string';
    case 'DATETIME':
    case 'TIMESTAMP': return 'string';
    case 'TIME': return 'string';
    default: return 'string';
  }
}

function bigQueryRangeElementType(value: unknown, field: string): 'DATE' | 'DATETIME' | 'TIMESTAMP' {
  if (value === 'DATE' || value === 'DATETIME' || value === 'TIMESTAMP') return value;
  throw new ConfigurationError(`BigQuery range field ${field} requires a DATE, DATETIME, or TIMESTAMP element type.`);
}

function bigQueryRangeTableField(name: string, schema: JsonObject, mode: 'NULLABLE' | 'REPEATED'): TableField | undefined {
  if (schema['x-bigquery-type'] !== 'RANGE') return undefined;
  const type = bigQueryRangeElementType(schema['x-bigquery-range-element-type'], name);
  return { name, type: 'RANGE', mode, rangeElementType: { type } };
}

function validateCursorType(type: string, streamName: string, fieldName: string): void {
  const supported = new Set(['INT64', 'INTEGER', 'NUMERIC', 'BIGNUMERIC', 'FLOAT64', 'FLOAT', 'STRING', 'DATE', 'DATETIME', 'TIME', 'TIMESTAMP']);
  if (!supported.has(type.toUpperCase())) {
    throw new ConfigurationError(`BigQuery cursor ${streamName}.${fieldName} must use a numeric, string, or date-time field`);
  }
}

function bigQueryType(type: string): string {
  switch (type.toUpperCase()) {
    case 'INTEGER': return 'INT64';
    case 'FLOAT': return 'FLOAT64';
    default: return type.toUpperCase();
  }
}

function supportedCursorValue(
  value: JsonValue | undefined, streamName: string, fieldName: string, type?: string,
): string | number {
  if ((type === 'FLOAT64' || type === 'FLOAT') && (typeof value === 'number' && !Number.isFinite(value)
    || typeof value === 'string' && /^(?:NaN|[+-]?Infinity)$/iu.test(value))) {
    throw new ConfigurationError(`BigQuery cursor ${streamName}.${fieldName} must use finite values. Choose a finite cursor and reset the stream.`);
  }
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return value;
  throw new ConfigurationError(`BigQuery cursor ${streamName}.${fieldName} must contain non-null strings or finite numbers`);
}

function bigQuerySourceProjection(fields: BigQueryField[]): string {
  let sequence = 0;
  const hasRange = (field: BigQueryField): boolean => field.type === 'RANGE' || field.fields.some(hasRange);
  const project = (field: BigQueryField, value: string, projectRepeated = true): string => {
    if (field.mode === 'REPEATED' && projectRepeated) {
      const index = sequence++;
      const element = `_airbyte_element_${index}`;
      const offset = `_airbyte_offset_${index}`;
      return `IF(${value} IS NULL, NULL, ARRAY(SELECT ${project(field, element, false)} FROM UNNEST(${value}) AS ${element} WITH OFFSET AS ${offset} ORDER BY ${offset}))`;
    }
    if (field.type === 'RANGE') {
      return `IF(${value} IS NULL, NULL, STRUCT(RANGE_START(${value}) AS \`start\`, RANGE_END(${value}) AS \`end\`))`;
    }
    if (field.type === 'RECORD' || field.type === 'STRUCT') {
      const children = field.fields.map((child) => {
        const name = quoteIdentifier(child.name);
        return `${hasRange(child) ? project(child, `${value}.${name}`) : `${value}.${name}`} AS ${name}`;
      });
      return `IF(${value} IS NULL, NULL, STRUCT(${children.join(', ')}))`;
    }
    return value;
  };
  const replacements = fields.filter(hasRange).map((field) => {
    const name = quoteIdentifier(field.name);
    return `${project(field, `_airbyte_source.${name}`)} AS ${name}`;
  });
  return replacements.length === 0 ? '*' : `* REPLACE (${replacements.join(', ')})`;
}

function bigQueryRowDecoder(fields: BigQueryField[], path: string): (value: unknown) => JsonObject {
  const decoders = new Map(fields.map((field) => [field.name, bigQueryFieldDecoder(field, `${path}.${field.name}`)]));
  return (value) => {
    if (!isObject(value)) throw new ConfigurationError(`BigQuery row ${path} must be an object`);
    const result: JsonObject = {};
    for (const [name, entry] of Object.entries(value)) {
      const decode = decoders.get(name);
      if (decode === undefined) throw new ConfigurationError(`BigQuery schema changed for ${path}. Refresh the stream schema.`);
      setJsonProperty(result, name, decode(entry));
    }
    if (Object.keys(result).length !== decoders.size) {
      throw new ConfigurationError(`BigQuery schema changed for ${path}. Refresh the stream schema.`);
    }
    return result;
  };
}

function bigQueryFieldDecoder(field: BigQueryField, path: string): (value: unknown) => JsonValue {
  const decodeRecord = field.type === 'RECORD' || field.type === 'STRUCT'
    ? bigQueryRowDecoder(field.fields, path) : undefined;
  const decodeValue = (value: unknown): JsonValue => {
    if (value == null) return null;
    if (decodeRecord !== undefined) return decodeRecord(value);
    if (field.type === 'RANGE') {
      if (!isObject(value)) throw new ConfigurationError(`BigQuery range field ${path} has an invalid value`);
      const endpoint = (name: 'start' | 'end'): string | null => {
        if (!Object.hasOwn(value, name)) throw new ConfigurationError(`BigQuery range field ${path} is missing ${name}`);
        const bound = toJsonValue(value[name]);
        if (bound !== null && typeof bound !== 'string') throw new ConfigurationError(`BigQuery range field ${path} has an invalid ${name}`);
        return bound;
      };
      return { start: endpoint('start'), end: endpoint('end') };
    }
    if (field.type === 'JSON') {
      if (typeof value !== 'string') throw new ConfigurationError(`BigQuery JSON field ${path} must contain JSON text`);
      try {
        return { value: parseJsonWithNumberFidelity(value) as JsonValue };
      } catch (error) {
        if (error instanceof JsonNumberPrecisionError) {
          throw new ConfigurationError(`BigQuery JSON field ${path} contains a number that cannot be represented exactly.`, { cause: error });
        }
        throw new ConfigurationError(`BigQuery JSON field ${path} could not be decoded.`, { cause: error });
      }
    }
    return toJsonValue(value);
  };
  if (field.mode !== 'REPEATED') return decodeValue;
  return (value) => {
    if (value == null) return null;
    if (!Array.isArray(value)) throw new ConfigurationError(`BigQuery repeated field ${path} must be an array`);
    return value.map(decodeValue);
  };
}

function toJsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value);
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value.toString();
  }
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (Array.isArray(value)) return value.map((item) => toJsonValue(item));
  if (isObject(value)) {
    const wrappedValue = (value as Record<string, unknown>).value;
    const constructorName = (value as { constructor?: { name?: string } }).constructor?.name;
    if (wrappedValue !== undefined && constructorName !== 'Object') {
      if (constructorName === 'BigQueryInt') {
        const integer = Number(wrappedValue);
        return Number.isSafeInteger(integer) ? integer : String(wrappedValue);
      }
      return toJsonValue(wrappedValue);
    }
    if (constructorName === 'Big') return String(value);
    if (constructorName !== undefined && constructorName !== 'Object') return String(value);
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, toJsonValue(item)])) as JsonObject;
  }
  if (value === undefined) return null;
  return String(value);
}

function buildDestinationStreams(
  catalog: ConfiguredAirbyteCatalog,
  dataset: Dataset,
): DestinationStream[] {
  const seen = new Set<string>();
  return catalog.streams.map((configured) => {
    const mode = configured.destination_sync_mode;
    if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
      throw new ConfigurationError(`BigQuery destination does not support ${mode}`);
    }
    const tableId = configured.destination_object_name ?? configured.stream.name;
    if (tableId.trim().length === 0 || tableId.includes('/')) {
      throw new ConfigurationError(`BigQuery destination table name for ${configured.stream.name} is invalid`);
    }
    if (seen.has(tableId)) throw new ConfigurationError(`Multiple configured streams target BigQuery table ${tableId}`);
    seen.add(tableId);
    const properties = schemaProperties(configured.stream.json_schema);
    const fields = Object.entries(properties).map(([name, schema]) => (
      tableFieldFromJsonSchema(name, schema, configured.stream.json_schema)
    ));
    if (fields.length === 0) throw new ConfigurationError(`BigQuery stream ${configured.stream.name} must include at least one schema field`);
    validateBigQueryFieldNames(fields);
    const hasJson = fields.some(bigQueryFieldHasJson);
    const primaryKey = mode === 'append_dedup' ? configuredPrimaryKey(configured, properties, fields) : [];
    if (mode === 'append_dedup' && Object.hasOwn(properties, '_airbyte_sequence')) {
      throw new ConfigurationError(`BigQuery append_dedup stream ${configured.stream.name} uses reserved field _airbyte_sequence`);
    }
    const fullRefreshDedup = mode === 'append_dedup' && configured.sync_mode === 'full_refresh';
    return {
      configured,
      table: dataset.table(tableId),
      tableId,
      fields,
      destinationFields: undefined,
      transportFields: hasJson ? fields.map(bigQueryTransportField) : fields,
      encodeTransport: hasJson ? bigQueryTransportEncoder(fields, properties, configured.stream.json_schema) : undefined,
      primaryKey,
      overwrite: mode === 'overwrite',
      fullRefreshDedup,
      cdc: mode === 'append_dedup' && Object.hasOwn(properties, '_ab_cdc_deleted_at'),
      activeChange: undefined,
      replacement: undefined,
      resetDone: false,
      overwriteLoaded: false,
      sequence: 0,
      temporaryTable: undefined,
      temporaryExpiresAt: undefined,
    };
  });
}

function bigQueryFieldHasJson(field: TableField): boolean {
  return field.type?.toUpperCase() === 'JSON' || (field.fields ?? []).some(bigQueryFieldHasJson);
}

function bigQueryTransportField(field: TableField): TableField {
  if (field.type?.toUpperCase() === 'JSON') {
    return { name: tableFieldName(field), type: 'STRING', mode: field.mode ?? 'NULLABLE' };
  }
  return field.fields === undefined ? field : { ...field, fields: field.fields.map(bigQueryTransportField) };
}

function bigQueryTransportEncoder(
  fields: TableField[], schemas: Record<string, JsonObject>, root: JsonObject,
): (data: JsonObject) => JsonObject {
  type Encoder = (value: JsonValue) => JsonValue;
  const compile = (field: TableField, schema: JsonObject): Encoder => {
    const name = tableFieldName(field);
    if (field.mode === 'REPEATED') {
      const itemSchema = isObject(schema.items) ? destinationFieldSchema(schema.items as JsonObject, root, `${name}[]`) : {};
      const encode = compile({ ...field, mode: 'NULLABLE' }, itemSchema);
      return (value) => {
        if (value === null) return null;
        if (!Array.isArray(value)) throw new ConfigurationError(`BigQuery repeated field ${name} must be an array`);
        return value.map(encode);
      };
    }
    if (field.type?.toUpperCase() === 'JSON') {
      const envelope = schema['x-bigquery-json-envelope'] === true;
      return (value) => {
        if (value === null) return null;
        if (envelope) {
          if (!isObject(value) || !Object.hasOwn(value, 'value')) {
            throw new ConfigurationError(`BigQuery JSON field ${name} requires a value envelope`);
          }
          return JSON.stringify(value.value);
        }
        return JSON.stringify(value);
      };
    }
    if (!bigQueryFieldHasJson(field)) return (value) => value;
    const children = schemaProperties(schema, root);
    const encode = encodeRow(field.fields ?? [], children);
    return (value) => {
      if (value === null) return null;
      if (!isObject(value)) throw new ConfigurationError(`BigQuery record field ${name} must be an object`);
      return encode(value as JsonObject);
    };
  };
  const encodeRow = (rowFields: TableField[], rowSchemas: Record<string, JsonObject>): ((data: JsonObject) => JsonObject) => {
    const encoders = new Map(rowFields.filter(bigQueryFieldHasJson).map((field) => {
      const name = tableFieldName(field);
      return [name, compile(field, rowSchemas[name] ?? {})] as const;
    }));
    return (data) => {
      const result: JsonObject = { ...data };
      for (const [name, encode] of encoders) {
        if (Object.hasOwn(data, name)) setJsonProperty(result, name, encode(data[name]!));
      }
      return result;
    };
  };
  return encodeRow(fields, schemas);
}

function tableFieldFromJsonSchema(
  name: string, schema: JsonObject, root: JsonObject, ancestors = new Set<string>(),
): TableField {
  const rawType = schema.type;
  const types = Array.isArray(rawType) ? rawType.filter((type): type is string => typeof type === 'string') : [typeof rawType === 'string' ? rawType : ''];
  const type = types.find((candidate) => candidate !== 'null') ?? '';
  const range = bigQueryRangeTableField(name, schema, 'NULLABLE');
  if (range !== undefined) return range;
  if (schema['x-bigquery-type'] === 'JSON') return { name, type: 'JSON', mode: 'NULLABLE' };
  const identity = type === 'object' || type === 'array' ? JSON.stringify(schema) : undefined;
  if (identity !== undefined && ancestors.has(identity)) {
    throw new ConfigurationError(`BigQuery field ${name} has a recursive schema`);
  }
  const nextAncestors = new Set(ancestors);
  if (identity !== undefined) nextAncestors.add(identity);
  if (type === 'array') {
    if (Array.isArray(schema.items)) throw new ConfigurationError(`BigQuery field ${name} requires a single item schema`);
    const itemSchema = isObject(schema.items) ? destinationFieldSchema(schema.items, root, `${name}[]`) : {};
    const itemRange = bigQueryRangeTableField(name, itemSchema, 'REPEATED');
    if (itemRange !== undefined) return itemRange;
    if (itemSchema['x-bigquery-type'] === 'JSON') return { name, type: 'JSON', mode: 'REPEATED' };
    const itemTypes = Array.isArray(itemSchema.type)
      ? itemSchema.type.filter((candidate): candidate is string => typeof candidate === 'string' && candidate !== 'null')
      : [typeof itemSchema.type === 'string' ? itemSchema.type : ''];
    const itemType = itemTypes[0] ?? '';
    if (itemType === 'object') {
      const childProperties = schemaProperties(itemSchema, root);
      return {
        name,
        type: 'RECORD',
        mode: 'REPEATED',
        fields: Object.entries(childProperties).map(([childName, childSchema]) => (
          tableFieldFromJsonSchema(childName, childSchema, root, nextAncestors)
        )),
      };
    }
    return { name, type: bigQueryFieldType(itemType, itemSchema), mode: 'REPEATED' };
  }
  if (type === 'object') {
    const children = schemaProperties(schema, root);
    if (Object.keys(children).length > 0) {
      return {
        name,
        type: 'RECORD',
        mode: 'NULLABLE',
        fields: Object.entries(children).map(([childName, childSchema]) => (
          tableFieldFromJsonSchema(childName, childSchema, root, nextAncestors)
        )),
      };
    }
    return { name, type: 'JSON', mode: 'NULLABLE' };
  }
  return { name, type: bigQueryFieldType(type, schema), mode: 'NULLABLE' };
}

function bigQueryFieldType(type: string, schema: JsonObject): string {
  const nativeType = schema['x-bigquery-type'];
  if (typeof nativeType === 'string') {
    const normalized = nativeType.toUpperCase();
    if (['STRING', 'BYTES', 'BOOL', 'INT64', 'INTEGER', 'FLOAT64', 'FLOAT', 'NUMERIC', 'BIGNUMERIC', 'DATE', 'DATETIME', 'TIME', 'TIMESTAMP', 'GEOGRAPHY', 'JSON'].includes(normalized)) {
      return normalized === 'INTEGER' ? 'INT64' : normalized === 'FLOAT' ? 'FLOAT64' : normalized;
    }
  }
  switch (type) {
    case 'integer': return 'INT64';
    case 'number': return 'FLOAT64';
    case 'boolean': return 'BOOL';
    case 'string':
      if (schema.format === 'date') return 'DATE';
      if (schema.format === 'time') return 'TIME';
      if (schema.format === 'date-time') return 'TIMESTAMP';
      if (schema.contentEncoding === 'base64') return 'BYTES';
      return 'STRING';
    default: return 'JSON';
  }
}

function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  properties: Record<string, JsonObject>,
  fields: TableField[],
): string[] {
  const paths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!paths?.length) throw new ConfigurationError(`BigQuery append_dedup stream ${configured.stream.name} requires a primary key`);
  const keys: string[] = [];
  for (const path of paths) {
    if (path.length !== 1 || typeof path[0] !== 'string' || path[0].length === 0) {
      throw new ConfigurationError(`BigQuery primary keys for ${configured.stream.name} must be top-level fields`);
    }
    const field = path[0];
    const property = properties[field];
    if (!property) throw new ConfigurationError(`BigQuery primary key ${field} is not present in stream ${configured.stream.name}`);
    const rawType = property.type;
    const types = Array.isArray(rawType) ? rawType : [rawType];
    const supportedKeyTypes = new Set(['string', 'integer', 'number', 'boolean']);
    const valueTypes = types.filter((type) => type !== 'null');
    const nativeType = fields.find((candidate) => candidate.name === field)?.type?.toUpperCase();
    const groupableTypes = new Set(['STRING', 'BYTES', 'BOOL', 'INT64', 'INTEGER', 'FLOAT64', 'FLOAT',
      'NUMERIC', 'BIGNUMERIC', 'DATE', 'DATETIME', 'TIME', 'TIMESTAMP']);
    if (valueTypes.length === 0 || valueTypes.some((type) => typeof type !== 'string' || !supportedKeyTypes.has(type))
      || nativeType === undefined || !groupableTypes.has(nativeType)) {
      throw new ConfigurationError(`BigQuery primary key ${field} must use a groupable scalar field`);
    }
    if (keys.includes(field)) throw new ConfigurationError(`BigQuery primary key ${field} is listed more than once`);
    keys.push(field);
  }
  return keys;
}

function assertPrimaryKeyData(plan: DestinationStream, data: JsonObject): void {
  for (const key of plan.primaryKey) {
    const value = getJsonProperty(data, key);
    if ((typeof value !== 'string' && typeof value !== 'boolean' && typeof value !== 'number')
      || (typeof value === 'number' && !Number.isFinite(value))) {
      throw new ConfigurationError(`BigQuery primary key ${key} must contain a value in stream ${plan.configured.stream.name}`);
    }
  }
}

async function ensureDataset(client: BigQuery, settings: BigQueryConfiguration, datasetId: string): Promise<Dataset> {
  const dataset = client.dataset(datasetId, {
    projectId: settings.projectId,
    ...(settings.location === undefined ? {} : { location: settings.location }),
  });
  const [exists] = await dataset.exists();
  if (exists) return dataset;
  try {
    await client.createDataset(datasetId, {
      projectId: settings.projectId,
      ...(settings.location === undefined ? {} : { location: settings.location }),
    });
  } catch (error) {
    if (!isAlreadyExists(error)) throw error;
  }
  return dataset;
}

function destinationTable(plan: DestinationStream): Table {
  return plan.replacement?.table ?? plan.table;
}

function destinationTableSql(settings: BigQueryConfiguration, plan: DestinationStream): string {
  return tableSql(settings.projectId, settings.datasetId as string, plan.replacement?.tableId ?? plan.tableId);
}

async function publishReplacements(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plans: DestinationStream[],
  signal?: AbortSignal,
): Promise<void> {
  const statements: string[] = ['BEGIN TRANSACTION'];
  for (const plan of plans) {
    throwIfAborted(signal);
    await ensureDestinationTable(plan);
    await ensureDestinationTable(plan, plan.table, plan.tableId);
    const target = tableSql(settings.projectId, settings.datasetId as string, plan.tableId);
    const columns = plan.fields.map(tableFieldName).map(quoteIdentifier).join(', ');
    const projection = bigQueryProjection(plan.fields, plan.destinationFields ?? plan.fields, false);
    statements.push(`TRUNCATE TABLE ${target}`, `INSERT INTO ${target} (${columns}) SELECT ${projection} FROM ${destinationTableSql(settings, plan)} AS _airbyte_source`);
  }
  statements.push('COMMIT TRANSACTION');
  throwIfAborted(signal);
  await runQuery(client, settings, statements.join('; '), signal);
}

async function ensureDestinationTable(
  plan: DestinationStream,
  table = destinationTable(plan),
  tableId = plan.replacement?.tableId ?? plan.tableId,
): Promise<void> {
  const [exists] = await table.exists();
  if (!exists) {
    if (plan.replacement?.tableId === tableId) {
      throw new ConfigurationError('BigQuery replacement table expired or was removed. Run the sync again.');
    }
    try {
      await table.dataset.createTable(tableId, {
        schema: { fields: plan.fields },
        ...(table.location === undefined ? {} : { location: table.location }),
      });
      if (tableId === plan.tableId) plan.destinationFields = plan.fields;
      return;
    } catch (error) {
      if (!isAlreadyExists(error)) throw error;
    }
  }
  for (let attempt = 0; ; attempt++) {
    const [metadata] = await table.getMetadata();
    const current = metadata as BigQueryMetadata;
    const existing = readBigQueryFields(current.schema?.fields);
    const merged = mergeBigQueryFields(existing, plan.fields);
    const replacement = plan.replacement?.tableId === tableId;
    if (replacement && merged.changed) {
      throw new ConfigurationError('BigQuery replacement table schema changed. Run the sync again.');
    }
    const expiration = Number(metadata.expirationTime);
    const refreshExpiration = replacement && Number.isFinite(expiration)
      && expiration < Date.now() + stagingLifetimeMs / 2;
    if (!merged.changed && !refreshExpiration) {
      if (tableId === plan.tableId) plan.destinationFields = merged.fields;
      return;
    }
    const patch = {
      ...(current.etag === undefined ? {} : { etag: current.etag }),
      ...(merged.changed ? { schema: { fields: merged.fields } } : {}),
      ...(refreshExpiration ? { expirationTime: String(Date.now() + stagingLifetimeMs) } : {}),
    };
    try {
      await table.setMetadata(patch);
      if (tableId === plan.tableId) plan.destinationFields = merged.fields;
      return;
    } catch (error) {
      if (attempt >= 2 || !isObject(error) || (error.code !== 412 && error.code !== '412')) throw error;
    }
  }
}

function readBigQueryFields(value: unknown): TableField[] {
  if (!Array.isArray(value)) throw new ConfigurationError('BigQuery table schema could not be read');
  return value.map((field) => {
    if (!isObject(field) || typeof field.name !== 'string' || typeof field.type !== 'string'
      || (field.mode !== undefined && typeof field.mode !== 'string')) {
      throw new ConfigurationError('BigQuery table contains an invalid field schema');
    }
    const result = { ...field } as TableField;
    if (field.fields !== undefined) {
      const children = readBigQueryFields(field.fields);
      if (children.length > 0 || canonicalBigQueryType(field.type) === 'RECORD') result.fields = children;
      else delete result.fields;
    }
    return result;
  });
}

function validateBigQueryFieldNames(fields: TableField[], path: string[] = []): void {
  const names = new Set<string>();
  for (const field of fields) {
    const name = tableFieldName(field);
    const key = name.toLowerCase();
    if (names.has(key)) throw new ConfigurationError(`BigQuery schema has duplicate column ${[...path, name].join('.')}`);
    names.add(key);
    if (field.fields !== undefined) validateBigQueryFieldNames(field.fields, [...path, name]);
  }
}

function mergeBigQueryFields(existing: TableField[], planned: TableField[], path: string[] = []): {
  fields: TableField[]; changed: boolean;
} {
  validateBigQueryFieldNames(existing, path);
  const fields = [...existing];
  const indices = new Map(existing.map((field, index) => [tableFieldName(field).toLowerCase(), index]));
  let changed = false;
  for (const field of planned) {
    const name = tableFieldName(field);
    const column = [...path, name].join('.');
    const index = indices.get(name.toLowerCase());
    if (index === undefined) {
      if (field.mode?.toUpperCase() === 'REQUIRED') {
        throw new ConfigurationError(`BigQuery column ${column} cannot be added as REQUIRED`);
      }
      fields.push(field);
      changed = true;
      continue;
    }
    const current = existing[index]!;
    if (tableFieldName(current) !== name) {
      throw new ConfigurationError(`BigQuery column ${column} has different casing from the existing column`);
    }
    const type = canonicalBigQueryType(field.type);
    if (canonicalBigQueryType(current.type) !== type) {
      throw new ConfigurationError(`BigQuery column ${column} type does not match the existing column`);
    }
    if ((current.mode ?? 'NULLABLE').toUpperCase() !== (field.mode ?? 'NULLABLE').toUpperCase()) {
      throw new ConfigurationError(`BigQuery column ${column} mode does not match the existing column`);
    }
    if (type === 'RANGE' && current.rangeElementType?.type?.toUpperCase() !== field.rangeElementType?.type?.toUpperCase()) {
      throw new ConfigurationError(`BigQuery column ${column} range type does not match the existing column`);
    }
    if (type === 'RECORD') {
      if (current.fields === undefined || field.fields === undefined) {
        throw new ConfigurationError(`BigQuery column ${column} has an incomplete record schema`);
      }
      const children = mergeBigQueryFields(current.fields, field.fields, [...path, name]);
      if (children.changed) {
        fields[index] = { ...current, fields: children.fields };
        changed = true;
      }
    }
  }
  return { fields, changed };
}

function canonicalBigQueryType(type: string | undefined): string {
  switch (type?.toUpperCase()) {
    case 'INTEGER': return 'INT64';
    case 'FLOAT': return 'FLOAT64';
    case 'BOOLEAN': return 'BOOL';
    case 'STRUCT': return 'RECORD';
    default: return type?.toUpperCase() ?? '';
  }
}

function tableFieldName(field: TableField): string {
  if (typeof field.name !== 'string') throw new ConfigurationError('BigQuery schema fields must include names');
  return field.name;
}

async function flushAllDestinationStreams(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plans: DestinationStream[],
  method: 'gcs_staging' | 'batched_inserts',
  stages: Map<string, StagedFile>,
  pendingRows: Map<string, JsonObject[]>,
  storage: Storage | undefined,
  bucket: string | undefined,
  prefix: string,
  signal?: AbortSignal,
): Promise<void> {
  for (const plan of plans) {
    await flushDestinationStream(client, settings, plan, method, stages, pendingRows, storage, bucket, prefix, signal);
  }
}

async function flushDestinationStream(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plan: DestinationStream,
  method: 'gcs_staging' | 'batched_inserts',
  stages: Map<string, StagedFile>,
  pendingRows: Map<string, JsonObject[]>,
  storage: Storage | undefined,
  bucket: string | undefined,
  prefix: string,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  const key = streamKey(plan.configured.stream.name, plan.configured.stream.namespace);
  if (method === 'batched_inserts') {
    const rows = pendingRows.get(key) ?? [];
    if (rows.length > 0) await writeInsertBatch(client, settings, plan, rows);
    pendingRows.set(key, []);
    if (plan.configured.destination_sync_mode === 'append_dedup') {
      if (plan.fullRefreshDedup && !plan.resetDone) {
        await ensureDestinationTable(plan);
        await runQuery(client, settings, `TRUNCATE TABLE ${destinationTableSql(settings, plan)}`);
        plan.resetDone = true;
      }
      const temporary = plan.temporaryTable;
      if (temporary) {
        try {
          await mergeTemporaryRows(client, settings, plan, temporary);
        } finally {
          await temporary.delete({ ignoreNotFound: true }).catch(() => undefined);
          plan.temporaryTable = undefined;
        }
      }
      return;
    }
    if (plan.encodeTransport !== undefined && plan.temporaryTable) {
      const temporary = plan.temporaryTable;
      try {
        await insertTemporaryRows(client, settings, plan, temporary);
      } finally {
        await temporary.delete({ ignoreNotFound: true }).catch(() => undefined);
        plan.temporaryTable = undefined;
      }
      return;
    }
    if ((plan.overwrite || plan.fullRefreshDedup) && !plan.resetDone) {
      await ensureDestinationTable(plan);
      await runQuery(client, settings, `TRUNCATE TABLE ${destinationTableSql(settings, plan)}`);
      plan.resetDone = true;
    }
    return;
  }

  let staged = stages.get(key);
  const hasRows = staged !== undefined && staged.rows > 0;
  if (!hasRows && (plan.replacement !== undefined || !plan.overwrite && !plan.fullRefreshDedup)) {
    if (staged) {
      await finishAndDeleteStage(staged);
      stages.delete(key);
    }
    return;
  }
  if (!staged) {
    staged = createStagedFile(storage as Storage, bucket as string, prefix, plan, signal);
    stages.set(key, staged);
  }
  await finishStagedFile(staged);
  stages.delete(key);
  try {
    await ensureDestinationTable(plan);
    if (plan.configured.destination_sync_mode === 'append_dedup') {
      if (plan.fullRefreshDedup && !plan.resetDone) {
        await runQuery(client, settings, `TRUNCATE TABLE ${destinationTableSql(settings, plan)}`);
        plan.resetDone = true;
      }
      if (staged.rows > 0) await mergeStagedRows(client, settings, plan, staged, bucket as string);
    } else if (plan.encodeTransport !== undefined) {
      if (staged.rows > 0) await mergeStagedRows(client, settings, plan, staged, bucket as string);
      if (plan.overwrite) plan.overwriteLoaded = true;
    } else {
      const writeDisposition = plan.overwrite && !plan.overwriteLoaded && plan.replacement === undefined
        ? 'WRITE_TRUNCATE' : 'WRITE_APPEND';
      await destinationTable(plan).load(gcsUri(bucket as string, staged.file.name), {
        sourceFormat: 'NEWLINE_DELIMITED_JSON',
        createDisposition: 'CREATE_IF_NEEDED',
        writeDisposition,
        schema: { fields: (plan.destinationFields ?? plan.fields).map(bigQueryLoadField) },
        schemaUpdateOptions: ['ALLOW_FIELD_ADDITION'],
        ...(settings.location === undefined ? {} : { location: settings.location }),
      });
      if (plan.overwrite) plan.overwriteLoaded = true;
    }
  } finally {
    await staged.file.delete({ ignoreNotFound: true }).catch(() => undefined);
  }
}

async function mergeStagedRows(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plan: DestinationStream,
  staged: StagedFile,
  bucket: string,
): Promise<void> {
  const temporaryId = `_airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
  const dedup = plan.configured.destination_sync_mode === 'append_dedup';
  const temporaryFields = dedup ? dedupTemporaryFields(plan) : plan.transportFields;
  const [temporary] = await plan.table.dataset.createTable(temporaryId, {
    schema: { fields: temporaryFields },
    expirationTime: String(Date.now() + stagingLifetimeMs),
  });
  try {
    await temporary.load(gcsUri(bucket, staged.file.name), {
      sourceFormat: 'NEWLINE_DELIMITED_JSON',
      createDisposition: 'CREATE_NEVER',
      writeDisposition: 'WRITE_APPEND',
      schema: { fields: temporaryFields },
      ...(settings.location === undefined ? {} : { location: settings.location }),
    });
    if (dedup) await mergeTemporaryRows(client, settings, plan, temporary);
    else await insertTemporaryRows(client, settings, plan, temporary);
  } finally {
    await temporary.delete({ ignoreNotFound: true }).catch(() => undefined);
  }
}

function bigQueryLoadField(field: TableField): TableField {
  return {
    name: tableFieldName(field),
    ...(field.type === undefined ? {} : { type: field.type }),
    ...(field.mode === undefined ? {} : { mode: field.mode }),
    ...(field.rangeElementType === undefined ? {} : { rangeElementType: field.rangeElementType }),
    ...(field.fields === undefined ? {} : { fields: field.fields.map(bigQueryLoadField) }),
  };
}

function bigQueryProjection(fields: TableField[], targetFields: TableField[], decodeJson: boolean): string {
  let sequence = 0;
  const project = (field: TableField, target: TableField, value: string, projectRepeated = true): string => {
    if (field.mode?.toUpperCase() === 'REPEATED' && projectRepeated) {
      const index = sequence++;
      const element = `_airbyte_element_${index}`;
      const offset = `_airbyte_offset_${index}`;
      return `IF(${value} IS NULL, NULL, ARRAY(SELECT ${project(field, target, element, false)} FROM UNNEST(${value}) AS ${element} WITH OFFSET AS ${offset} ORDER BY ${offset}))`;
    }
    const type = canonicalBigQueryType(field.type);
    if (type === 'JSON' && decodeJson) return `PARSE_JSON(${value})`;
    if (type !== 'RECORD') return value;
    const source = new Map((field.fields ?? []).map((child) => [tableFieldName(child), child]));
    const children = (target.fields ?? []).map((child) => {
      const childName = tableFieldName(child);
      const name = quoteIdentifier(childName);
      const original = source.get(childName);
      if (original !== undefined) return `${project(original, child, `${value}.${name}`)} AS ${name}`;
      if (child.mode?.toUpperCase() === 'REQUIRED') {
        throw new ConfigurationError(`BigQuery column ${childName} is required by the destination`);
      }
      const type = bigQuerySqlFieldType(child);
      return `${child.mode?.toUpperCase() === 'REPEATED' ? `${type}[]` : `CAST(NULL AS ${type})`} AS ${name}`;
    });
    return `IF(${value} IS NULL, NULL, STRUCT(${children.join(', ')}))`;
  };
  const targets = new Map(targetFields.map((field) => [tableFieldName(field), field]));
  return fields.map((field) => {
    const fieldName = tableFieldName(field);
    const target = targets.get(fieldName);
    if (target === undefined) throw new ConfigurationError(`BigQuery destination column ${fieldName} is missing`);
    const name = quoteIdentifier(fieldName);
    return `${project(field, target, `_airbyte_source.${name}`)} AS ${name}`;
  }).join(', ');
}

function bigQuerySqlFieldType(field: TableField): string {
  const type = canonicalBigQueryType(field.type);
  let sqlType: string;
  if (type === 'RECORD') {
    if (!field.fields?.length) throw new ConfigurationError('BigQuery record schema is incomplete');
    sqlType = `STRUCT<${field.fields.map((child) => `${quoteIdentifier(tableFieldName(child))} ${bigQuerySqlFieldType(child)}`).join(', ')}>`;
  } else if (type === 'RANGE') {
    const element = bigQueryRangeElementType(field.rangeElementType?.type, tableFieldName(field));
    sqlType = `RANGE<${element}>`;
  } else {
    const supported = new Set(['STRING', 'BYTES', 'INT64', 'FLOAT64', 'BOOL', 'NUMERIC', 'BIGNUMERIC',
      'DATE', 'DATETIME', 'TIME', 'TIMESTAMP', 'GEOGRAPHY', 'JSON', 'INTERVAL']);
    if (!supported.has(type)) throw new ConfigurationError(`Unsupported BigQuery column type ${type}`);
    sqlType = type;
  }
  return field.mode?.toUpperCase() === 'REPEATED' ? `ARRAY<${sqlType}>` : sqlType;
}

async function insertTemporaryRows(
  client: BigQuery, settings: BigQueryConfiguration, plan: DestinationStream, temporary: Table,
): Promise<void> {
  if (!temporary.id) throw new ConfigurationError('BigQuery staging table does not include a table ID');
  const source = tableSql(settings.projectId, settings.datasetId as string, temporary.id);
  const columns = plan.fields.map((field) => quoteIdentifier(tableFieldName(field))).join(', ');
  const projection = bigQueryProjection(plan.fields, plan.destinationFields ?? plan.fields, true);
  await runQuery(client, settings,
    `INSERT INTO ${destinationTableSql(settings, plan)} (${columns}) SELECT ${projection} FROM ${source} AS _airbyte_source`,
  );
}

async function mergeTemporaryRows(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plan: DestinationStream,
  temporary: Table,
): Promise<void> {
  const target = destinationTableSql(settings, plan);
  const temporaryId = temporary.id;
  if (!temporaryId) throw new ConfigurationError('BigQuery staging table does not include a table ID');
  const temporarySource = tableSql(settings.projectId, settings.datasetId as string, temporaryId);
  const projection = bigQueryProjection(plan.fields, plan.destinationFields ?? plan.fields, plan.encodeTransport !== undefined);
  const source = `(SELECT ${projection}, _airbyte_source._airbyte_sequence FROM ${temporarySource} AS _airbyte_source)`;
  const partition = plan.primaryKey.map((key) => {
    const identifier = quoteIdentifier(key);
    const type = plan.fields.find((field) => field.name === key)?.type?.toUpperCase();
    return type === 'FLOAT64' || type === 'FLOAT'
      ? `IF(${identifier} = 0, '0', FORMAT('%.17g', ${identifier}))` : identifier;
  }).join(', ');
  const columns = plan.activeChange?.columns ?? plan.fields.map(tableFieldName);
  const onClause = plan.primaryKey.map((key) => {
    const field = quoteIdentifier(key);
    return `T.${field} IS NOT DISTINCT FROM S.${field}`;
  }).join(' AND ');
  const latest = `(SELECT * FROM ${source} QUALIFY ROW_NUMBER() OVER (PARTITION BY ${partition} ORDER BY _airbyte_sequence DESC) = 1)`;
  if (plan.activeChange?.deleted) {
    await runQuery(client, settings, `MERGE ${target} T USING ${latest} S ON ${onClause} WHEN MATCHED THEN DELETE`);
    return;
  }
  const updates = columns.filter((column) => !plan.primaryKey.includes(column));
  const matched = updates.length === 0 ? '' : ` WHEN MATCHED THEN UPDATE SET ${updates.map((column) => `T.${quoteIdentifier(column)} = S.${quoteIdentifier(column)}`).join(', ')}`;
  const insertColumns = columns.map(quoteIdentifier).join(', ');
  const insertValues = columns.map((column) => `S.${quoteIdentifier(column)}`).join(', ');
  const merge = `MERGE ${target} T USING ${latest} S ON ${onClause}${matched} WHEN NOT MATCHED THEN INSERT (${insertColumns}) VALUES (${insertValues})`;
  const partial = plan.activeChange !== undefined && plan.fields.map(tableFieldName)
    .some((column) => !column.startsWith('_ab_cdc_') && !columns.includes(column));
  if (partial) {
    const key = quoteIdentifier(plan.primaryKey[0]!);
    await runQuery(client, settings,
      `BEGIN TRANSACTION; SELECT IF(COUNT(*) = 0, TRUE, ERROR('BigQuery CDC update has no destination baseline. Reset the source state and run a new snapshot.')) FROM ${latest} S LEFT JOIN ${target} T ON ${onClause} WHERE T.${key} IS NULL; ${merge}; COMMIT TRANSACTION;`,
    );
  } else {
    await runQuery(client, settings, merge);
  }
}

async function writeInsertBatch(
  client: BigQuery,
  settings: BigQueryConfiguration,
  plan: DestinationStream,
  rows: JsonObject[],
): Promise<void> {
  await ensureDestinationTable(plan);
  const dedup = plan.configured.destination_sync_mode === 'append_dedup';
  if (dedup || plan.encodeTransport !== undefined) {
    let temporary = plan.temporaryTable;
    if (!temporary) {
      const temporaryFields = dedup ? dedupTemporaryFields(plan) : plan.transportFields;
      const temporaryId = `_airbyte_tmp_${randomUUID().replaceAll('-', '')}`;
      const expiresAt = Date.now() + stagingLifetimeMs;
      [temporary] = await plan.table.dataset.createTable(temporaryId, {
        schema: { fields: temporaryFields }, expirationTime: String(expiresAt),
      });
      plan.temporaryTable = temporary;
      plan.temporaryExpiresAt = expiresAt;
    } else if (plan.temporaryExpiresAt !== undefined && plan.temporaryExpiresAt < Date.now() + stagingLifetimeMs / 2) {
      const expiresAt = Date.now() + stagingLifetimeMs;
      await temporary.setMetadata({ expirationTime: String(expiresAt) });
      plan.temporaryExpiresAt = expiresAt;
    }
    const stagedRows = dedup ? rows.map((row) => ({ ...row, _airbyte_sequence: plan.sequence++ })) : rows;
    await temporary.insert(stagedRows, {
      createInsertId: true,
      partialRetries: 3,
      skipInvalidRows: false,
      schema: { fields: dedup ? dedupTemporaryFields(plan) : plan.transportFields },
    });
    return;
  }
  if ((plan.overwrite || plan.fullRefreshDedup) && !plan.resetDone) {
    await runQuery(client, settings, `TRUNCATE TABLE ${destinationTableSql(settings, plan)}`);
    plan.resetDone = true;
  }
  if (rows.length === 0) return;
  await destinationTable(plan).insert(rows, {
    createInsertId: true,
    partialRetries: 3,
    skipInvalidRows: false,
    schema: { fields: plan.fields },
  });
}

function dedupTemporaryFields(plan: DestinationStream): TableField[] {
  return [...plan.transportFields, { name: '_airbyte_sequence', type: 'INT64', mode: 'REQUIRED' }];
}

function createStagedFile(
  storage: Storage,
  bucket: string,
  prefix: string,
  plan: DestinationStream,
  signal?: AbortSignal,
): StagedFile {
  throwIfAborted(signal);
  const name = `${prefix}/${safeObjectSegment(plan.table.dataset.id ?? 'dataset')}/${safeObjectSegment(plan.tableId)}/${randomUUID()}.ndjson`;
  const file = storage.bucket(bucket).file(name);
  const stream = file.createWriteStream({
    resumable: false,
    metadata: { contentType: 'application/x-ndjson' },
  });
  let removeAbortListener: (() => void) | undefined;
  if (signal) {
    const abortStage = (): void => { stream.destroy(abortReason(signal)); };
    signal.addEventListener('abort', abortStage, { once: true });
    removeAbortListener = () => signal.removeEventListener('abort', abortStage);
  }
  const done = finished(stream).finally(() => removeAbortListener?.());
  void done.catch(() => undefined);
  return { file, stream, done, rows: 0, ...(removeAbortListener === undefined ? {} : { removeAbortListener }) };
}

async function writeStagedRecord(stage: StagedFile, data: JsonObject, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  const chunk = `${JSON.stringify(data)}\n`;
  if (!stage.stream.write(chunk)) await once(stage.stream, 'drain');
  stage.rows += 1;
}

async function finishStagedFile(stage: StagedFile): Promise<void> {
  if (!stage.stream.writableEnded) stage.stream.end();
  await stage.done;
}

async function finishAndDeleteStage(stage: StagedFile): Promise<void> {
  await finishStagedFile(stage).catch(() => undefined);
  await stage.file.delete({ ignoreNotFound: true }).catch(() => undefined);
}

async function createBigQueryClient(settings: BigQueryConfiguration, signal?: AbortSignal): Promise<BigQuery> {
  const { BigQuery } = await import('@google-cloud/bigquery').catch(connectorDriverError('bigquery'));
  throwIfAborted(signal);
  return new BigQuery({
    projectId: settings.jobProjectId,
    ...(settings.credentials === undefined ? {} : { credentials: settings.credentials }),
    ...(settings.location === undefined ? {} : { location: settings.location }),
  });
}

function createStorageClient(settings: BigQueryConfiguration): Storage {
  const options: StorageOptions = {
    projectId: settings.jobProjectId,
    ...(settings.credentials === undefined ? {} : { credentials: settings.credentials }),
  };
  return new Storage(options);
}

function parseBigQueryConfiguration(config: JsonObject, destination = false): BigQueryConfiguration {
  const projectId = requiredString(config, 'project_id');
  const datasetId = destination ? requiredString(config, 'dataset_id') : optionalString(config, 'dataset_id');
  const jobProjectId = optionalString(config, 'job_project_id') ?? projectId;
  const location = destination ? requiredString(config, 'dataset_location') : optionalString(config, 'dataset_location');
  let credentials: JWTInput | undefined;
  const credentialsJson = optionalString(config, 'credentials_json');
  if (credentialsJson !== undefined) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(credentialsJson);
    } catch (error) {
      throw new ConfigurationError('BigQuery credentials_json must contain valid JSON', { cause: error });
    }
    if (!isObject(parsed) || parsed.type !== 'service_account'
      || typeof parsed.client_email !== 'string' || typeof parsed.private_key !== 'string') {
      throw new ConfigurationError('BigQuery credentials_json must contain a service-account key');
    }
    credentials = parsed as JWTInput;
  }
  return {
    projectId,
    jobProjectId,
    ...(datasetId === undefined ? {} : { datasetId }),
    ...(location === undefined ? {} : { location }),
    ...(credentials === undefined ? {} : { credentials }),
  };
}

function loadingMethod(config: JsonObject): 'gcs_staging' | 'batched_inserts' {
  const method = optionalString(config, 'loading_method') ?? 'gcs_staging';
  if (method !== 'gcs_staging' && method !== 'batched_inserts') {
    throw new ConfigurationError('BigQuery loading_method must be gcs_staging or batched_inserts');
  }
  if (method === 'gcs_staging') requiredString(config, 'gcs_bucket');
  return method;
}

async function runQuery(client: BigQuery, settings: BigQueryConfiguration, query: string, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  const [job] = await client.createQueryJob({
    query,
    useLegacySql: false,
    ...(settings.location === undefined ? {} : { location: settings.location }),
  });
  const cancel = (): void => { void job.cancel().catch(() => undefined); };
  signal?.addEventListener('abort', cancel, { once: true });
  if (signal?.aborted) cancel();
  try {
    await job.getQueryResults({ maxResults: 1 });
    throwIfAborted(signal);
  } catch (error) {
    throwIfAborted(signal);
    throw error;
  } finally {
    signal?.removeEventListener('abort', cancel);
  }
}

function qualifiedTable(projectId: string, datasetId: string, tableId: string): string {
  return `\`${escapeIdentifier(projectId)}.${escapeIdentifier(datasetId)}.${escapeIdentifier(tableId)}\``;
}

function tableSql(projectId: string, datasetId: string, tableId: string): string {
  return qualifiedTable(projectId, datasetId, tableId);
}

function quoteIdentifier(value: string): string {
  return `\`${escapeIdentifier(value)}\``;
}

function escapeIdentifier(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('`', '\\`');
}

function gcsUri(bucket: string, objectName: string): string {
  return `gs://${bucket}/${objectName.split('/').map(encodeURIComponent).join('/')}`;
}

function gcsObjectPrefix(value: string): string {
  const prefix = value.trim().replace(/^\/+|\/+$/gu, '');
  if (prefix.includes('*') || prefix.includes('\0')) {
    throw new ConfigurationError('BigQuery gcs_path_prefix must not contain wildcards or null characters');
  }
  return prefix.length > 0 ? prefix : 'airbyte/bigquery';
}

function safeObjectSegment(value: string): string {
  return value.replace(/[^A-Za-z0-9_.-]/gu, '_').slice(0, 100) || 'stream';
}

function relationKey(datasetId: string, tableId: string): string {
  return `${datasetId}.${tableId}`;
}

function streamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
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

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isAlreadyExists(error: unknown): boolean {
  return isObject(error) && (error.code === 409 || error.code === '409' || error.code === 'ALREADY_EXISTS');
}

function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}

function abortReason(signal?: AbortSignal): Error {
  if (signal?.reason instanceof Error) return signal.reason;
  return new Error('BigQuery connector operation was aborted');
}
