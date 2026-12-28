import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import { AssumeRoleCommand, GetCallerIdentityCommand, STSClient } from '@aws-sdk/client-sts';
import { defaultProvider } from '@aws-sdk/credential-provider-node';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { alwaysTrue } from 'iceberg-typescript/expressions';
import { connectGlueCatalog } from 'iceberg-typescript/glue';
import type { GlueCatalogOptions } from 'iceberg-typescript/glue';
import { RestCatalog } from 'iceberg-typescript/rest';
import type { RestCatalogConnectOptions, RestTable } from 'iceberg-typescript/rest';
import type { S3Credentials } from 'iceberg-typescript/s3';
import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { getJsonProperty } from '../core/json-value.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import { normalizedColumns } from './s3-data-lake-columns.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  DestinationCatalog,
  DestinationOperation,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

type CatalogKind = 'REST' | 'Nessie' | 'Polaris' | 'AWS Glue';
type AwsAuthentication =
  | { method: 'access_key'; accessKeyId: string; secretAccessKey: string; sessionToken?: string }
  | { method: 'default_credentials' }
  | { method: 'iam_role'; roleArn: string; externalId?: string };

interface DestinationSettings {
  catalogKind: CatalogKind;
  catalog: JsonObject;
  bucket: string;
  region: string;
  warehouseLocation: string;
  s3Endpoint?: string;
  awsAuthentication: AwsAuthentication;
  defaultNamespace: string[];
  mainBranchName: string;
  normalizeColumnNames: boolean;
  structObjects: boolean;
  flushBatchSizeMb: number;
  currentState: boolean;
}

type ValueMapping = { type: TypeDefinition } & (
  | { kind: 'primitive' | 'json' }
  | { kind: 'list'; element: ValueMapping }
  | { kind: 'struct'; fields: FieldMapping[]; names: Set<string> }
);

interface FieldMapping {
  sourceName: string;
  targetName: string;
  doc?: string;
  value: ValueMapping;
  required: boolean;
  nullable: boolean;
}

interface IcebergStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  identifier: { namespace: string[]; name: string };
  fields: FieldMapping[];
  primaryKey: string[];
  table: RestTable;
  mode: 'append' | 'overwrite' | 'append_dedup';
  fullRefreshDedup: boolean;
  cdc?: { deletedAt: string | undefined; acceptsTruncate: boolean; truncated: boolean };
  buffer: Record<string, unknown>[];
  pendingBytes: number;
  writeBranch?: string;
  stagingBranch?: string;
  branchNeedsCreation: boolean;
  newlyCreated: boolean;
}

interface CatalogConnection {
  catalog: RestCatalog;
  close(): void;
}

const authSpecification: JsonObject = {
  type: 'object',
  title: 'AWS Authentication',
  oneOf: [
    {
      type: 'object',
      title: 'Access Key',
      required: ['method', 'access_key_id', 'secret_access_key'],
      additionalProperties: false,
      properties: {
        method: { type: 'string', const: 'access_key' },
        access_key_id: { type: 'string', minLength: 1, title: 'AWS Access Key ID' },
        secret_access_key: { type: 'string', minLength: 1, title: 'AWS Secret Access Key', airbyte_secret: true },
        session_token: { type: 'string', title: 'AWS Session Token', airbyte_secret: true },
      },
    },
    {
      type: 'object',
      title: 'Default AWS Credentials',
      required: ['method'],
      additionalProperties: false,
      properties: { method: { type: 'string', const: 'default_credentials' } },
    },
    {
      type: 'object',
      title: 'IAM Role',
      required: ['method', 'role_arn'],
      additionalProperties: false,
      properties: {
        method: { type: 'string', const: 'iam_role' },
        role_arn: { type: 'string', minLength: 1, title: 'Role ARN' },
        external_id: { type: 'string', title: 'External ID', airbyte_secret: true },
      },
    },
  ],
};

const catalogTypeSpecification: JsonObject = {
  type: 'object',
  title: 'Catalog Type',
  oneOf: [
    {
      type: 'object',
      title: 'REST',
      required: ['type', 'catalog_uri'],
      additionalProperties: false,
      properties: {
        type: { type: 'string', const: 'REST' },
        catalog_uri: { type: 'string', format: 'uri', title: 'REST Catalog URI' },
        warehouse: { type: 'string', title: 'Catalog Warehouse' },
        token: { type: 'string', title: 'Bearer Token', airbyte_secret: true },
      },
    },
    {
      type: 'object',
      title: 'Nessie',
      required: ['type', 'catalog_uri'],
      additionalProperties: false,
      properties: {
        type: { type: 'string', const: 'Nessie' },
        catalog_uri: { type: 'string', format: 'uri', title: 'Nessie Catalog URI' },
        warehouse: { type: 'string', title: 'Warehouse' },
        token: { type: 'string', title: 'Access Token', airbyte_secret: true },
      },
    },
    {
      type: 'object',
      title: 'Polaris',
      required: ['type', 'catalog_uri', 'catalog_name', 'client_id', 'client_secret'],
      additionalProperties: false,
      properties: {
        type: { type: 'string', const: 'Polaris' },
        catalog_uri: { type: 'string', format: 'uri', title: 'Polaris Server URI' },
        catalog_name: { type: 'string', minLength: 1, title: 'Catalog Name' },
        client_id: { type: 'string', minLength: 1, title: 'Client ID' },
        client_secret: { type: 'string', minLength: 1, title: 'Client Secret', airbyte_secret: true },
        oauth_scope: { type: 'string', title: 'OAuth Scope', default: 'PRINCIPAL_ROLE:catalog_admin' },
        oauth2_server_uri: { type: 'string', format: 'uri', title: 'OAuth2 Server URI' },
        realm: { type: 'string', title: 'Polaris Realm' },
      },
    },
    {
      type: 'object',
      title: 'AWS Glue',
      required: ['type'],
      additionalProperties: false,
      properties: {
        type: { type: 'string', const: 'AWS Glue' },
        catalog_id: { type: 'string', title: 'Catalog ID' },
      },
    },
  ],
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  supportsNamespaces: true,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/s3-data-lake',
  connectionSpecification: {
    type: 'object',
    title: 'S3 Data Lake Connection Configuration',
    required: ['catalog_type', 's3_bucket_name', 's3_bucket_region', 'warehouse_location', 'aws_authentication'],
    additionalProperties: false,
    properties: {
      catalog_type: catalogTypeSpecification,
      s3_bucket_name: { type: 'string', minLength: 1, title: 'S3 Bucket Name' },
      s3_bucket_region: { type: 'string', minLength: 1, title: 'S3 Bucket Region' },
      warehouse_location: { type: 'string', minLength: 1, title: 'Warehouse Location' },
      s3_endpoint: { type: 'string', format: 'uri', title: 'S3 Endpoint' },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        title: 'Allow HTTP for private services',
        description: 'Allow catalog, OAuth, and S3 requests to use HTTP with trusted private or local services.',
      },
      aws_authentication: authSpecification,
      default_namespace: { type: 'string', minLength: 1, default: 'default', title: 'Default Namespace' },
      main_branch_name: { type: 'string', minLength: 1, default: 'main', title: 'Main Branch Name' },
      normalize_column_names: { type: 'boolean', default: false, title: 'Normalize Column Names' },
      object_mode: {
        type: 'string', enum: ['json', 'struct'], default: 'json', title: 'Nested Objects',
        description: 'Use struct to write declared object properties as queryable Iceberg fields, including objects in lists.',
      },
      cdc_mode: {
        type: 'string', enum: ['preserve', 'current_state'], default: 'preserve', title: 'CDC Mode',
        description: 'Apply declared delete and truncate markers in incremental append-dedup syncs with current_state.',
      },
      flush_batch_size_mb: { type: 'integer', minimum: 1, maximum: 512, default: 16, title: 'Flush Batch Size (MB)' },
    },
  },
};

export class S3DataLakeDestination implements AirbyteDestination {
  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<DestinationCatalog> {
    throwIfAborted(signal);
    const settings = parseDestinationSettings(config);
    const connection = await connectCatalog(settings, signal);
    try {
      const namespace = catalogNamespace(settings);
      const identifiers = await connection.catalog.listTables(
        namespace,
        signal === undefined ? {} : { signal },
      );
      const operations: DestinationOperation[] = [];
      for (const identifier of identifiers) {
        throwIfAborted(signal);
        const table = await connection.catalog.loadTable(identifier, { signal });
        const jsonSchema = icebergTableJsonSchema(table);
        const matchingKeys = icebergIdentifierPaths(table);
        const syncModes: DestinationOperation['sync_mode'][] = matchingKeys.length > 0
          ? ['append', 'overwrite', 'append_dedup']
          : ['append', 'overwrite'];
        for (const syncMode of syncModes) {
          operations.push({
            object_name: identifier.name,
            sync_mode: syncMode,
            json_schema: structuredClone(jsonSchema),
            ...(matchingKeys.length === 0 ? {} : { matching_keys: matchingKeys }),
          });
        }
      }
      return { operations };
    } finally {
      connection.close();
    }
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: CatalogConnection | undefined;
    try {
      const settings = parseDestinationSettings(config);
      connection = await connectCatalog(settings, signal);
      await connection.catalog.listNamespaces();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'S3 Data Lake could not connect to the Iceberg catalog: ' + errorMessage(error),
      };
    } finally {
      connection?.close();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseDestinationSettings(config);
    const connection = await connectCatalog(settings, signal);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const identifier = tableIdentifier(configured, settings);
        if (await connection.catalog.tableExists(identifier)) {
          await connection.catalog.dropTable(identifier, { purge: true, signal });
        }
      }
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('S3 Data Lake clear could not complete', { cause: error });
    } finally {
      connection.close();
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
    const settings = parseDestinationSettings(config);
    const connection = await connectCatalog(settings, signal);
    const streams: IcebergStream[] = [];
    try {
      await createStreamPlans(connection.catalog, catalog, settings, streams, signal);
      const byStream = new Map(streams.map((stream) => [stream.key, stream]));
      using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
      const deferCheckpoints = streams.some((stream) => isTruncate(stream) || stream.branchNeedsCreation);
      const batchLimitBytes = settings.flushBatchSizeMb * 1024 * 1024;

      const flushStream = async (stream: IcebergStream): Promise<void> => {
        if (stream.buffer.length === 0 && !stream.cdc?.truncated) return;
        throwIfAborted(signal);
        const rows = stream.buffer.splice(0, stream.buffer.length);
        stream.pendingBytes = 0;
        if (stream.cdc) {
          await mergeChanges(stream, stream.cdc, rows, signal);
          stream.cdc.truncated = false;
          return;
        }
        const deduplicated = stream.mode === 'append_dedup' || stream.fullRefreshDedup
          ? deduplicateRows(rows, stream.primaryKey)
          : rows;
        if (deduplicated.length === 0) return;
        if (stream.mode === 'append_dedup' || stream.fullRefreshDedup) {
          stream.table = await stream.table.mergeInto(deduplicated, {
            keys: stream.primaryKey,
            ...(stream.writeBranch === undefined ? {} : { branch: stream.writeBranch }),
            ...(signal === undefined ? {} : { signal }),
          });
        } else {
          stream.table = await stream.table.append(deduplicated, {
            ...(stream.writeBranch === undefined ? {} : { branch: stream.writeBranch }),
            ...(signal === undefined ? {} : { signal }),
          });
        }
      };

      const flushAll = async (): Promise<void> => {
        for (const stream of streams) {
          throwIfAborted(signal);
          await flushStream(stream);
        }
      };

      for (const stream of streams) {
        throwIfAborted(signal);
        if (isTruncate(stream) && !stream.newlyCreated) {
          const current = stream.table.refs()[stream.writeBranch ?? settings.mainBranchName]
            ?? stream.table.refs().main;
          const snapshotId = current?.['snapshot-id'];
          if (snapshotId !== undefined) {
            stream.stagingBranch = `airbyte_staging_${randomUUID().replaceAll('-', '')}`;
            await connection.catalog.setRef(
              stream.identifier,
              stream.stagingBranch,
              snapshotId,
              'branch',
              signal === undefined ? {} : { signal },
            );
            stream.writeBranch = stream.stagingBranch;
            stream.table = await stream.table.deleteWhere(alwaysTrue(), {
              branch: stream.writeBranch,
              ...(signal === undefined ? {} : { signal }),
            });
          }
        }
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const stream = byStream.get(streamDescriptorKey(message.record.stream, message.record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(
              'S3 Data Lake received an unconfigured stream: ' + message.record.stream,
            );
          }
          const data = projectAirbyteRecordData(message.record.data, stream.configured.stream.json_schema);
          if (stream.cdc?.acceptsTruncate && data._ab_cdc_truncate === true) {
            // A truncate supersedes all earlier records in this uncommitted batch.
            stream.buffer.length = 0;
            stream.pendingBytes = 0;
            stream.cdc.truncated = true;
            continue;
          }
          const row = mapRecord(data, stream.fields, stream.primaryKey);
          assertPrimaryKeyData(stream, row);
          const bytes = Buffer.byteLength(JSON.stringify(row, bigintJsonReplacer));
          if (stream.buffer.length > 0 && stream.pendingBytes + bytes > batchLimitBytes) {
            await flushStream(stream);
          }
          stream.buffer.push(row);
          stream.pendingBytes += bytes;
        } else if (message.type === 'STATE') {
          await flushAll();
          if (deferCheckpoints) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      await flushAll();
      for (const stream of streams) {
        throwIfAborted(signal);
        if (stream.stagingBranch !== undefined) {
          const latest = await connection.catalog.loadTable(stream.identifier, { signal });
          const stageSnapshotId = latest.refs()[stream.stagingBranch]?.['snapshot-id'];
          if (stageSnapshotId === undefined) {
            throw new SyncError(`S3 Data Lake did not produce a snapshot for ${stream.identifier.name}`);
          }
          await connection.catalog.setRef(
            stream.identifier,
            settings.mainBranchName,
            stageSnapshotId,
            'branch',
            signal === undefined ? {} : { signal },
          );
          await connection.catalog.removeRef(stream.identifier, stream.stagingBranch, { signal });
        } else if (stream.branchNeedsCreation) {
          const latest = await connection.catalog.loadTable(stream.identifier, { signal });
          const snapshotId = latest.currentSnapshot()?.['snapshot-id'];
          if (snapshotId !== undefined) {
            await connection.catalog.setRef(
              stream.identifier,
              settings.mainBranchName,
              snapshotId,
              'branch',
              signal === undefined ? {} : { signal },
            );
          }
        }
      }
      for (const state of deferredStates) yield state;
    } catch (error) {
      await cleanupIncompleteWrite(connection.catalog, streams);
      throwIfAborted(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('S3 Data Lake write could not complete', { cause: error });
    } finally {
      connection.close();
    }
  }
}

async function createStreamPlans(
  catalog: RestCatalog,
  configuredCatalog: ConfiguredAirbyteCatalog,
  settings: DestinationSettings,
  streams: IcebergStream[],
  signal?: AbortSignal,
): Promise<void> {
  const seen = new Set<string>();
  const plans = [];
  // Resolve every source mapping before changing any destination schema.
  for (const configured of configuredCatalog.streams) {
    throwIfAborted(signal);
    const mode = configured.destination_sync_mode;
    if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
      throw new ConfigurationError(`S3 Data Lake does not support ${mode} sync mode`);
    }
    const identifier = tableIdentifier(configured, settings);
    const tableKey = JSON.stringify([identifier.namespace, identifier.name]);
    if (seen.has(tableKey)) {
      throw new ConfigurationError(`Multiple streams target Iceberg table ${identifier.namespace.join('.')}.${identifier.name}`);
    }
    seen.add(tableKey);
    const existing = await catalog.tableExists(identifier, { signal })
      ? await catalog.loadTable(identifier, { signal }) : undefined;
    const fields = createFieldMappings(configured, settings, existing);
    const primaryKey = configuredPrimaryKey(configured, fields, mode);
    const schema = defineSchema(icebergFields(fields), { identifierFields: primaryKey });
    plans.push({ configured, mode, identifier, fields, primaryKey, schema, existing });
  }
  for (const { configured, mode, identifier, fields, primaryKey, schema, existing } of plans) {
    throwIfAborted(signal);
    let table: RestTable;
    if (existing) {
      table = await existing.updateSchema((update) => {
        update.setIdentifierFields([]);
        const nextNames = new Set(fields.map((field) => field.targetName));
        for (const field of existing.schema.fields) {
          if (!nextNames.has(field.name)) update.deleteColumn(field.name);
        }
        update.unionByNameWith(schema);
        // Iceberg treats requireColumn as an incompatible change, even on an existing required key.
        for (const key of primaryKey) {
          if (!existing.schema.fields.some((field) => field.name === key && field.required)) update.requireColumn(key);
        }
        update.setIdentifierFields(primaryKey);
      }, signal === undefined ? {} : { signal });
    } else {
      for (let index = 1; index <= identifier.namespace.length; index += 1) {
        const namespace = identifier.namespace.slice(0, index);
        if (!await catalog.namespaceExists(namespace)) {
          await catalog.createNamespace(namespace, {}, signal === undefined ? {} : { signal });
        }
      }
      table = await catalog.createTable(
        identifier,
        schema,
        {
          location: tableLocation(settings, identifier),
          ...(signal === undefined ? {} : { signal }),
        },
      );
    }
    const mainRef = table.refs()[settings.mainBranchName] ?? table.refs().main;
    const mainSnapshotId = mainRef?.['snapshot-id'];
    let writeBranch: string | undefined = settings.mainBranchName;
    let branchNeedsCreation = false;
    if (mainSnapshotId === undefined) {
      writeBranch = undefined;
      branchNeedsCreation = settings.mainBranchName !== 'main';
    } else if (table.refs()[settings.mainBranchName] === undefined) {
      await catalog.setRef(
        identifier,
        settings.mainBranchName,
        mainSnapshotId,
        'branch',
        signal === undefined ? {} : { signal },
      );
    }
    streams.push({
      configured,
      key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
      identifier,
      fields,
      primaryKey,
      table,
      mode,
      fullRefreshDedup: mode === 'append_dedup' && configured.sync_mode === 'full_refresh',
      ...(settings.currentState && mode === 'append_dedup' && configured.sync_mode === 'incremental'
        ? { cdc: {
          deletedAt: fields.find((field) => field.sourceName === '_ab_cdc_deleted_at')?.targetName,
          acceptsTruncate: fields.some((field) => field.sourceName === '_ab_cdc_truncate'),
          truncated: false,
        } } : {}),
      buffer: [],
      pendingBytes: 0,
      ...(writeBranch === undefined ? {} : { writeBranch }),
      branchNeedsCreation,
      newlyCreated: existing === undefined,
    });
  }
}

async function cleanupIncompleteWrite(catalog: RestCatalog, streams: IcebergStream[]): Promise<void> {
  for (const stream of streams) {
    if (stream.stagingBranch !== undefined) {
      try {
        await catalog.removeRef(stream.identifier, stream.stagingBranch);
      } catch {
        // Keep the original write error while attempting best-effort cleanup.
      }
    }
    if (stream.newlyCreated && isTruncate(stream)) {
      try {
        if (await catalog.tableExists(stream.identifier)) {
          await catalog.dropTable(stream.identifier, { purge: true });
        }
      } catch {
        // Keep the original write error while attempting best-effort cleanup.
      }
    }
  }
}

function createFieldMappings(
  configured: ConfiguredAirbyteStream,
  settings: DestinationSettings,
  existing: RestTable | undefined,
): FieldMapping[] {
  const schema = configured.stream.json_schema;
  const properties = objectValue(schema.properties, `schema for ${configured.stream.name}`) ?? {};
  const fields = objectFields(schema, properties, settings, 0, configured.stream.name, existing?.schema.fields);
  if (fields.length === 0) {
    throw new ConfigurationError(`S3 Data Lake stream ${configured.stream.name} has no top-level schema fields`);
  }
  return fields;
}

function icebergFields(fields: FieldMapping[]): FieldDefinition[] {
  return fields.map((field) => {
    const options = field.doc === undefined ? {} : { doc: field.doc };
    return field.required ? required(field.targetName, field.value.type, options)
      : optional(field.targetName, field.value.type, options);
  });
}

function objectFields(
  schema: JsonObject, properties: JsonObject, settings: DestinationSettings, depth: number,
  path: string, existing: RestTable['schema']['fields'] = [],
): FieldMapping[] {
  const requiredNames = new Set(Array.isArray(schema.required)
    ? schema.required.filter((value): value is string => typeof value === 'string')
    : []);
  const prior = new Map(existing.map(field => [field.name, field.type]));
  const columns = settings.normalizeColumnNames ? normalizedColumns(Object.keys(properties), existing, path) : undefined;
  const fields = Object.entries(properties).map(([sourceName, rawSchema]) => {
    const fieldSchema = objectValue(rawSchema, `schema field ${sourceName}`) ?? {};
    const column = columns?.get(sourceName);
    const targetName = column?.name ?? sourceName;
    const typeList = schemaTypes(fieldSchema.type);
    const nullable = typeList.includes('null');
    return {
      sourceName,
      targetName,
      ...(column && { doc: column.doc }),
      value: mapSchemaType(fieldSchema, settings, depth, `${path}.${sourceName}`, prior.get(targetName)),
      required: requiredNames.has(sourceName) && !nullable,
      nullable,
    };
  });
  for (const field of fields) {
    if (field.targetName.length === 0) {
      throw new ConfigurationError(`S3 Data Lake field ${field.sourceName} has an empty Iceberg name`);
    }
  }
  return fields;
}

function mapSchemaType(
  schema: JsonObject, settings: DestinationSettings, depth: number, path: string,
  existing: RestTable['schema']['fields'][number]['type'] | undefined,
): ValueMapping {
  const rawTypes = schemaTypes(schema.type).filter((type) => type !== 'null');
  if (rawTypes.length > 1 || rawTypes.length === 0) return { type: 'string', kind: 'json' };
  const rawType = rawTypes[0];
  const airbyteType = stringValue(schema.airbyte_type) ?? stringValue(schema['x-airbyte-type']);
  const depthLimit = settings.structObjects ? 32 : 3;
  if (rawType === 'object') {
    const properties = settings.structObjects && depth < depthLimit
      ? objectValue(schema.properties, 'nested object properties') : undefined;
    if (!properties || Object.keys(properties).length === 0) return { type: 'string', kind: 'json' };
    const previous = typeof existing === 'object' && existing.type === 'struct' ? existing.fields : undefined;
    const fields = objectFields(schema, properties, settings, depth + 1, path, previous);
    return {
      type: { type: 'struct', fields: icebergFields(fields) },
      kind: 'struct', fields, names: new Set(Object.keys(properties)),
    };
  }
  if (rawType === 'array') {
    const itemSchema = objectValue(schema.items, 'array item schema');
    if (itemSchema === undefined || depth >= depthLimit) return { type: 'string', kind: 'json' };
    const previous = typeof existing === 'object' && existing.type === 'list' ? existing.element : undefined;
    const element = mapSchemaType(itemSchema, settings, depth + 1, path + '[]', previous);
    return { type: { type: 'list', element: element.type, elementRequired: false }, kind: 'list', element };
  }
  if (airbyteType === 'date') return { type: 'date', kind: 'primitive' };
  if (airbyteType === 'time_with_timezone' || airbyteType === 'time_without_timezone') {
    return { type: 'time', kind: 'primitive' };
  }
  if (airbyteType === 'timestamp_with_timezone') return { type: 'timestamptz', kind: 'primitive' };
  if (airbyteType === 'timestamp_without_timezone') return { type: 'timestamp', kind: 'primitive' };
  switch (rawType) {
    case 'boolean': return { type: 'boolean', kind: 'primitive' };
    case 'integer': return { type: 'long', kind: 'primitive' };
    case 'number': return { type: 'double', kind: 'primitive' };
    case 'string':
      if (schema.format === 'date') return { type: 'date', kind: 'primitive' };
      if (schema.format === 'time') return { type: 'time', kind: 'primitive' };
      if (schema.format === 'date-time') return { type: 'timestamptz', kind: 'primitive' };
      return { type: 'string', kind: 'primitive' };
    default: return { type: 'string', kind: 'json' };
  }
}

function configuredPrimaryKey(
  configured: ConfiguredAirbyteStream,
  fields: FieldMapping[],
  mode: IcebergStream['mode'],
): string[] {
  if (mode !== 'append_dedup') return [];
  const rawPaths = configured.primary_key?.length
    ? configured.primary_key
    : configured.stream.source_defined_primary_key;
  if (!Array.isArray(rawPaths) || rawPaths.length === 0) {
    throw new ConfigurationError(`S3 Data Lake append_dedup stream ${configured.stream.name} requires a primary key`);
  }
  const primaryKey = rawPaths.map((rawPath) => {
    if (!Array.isArray(rawPath) || rawPath.length !== 1 || typeof rawPath[0] !== 'string') {
      throw new ConfigurationError(`S3 Data Lake primary keys for ${configured.stream.name} must use top-level fields`);
    }
    const field = fields.find((candidate) => candidate.sourceName === rawPath[0]);
    if (!field) throw new ConfigurationError(`S3 Data Lake primary key ${rawPath[0]} is missing from ${configured.stream.name}`);
    return field.targetName;
  });
  if (new Set(primaryKey).size !== primaryKey.length) {
    throw new ConfigurationError(`S3 Data Lake primary key for ${configured.stream.name} contains duplicates`);
  }
  for (const key of primaryKey) {
    const field = fields.find((candidate) => candidate.targetName === key);
    if (!field || field.nullable || field.value.kind !== 'primitive' || typeof field.value.type !== 'string'
      || !['string', 'boolean', 'long', 'double'].includes(field.value.type)) {
      throw new ConfigurationError(`S3 Data Lake primary key ${key} must be a required scalar`);
    }
    if (field.value.type === 'double') {
      field.value = { type: 'string', kind: 'primitive' };
    }
    field.required = true;
  }
  return primaryKey;
}

function mapRecord(
  data: JsonObject,
  fields: FieldMapping[],
  primaryKey: string[],
): Record<string, unknown> {
  const keys = new Set(primaryKey);
  const row: Record<string, unknown> = {};
  for (const field of fields) {
    const value = getJsonProperty(data, field.sourceName);
    if (value === undefined) continue;
    Object.defineProperty(row, field.targetName, {
      value: mapValue(value, field.value, keys.has(field.targetName)),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
  return row;
}

function mapValue(value: JsonValue, mapping: ValueMapping, isPrimaryKey: boolean): unknown {
  if (value === null) return null;
  if (mapping.kind === 'json') return JSON.stringify(value);
  if (mapping.kind === 'struct') {
    if (typeof value !== 'object' || Array.isArray(value)) {
      throw new SyncError('S3 Data Lake expected a nested object matching its declared schema');
    }
    for (const key of Object.keys(value)) {
      if (!mapping.names.has(key)) throw new SyncError(`S3 Data Lake found an undeclared nested field: ${key}`);
    }
    for (const field of mapping.fields) {
      if (field.required && getJsonProperty(value, field.sourceName) == null) {
        throw new SyncError(`S3 Data Lake requires nested field ${field.sourceName}`);
      }
    }
    return mapRecord(value, mapping.fields, []);
  }
  if (mapping.kind === 'list') {
    if (!Array.isArray(value)) {
      throw new SyncError('S3 Data Lake received a value that does not match its declared array schema');
    }
    return value.map((entry) => mapValue(entry, mapping.element, false));
  }
  if (mapping.type === 'long' && typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new SyncError('S3 Data Lake integer values must be safe integers');
    return BigInt(value);
  }
  if (isPrimaryKey && mapping.type === 'string' && typeof value === 'number') return String(value);
  return value;
}

function assertPrimaryKeyData(stream: IcebergStream, row: Record<string, unknown>): void {
  for (const key of stream.primaryKey) {
    if (row[key] === undefined || row[key] === null) {
      throw new SyncError(`S3 Data Lake record for ${stream.identifier.name} has a null primary key field ${key}`);
    }
  }
}

async function mergeChanges(
  stream: IcebergStream,
  cdc: NonNullable<IcebergStream['cdc']>,
  rows: Record<string, unknown>[],
  signal?: AbortSignal,
): Promise<void> {
  const deleted = (row: Readonly<Record<string, unknown>>) =>
    cdc.deletedAt !== undefined && row[cdc.deletedAt] != null;
  const emptyRow = Object.fromEntries(stream.fields.map((field) => [field.targetName, null]));
  const changes = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    const key = JSON.stringify(stream.primaryKey.map((name) => row[name]), bigintJsonReplacer);
    const previous = changes.get(key);
    // A reinsert starts a new row. Omissions in ordinary updates retain the earlier values.
    const reset = previous ? deleted(previous) : cdc.truncated;
    changes.set(key, deleted(row) ? row : { ...(reset ? emptyRow : previous), ...row });
  }
  stream.table = await stream.table.mergeInto([...changes.values()], {
    keys: stream.primaryKey,
    ...(stream.writeBranch === undefined ? {} : { branch: stream.writeBranch }),
    ...(signal === undefined ? {} : { signal }),
    whenMatched: (_target, source) => deleted(source)
      ? { action: 'delete' }
      : { action: 'update', values: source },
    whenNotMatched: (source) => deleted(source) ? undefined : source,
    ...(cdc.truncated ? { whenNotMatchedBySource: () => ({ action: 'delete' as const }) } : {}),
  });
}

function deduplicateRows(
  rows: Record<string, unknown>[],
  keys: string[],
): Record<string, unknown>[] {
  const latest = new Map<string, Record<string, unknown>>();
  for (const row of rows) latest.set(JSON.stringify(keys.map((key) => row[key]), bigintJsonReplacer), row);
  return [...latest.values()];
}

function tableIdentifier(
  configured: ConfiguredAirbyteStream,
  settings: DestinationSettings,
): { namespace: string[]; name: string } {
  const rawNamespace = configured.stream.namespace?.trim() || settings.defaultNamespace.join('.');
  const namespace = splitNamespace(rawNamespace).map((part) => (
    settings.catalogKind === 'AWS Glue' ? normalizeGlueIdentifier(part) : part
  ));
  const target = configured.destination_object_name ?? configured.stream.name;
  if (!target.trim()) throw new ConfigurationError('S3 Data Lake table names must be non-empty');
  const name = settings.catalogKind === 'AWS Glue' ? normalizeGlueIdentifier(target) : target;
  return { namespace, name };
}

function tableLocation(
  settings: DestinationSettings,
  identifier: { namespace: string[]; name: string },
): string {
  const root = settings.warehouseLocation.replace(/\/+$/u, '');
  return root + '/' + [...identifier.namespace, identifier.name].map(encodeURIComponent).join('/');
}

function splitNamespace(value: string): string[] {
  const parts = value.split('.').map((part) => part.trim()).filter(Boolean);
  return parts.length === 0 ? ['default'] : parts;
}

function normalizeGlueIdentifier(value: string): string {
  const normalized = value.toLowerCase().replace(/[^a-z0-9_]/gu, '_');
  return normalized.length === 0 ? '_' : normalized;
}

function catalogNamespace(settings: DestinationSettings): string[] {
  return settings.catalogKind === 'AWS Glue'
    ? settings.defaultNamespace.map(normalizeGlueIdentifier)
    : settings.defaultNamespace;
}

function icebergTableJsonSchema(table: RestTable): JsonObject {
  const fields = table.schema.fields;
  const requiredFields = fields.filter((field) => field.required).map((field) => field.name);
  return {
    type: 'object',
    properties: Object.fromEntries(fields.map((field) => [
      field.name,
      icebergFieldJsonSchema(field),
    ])),
    ...(requiredFields.length === 0 ? {} : { required: requiredFields }),
    additionalProperties: false,
  };
}

function icebergFieldJsonSchema(field: RestTable['schema']['fields'][number]): JsonObject {
  const schema = icebergTypeJsonSchema(field.type);
  if (field.required || schema.type === undefined) return schema;
  const types = Array.isArray(schema.type)
    ? schema.type.filter((type): type is string => typeof type === 'string')
    : typeof schema.type === 'string' ? [schema.type] : [];
  return types.length === 0 || types.includes('null')
    ? schema
    : { ...schema, type: [...types, 'null'] };
}

function icebergTypeJsonSchema(type: RestTable['schema']['fields'][number]['type']): JsonObject {
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      const requiredFields = type.fields.filter((field) => field.required).map((field) => field.name);
      return {
        type: 'object',
        properties: Object.fromEntries(type.fields.map((field) => [
          field.name,
          icebergFieldJsonSchema(field),
        ])),
        ...(requiredFields.length === 0 ? {} : { required: requiredFields }),
        additionalProperties: false,
      };
    }
    if (type.type === 'list') return { type: 'array', items: icebergTypeJsonSchema(type.element) };
    if (type.type === 'map') return { type: 'object', additionalProperties: icebergTypeJsonSchema(type.value) };
    return {};
  }
  if (type === 'boolean') return { type: 'boolean' };
  if (type === 'int' || type === 'long') return { type: 'integer' };
  if (type === 'float' || type === 'double' || type.startsWith('decimal(')) return { type: 'number' };
  if (type === 'date') return { type: 'string', format: 'date' };
  if (type === 'time') return { type: 'string', format: 'time' };
  if (type === 'timestamp' || type === 'timestamptz'
    || type === 'timestamp_ns' || type === 'timestamptz_ns') {
    return { type: 'string', format: 'date-time' };
  }
  if (type === 'uuid') return { type: 'string', format: 'uuid' };
  if (type === 'binary' || type.startsWith('fixed[')) return { type: 'string', format: 'byte' };
  if (type === 'unknown' || type === 'variant' || type === 'file'
    || type.startsWith('geometry') || type.startsWith('geography')) return {};
  return { type: 'string' };
}

function icebergIdentifierPaths(table: RestTable): string[][] {
  const identifierIds = new Set(table.schema['identifier-field-ids'] ?? []);
  if (identifierIds.size === 0) return [];
  const paths: string[][] = [];
  const visit = (
    fields: RestTable['schema']['fields'],
    parent: string[],
  ): void => {
    for (const field of fields) {
      const path = [...parent, field.name];
      if (identifierIds.has(field.id)) paths.push(path);
      if (typeof field.type !== 'string' && field.type.type === 'struct') {
        visit(field.type.fields, path);
      }
    }
  };
  visit(table.schema.fields, []);
  return paths;
}

function isTruncate(stream: IcebergStream): boolean {
  return stream.mode === 'overwrite' || stream.fullRefreshDedup;
}

async function connectCatalog(settings: DestinationSettings, signal?: AbortSignal): Promise<CatalogConnection> {
  const aws = createAwsCredentials(settings, signal);
  try {
    const s3 = {
      region: settings.region,
      ...(settings.s3Endpoint === undefined ? {} : { endpoint: settings.s3Endpoint, pathStyle: true }),
      ...(aws.provider === undefined ? {} : { credentials: aws.provider }),
    };
    if (settings.catalogKind === 'AWS Glue') {
      let warehouse = stringValue(settings.catalog.catalog_id);
      if (warehouse === undefined) {
        const credentials = aws.provider ?? defaultProvider();
        const identity = new STSClient({ region: settings.region, credentials });
        try {
          const caller = await identity.send(
            new GetCallerIdentityCommand({}),
            signal === undefined ? {} : { abortSignal: signal },
          );
          if (caller.Account === undefined) {
            throw new ConfigurationError('AWS STS did not return an account ID for the Glue catalog');
          }
          warehouse = caller.Account;
        } finally {
          identity.destroy();
        }
      }
      const options: GlueCatalogOptions = {
        region: settings.region,
        warehouse,
        ...(aws.provider === undefined ? {} : { credentials: aws.provider }),
        s3,
        ...(signal === undefined ? {} : { signal }),
      };
      return {
        catalog: await connectGlueCatalog(options),
        close: aws.close,
      };
    }

    const catalogUri = requiredString(settings.catalog, 'catalog_uri', 'Catalog URI');
    validateHttpEndpoint(catalogUri, 'catalog_uri');
    const warehouse = stringValue(settings.catalog.warehouse)
      ?? stringValue(settings.catalog.catalog_name);
    const headers = settings.catalogKind === 'Polaris' && stringValue(settings.catalog.realm)
      ? { 'Polaris-Realm': stringValue(settings.catalog.realm) as string }
      : undefined;
    const common = {
      ...(warehouse === undefined ? {} : { warehouse }),
      ...(headers === undefined ? {} : { headers }),
      accessDelegation: false as const,
      s3,
      ...(signal === undefined ? {} : { signal }),
    };
    let catalog: RestCatalog;
    if (settings.catalogKind === 'Polaris') {
      const tokenUrl = stringValue(settings.catalog.oauth2_server_uri)
        ?? `${catalogUri.replace(/\/+$/u, '')}/v1/oauth/tokens`;
      validateHttpEndpoint(tokenUrl, 'oauth2_server_uri');
      catalog = await RestCatalog.connect(catalogUri, {
        ...common,
        oauth2: {
          tokenUrl,
          clientId: requiredString(settings.catalog, 'client_id', 'Polaris Client ID'),
          clientSecret: requiredString(settings.catalog, 'client_secret', 'Polaris Client Secret'),
          ...(stringValue(settings.catalog.oauth_scope) === undefined
            ? {} : { scope: stringValue(settings.catalog.oauth_scope) as string }),
          ...(headers === undefined ? {} : { tokenHeaders: headers }),
        },
      });
    } else {
      const token = stringValue(settings.catalog.token);
      const options: RestCatalogConnectOptions = token === undefined
        ? common
        : { ...common, token };
      catalog = await RestCatalog.connect(catalogUri, options);
    }
    return { catalog, close: aws.close };
  } catch (error) {
    aws.close();
    throw error;
  }
}

function createAwsCredentials(
  settings: DestinationSettings,
  signal?: AbortSignal,
): { provider?: () => Promise<S3Credentials>; close: () => void } {
  const authentication = settings.awsAuthentication;
  if (authentication.method === 'access_key') {
    const credentials: S3Credentials = {
      accessKeyId: authentication.accessKeyId,
      secretAccessKey: authentication.secretAccessKey,
      ...(authentication.sessionToken === undefined ? {} : { sessionToken: authentication.sessionToken }),
    };
    return { provider: async () => credentials, close: () => undefined };
  }
  if (authentication.method === 'default_credentials') {
    const provider = defaultProvider();
    return {
      provider: async () => {
        throwIfAborted(signal);
        const credentials = await provider();
        return {
          accessKeyId: credentials.accessKeyId,
          secretAccessKey: credentials.secretAccessKey,
          ...(credentials.sessionToken === undefined ? {} : { sessionToken: credentials.sessionToken }),
          ...(credentials.expiration === undefined ? {} : { expiration: credentials.expiration }),
        };
      },
      close: () => undefined,
    };
  }
  if (settings.catalogKind !== 'AWS Glue') {
    throw new ConfigurationError('IAM Role authentication is supported with AWS Glue catalogs');
  }
  const sts = new STSClient({ region: settings.region });
  let cached: S3Credentials | undefined;
  const provider = async (): Promise<S3Credentials> => {
    throwIfAborted(signal);
    if (cached?.expiration && cached.expiration.valueOf() > Date.now() + 300_000) return cached;
    const response = await sts.send(new AssumeRoleCommand({
      RoleArn: authentication.roleArn,
      RoleSessionName: 'airbyte-s3-data-lake',
      ...(authentication.externalId === undefined ? {} : { ExternalId: authentication.externalId }),
    }), signal === undefined ? {} : { abortSignal: signal });
    const credentials = response.Credentials;
    if (!credentials?.AccessKeyId || !credentials.SecretAccessKey || !credentials.SessionToken || !credentials.Expiration) {
      throw new ConfigurationError('AWS STS returned incomplete credentials for the configured IAM role');
    }
    cached = {
      accessKeyId: credentials.AccessKeyId,
      secretAccessKey: credentials.SecretAccessKey,
      sessionToken: credentials.SessionToken,
      expiration: credentials.Expiration,
    };
    return cached;
  };
  return { provider, close: () => sts.destroy() };
}

function parseDestinationSettings(config: JsonObject): DestinationSettings {
  const catalog = objectValue(config.catalog_type, 'catalog_type');
  if (!catalog) throw new ConfigurationError('Configuration field catalog_type is required');
  const rawCatalogKind = requiredString(catalog, 'type', 'Catalog type');
  if (rawCatalogKind !== 'REST' && rawCatalogKind !== 'Nessie'
    && rawCatalogKind !== 'Polaris' && rawCatalogKind !== 'AWS Glue') {
    throw new ConfigurationError('Catalog type must be REST, Nessie, Polaris, or AWS Glue');
  }
  const bucket = requiredString(config, 's3_bucket_name', 'S3 bucket name');
  const region = requiredString(config, 's3_bucket_region', 'S3 bucket region');
  const warehouseLocation = requiredString(config, 'warehouse_location', 'Warehouse location');
  let location: URL;
  try {
    location = new URL(warehouseLocation);
  } catch (error) {
    throw new ConfigurationError('Warehouse location must be an absolute S3 URI', { cause: error });
  }
  if (location.protocol !== 's3:' || location.hostname !== bucket || location.search || location.hash) {
    throw new ConfigurationError('Warehouse location must use s3://<configured bucket>/<path>');
  }
  if (location.username || location.password) {
    throw new ConfigurationError('Warehouse location cannot include credentials');
  }
  const catalogUri = rawCatalogKind === 'AWS Glue'
    ? undefined
    : requiredString(catalog, 'catalog_uri', 'Catalog URI');
  if (catalogUri !== undefined) {
    validateHttpEndpoint(catalogUri, 'catalog_uri');
    assertSecureApiUrl(new URL(catalogUri), config, 'catalog_uri');
  }
  if (rawCatalogKind === 'Polaris' && catalogUri !== undefined) {
    const tokenUrl = stringValue(catalog.oauth2_server_uri)
      ?? `${catalogUri.replace(/\/+$/u, '')}/v1/oauth/tokens`;
    validateHttpEndpoint(tokenUrl, 'oauth2_server_uri');
    assertSecureApiUrl(new URL(tokenUrl), config, 'oauth2_server_uri');
  }
  const s3Endpoint = optionalString(config.s3_endpoint, 's3_endpoint');
  if (s3Endpoint !== undefined) {
    validateHttpEndpoint(s3Endpoint, 's3_endpoint');
    assertSecureApiUrl(new URL(s3Endpoint), config, 's3_endpoint');
  }
  const authenticationValue = objectValue(config.aws_authentication, 'aws_authentication');
  if (!authenticationValue) throw new ConfigurationError('Configuration field aws_authentication is required');
  const method = requiredString(authenticationValue, 'method', 'AWS authentication method');
  let awsAuthentication: AwsAuthentication;
  if (method === 'access_key') {
    awsAuthentication = {
      method,
      accessKeyId: requiredString(authenticationValue, 'access_key_id', 'AWS access key ID'),
      secretAccessKey: requiredString(authenticationValue, 'secret_access_key', 'AWS secret access key'),
      ...(optionalString(authenticationValue.session_token, 'session_token') === undefined
        ? {} : { sessionToken: optionalString(authenticationValue.session_token, 'session_token') as string }),
    };
  } else if (method === 'default_credentials') {
    awsAuthentication = { method };
  } else if (method === 'iam_role') {
    awsAuthentication = {
      method,
      roleArn: requiredString(authenticationValue, 'role_arn', 'AWS role ARN'),
      ...(optionalString(authenticationValue.external_id, 'external_id') === undefined
        ? {} : { externalId: optionalString(authenticationValue.external_id, 'external_id') as string }),
    };
  } else {
    throw new ConfigurationError('AWS authentication method must be access_key, default_credentials, or iam_role');
  }
  if (awsAuthentication.method === 'iam_role' && rawCatalogKind !== 'AWS Glue') {
    throw new ConfigurationError('IAM Role authentication is supported with AWS Glue catalogs');
  }
  if (awsAuthentication.method === 'default_credentials' && rawCatalogKind !== 'AWS Glue') {
    throw new ConfigurationError('Default AWS credentials are supported with AWS Glue catalogs');
  }
  const defaultNamespace = splitNamespace(optionalString(config.default_namespace, 'default_namespace') ?? 'default');
  const mainBranchName = optionalString(config.main_branch_name, 'main_branch_name') ?? 'main';
  const normalizeColumnNames = config.normalize_column_names === true;
  if (config.object_mode !== undefined && config.object_mode !== 'json' && config.object_mode !== 'struct') {
    throw new ConfigurationError('Configuration field object_mode must be json or struct');
  }
  if (config.cdc_mode !== undefined && config.cdc_mode !== 'preserve' && config.cdc_mode !== 'current_state') {
    throw new ConfigurationError('Configuration field cdc_mode must be preserve or current_state');
  }
  if (config.normalize_column_names !== undefined && typeof config.normalize_column_names !== 'boolean') {
    throw new ConfigurationError('Configuration field normalize_column_names must be a boolean');
  }
  const flushBatchSizeMb = config.flush_batch_size_mb === undefined ? 16 : config.flush_batch_size_mb;
  if (typeof flushBatchSizeMb !== 'number' || !Number.isSafeInteger(flushBatchSizeMb)
    || flushBatchSizeMb < 1 || flushBatchSizeMb > 512) {
    throw new ConfigurationError('Configuration field flush_batch_size_mb must be an integer from 1 to 512');
  }
  if (rawCatalogKind === 'Polaris') {
    requiredString(catalog, 'catalog_name', 'Polaris catalog name');
    requiredString(catalog, 'client_id', 'Polaris client ID');
    requiredString(catalog, 'client_secret', 'Polaris client secret');
  }
  return {
    catalogKind: rawCatalogKind,
    catalog,
    bucket,
    region,
    warehouseLocation: location.href.replace(/\/$/u, ''),
    ...(s3Endpoint === undefined ? {} : { s3Endpoint }),
    awsAuthentication,
    defaultNamespace,
    mainBranchName,
    normalizeColumnNames,
    structObjects: config.object_mode === 'struct',
    currentState: config.cdc_mode === 'current_state',
    flushBatchSizeMb,
  };
}

function validateHttpEndpoint(value: string, field: string): void {
  let endpoint: URL;
  try {
    endpoint = new URL(value);
  } catch (error) {
    throw new ConfigurationError(`Configuration field ${field} must be a valid URL`, { cause: error });
  }
  if ((endpoint.protocol !== 'http:' && endpoint.protocol !== 'https:')
    || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
    throw new ConfigurationError(`Configuration field ${field} must be an HTTP or HTTPS URL without credentials, query, or fragment`);
  }
}

function schemaTypes(value: unknown): string[] {
  if (Array.isArray(value)) return value.filter((entry): entry is string => typeof entry === 'string');
  return typeof value === 'string' ? [value] : [];
}

function objectValue(value: unknown, label: string): JsonObject | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new ConfigurationError(`${label} must be an object`);
  }
  return value as JsonObject;
}

function requiredString(object: JsonObject, key: string, label: string): string {
  const value = object[key];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`${label} is required`);
  }
  return value.trim();
}

function optionalString(value: unknown, label: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`${label} must be a string`);
  const normalized = value.trim();
  return normalized.length === 0 ? undefined : normalized;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function streamDescriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function bigintJsonReplacer(_key: string, value: unknown): unknown {
  return typeof value === 'bigint' ? value.toString() : value;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) return;
  throw signal.reason instanceof Error ? signal.reason : new Error('Operation aborted');
}
