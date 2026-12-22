import {
  DescribeTableCommand,
  DynamoDBClient,
  ListTablesCommand,
  ScanCommand,
} from '@aws-sdk/client-dynamodb';
import type {
  AttributeValue,
  ScanCommandInput,
  TableDescription,
} from '@aws-sdk/client-dynamodb';
import { AssumeRoleCommand, STSClient } from '@aws-sdk/client-sts';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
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

type DynamoAttributeType = 'S' | 'N' | 'B';
type DynamoSyncMode = 'full_refresh' | 'incremental';

interface DynamoCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  roleArn?: string;
  externalId?: string;
}

interface DynamoSettings {
  region: string;
  endpoint?: string;
  credentials: DynamoCredentials;
  discoverSampleSize: number;
  checkpointTargetIntervalSeconds: number;
  ignoreMissingReadPermissionsTables: boolean;
}

interface DynamoClients {
  client: DynamoDBClient;
  close: () => void;
}

interface DynamoScanState {
  syncMode: DynamoSyncMode;
  cursorField?: string;
  lastEvaluatedKey?: Record<string, AttributeValue>;
  highestCursor?: string;
  cursorType?: DynamoAttributeType;
}

const regionNames = [
  'af-south-1', 'ap-east-1', 'ap-east-2', 'ap-northeast-1', 'ap-northeast-2', 'ap-northeast-3',
  'ap-south-1', 'ap-south-2', 'ap-southeast-1', 'ap-southeast-2', 'ap-southeast-3',
  'ap-southeast-4', 'ap-southeast-5', 'ap-southeast-6', 'ap-southeast-7', 'ca-central-1',
  'ca-west-1', 'cn-north-1', 'cn-northwest-1', 'eu-central-1', 'eu-central-2', 'eu-north-1',
  'eu-south-1', 'eu-south-2', 'eu-west-1', 'eu-west-2', 'eu-west-3', 'eusc-de-east-1',
  'il-central-1', 'me-central-1', 'me-south-1', 'mx-central-1', 'sa-east-1', 'us-east-1',
  'us-east-2', 'us-gov-east-1', 'us-gov-west-1', 'us-west-1', 'us-west-2',
];

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/dynamodb',
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'region'],
    additionalProperties: true,
    properties: {
      credentials: {
        type: 'object',
        description: 'Authenticate with AWS access keys, optionally assuming an IAM role.',
        oneOf: [
          {
            type: 'object',
            title: 'Access Key',
            required: ['auth_type', 'access_key_id', 'secret_access_key'],
            additionalProperties: true,
            properties: {
              auth_type: { type: 'string', enum: ['User'], default: 'User' },
              access_key_id: { type: 'string', minLength: 1, airbyte_secret: true },
              secret_access_key: { type: 'string', minLength: 1, airbyte_secret: true },
              session_token: { type: 'string', airbyte_secret: true },
            },
          },
          {
            type: 'object',
            title: 'Access Key and IAM Role',
            required: ['auth_type', 'access_key_id', 'secret_access_key', 'role_arn'],
            additionalProperties: true,
            properties: {
              auth_type: { type: 'string', enum: ['AssumeRole'], default: 'AssumeRole' },
              access_key_id: { type: 'string', minLength: 1, airbyte_secret: true },
              secret_access_key: { type: 'string', minLength: 1, airbyte_secret: true },
              session_token: { type: 'string', airbyte_secret: true },
              role_arn: { type: 'string', minLength: 1 },
              external_id: { type: 'string' },
            },
          },
        ],
      },
      region: { type: 'string', enum: regionNames, examples: ['us-east-1'] },
      endpoint: {
        type: 'string',
        format: 'uri',
        minLength: 1,
        description: 'Optional DynamoDB endpoint override, for example DynamoDB Local or a VPC endpoint.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow requests to use HTTP for trusted private or local DynamoDB endpoints.',
      },
      discover_sample_size: {
        type: 'integer',
        minimum: 1,
        maximum: 100000,
        default: 1000,
        description: 'Maximum number of items sampled per table to infer its schema.',
      },
      ignore_missing_read_permissions_tables: {
        type: 'boolean',
        default: false,
        description: 'Skip tables that the configured identity cannot scan.',
      },
      checkpoint_target_interval_seconds: {
        type: 'integer',
        minimum: 1,
        default: 300,
        description: 'Target interval between resumable scan checkpoints.',
      },
      max_db_connections: {
        type: 'integer',
        minimum: 1,
        default: 1,
        readOnly: true,
        description: 'Concurrency is fixed to one table scan at a time.',
      },
      reserved_attribute_names: {
        type: 'string',
        description: 'Retained for configuration compatibility; DynamoDB attributes are read without projection expressions.',
      },
    },
  },
};

export class DynamoDBSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let clients: DynamoClients | undefined;
    try {
      clients = createClients(parseSettings(config), signal);
      const result = await clients.client.send(new ListTablesCommand({ Limit: 1 }), requestOptions(signal));
      if ((result.TableNames ?? []).length === 0) {
        return { status: 'FAILED', message: 'Discovered zero tables.' };
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'DynamoDB source connection could not be established',
      };
    } finally {
      clients?.close();
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseSettings(config);
    const clients = createClients(settings, signal);
    try {
      const tables = await listTables(clients.client, signal);
      const streams: AirbyteStream[] = [];
      for (const tableName of tables) {
        throwIfAborted(signal);
        try {
          const description = await describeTable(clients.client, tableName, signal);
          let samples: Array<Record<string, AttributeValue>>;
          try {
            samples = await sampleTable(clients.client, tableName, settings.discoverSampleSize, signal);
          } catch (error) {
            if (settings.ignoreMissingReadPermissionsTables && isPermissionError(error)) continue;
            throw error;
          }
          streams.push(dynamoStream(tableName, description, samples));
        } catch (error) {
          throwIfAborted(signal);
          if (isMissingTableError(error)) continue;
          throw error;
        }
      }
      return { streams };
    } finally {
      clients.close();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseSettings(config);
    const clients = createClients(settings, signal);
    const stateManager = new ConnectorStateManager(state ?? []);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        const tableName = configured.stream.name;
        const namespace = configured.stream.namespace;
        const cursorField = configured.sync_mode === 'incremental'
          ? selectedCursorField(configured)
          : undefined;
        const streamState = { ...stateManager.getStreamState(tableName, namespace) };
        const savedCursorField = streamState._ab_dynamodb_cursor_field;
        const cursorChanged = cursorField !== undefined
          && typeof savedCursorField === 'string'
          && savedCursorField !== cursorField;
        if (cursorChanged) {
          delete streamState[savedCursorField as string];
          delete streamState._ab_dynamodb_cursor_field;
          delete streamState._ab_dynamodb_cursor_type;
        }
        const previousCursor = cursorField === undefined || cursorChanged
          ? undefined
          : storedCursor(streamState[cursorField], streamState, configured, cursorField);
        let scanState = readScanState(streamState._ab_dynamodb_scan);
        if (scanState?.syncMode !== configured.sync_mode || scanState.cursorField !== cursorField) {
          scanState = undefined;
          delete streamState._ab_dynamodb_scan;
        }
        let currentState = streamState;

        let lastEvaluatedKey = scanState?.lastEvaluatedKey;
        const seenScanKeys = new Set<string>();
        if (lastEvaluatedKey !== undefined) seenScanKeys.add(dynamoKeyToken(lastEvaluatedKey));
        let highestCursor = scanState?.highestCursor;
        let cursorType = scanState?.cursorType ?? previousCursor?.type;
        let recordsSinceCheckpoint = 0;
        let lastCheckpointAt = Date.now();
        let emittedState = false;
        let lastEmittedState = '';

        for (;;) {
          throwIfAborted(signal);
          const input: ScanCommandInput = { TableName: tableName };
          if (lastEvaluatedKey !== undefined) input.ExclusiveStartKey = lastEvaluatedKey;
          if (configured.sync_mode === 'incremental' && cursorField !== undefined && previousCursor !== undefined) {
            input.FilterExpression = 'attribute_not_exists(#ab_cursor)'
              + ' OR NOT attribute_type(#ab_cursor, :ab_cursor_type) OR #ab_cursor >= :ab_cursor';
            input.ExpressionAttributeNames = { '#ab_cursor': cursorField };
            input.ExpressionAttributeValues = {
              ':ab_cursor': previousCursor.type === 'N'
                ? { N: previousCursor.value }
                : { S: previousCursor.value },
              ':ab_cursor_type': { S: previousCursor.type },
            };
          }

          const result = await clients.client.send(new ScanCommand(input), requestOptions(signal));

          for (const item of result.Items ?? []) {
            throwIfAborted(signal);
            const data = itemToJson(item, configured.stream.json_schema);
            if (cursorField !== undefined) {
              const value = Object.hasOwn(item, cursorField) ? item[cursorField] : undefined;
              const currentCursor = cursorFromAttribute(value, tableName, cursorField);
              if (currentCursor !== undefined) {
                if (cursorType !== undefined && cursorType !== currentCursor.type) {
                  throw new ConfigurationError(
                    'DynamoDB cursor ' + tableName + '.' + cursorField + ' must use one consistent S or N type',
                  );
                }
                cursorType = currentCursor.type;
                if (highestCursor === undefined
                  || compareCursorValues(currentCursor.value, highestCursor, currentCursor.type) > 0) {
                  highestCursor = currentCursor.value;
                }
              }
            }
            yield {
              type: 'RECORD',
              record: {
                stream: tableName,
                data,
                emitted_at: Date.now(),
                ...(namespace === undefined ? {} : { namespace }),
              },
            };
            recordsSinceCheckpoint += 1;
          }

          const nextLastEvaluatedKey = result.LastEvaluatedKey;
          if (nextLastEvaluatedKey !== undefined) {
            const token = dynamoKeyToken(nextLastEvaluatedKey);
            if (seenScanKeys.has(token)) {
              throw new SyncError(`DynamoDB Scan returned a repeated LastEvaluatedKey for table ${tableName}`);
            }
            seenScanKeys.add(token);
          }
          lastEvaluatedKey = nextLastEvaluatedKey;
          if (lastEvaluatedKey !== undefined
            && Date.now() - lastCheckpointAt >= settings.checkpointTargetIntervalSeconds * 1000) {
            const nextState = stateWithScanProgress(
              currentState,
              configured.sync_mode,
              cursorField,
              lastEvaluatedKey,
              highestCursor,
              cursorType,
            );
            currentState = nextState;
            stateManager.setStreamState(tableName, namespace, nextState);
            const message = dynamoStateMessage(stateManager, tableName, namespace, recordsSinceCheckpoint);
            const serialized = JSON.stringify(stateManager.getStreamState(tableName, namespace));
            if (serialized !== lastEmittedState) {
              yield message;
              emittedState = true;
              lastEmittedState = serialized;
            }
            recordsSinceCheckpoint = 0;
            lastCheckpointAt = Date.now();
          }
          if (lastEvaluatedKey === undefined) break;
        }

        const finalState = { ...currentState };
        delete finalState._ab_dynamodb_scan;
        if (configured.sync_mode === 'incremental' && cursorField !== undefined && highestCursor !== undefined) {
          const commitCursor = previousCursor === undefined
            || compareCursorValues(highestCursor, previousCursor.value, cursorType ?? 'S') > 0
            ? highestCursor
            : previousCursor.value;
          setJsonProperty(finalState, cursorField, commitCursor);
          if (cursorType !== undefined) {
            finalState._ab_dynamodb_cursor_field = cursorField;
            finalState._ab_dynamodb_cursor_type = cursorType;
          }
        }
        stateManager.setStreamState(tableName, namespace, finalState);
        const serializedFinalState = JSON.stringify(finalState);
        if (!emittedState || serializedFinalState !== lastEmittedState) {
          yield dynamoStateMessage(stateManager, tableName, namespace, recordsSinceCheckpoint);
        }
      }
    } finally {
      clients.close();
    }
  }
}

function parseSettings(config: JsonObject): DynamoSettings {
  const region = requiredString(config.region, 'region');
  const credentialsValue = asObject(config.credentials, 'credentials');
  const authType = requiredString(credentialsValue.auth_type, 'credentials.auth_type');
  const credentials: DynamoCredentials = {
    accessKeyId: requiredString(credentialsValue.access_key_id, 'credentials.access_key_id'),
    secretAccessKey: requiredString(credentialsValue.secret_access_key, 'credentials.secret_access_key'),
  };
  const sessionToken = optionalString(credentialsValue.session_token, 'credentials.session_token');
  if (sessionToken !== undefined) credentials.sessionToken = sessionToken;
  if (authType === 'AssumeRole') {
    credentials.roleArn = requiredString(credentialsValue.role_arn, 'credentials.role_arn');
    const externalId = optionalString(credentialsValue.external_id, 'credentials.external_id');
    if (externalId !== undefined) credentials.externalId = externalId;
  } else if (authType !== 'User') {
    throw new ConfigurationError('Configuration field credentials.auth_type must be User or AssumeRole');
  }
  const endpoint = optionalString(config.endpoint, 'endpoint');
  if (endpoint !== undefined) {
    let parsedEndpoint: URL;
    try {
      parsedEndpoint = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Configuration field endpoint must be an http or https URL');
    }
    if (parsedEndpoint.protocol !== 'http:' && parsedEndpoint.protocol !== 'https:') {
      throw new ConfigurationError('Configuration field endpoint must be an http or https URL');
    }
    if (parsedEndpoint.username || parsedEndpoint.password || parsedEndpoint.search || parsedEndpoint.hash) {
      throw new ConfigurationError('Configuration field endpoint cannot include credentials, a query, or a fragment');
    }
    assertSecureApiUrl(parsedEndpoint, config, 'endpoint');
  }
  const sampleSize = positiveInteger(config.discover_sample_size, 1000, 'discover_sample_size');
  if (sampleSize > 100000) {
    throw new ConfigurationError('Configuration field discover_sample_size must be at most 100000');
  }
  const checkpointTargetIntervalSeconds = positiveInteger(
    config.checkpoint_target_interval_seconds,
    300,
    'checkpoint_target_interval_seconds',
  );
  const ignoreValue = config.ignore_missing_read_permissions_tables;
  if (ignoreValue !== undefined && typeof ignoreValue !== 'boolean') {
    throw new ConfigurationError('Configuration field ignore_missing_read_permissions_tables must be a boolean');
  }
  return {
    region,
    credentials,
    discoverSampleSize: sampleSize,
    checkpointTargetIntervalSeconds,
    ignoreMissingReadPermissionsTables: ignoreValue === true,
    ...(endpoint === undefined ? {} : { endpoint }),
  };
}

function createClients(settings: DynamoSettings, signal?: AbortSignal): DynamoClients {
  const sourceCredentials = settings.credentials;
  let sts: STSClient | undefined;
  let assumedCredentials: {
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken: string;
    expiration: Date;
  } | undefined;
  const credentials = async () => {
    if (sourceCredentials.roleArn === undefined) {
      return {
        accessKeyId: sourceCredentials.accessKeyId,
        secretAccessKey: sourceCredentials.secretAccessKey,
        ...(sourceCredentials.sessionToken === undefined ? {} : { sessionToken: sourceCredentials.sessionToken }),
      };
    }
    if (assumedCredentials !== undefined && assumedCredentials.expiration.getTime() > Date.now() + 300000) {
      return assumedCredentials;
    }
    sts ??= new STSClient({
      region: settings.region,
      credentials: {
        accessKeyId: sourceCredentials.accessKeyId,
        secretAccessKey: sourceCredentials.secretAccessKey,
        ...(sourceCredentials.sessionToken === undefined ? {} : { sessionToken: sourceCredentials.sessionToken }),
      },
    });
    const response = await sts.send(new AssumeRoleCommand({
      RoleArn: sourceCredentials.roleArn,
      RoleSessionName: 'airbyte-dynamodb-source',
      ...(sourceCredentials.externalId === undefined ? {} : { ExternalId: sourceCredentials.externalId }),
    }), requestOptions(signal));
    const assumed = response.Credentials;
    if (assumed?.AccessKeyId === undefined || assumed.SecretAccessKey === undefined
      || assumed.SessionToken === undefined || assumed.Expiration === undefined) {
      throw new ConfigurationError('AWS STS did not return complete credentials for the configured role');
    }
    assumedCredentials = {
      accessKeyId: assumed.AccessKeyId,
      secretAccessKey: assumed.SecretAccessKey,
      sessionToken: assumed.SessionToken,
      expiration: assumed.Expiration,
    };
    return assumedCredentials;
  };
  const client = new DynamoDBClient({
    region: settings.region,
    credentials,
    ...(settings.endpoint === undefined ? {} : { endpoint: settings.endpoint }),
  });
  return {
    client,
    close: () => {
      client.destroy();
      sts?.destroy();
    },
  };
}

async function listTables(client: DynamoDBClient, signal?: AbortSignal): Promise<string[]> {
  const tables: string[] = [];
  const seenTableNames = new Set<string>();
  let exclusiveStartTableName: string | undefined;
  do {
    throwIfAborted(signal);
    const result = await client.send(new ListTablesCommand({
      ...(exclusiveStartTableName === undefined ? {} : { ExclusiveStartTableName: exclusiveStartTableName }),
    }), requestOptions(signal));
    tables.push(...(result.TableNames ?? []));
    const nextTableName = result.LastEvaluatedTableName;
    if (nextTableName !== undefined) {
      if (seenTableNames.has(nextTableName)) {
        throw new SyncError('DynamoDB ListTables returned a repeated LastEvaluatedTableName');
      }
      seenTableNames.add(nextTableName);
    }
    exclusiveStartTableName = nextTableName;
  } while (exclusiveStartTableName !== undefined);
  return tables;
}

async function describeTable(
  client: DynamoDBClient,
  tableName: string,
  signal?: AbortSignal,
): Promise<TableDescription> {
  const response = await client.send(
    new DescribeTableCommand({ TableName: tableName }),
    requestOptions(signal),
  );
  if (response.Table === undefined) throw new ConfigurationError('DynamoDB table ' + tableName + ' was not found');
  return response.Table;
}

async function sampleTable(
  client: DynamoDBClient,
  tableName: string,
  sampleSize: number,
  signal?: AbortSignal,
): Promise<Array<Record<string, AttributeValue>>> {
  const items: Array<Record<string, AttributeValue>> = [];
  const seenStartKeys = new Set<string>();
  let exclusiveStartKey: Record<string, AttributeValue> | undefined;
  while (items.length < sampleSize) {
    throwIfAborted(signal);
    const response = await client.send(new ScanCommand({
      TableName: tableName,
      Limit: sampleSize - items.length,
      ...(exclusiveStartKey === undefined ? {} : { ExclusiveStartKey: exclusiveStartKey }),
    }), requestOptions(signal));
    items.push(...(response.Items ?? []));
    const nextStartKey = response.LastEvaluatedKey;
    if (nextStartKey !== undefined) {
      const token = dynamoKeyToken(nextStartKey);
      if (seenStartKeys.has(token)) {
        throw new SyncError(`DynamoDB Scan returned a repeated LastEvaluatedKey while sampling table ${tableName}`);
      }
      seenStartKeys.add(token);
    }
    exclusiveStartKey = nextStartKey;
    if (exclusiveStartKey === undefined) break;
  }
  return items.slice(0, sampleSize);
}

function dynamoKeyToken(key: Record<string, AttributeValue>): string {
  return JSON.stringify(Object.keys(key).sort().map((name) => [name, key[name]]));
}

function dynamoStream(
  tableName: string,
  description: TableDescription,
  samples: Array<Record<string, AttributeValue>>,
): AirbyteStream {
  const properties: Record<string, JsonObject> = {};
  for (const item of samples) {
    for (const [name, value] of Object.entries(item)) {
      const schema = schemaForAttribute(value);
      setJsonProperty(properties, name, Object.hasOwn(properties, name)
        ? mergeSchemas(properties[name] as JsonObject, schema)
        : schema);
    }
  }
  const attributeTypes = new Map((description.AttributeDefinitions ?? [])
    .filter((definition) => definition.AttributeName !== undefined && definition.AttributeType !== undefined)
    .map((definition) => [definition.AttributeName as string, definition.AttributeType as DynamoAttributeType]));
  const tableKeyAttributes = (description.KeySchema ?? [])
    .filter((entry) => entry.AttributeName !== undefined)
    .map((entry) => entry.AttributeName as string);
  const primaryKey = (description.KeySchema ?? [])
    .filter((entry) => entry.KeyType === 'HASH' && entry.AttributeName !== undefined)
    .map((entry) => entry.AttributeName as string);
  for (const key of tableKeyAttributes) {
    if (!Object.hasOwn(properties, key)) {
      setJsonProperty(properties, key, schemaForAttributeType(attributeTypes.get(key) ?? 'S'));
    }
  }
  return {
    name: tableName,
    json_schema: {
      type: 'object',
      properties,
      additionalProperties: true,
    },
    supported_sync_modes: ['full_refresh', 'incremental'],
    source_defined_primary_key: primaryKey.map((name) => [name]),
    is_resumable: true,
  };
}

function schemaForAttribute(attribute: AttributeValue): JsonObject {
  const value = attribute as unknown as Record<string, unknown>;
  if (typeof value.S === 'string') return { type: 'string' };
  if (typeof value.N === 'string') return schemaForNumber(value.N);
  if (value.B instanceof Uint8Array) return { type: 'string', contentEncoding: 'base64' };
  if (typeof value.BOOL === 'boolean') return { type: 'boolean' };
  if (Object.hasOwn(value, 'NULL')) return { type: 'null' };
  if (Array.isArray(value.SS)) return { type: 'array', items: { type: 'string' } };
  if (Array.isArray(value.NS)) {
    const schemas = value.NS.map((entry) => schemaForNumber(String(entry)));
    const items = schemas.length === 0
      ? {}
      : schemas.slice(1).reduce((merged, entry) => mergeSchemas(merged, entry), schemas[0] as JsonObject);
    return { type: 'array', items };
  }
  if (Array.isArray(value.BS)) return { type: 'array', items: { type: 'string', contentEncoding: 'base64' } };
  if (Array.isArray(value.L)) {
    const schemas = value.L.map((entry) => schemaForAttribute(entry as AttributeValue));
    const itemSchema = schemas.length === 0
      ? {}
      : schemas.slice(1).reduce((merged, entry) => mergeSchemas(merged, entry), schemas[0] as JsonObject);
    return { type: 'array', items: itemSchema };
  }
  if (value.M !== null && typeof value.M === 'object') {
    const properties: Record<string, JsonObject> = {};
    for (const [name, entry] of Object.entries(value.M)) {
      setJsonProperty(properties, name, schemaForAttribute(entry as AttributeValue));
    }
    return { type: 'object', properties, additionalProperties: true };
  }
  return {};
}

function schemaForAttributeType(type: DynamoAttributeType): JsonObject {
  if (type === 'N') return schemaForNumber('0');
  if (type === 'B') return { type: 'string', contentEncoding: 'base64' };
  return { type: 'string' };
}

function schemaForNumber(value: string): JsonObject {
  let airbyteType = 'number';
  if (/^[+-]?\d+$/.test(value)) {
    try {
      const integer = BigInt(value);
      if (integer >= -(1n << 63n) && integer <= (1n << 63n) - 1n) airbyteType = 'integer';
    } catch {
      airbyteType = 'number';
    }
  }
  return {
    type: 'string',
    airbyte_type: airbyteType,
  };
}

function mergeSchemas(left: JsonObject, right: JsonObject): JsonObject {
  if (Object.keys(left).length === 0) return { ...right };
  if (Object.keys(right).length === 0) return { ...left };
  const result: JsonObject = { ...left };
  const leftType = schemaTypes(left);
  const rightType = schemaTypes(right);
  const leftIsNull = leftType.length > 0 && leftType.every((type) => type === 'null');
  const rightIsNull = rightType.length > 0 && rightType.every((type) => type === 'null');
  if (leftType.length > 0 && rightType.length > 0) {
    const leftNonNull = leftType.filter((type) => type !== 'null');
    const rightNonNull = rightType.filter((type) => type !== 'null');
    const types = leftNonNull.length === 0 ? rightType
      : rightNonNull.length === 0 ? leftType
        : [...new Set([...leftNonNull, ...rightNonNull])];
    result.type = types.length === 1 ? types[0] as string : types;
  }
  if (left.properties !== undefined || right.properties !== undefined) {
    const properties: Record<string, JsonObject> = {};
    if (isObject(left.properties)) {
      for (const [name, schema] of Object.entries(left.properties)) {
        if (isObject(schema)) setJsonProperty(properties, name, schema);
      }
    }
    if (isObject(right.properties)) {
      for (const [name, schema] of Object.entries(right.properties)) {
        if (isObject(schema)) {
          setJsonProperty(properties, name, Object.hasOwn(properties, name)
            ? mergeSchemas(properties[name] as JsonObject, schema)
            : schema);
        }
      }
    }
    result.properties = properties;
    result.additionalProperties = true;
  }
  if (left.items !== undefined || right.items !== undefined) {
    if (isObject(left.items) && isObject(right.items)) result.items = mergeSchemas(left.items, right.items);
    else if (right.items !== undefined) result.items = right.items;
  }
  if (leftIsNull && !rightIsNull) {
    if (right.airbyte_type === undefined) delete result.airbyte_type;
    else result.airbyte_type = right.airbyte_type;
  } else if (!rightIsNull && left.airbyte_type !== right.airbyte_type) {
    const numericTypes = new Set(['integer', 'number']);
    if (typeof left.airbyte_type === 'string' && typeof right.airbyte_type === 'string'
      && numericTypes.has(left.airbyte_type) && numericTypes.has(right.airbyte_type)) {
      result.airbyte_type = 'number';
    } else {
      delete result.airbyte_type;
    }
  }
  for (const key of ['contentEncoding', 'format']) {
    if (leftIsNull && !rightIsNull) {
      if (right[key] === undefined) delete result[key];
      else setJsonProperty(result, key, right[key] as JsonValue);
    } else if (!rightIsNull && left[key] !== right[key]) {
      delete result[key];
    }
  }
  return result;
}

function schemaTypes(schema: JsonObject): string[] {
  if (typeof schema.type === 'string') return [schema.type];
  if (Array.isArray(schema.type)) {
    return schema.type.filter((type): type is string => typeof type === 'string');
  }
  return [];
}

function itemToJson(item: Record<string, AttributeValue>, schema: JsonObject): JsonObject {
  const result: JsonObject = {};
  const properties = isObject(schema.properties) ? schema.properties : {};
  for (const [name, fieldSchema] of Object.entries(properties)) {
    if (Object.hasOwn(item, name)) {
      setJsonProperty(result, name, attributeToJson(item[name] as AttributeValue, isObject(fieldSchema) ? fieldSchema : undefined));
    } else {
      setJsonProperty(result, name, null);
    }
  }
  for (const [name, attribute] of Object.entries(item)) {
    if (!Object.hasOwn(result, name)) setJsonProperty(result, name, attributeToJson(attribute));
  }
  return result;
}

function attributeToJson(attribute: AttributeValue, schema?: JsonObject): JsonValue {
  const declaredTypes = schema === undefined ? [] : schemaTypes(schema);
  if (declaredTypes.length > 0 && declaredTypes.every((type) => type === 'null')) return null;
  const value = attribute as unknown as Record<string, unknown>;
  if (typeof value.S === 'string') return value.S;
  if (typeof value.N === 'string') return value.N;
  if (value.B instanceof Uint8Array) return Buffer.from(value.B).toString('base64');
  if (typeof value.BOOL === 'boolean') return value.BOOL;
  if (Object.hasOwn(value, 'NULL')) return null;
  if (Array.isArray(value.SS)) return value.SS.filter((entry): entry is string => typeof entry === 'string');
  if (Array.isArray(value.NS)) return value.NS.filter((entry): entry is string => typeof entry === 'string');
  if (Array.isArray(value.BS)) {
    return value.BS
      .filter((entry): entry is Uint8Array => entry instanceof Uint8Array)
      .map((entry) => Buffer.from(entry).toString('base64'));
  }
  if (Array.isArray(value.L)) {
    const itemSchema = isObject(schema?.items) ? schema.items : undefined;
    return value.L.map((entry) => attributeToJson(entry as AttributeValue, itemSchema));
  }
  if (value.M !== null && typeof value.M === 'object') {
    const result: JsonObject = {};
    const properties = isObject(schema?.properties) ? schema.properties : {};
    for (const [name, fieldSchema] of Object.entries(properties)) {
      if (Object.hasOwn(value.M, name)) {
        setJsonProperty(result, name, attributeToJson(
          (value.M as Record<string, AttributeValue>)[name] as AttributeValue,
          isObject(fieldSchema) ? fieldSchema : undefined,
        ));
      } else {
        setJsonProperty(result, name, null);
      }
    }
    for (const [name, entry] of Object.entries(value.M)) {
      if (!Object.hasOwn(result, name)) setJsonProperty(result, name, attributeToJson(entry as AttributeValue));
    }
    return result;
  }
  throw new ConfigurationError('DynamoDB returned an unsupported attribute value');
}

function selectedCursorField(configured: ConfiguredAirbyteStream): string {
  const cursor = configured.cursor_field ?? configured.stream.default_cursor_field;
  if (cursor === undefined || cursor.length !== 1 || cursor[0] === undefined || cursor[0].length === 0) {
    throw new ConfigurationError(
      'DynamoDB incremental stream ' + configured.stream.name + ' requires one top-level cursor field',
    );
  }
  const field = cursor[0];
  const properties = configured.stream.json_schema.properties;
  const schema = isObject(properties) && Object.hasOwn(properties, field) && isObject(properties[field])
    ? properties[field] as JsonObject
    : undefined;
  const type = schema === undefined ? undefined : cursorSchemaType(configured, field);
  if (schema === undefined || (type === undefined && !schemaTypes(schema).includes('string'))) {
    throw new ConfigurationError(
      'DynamoDB cursor field ' + configured.stream.name + '.' + field + ' must be a discovered top-level S or N attribute',
    );
  }
  return field;
}

function storedCursor(
  value: JsonValue | undefined,
  state: JsonObject,
  configured: ConfiguredAirbyteStream,
  cursorField: string,
): { value: string; type: DynamoAttributeType } | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' && (typeof value !== 'number' || !Number.isFinite(value))) {
    throw new ConfigurationError('DynamoDB cursor state for ' + configured.stream.name + '.' + cursorField + ' is invalid');
  }
  const savedType = state._ab_dynamodb_cursor_type;
  const savedCursorField = state._ab_dynamodb_cursor_field;
  const inferredType = cursorSchemaType(configured, cursorField);
  const type = savedCursorField === cursorField && (savedType === 'S' || savedType === 'N')
    ? savedType
    : typeof value === 'number' || inferredType === 'N' ? 'N' : 'S';
  const text = String(value);
  if (text.length === 0) throw new ConfigurationError('DynamoDB cursor values must not be empty strings');
  if (type === 'N') normalizeDynamoNumber(text);
  return { value: text, type };
}

function cursorSchemaType(
  configured: ConfiguredAirbyteStream,
  cursorField: string,
): DynamoAttributeType | undefined {
  const schema = configured.stream.json_schema.properties;
  if (!isObject(schema) || !Object.hasOwn(schema, cursorField) || !isObject(schema[cursorField])) return undefined;
  const fieldSchema = schema[cursorField] as JsonObject;
  if (fieldSchema.airbyte_type === 'integer' || fieldSchema.airbyte_type === 'number') return 'N';
  const types = schemaTypes(fieldSchema);
  if (types.includes('integer') || types.includes('number')) return 'N';
  if (types.includes('string')) return 'S';
  return undefined;
}

function cursorFromAttribute(
  attribute: AttributeValue | undefined,
  tableName: string,
  cursorField: string,
): { value: string; type: DynamoAttributeType } | undefined {
  if (attribute === undefined) return undefined;
  const value = attribute as unknown as Record<string, unknown>;
  if (typeof value.S === 'string') {
    if (value.S.length === 0) throw new ConfigurationError('DynamoDB cursor values must not be empty strings');
    return { value: value.S, type: 'S' };
  }
  if (typeof value.N === 'string') {
    normalizeDynamoNumber(value.N);
    return { value: value.N, type: 'N' };
  }
  if (Object.hasOwn(value, 'NULL')) return undefined;
  throw new ConfigurationError(
    'DynamoDB cursor ' + tableName + '.' + cursorField + ' must contain top-level S or N values',
  );
}

function compareCursorValues(left: string, right: string, type: DynamoAttributeType): number {
  if (type === 'N') return compareDynamoNumbers(left, right);
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}

function compareDynamoNumbers(left: string, right: string): number {
  const a = normalizeDynamoNumber(left);
  const b = normalizeDynamoNumber(right);
  if (a.sign !== b.sign) return a.sign - b.sign;
  if (a.sign === 0) return 0;
  const magnitudeA = a.digits.length + a.exponent;
  const magnitudeB = b.digits.length + b.exponent;
  if (magnitudeA !== magnitudeB) {
    const comparison = magnitudeA > magnitudeB ? 1 : -1;
    return a.sign * comparison;
  }
  const length = Math.max(a.digits.length, b.digits.length);
  const digitsA = a.digits.padEnd(length, '0');
  const digitsB = b.digits.padEnd(length, '0');
  const comparison = digitsA === digitsB ? 0 : digitsA > digitsB ? 1 : -1;
  return a.sign * comparison;
}

function normalizeDynamoNumber(value: string): { sign: -1 | 0 | 1; digits: string; exponent: number } {
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(value);
  if (!match) throw new ConfigurationError('DynamoDB returned an invalid numeric cursor');
  const signToken = match[1] ?? '';
  const integer = match[2] ?? '';
  const fraction = match[3] ?? match[4] ?? '';
  const rawExponent = Number(match[5] ?? 0);
  if (!Number.isSafeInteger(rawExponent)) throw new ConfigurationError('DynamoDB cursor exponent is outside the supported range');
  let digits = (integer + fraction).replace(/^0+/, '');
  if (digits.length === 0) return { sign: 0, digits: '0', exponent: 0 };
  let exponent = rawExponent - fraction.length;
  const trailingZeros = /0+$/.exec(digits)?.[0].length ?? 0;
  if (trailingZeros > 0) {
    digits = digits.slice(0, -trailingZeros);
    exponent += trailingZeros;
  }
  return { sign: signToken === '-' ? -1 : 1, digits, exponent };
}

function stateWithScanProgress(
  state: JsonObject,
  syncMode: DynamoSyncMode,
  cursorField: string | undefined,
  lastEvaluatedKey: Record<string, AttributeValue>,
  highestCursor: string | undefined,
  cursorType: DynamoAttributeType | undefined,
): JsonObject {
  const scan: JsonObject = {
    sync_mode: syncMode,
    last_evaluated_key: serializeKey(lastEvaluatedKey),
    ...(cursorField === undefined ? {} : { cursor_field: cursorField }),
    ...(highestCursor === undefined ? {} : { highest_cursor: highestCursor }),
    ...(cursorType === undefined ? {} : { cursor_type: cursorType }),
  };
  return { ...state, _ab_dynamodb_scan: scan };
}

function readScanState(value: JsonValue | undefined): DynamoScanState | undefined {
  if (!isObject(value)) return undefined;
  if (value.sync_mode !== 'full_refresh' && value.sync_mode !== 'incremental') return undefined;
  const cursorField = typeof value.cursor_field === 'string' ? value.cursor_field : undefined;
  const highestCursor = typeof value.highest_cursor === 'string' ? value.highest_cursor : undefined;
  const cursorType = value.cursor_type === 'S' || value.cursor_type === 'N' ? value.cursor_type : undefined;
  let lastEvaluatedKey: Record<string, AttributeValue> | undefined;
  if (isObject(value.last_evaluated_key)) {
    lastEvaluatedKey = deserializeKey(value.last_evaluated_key);
  }
  if (highestCursor !== undefined && cursorType === 'N') normalizeDynamoNumber(highestCursor);
  return {
    syncMode: value.sync_mode,
    ...(cursorField === undefined ? {} : { cursorField }),
    ...(lastEvaluatedKey === undefined ? {} : { lastEvaluatedKey }),
    ...(highestCursor === undefined ? {} : { highestCursor }),
    ...(cursorType === undefined ? {} : { cursorType }),
  };
}

function serializeKey(key: Record<string, AttributeValue>): JsonObject {
  const serialized: JsonObject = {};
  for (const [name, value] of Object.entries(key)) {
    const attribute = value as unknown as Record<string, unknown>;
    const type = ['S', 'N', 'B'].find((candidate) => Object.hasOwn(attribute, candidate));
    if (type === 'S' && typeof attribute.S === 'string') setJsonProperty(serialized, name, { S: attribute.S });
    else if (type === 'N' && typeof attribute.N === 'string') setJsonProperty(serialized, name, { N: attribute.N });
    else if (type === 'B' && attribute.B instanceof Uint8Array) {
      setJsonProperty(serialized, name, { B: Buffer.from(attribute.B).toString('base64') });
    } else {
      throw new ConfigurationError('DynamoDB returned an unsupported table key value');
    }
  }
  return serialized;
}

function deserializeKey(key: JsonObject): Record<string, AttributeValue> {
  const result = Object.create(null) as Record<string, AttributeValue>;
  for (const [name, encoded] of Object.entries(key)) {
    if (!isObject(encoded)) throw new ConfigurationError('DynamoDB scan state contains an invalid table key');
    if (typeof encoded.S === 'string') result[name] = { S: encoded.S };
    else if (typeof encoded.N === 'string') {
      normalizeDynamoNumber(encoded.N);
      result[name] = { N: encoded.N };
    } else if (typeof encoded.B === 'string') result[name] = { B: Buffer.from(encoded.B, 'base64') };
    else throw new ConfigurationError('DynamoDB scan state contains an invalid table key');
  }
  return result;
}

function dynamoStateMessage(
  manager: ConnectorStateManager,
  tableName: string,
  namespace: string | null | undefined,
  recordCount: number,
): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: {
        name: tableName,
        ...(namespace === undefined ? {} : { namespace }),
      },
      stream_state: manager.getStreamState(tableName, namespace),
    },
    sourceStats: { recordCount },
  });
}

function requestOptions(signal?: AbortSignal): { abortSignal?: AbortSignal } {
  return signal === undefined ? {} : { abortSignal: signal };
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

function positiveInteger(value: JsonValue | undefined, fallback: number, fieldName: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError('Configuration field ' + fieldName + ' must be a positive integer');
  }
  return value;
}

function asObject(value: JsonValue | undefined, fieldName: string): JsonObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new ConfigurationError('Configuration field ' + fieldName + ' must be an object');
  }
  return value;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPermissionError(error: unknown): boolean {
  if (error === null || typeof error !== 'object') return false;
  const candidate = error as { name?: unknown; Code?: unknown; $metadata?: { httpStatusCode?: unknown } };
  return candidate.$metadata?.httpStatusCode === 403
    || candidate.name === 'AccessDeniedException'
    || candidate.name === 'UnauthorizedOperation'
    || candidate.Code === 'AccessDeniedException'
    || candidate.Code === 'UnauthorizedOperation';
}

function isMissingTableError(error: unknown): boolean {
  return error !== null && typeof error === 'object'
    && (error as { name?: unknown }).name === 'ResourceNotFoundException';
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Operation aborted');
}
