import { OAuth2Client } from 'google-auth-library';
import type { AuthClient } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { readJsonResponse } from './json-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { airbyteStreamState as stateForStream } from '../protocol/state.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import type { DeclarativeOAuthTokenUpdateCallback } from './declarative.js';

const TASKS_API = 'https://tasks.googleapis.com/tasks/v1/';
const TASKS_READONLY_SCOPE = 'https://www.googleapis.com/auth/tasks.readonly';
const DEFAULT_RECORDS_LIMIT = 50;
const MAX_TASK_PAGE_SIZE = 100;
const MAX_TASK_LIST_PAGE_SIZE = 1000;
const MAX_RETRIES = 5;

type GoogleTasksStreamName = 'tasks' | 'lists_tasks';

interface GoogleTasksStreamDefinition {
  name: GoogleTasksStreamName;
  schema: AirbyteJsonSchema;
}

export interface GoogleTasksSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

const TASKS_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  required: ['id', 'updated'],
  properties: {
    id: { type: 'string' },
    etag: { type: ['string', 'null'] },
    kind: { type: ['string', 'null'] },
    title: { type: ['string', 'null'] },
    updated: { type: 'string', format: 'date-time' },
    selfLink: { type: ['string', 'null'] },
  },
  additionalProperties: true,
};

const LIST_TASKS_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  required: ['id', 'updated'],
  properties: {
    id: { type: 'string' },
    due: { type: ['string', 'null'] },
    etag: { type: ['string', 'null'] },
    kind: { type: ['string', 'null'] },
    links: { type: ['array', 'null'], items: { type: 'object', additionalProperties: true } },
    title: { type: ['string', 'null'] },
    status: { type: ['string', 'null'] },
    updated: { type: 'string', format: 'date-time' },
    position: { type: ['string', 'null'] },
    selfLink: { type: ['string', 'null'] },
    completed: { type: ['string', 'null'] },
    webViewLink: { type: ['string', 'null'] },
  },
  additionalProperties: true,
};

const GOOGLE_TASKS_STREAMS: GoogleTasksStreamDefinition[] = [
  { name: 'tasks', schema: TASKS_SCHEMA },
  { name: 'lists_tasks', schema: LIST_TASKS_SCHEMA },
];

const googleTasksSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-tasks',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'start_date'],
    additionalProperties: true,
    properties: {
      credentials: {
        type: 'object',
        required: ['auth_type'],
        additionalProperties: false,
        oneOf: [
          {
            title: 'Authenticate via Google (OAuth)',
            required: ['auth_type', 'client_id', 'client_secret', 'refresh_token'],
            properties: { auth_type: { const: 'Client' } },
          },
          {
            title: 'Access Token (expires after about 1 hour)',
            required: ['auth_type', 'access_token'],
            properties: { auth_type: { const: 'AccessToken' } },
          },
        ],
        properties: {
          auth_type: { type: 'string', enum: ['Client', 'AccessToken'] },
          client_id: { type: 'string', minLength: 1, airbyte_secret: true },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
          access_token: { type: 'string', minLength: 1, airbyte_secret: true },
        },
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$',
        description: 'Only task lists and tasks last updated on or after this UTC timestamp are synced.',
      },
      records_limit: {
        type: 'string',
        default: String(DEFAULT_RECORDS_LIMIT),
        description: 'Maximum number of records returned per request. Google allows up to 100 tasks or 1000 task lists.',
      },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    predicate_key: ['credentials', 'auth_type'],
    predicate_value: 'Client',
    oauth_config_specification: {
      oauth_connector_input_specification: {
        consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Ftasks.readonly&access_type=offline&{{state_param}}&include_granted_scopes=true&prompt=consent',
        access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
        scope: TASKS_READONLY_SCOPE,
      },
      complete_oauth_output_specification: {
        type: 'object',
        additionalProperties: false,
        properties: {
          refresh_token: {
            type: 'string',
            path_in_connector_config: ['credentials', 'refresh_token'],
            path_in_oauth_response: ['refresh_token'],
          },
        },
      },
      complete_oauth_server_input_specification: {
        type: 'object',
        additionalProperties: false,
        required: ['client_id', 'client_secret'],
        properties: {
          client_id: { type: 'string' },
          client_secret: { type: 'string', airbyte_secret: true },
        },
      },
      complete_oauth_server_output_specification: {
        type: 'object',
        additionalProperties: false,
        properties: {
          client_id: { type: 'string', path_in_connector_config: ['credentials', 'client_id'] },
          client_secret: { type: 'string', path_in_connector_config: ['credentials', 'client_secret'] },
        },
      },
    },
  },
};

/** Reads Google task lists and their tasks through the read-only Tasks API. */
export class GoogleTasksSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly pendingTokenUpdates = new WeakMap<AuthClient, Promise<void>>();

  constructor(private readonly options: GoogleTasksSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleTasksSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      validateConfiguration(configuration);
      await this.requestJson(configuration, tasksUrl('users/@me/lists', { maxResults: '1' }), signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    validateConfiguration(configuration);
    throwIfAborted(signal);
    return {
      streams: GOOGLE_TASKS_STREAMS.map((definition) => taskStreamFromDefinition(definition)),
    };
  }

  async *read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state: AirbyteStateMessage[] = [],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    validateConfiguration(configuration);
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const name = configured.stream.name as GoogleTasksStreamName;
      const definition = GOOGLE_TASKS_STREAMS.find((stream) => stream.name === name);
      if (definition === undefined) throw new ConfigurationError('Google Tasks stream ' + configured.stream.name + ' is not supported');
      if (configured.sync_mode !== 'full_refresh' && configured.sync_mode !== 'incremental') {
        throw new ConfigurationError('Google Tasks stream ' + name + ' does not support ' + configured.sync_mode + ' syncs');
      }

      const namespace = configured.stream.namespace ?? undefined;
      const previousState = configured.sync_mode === 'incremental'
        ? stateForStream(state, name, namespace)
        : {};
      const cursor = { timestamp: parseOptionalDate(previousState.updated) };
      const startDate = configuredStartDate(configuration);
      const minimumDate = Math.max(startDate, cursor.timestamp ?? startDate);

      const records = name === 'tasks'
        ? this.readTaskLists(configuration, minimumDate, cursor, signal)
        : this.readListTasks(configuration, minimumDate, cursor, signal);
      for await (const record of records) {
        yield recordMessage(name, record, namespace);
      }
      yield streamStateMessage(name, namespace, {
        updated: cursor.timestamp === undefined ? new Date(startDate).toISOString() : new Date(cursor.timestamp).toISOString(),
      });
    }
  }

  private async *readTaskLists(
    configuration: JsonObject,
    minimumDate: number,
    cursor: { timestamp: number | undefined },
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    const responseRecordsLimit = Math.min(recordsLimit(configuration), MAX_TASK_LIST_PAGE_SIZE);
    for await (const record of this.listItems(
      configuration,
      'users/@me/lists',
      responseRecordsLimit,
      signal,
    )) {
      yield* this.emitUpdatedRecord(record, minimumDate, cursor);
    }
  }

  private async *readListTasks(
    configuration: JsonObject,
    minimumDate: number,
    cursor: { timestamp: number | undefined },
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    const listPageSize = Math.min(recordsLimit(configuration), MAX_TASK_LIST_PAGE_SIZE);
    const taskPageSize = Math.min(recordsLimit(configuration), MAX_TASK_PAGE_SIZE);
    for await (const taskList of this.listItems(configuration, 'users/@me/lists', listPageSize, signal)) {
      throwIfAborted(signal);
      const taskListId = optionalString(taskList.id);
      if (taskListId === undefined) continue;
      for await (const task of this.listItems(
        configuration,
        'lists/' + encodeURIComponent(taskListId) + '/tasks',
        taskPageSize,
        signal,
        { updatedMin: new Date(minimumDate).toISOString() },
      )) {
        yield* this.emitUpdatedRecord(task, minimumDate, cursor);
      }
    }
  }

  private async *emitUpdatedRecord(
    record: JsonObject,
    minimumDate: number,
    cursor: { timestamp: number | undefined },
  ): AsyncGenerator<JsonObject> {
    if (typeof record.id !== 'string') return;
    const updated = parseOptionalDate(record.updated);
    if (updated === undefined || updated < minimumDate) return;
    if (cursor.timestamp === undefined || updated > cursor.timestamp) cursor.timestamp = updated;
    yield record;
  }

  private async *listItems(
    configuration: JsonObject,
    endpoint: string,
    pageSize: number,
    signal?: AbortSignal,
    query: Record<string, string> = {},
  ): AsyncGenerator<JsonObject> {
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      const parameters: Record<string, string> = { maxResults: String(pageSize), ...query };
      if (pageToken !== undefined) parameters.pageToken = pageToken;
      const response = await this.requestJson(configuration, tasksUrl(endpoint, parameters), signal);
      for (const item of objectArray(response.items)) yield item;
      const nextPageToken = optionalString(response.nextPageToken);
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) {
          throw new SyncError('Google Tasks returned a repeated page token for ' + endpoint);
        }
        seenPageTokens.add(nextPageToken);
      }
      pageToken = nextPageToken;
    } while (pageToken !== undefined);
  }

  private async requestJson(configuration: JsonObject, url: URL, signal?: AbortSignal): Promise<JsonObject> {
    for (let attempt = 0; ; attempt += 1) {
      throwIfAborted(signal);
      const response = await this.request(configuration, url, signal);
      if (!response.ok) {
        const body = await readErrorResponseBody(response);
        if (attempt < MAX_RETRIES && isRetryable(response.status, body)) {
          await waitFor(parseRetryAfter(response.headers.get('retry-after')) ?? Math.min(250 * (2 ** attempt), 8_000), signal);
          continue;
        }
        throw new GoogleTasksApiError(
          response.status,
          'Google Tasks API returned HTTP ' + response.status + (body.length > 0 ? ': ' + body.slice(0, 500) : ''),
        );
      }
      const payload = await readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google Tasks API');
      if (!isJsonObject(payload)) throw new SyncError('Google Tasks API response must be a JSON object');
      return payload;
    }
  }

  private async request(configuration: JsonObject, url: URL, signal?: AbortSignal): Promise<Response> {
    const credentials = objectOption(configuration.credentials, 'credentials');
    const authType = requiredString(credentials, 'auth_type', 'credentials');
    let headers: Headers;
    if (authType === 'AccessToken') {
      headers = new Headers({ authorization: 'Bearer ' + requiredString(credentials, 'access_token', 'credentials') });
    } else {
      const client = await this.authClient(configuration);
      headers = new Headers(await client.getRequestHeaders(url.toString()));
      await this.pendingTokenUpdates.get(client);
    }
    headers.set('accept', 'application/json');
    const requestSignal = signal === undefined
      ? AbortSignal.timeout(30_000)
      : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    return this.fetcher(url, { method: 'GET', headers, redirect: 'error', signal: requestSignal });
  }

  private authClient(configuration: JsonObject): Promise<AuthClient> {
    let pending = this.authClients.get(configuration);
    if (pending !== undefined) return pending;
    pending = this.createAuthClient(configuration);
    this.authClients.set(configuration, pending);
    return pending;
  }

  private async createAuthClient(configuration: JsonObject): Promise<AuthClient> {
    const credentials = objectOption(configuration.credentials, 'credentials');
    const client = new OAuth2Client(
      requiredString(credentials, 'client_id', 'credentials'),
      requiredString(credentials, 'client_secret', 'credentials'),
    );
    client.setCredentials({ refresh_token: requiredString(credentials, 'refresh_token', 'credentials') });
    if (this.options.onOAuthTokenUpdated !== undefined) {
      client.on('tokens', (tokens) => {
        const accessToken = tokens.access_token;
        if (typeof accessToken !== 'string') return;
        const update = this.options.onOAuthTokenUpdated!({
          accessToken,
          ...(typeof tokens.refresh_token !== 'string' ? {} : { refreshToken: tokens.refresh_token }),
          ...(typeof tokens.expiry_date !== 'number' ? {} : { expiresAt: tokens.expiry_date }),
        });
        this.pendingTokenUpdates.set(client, Promise.resolve(update));
      });
    }
    return client;
  }
}

function taskStreamFromDefinition(definition: GoogleTasksStreamDefinition): AirbyteStream {
  return {
    name: definition.name,
    json_schema: structuredClone(definition.schema),
    supported_sync_modes: ['full_refresh', 'incremental'],
    source_defined_cursor: true,
    default_cursor_field: ['updated'],
    source_defined_primary_key: [['id']],
    is_resumable: false,
  };
}

function validateConfiguration(configuration: JsonObject): void {
  const credentials = objectOption(configuration.credentials, 'credentials');
  const authType = requiredString(credentials, 'auth_type', 'credentials');
  if (authType === 'Client') {
    requiredString(credentials, 'client_id', 'credentials');
    requiredString(credentials, 'client_secret', 'credentials');
    requiredString(credentials, 'refresh_token', 'credentials');
  } else if (authType === 'AccessToken') {
    requiredString(credentials, 'access_token', 'credentials');
  } else {
    throw new ConfigurationError('credentials.auth_type must be Client or AccessToken');
  }
  configuredStartDate(configuration);
  recordsLimit(configuration);
}

function configuredStartDate(configuration: JsonObject): number {
  const value = optionalString(configuration.start_date);
  if (value === undefined || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/u.test(value)) {
    throw new ConfigurationError('start_date must be a UTC datetime string ending with Z');
  }
  const date = Date.parse(value);
  if (!Number.isFinite(date)) throw new ConfigurationError('start_date must be a valid UTC datetime string');
  return date;
}

function recordsLimit(configuration: JsonObject): number {
  const rawValue = configuration.records_limit;
  if (rawValue === undefined) return DEFAULT_RECORDS_LIMIT;
  const value = optionalString(rawValue);
  if (value === undefined) throw new ConfigurationError('records_limit must be a positive integer string');
  if (!/^\d+$/u.test(value)) throw new ConfigurationError('records_limit must be a positive integer string');
  const limit = Number(value);
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new ConfigurationError('records_limit must be a positive integer string');
  }
  return limit;
}

function streamStateMessage(name: string, namespace: string | undefined, streamState: JsonObject): AirbyteMessage {
  return {
    type: 'STATE',
    state: {
      type: 'STREAM',
      stream: {
        stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
        stream_state: streamState,
      },
    },
  };
}

function recordMessage(stream: string, data: JsonObject, namespace: string | undefined): AirbyteMessage {
  return {
    type: 'RECORD',
    record: {
      stream,
      ...(namespace === undefined ? {} : { namespace }),
      data,
      emitted_at: Date.now(),
    },
  };
}

function tasksUrl(path: string, parameters: Record<string, string> = {}): URL {
  const url = new URL(path, TASKS_API);
  for (const [key, value] of Object.entries(parameters)) url.searchParams.set(key, value);
  return url;
}

function objectOption(value: JsonValue | undefined, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(name + ' must be an object');
  return value;
}

function requiredString(value: JsonObject, key: string, parent?: string): string {
  const result = optionalString(value[key]);
  if (result === undefined || result.trim().length === 0) {
    throw new ConfigurationError((parent === undefined ? key : parent + '.' + key) + ' must be a non-empty string');
  }
  return result;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function objectArray(value: JsonValue | undefined): JsonObject[] {
  if (!Array.isArray(value)) return [];
  return value.filter(isJsonObject);
}

function parseOptionalDate(value: JsonValue | undefined): number | undefined {
  if (typeof value !== 'string') return undefined;
  const date = Date.parse(value);
  return Number.isFinite(date) ? date : undefined;
}

function isRetryable(status: number, body: string): boolean {
  if (status === 429 || status >= 500) return true;
  return status === 403 && /rateLimitExceeded|userRateLimitExceeded/iu.test(body);
}

function parseRetryAfter(header: string | null): number | undefined {
  if (header === null) return undefined;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 30 * 60 * 1000);
  const date = Date.parse(header);
  if (Number.isFinite(date)) return Math.min(Math.max(0, date - Date.now()), 30 * 60 * 1000);
  return undefined;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

async function waitFor(milliseconds: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timeout);
      signal?.removeEventListener('abort', onAbort);
      reject(signal?.reason ?? new DOMException('The operation was aborted', 'AbortError'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

class GoogleTasksApiError extends SyncError {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}
