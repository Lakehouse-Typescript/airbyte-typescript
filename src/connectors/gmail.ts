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

const GMAIL_API = 'https://gmail.googleapis.com/gmail/v1/';
const GMAIL_READONLY_SCOPE = 'https://www.googleapis.com/auth/gmail.readonly';
const DEFAULT_START_DATE = Date.parse('2004-04-01T00:00:00.000Z');
const DEFAULT_PAGE_SIZE = 500;
const MAX_RETRIES = 5;
const MESSAGE_CURSOR = 'internalDate';
const INCREMENTAL_LOOKBACK_MS = 60 * 60 * 1000;

type GmailStreamName =
  | 'profile'
  | 'drafts'
  | 'labels'
  | 'labels_details'
  | 'messages'
  | 'messages_details'
  | 'threads'
  | 'threads_details';

interface GmailStreamDefinition {
  name: GmailStreamName;
  primaryKey: string[];
  schema: AirbyteJsonSchema;
  supportedSyncModes: Array<'full_refresh' | 'incremental'>;
  cursorField?: string[];
}

export interface GmailSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

const OBJECT_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  additionalProperties: true,
};

const GMAIL_STREAMS: GmailStreamDefinition[] = [
  {
    name: 'profile',
    primaryKey: ['emailAddress'],
    schema: {
      type: 'object',
      properties: {
        emailAddress: { type: 'string' },
        messagesTotal: { type: 'integer' },
        threadsTotal: { type: 'integer' },
        historyId: { type: 'string' },
      },
      additionalProperties: true,
    },
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'drafts',
    primaryKey: ['id'],
    schema: OBJECT_SCHEMA,
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'labels',
    primaryKey: ['id'],
    schema: OBJECT_SCHEMA,
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'labels_details',
    primaryKey: ['id'],
    schema: OBJECT_SCHEMA,
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'messages',
    primaryKey: ['id'],
    schema: {
      type: 'object',
      properties: {
        id: { type: 'string' },
        threadId: { type: 'string' },
      },
      additionalProperties: true,
    },
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'messages_details',
    primaryKey: ['id'],
    schema: {
      type: 'object',
      properties: {
        id: { type: 'string' },
        threadId: { type: 'string' },
        labelIds: { type: 'array', items: { type: 'string' } },
        snippet: { type: 'string' },
        historyId: { type: 'string' },
        internalDate: { type: 'string' },
        payload: { type: 'object', additionalProperties: true },
        sizeEstimate: { type: 'integer' },
        raw: { type: 'string' },
      },
      additionalProperties: true,
    },
    supportedSyncModes: ['full_refresh', 'incremental'],
    cursorField: [MESSAGE_CURSOR],
  },
  {
    name: 'threads',
    primaryKey: ['id'],
    schema: {
      type: 'object',
      properties: {
        id: { type: 'string' },
        snippet: { type: 'string' },
        historyId: { type: 'string' },
      },
      additionalProperties: true,
    },
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'threads_details',
    primaryKey: ['id'],
    schema: OBJECT_SCHEMA,
    supportedSyncModes: ['full_refresh'],
  },
];

const gmailSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/gmail',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials'],
    additionalProperties: false,
    properties: {
      credentials: {
        type: 'object',
        required: ['client_id', 'client_secret', 'refresh_token'],
        additionalProperties: false,
        properties: {
          client_id: { type: 'string', minLength: 1 },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
        },
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        description: 'Lower bound for messages, drafts, and threads. When omitted, the full mailbox history is read.',
      },
      include_spam_and_trash: {
        type: 'boolean',
        default: false,
        description: 'Include messages and threads in Spam and Trash.',
      },
      user_agent: {
        type: 'string',
        minLength: 1,
        description: 'User-Agent header used for Gmail API requests.',
      },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    oauth_config_specification: {
      oauth_connector_input_specification: {
        consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fgmail.readonly&access_type=offline&{{state_param}}&prompt=consent',
        access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
        scope: GMAIL_READONLY_SCOPE,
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

/** Reads Gmail profile, labels, drafts, messages, and threads through the read-only Gmail API. */
export class GmailSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly pendingTokenUpdates = new WeakMap<AuthClient, Promise<void>>();

  constructor(private readonly options: GmailSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(gmailSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      validateConfiguration(configuration);
      const profile = await this.requestJson(configuration, gmailUrl('users/me/profile'), signal);
      if (typeof profile.emailAddress !== 'string' || profile.emailAddress.length === 0) {
        throw new SyncError('Gmail profile response is missing emailAddress');
      }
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
      streams: GMAIL_STREAMS.map((definition) => streamFromDefinition(definition)),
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
      const streamName = configured.stream.name as GmailStreamName;
      const definition = GMAIL_STREAMS.find((stream) => stream.name === streamName);
      if (definition === undefined) {
        throw new ConfigurationError(`Gmail stream ${configured.stream.name} is not supported`);
      }
      if (!definition.supportedSyncModes.includes(configured.sync_mode)) {
        throw new ConfigurationError(`Gmail stream ${streamName} does not support ${configured.sync_mode} syncs`);
      }
      const namespace = configured.stream.namespace ?? undefined;
      const previousState = stateForStream(state, streamName, namespace);
      const previousCursor = streamName === 'messages_details'
        ? parseOptionalTimestamp(previousState[MESSAGE_CURSOR])
        : undefined;
      let latestCursor = previousCursor;
      for await (const record of this.readStream(
        configuration,
        streamName,
        configured.sync_mode,
        previousCursor,
        signal,
      )) {
        if (streamName === 'messages_details') {
          const cursor = parseOptionalTimestamp(record[MESSAGE_CURSOR]);
          if (cursor !== undefined && (latestCursor === undefined || cursor > latestCursor)) latestCursor = cursor;
        }
        yield recordMessage(streamName, record, namespace);
      }
      if (streamName === 'messages_details') {
        yield streamStateMessage(streamName, namespace, {
          [MESSAGE_CURSOR]: latestCursor === undefined ? null : String(latestCursor),
        });
      }
    }
  }

  private async *readStream(
    configuration: JsonObject,
    stream: GmailStreamName,
    syncMode: 'full_refresh' | 'incremental',
    previousCursor: number | undefined,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    if (stream === 'profile') {
      yield await this.requestJson(configuration, gmailUrl('users/me/profile'), signal);
      return;
    }
    if (stream === 'labels' || stream === 'labels_details') {
      const labels = await this.listLabels(configuration, signal);
      if (stream === 'labels') {
        yield* labels;
        return;
      }
      for (const label of labels) {
        throwIfAborted(signal);
        const id = requiredString(label, 'id', 'Gmail label');
        yield await this.requestJson(configuration, gmailUrl(`users/me/labels/${encodeURIComponent(id)}`), signal);
      }
      return;
    }
    if (stream === 'drafts') {
      yield* this.listRecords(configuration, 'users/me/drafts', 'drafts', searchQuery(configuration), signal);
      return;
    }
    if (stream === 'messages' || stream === 'messages_details') {
      const cursorStart = syncMode === 'incremental' && previousCursor !== undefined
        ? Math.max(startDate(configuration) ?? DEFAULT_START_DATE, previousCursor - INCREMENTAL_LOOKBACK_MS)
        : startDate(configuration) ?? DEFAULT_START_DATE;
      const messages = this.listRecords(
        configuration,
        'users/me/messages',
        'messages',
        searchQuery(configuration, cursorStart),
        signal,
      );
      if (stream === 'messages') {
        yield* messages;
        return;
      }
      for await (const message of messages) {
        throwIfAborted(signal);
        const id = requiredString(message, 'id', 'Gmail message');
        const detailUrl = gmailUrl(`users/me/messages/${encodeURIComponent(id)}`);
        detailUrl.searchParams.set('format', 'full');
        const detail = await this.requestJson(configuration, detailUrl, signal);
        const internalDate = parseOptionalTimestamp(detail[MESSAGE_CURSOR]);
        const minimumDate = startDate(configuration) ?? DEFAULT_START_DATE;
        if (internalDate !== undefined && internalDate >= minimumDate) yield detail;
      }
      return;
    }
    if (stream === 'threads' || stream === 'threads_details') {
      const threads = this.listRecords(
        configuration,
        'users/me/threads',
        'threads',
        searchQuery(configuration),
        signal,
      );
      if (stream === 'threads') {
        yield* threads;
        return;
      }
      for await (const thread of threads) {
        throwIfAborted(signal);
        const id = requiredString(thread, 'id', 'Gmail thread');
        const detailUrl = gmailUrl(`users/me/threads/${encodeURIComponent(id)}`);
        detailUrl.searchParams.set('format', 'full');
        yield await this.requestJson(configuration, detailUrl, signal);
      }
      return;
    }
    throw new ConfigurationError(`Gmail stream ${stream} is not supported`);
  }

  private async listLabels(configuration: JsonObject, signal?: AbortSignal): Promise<JsonObject[]> {
    const response = await this.requestJson(configuration, gmailUrl('users/me/labels'), signal);
    return objectArray(response.labels);
  }

  private async *listRecords(
    configuration: JsonObject,
    endpoint: string,
    listKey: string,
    query: string | undefined,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      const url = gmailUrl(endpoint);
      url.searchParams.set('maxResults', String(DEFAULT_PAGE_SIZE));
      if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
      if (query !== undefined && query.length > 0) url.searchParams.set('q', query);
      if (endpoint.endsWith('/messages') || endpoint.endsWith('/threads') || endpoint.endsWith('/drafts')) {
        url.searchParams.set('includeSpamTrash', String(includeSpamAndTrash(configuration)));
      }
      const response = await this.requestJson(configuration, url, signal);
      for (const record of objectArray(response[listKey])) yield record;
      const nextPageToken = optionalString(response.nextPageToken);
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) throw new SyncError(`Gmail returned a repeated page token for ${endpoint}`);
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
          await waitFor(parseRetryAfter(response.headers.get('retry-after'), body)
            ?? Math.min(250 * (2 ** attempt), 8_000), signal);
          continue;
        }
        throw new SyncError(
          `Gmail API returned HTTP ${response.status}${body.length > 0 ? `: ${body.slice(0, 500)}` : ''}`,
        );
      }
      const payload = await readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Gmail API');
      if (!isJsonObject(payload)) throw new SyncError('Gmail API response must be a JSON object');
      return payload;
    }
  }

  private async request(configuration: JsonObject, url: URL, signal?: AbortSignal): Promise<Response> {
    const client = await this.authClient(configuration);
    const headers = new Headers(await client.getRequestHeaders(url.toString()));
    await this.pendingTokenUpdates.get(client);
    const userAgent = optionalString(configuration.user_agent);
    if (userAgent !== undefined) {
      if (userAgent.trim().length === 0 || /[\r\n]/u.test(userAgent)) {
        throw new ConfigurationError('user_agent must be a non-empty single-line value');
      }
      try {
        headers.set('user-agent', userAgent);
      } catch (error) {
        throw new ConfigurationError('user_agent is invalid', { cause: error });
      }
    }
    const requestSignal = signal === undefined
      ? AbortSignal.timeout(30_000)
      : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    return this.fetcher(url, { headers, redirect: 'error', signal: requestSignal });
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

function streamFromDefinition(definition: GmailStreamDefinition): AirbyteStream {
  return {
    name: definition.name,
    json_schema: structuredClone(definition.schema),
    supported_sync_modes: [...definition.supportedSyncModes],
    source_defined_cursor: definition.cursorField !== undefined,
    default_cursor_field: definition.cursorField ?? [],
    source_defined_primary_key: [definition.primaryKey],
    is_resumable: false,
  };
}

function validateConfiguration(configuration: JsonObject): void {
  const credentials = objectOption(configuration.credentials, 'credentials');
  requiredString(credentials, 'client_id', 'credentials');
  requiredString(credentials, 'client_secret', 'credentials');
  requiredString(credentials, 'refresh_token', 'credentials');
  startDate(configuration);
  includeSpamAndTrash(configuration);
  const userAgent = optionalString(configuration.user_agent);
  if (configuration.user_agent !== undefined && userAgent === undefined) {
    throw new ConfigurationError('user_agent must be a string');
  }
}

function startDate(configuration: JsonObject): number | undefined {
  const value = optionalString(configuration.start_date);
  if (configuration.start_date !== undefined && value === undefined) {
    throw new ConfigurationError('start_date must be a valid datetime string');
  }
  if (value === undefined) return undefined;
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) throw new ConfigurationError('start_date must be a valid datetime string');
  return timestamp;
}

function searchQuery(configuration: JsonObject, lowerBound?: number): string | undefined {
  const effectiveBound = lowerBound ?? startDate(configuration);
  if (effectiveBound === undefined) return undefined;
  const afterSeconds = Math.max(0, Math.floor(effectiveBound / 1000) - 1);
  return `after:${afterSeconds}`;
}

function includeSpamAndTrash(configuration: JsonObject): boolean {
  return booleanOption(configuration.include_spam_and_trash, false, 'include_spam_and_trash');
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

function gmailUrl(path: string): URL {
  return new URL(path, GMAIL_API);
}

function objectOption(value: JsonValue | undefined, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value;
}

function requiredString(value: JsonObject, key: string, parent?: string): string {
  const result = optionalString(value[key]);
  if (result === undefined || result.trim().length === 0) {
    throw new ConfigurationError(`${parent === undefined ? key : `${parent}.${key}`} must be a non-empty string`);
  }
  return result;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function booleanOption(value: JsonValue | undefined, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`${name} must be a boolean`);
  return value;
}

function objectArray(value: JsonValue | undefined): JsonObject[] {
  if (!Array.isArray(value)) return [];
  return value.filter(isJsonObject);
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseOptionalTimestamp(value: JsonValue | undefined): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value) && value >= 0) return value;
  if (typeof value === 'string' && /^\d+$/u.test(value)) {
    const timestamp = Number(value);
    if (Number.isSafeInteger(timestamp)) return timestamp;
  }
  return undefined;
}

function isRetryable(status: number, body: string): boolean {
  if (status === 429 || status >= 500) return true;
  if (status !== 403) return false;
  return /rateLimitExceeded|userRateLimitExceeded|quotaExceeded|Retry after/iu.test(body);
}

function parseRetryAfter(header: string | null, body: string): number | undefined {
  if (header !== null) {
    const seconds = Number(header);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 30 * 60 * 1000);
    const date = Date.parse(header);
    if (Number.isFinite(date)) return Math.min(Math.max(0, date - Date.now()), 30 * 60 * 1000);
  }
  const match = body.match(/Retry after\s+(\d{4}-\d{2}-\d{2}[T ][^\s"']+)/iu);
  if (match?.[1] !== undefined) {
    const date = Date.parse(match[1]);
    if (Number.isFinite(date)) return Math.min(Math.max(0, date - Date.now()), 30 * 60 * 1000);
  }
  return undefined;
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

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}
