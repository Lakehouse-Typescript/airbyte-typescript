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

const CALENDAR_API = 'https://www.googleapis.com/calendar/v3/';
const CALENDAR_READONLY_SCOPE = 'https://www.googleapis.com/auth/calendar.readonly';
const ACL_READONLY_SCOPE = 'https://www.googleapis.com/auth/calendar.acls.readonly';
const DEFAULT_EVENT_START = Date.parse('2000-01-01T00:00:00.000Z');
const MAX_RESULTS = 250;
const MAX_FREE_BUSY_CALENDARS = 50;
const MAX_RETRIES = 5;
const MAX_REQUESTS_PER_MINUTE = 500;
const MAX_UPDATED_MIN_AGE_MS = 21 * 24 * 60 * 60 * 1000;

type GoogleCalendarStreamName =
  | 'colors'
  | 'settings'
  | 'calendarlist'
  | 'calendars'
  | 'events'
  | 'acl'
  | 'freebusy';

interface GoogleCalendarStreamDefinition {
  name: GoogleCalendarStreamName;
  schema: AirbyteJsonSchema;
  primaryKey: string[][];
  supportedSyncModes: Array<'full_refresh' | 'incremental'>;
  cursorField?: string[];
}

interface GoogleCalendarEntry extends JsonObject {
  id?: string;
  accessRole?: string;
  primary?: boolean;
  deleted?: boolean;
}

interface CalendarTarget {
  apiId: string;
  outputId: string;
  accessRole?: string;
  deleted?: boolean;
}

interface RequestBudget {
  timestamps: number[];
}

export interface GoogleCalendarSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

const OBJECT_SCHEMA: AirbyteJsonSchema = { type: 'object', additionalProperties: true };

const GOOGLE_CALENDAR_STREAMS: GoogleCalendarStreamDefinition[] = [
  {
    name: 'colors',
    schema: {
      type: 'object',
      properties: {
        kind: { type: 'string' },
        updated: { type: 'string', format: 'date-time' },
        calendar: { type: 'object', additionalProperties: true },
        event: { type: 'object', additionalProperties: true },
      },
      additionalProperties: true,
    },
    primaryKey: [['kind']],
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'settings',
    schema: {
      type: 'object',
      properties: { id: { type: 'string' }, value: { type: 'string' }, etag: { type: 'string' } },
      additionalProperties: true,
    },
    primaryKey: [['id']],
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'calendarlist',
    schema: OBJECT_SCHEMA,
    primaryKey: [['id']],
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'calendars',
    schema: OBJECT_SCHEMA,
    primaryKey: [['id']],
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'events',
    schema: {
      type: 'object',
      properties: {
        calendar_id: { type: 'string' },
        id: { type: 'string' },
        updated: { type: 'string', format: 'date-time' },
        status: { type: 'string' },
        start: { type: 'object', additionalProperties: true },
        end: { type: 'object', additionalProperties: true },
        originalStartTime: { type: 'object', additionalProperties: true },
      },
      additionalProperties: true,
    },
    primaryKey: [['calendar_id'], ['id']],
    supportedSyncModes: ['full_refresh', 'incremental'],
    cursorField: ['updated'],
  },
  {
    name: 'acl',
    schema: {
      type: 'object',
      properties: { calendar_id: { type: 'string' }, id: { type: 'string' }, role: { type: 'string' } },
      additionalProperties: true,
    },
    primaryKey: [['calendar_id'], ['id']],
    supportedSyncModes: ['full_refresh'],
  },
  {
    name: 'freebusy',
    schema: {
      type: 'object',
      properties: {
        calendar_id: { type: 'string' },
        start: { type: 'string', format: 'date-time' },
        end: { type: 'string', format: 'date-time' },
      },
      additionalProperties: true,
    },
    primaryKey: [['calendar_id'], ['start'], ['end']],
    supportedSyncModes: ['full_refresh'],
  },
];

const googleCalendarSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-calendar',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials'],
    additionalProperties: false,
    properties: {
      credentials: {
        type: 'object',
        required: ['auth_type', 'client_id', 'client_secret', 'refresh_token'],
        additionalProperties: false,
        properties: {
          auth_type: { type: 'string', enum: ['oauth2.0', 'manual'] },
          client_id: { type: 'string', minLength: 1 },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
        },
      },
      calendarid: {
        type: 'string',
        description: 'Calendar ID to use for events, ACL, and free/busy. Leave blank to read all accessible calendars.',
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        description: 'Earliest event update time. When omitted, event history starts at 2000-01-01 UTC.',
      },
      user_agent: {
        type: 'string',
        minLength: 1,
        description: 'User-Agent header used for Google Calendar API requests.',
      },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    predicate_key: ['credentials', 'auth_type'],
    predicate_value: 'oauth2.0',
    oauth_config_specification: {
      oauth_connector_input_specification: {
        consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcalendar.readonly%20https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcalendar.acls.readonly&access_type=offline&{{state_param}}&prompt=consent',
        access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
        scope: `${CALENDAR_READONLY_SCOPE} ${ACL_READONLY_SCOPE}`,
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

/** Reads Google Calendar resources and events through the read-only Calendar API. */
export class GoogleCalendarSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly pendingTokenUpdates = new WeakMap<AuthClient, Promise<void>>();
  private readonly requestBudgets = new WeakMap<JsonObject, RequestBudget>();

  constructor(private readonly options: GoogleCalendarSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleCalendarSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      validateConfiguration(configuration);
      const selectedCalendar = configuredCalendarId(configuration);
      if (selectedCalendar === undefined) {
        await this.listCalendarEntries(configuration, signal);
      } else {
        await this.requestJson(configuration, calendarUrl(`calendars/${encodeURIComponent(selectedCalendar)}`), signal);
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
    return { streams: GOOGLE_CALENDAR_STREAMS.map(calendarStreamFromDefinition) };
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
      const name = configured.stream.name as GoogleCalendarStreamName;
      const definition = GOOGLE_CALENDAR_STREAMS.find((stream) => stream.name === name);
      if (definition === undefined) throw new ConfigurationError(`Google Calendar stream ${configured.stream.name} is not supported`);
      if (!definition.supportedSyncModes.includes(configured.sync_mode)) {
        throw new ConfigurationError(`Google Calendar stream ${name} does not support ${configured.sync_mode} syncs`);
      }
      const namespace = configured.stream.namespace ?? undefined;
      if (name === 'events') {
        const previousState = stateForStream(state, name, namespace);
        const previousCursor = parseOptionalDate(previousState.updated);
        const cursor: { timestamp: number | undefined } = { timestamp: previousCursor };
        for await (const record of this.readEvents(
          configuration,
          configured.sync_mode,
          previousCursor,
          signal,
          cursor,
        )) {
          yield recordMessage(name, record, namespace);
        }
        yield streamStateMessage(name, namespace, {
          updated: cursor.timestamp === undefined ? null : new Date(cursor.timestamp).toISOString(),
        });
        continue;
      }
      for await (const record of this.readStream(configuration, name, signal)) {
        yield recordMessage(name, record, namespace);
      }
    }
  }

  private async *readStream(
    configuration: JsonObject,
    name: Exclude<GoogleCalendarStreamName, 'events'>,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    if (name === 'colors') {
      yield await this.requestJson(configuration, calendarUrl('colors'), signal);
      return;
    }
    if (name === 'settings') {
      yield* this.listItems(configuration, 'users/me/settings', 'items', signal);
      return;
    }
    if (name === 'calendarlist') {
      for (const calendar of await this.listCalendarEntries(configuration, signal)) yield calendar;
      return;
    }
    if (name === 'calendars') {
      const calendars = await this.listCalendarEntries(configuration, signal, { minAccessRole: 'reader' });
      for (const calendar of calendars) {
        if (calendar.deleted === true || typeof calendar.id !== 'string') continue;
        try {
          yield await this.requestJson(
            configuration,
            calendarUrl(`calendars/${encodeURIComponent(calendar.id)}`),
            signal,
          );
        } catch (error) {
          if (isUnavailableCalendar(error)) continue;
          throw error;
        }
      }
      return;
    }
    if (name === 'acl') {
      const targets = await this.calendarTargets(configuration, signal, 'owner');
      for (const target of targets) {
        try {
          for await (const rule of this.listItems(
            configuration,
            `calendars/${encodeURIComponent(target.apiId)}/acl`,
            'items',
            signal,
            { showDeleted: 'true', maxResults: String(MAX_RESULTS) },
          )) {
            yield { ...rule, calendar_id: target.outputId };
          }
        } catch (error) {
          if (isUnavailableCalendar(error)) continue;
          throw error;
        }
      }
      return;
    }
    if (name === 'freebusy') {
      yield* this.readFreeBusy(configuration, signal);
      return;
    }
    throw new ConfigurationError(`Google Calendar stream ${name} is not supported`);
  }

  private async *readEvents(
    configuration: JsonObject,
    syncMode: 'full_refresh' | 'incremental',
    previousCursor: number | undefined,
    signal: AbortSignal | undefined,
    cursor: { timestamp: number | undefined },
  ): AsyncGenerator<JsonObject> {
    const now = Date.now();
    const startDate = configuredStartDate(configuration) ?? DEFAULT_EVENT_START;
    const cursorIsStale = syncMode === 'incremental'
      && previousCursor !== undefined
      && now - previousCursor > MAX_UPDATED_MIN_AGE_MS;
    const minimumDate = syncMode === 'incremental' && previousCursor !== undefined && !cursorIsStale
      ? Math.max(startDate, previousCursor)
      : startDate;
    const serverUpdatedMin = now - minimumDate <= MAX_UPDATED_MIN_AGE_MS
      ? new Date(minimumDate).toISOString()
      : undefined;
    const targets = await this.calendarTargets(configuration, signal, 'events');

    for (const target of targets) {
      throwIfAborted(signal);
      let pageToken: string | undefined;
      const seenPageTokens = new Set<string>();
      do {
        const url = calendarUrl(`calendars/${encodeURIComponent(target.apiId)}/events`);
        url.searchParams.set('maxResults', '2500');
        url.searchParams.set('showDeleted', 'true');
        url.searchParams.set('singleEvents', 'false');
        if (serverUpdatedMin !== undefined) url.searchParams.set('updatedMin', serverUpdatedMin);
        if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
        let response: JsonObject;
        try {
          response = await this.requestJson(configuration, url, signal);
        } catch (error) {
          if (isUnavailableCalendar(error)) break;
          throw error;
        }
        for (const event of objectArray(response.items)) {
          throwIfAborted(signal);
          if (typeof event.id !== 'string') continue;
          const record: JsonObject = { ...event, calendar_id: target.outputId };
          const eventUpdated = parseOptionalDate(record.updated);
          if (record.status === 'cancelled' && eventUpdated === undefined) {
            const tombstoneTime = Math.max(previousCursor ?? 0, now - 60 * 60 * 1000);
            record.updated = new Date(tombstoneTime).toISOString();
          }
          const recordTimestamp = parseOptionalDate(record.updated);
          if (recordTimestamp !== undefined && recordTimestamp < startDate) continue;
          if (recordTimestamp !== undefined && (cursor.timestamp === undefined || recordTimestamp > cursor.timestamp)) {
            cursor.timestamp = recordTimestamp;
          }
          yield record;
        }
        const nextPageToken = optionalString(response.nextPageToken);
        if (nextPageToken !== undefined) {
          if (seenPageTokens.has(nextPageToken)) throw new SyncError('Google Calendar returned a repeated events page token');
          seenPageTokens.add(nextPageToken);
        }
        pageToken = nextPageToken;
        if (pageToken === undefined) {
          const nextSyncToken = optionalString(response.nextSyncToken);
          if (nextSyncToken !== undefined) break;
        }
      } while (pageToken !== undefined);
    }
  }

  private async *readFreeBusy(configuration: JsonObject, signal?: AbortSignal): AsyncGenerator<JsonObject> {
    const targets = await this.calendarTargets(configuration, signal, 'freebusy');
    const timeMin = new Date(Date.now() - 30 * 24 * 60 * 60 * 1000).toISOString();
    const timeMax = new Date(Date.now() + 45 * 24 * 60 * 60 * 1000).toISOString();
    for (let offset = 0; offset < targets.length; offset += MAX_FREE_BUSY_CALENDARS) {
      throwIfAborted(signal);
      const batch = targets.slice(offset, offset + MAX_FREE_BUSY_CALENDARS);
      const response = await this.requestJson(
        configuration,
        calendarUrl('freeBusy'),
        signal,
        {
          method: 'POST',
          body: JSON.stringify({
            timeMin,
            timeMax,
            calendarExpansionMax: MAX_FREE_BUSY_CALENDARS,
            items: batch.map((target) => ({ id: target.apiId })),
          }),
        },
      );
      if (!isJsonObject(response.calendars)) continue;
      for (const target of batch) {
        const calendarResult = response.calendars[target.apiId];
        if (!isJsonObject(calendarResult) || !Array.isArray(calendarResult.busy)) continue;
        for (const busy of calendarResult.busy) {
          if (!isJsonObject(busy) || typeof busy.start !== 'string' || typeof busy.end !== 'string') continue;
          yield { calendar_id: target.outputId, start: busy.start, end: busy.end };
        }
      }
    }
  }

  private async calendarTargets(
    configuration: JsonObject,
    signal: AbortSignal | undefined,
    purpose: 'events' | 'owner' | 'freebusy',
  ): Promise<CalendarTarget[]> {
    const selectedCalendar = configuredCalendarId(configuration);
    if (selectedCalendar !== undefined) {
      const calendars = await this.listCalendarEntries(configuration, signal);
      const entry = calendars.find((calendar) => calendar.id === selectedCalendar
        || selectedCalendar === 'primary' && calendar.primary === true);
      if (purpose === 'owner' && entry !== undefined && entry.accessRole !== 'owner') return [];
      if (purpose === 'events' && entry?.accessRole === 'freeBusyReader') return [];
      return [{
        apiId: selectedCalendar,
        outputId: typeof entry?.id === 'string' ? entry.id : selectedCalendar,
        ...(typeof entry?.accessRole === 'string' ? { accessRole: entry.accessRole } : {}),
        ...(entry?.deleted === true ? { deleted: true } : {}),
      }];
    }

    const calendars = await this.listCalendarEntries(configuration, signal);
    return calendars.flatMap((calendar) => {
      if (calendar.deleted === true || typeof calendar.id !== 'string') return [];
      if (purpose === 'events' && calendar.accessRole === 'freeBusyReader') return [];
      if (purpose === 'owner' && calendar.accessRole !== 'owner') return [];
      return [{
        apiId: calendar.id,
        outputId: calendar.id,
        ...(typeof calendar.accessRole === 'string' ? { accessRole: calendar.accessRole } : {}),
      }];
    });
  }

  private async listCalendarEntries(
    configuration: JsonObject,
    signal?: AbortSignal,
    options: { minAccessRole?: string } = {},
  ): Promise<GoogleCalendarEntry[]> {
    const query: Record<string, string> = {
      maxResults: String(MAX_RESULTS),
      showDeleted: 'true',
      showHidden: 'true',
      ...options,
    };
    const calendars: GoogleCalendarEntry[] = [];
    for await (const entry of this.listItems(configuration, 'users/me/calendarList', 'items', signal, query)) {
      calendars.push(entry as GoogleCalendarEntry);
    }
    return calendars;
  }

  private async *listItems(
    configuration: JsonObject,
    endpoint: string,
    listKey: string,
    signal?: AbortSignal,
    query: Record<string, string> = {},
  ): AsyncGenerator<JsonObject> {
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      const url = calendarUrl(endpoint);
      for (const [key, value] of Object.entries(query)) url.searchParams.set(key, value);
      if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
      const response = await this.requestJson(configuration, url, signal);
      for (const item of objectArray(response[listKey])) yield item;
      const nextPageToken = optionalString(response.nextPageToken);
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) throw new SyncError(`Google Calendar returned a repeated page token for ${endpoint}`);
        seenPageTokens.add(nextPageToken);
      }
      pageToken = nextPageToken;
    } while (pageToken !== undefined);
  }

  private async requestJson(
    configuration: JsonObject,
    url: URL,
    signal?: AbortSignal,
    init: { method?: 'GET' | 'POST'; body?: string } = {},
  ): Promise<JsonObject> {
    for (let attempt = 0; ; attempt += 1) {
      throwIfAborted(signal);
      const response = await this.request(configuration, url, signal, init);
      if (!response.ok) {
        const body = await readErrorResponseBody(response);
        if (attempt < MAX_RETRIES && isRetryable(response.status, body)) {
          await waitFor(parseRetryAfter(response.headers.get('retry-after'), body)
            ?? Math.min(250 * (2 ** attempt), 8_000), signal);
          continue;
        }
        throw new GoogleCalendarApiError(
          response.status,
          `Google Calendar API returned HTTP ${response.status}${body.length > 0 ? `: ${body.slice(0, 500)}` : ''}`,
        );
      }
      const payload = await readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google Calendar API');
      if (!isJsonObject(payload)) throw new SyncError('Google Calendar API response must be a JSON object');
      return payload;
    }
  }

  private async request(
    configuration: JsonObject,
    url: URL,
    signal?: AbortSignal,
    init: { method?: 'GET' | 'POST'; body?: string } = {},
  ): Promise<Response> {
    await this.acquireRequestBudget(configuration, signal);
    const client = await this.authClient(configuration);
    const headers = new Headers(await client.getRequestHeaders(url.toString()));
    await this.pendingTokenUpdates.get(client);
    headers.set('accept', 'application/json');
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
    if (init.body !== undefined) headers.set('content-type', 'application/json');
    const requestSignal = signal === undefined
      ? AbortSignal.timeout(30_000)
      : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    return this.fetcher(url, {
      method: init.method ?? 'GET',
      headers,
      ...(init.body === undefined ? {} : { body: init.body }),
      redirect: 'error',
      signal: requestSignal,
    });
  }

  private async acquireRequestBudget(configuration: JsonObject, signal?: AbortSignal): Promise<void> {
    let budget = this.requestBudgets.get(configuration);
    if (budget === undefined) {
      budget = { timestamps: [] };
      this.requestBudgets.set(configuration, budget);
    }
    while (true) {
      throwIfAborted(signal);
      const now = Date.now();
      budget.timestamps = budget.timestamps.filter((timestamp) => now - timestamp < 60_000);
      if (budget.timestamps.length < MAX_REQUESTS_PER_MINUTE) {
        budget.timestamps.push(now);
        return;
      }
      await waitFor(Math.max(1, budget.timestamps[0]! + 60_000 - now), signal);
    }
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

function calendarStreamFromDefinition(definition: GoogleCalendarStreamDefinition): AirbyteStream {
  return {
    name: definition.name,
    json_schema: structuredClone(definition.schema),
    supported_sync_modes: [...definition.supportedSyncModes],
    source_defined_cursor: definition.cursorField !== undefined,
    default_cursor_field: definition.cursorField ?? [],
    source_defined_primary_key: structuredClone(definition.primaryKey),
    is_resumable: false,
  };
}

function validateConfiguration(configuration: JsonObject): void {
  const credentials = objectOption(configuration.credentials, 'credentials');
  const authType = requiredString(credentials, 'auth_type', 'credentials');
  if (authType !== 'oauth2.0' && authType !== 'manual') {
    throw new ConfigurationError('credentials.auth_type must be oauth2.0 or manual');
  }
  requiredString(credentials, 'client_id', 'credentials');
  requiredString(credentials, 'client_secret', 'credentials');
  requiredString(credentials, 'refresh_token', 'credentials');
  configuredCalendarId(configuration);
  configuredStartDate(configuration);
  if (configuration.user_agent !== undefined && optionalString(configuration.user_agent) === undefined) {
    throw new ConfigurationError('user_agent must be a string');
  }
}

function configuredCalendarId(configuration: JsonObject): string | undefined {
  const value = optionalString(configuration.calendarid);
  if (configuration.calendarid !== undefined && value === undefined) {
    throw new ConfigurationError('calendarid must be a string');
  }
  return value === undefined || value.trim().length === 0 ? undefined : value.trim();
}

function configuredStartDate(configuration: JsonObject): number | undefined {
  const value = optionalString(configuration.start_date);
  if (configuration.start_date !== undefined && value === undefined) {
    throw new ConfigurationError('start_date must be a valid datetime string');
  }
  if (value === undefined) return undefined;
  const date = Date.parse(value);
  if (!Number.isFinite(date)) throw new ConfigurationError('start_date must be a valid datetime string');
  return date;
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

function calendarUrl(path: string): URL {
  return new URL(path, CALENDAR_API);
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

function isUnavailableCalendar(error: unknown): boolean {
  return error instanceof GoogleCalendarApiError && error.status === 404;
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

class GoogleCalendarApiError extends SyncError {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}
