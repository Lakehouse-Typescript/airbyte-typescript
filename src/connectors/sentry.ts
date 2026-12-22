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

const DEFAULT_HOSTNAME = 'sentry.io';
const REQUEST_TIMEOUT_MS = 30_000;
const MAX_RETRIES = 5;
const MAX_PAGES = 10_000;
const PROJECT_CURSOR_KEY = '_ab_sentry_cursors';
const ORGANIZATION_CURSOR = '__organization__';

type SentryStreamName = 'events' | 'issues' | 'projects' | 'project_detail' | 'all_projects_detail' | 'releases';

interface SentryStreamDefinition {
  name: SentryStreamName;
  cursorField?: string;
  cursorByProject?: boolean;
}

export interface SentrySourceOptions {
  fetcher?: typeof fetch;
}

const SENTRY_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  properties: {
    id: { type: 'string' },
    dateCreated: { type: ['string', 'null'], format: 'date-time' },
    lastSeen: { type: ['string', 'null'], format: 'date-time' },
  },
  additionalProperties: true,
};

const SENTRY_STREAMS: SentryStreamDefinition[] = [
  { name: 'events', cursorField: 'dateCreated', cursorByProject: true },
  { name: 'issues', cursorField: 'lastSeen', cursorByProject: true },
  { name: 'projects', cursorField: 'dateCreated' },
  { name: 'project_detail' },
  { name: 'all_projects_detail' },
  { name: 'releases', cursorField: 'dateCreated' },
];

const sentrySpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/sentry',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['auth_token', 'organization', 'project'],
    additionalProperties: true,
    properties: {
      auth_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        title: 'Authentication Token',
      },
      organization: {
        type: 'string',
        minLength: 1,
        title: 'Organization slug',
      },
      project: {
        type: 'array',
        minItems: 1,
        items: { type: 'string', minLength: 1 },
        title: 'Projects',
      },
      hostname: {
        type: 'string',
        default: DEFAULT_HOSTNAME,
        title: 'Host Name',
        description: 'Sentry hostname without a scheme or path. Use a regional hostname for regional SaaS accounts.',
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        title: 'Events start date',
        description: 'UTC timestamp used as the initial cursor for the events stream.',
      },
      events_full_payload: {
        type: 'boolean',
        default: true,
        title: 'Events full payload',
        description: 'Include full event bodies and stack traces. Sentry limits full-payload pages to 10 events.',
      },
    },
  },
};

/** Reads Sentry projects, issues, events, and releases through the Sentry REST API. */
export class SentrySource implements AirbyteSource {
  private readonly fetcher: typeof fetch;

  constructor(options: SentrySourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(sentrySpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const settings = validateConfiguration(configuration);
      const url = sentryUrl(settings.baseUrl, projectPath(settings.organization, settings.projects[0]!));
      const result = await this.requestJson(configuration, url, signal);
      if (!isJsonObject(result.data)) throw new SyncError('Sentry project detail response must be an object');
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    validateConfiguration(configuration);
    throwIfAborted(signal);
    return { streams: SENTRY_STREAMS.map((definition) => sentryStream(definition)) };
  }

  async *read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state: AirbyteStateMessage[] = [],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    const settings = validateConfiguration(configuration);
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const definition = SENTRY_STREAMS.find((stream) => stream.name === configured.stream.name);
      if (definition === undefined) {
        throw new ConfigurationError('Sentry stream ' + configured.stream.name + ' is not supported');
      }
      if (configured.sync_mode !== 'full_refresh' && configured.sync_mode !== 'incremental') {
        throw new ConfigurationError('Sentry stream ' + definition.name + ' does not support ' + configured.sync_mode + ' syncs');
      }
      if (configured.sync_mode === 'incremental' && definition.cursorField === undefined) {
        throw new ConfigurationError('Sentry stream ' + definition.name + ' does not support incremental syncs');
      }
      if (configured.sync_mode === 'incremental'
        && configured.cursor_field !== undefined
        && (configured.cursor_field.length !== 1 || configured.cursor_field[0] !== definition.cursorField)) {
        throw new ConfigurationError('Sentry stream ' + definition.name + ' uses the ' + definition.cursorField + ' cursor');
      }

      const namespace = configured.stream.namespace ?? undefined;
      const incremental = configured.sync_mode === 'incremental';
      const previousState = incremental ? stateForStream(state, definition.name, namespace) : {};
      const cursorState = cursorMapFromState(previousState);
      if (definition.cursorByProject) {
        for (const project of settings.projects) {
          throwIfAborted(signal);
          const priorCursor = cursorState.get(project);
          let latestCursor = priorCursor;
          if (definition.name === 'events' && latestCursor === undefined) {
            latestCursor = settings.startDate;
          }
          const path = definition.name === 'events'
            ? projectEventsPath(settings.organization, project)
            : projectIssuesPath(settings.organization, project);
          const parameters: Record<string, string> = {};
          if (definition.name === 'events') {
            if (incremental && latestCursor !== undefined) parameters.start = latestCursor;
            parameters.full = String(settings.eventsFullPayload);
            parameters.per_page = String(settings.eventsFullPayload ? 10 : 100);
          } else if (incremental && latestCursor !== undefined) {
            parameters.query = `lastSeen:>${latestCursor}`;
          } else {
            parameters.query = '';
          }

          for await (const record of this.listRecords(configuration, sentryUrl(settings.baseUrl, path, parameters), settings.baseUrl, signal)) {
            const recordCursor = cursorValue(record, definition.cursorField!);
            if (incremental && latestCursor !== undefined && isBefore(recordCursor, latestCursor)) continue;
            yield recordMessage(definition.name, record, namespace);
            latestCursor = laterCursor(latestCursor, recordCursor);
          }
          if (incremental && latestCursor !== undefined) {
            cursorState.set(project, latestCursor);
            yield streamStateMessage(definition.name, namespace, cursorMapState(cursorState));
          }
        }
        continue;
      }

      if (definition.name === 'project_detail') {
        for (const project of settings.projects) {
          throwIfAborted(signal);
          const result = await this.requestJson(
            configuration,
            sentryUrl(settings.baseUrl, projectPath(settings.organization, project)),
            signal,
          );
          if (!isJsonObject(result.data)) throw new SyncError('Sentry project detail response must be an object');
          yield recordMessage(definition.name, result.data, namespace);
        }
        continue;
      }

      if (definition.name === 'all_projects_detail') {
        const projects = await this.listAllProjects(configuration, settings.baseUrl, settings.organization, signal);
        for (const project of projects) {
          throwIfAborted(signal);
          const slug = requiredRecordString(project, 'slug', 'Sentry organization project');
          const result = await this.requestJson(
            configuration,
            sentryUrl(settings.baseUrl, projectPath(settings.organization, slug)),
            signal,
          );
          if (!isJsonObject(result.data)) throw new SyncError('Sentry project detail response must be an object');
          yield recordMessage(definition.name, result.data, namespace);
        }
        continue;
      }

      const key = ORGANIZATION_CURSOR;
      let latestCursor = incremental ? cursorState.get(key) : undefined;
      const path = definition.name === 'projects'
        ? `organizations/${encodeURIComponent(settings.organization)}/projects/`
        : `organizations/${encodeURIComponent(settings.organization)}/releases/`;
      for await (const record of this.listRecords(configuration, sentryUrl(settings.baseUrl, path), settings.baseUrl, signal)) {
        const recordCursor = cursorValue(record, definition.cursorField!);
        if (incremental && latestCursor !== undefined && isBefore(recordCursor, latestCursor)) continue;
        yield recordMessage(definition.name, record, namespace);
        latestCursor = laterCursor(latestCursor, recordCursor);
      }
      if (incremental && latestCursor !== undefined) {
        cursorState.set(key, latestCursor);
        yield streamStateMessage(definition.name, namespace, cursorMapState(cursorState));
      }
    }
  }

  private async listAllProjects(
    configuration: JsonObject,
    baseUrl: URL,
    organization: string,
    signal?: AbortSignal,
  ): Promise<JsonObject[]> {
    const projects: JsonObject[] = [];
    for await (const project of this.listRecords(
      configuration,
      sentryUrl(baseUrl, `organizations/${encodeURIComponent(organization)}/projects/`),
      baseUrl,
      signal,
    )) projects.push(project);
    return projects;
  }

  private async *listRecords(
    configuration: JsonObject,
    initialUrl: URL,
    baseUrl: URL,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    let url: URL | undefined = initialUrl;
    const seen = new Set<string>();
    let pageCount = 0;
    while (url !== undefined) {
      throwIfAborted(signal);
      if (seen.has(url.toString())) throw new SyncError('Sentry returned a repeated pagination URL');
      seen.add(url.toString());
      pageCount += 1;
      if (pageCount > MAX_PAGES) throw new SyncError('Sentry pagination exceeded the 10,000 page limit');
      const result = await this.requestJson(configuration, url, signal);
      if (!Array.isArray(result.data)) throw new SyncError('Sentry collection response must be an array');
      for (const entry of result.data) {
        if (!isJsonObject(entry)) throw new SyncError('Sentry collection response contains a non-object record');
        yield entry;
      }
      const next = sentryNextPage(result.headers.get('link'));
      url = next === undefined ? undefined : validatedSentryNextUrl(next, baseUrl);
    }
  }

  private async requestJson(
    configuration: JsonObject,
    url: URL,
    signal?: AbortSignal,
  ): Promise<{ data: unknown; headers: Headers }> {
    const token = requiredString(configuration, 'auth_token');
    for (let attempt = 0; ; attempt += 1) {
      throwIfAborted(signal);
      let response: Response;
      try {
        const requestSignal = signal === undefined
          ? AbortSignal.timeout(REQUEST_TIMEOUT_MS)
          : AbortSignal.any([signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]);
        response = await this.fetcher(url, {
          method: 'GET',
          headers: { accept: 'application/json', authorization: 'Bearer ' + token },
          redirect: 'error',
          signal: requestSignal,
        });
      } catch (error) {
        throwIfAborted(signal);
        if (attempt < MAX_RETRIES) {
          await waitFor(Math.min(500 * (2 ** attempt), 30_000), signal);
          continue;
        }
        throw new SyncError('Sentry API request failed', { cause: error });
      }

      if (!response.ok) {
        const body = await readErrorResponseBody(response);
        if (attempt < MAX_RETRIES && isRetryable(response.status)) {
          await waitFor(retryDelay(response, attempt), signal);
          continue;
        }
        throw new SentryApiError(
          response.status,
          'Sentry API returned HTTP ' + response.status + (body.length > 0 ? ': ' + body.slice(0, 500) : ''),
        );
      }

      const data = await readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Sentry API');
      return { data, headers: response.headers };
    }
  }
}

class SentryApiError extends SyncError {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

function sentryStream(definition: SentryStreamDefinition): AirbyteStream {
  const supportsIncremental = definition.cursorField !== undefined;
  return {
    name: definition.name,
    json_schema: structuredClone(SENTRY_SCHEMA),
    supported_sync_modes: supportsIncremental ? ['full_refresh', 'incremental'] : ['full_refresh'],
    source_defined_primary_key: [['id']],
    ...(supportsIncremental ? {
      source_defined_cursor: true,
      default_cursor_field: [definition.cursorField!],
    } : {}),
    is_resumable: false,
  };
}

interface SentrySettings {
  baseUrl: URL;
  organization: string;
  projects: string[];
  startDate?: string;
  eventsFullPayload: boolean;
}

function validateConfiguration(configuration: JsonObject): SentrySettings {
  requiredString(configuration, 'auth_token');
  const organization = requiredString(configuration, 'organization');
  const rawProjects = configuration.project;
  if (!Array.isArray(rawProjects) || rawProjects.length === 0) {
    throw new ConfigurationError('project must contain at least one Sentry project slug');
  }
  const projects = rawProjects.map((value, index) => {
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new ConfigurationError('project[' + index + '] must be a non-empty project slug');
    }
    return value.trim();
  });
  const hostname = configuration.hostname === undefined ? DEFAULT_HOSTNAME : requiredString(configuration, 'hostname');
  const baseUrl = sentryApiBaseUrl(hostname);
  const startDate = configuration.start_date === undefined
    ? undefined
    : normalizeDate(requiredString(configuration, 'start_date'), 'start_date');
  const payload = configuration.events_full_payload;
  if (payload !== undefined && typeof payload !== 'boolean') {
    throw new ConfigurationError('events_full_payload must be a boolean');
  }
  return {
    baseUrl,
    organization,
    projects,
    ...(startDate === undefined ? {} : { startDate }),
    eventsFullPayload: payload !== false,
  };
}

function sentryApiBaseUrl(hostname: string): URL {
  let origin: URL;
  try {
    if (hostname.includes('/') || hostname.includes('@') || hostname.includes('?') || hostname.includes('#')) {
      throw new Error('host');
    }
    origin = new URL('https://' + hostname);
  } catch {
    throw new ConfigurationError('hostname must be a valid host name without a scheme or path');
  }
  if (origin.username || origin.password || origin.pathname !== '/' || origin.search || origin.hash) {
    throw new ConfigurationError('hostname must be a valid host name without a scheme or path');
  }
  return new URL('/api/0/', origin.origin);
}

function sentryUrl(baseUrl: URL, path: string, parameters: Record<string, string> = {}): URL {
  const url = new URL(path, baseUrl);
  for (const [key, value] of Object.entries(parameters)) url.searchParams.set(key, value);
  return url;
}

function projectPath(organization: string, project: string): string {
  return `projects/${encodeURIComponent(organization)}/${encodeURIComponent(project)}/`;
}

function projectEventsPath(organization: string, project: string): string {
  return projectPath(organization, project) + 'events/';
}

function projectIssuesPath(organization: string, project: string): string {
  return projectPath(organization, project) + 'issues/';
}

function sentryNextPage(linkHeader: string | null): string | undefined {
  if (linkHeader === null) return undefined;
  for (const link of linkHeader.split(/,\s*(?=<)/u)) {
    const match = /^\s*<([^>]+)>\s*;(.*)$/u.exec(link);
    if (match?.[2] === undefined || !/(?:^|;)\s*rel="?next"?(?:;|$)/iu.test(match[2])) continue;
    if (/(?:^|;)\s*results="?false"?(?:;|$)/iu.test(match[2])) return undefined;
    return match[1];
  }
  return undefined;
}

function validatedSentryNextUrl(value: string, baseUrl: URL): URL {
  let url: URL;
  try {
    url = new URL(value, baseUrl);
  } catch {
    throw new SyncError('Sentry returned an invalid pagination URL');
  }
  if (url.origin !== baseUrl.origin || !url.pathname.startsWith(baseUrl.pathname)) {
    throw new SyncError('Sentry pagination URL must remain within the configured API host');
  }
  return url;
}

function isRetryable(status: number): boolean {
  return status === 429 || status >= 500;
}

function retryDelay(response: Response, attempt: number): number {
  const retryAfter = response.headers.get('retry-after');
  if (retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.min(Math.max(1_000, seconds * 1_000), 30 * 60_000);
    const date = Date.parse(retryAfter);
    if (Number.isFinite(date)) return Math.min(Math.max(1_000, date - Date.now()), 30 * 60_000);
  }
  if (response.status === 429) {
    const remaining = response.headers.get('x-sentry-rate-limit-remaining');
    const reset = Number(response.headers.get('x-sentry-rate-limit-reset'));
    if (remaining === '0' && Number.isFinite(reset) && reset > 0) {
      return Math.min(Math.max(1_000, reset * 1_000 - Date.now() + 1_000), 30 * 60_000);
    }
  }
  return Math.min(500 * (2 ** attempt), 30_000);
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

function cursorValue(record: JsonObject, field: string): string | undefined {
  const value = Object.hasOwn(record, field) ? record[field] : undefined;
  if (typeof value !== 'string' || !Number.isFinite(Date.parse(value))) return undefined;
  return new Date(value).toISOString();
}

function laterCursor(previous: string | undefined, value: string | undefined): string | undefined {
  if (value === undefined) return previous;
  return previous === undefined || Date.parse(value) > Date.parse(previous) ? value : previous;
}

function isBefore(value: string | undefined, cursor: string): boolean {
  return value !== undefined && Date.parse(value) < Date.parse(cursor);
}

function normalizeDate(value: string, label: string): string {
  const date = Date.parse(value);
  if (!Number.isFinite(date) || !/^\d{4}-\d\d-\d\dT.*(?:Z|[+-]\d\d:\d\d)$/u.test(value)) {
    throw new ConfigurationError(label + ' must be a valid ISO 8601 timestamp with a time zone');
  }
  return new Date(date).toISOString();
}

function cursorMapFromState(state: JsonObject): Map<string, string> {
  const cursors = state[PROJECT_CURSOR_KEY];
  if (!isJsonObject(cursors)) return new Map();
  return new Map(Object.entries(cursors).filter((entry): entry is [string, string] => (
    typeof entry[1] === 'string' && Number.isFinite(Date.parse(entry[1]))
  )));
}

function cursorMapState(cursors: Map<string, string>): JsonObject {
  return { [PROJECT_CURSOR_KEY]: Object.fromEntries(cursors) };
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

function requiredString(value: JsonObject, key: string): string {
  const result = optionalString(value[key]);
  if (result === undefined || result.trim().length === 0) {
    throw new ConfigurationError(key + ' must be a non-empty string');
  }
  return result.trim();
}

function requiredRecordString(value: JsonObject, key: string, label: string): string {
  const result = optionalString(value[key]);
  if (result === undefined || result.trim().length === 0) {
    throw new SyncError(label + ' returned a record without ' + key);
  }
  return result;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
