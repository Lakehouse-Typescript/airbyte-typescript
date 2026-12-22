import { ConfigurationError } from '../core/errors.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  HttpApiSource,
  HttpClient,
  HttpStream,
  OAuth2Authenticator,
} from './http.js';
import type {
  HttpAuthenticator,
  HttpRequestContext,
  HttpResponseErrorHandler,
} from './http.js';

const DEFAULT_PAGE_SIZE = 100;
const ZENDESK_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 8,
  maxTimeMs: 15 * 60 * 1_000,
  resolve: ({ response, context }) => {
    if (response === undefined) return { action: 'RETRY' };
    if (response.status >= 200 && response.status < 300) return { action: 'SUCCESS' };
    if (response.status === 401 && context?.config.auth_type !== 'ApiToken') {
      return { action: 'REFRESH_TOKEN_THEN_RETRY', backoffMs: 0 };
    }
    if (response.status === 429) {
      return { action: 'RATE_LIMITED', backoffMs: zendeskRetryAfterMs(response) };
    }
    if (response.status === 401 || response.status === 403) {
      return {
        action: 'FAIL',
        failureType: 'config_error',
        message: 'Zendesk rejected the credentials or the account does not have access to this endpoint.',
      };
    }
    if (response.status >= 500 && response.status < 600) return { action: 'RETRY' };
    return { action: 'FAIL' };
  },
};

const zendeskSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/zendesk-support',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['subdomain', 'start_date'],
    additionalProperties: false,
    properties: {
      subdomain: {
        type: 'string',
        minLength: 1,
        description: 'Zendesk account subdomain, such as support-team.',
      },
      auth_type: {
        type: 'string',
        enum: ['OAuth', 'ApiToken'],
        default: 'OAuth',
        description: 'OAuth refresh-token authentication or API-token compatibility for an existing Zendesk account.',
      },
      client_id: {
        type: 'string',
        minLength: 1,
        description: 'OAuth client ID for the Zendesk OAuth application.',
      },
      client_secret: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'OAuth client secret for the Zendesk OAuth application.',
      },
      refresh_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'OAuth refresh token. Zendesk may rotate this value during token refresh.',
      },
      email: {
        type: 'string',
        minLength: 1,
        description: 'Zendesk account email used with API-token authentication.',
      },
      api_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Zendesk API token used with API-token authentication.',
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        description: 'Initial lower bound for incremental exports in ISO 8601 format.',
      },
      api_base_url: {
        type: 'string',
        format: 'uri',
        description: 'Optional Zendesk API root URL, for example https://support-team.zendesk.com/api/v2/.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow API requests to use HTTP for trusted private or local endpoints.',
      },
      page_size: {
        type: 'integer',
        minimum: 1,
        maximum: DEFAULT_PAGE_SIZE,
        default: DEFAULT_PAGE_SIZE,
        description: 'Number of records requested per cursor-paginated page.',
      },
    },
    allOf: [
      {
        if: { properties: { auth_type: { const: 'OAuth' } }, required: ['auth_type'] },
        then: { required: ['client_id', 'client_secret', 'refresh_token'] },
      },
      {
        if: { properties: { auth_type: { const: 'ApiToken' } }, required: ['auth_type'] },
        then: { required: ['email', 'api_token'] },
      },
    ],
  },
};

export interface ZendeskSourceOptions {
  fetcher?: typeof fetch;
  onRefreshTokenUpdated?: (refreshToken: string) => void | Promise<void>;
}

interface ZendeskStreamDefinition {
  name: 'tickets' | 'users' | 'organizations' | 'groups';
  path: string;
  incremental?: 'cursor' | 'time';
}

const zendeskStreams: ZendeskStreamDefinition[] = [
  { name: 'tickets', path: 'tickets', incremental: 'cursor' },
  { name: 'users', path: 'users', incremental: 'cursor' },
  { name: 'organizations', path: 'organizations', incremental: 'time' },
  { name: 'groups', path: 'groups' },
];

export class ZendeskSource extends HttpApiSource {
  constructor(options: ZendeskSourceOptions = {}) {
    const client = new HttpClient({
      ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
      maxRetries: ZENDESK_ERROR_HANDLER.maxRetries,
      retryBaseDelayMs: 500,
      retryMaxDelayMs: 60_000,
    });
    const oauth = new OAuth2Authenticator({
      tokenUrl: (config) => new URL('/oauth/tokens', zendeskOrigin(config)),
      clientIdField: 'client_id',
      clientSecretField: 'client_secret',
      refreshTokenField: 'refresh_token',
      clientAuthentication: 'request_body',
      client,
      onTokenRefreshed: async (update) => {
        if (update.refreshToken !== undefined) await options.onRefreshTokenUpdated?.(update.refreshToken);
      },
    });
    super({
      specification: zendeskSourceSpecification,
      authenticator: new ZendeskAuthenticator(oauth),
      client,
      concurrencyLevel: 1,
      streams: () => zendeskStreams.map((definition) => createZendeskStream(definition)),
    });
  }
}

class ZendeskAuthenticator implements HttpAuthenticator {
  constructor(private readonly oauth: OAuth2Authenticator) {}

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    if (zendeskAuthType(configuration) === 'OAuth') {
      await this.oauth.apply(headers, configuration);
      return;
    }
    const email = requiredConfigString(configuration, 'email');
    const token = requiredConfigString(configuration, 'api_token');
    headers.set('authorization', `Basic ${Buffer.from(`${email}/token:${token}`).toString('base64')}`);
  }

  async refreshAfterRejection(configuration: JsonObject, requestHeaders?: HeadersInit): Promise<void> {
    if (zendeskAuthType(configuration) === 'OAuth') {
      await this.oauth.refreshAfterRejection(configuration, requestHeaders);
    }
  }
}

function createZendeskStream(definition: ZendeskStreamDefinition): HttpStream {
  const incrementalPath = definition.incremental === 'cursor'
    ? `incremental/${definition.name}/cursor`
    : definition.incremental === 'time' ? 'incremental/organizations' : undefined;
  return new HttpStream({
    name: definition.name,
    url: (context) => {
      const incremental = definition.incremental !== undefined && context.syncMode === 'incremental';
      const path = incremental ? incrementalPath : definition.path;
      if (path === undefined) throw new ConfigurationError(`Zendesk stream ${definition.name} has no incremental endpoint`);
      return zendeskApiUrl(context.config, path);
    },
    jsonSchema: zendeskRecordSchema(),
    primaryKey: [['id']],
    ...(definition.incremental === undefined ? {} : {
      supportsIncremental: true,
      sourceDefinedCursor: true,
      catalogCursorField: ['updated_at'],
    }),
    requestHeaders: () => ({ accept: 'application/json' }),
    requestParams: (context) => zendeskRequestParams(context, definition),
    parseResponse: (body, _response, context) => {
      const records = zendeskRecords(body, definition.name);
      if (!isInitialIncremental(context, definition)) return records;
      const startDate = zendeskStartDateMs(context.config);
      return records.filter((record) => {
        const updatedAt = record.updated_at;
        const timestamp = typeof updatedAt === 'string' ? Date.parse(updatedAt) : Number.NaN;
        return !Number.isFinite(timestamp) || timestamp >= startDate;
      });
    },
    nextPageToken: (body, _response, context) => zendeskNextPageToken(body, context, definition),
    ...(definition.incremental === undefined ? {} : {
      getUpdatedStateAfterPass: (currentState: JsonObject, body: unknown) => (
        zendeskUpdatedState(currentState, body, definition)
      ),
    }),
    errorHandler: ZENDESK_ERROR_HANDLER,
  });
}

function zendeskRequestParams(
  context: HttpRequestContext,
  definition: ZendeskStreamDefinition,
): Record<string, string | number> {
  const pageSize = zendeskPageSize(context.config);
  if (definition.incremental !== undefined && context.syncMode === 'incremental') {
    if (definition.incremental === 'cursor') {
      const cursor = context.nextPageToken?.cursor ?? context.streamState.cursor;
      if (typeof cursor === 'string' && cursor.length > 0) return { cursor };
      return { start_time: zendeskInitialStartTime(context.config) };
    }
    const startTime = context.nextPageToken?.start_time ?? context.streamState.start_time;
    return {
      start_time: typeof startTime === 'number' ? startTime : zendeskInitialStartTime(context.config),
      per_page: pageSize,
    };
  }
  const after = context.nextPageToken?.after;
  return {
    'page[size]': pageSize,
    ...(typeof after === 'string' && after.length > 0 ? { 'page[after]': after } : {}),
  };
}

function zendeskNextPageToken(
  body: unknown,
  context: HttpRequestContext,
  definition: ZendeskStreamDefinition,
): JsonObject | undefined {
  if (!isJsonObject(body)) throw new ConfigurationError(`Zendesk ${definition.name} response must be an object`);
  if (definition.incremental !== undefined && context.syncMode === 'incremental') {
    if (typeof body.end_of_stream !== 'boolean') {
      throw new ConfigurationError(`Zendesk ${definition.name} incremental response must include end_of_stream`);
    }
    if (body.end_of_stream) return undefined;
    if (definition.incremental === 'cursor') {
      const cursor = body.after_cursor;
      if (typeof cursor !== 'string' || cursor.length === 0) {
        throw new ConfigurationError(`Zendesk ${definition.name} incremental response must include after_cursor`);
      }
      return { cursor };
    }
    const endTime = body.end_time;
    if (typeof endTime !== 'number' || !Number.isSafeInteger(endTime) || endTime < 0) {
      throw new ConfigurationError('Zendesk organizations incremental response must include a valid end_time');
    }
    return { start_time: endTime };
  }

  const meta = isJsonObject(body.meta) ? body.meta : undefined;
  const hasMore = meta?.has_more;
  if (hasMore === false) return undefined;
  const after = meta?.after_cursor;
  if (typeof after === 'string' && after.length > 0) return { after };
  const links = isJsonObject(body.links) ? body.links : undefined;
  const nextLink = links?.next;
  if (typeof nextLink === 'string' && nextLink.length > 0) {
    const cursor = zendeskCursorFromLink(nextLink);
    if (cursor !== undefined) return { after: cursor };
  }
  if (hasMore === true) {
    throw new ConfigurationError(`Zendesk ${definition.name} response says more pages exist but does not include an after cursor`);
  }
  return undefined;
}

function zendeskUpdatedState(
  currentState: JsonObject,
  body: unknown,
  definition: ZendeskStreamDefinition,
): JsonObject | undefined {
  if (!isJsonObject(body) || body.end_of_stream !== true) return undefined;
  if (definition.incremental === 'cursor') {
    const cursor = body.after_cursor;
    if (typeof cursor !== 'string' || cursor.length === 0) {
      throw new ConfigurationError(`Zendesk ${definition.name} incremental response must include after_cursor`);
    }
    return { ...currentState, cursor };
  }
  if (definition.incremental === 'time') {
    const endTime = body.end_time;
    if (typeof endTime !== 'number' || !Number.isSafeInteger(endTime) || endTime < 0) {
      throw new ConfigurationError('Zendesk organizations incremental response must include a valid end_time');
    }
    return { ...currentState, start_time: endTime };
  }
  return undefined;
}

function zendeskRecords(body: unknown, streamName: ZendeskStreamDefinition['name']): JsonObject[] {
  if (!isJsonObject(body) || !Object.hasOwn(body, streamName) || !Array.isArray(body[streamName])) {
    throw new ConfigurationError(`Zendesk ${streamName} response must contain a ${streamName} array`);
  }
  return body[streamName].map((record: unknown) => {
    if (!isJsonObject(record)) throw new ConfigurationError(`Zendesk ${streamName} response contains a non-object record`);
    return record;
  });
}

function zendeskRecordSchema(): AirbyteJsonSchema {
  return {
    type: 'object',
    properties: {
      id: { type: ['string', 'integer'] },
      created_at: { type: 'string', format: 'date-time' },
      updated_at: { type: 'string', format: 'date-time' },
    },
    additionalProperties: true,
  };
}

function zendeskCursorFromLink(link: string): string | undefined {
  try {
    const url = new URL(link);
    return url.searchParams.get('page[after]') ?? url.searchParams.get('cursor') ?? undefined;
  } catch {
    return undefined;
  }
}

function zendeskAuthType(config: JsonObject): 'OAuth' | 'ApiToken' {
  const value = config.auth_type ?? 'OAuth';
  if (value !== 'OAuth' && value !== 'ApiToken') {
    throw new ConfigurationError('Zendesk auth_type must be OAuth or ApiToken');
  }
  return value;
}

function zendeskOrigin(config: JsonObject): URL {
  const apiBase = optionalConfigString(config, 'api_base_url');
  if (apiBase !== undefined) return validatedBaseUrl(apiBase, config, 'Zendesk api_base_url');
  const subdomain = requiredConfigString(config, 'subdomain');
  if (!/^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?$/.test(subdomain)) {
    throw new ConfigurationError('Zendesk subdomain must contain letters, numbers, or hyphens');
  }
  return new URL(`https://${subdomain}.zendesk.com`);
}

function zendeskApiUrl(config: JsonObject, path: string): URL {
  const apiBase = optionalConfigString(config, 'api_base_url');
  const base = apiBase === undefined
    ? new URL('/api/v2/', zendeskOrigin(config))
    : validatedBaseUrl(apiBase, config, 'Zendesk api_base_url');
  if (!base.pathname.endsWith('/')) base.pathname += '/';
  return new URL(path, base);
}

function validatedBaseUrl(value: string, configuration: JsonObject, field: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new ConfigurationError(`${field} must be an absolute URL`);
  }
  assertSecureApiUrl(url, configuration, field);
  if ((url.protocol !== 'https:' && url.protocol !== 'http:')
    || url.username.length > 0 || url.password.length > 0 || url.search.length > 0 || url.hash.length > 0) {
    throw new ConfigurationError(`${field} must be an HTTP or HTTPS URL without credentials, query, or fragment`);
  }
  return url;
}

function zendeskStartDateMs(config: JsonObject): number {
  const value = requiredConfigString(config, 'start_date');
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp) || timestamp < 0) {
    throw new ConfigurationError('Zendesk start_date must be a valid ISO 8601 date');
  }
  return timestamp;
}

function zendeskInitialStartTime(config: JsonObject): number {
  const requested = Math.floor(zendeskStartDateMs(config) / 1_000);
  const oneMinuteAgo = Math.floor(Date.now() / 1_000) - 60;
  return Math.min(requested, oneMinuteAgo);
}

function isInitialIncremental(context: HttpRequestContext, definition: ZendeskStreamDefinition): boolean {
  if (context.syncMode !== 'incremental' || definition.incremental === undefined) return false;
  return definition.incremental === 'cursor'
    ? typeof context.streamState.cursor !== 'string'
    : typeof context.streamState.start_time !== 'number';
}

function zendeskPageSize(config: JsonObject): number {
  const value = config.page_size === undefined ? DEFAULT_PAGE_SIZE : config.page_size;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > DEFAULT_PAGE_SIZE) {
    throw new ConfigurationError(`Zendesk page_size must be an integer between 1 and ${DEFAULT_PAGE_SIZE}`);
  }
  return value;
}

function zendeskRetryAfterMs(response: Response): number {
  const retryAfter = response.headers.get('retry-after');
  if (retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
    const date = Date.parse(retryAfter);
    if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  }
  const reset = response.headers.get('ratelimit-reset');
  if (reset !== null) {
    const seconds = Number(reset);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000 - Date.now() % 1_000);
  }
  return 1_000;
}

function requiredConfigString(config: JsonObject, field: string): string {
  const value = optionalConfigString(config, field);
  if (value === undefined) throw new ConfigurationError(`Zendesk configuration field ${field} is required`);
  return value;
}

function optionalConfigString(config: JsonObject, field: string): string | undefined {
  const value = config[field];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Zendesk configuration field ${field} must be a non-empty string`);
  }
  return value.trim();
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
