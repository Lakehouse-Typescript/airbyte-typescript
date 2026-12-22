import { ConfigurationError } from '../core/errors.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  BearerTokenAuthenticator,
  HttpApiSource,
  HttpClient,
  HttpStream,
} from './http.js';
import type {
  HttpApiBudgetController,
  HttpRequestContext,
  HttpRequestParameterValue,
  HttpResponseErrorHandler,
} from './http.js';

const HUBSPOT_API_VERSION = '2026-09';
const DEFAULT_START_DATE = '2006-06-01T00:00:00Z';
const DEFAULT_LOOKBACK_MINUTES = 5;
const DEFAULT_PAGE_SIZE = 100;
const DEFAULT_CALL_RATE = 5;
const HUBSPOT_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 8,
  maxTimeMs: 15 * 60 * 1_000,
  resolve: ({ response }) => {
    if (response === undefined) return { action: 'RETRY' };
    if (response.status >= 200 && response.status < 300) return { action: 'SUCCESS' };
    if (response.status === 429) {
      return { action: 'RATE_LIMITED', backoffMs: hubspotRetryAfterMs(response) };
    }
    if (response.status === 423 || response.status === 477 || response.status >= 500) {
      return { action: 'RETRY' };
    }
    return { action: 'FAIL' };
  },
};

const hubspotSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/hubspot',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['access_token'],
    additionalProperties: false,
    properties: {
      access_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'HubSpot Service Key or an existing Private App access token.',
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        default: DEFAULT_START_DATE,
        description: 'Initial lower bound for incremental CRM streams in ISO 8601 format.',
      },
      api_base_url: {
        type: 'string',
        format: 'uri',
        default: 'https://api.hubapi.com/',
        description: 'HubSpot API base URL.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow API requests to use HTTP for trusted private or local endpoints.',
      },
      api_version: {
        type: 'string',
        pattern: '^\\d{4}-(0[1-9]|1[0-2])$',
        default: HUBSPOT_API_VERSION,
        description: 'Date-based API version used for CRM object streams.',
      },
      lookback_window_minutes: {
        type: 'integer',
        minimum: 0,
        maximum: 43200,
        default: DEFAULT_LOOKBACK_MINUTES,
        description: 'Minutes to re-read before the saved CRM search cursor.',
      },
      page_size: {
        type: 'integer',
        minimum: 1,
        maximum: DEFAULT_PAGE_SIZE,
        default: DEFAULT_PAGE_SIZE,
        description: 'Number of records requested per API page.',
      },
      call_rate_limit_per_second: {
        type: 'integer',
        minimum: 1,
        maximum: 100,
        default: DEFAULT_CALL_RATE,
        description: 'Maximum API request rate for this source.',
      },
      properties: {
        type: 'object',
        additionalProperties: {
          type: 'array',
          items: { type: 'string' },
        },
        description: 'Optional property names by CRM object, for example {"contacts":["email","firstname"]}.',
      },
    },
  },
};

export interface HubSpotSourceOptions {
  fetcher?: typeof fetch;
}

interface HubSpotStreamDefinition {
  name: string;
  objectType?: string;
  path?: string;
  cursorField?: string[];
  modifiedProperty?: string;
}

class HubSpotRequestRateBudget implements HttpApiBudgetController {
  private nextRequestAt = 0;

  constructor(private readonly requestsPerSecond: number) {}

  async acquireCall(_input: string | URL, _init: RequestInit, signal?: AbortSignal): Promise<void> {
    const interval = 1_000 / this.requestsPerSecond;
    const now = Date.now();
    const scheduledAt = Math.max(now, this.nextRequestAt);
    this.nextRequestAt = scheduledAt + interval;
    const waitMs = scheduledAt - now;
    if (waitMs > 0) await waitForHubSpotRateLimit(waitMs, signal);
  }

  updateFromResponse(_input: string | URL, _init: RequestInit, response: Response): void {
    if (response.status === 429) {
      this.nextRequestAt = Math.max(this.nextRequestAt, Date.now() + hubspotRetryAfterMs(response));
    }
  }
}

class HubSpotRateBudgets {
  private readonly budgets = new WeakMap<JsonObject, HubSpotRequestRateBudget>();

  attach(client: HttpClient, config: JsonObject): void {
    let budget = this.budgets.get(config);
    if (budget === undefined) {
      budget = new HubSpotRequestRateBudget(hubspotCallRate(config));
      this.budgets.set(config, budget);
    }
    client.setApiBudget(config, budget);
  }
}

export class HubSpotSource extends HttpApiSource {
  constructor(options: HubSpotSourceOptions = {}) {
    const client = new HttpClient({
      ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
      maxRetries: HUBSPOT_ERROR_HANDLER.maxRetries,
      retryBaseDelayMs: 500,
      retryMaxDelayMs: 60_000,
    });
    const rateBudgets = new HubSpotRateBudgets();
    super({
      specification: hubspotSourceSpecification,
      authenticator: new BearerTokenAuthenticator('access_token'),
      client,
      concurrencyLevel: 4,
      streams: () => createHubSpotStreams(client, rateBudgets),
    });
  }
}

function createHubSpotStreams(client: HttpClient, rateBudgets: HubSpotRateBudgets): HttpStream[] {
  const definitions: HubSpotStreamDefinition[] = [
    { name: 'contacts', objectType: 'contacts', cursorField: ['updatedAt'], modifiedProperty: 'lastmodifieddate' },
    { name: 'companies', objectType: 'companies', cursorField: ['updatedAt'], modifiedProperty: 'hs_lastmodifieddate' },
    { name: 'deals', objectType: 'deals', cursorField: ['updatedAt'], modifiedProperty: 'hs_lastmodifieddate' },
    { name: 'tickets', objectType: 'tickets', cursorField: ['updatedAt'], modifiedProperty: 'hs_lastmodifieddate' },
    { name: 'owners', path: 'crm/v3/owners' },
  ];
  return definitions.map((definition) => createHubSpotStream(definition, client, rateBudgets));
}

function createHubSpotStream(
  definition: HubSpotStreamDefinition,
  client: HttpClient,
  rateBudgets: HubSpotRateBudgets,
): HttpStream {
  return new HttpStream({
    name: definition.name,
    url: (context) => hubspotStreamUrl(context, definition),
    jsonSchema: hubspotSchema(definition.objectType !== undefined),
    primaryKey: [['id']],
    ...(definition.cursorField === undefined ? {} : {
      cursorField: definition.cursorField,
      catalogCursorField: definition.cursorField,
      supportsIncremental: true,
      sourceDefinedCursor: true,
    }),
    requestMethod: (context) => isHubSpotSearch(context, definition) ? 'POST' : 'GET',
    requestHeaders: (context) => {
      rateBudgets.attach(client, context.config);
      return { 'content-type': 'application/json' };
    },
    requestParams: (context) => {
      if (isHubSpotSearch(context, definition)) return {};
      const params: Record<string, HttpRequestParameterValue> = {
        limit: hubspotPageSize(context.config),
      };
      const after = context.nextPageToken?.after;
      if (typeof after === 'string') params.after = after;
      const properties = hubspotRequestedProperties(context.config, definition.objectType);
      if (properties !== undefined) params.properties = properties;
      return params;
    },
    requestBody: (context) => {
      if (!isHubSpotSearch(context, definition) || definition.objectType === undefined) return undefined;
      const after = context.nextPageToken?.after;
      const body: JsonObject = {
        filterGroups: [{
          filters: [{
            propertyName: definition.modifiedProperty ?? 'hs_lastmodifieddate',
            operator: 'GTE',
            value: String(hubspotCursorLowerBound(context)),
          }],
        }],
        limit: hubspotPageSize(context.config),
        sorts: [{
          propertyName: definition.modifiedProperty ?? 'hs_lastmodifieddate',
          direction: 'ASCENDING',
        }],
      };
      if (typeof after === 'string') body.after = after;
      const properties = hubspotRequestedProperties(context.config, definition.objectType);
      if (properties !== undefined) body.properties = properties;
      return body;
    },
    parseResponse: (body, _response, context) => {
      const records = hubspotRecords(body, definition.name);
      if (!isHubSpotInitialIncremental(context, definition)) return records;
      const startDate = hubspotStartDateMs(context.config);
      return records.filter((record) => hubspotRecordUpdatedAt(record, definition.name) >= startDate);
    },
    getUpdatedStateAfterPass: (currentState, _body, _response, context) => {
      if (!isHubSpotInitialIncremental(context, definition)) return undefined;
      const startDate = hubspotStartDateMs(context.config);
      const saved = currentState.updatedAt;
      const savedTimestamp = typeof saved === 'string' ? Date.parse(saved) : Number.NaN;
      if (Number.isFinite(savedTimestamp) && savedTimestamp >= startDate) return undefined;
      return { ...currentState, updatedAt: new Date(startDate).toISOString() };
    },
    nextPageToken: (body, _response, _context, _records) => hubspotNextPageToken(body, definition.name),
    errorHandler: HUBSPOT_ERROR_HANDLER,
  });
}

function isHubSpotSearch(context: HttpRequestContext, definition: HubSpotStreamDefinition): boolean {
  return definition.objectType !== undefined
    && context.syncMode === 'incremental'
    && !isHubSpotInitialIncremental(context, definition);
}

function isHubSpotInitialIncremental(context: HttpRequestContext, definition: HubSpotStreamDefinition): boolean {
  return definition.objectType !== undefined
    && context.syncMode === 'incremental'
    && context.streamState.updatedAt === undefined;
}

function hubspotStreamUrl(context: HttpRequestContext, definition: HubSpotStreamDefinition): URL {
  if (definition.objectType === undefined) {
    if (definition.path === undefined) throw new ConfigurationError(`HubSpot stream ${definition.name} has no API path`);
    return hubspotApiUrl(context.config, definition.path);
  }
  const suffix = isHubSpotSearch(context, definition) ? '/search' : '';
  return hubspotApiUrl(
    context.config,
    `crm/objects/${hubspotApiVersion(context.config)}/${definition.objectType}${suffix}`,
  );
}

function hubspotSchema(crmObject: boolean): AirbyteJsonSchema {
  return {
    type: 'object',
    properties: {
      id: { type: 'string' },
      ...(crmObject ? {
        createdAt: { type: 'string', format: 'date-time' },
        updatedAt: { type: 'string', format: 'date-time' },
        archived: { type: 'boolean' },
        properties: { type: 'object', additionalProperties: true },
      } : {}),
    },
    additionalProperties: true,
  };
}

function hubspotApiUrl(config: JsonObject, endpoint: string): URL {
  const value = config.api_base_url;
  const baseValue = typeof value === 'string' && value.trim().length > 0
    ? value.trim()
    : 'https://api.hubapi.com/';
  let base: URL;
  try {
    base = new URL(baseValue);
  } catch {
    throw new ConfigurationError('HubSpot api_base_url must be an absolute URL');
  }
  assertSecureApiUrl(base, config, 'HubSpot api_base_url');
  if ((base.protocol !== 'https:' && base.protocol !== 'http:')
    || base.username.length > 0 || base.password.length > 0 || base.search.length > 0 || base.hash.length > 0) {
    throw new ConfigurationError('HubSpot api_base_url must be an HTTP or HTTPS base URL without credentials, query, or fragment');
  }
  if (!base.pathname.endsWith('/')) base.pathname += '/';
  return new URL(endpoint, base);
}

function hubspotApiVersion(config: JsonObject): string {
  const value = config.api_version === undefined ? HUBSPOT_API_VERSION : config.api_version;
  if (typeof value !== 'string' || !/^\d{4}-(0[1-9]|1[0-2])$/.test(value)) {
    throw new ConfigurationError('HubSpot api_version must use the YYYY-MM format');
  }
  return value;
}

function hubspotPageSize(config: JsonObject): number {
  const value = config.page_size === undefined ? DEFAULT_PAGE_SIZE : config.page_size;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > DEFAULT_PAGE_SIZE) {
    throw new ConfigurationError(`HubSpot page_size must be an integer between 1 and ${DEFAULT_PAGE_SIZE}`);
  }
  return value;
}

function hubspotCallRate(config: JsonObject): number {
  const value = config.call_rate_limit_per_second === undefined
    ? DEFAULT_CALL_RATE
    : config.call_rate_limit_per_second;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 100) {
    throw new ConfigurationError('HubSpot call_rate_limit_per_second must be an integer between 1 and 100');
  }
  return value;
}

function hubspotCursorLowerBound(context: HttpRequestContext): number {
  const saved = context.streamState.updatedAt;
  const startDate = context.config.start_date;
  const timestamp = typeof saved === 'number' ? saved
    : typeof saved === 'string' ? Date.parse(saved)
      : Date.parse(typeof startDate === 'string' ? startDate : DEFAULT_START_DATE);
  if (!Number.isFinite(timestamp) || timestamp < 0) {
    throw new ConfigurationError('HubSpot start_date and saved updatedAt cursors must be valid dates');
  }
  const lookback = context.config.lookback_window_minutes === undefined
    ? DEFAULT_LOOKBACK_MINUTES
    : context.config.lookback_window_minutes;
  if (typeof lookback !== 'number' || !Number.isSafeInteger(lookback) || lookback < 0 || lookback > 43200) {
    throw new ConfigurationError('HubSpot lookback_window_minutes must be an integer between 0 and 43200');
  }
  return Math.max(0, timestamp - lookback * 60_000);
}

function hubspotStartDateMs(config: JsonObject): number {
  const value = config.start_date === undefined ? DEFAULT_START_DATE : config.start_date;
  if (typeof value !== 'string' || !Number.isFinite(Date.parse(value)) || Date.parse(value) < 0) {
    throw new ConfigurationError('HubSpot start_date must be a valid ISO 8601 date');
  }
  return Date.parse(value);
}

function hubspotRecordUpdatedAt(record: JsonObject, streamName: string): number {
  const value = record.updatedAt;
  const timestamp = typeof value === 'string' ? Date.parse(value) : Number.NaN;
  if (!Number.isFinite(timestamp) || timestamp < 0) {
    throw new ConfigurationError(`HubSpot ${streamName} response record is missing a valid updatedAt date`);
  }
  return timestamp;
}

function hubspotRequestedProperties(config: JsonObject, objectType: string | undefined): string[] | undefined {
  if (objectType === undefined || !isJsonObject(config.properties)) return undefined;
  const candidate = config.properties[objectType];
  if (!Array.isArray(candidate)) return undefined;
  const values = candidate.filter((value): value is string => typeof value === 'string' && value.length > 0);
  return values.length === 0 ? undefined : [...new Set(values)];
}

function hubspotRecords(body: unknown, streamName: string): JsonObject[] {
  if (!isJsonObject(body) || !Array.isArray(body.results)) {
    throw new ConfigurationError(`HubSpot ${streamName} response must contain a results array`);
  }
  return body.results.map((record) => {
    if (!isJsonObject(record)) {
      throw new ConfigurationError(`HubSpot ${streamName} response contains a non-object record`);
    }
    return record;
  });
}

function hubspotNextPageToken(body: unknown, streamName: string): JsonObject | undefined {
  if (!isJsonObject(body) || !isJsonObject(body.paging) || !isJsonObject(body.paging.next)) return undefined;
  const after = body.paging.next.after;
  if (typeof after !== 'string' || after.length === 0) {
    throw new ConfigurationError(`HubSpot ${streamName} response has a next page without an after cursor`);
  }
  return { after };
}

function hubspotRetryAfterMs(response: Response): number {
  const header = response.headers.get('retry-after');
  if (header !== null) {
    const seconds = Number(header);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
    const date = Date.parse(header);
    if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  }
  return 1_000;
}

function waitForHubSpotRateLimit(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('HubSpot request was aborted'));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(signal?.reason ?? new Error('HubSpot request was aborted'));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
