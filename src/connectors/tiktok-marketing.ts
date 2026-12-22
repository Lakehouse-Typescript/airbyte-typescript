import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { readErrorResponseJson } from './error-response.js';
import { readJsonResponse } from './json-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import {
  HttpApiSource,
  HttpStream,
} from './http.js';
import type {
  HttpAuthenticator,
  HttpCustomRetrieverContext,
  HttpPartitionProviderContext,
  HttpRequestContext,
  HttpRequestParameterValue,
  HttpResponseErrorHandler,
  HttpStateMigration,
} from './http.js';

const TIKTOK_DOCUMENTATION_URL = 'https://docs.airbyte.com/integrations/sources/tiktok-marketing';
const TIKTOK_API_PATH = 'open_api/v1.3/';
const TIKTOK_START_DATE = '2016-09-01';
const TIKTOK_PAGE_SIZE = 1_000;
const TIKTOK_MAX_PAGES = 10_000;
const TIKTOK_BODY_RETRIES = 9;
const TIKTOK_BODY_RETRY_DELAY_MS = 60_000;
const TIKTOK_REPORT_METRICS = [
  'spend', 'cpc', 'cpm', 'impressions', 'clicks', 'ctr', 'reach', 'cost_per_1000_reached',
  'frequency', 'video_play_actions', 'video_watched_2s', 'video_watched_6s', 'average_video_play',
  'average_video_play_per_user', 'video_views_p25', 'video_views_p50', 'video_views_p75',
  'video_views_p100', 'profile_visits', 'likes', 'comments', 'shares', 'follows',
  'clicks_on_music_disc', 'real_time_app_install', 'real_time_app_install_cost', 'app_install',
];
const TIKTOK_BUYING_TYPES = ['AUCTION', 'RESERVATION_TOP_VIEW', 'RESERVATION_REACH_FREQUENCY'];
const TIKTOK_RETRYABLE_CODES = new Set([40016, 40100, 40133, 50000, 51001, 51002, 51004, 51041, 51043, 60001]);
const TIKTOK_ADVERTISER_IDS_CACHE = new WeakMap<JsonObject, Promise<string[]>>();

type TikTokReportLevel = 'advertiser' | 'adgroup' | 'ad';
type TikTokReportGranularity = 'daily' | 'hourly' | 'lifetime';

interface TikTokStreamDefinition {
  name: string;
  endpoint: string;
  primaryKey: string[][];
  cursorField?: string;
  kind: 'advertisers' | 'entity' | 'report';
  entity?: 'campaigns' | 'ad_groups' | 'ads' | 'audiences';
  reportLevel?: TikTokReportLevel;
  reportGranularity?: TikTokReportGranularity;
  reportByCountry?: boolean;
  productionOnly?: boolean;
}

const TIKTOK_STREAM_DEFINITIONS: TikTokStreamDefinition[] = [
  { name: 'advertisers', endpoint: 'advertiser/info/', primaryKey: [['advertiser_id']], kind: 'advertisers' },
  { name: 'ad_groups', endpoint: 'adgroup/get/', primaryKey: [['adgroup_id']], cursorField: 'modify_time', kind: 'entity', entity: 'ad_groups' },
  { name: 'ads', endpoint: 'ad/get/', primaryKey: [['ad_id']], cursorField: 'modify_time', kind: 'entity', entity: 'ads' },
  { name: 'campaigns', endpoint: 'campaign/get/', primaryKey: [['campaign_id']], cursorField: 'modify_time', kind: 'entity', entity: 'campaigns' },
  { name: 'audiences', endpoint: 'dmp/custom_audience/list/', primaryKey: [['audience_id']], kind: 'entity', entity: 'audiences' },
  { name: 'ads_reports_hourly', endpoint: 'report/integrated/get/', primaryKey: [['ad_id'], ['stat_time_hour']], cursorField: 'stat_time_hour', kind: 'report', reportLevel: 'ad', reportGranularity: 'hourly' },
  { name: 'ads_reports_daily', endpoint: 'report/integrated/get/', primaryKey: [['ad_id'], ['stat_time_day']], cursorField: 'stat_time_day', kind: 'report', reportLevel: 'ad', reportGranularity: 'daily' },
  { name: 'ads_reports_lifetime', endpoint: 'report/integrated/get/', primaryKey: [['ad_id']], kind: 'report', reportLevel: 'ad', reportGranularity: 'lifetime' },
  { name: 'advertisers_reports_hourly', endpoint: 'report/integrated/get/', primaryKey: [['advertiser_id'], ['stat_time_hour']], cursorField: 'stat_time_hour', kind: 'report', reportLevel: 'advertiser', reportGranularity: 'hourly', productionOnly: true },
  { name: 'advertisers_reports_daily', endpoint: 'report/integrated/get/', primaryKey: [['advertiser_id'], ['stat_time_day']], cursorField: 'stat_time_day', kind: 'report', reportLevel: 'advertiser', reportGranularity: 'daily', productionOnly: true },
  { name: 'advertisers_reports_lifetime', endpoint: 'report/integrated/get/', primaryKey: [['advertiser_id']], kind: 'report', reportLevel: 'advertiser', reportGranularity: 'lifetime', productionOnly: true },
  { name: 'ad_groups_reports_hourly', endpoint: 'report/integrated/get/', primaryKey: [['adgroup_id'], ['stat_time_hour']], cursorField: 'stat_time_hour', kind: 'report', reportLevel: 'adgroup', reportGranularity: 'hourly' },
  { name: 'ad_groups_reports_daily', endpoint: 'report/integrated/get/', primaryKey: [['adgroup_id'], ['stat_time_day']], cursorField: 'stat_time_day', kind: 'report', reportLevel: 'adgroup', reportGranularity: 'daily' },
  { name: 'ad_groups_reports_lifetime', endpoint: 'report/integrated/get/', primaryKey: [['adgroup_id']], kind: 'report', reportLevel: 'adgroup', reportGranularity: 'lifetime' },
  { name: 'ad_groups_reports_by_country_daily', endpoint: 'report/integrated/get/', primaryKey: [['adgroup_id'], ['stat_time_day'], ['country_code']], cursorField: 'stat_time_day', kind: 'report', reportLevel: 'adgroup', reportGranularity: 'daily', reportByCountry: true, productionOnly: true },
  { name: 'ad_groups_reports_by_country_hourly', endpoint: 'report/integrated/get/', primaryKey: [['adgroup_id'], ['stat_time_hour'], ['country_code']], cursorField: 'stat_time_hour', kind: 'report', reportLevel: 'adgroup', reportGranularity: 'hourly', reportByCountry: true, productionOnly: true },
];

const TIKTOK_SPECIFICATION: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: TIKTOK_DOCUMENTATION_URL,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials'],
    additionalProperties: false,
    properties: {
      credentials: {
        type: 'object',
        title: 'Authentication Method',
        oneOf: [
          {
            title: 'OAuth2.0',
            type: 'object',
            required: ['auth_type', 'app_id', 'secret', 'access_token'],
            additionalProperties: false,
            properties: {
              auth_type: { type: 'string', const: 'oauth2.0', default: 'oauth2.0' },
              app_id: { type: 'string', title: 'App ID' },
              secret: { type: 'string', title: 'App Secret', airbyte_secret: true },
              access_token: { type: 'string', title: 'Access Token', airbyte_secret: true },
              advertiser_id: { type: 'string', title: 'Advertiser ID' },
            },
          },
          {
            title: 'Sandbox Access Token',
            type: 'object',
            required: ['auth_type', 'advertiser_id', 'access_token'],
            additionalProperties: false,
            properties: {
              auth_type: { type: 'string', const: 'sandbox_access_token', default: 'sandbox_access_token' },
              advertiser_id: { type: 'string', title: 'Advertiser ID' },
              access_token: { type: 'string', title: 'Access Token', airbyte_secret: true },
            },
          },
        ],
      },
      start_date: {
        type: 'string',
        title: 'Replication Start Date',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        default: TIKTOK_START_DATE,
        description: 'Data before this date is not replicated.',
      },
      end_date: {
        type: 'string',
        title: 'End Date',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'Optional inclusive end date for report streams.',
      },
      attribution_window: {
        type: 'integer',
        title: 'Attribution Window',
        minimum: 0,
        maximum: 364,
        default: 3,
        description: 'Days to look back for report updates caused by delayed attribution.',
      },
      report_granularity: {
        type: 'integer',
        title: 'Daily Reports Date Step',
        minimum: 1,
        maximum: 30,
        default: 30,
        description: 'Number of days requested in each daily report API call.',
      },
      include_deleted: {
        type: 'boolean',
        title: 'Include Deleted Data',
        default: false,
      },
      page_size: { type: 'integer', minimum: 1, maximum: TIKTOK_PAGE_SIZE, default: TIKTOK_PAGE_SIZE },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    predicate_key: ['credentials', 'auth_type'],
    predicate_value: 'oauth2.0',
    oauth_config_specification: {
      complete_oauth_output_specification: {
        title: 'Complete OAuth Output',
        type: 'object',
        required: ['access_token'],
        properties: {
          access_token: { type: 'string', path_in_connector_config: ['credentials', 'access_token'] },
        },
      },
      complete_oauth_server_input_specification: {
        title: 'OAuth Application Credentials',
        type: 'object',
        required: ['app_id', 'secret'],
        properties: { app_id: { type: 'string' }, secret: { type: 'string', airbyte_secret: true } },
      },
      complete_oauth_server_output_specification: {
        title: 'OAuth Application Credentials',
        type: 'object',
        required: ['app_id', 'secret'],
        properties: {
          app_id: { type: 'string', path_in_connector_config: ['credentials', 'app_id'] },
          secret: { type: 'string', path_in_connector_config: ['credentials', 'secret'] },
        },
      },
    },
  },
};

class TikTokAccessTokenAuthenticator implements HttpAuthenticator {
  apply(headers: Headers, configuration: JsonObject): void {
    headers.set('Access-Token', requiredTikTokString(tiktokCredentials(configuration).access_token, 'credentials.access_token'));
  }
}

const TIKTOK_HTTP_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: TIKTOK_BODY_RETRIES,
  maxTimeMs: 15 * 60 * 1_000,
  resolve: async ({ response, attempt }) => {
    if (response === undefined) return { action: 'RETRY' };
    const body = await readErrorResponseJson(response.clone());
    const code = isJsonObject(body) ? parseTikTokErrorCode(body.code) : undefined;
    const rateLimited = response.status === 429 || code === 40016 || code === 40100 || code === 40133;
    const retryable = rateLimited || response.status >= 500;
    if (retryable) {
      return {
        action: rateLimited ? 'RATE_LIMITED' : 'RETRY',
        message: rateLimited
          ? 'TikTok Marketing API rate limit exceeded; the request will retry after a delay.'
          : `TikTok Marketing API returned HTTP ${response.status}.`,
        failureType: 'transient_error',
        backoffMs: rateLimited ? TIKTOK_BODY_RETRY_DELAY_MS : Math.min(60_000, 5_000 * 2 ** attempt),
      };
    }
    return {
      action: 'FAIL',
      message: `TikTok Marketing API returned HTTP ${response.status}.`,
      failureType: response.status >= 400 && response.status < 500 ? 'config_error' : 'transient_error',
    };
  },
};

export class TikTokMarketingSource extends HttpApiSource {
  constructor(options: { client?: ConstructorParameters<typeof HttpApiSource>[0]['client'] } = {}) {
    const authenticator = new TikTokAccessTokenAuthenticator();
    super({
      specification: TIKTOK_SPECIFICATION,
      authenticator,
      ...(options.client === undefined ? {} : { client: options.client }),
      concurrencyLevel: 3,
      streams: (config) => createTikTokStreams(config, authenticator),
    });
  }
}

function createTikTokStreams(
  config: JsonObject,
  authenticator: HttpAuthenticator,
): HttpStream[] {
  const sandbox = isTikTokSandbox(config);
  return TIKTOK_STREAM_DEFINITIONS
    .filter((definition) => !sandbox || !definition.productionOnly)
    .map((definition) => new HttpStream({
      name: definition.name,
      url: () => new URL(definition.endpoint, tikTokApiBaseUrl(config)),
      jsonSchema: tikTokStreamSchema(definition),
      primaryKey: definition.primaryKey,
      ...(definition.cursorField === undefined ? {} : { cursorField: [definition.cursorField] }),
      sourceDefinedCursor: definition.cursorField !== undefined,
      supportsIncremental: definition.cursorField !== undefined,
      ...(definition.kind === 'advertisers'
        ? { partitionProvider: advertisersPartitionProvider, statePartitioned: false }
        : { partitionProvider: makeTikTokPartitionProvider(definition), statePartitioned: true, requestPartitioned: true }),
      ...(definition.entity === 'campaigns' ? { stateMigrations: [campaignStateMigration] } : {}),
      requestParams: (context) => tikTokRequestParameters(definition, context.config, context.streamPartition ?? {}, context.cursorSlice ?? {}, context.pageNumber + 1),
      errorHandler: TIKTOK_HTTP_ERROR_HANDLER,
      customReadRecords: (context) => readTikTokStreamRecords(context, definition, authenticator),
      parseResponse: (body) => extractTikTokRecords(body, definition.name),
      checkpointInterval: 100,
      maxPages: TIKTOK_MAX_PAGES,
    }));
}

const campaignStateMigration: HttpStateMigration = {
  shouldMigrate: (state) => Array.isArray(state.states)
    ? state.states.some(isLegacyCampaignPartition)
    : state.modify_time !== undefined || state.use_global_cursor === true,
  migrate: (state) => ({
    use_global_cursor: false,
    ...(isJsonObject(state.parent_state) ? { parent_state: structuredClone(state.parent_state) } : {}),
    states: Array.isArray(state.states) ? state.states.filter((entry) => !isLegacyCampaignPartition(entry)) : [],
  }),
};

function isLegacyCampaignPartition(entry: JsonValue): boolean {
  return isJsonObject(entry) && isJsonObject(entry.partition)
    && entry.partition.advertiser_id !== undefined && entry.partition.buying_type === undefined;
}

async function* readTikTokStreamRecords(
  context: HttpCustomRetrieverContext,
  definition: TikTokStreamDefinition,
  authenticator: HttpAuthenticator,
): AsyncGenerator<JsonObject> {
  if (context.client === undefined) throw new ConfigurationError(`TikTok stream ${definition.name} needs an HTTP client`);
  const clientContext = {
    client: context.client,
    authenticator: context.authenticator ?? authenticator,
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
    streamName: context.streamName,
    streamState: context.streamState,
    syncMode: context.syncMode,
    ...(context.cursorField === undefined ? {} : { cursorField: context.cursorField }),
  };
  const partition = context.streamSlice;
  if (definition.kind === 'report' && definition.reportGranularity !== 'lifetime') {
    const startDate = stringValue(partition.start_date);
    const endDate = stringValue(partition.end_date);
    if (startDate === undefined || endDate === undefined) return;
    const records = await readTikTokReportWindow(clientContext, definition, partition, startDate, endDate);
    for (const rawRecord of records) {
      const record = normalizeTikTokRecord(rawRecord);
      if (shouldEmitTikTokRecord(record, definition, context)) yield record;
    }
    return;
  }

  const params = tikTokRequestParameters(definition, context.config, partition, {}, 1);
  for (const record of await readTikTokPages(clientContext, definition, partition, params)) {
    const normalized = normalizeTikTokRecord(record);
    if (shouldEmitTikTokRecord(normalized, definition, context)) yield normalized;
  }
}

async function readTikTokReportWindow(
  context: TikTokCallContext,
  definition: TikTokStreamDefinition,
  partition: JsonObject,
  startDate: string,
  endDate: string,
): Promise<JsonObject[]> {
  try {
    const params = tikTokRequestParameters(definition, context.config, partition, { start_date: startDate, end_date: endDate }, 1);
    return await readTikTokPages(context, definition, partition, params);
  } catch (error) {
    if (!(error instanceof TikTokQueryTooLargeError) || definition.reportGranularity !== 'daily') throw error;
    const duration = daysBetween(startDate, endDate) + 1;
    if (duration <= 1) {
      throw new SyncError(
        `TikTok rejected the ${startDate} daily report as too large for advertiser ${String(partition.advertiser_id)}.`,
        { cause: error },
        'transient_error',
      );
    }
    const leftDuration = Math.floor(duration / 2);
    const leftEnd = shiftDate(startDate, leftDuration - 1);
    const rightStart = shiftDate(leftEnd, 1);
    const left = await readTikTokReportWindow(context, definition, partition, startDate, leftEnd);
    const right = await readTikTokReportWindow(context, definition, partition, rightStart, endDate);
    return [...left, ...right];
  }
}

async function readTikTokPages(
  context: TikTokCallContext,
  definition: TikTokStreamDefinition,
  partition: JsonObject,
  initialParams: Record<string, HttpRequestParameterValue>,
): Promise<JsonObject[]> {
  const records: JsonObject[] = [];
  const pageSize = integerValue(context.config.page_size, TIKTOK_PAGE_SIZE);
  let totalPages: number | undefined;
  for (let page = 1; page <= TIKTOK_MAX_PAGES; page += 1) {
    const body = await requestTikTokApi(context, definition.endpoint, {
      ...initialParams,
      page,
      page_size: pageSize,
    }, page, partition);
    if (body === undefined) break;
    const pageRecords = extractTikTokRecords(body, definition.name);
    records.push(...pageRecords);
    const pageInfo = isJsonObject(body.data) && isJsonObject(body.data.page_info) ? body.data.page_info : undefined;
    const parsedTotalPages = pageInfo === undefined ? undefined : numericValue(pageInfo.total_page);
    if (parsedTotalPages !== undefined) totalPages = parsedTotalPages;
    if (totalPages !== undefined ? page >= totalPages : pageRecords.length < pageSize) break;
    if (page === TIKTOK_MAX_PAGES) {
      throw new SyncError(`TikTok stream ${definition.name} exceeded ${TIKTOK_MAX_PAGES} pages.`);
    }
  }
  return records;
}

interface TikTokCallContext {
  client: NonNullable<HttpCustomRetrieverContext['client']>;
  authenticator: HttpAuthenticator;
  config: JsonObject;
  signal?: AbortSignal;
  streamName?: string;
  streamState?: JsonObject;
  syncMode?: 'full_refresh' | 'incremental';
  cursorField?: string[];
}

async function requestTikTokApi(
  context: TikTokCallContext,
  endpoint: string,
  params: Record<string, HttpRequestParameterValue>,
  pageNumber: number,
  partition: JsonObject,
): Promise<JsonObject | undefined> {
  const url = new URL(endpoint, tikTokApiBaseUrl(context.config));
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    url.searchParams.set(key, serializeTikTokParameter(value));
  }
  const headers = new Headers({ Accept: 'application/json' });
  await context.authenticator.apply(headers, context.config);
  const requestContext: HttpRequestContext = {
    config: context.config,
    streamState: context.streamState ?? {},
    pageNumber,
    streamPartition: partition,
    ...(context.syncMode === undefined ? {} : { syncMode: context.syncMode }),
    ...(context.cursorField === undefined ? {} : { cursorField: context.cursorField }),
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const response = await context.client.send(url, {
    method: 'GET',
    headers,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  }, {
    retryable: true,
    errorHandler: TIKTOK_HTTP_ERROR_HANDLER,
    context: requestContext,
  });
  const value = await readJsonResponse(response, `TikTok stream ${context.streamName ?? 'request'}`, 'transient_error');
  if (!isJsonObject(value)) {
    throw new SyncError(`TikTok stream ${context.streamName ?? 'request'} returned an invalid response.`, undefined, 'transient_error');
  }
  const code = parseTikTokErrorCode(value.code);
  if (code === 0) return value;
  const message = typeof value.message === 'string' ? value.message : 'TikTok Marketing API returned an error.';
  if (code === 40002) return undefined;
  if (code === 40067) throw new TikTokQueryTooLargeError(message);
  if (code === 40001) throw new SyncError(`TikTok permission error: ${message}`, undefined, 'config_error');
  if (code !== undefined && TIKTOK_RETRYABLE_CODES.has(code)) {
    for (let attempt = 0; attempt < TIKTOK_BODY_RETRIES; attempt += 1) {
      await abortableDelay(TIKTOK_BODY_RETRY_DELAY_MS, context.signal);
      const retried = await requestTikTokApiOnce(context, url, pageNumber, partition);
      if (retried === undefined) return undefined;
      const retryCode = parseTikTokErrorCode(retried.code);
      if (retryCode === 0) return retried;
      if (retryCode === 40002) return undefined;
      if (retryCode === 40067) throw new TikTokQueryTooLargeError(typeof retried.message === 'string' ? retried.message : message);
      if (retryCode === 40001) {
        const retryMessage = typeof retried.message === 'string' ? retried.message : message;
        throw new SyncError(`TikTok permission error: ${retryMessage}`, undefined, 'config_error');
      }
      if (retryCode === undefined || !TIKTOK_RETRYABLE_CODES.has(retryCode)) {
        const retryMessage = typeof retried.message === 'string' ? retried.message : message;
        throw new SyncError(`TikTok Marketing API error ${String(retryCode)}: ${retryMessage}`, undefined, 'config_error');
      }
      if (attempt === TIKTOK_BODY_RETRIES - 1) {
        throw new SyncError(`TikTok Marketing API retry limit reached: ${typeof retried.message === 'string' ? retried.message : message}`, undefined, 'transient_error');
      }
    }
  }
  throw new SyncError(`TikTok Marketing API error ${String(code)}: ${message}`, undefined, 'config_error');
}

async function requestTikTokApiOnce(
  context: TikTokCallContext,
  url: URL,
  pageNumber: number,
  partition: JsonObject,
): Promise<JsonObject | undefined> {
  const headers = new Headers({ Accept: 'application/json' });
  await context.authenticator.apply(headers, context.config);
  const requestContext: HttpRequestContext = {
    config: context.config,
    streamState: context.streamState ?? {},
    pageNumber,
    streamPartition: partition,
    ...(context.syncMode === undefined ? {} : { syncMode: context.syncMode }),
    ...(context.cursorField === undefined ? {} : { cursorField: context.cursorField }),
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const response = await context.client.send(url, {
    method: 'GET',
    headers,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  }, {
    retryable: true,
    errorHandler: TIKTOK_HTTP_ERROR_HANDLER,
    context: requestContext,
  });
  const value = await readJsonResponse(response, `TikTok stream ${context.streamName ?? 'request'}`, 'transient_error');
  if (!isJsonObject(value)) {
    throw new SyncError(`TikTok stream ${context.streamName ?? 'request'} returned an invalid response.`, undefined, 'transient_error');
  }
  return value;
}

function extractTikTokRecords(body: unknown, streamName: string): JsonObject[] {
  if (!isJsonObject(body)) throw new SyncError(`TikTok stream ${streamName} returned an invalid response.`, undefined, 'transient_error');
  const code = parseTikTokErrorCode(body.code);
  if (code !== 0) {
    const message = typeof body.message === 'string' ? body.message : 'TikTok Marketing API returned an error.';
    if (code === 40001) throw new SyncError(`TikTok permission error: ${message}`, undefined, 'config_error');
    if (code === 40002) return [];
    if (code === 40067) throw new TikTokQueryTooLargeError(message);
    const type = code !== undefined && TIKTOK_RETRYABLE_CODES.has(code) ? 'transient_error' : 'config_error';
    throw new SyncError(`TikTok Marketing API error ${String(code)}: ${message}`, undefined, type);
  }
  const data = body.data;
  if (!isJsonObject(data) || !Array.isArray(data.list)) return [];
  return data.list.filter(isJsonObject).map((record) => structuredClone(record));
}

function shouldEmitTikTokRecord(
  record: JsonObject,
  definition: TikTokStreamDefinition,
  context: HttpCustomRetrieverContext,
): boolean {
  const cursorField = definition.cursorField;
  if (cursorField === undefined || context.syncMode !== 'incremental') return true;
  const cursor = stringValue(Object.hasOwn(record, cursorField) ? record[cursorField] : undefined);
  if (cursor === undefined) return false;
  const current = stringValue(Object.hasOwn(context.streamState, cursorField)
    ? context.streamState[cursorField]
    : undefined);
  if (current === undefined) return cursor >= (stringValue(context.config.start_date) ?? TIKTOK_START_DATE);
  if (definition.kind === 'report') {
    const attributionWindow = nonNegativeInteger(context.config.attribution_window, 3);
    const lowerBound = shiftDate(current.slice(0, 10), -attributionWindow);
    return cursor.slice(0, 10) >= lowerBound;
  }
  return cursor >= current;
}

function normalizeTikTokRecord(record: JsonObject): JsonObject {
  const normalized = structuredClone(record);
  const dimensions = objectValue(normalized.dimensions);
  if (dimensions !== undefined) {
    for (const [key, value] of Object.entries(dimensions)) setJsonProperty(normalized, key, structuredClone(value as JsonValue));
  } else if (typeof normalized.dimensions === 'string') {
    try {
      const parsed: unknown = JSON.parse(normalized.dimensions);
      if (isJsonObject(parsed)) {
        for (const [key, value] of Object.entries(parsed)) setJsonProperty(normalized, key, structuredClone(value));
      }
    } catch {
      // Keep the original dimension value when TikTok returns non-JSON text.
    }
  }
  const metrics = objectValue(normalized.metrics);
  if (metrics !== undefined) {
    normalized.metrics = Object.fromEntries(Object.entries(metrics).map(([key, value]) => [
      key,
      value === '-' ? null : value,
    ])) as JsonValue;
  }
  return normalized;
}

function tikTokStreamSchema(definition: TikTokStreamDefinition): AirbyteJsonSchema {
  const properties: JsonObject = {
    advertiser_id: { type: ['null', 'string'] },
    campaign_id: { type: ['null', 'string'] },
    adgroup_id: { type: ['null', 'string'] },
    ad_id: { type: ['null', 'string'] },
    audience_id: { type: ['null', 'string'] },
    name: { type: ['null', 'string'] },
    modify_time: { type: ['null', 'string'] },
    stat_time_day: { type: ['null', 'string'], format: 'date' },
    stat_time_hour: { type: ['null', 'string'] },
    country_code: { type: ['null', 'string'] },
    dimensions: { type: ['null', 'object'], additionalProperties: true },
    metrics: { type: ['null', 'object'], additionalProperties: true },
  };
  for (const field of definition.primaryKey.flat()) {
    if (!Object.hasOwn(properties, field)) setJsonProperty(properties, field, { type: ['null', 'string'] });
  }
  return { type: 'object', additionalProperties: true, properties };
}

function tikTokRequestParameters(
  definition: TikTokStreamDefinition,
  config: JsonObject,
  partition: JsonObject,
  cursorSlice: JsonObject,
  page: number,
): Record<string, HttpRequestParameterValue> {
  const pageSize = integerValue(config.page_size, TIKTOK_PAGE_SIZE);
  if (definition.kind === 'advertisers') {
    return {
      advertiser_ids: stringValue(partition.advertiser_ids) ?? JSON.stringify([]),
      page,
      page_size: pageSize,
    };
  }
  if (definition.kind === 'entity') {
    const params: Record<string, HttpRequestParameterValue> = {
      advertiser_id: stringValue(partition.advertiser_id) ?? '',
      page,
      page_size: pageSize,
    };
    if (definition.entity === 'campaigns') {
      const filtering: JsonObject = { buying_types: [stringValue(partition.buying_type) ?? 'AUCTION'] };
      if (config.include_deleted === true) filtering.secondary_status = 'CAMPAIGN_STATUS_ALL';
      params.filtering = JSON.stringify(filtering);
    } else if (definition.entity === 'ad_groups' && config.include_deleted === true) {
      params.filtering = JSON.stringify({ secondary_status: 'ADGROUP_STATUS_ALL' });
    } else if (definition.entity === 'ads' && config.include_deleted === true) {
      params.filtering = JSON.stringify({ secondary_status: 'AD_STATUS_ALL' });
    }
    return params;
  }

  const level = definition.reportLevel ?? 'ad';
  const idField = level === 'advertiser' ? 'advertiser_id' : level === 'adgroup' ? 'adgroup_id' : 'ad_id';
  const timeField = definition.reportGranularity === 'hourly' ? 'stat_time_hour' : 'stat_time_day';
  const dimensions = definition.reportGranularity === 'lifetime'
    ? [idField]
    : definition.reportByCountry
      ? [idField, timeField, 'country_code']
      : [idField, timeField];
  const params: Record<string, HttpRequestParameterValue> = {
    advertiser_id: stringValue(partition.advertiser_id) ?? '',
    service_type: 'AUCTION',
    report_type: 'BASIC',
    data_level: `AUCTION_${level.toUpperCase()}`,
    dimensions: JSON.stringify(dimensions),
    metrics: JSON.stringify(TIKTOK_REPORT_METRICS),
    page,
    page_size: pageSize,
  };
  if (definition.reportGranularity === 'lifetime') {
    params.query_lifetime = 'true';
  } else {
    params.start_date = stringValue(cursorSlice.start_date) ?? stringValue(config.start_date) ?? TIKTOK_START_DATE;
    params.end_date = stringValue(cursorSlice.end_date) ?? stringValue(config.end_date) ?? utcToday();
  }
  if (config.include_deleted === true && level !== 'advertiser') {
    const statusField = level === 'adgroup' ? 'adgroup_status' : 'ad_status';
    params.filtering = JSON.stringify([{
      filter_value: '["STATUS_ALL"]',
      field_name: statusField,
      filter_type: 'IN',
    }]);
  }
  return params;
}

async function* advertisersPartitionProvider(
  context: HttpPartitionProviderContext,
): AsyncGenerator<{ partition: JsonObject }> {
  const ids = await getTikTokAdvertiserIds(context);
  for (const batch of chunks(ids, 100)) yield { partition: { advertiser_ids: JSON.stringify(batch) } };
}

function makeTikTokPartitionProvider(
  definition: TikTokStreamDefinition,
): (context: HttpPartitionProviderContext) => AsyncIterable<{ partition: JsonObject; cursorSlice?: JsonObject }> {
  return async function* (context): AsyncGenerator<{ partition: JsonObject; cursorSlice?: JsonObject }> {
    const ids = await getTikTokAdvertiserIds(context);
    for (const advertiserId of ids) {
      const partition: JsonObject = { advertiser_id: advertiserId };
      if (definition.kind === 'entity' && definition.entity === 'campaigns') {
        for (const buyingType of TIKTOK_BUYING_TYPES) yield { partition: { ...partition, buying_type: buyingType } };
        continue;
      }
      if (definition.kind !== 'report' || definition.reportGranularity === 'lifetime') {
        yield { partition };
        continue;
      }
      const state = context.stateForPartition?.(partition) ?? context.initialState;
      for (const window of tikTokReportWindows(definition, context.config, state, context.syncMode)) {
        yield { partition, cursorSlice: window };
      }
    }
  };
}

function tikTokReportWindows(
  definition: TikTokStreamDefinition,
  config: JsonObject,
  state: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): JsonObject[] {
  const configuredStart = stringValue(config.start_date) ?? TIKTOK_START_DATE;
  const configuredEnd = stringValue(config.end_date) ?? utcToday();
  let start = configuredStart;
  const cursor = definition.cursorField === undefined ? undefined : stringValue(state[definition.cursorField]);
  if (syncMode === 'incremental' && cursor !== undefined) {
    const attributionWindow = nonNegativeInteger(config.attribution_window, 3);
    const lookbackStart = shiftDate(cursor.slice(0, 10), -attributionWindow);
    if (lookbackStart > start) start = lookbackStart;
  }
  if (start > configuredEnd) return [];
  const step = definition.reportGranularity === 'hourly'
    ? 1
    : Math.max(1, Math.min(30, integerValue(config.report_granularity, 30)));
  const windows: JsonObject[] = [];
  for (let windowStart = start; windowStart <= configuredEnd;) {
    const windowEnd = minDate(configuredEnd, shiftDate(windowStart, step - 1));
    windows.push({ start_date: windowStart, end_date: windowEnd });
    windowStart = shiftDate(windowEnd, 1);
  }
  return windows;
}

async function getTikTokAdvertiserIds(
  context: Pick<HttpPartitionProviderContext, 'client' | 'config' | 'authenticator' | 'signal'>,
): Promise<string[]> {
  const configuredId = configuredTikTokAdvertiserId(context.config);
  if (configuredId !== undefined) return [configuredId];
  if (isTikTokSandbox(context.config)) {
    throw new ConfigurationError('TikTok sandbox authentication requires credentials.advertiser_id.');
  }
  const cached = TIKTOK_ADVERTISER_IDS_CACHE.get(context.config);
  if (cached !== undefined) return cached;
  const pending = (async () => {
    const credentials = tiktokCredentials(context.config);
    const appId = requiredTikTokString(credentials.app_id, 'credentials.app_id');
    const secret = requiredTikTokString(credentials.secret, 'credentials.secret');
    const authenticator = context.authenticator ?? new TikTokAccessTokenAuthenticator();
    const callContext: TikTokCallContext = {
      client: context.client,
      authenticator,
      config: context.config,
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    };
    const body = await requestTikTokApi(callContext, 'oauth2/advertiser/get/', {
      app_id: appId,
      secret,
    }, 1, {});
    if (body === undefined) return [];
    const records = extractTikTokRecords(body, 'advertiser_ids');
    const ids = [...new Set(records.map((record) => stringValue(record.advertiser_id)).filter(isNonEmptyString))];
    if (ids.length === 0) throw new ConfigurationError('The TikTok access token has no advertisers available to sync.');
    return ids;
  })();
  TIKTOK_ADVERTISER_IDS_CACHE.set(context.config, pending);
  try {
    return await pending;
  } catch (error) {
    TIKTOK_ADVERTISER_IDS_CACHE.delete(context.config);
    throw error;
  }
}

function tiktokCredentials(config: JsonObject): JsonObject {
  return objectValue(config.credentials) ?? config;
}

function configuredTikTokAdvertiserId(config: JsonObject): string | undefined {
  const credentials = tiktokCredentials(config);
  const configured = stringValue(credentials.advertiser_id)
    ?? stringValue(config.advertiser_id)
    ?? stringValue(objectValue(config.environment)?.advertiser_id);
  return configured === undefined || configured.trim().length === 0 ? undefined : configured.trim();
}

function isTikTokSandbox(config: JsonObject): boolean {
  const credentials = tiktokCredentials(config);
  const authType = stringValue(credentials.auth_type)?.trim().toLowerCase().replace(/[ .-]/gu, '_');
  return authType === 'sandbox_access_token' || (authType === undefined
    && stringValue(credentials.secret) === undefined
    && stringValue(credentials.app_id) === undefined
    && stringValue(objectValue(config.environment)?.secret) === undefined
    && configuredTikTokAdvertiserId(config) !== undefined);
}

function tikTokApiBaseUrl(config: JsonObject): URL {
  const host = isTikTokSandbox(config) ? 'sandbox-ads.tiktok.com' : 'business-api.tiktok.com';
  return new URL(`https://${host}/${TIKTOK_API_PATH}`);
}

function serializeTikTokParameter(value: HttpRequestParameterValue): string {
  return Array.isArray(value) ? JSON.stringify(value) : String(value);
}

function parseTikTokErrorCode(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && /^-?\d+$/u.test(value)) return Number(value);
  return undefined;
}

function requiredTikTokString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConfigurationError(`${name} is required.`);
  return value.trim();
}

function isJsonObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function objectValue(value: unknown): JsonObject | undefined {
  return isJsonObject(value) ? value : undefined;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' ? value : typeof value === 'number' ? String(value) : undefined;
}

function numericValue(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim().length > 0 && Number.isFinite(Number(value))) return Number(value);
  return undefined;
}

function integerValue(value: unknown, fallback: number): number {
  const parsed = numericValue(value);
  return parsed !== undefined && Number.isSafeInteger(parsed) && parsed > 0 ? parsed : fallback;
}

function nonNegativeInteger(value: unknown, fallback: number): number {
  const parsed = numericValue(value);
  return parsed !== undefined && Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : fallback;
}

function isNonEmptyString(value: string | undefined): value is string {
  return value !== undefined && value.length > 0;
}

function chunks<T>(values: T[], size: number): T[][] {
  const result: T[][] = [];
  for (let index = 0; index < values.length; index += size) result.push(values.slice(index, index + size));
  return result;
}

function utcToday(): string {
  return new Date().toISOString().slice(0, 10);
}

function shiftDate(value: string, days: number): string {
  const date = new Date(`${value.slice(0, 10)}T00:00:00.000Z`);
  if (!Number.isFinite(date.getTime())) throw new ConfigurationError(`Invalid TikTok report date ${value}.`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function daysBetween(start: string, end: string): number {
  const startDate = new Date(`${start}T00:00:00.000Z`).getTime();
  const endDate = new Date(`${end}T00:00:00.000Z`).getTime();
  return Math.round((endDate - startDate) / 86_400_000);
}

function minDate(left: string, right: string): string {
  return left < right ? left : right;
}

class TikTokQueryTooLargeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'TikTokQueryTooLargeError';
  }
}

async function abortableDelay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) throw signal.reason instanceof Error ? signal.reason : new SyncError('TikTok request was cancelled.');
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      reject(signal?.reason instanceof Error ? signal.reason : new SyncError('TikTok request was cancelled.'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) onAbort();
  });
}

