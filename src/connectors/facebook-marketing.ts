import { existsSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { parseJsonResponse, readJsonText } from './json-response.js';
import { readErrorResponseBody, readErrorResponseJson } from './error-response.js';
import { compareIsoDatetimes } from '../core/iso-datetime.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import {
  BearerTokenAuthenticator,
  CursorPagination,
  DEFAULT_HTTP_RESPONSE_SIZE_BYTES,
  HttpApiSource,
  HttpClient,
  HttpStream,
  limitHttpResponseBody,
} from './http.js';
import type {
  HttpCustomRetrieverContext,
  HttpRequestContext,
  HttpRequestParameterValue,
  HttpResponseErrorHandler,
} from './http.js';

const FACEBOOK_DOCUMENTATION_URL = 'https://docs.airbyte.com/integrations/sources/facebook-marketing';
const DEFAULT_API_VERSION = 'v27.0';
const SCHEMA_DIRECTORY = resolve(
  dirname(fileURLToPath(import.meta.url)),
  'facebook-marketing/source_facebook_marketing/schemas',
);
const SCHEMA_CACHE = new Map<string, AirbyteJsonSchema>();

type FacebookCursorField = 'event_time' | 'updated_time';

interface FacebookStreamDefinition {
  name: string;
  endpoint: string;
  schema: string;
  cursorField?: FacebookCursorField;
  cursorFilter?: 'filtering' | 'since' | 'reverse';
  statusConfig?: 'ad_statuses' | 'adset_statuses' | 'campaign_statuses';
  statusField?: string;
  entityPrefix?: string;
  primaryKey?: string[][];
  objectResponse?: boolean;
  creativeFromAds?: boolean;
}

interface FacebookInsightDefinition {
  name: string;
  level: 'account' | 'ad' | 'adset' | 'campaign';
  breakdowns: string[];
  actionBreakdowns: string[];
  fields?: string[];
  actionReportTime?: 'conversion' | 'impression' | 'mixed';
  timeIncrement?: number;
  startDate?: string;
  endDate?: string;
  lookbackWindow?: number;
  jobTimeoutMinutes?: number;
  includeIncrementality?: boolean;
  includeEngagedView?: boolean;
}

const FACEBOOK_STREAMS: FacebookStreamDefinition[] = [
  { name: 'ad_account', endpoint: '', schema: 'ad_account', objectResponse: true },
  { name: 'activities', endpoint: 'activities', schema: 'activities', cursorField: 'event_time', cursorFilter: 'since', entityPrefix: 'activity', primaryKey: [] },
  { name: 'ad_creatives', endpoint: 'adcreatives', schema: 'ad_creatives' },
  {
    name: 'ad_creatives_from_ads',
    endpoint: 'ads',
    schema: 'ad_creatives',
    cursorField: 'updated_time',
    cursorFilter: 'filtering',
    statusConfig: 'ad_statuses',
    statusField: 'effective_status',
    entityPrefix: 'ad',
    creativeFromAds: true,
  },
  { name: 'ad_sets', endpoint: 'adsets', schema: 'ad_sets', cursorField: 'updated_time', cursorFilter: 'filtering', statusConfig: 'adset_statuses', statusField: 'effective_status', entityPrefix: 'adset' },
  { name: 'ads', endpoint: 'ads', schema: 'ads', cursorField: 'updated_time', cursorFilter: 'filtering', statusConfig: 'ad_statuses', statusField: 'effective_status', entityPrefix: 'ad' },
  { name: 'campaigns', endpoint: 'campaigns', schema: 'campaigns', cursorField: 'updated_time', cursorFilter: 'filtering', statusConfig: 'campaign_statuses', statusField: 'effective_status', entityPrefix: 'campaign' },
  { name: 'custom_conversions', endpoint: 'customconversions', schema: 'custom_conversions' },
  { name: 'custom_audiences', endpoint: 'customaudiences', schema: 'custom_audiences' },
  { name: 'images', endpoint: 'adimages', schema: 'images', cursorField: 'updated_time', cursorFilter: 'reverse' },
  { name: 'videos', endpoint: 'advideos', schema: 'videos', cursorField: 'updated_time', cursorFilter: 'reverse' },
];

const DEFAULT_INSIGHT_ACTION_BREAKDOWNS = ['action_type', 'action_target_id', 'action_destination'];
const DEFAULT_ACTION_ATTRIBUTION_WINDOWS = ['1d_click', '7d_click', '28d_click', '1d_view'];
const FACEBOOK_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 5,
  maxTimeMs: 60 * 60 * 1_000,
  resolve: async ({ response, attempt }) => {
    if (response === undefined) return { action: 'RETRY' };
    const body = await readErrorResponseJson(response.clone());
    const apiError = isJsonObject(body) && isJsonObject(body.error) ? body.error : undefined;
    const code = typeof apiError?.code === 'number' ? apiError.code : undefined;
    const retryable = response.status === 429 || response.status >= 500
      || code === 4 || code === 17 || code === 32 || code === 613;
    const message = typeof apiError?.message === 'string'
      ? apiError.message
      : `Facebook Marketing API returned HTTP ${response.status}`;
    if (retryable) {
      return {
        action: 'RATE_LIMITED',
        message,
        failureType: 'transient_error',
        backoffMs: facebookRetryDelay(response.headers.get('retry-after'), attempt),
      };
    }
    return {
      action: 'FAIL',
      message,
      failureType: response.status >= 400 && response.status < 500 ? 'config_error' : 'transient_error',
    };
  },
};
const FACEBOOK_INSIGHT_OBJECT_BREAKDOWN_IDS: Record<string, string> = {
  body_asset: 'body_asset_id',
  call_to_action_asset: 'call_to_action_asset_id',
  description_asset: 'description_asset_id',
  image_asset: 'image_asset_id',
  link_url_asset: 'link_url_asset_id',
  title_asset: 'title_asset_id',
  video_asset: 'video_asset_id',
};
const FACEBOOK_INSIGHT_REPORTS: FacebookInsightDefinition[] = [
  { name: 'ads_insights', level: 'ad', breakdowns: [], actionBreakdowns: DEFAULT_INSIGHT_ACTION_BREAKDOWNS },
  { name: 'ads_insights_age_and_gender', level: 'ad', breakdowns: ['age', 'gender'], actionBreakdowns: DEFAULT_INSIGHT_ACTION_BREAKDOWNS },
  { name: 'ads_insights_country', level: 'ad', breakdowns: ['country'], actionBreakdowns: DEFAULT_INSIGHT_ACTION_BREAKDOWNS },
  { name: 'ads_insights_region', level: 'ad', breakdowns: ['region'], actionBreakdowns: DEFAULT_INSIGHT_ACTION_BREAKDOWNS },
  { name: 'ads_insights_comscore_market', level: 'ad', breakdowns: ['comscore_market'], actionBreakdowns: DEFAULT_INSIGHT_ACTION_BREAKDOWNS },
  { name: 'ads_insights_platform_and_device', level: 'ad', breakdowns: ['publisher_platform', 'platform_position', 'impression_device'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_action_type', level: 'ad', breakdowns: [], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_action_carousel_card', level: 'ad', breakdowns: [], actionBreakdowns: ['action_carousel_card_id', 'action_carousel_card_name'] },
  { name: 'ads_insights_action_conversion_device', level: 'ad', breakdowns: ['device_platform'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_action_product_id', level: 'ad', breakdowns: ['product_id'], actionBreakdowns: [] },
  { name: 'ads_insights_action_reaction', level: 'ad', breakdowns: [], actionBreakdowns: ['action_reaction'] },
  { name: 'ads_insights_action_video_sound', level: 'ad', breakdowns: [], actionBreakdowns: ['action_video_sound'] },
  { name: 'ads_insights_action_video_type', level: 'ad', breakdowns: [], actionBreakdowns: ['action_video_type'] },
  { name: 'ads_insights_delivery_device', level: 'ad', breakdowns: ['device_platform'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_delivery_platform', level: 'ad', breakdowns: ['publisher_platform'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_delivery_platform_and_device_platform', level: 'ad', breakdowns: ['publisher_platform', 'device_platform'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_demographics_age', level: 'ad', breakdowns: ['age'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_demographics_country', level: 'ad', breakdowns: ['country'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_demographics_comscore_market_region', level: 'ad', breakdowns: ['comscore_market'], actionBreakdowns: ['action_type'] },
  { name: 'ads_insights_demographics_gender', level: 'ad', breakdowns: ['gender'], actionBreakdowns: ['action_type'] },
];

const facebookMarketingSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: FACEBOOK_DOCUMENTATION_URL,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['account_ids', 'credentials'],
    additionalProperties: false,
    properties: {
      account_ids: {
        type: 'array',
        minItems: 1,
        uniqueItems: true,
        items: { type: 'string', pattern: '^\\d+$' },
        description: 'Ad account IDs to sync. Enter the numeric ID without the act_ prefix.',
      },
      credentials: {
        type: 'object',
        title: 'Service Account Key Authentication',
        required: ['access_token'],
        additionalProperties: false,
        properties: {
          auth_type: { type: 'string', enum: ['Service'], default: 'Service' },
          access_token: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'A Meta system-user token with ads_read, ads_management, and business_management permissions.',
          },
        },
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        description: 'Initial date for incremental streams, in UTC ISO 8601 format.',
      },
      end_date: {
        type: 'string',
        format: 'date-time',
        description: 'Optional upper date bound for incremental streams, in UTC ISO 8601 format.',
      },
      page_size: { type: 'integer', minimum: 1, maximum: 1000, default: 100 },
      api_version: {
        type: 'string',
        pattern: '^v[0-9]+\\.[0-9]+$',
        default: DEFAULT_API_VERSION,
        description: 'Meta Graph API version used for requests.',
      },
      ad_statuses: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string' },
        description: 'Optional ad effective statuses to include.',
      },
      adset_statuses: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string' },
        description: 'Optional ad set effective statuses to include.',
      },
      campaign_statuses: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string' },
        description: 'Optional campaign effective statuses to include.',
      },
      default_ads_insights_action_breakdowns: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string' },
        default: DEFAULT_INSIGHT_ACTION_BREAKDOWNS,
      },
      custom_insights: {
        type: 'array',
        items: {
          type: 'object',
          required: ['name'],
          properties: {
            name: { type: 'string', minLength: 1 },
            level: { type: 'string', enum: ['account', 'ad', 'adset', 'campaign'], default: 'ad' },
            fields: { type: 'array', uniqueItems: true, items: { type: 'string' }, default: [] },
            breakdowns: { type: 'array', uniqueItems: true, items: { type: 'string' }, default: [] },
            action_breakdowns: { type: 'array', uniqueItems: true, items: { type: 'string' }, default: [] },
            action_report_time: { type: 'string', enum: ['conversion', 'impression', 'mixed'], default: 'mixed' },
            time_increment: { type: 'integer', minimum: 1, maximum: 89, default: 1 },
            start_date: { type: 'string', format: 'date-time' },
            end_date: { type: 'string', format: 'date-time' },
            insights_lookback_window: { type: 'integer', minimum: 1, maximum: 28, default: 28 },
            insights_job_timeout: { type: 'integer', minimum: 1, maximum: 60, default: 60 },
            include_incrementality: { type: 'boolean', default: false },
            include_engaged_view: { type: 'boolean', default: false },
          },
        },
      },
      insights_lookback_window: { type: 'integer', minimum: 1, maximum: 28, default: 28 },
      insights_job_timeout: { type: 'integer', minimum: 1, maximum: 60, default: 60 },
      include_incrementality: { type: 'boolean', default: false },
      include_engaged_view: { type: 'boolean', default: false },
    },
  },
};

export interface FacebookMarketingSourceOptions {
  client?: HttpClient;
  fetcher?: typeof fetch;
  apiBaseUrl?: string;
  allowInsecureHttp?: boolean;
}

/** Facebook Marketing source for account, campaign, creative, library, and Insights data. */
export class FacebookMarketingSource implements AirbyteSource {
  private readonly source: HttpApiSource;
  private readonly apiBaseUrl: string;
  private readonly fetcher: typeof fetch;

  constructor(options: FacebookMarketingSourceOptions = {}) {
    this.apiBaseUrl = normalizeApiBaseUrl(
      options.apiBaseUrl ?? 'https://graph.facebook.com/',
      options.allowInsecureHttp ?? false,
    );
    this.fetcher = options.fetcher ?? fetch;
    const client = options.client ?? new HttpClient(
      options.fetcher === undefined ? {} : { fetcher: options.fetcher },
    );
    this.source = new HttpApiSource({
      specification: facebookMarketingSpecification,
      streams: (configuration) => createFacebookStreams(configuration, this.apiBaseUrl, this.fetcher),
      authenticator: new BearerTokenAuthenticator('access_token'),
      client,
      concurrencyLevel: 4,
    });
  }

  spec(): ConnectorSpecification {
    return structuredClone(facebookMarketingSpecification);
  }

  check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    return this.source.check(normalizeFacebookMarketingConfiguration(configuration), signal);
  }

  discover(configuration: JsonObject, signal?: AbortSignal): AirbyteCatalog {
    return this.source.discover(normalizeFacebookMarketingConfiguration(configuration), signal);
  }

  read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncIterable<AirbyteMessage> {
    return this.source.read(
      normalizeFacebookMarketingConfiguration(configuration),
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
  }
}

function createFacebookStreams(configuration: JsonObject, apiBaseUrl: string, fetcher: typeof fetch): HttpStream[] {
  const accountIds = facebookAccountIds(configuration);
  const partitions = accountIds.map((accountId) => ({ account_id: accountId }));
  const apiVersion = facebookApiVersion(configuration);
  const pageSize = facebookPageSize(configuration);
  const streams = FACEBOOK_STREAMS.map((definition) => {
    const schema = loadFacebookSchema(definition.schema);
    if (definition.creativeFromAds) {
      schema.properties = {
        ...(isJsonObject(schema.properties) ? schema.properties : {}),
        updated_time: { type: ['string', 'null'], format: 'date-time' },
      };
      schema.type = 'object';
      schema.additionalProperties = true;
    }
    const reverseCursors = new Map<string, string>();
    return new HttpStream({
      name: definition.name,
      jsonSchema: schema,
      ...(definition.primaryKey === undefined ? { primaryKey: [['id']] } : { primaryKey: definition.primaryKey }),
      partitions,
      statePartitioned: true,
      requestPartitioned: true,
      ...(definition.cursorField === undefined ? {} : {
        ...(definition.cursorFilter === 'reverse'
          ? {
            catalogCursorField: [definition.cursorField],
            supportsIncremental: true,
            sourceDefinedCursor: true,
          }
          : {
            cursorField: [definition.cursorField],
            catalogCursorField: [definition.cursorField],
            supportsIncremental: true,
            sourceDefinedCursor: true,
            compareCursorValues: compareFacebookDates,
            getUpdatedState: (currentState, record) => facebookUpdatedState(
              currentState,
              record,
              definition,
              facebookStatuses(configuration, definition),
            ),
          }),
      }),
      url: (context) => facebookEndpointUrl(context, definition, apiBaseUrl, apiVersion),
      requestParams: (context) => facebookRequestParams(context, definition, pageSize),
      errorHandler: FACEBOOK_ERROR_HANDLER,
      ...(definition.objectResponse
        ? {
          parseResponse: (body: unknown) => {
            if (!isJsonObject(body)) throw new ConfigurationError('Facebook ad account response must be a JSON object');
            return [body];
          },
        }
        : { recordsPath: ['data'] }),
      ...(definition.cursorField === undefined ? {} : {
        ...(definition.cursorFilter === 'reverse'
          ? {
            processCustomRecord: (record: JsonObject, context: HttpRequestContext) => {
              const accountId = partitionAccountId(context.streamPartition);
              const stateCursor = Object.hasOwn(context.streamState, definition.cursorField!)
                ? context.streamState[definition.cursorField!]
                : undefined;
              const recordCursor = Object.hasOwn(record, definition.cursorField!)
                ? record[definition.cursorField!]
                : undefined;
              if (context.syncMode === 'incremental' && typeof stateCursor === 'string'
                && typeof recordCursor === 'string' && compareFacebookDates(recordCursor, stateCursor) < 0) {
                return [];
              }
              if (typeof recordCursor === 'string' && accountId !== undefined) {
                const current = reverseCursors.get(accountId) ?? (typeof stateCursor === 'string' ? stateCursor : undefined);
                if (current === undefined || compareFacebookDates(recordCursor, current) > 0) reverseCursors.set(accountId, recordCursor);
              }
              return [facebookRecordForAccount(record, accountId)];
            },
            nextPageToken: (body: unknown, _response: Response, context: HttpRequestContext) => {
              const previousCursor = Object.hasOwn(context.streamState, definition.cursorField!)
                ? context.streamState[definition.cursorField!]
                : undefined;
              if (context.syncMode === 'incremental' && typeof previousCursor === 'string'
                && facebookPageHasReachedCursor(body, definition.cursorField!, previousCursor)) return undefined;
              return facebookNextPageToken(body);
            },
            getUpdatedStateAfterPass: (currentState, _body, _response, context) => {
              const accountId = partitionAccountId(context.streamPartition);
              const cursor = accountId === undefined ? undefined : reverseCursors.get(accountId);
              if (accountId !== undefined) reverseCursors.delete(accountId);
              if (cursor === undefined) return undefined;
              return { ...currentState, [definition.cursorField!]: cursor };
            },
          }
          : {
            processCustomRecord: (record: JsonObject, context: HttpRequestContext) => (
              definition.creativeFromAds
                ? facebookCreativeFromAd(record, partitionAccountId(context.streamPartition))
                : [facebookRecordForAccount(record, partitionAccountId(context.streamPartition))]
            ),
            nextPageToken: (body: unknown) => facebookNextPageToken(body),
          }),
      }),
      ...(!definition.cursorField
        ? {
          processCustomRecord: (record: JsonObject, context: HttpRequestContext) => (
            [facebookRecordForAccount(record, partitionAccountId(context.streamPartition))]
          ),
        }
        : {}),
      pagination: new CursorPagination({
        parameter: 'after',
        getCursor: (body) => facebookCursor(body),
      }),
      ...(definition.name === 'custom_audiences' ? {
        requestParams: (context: HttpRequestContext) => facebookRequestParams(context, definition, pageSize, ['rule']),
      } : {}),
      ...(definition.creativeFromAds ? {
        requestParams: (context: HttpRequestContext) => facebookRequestParams(context, definition, pageSize, [], true),
      } : {}),
    });
  });
  const allStreams = [
    ...streams,
    ...createFacebookInsightStreams(configuration, apiBaseUrl, apiVersion, partitions, pageSize, fetcher),
  ];
  const streamNames = new Set<string>();
  for (const stream of allStreams) {
    if (streamNames.has(stream.name)) throw new ConfigurationError(`Facebook Marketing stream name ${stream.name} is used more than once`);
    streamNames.add(stream.name);
  }
  return allStreams;
}

function createFacebookInsightStreams(
  configuration: JsonObject,
  apiBaseUrl: string,
  apiVersion: string,
  partitions: JsonObject[],
  pageSize: number,
  fetcher: typeof fetch,
): HttpStream[] {
  const defaultActionBreakdowns = configuration.default_ads_insights_action_breakdowns === undefined
    ? [...DEFAULT_INSIGHT_ACTION_BREAKDOWNS]
    : jsonStringArray(configuration.default_ads_insights_action_breakdowns);
  const reports: FacebookInsightDefinition[] = FACEBOOK_INSIGHT_REPORTS.map((report) => ({
    ...report,
    breakdowns: [...report.breakdowns],
    actionBreakdowns: report.name === 'ads_insights' ? defaultActionBreakdowns : [...report.actionBreakdowns],
    includeIncrementality: configuration.include_incrementality === true,
    includeEngagedView: configuration.include_engaged_view === true,
  }));
  const customReports = normalizeCustomInsights(configuration.custom_insights).map((report) => ({
    ...report,
    includeIncrementality: report.includeIncrementality || configuration.include_incrementality === true,
    includeEngagedView: report.includeEngagedView || configuration.include_engaged_view === true,
  }));
  reports.push(...customReports);
  const names = new Set<string>();
  for (const report of reports) {
    if (names.has(report.name)) throw new ConfigurationError(`Facebook Marketing insight stream name ${report.name} is used more than once`);
    names.add(report.name);
  }
  return reports.map((report) => new HttpStream({
    name: report.name,
    jsonSchema: facebookInsightSchema(report),
    primaryKey: facebookInsightPrimaryKey(report),
    partitions,
    statePartitioned: true,
    requestPartitioned: true,
    cursorField: ['date_start'],
    catalogCursorField: ['date_start'],
    supportsIncremental: true,
    sourceDefinedCursor: true,
    cursorFieldMustBeTopLevel: true,
    compareCursorValues: compareFacebookDates,
    getUpdatedState: (currentState, record) => facebookInsightUpdatedState(currentState, record),
    url: (context) => {
      const accountId = partitionAccountId(context.streamPartition);
      if (accountId === undefined) throw new ConfigurationError(`Facebook insight stream ${report.name} requires an account partition`);
      return new URL(`${apiVersion}/act_${accountId}/insights`, apiBaseUrl);
    },
    customReadRecords: (context) => readFacebookInsightRecords(
      context,
      report,
      apiBaseUrl,
      apiVersion,
      pageSize,
      fetcher,
    ),
  }));
}

function facebookInsightSchema(report: FacebookInsightDefinition): AirbyteJsonSchema {
  const baseSchema = loadFacebookSchema('ads_insights');
  const customFieldSchema = loadFacebookSchema('ads_insights_custom_fields');
  const breakdownSchema = loadFacebookSchema('ads_insights_breakdowns');
  const baseProperties = isJsonObject(baseSchema.properties) ? baseSchema.properties : {};
  const customProperties = isJsonObject(customFieldSchema.properties) ? customFieldSchema.properties : {};
  const breakdownProperties = isJsonObject(breakdownSchema.properties) ? breakdownSchema.properties : {};
  const entityIdField = report.level === 'ad' ? 'ad_id'
    : report.level === 'adset' ? 'adset_id'
      : report.level === 'campaign' ? 'campaign_id' : undefined;
  const customFields = report.fields;
  const dataFields = customFields === undefined || customFields.length === 0
    ? Object.keys(baseProperties)
    : customFields;
  const fields = new Set<string>([
    'date_start',
    'date_stop',
    'account_id',
    ...(entityIdField === undefined ? [] : [entityIdField]),
    ...dataFields,
    ...report.breakdowns,
    ...report.breakdowns.flatMap((breakdown) => {
      const idField = FACEBOOK_INSIGHT_OBJECT_BREAKDOWN_IDS[breakdown];
      return idField === undefined ? [] : [idField];
    }),
  ]);
  const properties: JsonObject = {};
  for (const field of fields) {
    const definition = (Object.hasOwn(baseProperties, field) ? baseProperties[field] : undefined)
      ?? (Object.hasOwn(customProperties, field) ? customProperties[field] : undefined)
      ?? (Object.hasOwn(breakdownProperties, field) ? breakdownProperties[field] : undefined);
    setJsonProperty(properties, field, isJsonObject(definition)
      ? structuredClone(definition)
      : { type: ['string', 'number', 'boolean', 'object', 'array', 'null'], additionalProperties: true });
  }
  return {
    ...baseSchema,
    type: 'object',
    properties,
    additionalProperties: true,
  };
}

function facebookInsightPrimaryKey(report: FacebookInsightDefinition): string[][] {
  const entityIdField = report.level === 'ad' ? 'ad_id'
    : report.level === 'adset' ? 'adset_id'
      : report.level === 'campaign' ? 'campaign_id' : undefined;
  return [
    ['date_start'],
    ['account_id'],
    ...(entityIdField === undefined ? [] : [[entityIdField]]),
    ...report.breakdowns.map((breakdown) => [FACEBOOK_INSIGHT_OBJECT_BREAKDOWN_IDS[breakdown] ?? breakdown]),
  ];
}

function facebookInsightUpdatedState(currentState: JsonObject, record: JsonObject): JsonObject {
  const value = record.date_start;
  if (typeof value !== 'string') return currentState;
  const current = currentState.date_start;
  return {
    ...currentState,
    date_start: typeof current === 'string' && compareFacebookDates(value, current) < 0 ? current : value,
  };
}

function normalizeCustomInsights(value: unknown): FacebookInsightDefinition[] {
  if (!Array.isArray(value)) return [];
  return value.map((entry, index) => {
    if (!isJsonObject(entry)) throw new ConfigurationError(`Facebook Marketing custom_insights[${index}] must be an object`);
    const name = entry.name;
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new ConfigurationError(`Facebook Marketing custom_insights[${index}].name is required`);
    }
    const level = typeof entry.level === 'string' ? entry.level : 'ad';
    if (level !== 'account' && level !== 'ad' && level !== 'adset' && level !== 'campaign') {
      throw new ConfigurationError(`Facebook Marketing custom insight ${name} level must be account, ad, adset, or campaign`);
    }
    for (const field of ['fields', 'breakdowns', 'action_breakdowns']) {
      const values = entry[field];
      if (values !== undefined && (!Array.isArray(values) || values.some((item) => typeof item !== 'string'))) {
        throw new ConfigurationError(`Facebook Marketing custom insight ${name} ${field} must be an array of strings`);
      }
    }
    if (entry.action_report_time !== undefined
      && entry.action_report_time !== 'conversion' && entry.action_report_time !== 'impression' && entry.action_report_time !== 'mixed') {
      throw new ConfigurationError(`Facebook Marketing custom insight ${name} action_report_time must be conversion, impression, or mixed`);
    }
    const startDate = typeof entry.start_date === 'string'
      ? facebookDateOnly(entry.start_date, `Facebook Marketing custom insight ${name} start_date`)
      : undefined;
    const endDate = typeof entry.end_date === 'string'
      ? facebookDateOnly(entry.end_date, `Facebook Marketing custom insight ${name} end_date`)
      : undefined;
    if (startDate !== undefined && endDate !== undefined && startDate > endDate) {
      throw new ConfigurationError(`Facebook Marketing custom insight ${name} end_date must be on or after start_date`);
    }
    if (endDate !== undefined && endDate > new Date().toISOString().slice(0, 10)) {
      throw new ConfigurationError(`Facebook Marketing custom insight ${name} end_date cannot be in the future`);
    }
    return {
      name: name.trim(),
      level,
      breakdowns: jsonStringArray(entry.breakdowns),
      actionBreakdowns: jsonStringArray(entry.action_breakdowns),
      fields: jsonStringArray(entry.fields),
      actionReportTime: entry.action_report_time === 'conversion' || entry.action_report_time === 'impression'
        ? entry.action_report_time
        : 'mixed',
      timeIncrement: configPositiveInteger(entry.time_increment, 1, 89, `custom_insights[${index}].time_increment`),
      ...(startDate === undefined ? {} : { startDate }),
      ...(endDate === undefined ? {} : { endDate }),
      lookbackWindow: configPositiveInteger(entry.insights_lookback_window, 28, 28, `custom_insights[${index}].insights_lookback_window`),
      jobTimeoutMinutes: configPositiveInteger(entry.insights_job_timeout, 60, 60, `custom_insights[${index}].insights_job_timeout`),
      includeIncrementality: entry.include_incrementality === true,
      includeEngagedView: entry.include_engaged_view === true,
    };
  });
}

async function* readFacebookInsightRecords(
  context: HttpCustomRetrieverContext,
  report: FacebookInsightDefinition,
  apiBaseUrl: string,
  apiVersion: string,
  pageSize: number,
  fetcher: typeof fetch,
): AsyncGenerator<JsonObject> {
  const accountId = partitionAccountId(context.streamSlice);
  if (accountId === undefined) throw new ConfigurationError(`Facebook insight stream ${report.name} requires an account ID`);
  const token = context.config.access_token;
  if (typeof token !== 'string' || token.length === 0) throw new ConfigurationError('Facebook Marketing credentials.access_token is required');

  const today = new Date().toISOString().slice(0, 10);
  const configuredStart = report.startDate ?? (typeof context.config.start_date === 'string' ? context.config.start_date : undefined);
  const startDate = configuredStart === undefined
    ? addFacebookDays(today, -365 * 2)
    : facebookDateOnly(configuredStart, `Facebook Marketing ${report.name} start_date`);
  const configuredEnd = report.endDate ?? (typeof context.config.end_date === 'string' ? context.config.end_date : undefined);
  const endDate = configuredEnd === undefined ? today : facebookDateOnly(configuredEnd, `Facebook Marketing ${report.name} end_date`);
  if (startDate > endDate) return;

  const retentionStart = addFacebookDays(today, -1123);
  if (startDate < retentionStart) {
    throw new ConfigurationError(`Facebook Marketing ${report.name} start date ${startDate} is outside the 37-month Insights retention window`);
  }
  let requestStart = startDate;
  const stateCursor = context.streamState.date_start;
  if (context.syncMode === 'incremental' && typeof stateCursor === 'string') {
    const lookback = report.lookbackWindow ?? facebookIntegerSetting(context.config.insights_lookback_window, 28, 1, 28, 'insights_lookback_window');
    const overlapStart = addFacebookDays(facebookDateOnly(stateCursor, `Facebook Marketing ${report.name} state cursor`), -lookback);
    if (overlapStart > requestStart) requestStart = overlapStart;
  }
  if (requestStart > endDate) return;

  const fields = facebookInsightRequestFields(context.configuredSchema ?? context.recordsSchema, report);
  const requestUrl = new URL(`${apiVersion}/act_${accountId}/insights`, apiBaseUrl);
  if (fields.length > 0) requestUrl.searchParams.set('fields', fields.join(','));
  requestUrl.searchParams.set('level', report.level);
  requestUrl.searchParams.set('time_range', JSON.stringify({ since: requestStart, until: endDate }));
  requestUrl.searchParams.set('time_increment', String(report.timeIncrement ?? 1));
  requestUrl.searchParams.set('action_report_time', report.actionReportTime ?? 'mixed');
  const attributionWindows = [...DEFAULT_ACTION_ATTRIBUTION_WINDOWS];
  if (report.includeIncrementality === true) attributionWindows.push('incrementality');
  if (report.includeEngagedView === true) attributionWindows.push('1d_ev');
  requestUrl.searchParams.set('action_attribution_windows', JSON.stringify(attributionWindows));
  if (report.breakdowns.length > 0) requestUrl.searchParams.set('breakdowns', JSON.stringify(report.breakdowns));
  if (report.actionBreakdowns.length > 0) {
    requestUrl.searchParams.set('action_breakdowns', JSON.stringify(report.actionBreakdowns));
  }
  requestUrl.searchParams.set('limit', String(pageSize));
  requestUrl.searchParams.set('async', 'true');

  const initial = await facebookGraphRequest(requestUrl, token, fetcher, context.signal);
  const reportRunId = initial.report_run_id;
  if (typeof reportRunId === 'string' || typeof reportRunId === 'number') {
    const runId = String(reportRunId);
    await waitForFacebookInsightJob(
      runId,
      initial,
      apiBaseUrl,
      apiVersion,
      token,
      report.jobTimeoutMinutes
        ?? facebookIntegerSetting(context.config.insights_job_timeout, 60, 1, 60, 'insights_job_timeout'),
      fetcher,
      context.signal,
    );
    const resultUrl = new URL(`${apiVersion}/${encodeURIComponent(runId)}/insights`, apiBaseUrl);
    resultUrl.searchParams.set('limit', String(pageSize));
    yield* readFacebookInsightPages(resultUrl, accountId, token, fetcher, context.signal);
    return;
  }
  if (!Array.isArray(initial.data)) {
    throw new SyncError(`Facebook Marketing ${report.name} did not return an Insights job or data page`);
  }
  yield* readFacebookInsightPages(requestUrl, accountId, token, fetcher, context.signal, initial);
}

function facebookInsightRequestFields(schema: AirbyteJsonSchema, report: FacebookInsightDefinition): string[] {
  const properties = isJsonObject(schema.properties) ? schema.properties : {};
  const unsupportedFields = new Set(['wish_bid', 'unique_conversions', 'unique_ctr', 'unique_clicks', 'conversion_lead_rate', 'cost_per_conversion_lead', 'adset_start']);
  const generatedFields = new Set([
    'date_start',
    'date_stop',
    'account_id',
    ...report.breakdowns,
    ...report.breakdowns.flatMap((breakdown) => {
      const idField = FACEBOOK_INSIGHT_OBJECT_BREAKDOWN_IDS[breakdown];
      return idField === undefined ? [] : [idField];
    }),
  ]);
  return Object.keys(properties).filter((field) => !generatedFields.has(field) && !unsupportedFields.has(field));
}

async function* readFacebookInsightPages(
  firstUrl: URL,
  accountId: string,
  token: string,
  fetcher: typeof fetch,
  signal?: AbortSignal,
  firstBody?: JsonObject,
): AsyncGenerator<JsonObject> {
  let url = new URL(firstUrl.href);
  let body = firstBody ?? await facebookGraphRequest(url, token, fetcher, signal);
  const seenCursors = new Set<string>();
  let pages = 0;
  while (true) {
    pages += 1;
    if (pages > 10_000) throw new SyncError('Facebook Marketing Insights exceeded the 10,000-page limit');
    if (!Array.isArray(body.data)) throw new SyncError('Facebook Marketing Insights result page is missing data');
    for (const value of body.data) {
      if (isJsonObject(value)) yield facebookRecordForAccount(value, accountId);
    }
    const cursor = facebookCursor(body);
    if (cursor === undefined) return;
    if (seenCursors.has(cursor)) throw new SyncError('Facebook Marketing Insights returned a repeated pagination cursor');
    seenCursors.add(cursor);
    url = new URL(firstUrl.href);
    url.searchParams.set('after', cursor);
    body = await facebookGraphRequest(url, token, fetcher, signal);
  }
}

async function waitForFacebookInsightJob(
  reportRunId: string,
  initial: JsonObject,
  apiBaseUrl: string,
  apiVersion: string,
  token: string,
  timeoutMinutes: number,
  fetcher: typeof fetch,
  signal?: AbortSignal,
): Promise<void> {
  const deadline = Date.now() + timeoutMinutes * 60_000;
  let status = facebookInsightJobStatus(initial);
  if (status.includes('completed')) return;
  if (status.includes('failed')) throw new SyncError(`Facebook Marketing Insights job ${reportRunId} failed`, undefined, 'transient_error');
  const statusUrl = new URL(`${apiVersion}/${encodeURIComponent(reportRunId)}`, apiBaseUrl);
  statusUrl.searchParams.set('fields', 'async_status,async_percent_completion');
  while (Date.now() < deadline) {
    await waitForFacebookRetry(1_000, signal);
    const body = await facebookGraphRequest(statusUrl, token, fetcher, signal);
    status = facebookInsightJobStatus(body);
    if (status.includes('completed')) return;
    if (status.includes('failed')) throw new SyncError(`Facebook Marketing Insights job ${reportRunId} failed`, undefined, 'transient_error');
  }
  throw new SyncError(`Facebook Marketing Insights job ${reportRunId} exceeded its ${timeoutMinutes}-minute timeout`, undefined, 'transient_error');
}

function facebookInsightJobStatus(body: JsonObject): string {
  return typeof body.async_status === 'string' ? body.async_status.toLowerCase() : '';
}

async function facebookGraphRequest(
  url: URL,
  token: string,
  fetcher: typeof fetch,
  signal?: AbortSignal,
): Promise<JsonObject> {
  const maxAttempts = 5;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    let response: Response;
    try {
      response = await fetcher(url, {
        method: 'GET',
        headers: { authorization: `Bearer ${token}` },
        redirect: 'error',
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (error) {
      if (signal?.aborted) throw signal.reason ?? error;
      if (attempt + 1 >= maxAttempts) {
        throw new SyncError('Facebook Marketing API request failed after retrying', { cause: error }, 'transient_error');
      }
      await waitForFacebookRetry(Math.min(500 * (2 ** attempt), 30_000), signal);
      continue;
    }

    if (response.ok) response = limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES);
    const responseText = response.ok ? await readJsonText(response, 'Facebook Marketing API') : await readErrorResponseBody(response);
    let body: unknown;
    if (response.ok) body = parseJsonResponse(responseText, 'Facebook Marketing API');
    else {
      try { body = JSON.parse(responseText) as unknown; }
      catch { body = undefined; }
    }
    const apiError = isJsonObject(body) && isJsonObject(body.error) ? body.error : undefined;
    if (response.ok && apiError === undefined && isJsonObject(body)) return body;

    const message = typeof apiError?.message === 'string'
      ? apiError.message
      : `Facebook Marketing API returned HTTP ${response.status}`;
    const errorCode = typeof apiError?.code === 'number' ? apiError.code : undefined;
    const retryable = response.status === 429 || response.status >= 500
      || errorCode === 4 || errorCode === 17 || errorCode === 32 || errorCode === 613;
    if (!retryable) throw new SyncError(message, undefined, 'config_error');
    if (attempt + 1 >= maxAttempts) throw new SyncError(message, undefined, 'transient_error');
    await waitForFacebookRetry(facebookRetryDelay(response.headers.get('retry-after'), attempt), signal);
  }
  throw new SyncError('Facebook Marketing API request exceeded its retry limit', undefined, 'transient_error');
}

function facebookRetryDelay(retryAfter: string | null, attempt: number): number {
  if (retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 60_000);
    const date = Date.parse(retryAfter);
    if (Number.isFinite(date)) return Math.min(Math.max(0, date - Date.now()), 60_000);
  }
  return Math.min(500 * (2 ** attempt), 30_000);
}

function waitForFacebookRetry(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('The operation was aborted'));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(signal?.reason ?? new Error('The operation was aborted'));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function facebookDateOnly(value: string, field: string): string {
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) throw new ConfigurationError(`${field} must be a valid ISO 8601 date`);
  return new Date(timestamp).toISOString().slice(0, 10);
}

function addFacebookDays(value: string, days: number): string {
  const date = new Date(`${value}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function configPositiveInteger(value: JsonValue | undefined, defaultValue: number, maximum: number, field: string): number {
  return facebookIntegerSetting(value, defaultValue, 1, maximum, field);
}

function facebookIntegerSetting(value: JsonValue | undefined, defaultValue: number, minimum: number, maximum: number, field: string): number {
  if (value === undefined || value === null) return defaultValue;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new ConfigurationError(`Facebook Marketing ${field} must be an integer between ${minimum} and ${maximum}`);
  }
  return value;
}

function facebookRequestParams(
  context: HttpRequestContext,
  definition: FacebookStreamDefinition,
  defaultPageSize: number,
  excludedFields: string[] = [],
  creativeFromAds = false,
): Record<string, HttpRequestParameterValue> {
  const schema = context.configuredSchema;
  const schemaProperties = isJsonObject(schema?.properties) ? schema.properties : undefined;
  const allFields = schemaProperties === undefined ? [] : Object.keys(schemaProperties);
  const fields = allFields.filter((field) => field !== 'account_id'
    && field !== 'thumbnail_data_url'
    && !excludedFields.includes(field)
    && (!definition.objectResponse || !['funding_source_details', 'is_prepay_account'].includes(field)));
  const pageSize = typeof context.pageSizeOverride === 'number' ? context.pageSizeOverride : defaultPageSize;
  const params: Record<string, HttpRequestParameterValue> = {
    limit: pageSize,
    ...(fields.length === 0 ? {} : {
      fields: creativeFromAds
        ? `id,updated_time,creative{${[...new Set(fields.filter((field) => field !== 'updated_time'))].join(',')}}`
        : fields.join(','),
    }),
  };

  const filters: JsonObject[] = [];
  const statuses = facebookStatuses(context.config, definition);
  if (statuses.length > 0 && definition.statusField && definition.entityPrefix) {
    filters.push({
      field: `${definition.entityPrefix}.${definition.statusField}`,
      operator: 'IN',
      value: statuses,
    });
  }

  if (definition.cursorField !== undefined && definition.cursorFilter !== 'reverse'
    && context.syncMode === 'incremental') {
    const previousStatuses = jsonStringArray(context.streamState.filter_statuses);
    const statusesChanged = !sameStringSet(statuses, previousStatuses);
    const storedCursor = Object.hasOwn(context.streamState, definition.cursorField)
      ? context.streamState[definition.cursorField]
      : undefined;
    const startDate = typeof context.config.start_date === 'string' ? context.config.start_date : undefined;
    const cursor = statusesChanged ? undefined : typeof storedCursor === 'string' ? storedCursor : startDate;
    if (definition.cursorFilter === 'since') {
      const since = facebookEpochSeconds(cursor);
      if (since !== undefined) params.since = since;
    } else {
      const since = facebookEpochSeconds(cursor);
      if (since !== undefined && definition.entityPrefix) {
        filters.push({
          field: `${definition.entityPrefix}.${definition.cursorField}`,
          operator: 'GREATER_THAN',
          value: since,
        });
      }
    }
  }

  const endDate = typeof context.config.end_date === 'string' ? facebookEpochSeconds(context.config.end_date) : undefined;
  if (endDate !== undefined && definition.cursorFilter === 'since') params.until = endDate;
  else if (endDate !== undefined && definition.cursorFilter === 'filtering' && definition.cursorField && definition.entityPrefix) {
    filters.push({
      field: `${definition.entityPrefix}.${definition.cursorField}`,
      operator: 'LESS_THAN_OR_EQUAL',
      value: endDate,
    });
  }
  if (filters.length > 0) params.filtering = JSON.stringify(filters);
  return params;
}

function facebookUpdatedState(
  currentState: JsonObject,
  record: JsonObject,
  definition: FacebookStreamDefinition,
  statuses: string[],
): JsonObject {
  const field = definition.cursorField!;
  const value = Object.hasOwn(record, field) && typeof record[field] === 'string' ? record[field] as string : undefined;
  if (value === undefined) return currentState;
  const current = Object.hasOwn(currentState, field) && typeof currentState[field] === 'string'
    ? currentState[field] as string
    : undefined;
  const statusesChanged = !sameStringSet(statuses, jsonStringArray(currentState.filter_statuses));
  const cursor = statusesChanged || current === undefined || compareFacebookDates(value, current) > 0 ? value : current;
  return { ...currentState, [field]: cursor, filter_statuses: statuses };
}

function facebookEndpointUrl(
  context: HttpRequestContext,
  definition: FacebookStreamDefinition,
  apiBaseUrl: string,
  apiVersion: string,
): URL {
  const accountId = partitionAccountId(context.streamPartition);
  if (accountId === undefined) throw new ConfigurationError(`Facebook ${definition.name} requires an account partition`);
  const endpoint = definition.name === 'ad_account' ? `act_${accountId}` : `act_${accountId}/${definition.endpoint}`;
  return new URL(`${apiVersion}/${endpoint}`, apiBaseUrl);
}

function facebookNextPageToken(body: unknown): JsonObject | undefined {
  const after = facebookCursor(body);
  return after === undefined ? undefined : { cursor: after };
}

function facebookCursor(body: unknown): string | undefined {
  if (!isJsonObject(body)) return undefined;
  const paging = isJsonObject(body.paging) ? body.paging : undefined;
  const cursors = isJsonObject(paging?.cursors) ? paging.cursors : undefined;
  if (typeof cursors?.after === 'string' && cursors.after.length > 0) return cursors.after;
  if (typeof paging?.next === 'string' && paging.next.length > 0) {
    try {
      const after = new URL(paging.next).searchParams.get('after');
      return after === null || after.length === 0 ? undefined : after;
    } catch {
      throw new ConfigurationError('Facebook pagination returned an invalid next URL');
    }
  }
  return undefined;
}

function facebookPageHasReachedCursor(body: unknown, field: string, cursor: string): boolean {
  if (!isJsonObject(body) || !Array.isArray(body.data)) return false;
  return body.data.some((record) => isJsonObject(record)
    && Object.hasOwn(record, field)
    && typeof record[field] === 'string'
    && compareFacebookDates(record[field] as string, cursor) < 0);
}

function facebookRecordForAccount(record: JsonObject, accountId: string | undefined): JsonObject {
  const output = structuredClone(record);
  if (accountId !== undefined) output.account_id = accountId;
  return output;
}

function facebookCreativeFromAd(record: JsonObject, accountId: string | undefined): JsonObject[] {
  if (!isJsonObject(record.creative)) return [];
  return [{
    ...structuredClone(record.creative),
    ...(typeof record.updated_time === 'string' ? { updated_time: record.updated_time } : {}),
    ...(accountId === undefined ? {} : { account_id: accountId }),
  }];
}

function facebookAccountIds(configuration: JsonObject): string[] {
  const value = configuration.account_ids;
  if (!Array.isArray(value) || value.length === 0) {
    throw new ConfigurationError('Facebook Marketing account_ids must contain at least one ad account ID');
  }
  const accountIds = value.map((entry) => {
    if (typeof entry !== 'string') throw new ConfigurationError('Facebook Marketing account_ids must be strings');
    const normalized = entry.trim().replace(/^act_/i, '');
    if (!/^\d+$/.test(normalized)) throw new ConfigurationError(`Invalid Facebook Marketing account ID: ${entry}`);
    return normalized;
  });
  if (new Set(accountIds).size !== accountIds.length) {
    throw new ConfigurationError('Facebook Marketing account_ids must be unique after removing act_ prefixes');
  }
  return accountIds;
}

function normalizeFacebookMarketingConfiguration(configuration: JsonObject): JsonObject {
  const normalized = structuredClone(configuration);
  const credentials = isJsonObject(normalized.credentials) ? normalized.credentials : undefined;
  const token = credentials?.access_token ?? normalized.access_token;
  if (typeof token !== 'string' || token.trim().length === 0) {
    throw new ConfigurationError('Facebook Marketing credentials.access_token is required');
  }
  normalized.access_token = token.trim();
  normalized.account_ids = facebookAccountIds(normalized);
  normalized.api_version = facebookApiVersion(normalized);
  normalized.page_size = facebookPageSize(normalized);
  const startDate = typeof normalized.start_date === 'string' ? normalized.start_date : undefined;
  const endDate = typeof normalized.end_date === 'string' && normalized.end_date.length > 0 ? normalized.end_date : undefined;
  if (startDate !== undefined && facebookEpochSeconds(startDate) === undefined) {
    throw new ConfigurationError('Facebook Marketing start_date must be a valid ISO 8601 date');
  }
  if (endDate !== undefined && facebookEpochSeconds(endDate) === undefined) {
    throw new ConfigurationError('Facebook Marketing end_date must be a valid ISO 8601 date');
  }
  if (startDate !== undefined && endDate !== undefined && Date.parse(endDate) < Date.parse(startDate)) {
    throw new ConfigurationError('Facebook Marketing end_date must be on or after start_date');
  }
  for (const field of ['ad_statuses', 'adset_statuses', 'campaign_statuses']) {
    const values = normalized[field];
    if (values !== undefined && (!Array.isArray(values) || values.some((entry) => typeof entry !== 'string'))) {
      throw new ConfigurationError(`Facebook Marketing ${field} must be an array of strings`);
    }
  }
  normalized.default_ads_insights_action_breakdowns = strictStringArray(
    normalized.default_ads_insights_action_breakdowns,
    'default_ads_insights_action_breakdowns',
    DEFAULT_INSIGHT_ACTION_BREAKDOWNS,
  );
  normalized.insights_lookback_window = configPositiveInteger(
    normalized.insights_lookback_window,
    28,
    28,
    'insights_lookback_window',
  );
  normalized.insights_job_timeout = configPositiveInteger(
    normalized.insights_job_timeout,
    60,
    60,
    'insights_job_timeout',
  );
  normalized.include_incrementality = optionalBoolean(normalized.include_incrementality, 'include_incrementality');
  normalized.include_engaged_view = optionalBoolean(normalized.include_engaged_view, 'include_engaged_view');
  normalizeCustomInsights(normalized.custom_insights);
  if (endDate !== undefined && Date.parse(endDate) > Date.now()) {
    throw new ConfigurationError('Facebook Marketing end_date cannot be in the future');
  }
  return normalized;
}

function facebookApiVersion(configuration: JsonObject): string {
  const value = configuration.api_version;
  const version = typeof value === 'string' && value.trim().length > 0 ? value.trim() : DEFAULT_API_VERSION;
  if (!/^v\d+\.\d+$/.test(version)) throw new ConfigurationError('Facebook Marketing api_version must look like v27.0');
  return version;
}

function facebookPageSize(configuration: JsonObject): number {
  const value = configuration.page_size;
  if (value === undefined) return 100;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 1000) {
    throw new ConfigurationError('Facebook Marketing page_size must be an integer between 1 and 1000');
  }
  return value;
}

function facebookStatuses(configuration: JsonObject, definition: FacebookStreamDefinition): string[] {
  if (definition.statusConfig === undefined) return [];
  return jsonStringArray(configuration[definition.statusConfig]);
}

function jsonStringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === 'string') : [];
}

function strictStringArray(value: JsonValue | undefined, field: string, defaultValue: string[]): string[] {
  if (value === undefined) return [...defaultValue];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== 'string')) {
    throw new ConfigurationError(`Facebook Marketing ${field} must be an array of strings`);
  }
  return value as string[];
}

function optionalBoolean(value: JsonValue | undefined, field: string): boolean {
  if (value === undefined) return false;
  if (typeof value !== 'boolean') throw new ConfigurationError(`Facebook Marketing ${field} must be a boolean`);
  return value;
}

function sameStringSet(left: string[], right: string[]): boolean {
  if (left.length !== right.length) return false;
  const rightValues = new Set(right);
  return left.every((value) => rightValues.has(value));
}

function facebookEpochSeconds(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? Math.floor(timestamp / 1000) : undefined;
}

function compareFacebookDates(left: string | number, right: string | number): number {
  if (typeof left === 'string' && typeof right === 'string') {
    const comparison = compareIsoDatetimes(left, right);
    if (comparison !== undefined) return comparison;
  }
  const leftTimestamp = typeof left === 'number' ? left : Date.parse(left);
  const rightTimestamp = typeof right === 'number' ? right : Date.parse(right);
  if (Number.isFinite(leftTimestamp) && Number.isFinite(rightTimestamp)) return leftTimestamp - rightTimestamp;
  return String(left).localeCompare(String(right));
}

function partitionAccountId(partition: JsonObject | undefined): string | undefined {
  return typeof partition?.account_id === 'string' ? partition.account_id : undefined;
}

function normalizeApiBaseUrl(value: string, allowInsecureHttp: boolean): string {
  let base: URL;
  try {
    base = new URL(value);
  } catch {
    throw new ConfigurationError('Facebook Marketing API base URL must be absolute');
  }
  if (typeof allowInsecureHttp !== 'boolean') {
    throw new ConfigurationError('Facebook Marketing allowInsecureHttp option must be a boolean');
  }
  assertSecureApiUrl(base, { allow_insecure_http: allowInsecureHttp }, 'Facebook Marketing API base URL');
  if (base.username.length > 0 || base.password.length > 0 || base.search.length > 0 || base.hash.length > 0) {
    throw new ConfigurationError('Facebook Marketing API base URL cannot include credentials, query, or fragment');
  }
  return base.href.endsWith('/') ? base.href : `${base.href}/`;
}

function loadFacebookSchema(name: string): AirbyteJsonSchema {
  const cached = SCHEMA_CACHE.get(name);
  if (cached !== undefined) return structuredClone(cached);
  const path = resolve(SCHEMA_DIRECTORY, `${name}.json`);
  const schema = resolveSchemaReferences(readSchemaFile(path), path, new Set());
  if (!isJsonObject(schema)) throw new ConfigurationError(`Facebook Marketing schema ${name} must be a JSON object`);
  SCHEMA_CACHE.set(name, schema as AirbyteJsonSchema);
  return structuredClone(schema as AirbyteJsonSchema);
}

function readSchemaFile(path: string): unknown {
  try {
    return JSON.parse(readFileSync(path, 'utf8')) as unknown;
  } catch (error) {
    throw new ConfigurationError(`Unable to load Facebook Marketing schema ${path}`, { cause: error });
  }
}

function resolveSchemaReferences(value: unknown, currentPath: string, stack: Set<string>): unknown {
  if (Array.isArray(value)) return value.map((entry) => resolveSchemaReferences(entry, currentPath, stack));
  if (!isJsonObject(value)) return value;
  const ref = value.$ref;
  if (typeof ref === 'string') {
    const { filePath, fragment } = resolveSchemaReferencePath(ref, currentPath);
    const key = `${filePath}#${fragment}`;
    if (stack.has(key)) return { type: 'object', additionalProperties: true };
    let target: unknown = readSchemaFile(filePath);
    if (fragment.length > 0) target = resolveJsonPointer(target, fragment);
    if (target === undefined) throw new ConfigurationError(`Facebook Marketing schema reference ${ref} could not be resolved`);
    const nextStack = new Set(stack);
    nextStack.add(key);
    const resolvedTarget = resolveSchemaReferences(target, filePath, nextStack);
    const siblings = Object.fromEntries(Object.entries(value).filter(([field]) => field !== '$ref'));
    return isJsonObject(resolvedTarget)
      ? { ...structuredClone(resolvedTarget), ...resolveSchemaReferences(siblings, currentPath, stack) as JsonObject }
      : resolvedTarget;
  }
  return Object.fromEntries(Object.entries(value).map(([field, entry]) => [
    field,
    resolveSchemaReferences(entry, currentPath, stack),
  ]));
}

function resolveSchemaReferencePath(ref: string, currentPath: string): { filePath: string; fragment: string } {
  const separator = ref.indexOf('#');
  const filePart = separator < 0 ? ref : ref.slice(0, separator);
  const fragment = separator < 0 ? '' : ref.slice(separator + 1);
  if (filePart.length === 0) return { filePath: currentPath, fragment };
  const relativePath = resolve(dirname(currentPath), filePart);
  if (existsSync(relativePath)) return { filePath: relativePath, fragment };
  const sharedPath = resolve(SCHEMA_DIRECTORY, 'shared', filePart);
  if (existsSync(sharedPath)) return { filePath: sharedPath, fragment };
  throw new ConfigurationError(`Facebook Marketing schema reference ${ref} does not exist`);
}

function resolveJsonPointer(value: unknown, fragment: string): unknown {
  if (!fragment.startsWith('/')) return undefined;
  let current: unknown = value;
  for (const part of fragment.slice(1).split('/')) {
    const key = part.replace(/~1/g, '/').replace(/~0/g, '~');
    if (Array.isArray(current)) {
      const index = Number(key);
      if (!/^(0|[1-9]\d*)$/u.test(key) || !Number.isSafeInteger(index) || !Object.hasOwn(current, index)) {
        return undefined;
      }
      current = current[index];
    } else if (isJsonObject(current) && Object.hasOwn(current, key)) current = current[key];
    else return undefined;
  }
  return current;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
