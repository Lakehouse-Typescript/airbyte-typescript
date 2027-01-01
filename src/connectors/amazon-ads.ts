import { gunzipSync } from 'node:zlib';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { decodeJsonBytes, parseJsonResponse, readJsonText } from './json-response.js';
import { readErrorResponseBody } from './error-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  HttpApiSource,
  HttpStream,
  OAuth2Authenticator,
} from './http.js';
import type {
  HttpAuthenticator,
  HttpCustomRetrieverContext,
  HttpPartitionProviderContext,
  HttpRequestContext,
  HttpResponseErrorHandler,
} from './http.js';
import type { OAuth2TokenUpdate } from './http.js';

const AMAZON_ADS_DOCUMENTATION_URL = 'https://docs.airbyte.com/integrations/sources/amazon-ads';
const AMAZON_PAGE_SIZE = 100;
const AMAZON_MAX_PAGES = 10_000;
const AMAZON_REPORT_RETENTION_DAYS = 60;
const AMAZON_REPORT_POLL_INTERVAL_MS = 60_000;
const AMAZON_REPORT_MAX_WINDOWS = 2_000;
const AMAZON_RETRY_LIMIT_MS = 15 * 60 * 1_000;
const AMAZON_RETRY_COUNT = 5;

type AmazonAdsRegion = 'NA' | 'EU' | 'FE';
type AmazonAdsReportGranularity = 'SUMMARY' | 'DAILY';

interface AmazonAdsEntityDefinition {
  name: string;
  path: string;
  method: 'GET' | 'POST';
  primaryKey: string[][];
  responsePath?: string[];
  accept?: string;
  contentType?: string;
  pageMode?: 'offset' | 'token' | 'none';
  stateFilter?: boolean;
}

interface AmazonAdsReportDefinition {
  streamName: string;
  adProduct: 'SPONSORED_PRODUCTS' | 'SPONSORED_BRANDS' | 'SPONSORED_DISPLAY';
  reportTypeId: string;
  groupBy: string[];
  columns: string[];
  primaryKey: string[][];
}

interface AmazonAdsReportStreamDefinition extends AmazonAdsReportDefinition {
  name: string;
  granularity: AmazonAdsReportGranularity;
  cursorField: 'date' | 'reportDate';
}

interface AmazonAdsAttributionDefinition {
  name: string;
  reportType: 'PRODUCTS' | 'PERFORMANCE';
  groupBy?: string;
  primaryKey: string[][];
}

interface AmazonAdsRequestOptions {
  method?: 'GET' | 'POST';
  profileId?: string;
  headers?: HeadersInit;
  body?: JsonObject;
  retryable?: boolean;
  allowDuplicateReport?: boolean;
  ignoreUnauthorized?: boolean;
  ignoreNotFound?: boolean;
  ignoreStatusCodes?: number[];
}

interface AmazonAdsCallContext {
  client: NonNullable<HttpCustomRetrieverContext['client']>;
  authenticator?: HttpAuthenticator;
  config: JsonObject;
  signal?: AbortSignal;
}

const AMAZON_ADS_ENTITY_STREAMS: AmazonAdsEntityDefinition[] = [
  {
    name: 'portfolios',
    path: 'portfolios/list',
    method: 'POST',
    primaryKey: [['portfolioId']],
    responsePath: ['portfolios'],
    pageMode: 'token',
  },
  {
    name: 'sponsored_display_campaigns',
    path: 'sd/campaigns',
    method: 'GET',
    primaryKey: [['campaignId']],
    pageMode: 'offset',
    stateFilter: true,
  },
  {
    name: 'sponsored_display_ad_groups',
    path: 'sd/adGroups',
    method: 'GET',
    primaryKey: [['adGroupId']],
    pageMode: 'offset',
    stateFilter: true,
  },
  {
    name: 'sponsored_display_product_ads',
    path: 'sd/productAds',
    method: 'GET',
    primaryKey: [['adId']],
    pageMode: 'offset',
    stateFilter: true,
  },
  {
    name: 'sponsored_display_targetings',
    path: 'sd/targets',
    method: 'GET',
    primaryKey: [['targetId']],
    pageMode: 'offset',
    stateFilter: true,
  },
  {
    name: 'sponsored_display_creatives',
    path: 'sd/creatives',
    method: 'GET',
    primaryKey: [['creativeId']],
    pageMode: 'offset',
  },
  {
    name: 'sponsored_display_budget_rules',
    path: 'sp/budgetRules',
    method: 'GET',
    primaryKey: [['budgetRuleId']],
    responsePath: ['budgetRulesForAdvertiserResponse'],
    pageMode: 'offset',
  },
  {
    name: 'sponsored_brands_keywords',
    path: 'sb/keywords',
    method: 'GET',
    primaryKey: [['keywordId']],
    pageMode: 'offset',
    stateFilter: true,
  },
  {
    name: 'sponsored_brands_campaigns',
    path: 'sb/v4/campaigns/list',
    method: 'POST',
    primaryKey: [['campaignId']],
    responsePath: ['campaigns'],
    accept: 'application/vnd.sbcampaignresource.v4+json',
    contentType: 'application/vnd.sbcampaignresource.v4+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_brands_ad_groups',
    path: 'sb/v4/adGroups/list',
    method: 'POST',
    primaryKey: [['adGroupId']],
    responsePath: ['adGroups'],
    accept: 'application/vnd.sbadgroupresource.v4+json',
    contentType: 'application/vnd.sbadgroupresource.v4+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_brands_ads',
    path: 'sb/v4/ads/list',
    method: 'POST',
    primaryKey: [['adId']],
    responsePath: ['ads'],
    accept: 'application/vnd.sbadresource.v4+json',
    contentType: 'application/vnd.sbadresource.v4+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_campaigns',
    path: 'sp/campaigns/list',
    method: 'POST',
    primaryKey: [['campaignId']],
    responsePath: ['campaigns'],
    accept: 'application/vnd.spCampaign.v3+json',
    contentType: 'application/vnd.spCampaign.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_ad_groups',
    path: 'sp/adGroups/list',
    method: 'POST',
    primaryKey: [['adGroupId']],
    responsePath: ['adGroups'],
    accept: 'application/vnd.spAdGroup.v3+json',
    contentType: 'application/vnd.spAdGroup.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_keywords',
    path: 'sp/keywords/list',
    method: 'POST',
    primaryKey: [['keywordId']],
    responsePath: ['keywords'],
    accept: 'application/vnd.spKeyword.v3+json',
    contentType: 'application/vnd.spKeyword.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_negative_keywords',
    path: 'sp/negativeKeywords/list',
    method: 'POST',
    primaryKey: [['keywordId']],
    responsePath: ['negativeKeywords'],
    accept: 'application/vnd.spNegativeKeyword.v3+json',
    contentType: 'application/vnd.spNegativeKeyword.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_campaign_negative_keywords',
    path: 'sp/campaignNegativeKeywords/list',
    method: 'POST',
    primaryKey: [['campaignNegativeKeywordId']],
    responsePath: ['campaignNegativeKeywords'],
    accept: 'application/vnd.spCampaignNegativeKeyword.v3+json',
    contentType: 'application/vnd.spCampaignNegativeKeyword.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_ads',
    path: 'sp/productAds/list',
    method: 'POST',
    primaryKey: [['adId']],
    responsePath: ['productAds'],
    accept: 'application/vnd.spProductAd.v3+json',
    contentType: 'application/vnd.spProductAd.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
  {
    name: 'sponsored_product_targetings',
    path: 'sp/targets/list',
    method: 'POST',
    primaryKey: [['targetId']],
    responsePath: ['targetingClauses'],
    accept: 'application/vnd.spTargetingClause.v3+json',
    contentType: 'application/vnd.spTargetingClause.v3+json',
    pageMode: 'token',
    stateFilter: true,
  },
];

const AMAZON_ADS_REPORTS: AmazonAdsReportDefinition[] = [
  {
    streamName: 'sponsored_brands_v3_report_stream',
    adProduct: 'SPONSORED_BRANDS',
    reportTypeId: 'sbPurchasedProduct',
    groupBy: ['purchasedAsin'],
    columns: [
      'campaignBudgetCurrencyCode', 'campaignName', 'campaignId', 'adGroupName', 'adGroupId',
      'attributionType', 'purchasedAsin', 'productName', 'productCategory', 'sales14d',
      'orders14d', 'unitsSold14d', 'newToBrandSales14d', 'newToBrandPurchases14d',
      'newToBrandUnitsSold14d', 'newToBrandSalesPercentage14d', 'newToBrandPurchasesPercentage14d',
    ],
    primaryKey: [['adGroupId'], ['purchasedAsin']],
  },
  {
    streamName: 'sponsored_brands_campaigns_report_stream',
    adProduct: 'SPONSORED_BRANDS',
    reportTypeId: 'sbCampaigns',
    groupBy: ['campaign'],
    columns: [
      'campaignId', 'campaignName', 'campaignStatus', 'date', 'impressions', 'clicks', 'cost',
      'purchases', 'sales', 'unitsSold', 'newToBrandPurchases', 'newToBrandSales',
    ],
    primaryKey: [['campaignId']],
  },
  {
    streamName: 'sponsored_brands_adgroups_report_stream',
    adProduct: 'SPONSORED_BRANDS',
    reportTypeId: 'sbAdGroup',
    groupBy: ['adGroup'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'date', 'impressions',
      'clicks', 'cost', 'purchases', 'sales', 'unitsSold',
    ],
    primaryKey: [['campaignId'], ['adGroupId']],
  },
  {
    streamName: 'sponsored_brands_ads_report_stream',
    adProduct: 'SPONSORED_BRANDS',
    reportTypeId: 'sbAds',
    groupBy: ['ad'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'adId', 'date',
      'impressions', 'clicks', 'cost', 'purchases', 'sales', 'unitsSold',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['adId']],
  },
  {
    streamName: 'sponsored_display_campaigns_report_stream',
    adProduct: 'SPONSORED_DISPLAY',
    reportTypeId: 'sdCampaigns',
    groupBy: ['campaign'],
    columns: [
      'campaignId', 'campaignName', 'campaignStatus', 'date', 'impressions', 'clicks',
      'cost', 'purchases', 'sales', 'unitsSold',
    ],
    primaryKey: [['campaignId']],
  },
  {
    streamName: 'sponsored_display_adgroups_report_stream',
    adProduct: 'SPONSORED_DISPLAY',
    reportTypeId: 'sdAdGroup',
    groupBy: ['adGroup'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'date', 'impressions',
      'clicks', 'cost', 'purchases', 'sales', 'unitsSold',
    ],
    primaryKey: [['campaignId'], ['adGroupId']],
  },
  {
    streamName: 'sponsored_display_productads_report_stream',
    adProduct: 'SPONSORED_DISPLAY',
    reportTypeId: 'sdAdvertisedProduct',
    groupBy: ['ad'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'adId', 'advertisedAsin',
      'advertisedSku', 'date', 'impressions', 'clicks', 'cost', 'purchases', 'sales',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['adId'], ['advertisedAsin']],
  },
  {
    streamName: 'sponsored_display_targets_report_stream',
    adProduct: 'SPONSORED_DISPLAY',
    reportTypeId: 'sdTargeting',
    groupBy: ['targeting'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'targetId', 'targeting',
      'date', 'impressions', 'clicks', 'cost', 'purchases', 'sales',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['targetId']],
  },
  {
    streamName: 'sponsored_display_asins_report_stream',
    adProduct: 'SPONSORED_DISPLAY',
    reportTypeId: 'sdPurchasedProduct',
    groupBy: ['asin'],
    columns: [
      'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'advertisedAsin',
      'purchasedAsin', 'date', 'impressions', 'clicks', 'cost', 'purchases', 'sales',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['advertisedAsin'], ['purchasedAsin']],
  },
  {
    streamName: 'sponsored_products_campaigns_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spCampaigns',
    groupBy: ['campaign'],
    columns: [
      'date', 'campaignId', 'campaignName', 'campaignStatus', 'campaignBudgetAmount',
      'impressions', 'clicks', 'cost', 'purchases1d', 'purchases7d', 'purchases14d',
      'sales1d', 'sales7d', 'sales14d', 'unitsSoldClicks14d',
    ],
    primaryKey: [['campaignId']],
  },
  {
    streamName: 'sponsored_products_adgroups_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spAdGroup',
    groupBy: ['adGroup'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'impressions',
      'clicks', 'cost', 'purchases1d', 'purchases7d', 'purchases14d', 'sales1d',
      'sales7d', 'sales14d', 'unitsSoldClicks14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId']],
  },
  {
    streamName: 'sponsored_products_keywords_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spKeywords',
    groupBy: ['keyword'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'keywordId',
      'keyword', 'keywordType', 'matchType', 'impressions', 'clicks', 'cost',
      'purchases14d', 'sales14d', 'unitsSoldClicks14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['keywordId']],
  },
  {
    streamName: 'sponsored_products_targets_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spTargeting',
    groupBy: ['targeting'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'keywordId',
      'targetingId', 'keyword', 'targeting', 'matchType', 'impressions', 'clicks',
      'cost', 'purchases14d', 'sales14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['targetingId'], ['keywordId']],
  },
  {
    streamName: 'sponsored_products_search_terms_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spSearchTerm',
    groupBy: ['searchTerm'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'keywordId',
      'searchTerm', 'impressions', 'clicks', 'cost', 'purchases14d', 'sales14d',
      'unitsSoldClicks14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['keywordId'], ['searchTerm']],
  },
  {
    streamName: 'sponsored_products_productads_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spAdvertisedProduct',
    groupBy: ['advertiser'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'adId',
      'advertisedAsin', 'advertisedSku', 'impressions', 'clicks', 'cost',
      'purchases14d', 'sales14d', 'unitsSoldClicks14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['adId'], ['advertisedAsin']],
  },
  {
    streamName: 'sponsored_products_asins_keywords_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spPurchasedProduct',
    groupBy: ['asin'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'keywordId',
      'advertisedAsin', 'purchasedAsin', 'marketplace', 'purchases14d', 'sales14d',
      'unitsSold14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['keywordId'], ['advertisedAsin'], ['purchasedAsin']],
  },
  {
    streamName: 'sponsored_products_asins_targets_report_stream',
    adProduct: 'SPONSORED_PRODUCTS',
    reportTypeId: 'spPurchasedProduct',
    groupBy: ['asin'],
    columns: [
      'date', 'campaignId', 'campaignName', 'adGroupId', 'adGroupName', 'targetingId',
      'advertisedAsin', 'purchasedAsin', 'marketplace', 'purchases14d', 'sales14d',
      'unitsSold14d',
    ],
    primaryKey: [['campaignId'], ['adGroupId'], ['targetingId'], ['advertisedAsin'], ['purchasedAsin']],
  },
];

const AMAZON_ADS_ATTRIBUTION_STREAMS: AmazonAdsAttributionDefinition[] = [
  { name: 'attribution_report_products', reportType: 'PRODUCTS', primaryKey: [] },
  { name: 'attribution_report_performance_adgroup', reportType: 'PERFORMANCE', groupBy: 'ADGROUP', primaryKey: [] },
  { name: 'attribution_report_performance_campaign', reportType: 'PERFORMANCE', groupBy: 'CAMPAIGN', primaryKey: [] },
  { name: 'attribution_report_performance_creative', reportType: 'PERFORMANCE', groupBy: 'CREATIVE', primaryKey: [] },
];

const AMAZON_ADS_SPECIFICATION: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: AMAZON_ADS_DOCUMENTATION_URL,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['client_id', 'client_secret', 'refresh_token', 'region'],
    additionalProperties: false,
    properties: {
      client_id: { type: 'string', title: 'Client ID', minLength: 1 },
      client_secret: { type: 'string', title: 'Client Secret', minLength: 1, airbyte_secret: true },
      refresh_token: { type: 'string', title: 'Refresh Token', minLength: 1, airbyte_secret: true },
      region: { type: 'string', title: 'Region', enum: ['NA', 'EU', 'FE'], default: 'NA' },
      start_date: {
        type: 'string',
        title: 'Start Date',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'Initial date for report streams. Amazon Ads report history is available for a rolling 60-day window.',
      },
      end_date: {
        type: 'string',
        title: 'End Date',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'Optional inclusive end date for report streams.',
      },
      profiles: {
        type: 'array',
        title: 'Profile IDs',
        uniqueItems: true,
        items: { type: 'integer' },
        description: 'Optional Amazon Ads profile IDs. Profiles matching these IDs or selected marketplace IDs are included.',
      },
      marketplace_ids: { type: 'array', title: 'Marketplace IDs', uniqueItems: true, items: { type: 'string' } },
      look_back_window: {
        type: 'integer',
        title: 'Report Look Back Window',
        minimum: 0,
        maximum: 60,
        default: 3,
        description: 'Days to re-read on incremental report syncs to include late-arriving metrics.',
      },
      report_window_days: {
        type: 'integer',
        title: 'Report Request Window',
        minimum: 1,
        maximum: 60,
        default: 30,
        description: 'Maximum number of days requested in each asynchronous report job.',
      },
      state_filter: {
        type: 'array',
        title: 'Campaign State Filter',
        uniqueItems: true,
        items: { type: 'string', enum: ['enabled', 'paused', 'archived'] },
        default: ['enabled', 'paused', 'archived'],
      },
      report_timeout_minutes: {
        type: 'integer',
        title: 'Report Timeout',
        minimum: 1,
        maximum: 360,
        default: 180,
      },
    },
  },
};

export class AmazonAdsSource extends HttpApiSource {
  constructor(options: {
    client?: ConstructorParameters<typeof HttpApiSource>[0]['client'];
    onOAuthTokenUpdated?: (update: OAuth2TokenUpdate) => void | Promise<void>;
  } = {}) {
    const authenticator = new OAuth2Authenticator({
      tokenUrl: (configuration) => amazonAdsTokenUrl(configuration),
      clientIdField: 'client_id',
      clientSecretField: 'client_secret',
      refreshTokenField: 'refresh_token',
      clientAuthentication: 'request_body',
      refreshSkewMs: 60_000,
      ...(options.client === undefined ? {} : { client: options.client }),
      ...(options.onOAuthTokenUpdated === undefined
        ? {}
        : { onTokenRefreshed: options.onOAuthTokenUpdated }),
    });
    super({
      specification: AMAZON_ADS_SPECIFICATION,
      authenticator,
      ...(options.client === undefined ? {} : { client: options.client }),
      concurrencyLevel: 4,
      streams: () => createAmazonAdsStreams(authenticator),
    });
  }
}

function createAmazonAdsStreams(authenticator: HttpAuthenticator): HttpStream[] {
  const profileStream = new HttpStream({
    name: 'profiles',
    url: (context) => new URL(
      'v2/profiles?profileTypeFilter=seller,vendor&accessLevel=view',
      amazonAdsApiBaseUrl(context.config),
    ),
    jsonSchema: amazonAdsSchema(['profileId', 'countryCode', 'currencyCode', 'dailyBudget', 'timezone']),
    primaryKey: [['profileId']],
    requestHeaders: (context) => amazonAdsHeaders(context.config),
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
    parseResponse: (body, _response, context) => ({
      records: filterAmazonAdsProfiles(extractAmazonRows(body), context.config),
      paginationBody: body,
    }),
  });
  const entityStreams = AMAZON_ADS_ENTITY_STREAMS.map(createAmazonAdsEntityStream);
  const recommendationStreams = [
    createAmazonAdsRecommendationStream('sponsored_product_ad_group_bid_recommendations', authenticator, 'bids'),
    createAmazonAdsRecommendationStream('sponsored_product_ad_group_suggested_keywords', authenticator, 'keywords'),
  ];
  const attributionStreams = AMAZON_ADS_ATTRIBUTION_STREAMS
    .map((definition) => createAmazonAdsAttributionStream(definition, authenticator));
  const reportStreams = AMAZON_ADS_REPORTS.flatMap((definition) => (
    (['SUMMARY', 'DAILY'] as const).map((granularity) => (
      createAmazonAdsReportStream({
        ...definition,
        name: granularity === 'DAILY' ? definition.streamName + '_daily' : definition.streamName,
        granularity,
        cursorField: granularity === 'DAILY' ? 'date' : 'reportDate',
      }, authenticator)
    ))
  ));
  return [profileStream, ...entityStreams, ...recommendationStreams, ...attributionStreams, ...reportStreams];
}

function createAmazonAdsEntityStream(definition: AmazonAdsEntityDefinition): HttpStream {
  const pageMode = definition.pageMode ?? (definition.method === 'POST' ? 'token' : 'offset');
  return new HttpStream({
    name: definition.name,
    url: (context) => new URL(definition.path, amazonAdsApiBaseUrl(context.config)),
    jsonSchema: amazonAdsSchema(definition.primaryKey.flat()),
    primaryKey: definition.primaryKey,
    partitionProvider: amazonProfilePartitionProvider,
    statePartitioned: true,
    requestPartitioned: true,
    requestMethod: () => definition.method,
    requestHeaders: (context) => amazonAdsHeaders(
      context.config,
      profileIdFromPartition(context.streamPartition),
      definition.accept,
      definition.contentType,
    ),
    requestParams: (context) => definition.method === 'GET'
      ? amazonEntityQueryParameters(context, definition)
      : {},
    requestBody: (context) => definition.method === 'POST'
      ? amazonEntityRequestBody(context, definition)
      : undefined,
    parseResponse: (body) => ({
      records: extractAmazonRows(body, definition.responsePath),
      paginationBody: body,
    }),
    nextPageToken: (body, _response, context, records) => {
      if (pageMode === 'none') return undefined;
      const nextToken = isJsonObject(body) ? nonEmptyString(body.nextToken) : undefined;
      if (nextToken !== undefined) return { nextToken };
      if (pageMode === 'offset' && records.length >= AMAZON_PAGE_SIZE) {
        return { startIndex: (context.pageNumber + 1) * AMAZON_PAGE_SIZE };
      }
      return undefined;
    },
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
    maxPages: AMAZON_MAX_PAGES,
    checkpointInterval: 100,
  });
}

function createAmazonAdsReportStream(
  definition: AmazonAdsReportStreamDefinition,
  authenticator: HttpAuthenticator,
): HttpStream {
  return new HttpStream({
    name: definition.name,
    url: (context) => new URL('reporting/reports', amazonAdsApiBaseUrl(context.config)),
    jsonSchema: amazonAdsSchema(['profileId', definition.cursorField, ...definition.primaryKey.flat()]),
    primaryKey: [
      ['profileId'],
      [definition.cursorField],
      ...definition.primaryKey.flat().map((field) => [field]),
    ],
    cursorField: [definition.cursorField],
    sourceDefinedCursor: true,
    supportsIncremental: true,
    partitionProvider: (context) => amazonReportPartitionProvider(context, definition),
    statePartitioned: true,
    requestPartitioned: true,
    requestMethod: () => 'POST',
    requestHeaders: (context) => amazonAdsHeaders(
      context.config,
      profileIdFromPartition(context.streamPartition),
      'application/vnd.createasyncreportrequest.v3+json',
      'application/vnd.createasyncreportrequest.v3+json',
    ),
    customReadRecords: (context) => readAmazonAdsReport(context, definition, authenticator),
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
    checkpointInterval: 100,
    maxPages: AMAZON_MAX_PAGES,
  });
}

function createAmazonAdsAttributionStream(
  definition: AmazonAdsAttributionDefinition,
  authenticator: HttpAuthenticator,
): HttpStream {
  return new HttpStream({
    name: definition.name,
    url: (context) => new URL('attribution/report', amazonAdsApiBaseUrl(context.config)),
    jsonSchema: amazonAdsSchema(['profileId']),
    primaryKey: definition.primaryKey,
    partitionProvider: amazonProfilePartitionProvider,
    statePartitioned: true,
    requestPartitioned: true,
    requestMethod: () => 'POST',
    requestHeaders: (context) => amazonAdsHeaders(context.config, profileIdFromPartition(context.streamPartition)),
    customReadRecords: (context) => readAmazonAdsAttribution(context, definition, authenticator),
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
    maxPages: AMAZON_MAX_PAGES,
  });
}

function createAmazonAdsRecommendationStream(
  name: string,
  authenticator: HttpAuthenticator,
  kind: 'bids' | 'keywords',
): HttpStream {
  return new HttpStream({
    name,
    url: (context) => new URL(
      kind === 'bids' ? 'sp/targets/bid/recommendations' : 'sp/targets/keywords/recommendations',
      amazonAdsApiBaseUrl(context.config),
    ),
    jsonSchema: amazonAdsSchema(['profileId', 'adGroupId', 'campaignId']),
    primaryKey: [],
    partitionProvider: amazonProfilePartitionProvider,
    statePartitioned: true,
    requestPartitioned: true,
    requestMethod: () => 'POST',
    requestHeaders: (context) => amazonAdsHeaders(context.config, profileIdFromPartition(context.streamPartition)),
    customReadRecords: (context) => readAmazonAdsRecommendations(context, authenticator, kind),
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
  });
}

function amazonAdsSchema(fields: string[]): AirbyteJsonSchema {
  const properties: Record<string, JsonObject> = {};
  for (const field of new Set(fields)) setJsonProperty(properties, field, schemaFieldType(field));
  return { type: 'object', properties, additionalProperties: true };
}

function schemaFieldType(field: string): JsonObject {
  if (/^(date|reportDate|startDate|endDate)$/u.test(field)) {
    return { type: ['string', 'null'], format: 'date' };
  }
  if (/^(profileId|campaignId|adGroupId|adId|keywordId|targetId|targetingId|portfolioId|budgetRuleId)$/u.test(field)) {
    return { type: ['string', 'integer', 'null'] };
  }
  if (/^(impressions|clicks|purchases|unitsSold|orders|cost|sales|dailyBudget)$/iu.test(field)) {
    return { type: ['number', 'string', 'null'] };
  }
  return { type: ['string', 'number', 'boolean', 'object', 'array', 'null'] };
}

function amazonProfilePartitionProvider(
  context: HttpPartitionProviderContext,
): AsyncIterable<{ partition: JsonObject }> {
  return (async function* (): AsyncGenerator<{ partition: JsonObject }> {
    const profiles = await getAmazonAdsProfiles({
      client: context.client,
      ...(context.authenticator === undefined ? {} : { authenticator: context.authenticator }),
      config: context.config,
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    });
    for (const profile of profiles) {
      const profileId = profileIdFromRecord(profile);
      if (profileId !== undefined) yield { partition: { profileId } };
    }
  })();
}

async function* amazonReportPartitionProvider(
  context: HttpPartitionProviderContext,
  definition: AmazonAdsReportStreamDefinition,
): AsyncGenerator<{ partition: JsonObject; cursorSlice: JsonObject }> {
  const profiles = await getAmazonAdsProfiles({
    client: context.client,
    ...(context.authenticator === undefined ? {} : { authenticator: context.authenticator }),
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  });
  for (const profile of profiles) {
    context.signal?.throwIfAborted();
    const profileId = profileIdFromRecord(profile);
    if (profileId === undefined) continue;
    const partition = { profileId };
    const state = context.stateForPartition?.(partition) ?? context.initialState;
    for (const window of amazonReportWindows(definition, context.config, state, context.syncMode)) {
      yield { partition, cursorSlice: window };
    }
  }
}

function amazonReportWindows(
  definition: AmazonAdsReportStreamDefinition,
  config: JsonObject,
  state: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): JsonObject[] {
  const endDate = minDate(
    stringValue(config.end_date) ?? amazonYesterday(),
    amazonYesterday(),
  );
  const oldestDate = shiftDate(endDate, -(AMAZON_REPORT_RETENTION_DAYS - 1));
  const cursor = syncMode === 'incremental' ? stringValue(state[definition.cursorField]) : undefined;
  let startDate = maxDate(oldestDate, stringValue(config.start_date) ?? (cursor === undefined ? endDate : oldestDate));
  if (cursor !== undefined) {
    const lookback = nonNegativeInteger(config.look_back_window, 3);
    startDate = maxDate(startDate, shiftDate(normalizeAmazonDate(cursor), -lookback));
  }
  if (startDate > endDate) return [];
  const windowSize = Math.max(1, Math.min(
    AMAZON_REPORT_RETENTION_DAYS,
    integerValue(config.report_window_days, 30),
  ));
  const windows: JsonObject[] = [];
  for (let start = startDate; start <= endDate;) {
    const end = minDate(endDate, shiftDate(start, windowSize - 1));
    windows.push({ start_date: start, end_date: end });
    if (windows.length > AMAZON_REPORT_MAX_WINDOWS) {
      throw new ConfigurationError(
        'Amazon Ads report stream ' + definition.name + ' exceeded its report window limit',
      );
    }
    start = shiftDate(end, 1);
  }
  return windows;
}

async function getAmazonAdsProfiles(context: AmazonAdsCallContext): Promise<JsonObject[]> {
  let pending = AMAZON_ADS_PROFILE_CACHE.get(context.config);
  if (pending === undefined) {
    pending = loadAmazonAdsProfiles(context);
    AMAZON_ADS_PROFILE_CACHE.set(context.config, pending);
  }
  try {
    const profiles = await pending;
    return filterAmazonAdsProfiles(profiles, context.config);
  } catch (error) {
    AMAZON_ADS_PROFILE_CACHE.delete(context.config);
    throw error;
  }
}

const AMAZON_ADS_PROFILE_CACHE = new WeakMap<JsonObject, Promise<JsonObject[]>>();

async function loadAmazonAdsProfiles(context: AmazonAdsCallContext): Promise<JsonObject[]> {
  const result = await sendAmazonAdsRequest(
    context,
    'v2/profiles?profileTypeFilter=seller,vendor&accessLevel=view',
    { method: 'GET' },
  );
  if (result === undefined) return [];
  const body = await parseAmazonResponseBody(result.response);
  return extractAmazonRows(body);
}

function filterAmazonAdsProfiles(profiles: JsonObject[], config: JsonObject): JsonObject[] {
  const profileIds = stringArray(config.profiles);
  const marketplaceIds = stringArray(config.marketplace_ids);
  if (profileIds.length === 0 && marketplaceIds.length === 0) return profiles;
  return profiles.filter((profile) => {
    const profileId = profileIdFromRecord(profile);
    const marketplaceId = profileMarketplaceId(profile);
    return (profileId !== undefined && profileIds.includes(profileId))
      || (marketplaceId !== undefined && marketplaceIds.includes(marketplaceId));
  });
}

async function* readAmazonAdsReport(
  context: HttpCustomRetrieverContext,
  definition: AmazonAdsReportStreamDefinition,
  authenticator: HttpAuthenticator,
): AsyncGenerator<JsonObject> {
  if (context.client === undefined) {
    throw new ConfigurationError('Amazon Ads report stream ' + definition.name + ' needs an HTTP client');
  }
  const callContext: AmazonAdsCallContext = {
    client: context.client,
    authenticator: context.authenticator ?? authenticator,
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const profileId = profileIdFromPartition(context.streamSlice);
  const startDate = stringValue(context.streamSlice.start_date);
  const endDate = stringValue(context.streamSlice.end_date);
  if (profileId === undefined || startDate === undefined || endDate === undefined) return;

  const rows = await requestAndDownloadAmazonReport(callContext, profileId, definition, startDate, endDate);
  for (const row of rows) {
    context.signal?.throwIfAborted();
    yield {
      ...row,
      profileId,
      ...(definition.granularity === 'DAILY'
        ? { date: normalizeAmazonDate(stringValue(row.date) ?? startDate) }
        : { reportDate: endDate }),
    };
  }
}

async function requestAndDownloadAmazonReport(
  context: AmazonAdsCallContext,
  profileId: string,
  definition: AmazonAdsReportStreamDefinition,
  startDate: string,
  endDate: string,
): Promise<JsonObject[]> {
  const requestBody: JsonObject = {
    name: definition.name + ' ' + startDate + ' to ' + endDate,
    startDate,
    endDate,
    configuration: {
      adProduct: definition.adProduct,
      groupBy: definition.groupBy,
      columns: definition.columns,
      reportTypeId: definition.reportTypeId,
      filters: [],
      timeUnit: definition.granularity,
      format: 'GZIP_JSON',
    },
  };
  let reportId: string | undefined;
  for (let duplicateAttempt = 0; duplicateAttempt < 4 && reportId === undefined; duplicateAttempt += 1) {
    const created = await sendAmazonAdsRequest(context, 'reporting/reports', {
      method: 'POST',
      profileId,
      body: requestBody,
      headers: {
        'content-type': 'application/vnd.createasyncreportrequest.v3+json',
        accept: 'application/vnd.createasyncreportresponse.v3+json',
      },
      retryable: true,
      allowDuplicateReport: true,
    });
    if (created === undefined) continue;
    const body = await parseAmazonResponseBody(created.response);
    reportId = findReportId(body);
    if (reportId === undefined && created.response.status === 425) {
      await waitForAmazonAds(AMAZON_REPORT_POLL_INTERVAL_MS, context.signal);
    } else if (reportId === undefined) {
      throw new SyncError(
        'Amazon Ads did not return a report ID for ' + definition.name + '.',
        undefined,
        'transient_error',
      );
    }
  }
  if (reportId === undefined) {
    throw new SyncError(
      'Amazon Ads did not provide a report ID for ' + definition.name + ' after duplicate requests.',
      undefined,
      'transient_error',
    );
  }

  const timeoutMinutes = integerValue(context.config.report_timeout_minutes, 180);
  const maxPolls = Math.max(1, timeoutMinutes);
  let downloadUrl: string | undefined;
  for (let poll = 0; poll < maxPolls; poll += 1) {
    context.signal?.throwIfAborted();
    const result = await sendAmazonAdsRequest(context, 'reporting/reports/' + encodeURIComponent(reportId), {
      method: 'GET',
      profileId,
      ignoreNotFound: true,
    });
    if (result !== undefined) {
      const statusBody = await parseAmazonResponseBody(result.response);
      if (isJsonObject(statusBody)) {
        const status = stringValue(statusBody.status)?.toUpperCase();
        if (status === 'COMPLETED' || status === 'SUCCESS' || status === 'SUCCEEDED') {
          downloadUrl = nonEmptyString(statusBody.url)
            ?? nonEmptyString(statusBody.downloadUrl)
            ?? nonEmptyString(statusBody.location);
          if (downloadUrl === undefined) {
            throw new SyncError(
              'Amazon Ads completed report ' + reportId + ' without a download URL.',
              undefined,
              'transient_error',
            );
          }
          break;
        }
        if (status === 'FAILED' || status === 'CANCELLED' || status === 'FATAL') {
          const detail = stringValue(statusBody.statusDetails)
            ?? stringValue(statusBody.message)
            ?? 'Amazon Ads report generation failed';
          throw new SyncError(definition.name + ': ' + detail, undefined, 'transient_error');
        }
        if (status === 'PENDING' || status === 'PROCESSING' || status === 'IN_PROGRESS') {
          await waitForAmazonAds(AMAZON_REPORT_POLL_INTERVAL_MS, context.signal);
          continue;
        }
      }
    }
    await waitForAmazonAds(AMAZON_REPORT_POLL_INTERVAL_MS, context.signal);
  }
  if (downloadUrl === undefined) {
    throw new SyncError(
      'Amazon Ads report ' + reportId + ' exceeded the ' + timeoutMinutes + '-minute report timeout.',
      undefined,
      'transient_error',
    );
  }
  return downloadAmazonReport(context, downloadUrl);
}

async function downloadAmazonReport(context: AmazonAdsCallContext, url: string): Promise<JsonObject[]> {
  const response = await context.client.send(url, {
    method: 'GET',
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  }, {
    retryable: true,
    maxResponseBytes: null,
    errorHandler: AMAZON_ADS_HTTP_ERROR_HANDLER,
  });
  const bytes = Buffer.from(await response.arrayBuffer());
  let data = bytes;
  if (bytes.length >= 2 && bytes[0] === 0x1f && bytes[1] === 0x8b) {
    try {
      data = gunzipSync(bytes);
    } catch (error) {
      throw new SyncError('Amazon Ads returned a report that could not be decompressed.', { cause: error }, 'transient_error');
    }
  }
  const body = parseJsonResponse(decodeJsonBytes(data, 'Amazon Ads report'), 'Amazon Ads report', 'transient_error');
  return extractAmazonRows(body);
}

async function* readAmazonAdsAttribution(
  context: HttpCustomRetrieverContext,
  definition: AmazonAdsAttributionDefinition,
  authenticator: HttpAuthenticator,
): AsyncGenerator<JsonObject> {
  if (context.client === undefined) {
    throw new ConfigurationError('Amazon Ads attribution stream ' + definition.name + ' needs an HTTP client');
  }
  const callContext: AmazonAdsCallContext = {
    client: context.client,
    authenticator: context.authenticator ?? authenticator,
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const profileId = profileIdFromPartition(context.streamSlice);
  if (profileId === undefined) return;

  const endDate = minDate(stringValue(context.config.end_date) ?? amazonYesterday(), amazonYesterday());
  const retentionDays = definition.reportType === 'PRODUCTS' ? 90 : 395;
  const oldestDate = shiftDate(endDate, -(retentionDays - 1));
  const requestedStartDate = stringValue(context.config.start_date) ?? shiftDate(endDate, -2);
  const startDate = maxDate(requestedStartDate, oldestDate);
  if (startDate > endDate) return;

  for (const window of amazonDateWindows(startDate, endDate, 30)) {
    context.signal?.throwIfAborted();
    let cursorId = '';
    const seenCursorIds = new Set<string>([cursorId]);
    for (let page = 0; page < AMAZON_MAX_PAGES; page += 1) {
      context.signal?.throwIfAborted();
      const body: JsonObject = {
        reportType: definition.reportType,
        startDate: compactAmazonDate(window.start_date),
        endDate: compactAmazonDate(window.end_date),
        count: 5_000,
        cursorId,
        ...(definition.groupBy === undefined ? {} : { groupBy: definition.groupBy }),
      };
      const result = await sendAmazonAdsRequest(callContext, 'attribution/report', {
        method: 'POST',
        profileId,
        body,
        retryable: true,
        ignoreUnauthorized: true,
      });
      if (result === undefined) break;
      const responseBody = await parseAmazonResponseBody(result.response);
      for (const row of extractAmazonRows(responseBody)) {
        context.signal?.throwIfAborted();
        yield { ...row, profileId };
      }
      const nextCursorId = findAmazonCursorId(responseBody);
      if (nextCursorId === undefined) break;
      if (seenCursorIds.has(nextCursorId)) {
        throw new SyncError(
          'Amazon Ads attribution stream ' + definition.name + ' returned a repeated pagination cursor.',
          undefined,
          'transient_error',
        );
      }
      seenCursorIds.add(nextCursorId);
      cursorId = nextCursorId;
      if (page === AMAZON_MAX_PAGES - 1) {
        throw new SyncError(
          'Amazon Ads attribution stream ' + definition.name + ' exceeded its page limit.',
          undefined,
          'transient_error',
        );
      }
    }
  }
}

async function* readAmazonAdsRecommendations(
  context: HttpCustomRetrieverContext,
  authenticator: HttpAuthenticator,
  kind: 'bids' | 'keywords',
): AsyncGenerator<JsonObject> {
  if (context.client === undefined) {
    throw new ConfigurationError('Amazon Ads recommendation stream needs an HTTP client');
  }
  const callContext: AmazonAdsCallContext = {
    client: context.client,
    authenticator: context.authenticator ?? authenticator,
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const profileId = profileIdFromPartition(context.streamSlice);
  if (profileId === undefined) return;

  const adGroupDefinition = AMAZON_ADS_ENTITY_STREAMS.find((definition) => (
    definition.name === 'sponsored_product_ad_groups'
  ));
  if (adGroupDefinition === undefined) return;
  for await (const adGroup of readAmazonAdsEntityRecords(callContext, profileId, adGroupDefinition)) {
    context.signal?.throwIfAborted();
    const adGroupId = recordId(adGroup, 'adGroupId');
    if (adGroupId === undefined) continue;
    const campaignId = recordId(adGroup, 'campaignId');
    const result = await sendAmazonAdsRequest(
      callContext,
      kind === 'bids' ? 'sp/targets/bid/recommendations' : 'sp/targets/keywords/recommendations',
      {
        method: 'POST',
        profileId,
        body: { adGroupId, ...(kind === 'keywords' ? { maxResults: AMAZON_PAGE_SIZE } : {}) },
        retryable: true,
        ignoreStatusCodes: [400, 403, 404, 422],
      },
    );
    if (result === undefined) continue;
    const responseBody = await parseAmazonResponseBody(result.response);
    for (const recommendation of extractAmazonRows(responseBody)) {
      context.signal?.throwIfAborted();
      yield {
        ...recommendation,
        profileId,
        adGroupId,
        ...(campaignId === undefined ? {} : { campaignId }),
      };
    }
  }
}

async function* readAmazonAdsEntityRecords(
  context: AmazonAdsCallContext,
  profileId: string,
  definition: AmazonAdsEntityDefinition,
): AsyncGenerator<JsonObject> {
  const pageMode = definition.pageMode ?? (definition.method === 'POST' ? 'token' : 'offset');
  let nextPageToken: JsonObject | undefined;
  for (let pageNumber = 0; pageNumber < AMAZON_MAX_PAGES; pageNumber += 1) {
    context.signal?.throwIfAborted();
    const requestContext: HttpRequestContext = {
      config: context.config,
      streamState: {},
      pageNumber,
      streamPartition: { profileId },
      ...(nextPageToken === undefined ? {} : { nextPageToken }),
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    };
    const result = await sendAmazonAdsRequest(context, definition.path, {
      method: definition.method,
      profileId,
      headers: amazonAdsHeaders(context.config, profileId, definition.accept, definition.contentType),
      ...(definition.method === 'POST' ? { body: amazonEntityRequestBody(requestContext, definition) } : {}),
    });
    if (result === undefined) return;
    const body = await parseAmazonResponseBody(result.response);
    const records = extractAmazonRows(body, definition.responsePath);
    for (const record of records) yield record;

    const token = findAmazonNextToken(body);
    if (token !== undefined) {
      nextPageToken = { nextToken: token };
      continue;
    }
    if (pageMode === 'offset' && records.length >= AMAZON_PAGE_SIZE) {
      nextPageToken = { startIndex: (pageNumber + 1) * AMAZON_PAGE_SIZE };
      continue;
    }
    return;
  }
  throw new SyncError(
    'Amazon Ads entity stream ' + definition.name + ' exceeded its page limit.',
    undefined,
    'transient_error',
  );
}

const AMAZON_ADS_HTTP_ERROR_HANDLER: HttpResponseErrorHandler = createAmazonAdsErrorHandler({});

function createAmazonAdsErrorHandler(options: AmazonAdsRequestOptions): HttpResponseErrorHandler {
  return {
    maxRetries: AMAZON_RETRY_COUNT,
    maxTimeMs: AMAZON_RETRY_LIMIT_MS,
    resolve: async ({ response, error, attempt }) => {
      if (response === undefined) {
        return {
          action: 'RETRY',
          message: error instanceof Error ? error.message : 'Amazon Ads request failed.',
        };
      }
      const status = response.status;
      if (options.allowDuplicateReport === true && status === 425) return { action: 'SUCCESS' };
      if (options.ignoreNotFound === true && status === 404) return { action: 'IGNORE' };
      if (options.ignoreStatusCodes?.includes(status) === true) return { action: 'IGNORE' };
      if (options.ignoreUnauthorized === true) {
        if (status === 401) return { action: 'IGNORE' };
        if (status === 403) {
          const message = (await readErrorResponseBody(response.clone())).toLowerCase();
          if (message.includes('not authorized to use amazon attribution')
            || message.includes('not authorized to access amazon attribution')) {
            return { action: 'IGNORE' };
          }
        }
      }
      if (status === 401) return { action: 'REFRESH_TOKEN_THEN_RETRY' };
      if (status === 429) return { action: 'RATE_LIMITED' };
      if (status >= 500) {
        return {
          action: 'RETRY',
          ...(attempt >= AMAZON_RETRY_COUNT ? { failureType: 'transient_error' as const } : {}),
        };
      }
      return {
        action: 'FAIL',
        message: 'Amazon Ads returned HTTP ' + status + (response.statusText ? ' ' + response.statusText : ''),
        failureType: status >= 400 && status < 500 ? 'config_error' : 'transient_error',
      };
    },
  };
}

async function sendAmazonAdsRequest(
  context: AmazonAdsCallContext,
  path: string,
  options: AmazonAdsRequestOptions = {},
): Promise<{ response: Response; ignored: boolean } | undefined> {
  const url = /^https?:\/\//iu.test(path)
    ? new URL(path)
    : new URL(path.replace(/^\//u, ''), amazonAdsApiBaseUrl(context.config));
  const method = options.method ?? 'GET';
  const headers = new Headers(options.headers);
  if (options.body !== undefined && !headers.has('content-type')) headers.set('content-type', 'application/json');
  headers.set('Amazon-Advertising-API-ClientId', requiredConfigString(context.config, 'client_id'));
  if (options.profileId !== undefined) headers.set('Amazon-Advertising-API-Scope', options.profileId);
  const init: RequestInit = {
    method,
    headers,
    ...(options.body === undefined ? {} : { body: JSON.stringify(options.body) }),
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const authContext: HttpRequestContext = {
    config: context.config,
    streamState: {},
    pageNumber: 0,
    ...(options.profileId === undefined ? {} : { streamPartition: { profileId: options.profileId } }),
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const errorHandler = options === undefined
    ? AMAZON_ADS_HTTP_ERROR_HANDLER
    : createAmazonAdsErrorHandler(options);
  const result = await context.client.sendWithResult(url, init, {
    retryable: options.retryable ?? method === 'GET',
    errorHandler,
    context: authContext,
    prepareAttempt: async (input, original, attempt) => {
      const requestInit = { ...original, headers: new Headers(original.headers) };
      const prepared = await context.authenticator?.prepareAttempt?.(
        input,
        requestInit,
        context.config,
        { ...authContext, pageNumber: attempt },
      );
      const preparedInit = prepared ?? requestInit;
      const preparedHeaders = new Headers(preparedInit.headers);
      if (prepared === undefined) await context.authenticator?.apply(preparedHeaders, context.config);
      preparedHeaders.set('Amazon-Advertising-API-ClientId', requiredConfigString(context.config, 'client_id'));
      if (options.profileId !== undefined) preparedHeaders.set('Amazon-Advertising-API-Scope', options.profileId);
      return { ...preparedInit, headers: preparedHeaders };
    },
    ...(context.authenticator?.refreshAfterRejection === undefined ? {} : {
      refreshAuthentication: (_input, request) => (
        context.authenticator!.refreshAfterRejection!(context.config, request.headers)
      ),
    }),
  });
  return result.ignored ? undefined : result;
}

function amazonAdsHeaders(
  config: JsonObject,
  profileId?: string,
  accept?: string,
  contentType?: string,
): Headers {
  const headers = new Headers();
  headers.set('Amazon-Advertising-API-ClientId', requiredConfigString(config, 'client_id'));
  if (profileId !== undefined) headers.set('Amazon-Advertising-API-Scope', profileId);
  if (accept !== undefined) headers.set('accept', accept);
  if (contentType !== undefined) headers.set('content-type', contentType);
  return headers;
}

function amazonEntityQueryParameters(
  context: HttpRequestContext,
  definition: AmazonAdsEntityDefinition,
): Record<string, string | number | boolean | string[]> {
  const parameters: Record<string, string | number | boolean | string[]> = { count: AMAZON_PAGE_SIZE };
  const startIndex = integerValue(context.nextPageToken?.startIndex, context.pageNumber * AMAZON_PAGE_SIZE);
  if ((definition.pageMode ?? 'offset') === 'offset') parameters.startIndex = startIndex;
  if (definition.stateFilter === true) {
    const states = stringArray(context.config.state_filter);
    if (states.length > 0) parameters.stateFilter = states;
  }
  return parameters;
}

function amazonEntityRequestBody(
  context: HttpRequestContext,
  definition: AmazonAdsEntityDefinition,
): JsonObject {
  const body: JsonObject = { maxResults: AMAZON_PAGE_SIZE };
  const nextToken = nonEmptyString(context.nextPageToken?.nextToken);
  if (nextToken !== undefined) body.nextToken = nextToken;
  if (definition.stateFilter === true) {
    const states = stringArray(context.config.state_filter).map((state) => state.toUpperCase());
    if (states.length > 0) body.stateFilter = states;
  }
  return body;
}

function profileIdFromRecord(record: JsonObject): string | undefined {
  return recordId(record, 'profileId');
}

function profileIdFromPartition(partition: JsonObject | undefined): string | undefined {
  return partition === undefined ? undefined : recordId(partition, 'profileId');
}

function profileMarketplaceId(profile: JsonObject): string | undefined {
  return recordId(profile, 'marketplaceId') ?? recordId(profile, 'marketplace');
}

function recordId(record: JsonObject, field: string): string | undefined {
  const value = Object.hasOwn(record, field) ? record[field] : undefined;
  if (typeof value === 'string' && value.trim().length > 0) return value.trim();
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  return undefined;
}

function extractAmazonRows(body: unknown, responsePath?: string[]): JsonObject[] {
  let value = body;
  if (responsePath !== undefined) {
    for (const part of responsePath) {
      if (!isJsonObject(value) || !Object.hasOwn(value, part)) return [];
      value = value[part];
    }
  }
  if (Array.isArray(value)) return value.filter(isJsonObject);
  if (!isJsonObject(value)) return [];
  const rowKeys = [
    'records', 'results', 'data', 'items', 'profiles', 'portfolios', 'campaigns', 'adGroups',
    'ads', 'keywords', 'negativeKeywords', 'campaignNegativeKeywords', 'productAds',
    'targetingClauses', 'budgetRulesForAdvertiserResponse', 'recommendations', 'bidRecommendations',
    'keywordRecommendations', 'reports', 'rows',
  ];
  for (const key of rowKeys) {
    const child = Object.hasOwn(value, key) ? value[key] : undefined;
    if (Array.isArray(child)) return child.filter(isJsonObject);
    if (isJsonObject(child)) {
      const rows = extractAmazonRows(child);
      if (rows.length > 0) return rows;
    }
  }
  return [value];
}

function findAmazonNextToken(body: unknown): string | undefined {
  if (!isJsonObject(body)) return undefined;
  const direct = nonEmptyString(Object.hasOwn(body, 'nextToken') ? body.nextToken : undefined)
    ?? nonEmptyString(Object.hasOwn(body, 'paginationToken') ? body.paginationToken : undefined);
  if (direct !== undefined) return direct;
  for (const key of ['pagination', 'metadata', 'data']) {
    const nested = Object.hasOwn(body, key) ? body[key] : undefined;
    if (isJsonObject(nested)) {
      const token = nonEmptyString(Object.hasOwn(nested, 'nextToken') ? nested.nextToken : undefined)
        ?? nonEmptyString(Object.hasOwn(nested, 'paginationToken') ? nested.paginationToken : undefined);
      if (token !== undefined) return token;
    }
  }
  return undefined;
}

function findAmazonCursorId(body: unknown): string | undefined {
  if (!isJsonObject(body)) return undefined;
  const direct = nonEmptyString(Object.hasOwn(body, 'cursorId') ? body.cursorId : undefined);
  if (direct !== undefined) return direct;
  for (const key of ['pagination', 'metadata', 'data']) {
    const nested = Object.hasOwn(body, key) ? body[key] : undefined;
    if (isJsonObject(nested)) {
      const cursor = nonEmptyString(Object.hasOwn(nested, 'cursorId') ? nested.cursorId : undefined);
      if (cursor !== undefined) return cursor;
    }
  }
  return undefined;
}

function findReportId(body: unknown): string | undefined {
  if (!isJsonObject(body)) return undefined;
  const direct = nonEmptyString(body.reportId) ?? nonEmptyString(body.report_id);
  if (direct !== undefined) return direct;
  for (const value of Object.values(body)) {
    if (isJsonObject(value)) {
      const nested = findReportId(value);
      if (nested !== undefined) return nested;
    }
  }
  return undefined;
}

async function parseAmazonResponseBody(response: Response): Promise<unknown> {
  const text = response.ok ? await readJsonText(response, 'Amazon Ads') : await readErrorResponseBody(response);
  if (text.trim().length === 0) return {};
  if (response.ok) return parseJsonResponse(text, 'Amazon Ads', 'transient_error');
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw new SyncError('Amazon Ads returned a response that was not valid JSON.', { cause: error }, 'transient_error');
  }
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : undefined;
}

function stringValue(value: unknown): string | undefined {
  if (typeof value === 'string') return value;
  return typeof value === 'number' && Number.isFinite(value) ? String(value) : undefined;
}

function stringArray(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((item) => {
    const string = stringValue(item);
    return string === undefined || string.trim().length === 0 ? [] : [string.trim()];
  });
}

function requiredConfigString(config: JsonObject, field: string): string {
  const value = nonEmptyString(config[field]);
  if (value === undefined) throw new ConfigurationError('Amazon Ads configuration field ' + field + ' is required');
  return value;
}

function integerValue(value: unknown, fallback: number): number {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (typeof value === 'string' && /^-?[0-9]+$/u.test(value.trim())) {
    const parsed = Number(value);
    if (Number.isSafeInteger(parsed)) return parsed;
  }
  return fallback;
}

function nonNegativeInteger(value: unknown, fallback: number): number {
  return Math.max(0, integerValue(value, fallback));
}

function amazonAdsApiBaseUrl(config: JsonObject): URL {
  const region = stringValue(config.region)?.toUpperCase() as AmazonAdsRegion | undefined;
  const baseUrl = region === 'EU'
    ? 'https://advertising-api-eu.amazon.com/'
    : region === 'FE'
      ? 'https://advertising-api-fe.amazon.com/'
      : 'https://advertising-api.amazon.com/';
  return new URL(baseUrl);
}

function amazonAdsTokenUrl(config: JsonObject): URL {
  const region = stringValue(config.region)?.toUpperCase() as AmazonAdsRegion | undefined;
  return new URL(region === 'EU'
    ? 'https://api.amazon.co.uk/auth/o2/token'
    : region === 'FE'
      ? 'https://api.amazon.co.jp/auth/o2/token'
      : 'https://api.amazon.com/auth/o2/token');
}

function amazonYesterday(): string {
  return shiftDate(new Date().toISOString().slice(0, 10), -1);
}

function normalizeAmazonDate(value: string): string {
  if (/^[0-9]{8}$/u.test(value)) return value.slice(0, 4) + '-' + value.slice(4, 6) + '-' + value.slice(6, 8);
  return value.slice(0, 10);
}

function compactAmazonDate(value: unknown): string {
  const date = stringValue(value);
  return date === undefined ? '' : normalizeAmazonDate(date).replace(/-/gu, '');
}

function shiftDate(date: string, amount: number): string {
  const timestamp = Date.parse(date + 'T00:00:00.000Z');
  if (!Number.isFinite(timestamp)) throw new ConfigurationError('Amazon Ads date must use YYYY-MM-DD format');
  return new Date(timestamp + amount * 86_400_000).toISOString().slice(0, 10);
}

function minDate(left: string, right: string): string {
  return left <= right ? left : right;
}

function maxDate(left: string, right: string): string {
  return left >= right ? left : right;
}

function amazonDateWindows(startDate: string, endDate: string, windowDays: number): JsonObject[] {
  const windows: JsonObject[] = [];
  for (let start = startDate; start <= endDate;) {
    const end = minDate(endDate, shiftDate(start, windowDays - 1));
    windows.push({ start_date: start, end_date: end });
    start = shiftDate(end, 1);
  }
  return windows;
}

function waitForAmazonAds(durationMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted === true) return Promise.reject(signal.reason);
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, durationMs);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
