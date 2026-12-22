import { gunzipSync } from 'node:zlib';
import { isDeepStrictEqual } from 'node:util';
import { XMLParser, XMLValidator } from 'fast-xml-parser';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { parseJsonResponse, readJsonText } from './json-response.js';
import { readErrorResponseBody } from './error-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import {
  HttpClient,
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
  OAuth2TokenUpdate,
} from './http.js';
import { CsvRowParser } from './csv-file.js';

const AMAZON_SP_DOCUMENTATION_URL = 'https://docs.airbyte.com/integrations/sources/amazon-seller-partner';
const AMAZON_SP_MAX_PAGES = 10_000;
const AMAZON_SP_PAGE_SIZE = 100;
const AMAZON_SP_REPORT_TIMEOUT_MINUTES = 180;
const AMAZON_SP_REPORT_POLL_INTERVAL_MS = 5_000;
const AMAZON_SP_RETRY_COUNT = 5;
const AMAZON_SP_RETRY_TIME_MS = 15 * 60 * 1_000;

type AmazonSpAccountType = 'seller' | 'vendor';
type AmazonSpRegion = 'NA' | 'EU' | 'FE';

interface AmazonSpStreamDefinition {
  name: string;
  kind: 'entity' | 'report' | 'settlement';
  accountType?: AmazonSpAccountType | 'both';
  path?: string;
  primaryKey?: string[][];
  cursorField?: string;
  reportType?: string;
  reportOptions?: JsonObject;
  dateRange?: boolean;
  maxWindowDays?: number;
  datePeriod?: 'DAY' | 'WEEK' | 'MONTH';
  responsePath?: string[];
}

interface AmazonSpCallContext {
  client: NonNullable<HttpCustomRetrieverContext['client']>;
  authenticator?: HttpAuthenticator;
  config: JsonObject;
  signal?: AbortSignal;
}

const AMAZON_SP_ENTITY_STREAMS: AmazonSpStreamDefinition[] = [
  { name: 'Orders', kind: 'entity', accountType: 'seller', path: 'orders/v0/orders', primaryKey: [['AmazonOrderId']], cursorField: 'LastUpdateDate' },
  { name: 'OrderItems', kind: 'entity', accountType: 'seller', path: 'orders/v0/orders', primaryKey: [['OrderItemId']], cursorField: 'LastUpdateDate' },
  { name: 'ListFinancialEventGroups', kind: 'entity', accountType: 'seller', path: 'finances/v0/financialEventGroups', primaryKey: [['FinancialEventGroupId']], cursorField: 'FinancialEventGroupStart' },
  { name: 'ListFinancialEvents', kind: 'entity', accountType: 'seller', path: 'finances/v0/financialEvents', cursorField: 'PostedBefore' },
  { name: 'FbaInboundShipments', kind: 'entity', accountType: 'seller', path: 'fba/inbound/v0/shipments', primaryKey: [['ShipmentId']] },
  { name: 'FbaInboundShipmentItems', kind: 'entity', accountType: 'seller', path: 'fba/inbound/v0/shipments', primaryKey: [['ShipmentId'], ['SellerSKU']] },
  { name: 'VendorOrders', kind: 'entity', accountType: 'vendor', path: 'vendor/orders/v1/purchaseOrders', primaryKey: [['purchaseOrderNumber']], cursorField: 'changedBefore' },
  { name: 'VendorOrdersStatus', kind: 'entity', accountType: 'vendor', path: 'vendor/orders/v1/purchaseOrdersStatus', primaryKey: [['purchaseOrderNumber']], cursorField: 'createdBefore' },
  { name: 'VendorDirectFulfillmentShipping', kind: 'entity', accountType: 'vendor', path: 'vendor/directFulfillment/shipping/v1/shippingLabels', primaryKey: [['purchaseOrderNumber']], cursorField: 'createdBefore' },
];

const AMAZON_SP_REPORT_STREAMS: AmazonSpStreamDefinition[] = [
  amazonSpReport('GET_MERCHANT_LISTINGS_DATA', 'GET_MERCHANT_LISTINGS_DATA', 'both', {}, false, 90, undefined, 'dataEndTime', undefined, [['listing-id']]),
  amazonSpReport('GET_MERCHANT_LISTINGS_ALL_DATA', 'GET_MERCHANT_LISTINGS_ALL_DATA', 'both', {}, false, 90, undefined, 'dataEndTime', undefined, [['listing-id']]),
  amazonSpReport('GET_XML_BROWSE_TREE_DATA', 'GET_XML_BROWSE_TREE_DATA', 'both', {}, false, 90, undefined, 'dataEndTime', undefined, [['browseNodeId']]),
  amazonSpReport('GET_MERCHANT_CANCELLED_LISTINGS_DATA', 'GET_MERCHANT_CANCELLED_LISTINGS_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_AFN_INVENTORY_DATA', 'GET_AFN_INVENTORY_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_AMAZON_FULFILLED_SHIPMENTS_DATA_GENERAL', 'GET_AMAZON_FULFILLED_SHIPMENTS_DATA_GENERAL', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_ESTIMATED_FBA_FEES_TXT_DATA', 'GET_FBA_ESTIMATED_FBA_FEES_TXT_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_MYI_UNSUPPRESSED_INVENTORY_DATA', 'GET_FBA_MYI_UNSUPPRESSED_INVENTORY_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_INVENTORY_PLANNING_DATA', 'GET_FBA_INVENTORY_PLANNING_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_AFN_INVENTORY_DATA_BY_COUNTRY', 'GET_AFN_INVENTORY_DATA_BY_COUNTRY', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_FULFILLMENT_CUSTOMER_SHIPMENT_PROMOTION_DATA', 'GET_FBA_FULFILLMENT_CUSTOMER_SHIPMENT_PROMOTION_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_REIMBURSEMENTS_DATA', 'GET_FBA_REIMBURSEMENTS_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_FULFILLMENT_REMOVAL_ORDER_DETAIL_DATA', 'GET_FBA_FULFILLMENT_REMOVAL_ORDER_DETAIL_DATA', 'both', {}, true, 30, undefined, 'last-updated-date'),
  amazonSpReport('GET_FBA_FULFILLMENT_REMOVAL_SHIPMENT_DETAIL_DATA', 'GET_FBA_FULFILLMENT_REMOVAL_SHIPMENT_DETAIL_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_FULFILLMENT_CUSTOMER_SHIPMENT_REPLACEMENT_DATA', 'GET_FBA_FULFILLMENT_CUSTOMER_SHIPMENT_REPLACEMENT_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_FULFILLMENT_CUSTOMER_RETURNS_DATA', 'GET_FBA_FULFILLMENT_CUSTOMER_RETURNS_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_FBA_STORAGE_FEE_CHARGES_DATA', 'GET_FBA_STORAGE_FEE_CHARGES_DATA', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_STRANDED_INVENTORY_UI_DATA', 'GET_STRANDED_INVENTORY_UI_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_FLAT_FILE_ARCHIVED_ORDERS_DATA_BY_ORDER_DATE', 'GET_FLAT_FILE_ARCHIVED_ORDERS_DATA_BY_ORDER_DATE', 'both', {}, true, 30, undefined, 'last-updated-date'),
  amazonSpReport('GET_SELLER_FEEDBACK_DATA', 'GET_SELLER_FEEDBACK_DATA', 'both', {}, false, 90, undefined, 'date'),
  amazonSpReport('GET_FLAT_FILE_ALL_ORDERS_DATA_BY_LAST_UPDATE_GENERAL', 'GET_FLAT_FILE_ALL_ORDERS_DATA_BY_LAST_UPDATE_GENERAL', 'both', {}, true, 30, undefined, 'last-updated-date'),
  amazonSpReport('GET_FLAT_FILE_ALL_ORDERS_DATA_BY_ORDER_DATE_GENERAL', 'GET_FLAT_FILE_ALL_ORDERS_DATA_BY_ORDER_DATE_GENERAL', 'both', {}, true, 30, undefined, 'last-updated-date'),
  amazonSpReport('GET_FLAT_FILE_RETURNS_DATA_BY_RETURN_DATE', 'GET_FLAT_FILE_RETURNS_DATA_BY_RETURN_DATE', 'both', {}, true, 60, undefined, 'dataEndTime'),
  { name: 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2', kind: 'settlement', accountType: 'seller', cursorField: 'dataEndTime' },
  amazonSpReport('GET_MERCHANT_LISTINGS_INACTIVE_DATA', 'GET_MERCHANT_LISTINGS_INACTIVE_DATA', 'both', {}, false, 90, undefined, 'dataEndTime', undefined, [['listing-id']]),
  amazonSpReport('GET_LEDGER_DETAIL_VIEW_DATA', 'GET_LEDGER_DETAIL_VIEW_DATA', 'both', {}, true, 30, undefined, 'Date'),
  amazonSpReport('GET_LEDGER_SUMMARY_VIEW_DATA', 'GET_LEDGER_SUMMARY_VIEW_DATA', 'both', {}, true, 30, undefined, 'Date'),
  amazonSpReport('GET_FLAT_FILE_OPEN_LISTINGS_DATA', 'GET_FLAT_FILE_OPEN_LISTINGS_DATA', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_MERCHANT_LISTINGS_DATA_BACK_COMPAT', 'GET_MERCHANT_LISTINGS_DATA_BACK_COMPAT', 'both', {}, false, 90, undefined, 'dataEndTime', undefined, [['listing-id']]),
  amazonSpReport('GET_SALES_AND_TRAFFIC_REPORT_BY_DATE', 'GET_SALES_AND_TRAFFIC_REPORT', 'both', {}, true, 1, 'DAY', 'queryEndDate', ['salesAndTrafficByDate']),
  amazonSpReport('GET_RESTOCK_INVENTORY_RECOMMENDATIONS_REPORT', 'GET_RESTOCK_INVENTORY_RECOMMENDATIONS_REPORT', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_ORDER_REPORT_DATA_SHIPPING', 'GET_ORDER_REPORT_DATA_SHIPPING', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_MERCHANTS_LISTINGS_FYP_REPORT', 'GET_MERCHANTS_LISTINGS_FYP_REPORT', 'both', {}, false, 90, undefined, 'dataEndTime'),
  amazonSpReport('GET_FLAT_FILE_ACTIONABLE_ORDER_DATA_SHIPPING', 'GET_FLAT_FILE_ACTIONABLE_ORDER_DATA_SHIPPING', 'both', {}, true, 30, undefined, 'dataEndTime'),
  amazonSpReport('GET_VENDOR_FORECASTING_FRESH_REPORT', 'GET_VENDOR_FORECASTING_REPORT', 'vendor', { sellingProgram: 'FRESH' }, false, 90, undefined, undefined, ['forecastByAsin']),
  amazonSpReport('GET_VENDOR_FORECASTING_RETAIL_REPORT', 'GET_VENDOR_FORECASTING_REPORT', 'vendor', { sellingProgram: 'RETAIL' }, false, 90, undefined, undefined, ['forecastByAsin']),
  amazonSpReport('GET_BRAND_ANALYTICS_SEARCH_TERMS_REPORT', 'GET_BRAND_ANALYTICS_SEARCH_TERMS_REPORT', 'both', { reportPeriod: 'WEEK' }, false, 90, 'WEEK', undefined, ['dataByDepartmentAndSearchTerm']),
  amazonSpReport('GET_BRAND_ANALYTICS_MARKET_BASKET_REPORT', 'GET_BRAND_ANALYTICS_MARKET_BASKET_REPORT', 'both', { reportPeriod: 'WEEK' }, false, 90, 'WEEK'),
  amazonSpReport('GET_BRAND_ANALYTICS_REPEAT_PURCHASE_REPORT', 'GET_BRAND_ANALYTICS_REPEAT_PURCHASE_REPORT', 'both', { reportPeriod: 'WEEK' }, false, 90, 'WEEK'),
  amazonSpReport('GET_BRAND_ANALYTICS_ALTERNATE_PURCHASE_REPORT', 'GET_BRAND_ANALYTICS_ALTERNATE_PURCHASE_REPORT', 'both', { reportPeriod: 'WEEK' }, false, 90, 'WEEK'),
  amazonSpReport('GET_BRAND_ANALYTICS_ITEM_COMPARISON_REPORT', 'GET_BRAND_ANALYTICS_ITEM_COMPARISON_REPORT', 'both', { reportPeriod: 'WEEK' }, false, 90, 'WEEK'),
  amazonSpReport('GET_SALES_AND_TRAFFIC_REPORT', 'GET_SALES_AND_TRAFFIC_REPORT', 'both', {}, true, 1, 'DAY', 'queryEndDate', ['salesAndTrafficByAsin']),
  amazonSpReport('GET_SALES_AND_TRAFFIC_REPORT_BY_MONTH', 'GET_SALES_AND_TRAFFIC_REPORT', 'both', { dateGranularity: 'MONTH' }, true, 31, 'MONTH', 'queryEndDate', ['salesAndTrafficByAsin']),
  amazonSpReport('GET_VENDOR_SALES_REPORT', 'GET_VENDOR_SALES_REPORT', 'vendor', {}, true, 1, 'DAY', 'endDate', ['salesByAsin']),
  amazonSpReport('GET_VENDOR_INVENTORY_REPORT', 'GET_VENDOR_INVENTORY_REPORT', 'vendor', {}, true, 1, 'DAY', 'endDate', ['inventoryByAsin']),
  amazonSpReport('GET_VENDOR_TRAFFIC_REPORT', 'GET_VENDOR_TRAFFIC_REPORT', 'vendor', {}, true, 1, 'DAY', 'endDate', ['trafficByAsin']),
  amazonSpReport('GET_VENDOR_NET_PURE_PRODUCT_MARGIN_REPORT', 'GET_VENDOR_NET_PURE_PRODUCT_MARGIN_REPORT', 'vendor', {}, true, 1, 'DAY', 'endDate', ['netPureProductMarginByAsin']),
  amazonSpReport('GET_VENDOR_REAL_TIME_INVENTORY_REPORT', 'GET_VENDOR_REAL_TIME_INVENTORY_REPORT', 'vendor', {}, true, 1, 'DAY', 'endTime', ['reportData']),
  amazonSpReport('GET_XML_ALL_ORDERS_DATA_BY_ORDER_DATE_GENERAL', 'GET_XML_ALL_ORDERS_DATA_BY_ORDER_DATE_GENERAL', 'both', {}, true, 30, undefined, 'LastUpdatedDate', undefined, [['AmazonOrderID']]),
];

const AMAZON_SP_SPECIFICATION: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: AMAZON_SP_DOCUMENTATION_URL,
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['aws_environment', 'region', 'account_type', 'lwa_app_id', 'lwa_client_secret', 'refresh_token'],
    additionalProperties: true,
    properties: {
      auth_type: { type: 'string', title: 'Auth Type', const: 'oauth2.0' },
      aws_environment: { type: 'string', title: 'AWS Environment', enum: ['PRODUCTION', 'SANDBOX'], default: 'PRODUCTION' },
      region: {
        type: 'string',
        title: 'AWS Region',
        enum: ['AE', 'AU', 'BE', 'BR', 'CA', 'DE', 'EG', 'ES', 'FR', 'GB', 'IE', 'IN', 'IT', 'JP', 'MX', 'NL', 'PL', 'SA', 'SE', 'SG', 'TR', 'UK', 'US'],
        default: 'US',
      },
      account_type: { type: 'string', title: 'AWS Seller Partner Account Type', enum: ['Seller', 'Vendor'], default: 'Seller' },
      app_id: { type: 'string', title: 'Application ID', airbyte_secret: true },
      lwa_app_id: { type: 'string', title: 'LWA Client ID', minLength: 1, airbyte_secret: true },
      lwa_client_secret: { type: 'string', title: 'LWA Client Secret', minLength: 1, airbyte_secret: true },
      refresh_token: { type: 'string', title: 'Refresh Token', minLength: 1, airbyte_secret: true },
      replication_start_date: {
        type: 'string',
        title: 'Start Date',
        format: 'date-time',
        description: 'Initial UTC date and time for replication. The default is two years before today.',
      },
      replication_end_date: { type: 'string', title: 'End Date', format: 'date-time' },
      period_in_days: { type: 'integer', title: 'Report Window Size (Days)', minimum: 1, maximum: 365, default: 90 },
      sales_and_traffic_report_asin_granularity: { type: 'string', title: 'Sales and Traffic Report ASIN Granularity', enum: ['PARENT', 'CHILD', 'SKU'], default: 'PARENT' },
      report_options_list: {
        type: 'array',
        title: 'Report Options',
        items: {
          type: 'object',
          required: ['report_name', 'stream_name', 'options_list'],
          properties: {
            report_name: { type: 'string' },
            stream_name: { type: 'string' },
            options_list: {
              type: 'array',
              items: {
                type: 'object',
                required: ['option_name', 'option_value'],
                properties: { option_name: { type: 'string' }, option_value: { type: 'string' } },
              },
            },
          },
        },
      },
      max_done_report_age_hours: { type: 'integer', title: 'Max Age of Completed Reports to Reuse (Hours)', minimum: 0, maximum: 72, default: 0 },
      financial_events_step: {
        type: 'string',
        title: 'Financial Events Step Size',
        enum: ['1H', '2H', '4H', '6H', '8H', '12H', '1D', '7D', '14D', '30D', '60D', '90D', '180D'],
        default: '180D',
      },
      financial_events_max_results_per_page: { type: 'integer', title: 'Financial Events Max Results Per Page', minimum: 1, maximum: 100, default: 100 },
      report_stream_lookback_window_in_hours: { type: 'integer', title: 'Report Stream Lookback Window (Hours)', minimum: 0, default: 0 },
      include_pii: { type: 'boolean', title: 'Include PII', default: false },
      num_workers: { type: 'integer', title: 'Number of Workers', minimum: 2, maximum: 10, default: 2 },
      max_async_job_count: { type: 'integer', title: 'Maximum Concurrent Async Job Count', minimum: 1, default: 2 },
      failed_retry_wait_time_in_seconds: { type: 'integer', title: 'Failed Report Retry Wait Time (Seconds)', minimum: 1, default: 1800 },
      inbound_replication_mode: { type: 'string', title: 'Inbound Replication Mode', enum: ['rolling_days', 'fixed'], default: 'rolling_days' },
      inbound_rolling_days: { type: 'integer', title: 'Inbound Rolling Days', minimum: 1, default: 30 },
      inbound_start_datetime: { type: 'string', title: 'Inbound Start Datetime', format: 'date-time' },
      inbound_end_datetime: { type: 'string', title: 'Inbound End Datetime', format: 'date-time' },
    },
  },
};

export class AmazonSellerPartnerSource extends HttpApiSource {
  private readonly apiClient: HttpClient;
  private readonly spAuthenticator: HttpAuthenticator;

  constructor(options: {
    client?: HttpClient;
    onOAuthTokenUpdated?: (update: OAuth2TokenUpdate) => void | Promise<void>;
  } = {}) {
    const client = options.client ?? new HttpClient();
    const oauth = new OAuth2Authenticator({
      tokenUrl: 'https://api.amazon.com/auth/o2/token',
      clientIdField: 'lwa_app_id',
      clientSecretField: 'lwa_client_secret',
      refreshTokenField: 'refresh_token',
      clientAuthentication: 'request_body',
      accessTokenPrefix: '',
      refreshSkewMs: 60_000,
      ...(options.client === undefined ? {} : { client: options.client }),
      ...(options.onOAuthTokenUpdated === undefined ? {} : { onTokenRefreshed: options.onOAuthTokenUpdated }),
    });
    const authenticator = new AmazonSellerPartnerAuthenticator(oauth);
    super({
      specification: AMAZON_SP_SPECIFICATION,
      authenticator,
      client,
      concurrencyLevel: 2,
      streams: (config) => createAmazonSpStreams(config, authenticator),
    });
    this.apiClient = client;
    this.spAuthenticator = authenticator;
  }

  override async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const accountType = amazonSpAccountType(config);
      const start = amazonSpStartDate(config);
      const path = accountType === 'seller' ? 'orders/v0/orders' : 'vendor/orders/v1/purchaseOrders';
      const params = accountType === 'seller'
        ? { MarketplaceIds: amazonSpMarketplaceId(config), LastUpdatedAfter: start, LastUpdatedBefore: amazonSpDateTime(-2 / 1_440) }
        : { changedAfter: start, changedBefore: amazonSpDateTime(-2 / 1_440) };
      await requestAmazonSellerPartnerJson({
        client: this.apiClient,
        authenticator: this.spAuthenticator,
        config,
        ...(signal === undefined ? {} : { signal }),
      }, path, params);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw error;
      return { status: 'FAILED', message: error instanceof Error ? error.message : String(error) };
    }
  }
}

function createAmazonSpStreams(config: JsonObject, authenticator: HttpAuthenticator): HttpStream[] {
  const accountType = amazonSpAccountType(config);
  return [...AMAZON_SP_ENTITY_STREAMS, ...AMAZON_SP_REPORT_STREAMS]
    .filter((definition) => definition.accountType === undefined
      || definition.accountType === 'both'
      || definition.accountType === accountType)
    .map((definition) => createAmazonSpStream(definition, authenticator));
}

function createAmazonSpStream(definition: AmazonSpStreamDefinition, authenticator: HttpAuthenticator): HttpStream {
  const cursorField = definition.cursorField;
  const primaryKey = definition.primaryKey ?? [];
  return new HttpStream({
    name: definition.name,
    url: (context) => new URL(definition.path ?? 'reports/2021-06-30/reports', amazonSpApiBaseUrl(context.config)),
    jsonSchema: amazonSpSchema([
      'marketplaceId',
      ...(cursorField === undefined ? [] : [cursorField]),
      ...primaryKey.flat(),
    ]),
    primaryKey,
    ...(cursorField === undefined ? {} : { cursorField: [cursorField], sourceDefinedCursor: true, supportsIncremental: true }),
    partitionProvider: amazonMarketplacePartitionProvider,
    statePartitioned: true,
    requestPartitioned: true,
    requestHeaders: () => new Headers({
      'content-type': 'application/json',
      accept: 'application/json',
    }),
    requestParams: () => ({}),
    customReadRecords: (context) => readAmazonSellerPartnerStream(context, definition, authenticator),
    errorHandler: AMAZON_SP_HTTP_ERROR_HANDLER,
    maxPages: AMAZON_SP_MAX_PAGES,
    checkpointInterval: 100,
  });
}

function amazonSpReport(
  name: string,
  reportType: string,
  accountType: AmazonSpAccountType | 'both' = 'both',
  reportOptions: JsonObject = {},
  dateRange = false,
  maxWindowDays = 90,
  datePeriod?: 'DAY' | 'WEEK' | 'MONTH',
  cursorField?: string,
  responsePath?: string[],
  primaryKey?: string[][],
): AmazonSpStreamDefinition {
  const effectiveCursorField = cursorField
    ?? (datePeriod === 'WEEK' || reportType === 'GET_VENDOR_FORECASTING_REPORT' ? undefined : 'dataEndTime');
  return {
    name,
    kind: 'report',
    accountType,
    reportType,
    reportOptions,
    dateRange,
    maxWindowDays,
    ...(datePeriod === undefined ? {} : { datePeriod }),
    ...(effectiveCursorField === undefined ? {} : { cursorField: effectiveCursorField }),
    ...(responsePath === undefined ? {} : { responsePath }),
    ...(primaryKey === undefined ? {} : { primaryKey }),
  };
}

class AmazonSellerPartnerAuthenticator implements HttpAuthenticator {
  constructor(private readonly oauth: OAuth2Authenticator) {}

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    const oauthHeaders = new Headers();
    await this.oauth.apply(oauthHeaders, configuration);
    const token = oauthHeaders.get('authorization');
    if (token === null) throw new ConfigurationError('Login with Amazon did not provide an access token');
    headers.delete('authorization');
    headers.set('x-amz-access-token', token);
  }

  async refreshAfterRejection(configuration: JsonObject, requestHeaders?: HeadersInit): Promise<void> {
    const headers = new Headers(requestHeaders);
    const accessToken = headers.get('x-amz-access-token');
    await this.oauth.refreshAfterRejection(
      configuration,
      accessToken === null ? undefined : { authorization: accessToken },
    );
  }
}

const AMAZON_SP_MARKETPLACE_IDS: Record<string, string> = {
  AE: 'A2VIGQ35RCS4UG',
  AU: 'A39IBJ37TRP1C6',
  BE: 'AMEN7PMS3EDWL',
  BR: 'A2Q3Y263D00KWC',
  CA: 'A2EUQ1WTGCTBG2',
  DE: 'A1PA6795UKMFR9',
  EG: 'ARBP9OOSHTCHU',
  ES: 'A1RKKUPIHCS9HS',
  FR: 'A13V1IB3VIYZZH',
  GB: 'A1F83G8C2ARO7P',
  IE: 'A28R8C7NBKEWEA',
  IN: 'A21TJRUUN4KGV',
  IT: 'APJ6JRA9NG5V4',
  JP: 'A1VC38T7YXB528',
  MX: 'A1AM78C64UM0Y8',
  NL: 'A1805IZSGTT6HS',
  PL: 'A1C3SOZRARQ6R3',
  SA: 'A17E79C6D8DWNP',
  SE: 'A2NODRKZP88ZB9',
  SG: 'A19VAU5U5O7RUS',
  TR: 'A33AVAJ2PDY3EV',
  UK: 'A1F83G8C2ARO7P',
  US: 'ATVPDKIKX0DER',
};

function amazonSpAccountType(config: JsonObject): AmazonSpAccountType {
  const value = stringValue(config.account_type)?.toLowerCase();
  return value === 'vendor' ? 'vendor' : 'seller';
}

function amazonSpMarketplaceRegion(config: JsonObject): AmazonSpRegion {
  const region = (stringValue(config.region) ?? 'US').toUpperCase();
  if (region === 'NA' || region === 'EU' || region === 'FE') return region;
  if (['US', 'CA', 'MX', 'BR'].includes(region)) return 'NA';
  if (['AU', 'JP', 'SG'].includes(region)) return 'FE';
  return 'EU';
}

function amazonSpApiBaseUrl(config: JsonObject): URL {
  const environment = (stringValue(config.aws_environment) ?? stringValue(config.environment) ?? 'PRODUCTION').toUpperCase();
  const hostPrefix = environment === 'SANDBOX' || environment === 'SANDBOXES'
    ? 'sandbox.sellingpartnerapi'
    : 'sellingpartnerapi';
  return new URL(`https://${hostPrefix}-${amazonSpMarketplaceRegion(config)}.amazon.com/`);
}

function amazonSpMarketplaceId(config: JsonObject): string {
  const direct = stringValue(config.marketplace_id);
  if (direct !== undefined) return direct;
  const configured = stringArray(config.marketplace_ids)[0];
  if (configured !== undefined) return configured;
  const region = (stringValue(config.region) ?? 'US').toUpperCase();
  const marketplaceId = AMAZON_SP_MARKETPLACE_IDS[region];
  if (marketplaceId === undefined) {
    throw new ConfigurationError(`Amazon Seller Partner region ${region} is not a supported marketplace`);
  }
  return marketplaceId;
}

async function* amazonMarketplacePartitionProvider(
  context: HttpPartitionProviderContext,
): AsyncGenerator<{ partition: JsonObject }> {
  const marketplaceId = amazonSpMarketplaceId(context.config);
  yield { partition: { marketplace_id: marketplaceId } };
}

async function* readAmazonSellerPartnerStream(
  context: HttpCustomRetrieverContext,
  definition: AmazonSpStreamDefinition,
  authenticator: HttpAuthenticator,
): AsyncGenerator<JsonObject> {
  if (context.client === undefined) {
    throw new ConfigurationError(`Amazon Seller Partner stream ${definition.name} needs an HTTP client`);
  }
  const callContext: AmazonSpCallContext = {
    client: context.client,
    authenticator: context.authenticator ?? authenticator,
    config: context.config,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  if (definition.kind === 'entity') {
    yield* readAmazonSpEntityRecords(callContext, definition, context.streamState, context.syncMode);
    return;
  }
  if (definition.kind === 'settlement') {
    yield* readAmazonSpSettlementReports(callContext, definition, context.streamState, context.syncMode);
    return;
  }

  const windows = amazonSpReportWindows(definition, context.config, context.streamState, context.syncMode);
  for (const window of windows) {
    context.signal?.throwIfAborted();
    const rows = await requestAndDownloadAmazonSpReport(callContext, definition, window);
    for (const row of rows) {
      context.signal?.throwIfAborted();
      yield normalizeAmazonSpReportRecord(row, definition, window, context.config);
    }
  }
}

async function* readAmazonSpEntityRecords(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  streamState: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): AsyncGenerator<JsonObject> {
  if (definition.name === 'Orders') {
    yield* readAmazonSpOrders(context, streamState, syncMode);
    return;
  }
  if (definition.name === 'OrderItems') {
    for await (const order of readAmazonSpOrders(context, streamState, syncMode)) {
      context.signal?.throwIfAborted();
      const orderId = stringValue(order.AmazonOrderId);
      if (orderId === undefined) continue;
      let nextToken: string | undefined;
      const seenNextTokens = new Set<string>();
      for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
        const params: Record<string, string | number> = { MaxResultsPerPage: AMAZON_SP_PAGE_SIZE };
        if (nextToken !== undefined) params.NextToken = nextToken;
        const body = await requestAmazonSellerPartnerJson(
          context,
          `orders/v0/orders/${encodeURIComponent(orderId)}/orderItems`,
          params,
        );
        const payload = amazonSpPayload(body);
        for (const item of amazonSpArray(amazonSpGet(payload, ['OrderItems']))) {
          yield {
            ...item,
            AmazonOrderId: orderId,
            LastUpdateDate: stringValue(order.LastUpdateDate) ?? '',
            marketplaceId: amazonSpMarketplaceId(context.config),
          };
        }
        nextToken = trackAmazonSpNextToken(amazonSpNextToken(body), seenNextTokens, definition.name);
        if (nextToken === undefined) break;
        if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit(definition.name);
      }
    }
    return;
  }
  if (definition.name === 'ListFinancialEventGroups' || definition.name === 'ListFinancialEvents') {
    yield* readAmazonSpFinancialRecords(context, definition, streamState, syncMode);
    return;
  }
  if (definition.name === 'VendorOrders' || definition.name === 'VendorOrdersStatus' || definition.name === 'VendorDirectFulfillmentShipping') {
    yield* readAmazonSpVendorRecords(context, definition, streamState, syncMode);
    return;
  }
  if (definition.name === 'FbaInboundShipments') {
    yield* readAmazonSpInboundShipments(context);
    return;
  }
  if (definition.name === 'FbaInboundShipmentItems') {
    for await (const shipment of readAmazonSpInboundShipmentRows(context)) {
      context.signal?.throwIfAborted();
      const shipmentId = stringValue(shipment.ShipmentId);
      if (shipmentId === undefined) continue;
      const body = await requestAmazonSellerPartnerJson(
        context,
        `fba/inbound/v0/shipments/${encodeURIComponent(shipmentId)}/items`,
      );
      for (const item of amazonSpArray(amazonSpGet(amazonSpPayload(body), ['ItemData']))) {
        yield { ...item, ShipmentId: shipmentId, marketplaceId: amazonSpMarketplaceId(context.config) };
      }
    }
  }
}

async function* readAmazonSpOrders(
  context: AmazonSpCallContext,
  streamState: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): AsyncGenerator<JsonObject> {
  const windows = amazonSpDateWindows(
    context.config,
    streamState,
    syncMode,
    30,
    'LastUpdateDate',
  );
  for (const window of windows) {
    let nextToken: string | undefined;
    const seenNextTokens = new Set<string>();
    for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
      context.signal?.throwIfAborted();
      const params: Record<string, string | number> = {
        MarketplaceIds: amazonSpMarketplaceId(context.config),
        LastUpdatedAfter: window.start,
        LastUpdatedBefore: window.end,
        MaxResultsPerPage: AMAZON_SP_PAGE_SIZE,
      };
      if (nextToken !== undefined) params.NextToken = nextToken;
      const body = await requestAmazonSellerPartnerJson(context, 'orders/v0/orders', params);
      const payload = amazonSpPayload(body);
      for (const order of amazonSpArray(amazonSpGet(payload, ['Orders']))) {
        yield { ...order, marketplaceId: amazonSpMarketplaceId(context.config) };
      }
      nextToken = trackAmazonSpNextToken(amazonSpNextToken(body), seenNextTokens, 'Orders');
      if (nextToken === undefined) break;
      if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit('Orders');
    }
  }
}

async function* readAmazonSpFinancialRecords(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  streamState: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): AsyncGenerator<JsonObject> {
  const step = amazonSpDurationMs(stringValue(context.config.financial_events_step) ?? '180D');
  const windows = amazonSpDateWindowsByMs(context.config, streamState, syncMode, step, definition.cursorField);
  const path = definition.name === 'ListFinancialEvents'
    ? 'finances/v0/financialEvents'
    : 'finances/v0/financialEventGroups';
  const resultPath = definition.name === 'ListFinancialEvents'
    ? ['FinancialEvents']
    : ['FinancialEventGroupList'];
  for (const window of windows) {
    let nextToken: string | undefined;
    const seenNextTokens = new Set<string>();
    for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
      context.signal?.throwIfAborted();
      const params: Record<string, string | number> = {
        MaxResultsPerPage: definition.name === 'ListFinancialEvents'
          ? integerValue(context.config.financial_events_max_results_per_page, 100)
          : AMAZON_SP_PAGE_SIZE,
        [definition.name === 'ListFinancialEvents' ? 'PostedAfter' : 'FinancialEventGroupStartedAfter']: window.start,
        [definition.name === 'ListFinancialEvents' ? 'PostedBefore' : 'FinancialEventGroupStartedBefore']: window.end,
      };
      if (nextToken !== undefined) params.NextToken = nextToken;
      const body = await requestAmazonSellerPartnerJson(context, path, params);
      const data = amazonSpGet(amazonSpPayload(body), resultPath);
      const rows = definition.name === 'ListFinancialEvents'
        ? (isSpObject(data) ? [data] : [])
        : amazonSpArray(data);
      for (const row of rows) {
        yield {
          ...row,
          [definition.cursorField ?? 'PostedBefore']: amazonSpCursorValue(row, definition.cursorField, window.end),
        };
      }
      nextToken = trackAmazonSpNextToken(amazonSpNextToken(body), seenNextTokens, definition.name);
      if (nextToken === undefined) break;
      if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit(definition.name);
    }
  }
}

async function* readAmazonSpVendorRecords(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  streamState: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): AsyncGenerator<JsonObject> {
  const windows = amazonSpDateWindows(context.config, streamState, syncMode, 7, definition.cursorField);
  const path = definition.path ?? '';
  const resultPath = definition.name === 'VendorOrders'
    ? ['orders']
    : definition.name === 'VendorOrdersStatus'
      ? ['ordersStatus']
      : ['shippingLabels'];
  for (const window of windows) {
    let nextToken: string | undefined;
    const seenNextTokens = new Set<string>();
    for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
      context.signal?.throwIfAborted();
      const params: Record<string, string | number> = definition.name === 'VendorOrders'
        ? { changedAfter: window.start, changedBefore: window.end }
        : { createdAfter: window.start, createdBefore: window.end };
      if (nextToken !== undefined) params.nextToken = nextToken;
      const body = await requestAmazonSellerPartnerJson(context, path, params);
      const payload = amazonSpPayload(body);
      for (const row of amazonSpArray(amazonSpGet(payload, resultPath))) {
        yield {
          ...row,
          [definition.cursorField ?? 'createdBefore']: amazonSpCursorValue(row, definition.cursorField, window.end),
        };
      }
      nextToken = trackAmazonSpNextToken(amazonSpNextToken(body), seenNextTokens, definition.name);
      if (nextToken === undefined) break;
      if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit(definition.name);
    }
  }
}

async function* readAmazonSpInboundShipments(context: AmazonSpCallContext): AsyncGenerator<JsonObject> {
  yield* readAmazonSpInboundShipmentRows(context);
}

async function* readAmazonSpInboundShipmentRows(context: AmazonSpCallContext): AsyncGenerator<JsonObject> {
  const { start, end } = amazonSpInboundWindow(context.config);
  let nextToken: string | undefined;
  const seenNextTokens = new Set<string>();
  for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
    context.signal?.throwIfAborted();
    const params: Record<string, string | number> = {
      MarketplaceId: amazonSpMarketplaceId(context.config),
      QueryType: nextToken === undefined ? 'DATE_RANGE' : 'NEXT_TOKEN',
      ShipmentStatusList: 'WORKING,READY_TO_SHIP,SHIPPED,RECEIVING,CANCELLED,DELETED,CLOSED,ERROR,IN_TRANSIT,DELIVERED,CHECKED_IN',
      LastUpdatedAfter: start,
      LastUpdatedBefore: end,
    };
    if (nextToken !== undefined) params.NextToken = nextToken;
    const body = await requestAmazonSellerPartnerJson(context, 'fba/inbound/v0/shipments', params);
    for (const row of amazonSpArray(amazonSpGet(amazonSpPayload(body), ['ShipmentData']))) {
      yield { ...row, marketplaceId: amazonSpMarketplaceId(context.config) };
    }
    nextToken = trackAmazonSpNextToken(amazonSpNextToken(body), seenNextTokens, 'FbaInboundShipments');
    if (nextToken === undefined) return;
    if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit('FbaInboundShipments');
  }
}

interface AmazonSpDateWindow {
  start: string;
  end: string;
}

async function requestAndDownloadAmazonSpReport(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  window: AmazonSpDateWindow | undefined,
): Promise<JsonObject[]> {
  if (definition.reportType === undefined) {
    throw new ConfigurationError(`Amazon Seller Partner report stream ${definition.name} has no report type`);
  }
  const reportOptions = amazonSpReportOptions(context.config, definition);
  const requestBody: JsonObject = {
    reportType: definition.reportType,
    marketplaceIds: [amazonSpMarketplaceId(context.config)],
    ...(window === undefined ? {} : { dataStartTime: window.start, dataEndTime: window.end }),
    ...(Object.keys(reportOptions).length === 0 ? {} : { reportOptions }),
  };
  let reportId = await findReusableAmazonSpReport(context, definition, requestBody);
  if (reportId === undefined) {
    const created = await requestAmazonSellerPartnerJson(
      context,
      'reports/2021-06-30/reports',
      undefined,
      'POST',
      requestBody,
    );
    const createdPayload = amazonSpPayload(created);
    reportId = stringValue(amazonSpGet(createdPayload, ['reportId']));
    if (reportId === undefined) {
      throw new SyncError(
        `Amazon did not return a report ID for ${definition.name}.`,
        undefined,
        'transient_error',
      );
    }
  }

  const timeoutMinutes = integerValue(context.config.report_timeout_minutes, AMAZON_SP_REPORT_TIMEOUT_MINUTES);
  const deadline = Date.now() + timeoutMinutes * 60_000;
  while (Date.now() < deadline) {
    context.signal?.throwIfAborted();
    const statusResponse = await requestAmazonSellerPartnerJson(
      context,
      `reports/2021-06-30/reports/${encodeURIComponent(reportId)}`,
    );
    const report = amazonSpPayload(statusResponse);
    const status = (stringValue(amazonSpGet(report, ['processingStatus'])) ?? '').toUpperCase();
    if (status === 'DONE') {
      const documentId = stringValue(amazonSpGet(report, ['reportDocumentId']));
      if (documentId === undefined) {
        throw new SyncError(`Amazon completed report ${reportId} without a report document.`, undefined, 'transient_error');
      }
      return downloadAmazonSpReportDocument(context, definition, documentId);
    }
    if (status === 'FATAL' || status === 'CANCELLED') {
      const detail = stringValue(amazonSpGet(report, ['processingEndTime'])) ?? 'Amazon did not provide a report document';
      throw new SyncError(
        `Amazon report ${definition.name} ended with ${status}: ${detail}.`,
        undefined,
        'transient_error',
      );
    }
    if (status !== 'IN_QUEUE' && status !== 'IN_PROGRESS') {
      throw new SyncError(
        `Amazon returned unexpected report status ${status || '(empty)'} for ${definition.name}.`,
        undefined,
        'transient_error',
      );
    }
    await waitForAmazonSp(AMAZON_SP_REPORT_POLL_INTERVAL_MS, context.signal);
  }
  throw new SyncError(
    `Amazon report ${definition.name} exceeded the ${timeoutMinutes}-minute report timeout.`,
    undefined,
    'transient_error',
  );
}

async function findReusableAmazonSpReport(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  requestBody: JsonObject,
): Promise<string | undefined> {
  const maxDoneAgeHours = integerValue(context.config.max_done_report_age_hours, 0);
  const createdSince = new Date(Date.now() - Math.max(3 * 60 * 60_000, maxDoneAgeHours * 60 * 60_000))
    .toISOString();
  const requestedStart = stringValue(requestBody.dataStartTime);
  const requestedEnd = stringValue(requestBody.dataEndTime);
  let nextToken: string | undefined;
  for (let page = 0; page < 5; page += 1) {
    context.signal?.throwIfAborted();
    const params: Record<string, string | number> = {
      reportTypes: definition.reportType ?? '',
      marketplaceIds: amazonSpMarketplaceId(context.config),
      createdSince,
      pageSize: 100,
    };
    if (nextToken !== undefined) params.nextToken = nextToken;
    const response = await requestAmazonSellerPartnerJson(context, 'reports/2021-06-30/reports', params);
    const payload = amazonSpPayload(response);
    const reports = amazonSpArray(amazonSpGet(payload, ['reports']));
    const matches = reports
      .filter((report) => stringValue(report.reportType) === definition.reportType)
      .filter((report) => amazonSpReportWindowMatches(report, requestedStart, requestedEnd))
      .filter((report) => {
        // A listed report may omit its options, so only reuse options we can verify.
        const requestedOptions = requestBody.reportOptions;
        const existingOptions = report.reportOptions;
        if (requestedOptions === undefined) {
          return existingOptions == null || (isSpObject(existingOptions) && Object.keys(existingOptions).length === 0);
        }
        return isDeepStrictEqual(existingOptions, requestedOptions);
      })
      .sort((left, right) => (stringValue(right.createdTime) ?? '').localeCompare(stringValue(left.createdTime) ?? ''));
    for (const report of matches) {
      const status = (stringValue(report.processingStatus) ?? '').toUpperCase();
      const reportId = stringValue(report.reportId);
      if (reportId === undefined) continue;
      if (status === 'IN_QUEUE' || status === 'IN_PROGRESS') return reportId;
      if (status === 'DONE' && maxDoneAgeHours > 0) {
        const createdTime = stringValue(report.createdTime);
        if (createdTime !== undefined && Date.now() - Date.parse(createdTime) <= maxDoneAgeHours * 60 * 60_000) {
          return reportId;
        }
      }
    }
    nextToken = stringValue(amazonSpGet(payload, ['nextToken']));
    if (nextToken === undefined) break;
  }
  return undefined;
}

function amazonSpReportWindowMatches(
  report: JsonObject,
  requestedStart: string | undefined,
  requestedEnd: string | undefined,
): boolean {
  if (requestedStart === undefined && requestedEnd === undefined) return true;
  const start = stringValue(report.dataStartTime);
  const end = stringValue(report.dataEndTime);
  return (requestedStart === undefined || start === requestedStart)
    && (requestedEnd === undefined || end === requestedEnd);
}

function amazonSpReportOptions(config: JsonObject, definition: AmazonSpStreamDefinition): JsonObject {
  const options: JsonObject = { ...(definition.reportOptions ?? {}) };
  if (definition.name === 'GET_SALES_AND_TRAFFIC_REPORT') {
    options.asinGranularity = stringValue(config.sales_and_traffic_report_asin_granularity) ?? 'PARENT';
  } else if (definition.name === 'GET_SALES_AND_TRAFFIC_REPORT_BY_MONTH') {
    options.dateGranularity = 'MONTH';
    options.asinGranularity = stringValue(config.sales_and_traffic_report_asin_granularity) ?? 'PARENT';
  }
  const supportsConfiguredOptions = [
    'GET_LEDGER_DETAIL_VIEW_DATA',
    'GET_LEDGER_SUMMARY_VIEW_DATA',
    'GET_VENDOR_SALES_REPORT',
    'GET_VENDOR_INVENTORY_REPORT',
    'GET_VENDOR_TRAFFIC_REPORT',
    'GET_VENDOR_NET_PURE_PRODUCT_MARGIN_REPORT',
  ].includes(definition.reportType ?? '');
  if (!supportsConfiguredOptions) return options;
  for (const entry of jsonObjectArray(config.report_options_list)) {
    if (stringValue(entry.stream_name) !== definition.name && stringValue(entry.report_name) !== definition.reportType) continue;
    for (const option of jsonObjectArray(entry.options_list)) {
      const name = stringValue(option.option_name);
      if (name !== undefined && typeof option.option_value === 'string') setJsonProperty(options, name, option.option_value);
    }
  }
  const legacy = isSpObject(config.report_options) ? config.report_options : undefined;
  const legacyByName = legacy === undefined ? undefined : legacy[definition.name] ?? legacy[definition.reportType ?? ''];
  if (isSpObject(legacyByName)) {
    for (const [name, value] of Object.entries(legacyByName)) {
      if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean'
        || Array.isArray(value) || isSpObject(value)) {
        setJsonProperty(options, name, value as JsonValue);
      }
    }
  }
  return options;
}

async function downloadAmazonSpReportDocument(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  documentId: string,
): Promise<JsonObject[]> {
  let documentInfo: JsonObject | undefined;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    context.signal?.throwIfAborted();
    const documentResponse = await requestAmazonSellerPartnerJson(
      context,
      `reports/2021-06-30/documents/${encodeURIComponent(documentId)}`,
    );
    documentInfo = amazonSpPayload(documentResponse);
    const downloadUrl = stringValue(documentInfo.url);
    if (downloadUrl === undefined) {
      throw new SyncError(`Amazon did not return a download URL for report document ${documentId}.`, undefined, 'transient_error');
    }
    const response = await context.client.sendWithResult(downloadUrl, {
      method: 'GET',
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    }, {
      retryable: true,
      maxResponseBytes: null,
      errorHandler: AMAZON_SP_DOWNLOAD_ERROR_HANDLER,
    });
    if (response.response.ok) {
      const bytes = Buffer.from(await response.response.arrayBuffer());
      const text = decodeAmazonSpDocument(bytes, stringValue(documentInfo.compressionAlgorithm), isAmazonSpXmlReport(definition));
      return parseAmazonSpReport(text, definition);
    }
    if (response.response.status !== 403 || attempt === 2) {
      throw new SyncError(
        `Amazon report document ${documentId} could not be downloaded (HTTP ${response.response.status}).`,
        undefined,
        'transient_error',
      );
    }
  }
  throw new SyncError(`Amazon report document ${documentId} could not be downloaded.`, undefined, 'transient_error');
}

async function* readAmazonSpSettlementReports(
  context: AmazonSpCallContext,
  definition: AmazonSpStreamDefinition,
  streamState: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): AsyncGenerator<JsonObject> {
  const startDate = maxAmazonSpDate(
    amazonSpStartDate(context.config),
    amazonSpDateTime(-89),
  );
  const cursor = stringValue(streamState[definition.cursorField ?? 'dataEndTime']);
  const start = syncMode === 'incremental' && cursor !== undefined
    ? maxAmazonSpDate(startDate, cursor)
    : startDate;
  const end = amazonSpEndDate(context.config);
  let nextToken: string | undefined;
  const seenNextTokens = new Set<string>();
  for (let page = 0; page < AMAZON_SP_MAX_PAGES; page += 1) {
    context.signal?.throwIfAborted();
    const params: Record<string, string | number> = {
      reportTypes: 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2',
      processingStatuses: 'DONE,IN_PROGRESS,IN_QUEUE',
      marketplaceIds: amazonSpMarketplaceId(context.config),
      pageSize: 100,
      createdSince: start,
      createdUntil: end,
    };
    if (nextToken !== undefined) params.nextToken = nextToken;
    const response = await requestAmazonSellerPartnerJson(context, 'reports/2021-06-30/reports', params);
    const payload = amazonSpPayload(response);
    for (const report of amazonSpArray(amazonSpGet(payload, ['reports']))) {
      const reportId = stringValue(report.reportId);
      const status = (stringValue(report.processingStatus) ?? '').toUpperCase();
      if (reportId === undefined || status === 'FATAL' || status === 'CANCELLED') continue;
      const reportStatus = await waitForAmazonSpSettlementReport(context, reportId, report, status);
      if ((stringValue(reportStatus.processingStatus) ?? '').toUpperCase() !== 'DONE') continue;
      const documentId = stringValue(reportStatus.reportDocumentId);
      if (documentId === undefined) continue;
      const rows = await downloadAmazonSpReportDocument(context, definition, documentId);
      const dataEndTime = stringValue(report.dataEndTime) ?? stringValue(report.createdTime) ?? end;
      for (const row of rows) {
        yield normalizeAmazonSpReportRecord(row, definition, { start, end: dataEndTime }, context.config);
      }
    }
    nextToken = trackAmazonSpNextToken(
      stringValue(amazonSpGet(payload, ['nextToken'])),
      seenNextTokens,
      definition.name,
    );
    if (nextToken === undefined) return;
    if (page === AMAZON_SP_MAX_PAGES - 1) throw amazonSpPageLimit(definition.name);
  }
}

async function waitForAmazonSpSettlementReport(
  context: AmazonSpCallContext,
  reportId: string,
  initialReport: JsonObject,
  initialStatus: string,
): Promise<JsonObject> {
  let report = initialReport;
  let status = initialStatus;
  const timeoutMinutes = integerValue(context.config.report_timeout_minutes, AMAZON_SP_REPORT_TIMEOUT_MINUTES);
  const deadline = Date.now() + timeoutMinutes * 60_000;
  while (status === 'IN_QUEUE' || status === 'IN_PROGRESS') {
    if (Date.now() >= deadline) {
      throw new SyncError(
        `Amazon settlement report ${reportId} exceeded the ${timeoutMinutes}-minute report timeout.`,
        undefined,
        'transient_error',
      );
    }
    await waitForAmazonSp(AMAZON_SP_REPORT_POLL_INTERVAL_MS, context.signal);
    const response = await requestAmazonSellerPartnerJson(
      context,
      `reports/2021-06-30/reports/${encodeURIComponent(reportId)}`,
    );
    report = amazonSpPayload(response);
    status = (stringValue(report.processingStatus) ?? '').toUpperCase();
  }
  if (status !== 'DONE' && status !== 'FATAL' && status !== 'CANCELLED') {
    throw new SyncError(
      `Amazon returned unexpected settlement report status ${status || '(empty)'} for ${reportId}.`,
      undefined,
      'transient_error',
    );
  }
  return report;
}

const AMAZON_SP_HTTP_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: AMAZON_SP_RETRY_COUNT,
  maxTimeMs: AMAZON_SP_RETRY_TIME_MS,
  resolve: async ({ response, error, attempt }) => {
    if (response === undefined) {
      return {
        action: 'RETRY',
        message: error instanceof Error ? error.message : 'Amazon SP-API request failed.',
        failureType: 'transient_error',
        backoffMs: Math.min(60_000, 5_000 * 2 ** attempt),
      };
    }
    if (response.status === 401) return { action: 'REFRESH_TOKEN_THEN_RETRY' };
    if (response.status === 403) {
      const body = await readErrorResponseBody(response.clone());
      if (/access token.{0,30}expired|token.{0,30}expired/iu.test(body)) {
        return { action: 'REFRESH_TOKEN_THEN_RETRY' };
      }
      return {
        action: 'FAIL',
        message: 'Amazon SP-API denied this request. Check account type, app roles, and marketplace access.',
        failureType: 'config_error',
      };
    }
    if (response.status === 429) {
      return {
        action: 'RATE_LIMITED',
        failureType: 'transient_error',
        backoffMs: amazonSpRateLimitDelay(response.headers.get('x-amzn-RateLimit-Limit')),
      };
    }
    if (response.status >= 500) {
      return {
        action: 'RETRY',
        failureType: 'transient_error',
        backoffMs: Math.min(60_000, 5_000 * 2 ** attempt),
      };
    }
    const message = response.status === 400
      ? await amazonSpErrorMessage(response)
      : `Amazon SP-API returned HTTP ${response.status}${response.statusText ? ` ${response.statusText}` : ''}.`;
    return {
      action: 'FAIL',
      message,
      failureType: response.status >= 400 && response.status < 500 ? 'config_error' : 'transient_error',
    };
  },
};

const AMAZON_SP_DOWNLOAD_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: AMAZON_SP_RETRY_COUNT,
  maxTimeMs: AMAZON_SP_RETRY_TIME_MS,
  resolve: async ({ response, error, attempt }) => {
    if (response === undefined) {
      return {
        action: 'RETRY',
        message: error instanceof Error ? error.message : 'Amazon report download failed.',
        failureType: 'transient_error',
        backoffMs: Math.min(60_000, 5_000 * 2 ** attempt),
      };
    }
    if (response.status === 403) return { action: 'IGNORE' };
    if (response.status === 429) {
      return {
        action: 'RATE_LIMITED',
        failureType: 'transient_error',
        backoffMs: amazonSpRateLimitDelay(response.headers.get('x-amzn-RateLimit-Limit')),
      };
    }
    if (response.status >= 500) return { action: 'RETRY', failureType: 'transient_error' };
    return {
      action: 'FAIL',
      message: `Amazon report download returned HTTP ${response.status}.`,
      failureType: response.status >= 400 && response.status < 500 ? 'config_error' : 'transient_error',
    };
  },
};

async function requestAmazonSellerPartnerJson(
  context: AmazonSpCallContext,
  path: string,
  params?: Record<string, string | number | boolean>,
  method: 'GET' | 'POST' = 'GET',
  body?: JsonObject,
): Promise<unknown> {
  const url = new URL(path.replace(/^\//u, ''), amazonSpApiBaseUrl(context.config));
  for (const [key, value] of Object.entries(params ?? {})) url.searchParams.set(key, String(value));
  const headers = new Headers({ accept: 'application/json', 'content-type': 'application/json' });
  const requestInit: RequestInit = {
    method,
    headers,
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const requestContext: HttpRequestContext = {
    config: context.config,
    streamState: {},
    pageNumber: 0,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
  const result = await context.client.sendWithResult(url, requestInit, {
    retryable: true,
    errorHandler: AMAZON_SP_HTTP_ERROR_HANDLER,
    context: requestContext,
    prepareAttempt: async (_input, original) => {
      const preparedHeaders = new Headers(original.headers);
      await context.authenticator?.apply(preparedHeaders, context.config);
      return { ...original, headers: preparedHeaders };
    },
    ...(context.authenticator?.refreshAfterRejection === undefined ? {} : {
      refreshAuthentication: (_input, request) => (
        context.authenticator!.refreshAfterRejection!(context.config, request.headers)
      ),
    }),
  });
  if (result.ignored) return {};
  const text = result.response.ok ? await readJsonText(result.response, 'Amazon SP-API') : await result.response.text();
  if (text.trim().length === 0) return {};
  if (result.response.ok) return parseJsonResponse(text, 'Amazon SP-API', 'transient_error');
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw new SyncError('Amazon SP-API returned a response that was not valid JSON.', { cause: error }, 'transient_error');
  }
}

async function amazonSpErrorMessage(response: Response): Promise<string> {
  let body: unknown;
  try {
    body = JSON.parse(await readErrorResponseBody(response.clone())) as unknown;
  } catch {
    body = undefined;
  }
  const errors = isSpObject(body) ? amazonSpArray(body.errors) : [];
  const messages = errors.map((error) => (
    stringValue(error.message) ?? stringValue(error.code)
  )).filter((message): message is string => message !== undefined);
  if (messages.length === 0) {
    return 'Amazon SP-API rejected the request. Check the report type, date range, and request options.';
  }
  return `Amazon SP-API rejected the request: ${messages.join('; ')}`;
}

function amazonSpRateLimitDelay(value: string | null): number {
  const rate = value === null ? Number.NaN : Number(value);
  return Number.isFinite(rate) && rate > 0 ? Math.max(1_000, Math.ceil(1_000 / rate)) : 60_000;
}

function amazonSpReportWindows(
  definition: AmazonSpStreamDefinition,
  config: JsonObject,
  state: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
): Array<AmazonSpDateWindow | undefined> {
  if (definition.datePeriod === 'WEEK') {
    const end = new Date();
    end.setUTCHours(0, 0, 0, 0);
    const daysSinceSaturday = end.getUTCDay() === 6 ? 7 : end.getUTCDay() + 1;
    end.setUTCDate(end.getUTCDate() - daysSinceSaturday);
    const start = new Date(end);
    start.setUTCDate(start.getUTCDate() - 6);
    return [{ start: `${amazonSpDateOnly(start)}T00:00:00Z`, end: `${amazonSpDateOnly(end)}T23:59:59Z` }];
  }
  if (definition.dateRange !== true || definition.cursorField === undefined) return [undefined];
  const cursor = stringValue(state[definition.cursorField]);
  let start = amazonSpStartDate(config);
  if (syncMode === 'incremental' && cursor !== undefined) {
    const disabledLookback = [
      'GET_SALES_AND_TRAFFIC_REPORT_BY_MONTH',
      'GET_VENDOR_SALES_REPORT',
      'GET_VENDOR_TRAFFIC_REPORT',
      'GET_VENDOR_NET_PURE_PRODUCT_MARGIN_REPORT',
      'GET_VENDOR_REAL_TIME_INVENTORY_REPORT',
      'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2',
    ].includes(definition.name);
    const lookbackHours = disabledLookback ? 0 : integerValue(config.report_stream_lookback_window_in_hours, 0);
    start = maxAmazonSpDate(start, shiftAmazonSpTime(cursor, -lookbackHours * 60 * 60_000));
  }
  let end = amazonSpEndDate(config);
  if (config.replication_end_date === undefined
    && ['GET_VENDOR_SALES_REPORT', 'GET_VENDOR_INVENTORY_REPORT', 'GET_VENDOR_TRAFFIC_REPORT', 'GET_VENDOR_NET_PURE_PRODUCT_MARGIN_REPORT'].includes(definition.name)) {
    end = amazonSpDateTime(-4);
  }
  const maxDays = Math.max(1, Math.min(365, definition.maxWindowDays ?? integerValue(config.period_in_days, 90)));
  if (definition.datePeriod === 'DAY') return amazonSpCalendarWindows(start, end, 'day');
  if (definition.datePeriod === 'MONTH') return amazonSpCalendarWindows(start, end, 'month');
  if (start > end) return [];
  const stepDays = Math.max(1, Math.min(maxDays, integerValue(config.period_in_days, maxDays)));
  return amazonSpRangeWindows(start, end, stepDays * AMAZON_SP_DAY_MS);
}

function amazonSpDateWindows(
  config: JsonObject,
  state: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
  windowDays: number,
  cursorField?: string,
): AmazonSpDateWindow[] {
  let start = amazonSpStartDate(config);
  const cursor = cursorField === undefined ? undefined : stringValue(state[cursorField]);
  if (syncMode === 'incremental' && cursor !== undefined) start = maxAmazonSpDate(start, cursor);
  return amazonSpRangeWindows(start, amazonSpEndDate(config), Math.max(1, windowDays) * AMAZON_SP_DAY_MS);
}

function amazonSpRangeWindows(start: string, end: string, stepMs: number): AmazonSpDateWindow[] {
  const startMs = Date.parse(start);
  const endMs = Date.parse(end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs > endMs) return [];
  const windows: AmazonSpDateWindow[] = [];
  for (let cursor = startMs; cursor <= endMs;) {
    const next = Math.min(endMs, cursor + Math.max(1, stepMs) - 1);
    windows.push({ start: amazonSpIso(cursor), end: amazonSpIso(next) });
    if (windows.length > 5_000) throw new ConfigurationError('Amazon Seller Partner date range exceeds 5,000 request windows');
    cursor = next + 1;
  }
  return windows;
}

function amazonSpCalendarWindows(start: string, end: string, period: 'day' | 'month'): AmazonSpDateWindow[] {
  const startDate = new Date(start);
  const endDate = new Date(end);
  if (!Number.isFinite(startDate.getTime()) || !Number.isFinite(endDate.getTime()) || startDate > endDate) return [];
  const cursor = new Date(Date.UTC(startDate.getUTCFullYear(), startDate.getUTCMonth(), startDate.getUTCDate()));
  if (period === 'month') cursor.setUTCDate(1);
  const windows: AmazonSpDateWindow[] = [];
  while (cursor <= endDate) {
    const windowStart = new Date(cursor);
    const windowEnd = new Date(cursor);
    if (period === 'month') {
      windowEnd.setUTCMonth(windowEnd.getUTCMonth() + 1, 0);
    }
    windowEnd.setUTCHours(23, 59, 59, 0);
    windows.push({
      start: `${amazonSpDateOnly(windowStart)}T00:00:00Z`,
      end: `${amazonSpDateOnly(windowEnd)}T23:59:59Z`,
    });
    if (windows.length > 5_000) throw new ConfigurationError('Amazon Seller Partner date range exceeds 5,000 request windows');
    if (period === 'month') cursor.setUTCMonth(cursor.getUTCMonth() + 1, 1);
    else cursor.setUTCDate(cursor.getUTCDate() + 1);
  }
  return windows;
}

function amazonSpInboundWindow(config: JsonObject): AmazonSpDateWindow {
  if (stringValue(config.inbound_replication_mode) === 'fixed') {
    const start = stringValue(config.inbound_start_datetime);
    if (start === undefined) throw new ConfigurationError('Inbound Start Datetime is required when inbound replication mode is fixed');
    return { start, end: stringValue(config.inbound_end_datetime) ?? amazonSpDateTime(0) };
  }
  const days = integerValue(config.inbound_rolling_days, 30);
  return { start: amazonSpDateTime(-days), end: amazonSpDateTime(0) };
}

const AMAZON_SP_DAY_MS = 24 * 60 * 60 * 1_000;

function amazonSpDateWindowsByMs(
  config: JsonObject,
  state: JsonObject,
  syncMode: 'full_refresh' | 'incremental',
  windowMs: number,
  cursorField?: string,
): AmazonSpDateWindow[] {
  let start = amazonSpStartDate(config);
  const cursor = cursorField === undefined ? undefined : stringValue(state[cursorField]);
  if (syncMode === 'incremental' && cursor !== undefined) start = maxAmazonSpDate(start, cursor);
  return amazonSpRangeWindows(start, amazonSpEndDate(config), Math.max(1, windowMs));
}

function amazonSpStartDate(config: JsonObject): string {
  const twoYearsAgo = Date.now() - 730 * AMAZON_SP_DAY_MS;
  const configured = stringValue(config.replication_start_date) ?? stringValue(config.start_date);
  const configuredTime = configured === undefined ? Number.NaN : Date.parse(configured);
  return amazonSpIso(Number.isFinite(configuredTime) ? Math.max(twoYearsAgo, configuredTime) : twoYearsAgo);
}

function amazonSpEndDate(config: JsonObject): string {
  const configured = stringValue(config.replication_end_date) ?? stringValue(config.end_date);
  return configured === undefined ? amazonSpDateTime(0) : amazonSpIso(Date.parse(configured));
}

function amazonSpDateTime(daysFromNow: number): string {
  return amazonSpIso(Date.now() + daysFromNow * AMAZON_SP_DAY_MS);
}

function amazonSpIso(milliseconds: number): string {
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) throw new ConfigurationError('Amazon Seller Partner received an invalid date');
  return date.toISOString().replace(/\.\d{3}Z$/u, 'Z');
}

function amazonSpDateOnly(date: Date): string {
  return date.toISOString().slice(0, 10);
}

function shiftAmazonSpTime(value: string, milliseconds: number): string {
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? amazonSpIso(timestamp + milliseconds) : value;
}

function maxAmazonSpDate(left: string, right: string): string {
  const leftTime = Date.parse(left);
  const rightTime = Date.parse(right);
  if (!Number.isFinite(leftTime)) return right;
  if (!Number.isFinite(rightTime)) return left;
  return leftTime >= rightTime ? left : right;
}

function amazonSpDurationMs(value: string): number {
  const match = /^(\d+)(H|D)$/u.exec(value);
  if (match === null) throw new ConfigurationError('Financial Events Step Size must use hours or days');
  const amount = Number(match[1]);
  return amount * (match[2] === 'H' ? 60 * 60 * 1_000 : AMAZON_SP_DAY_MS);
}

function amazonSpCursorValue(row: JsonObject, field: string | undefined, fallback: string): string {
  return field === undefined ? fallback : stringValue(row[field]) ?? fallback;
}

function normalizeAmazonSpReportRecord(
  record: JsonObject,
  definition: AmazonSpStreamDefinition,
  window: AmazonSpDateWindow | undefined,
  config: JsonObject,
): JsonObject {
  const normalized: JsonObject = {
    ...record,
    marketplaceId: stringValue(record.marketplaceId) ?? amazonSpMarketplaceId(config),
  };
  if (definition.name === 'GET_VENDOR_REAL_TIME_INVENTORY_REPORT') {
    const endDate = (window?.end ?? amazonSpEndDate(config)).slice(0, 10);
    normalized.endTime = `${endDate}T23:59:59Z`;
    return normalized;
  }
  const cursorField = definition.cursorField;
  if (cursorField === undefined) return normalized;
  let cursor = window?.end ?? amazonSpEndDate(config);
  if (cursorField === 'queryEndDate' || cursorField === 'endDate') {
    cursor = cursor.slice(0, 10);
  } else if (cursorField === 'endTime' && window !== undefined) {
    cursor = `${window.end.slice(0, 10)}T23:59:59Z`;
  }
  setJsonProperty(normalized, cursorField, amazonSpCursorValue(record, cursorField, cursor));
  return normalized;
}

function decodeAmazonSpDocument(bytes: Buffer, compressionAlgorithm: string | undefined, xml: boolean): string {
  let document = bytes;
  const gzipCompressed = compressionAlgorithm?.toUpperCase() === 'GZIP'
    || (bytes.length >= 2 && bytes[0] === 0x1f && bytes[1] === 0x8b);
  if (gzipCompressed) {
    try {
      document = gunzipSync(bytes);
    } catch (error) {
      throw new SyncError('Amazon returned a report that could not be decompressed.', { cause: error }, 'transient_error');
    }
  }
  if (xml) return decodeAmazonSpXml(document);
  const prefix = document.subarray(0, 512).toString('latin1').replace(/^\xEF\xBB\xBF/u, '').trimStart()[0];
  if (prefix === '{' || prefix === '[') {
    try { return new TextDecoder('utf-8', { fatal: true }).decode(document); }
    catch (error) { throw new SyncError('Amazon JSON report contains invalid UTF-8', { cause: error }); }
  }
  return new TextDecoder('iso-8859-1').decode(document).replace(/^\uFEFF/u, '');
}

function decodeAmazonSpXml(document: Buffer): string {
  const signature = document.subarray(0, 4).toString('hex');
  if (signature === '0000feff' || signature === 'fffe0000' || signature === '0000003c' || signature === '3c000000') {
    throw new SyncError('Amazon XML report uses an unsupported UTF-32 encoding');
  }
  const encoding = signature.startsWith('fffe') || signature === '3c003f00' ? 'utf-16le'
    : signature.startsWith('feff') || signature === '003c003f' ? 'utf-16be'
    : signature.startsWith('efbbbf') ? 'utf-8'
    : /^<\?xml\s+[^?]*\bencoding\s*=\s*(['"])([^'"]+)\1/iu.exec(document.subarray(0, 512).toString('latin1'))?.[2] ?? 'utf-8';
  try {
    return /^iso[-_]?8859[-_]?1$/iu.test(encoding)
      ? document.toString('latin1')
      : new TextDecoder(encoding, { fatal: true }).decode(document);
  } catch (error) {
    throw new SyncError('Amazon XML report has an unsupported encoding or invalid text', { cause: error });
  }
}

function isAmazonSpXmlReport(definition: AmazonSpStreamDefinition): boolean {
  return definition.name.startsWith('GET_XML_') || definition.name === 'GET_ORDER_REPORT_DATA_SHIPPING';
}

function parseAmazonSpReport(text: string, definition: AmazonSpStreamDefinition): JsonObject[] {
  if (text.trim().length === 0) return [];
  if (isAmazonSpXmlReport(definition)) {
    let parsed: unknown;
    try {
      if (XMLValidator.validate(text) !== true) throw new SyntaxError('Invalid XML');
      parsed = new XMLParser({
        ignoreAttributes: false,
        attributeNamePrefix: '',
        textNodeName: 'value',
        parseTagValue: false,
        parseAttributeValue: false,
        isArray: (tagName) => tagName === 'Message',
      }).parse(text) as unknown;
    } catch (error) {
      throw new SyncError(`Amazon report ${definition.name} returned invalid XML.`, { cause: error }, 'transient_error');
    }
    const envelopeRows = amazonSpGet(parsed, ['AmazonEnvelope', 'Message']);
    if (envelopeRows !== undefined) {
      return amazonSpArray(envelopeRows).map((message) => {
        const orderReport = amazonSpGet(message, ['OrderReport']);
        return isSpObject(orderReport) ? orderReport : message;
      });
    }
    return amazonSpExtractReportRows(parsed, definition.responsePath);
  }

  const firstCharacter = text.trimStart()[0];
  if (firstCharacter === '{' || firstCharacter === '[') {
    const parsed = parseJsonResponse(text, `Amazon report ${definition.name}`, 'transient_error');
    return amazonSpExtractReportRows(parsed, definition.responsePath);
  }
  return parseAmazonSpDelimitedReport(text, definition);
}

function parseAmazonSpDelimitedReport(text: string, definition: AmazonSpStreamDefinition): JsonObject[] {
  const parser = new CsvRowParser(`Amazon Seller Partner ${definition.name}`, '\t');
  let table: string[][];
  try {
    table = [...parser.push(text), ...parser.finish()];
  } catch (error) {
    throw new SyncError(`Amazon report ${definition.name} could not be parsed as tab-separated data.`, { cause: error }, 'transient_error');
  }
  const nonEmptyRows = table.filter((row) => row.some((cell) => cell.trim().length > 0));
  if (nonEmptyRows.length < 2) return [];
  if (definition.name === 'GET_SELLER_FEEDBACK_DATA') {
    const normalizedHeaders = ['date', 'rating', 'comments', 'response', 'order_id', 'rater_email'];
    const rows = nonEmptyRows.slice(1);
    return rows.map((row) => Object.fromEntries(
      normalizedHeaders.map((header, index) => [header, row[index] ?? '']),
    ) as JsonObject);
  }
  const headers = nonEmptyRows[0]!.map((header, index) => (index === 0 ? header.replace(/^\uFEFF/u, '') : header));
  return nonEmptyRows.slice(1).map((cells) => {
    const row: JsonObject = {};
    for (let index = 0; index < headers.length; index += 1) {
      const key = headers[index]?.trim();
      if (key !== undefined && key.length > 0) setJsonProperty(row, key, cells[index] ?? '');
    }
    return row;
  });
}

function amazonSpExtractReportRows(value: unknown, responsePath?: string[]): JsonObject[] {
  const selected = responsePath === undefined ? value : amazonSpGet(value, responsePath);
  if (selected !== undefined) {
    if (Array.isArray(selected)) return selected.filter(isSpObject);
    if (isSpObject(selected)) return [selected];
  }
  const nested = amazonSpFindObjectArray(value);
  if (nested !== undefined) return nested;
  return isSpObject(value) ? [value] : [];
}

function amazonSpFindObjectArray(value: unknown, depth = 0): JsonObject[] | undefined {
  if (depth > 8 || !isSpObject(value)) return undefined;
  for (const entry of Object.values(value)) {
    if (Array.isArray(entry) && entry.some(isSpObject)) return entry.filter(isSpObject);
  }
  for (const entry of Object.values(value)) {
    const found = amazonSpFindObjectArray(entry, depth + 1);
    if (found !== undefined) return found;
  }
  return undefined;
}

function amazonSpPayload(value: unknown): JsonObject {
  return isSpObject(value) && isSpObject(value.payload) ? value.payload : isSpObject(value) ? value : {};
}

function amazonSpNextToken(value: unknown): string | undefined {
  const payload = amazonSpPayload(value);
  return stringValue(payload.NextToken)
    ?? stringValue(amazonSpGet(payload, ['pagination', 'nextToken']));
}

function trackAmazonSpNextToken(
  token: string | undefined,
  seenTokens: Set<string>,
  streamName: string,
): string | undefined {
  if (token === undefined) return undefined;
  if (seenTokens.has(token)) {
    throw new SyncError(
      'Amazon SP-API stream ' + streamName + ' returned a repeated pagination token.',
      undefined,
      'transient_error',
    );
  }
  seenTokens.add(token);
  return token;
}

function amazonSpGet(value: unknown, path: string[]): unknown {
  let current: unknown = value;
  for (const segment of path) {
    if (!isSpObject(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function amazonSpArray(value: unknown): JsonObject[] {
  if (Array.isArray(value)) return value.filter(isSpObject);
  return isSpObject(value) ? [value] : [];
}

function jsonObjectArray(value: unknown): JsonObject[] {
  return Array.isArray(value) ? value.filter(isSpObject) : [];
}

function isSpObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim().length > 0 ? value : undefined;
}

function stringArray(value: unknown): string[] {
  if (Array.isArray(value)) return value.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
  if (typeof value !== 'string') return [];
  try {
    const parsed: unknown = JSON.parse(value);
    if (Array.isArray(parsed)) return parsed.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
  } catch {
    return value.split(',').map((entry) => entry.trim()).filter((entry) => entry.length > 0);
  }
  return [];
}

function integerValue(value: unknown, fallback: number): number {
  const parsed = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN;
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : fallback;
}

function amazonSpPageLimit(streamName: string): SyncError {
  return new SyncError(
    `Amazon Seller Partner stream ${streamName} exceeded its page limit.`,
    undefined,
    'transient_error',
  );
}

async function waitForAmazonSp(milliseconds: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timeout);
      signal?.removeEventListener('abort', abort);
      reject(signal?.reason ?? new DOMException('The operation was aborted', 'AbortError'));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function amazonSpSchema(fields: string[]): AirbyteJsonSchema {
  const properties: JsonObject = {};
  for (const field of new Set(fields)) setJsonProperty(properties, field, { type: ['null', 'string'] });
  return { type: 'object', additionalProperties: true, properties };
}
