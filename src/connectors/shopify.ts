import { ConfigurationError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  ApiKeyAuthenticator,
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

const DEFAULT_API_VERSION = '2026-10';
const DEFAULT_LOOKBACK_MINUTES = 5;
const DEFAULT_PAGE_SIZE = 100;
const SHOPIFY_RETRY_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 8,
  maxTimeMs: 30 * 60 * 1_000,
  resolve: ({ response }) => {
    if (response === undefined) return { action: 'RETRY' };
    if (response.status >= 200 && response.status < 300) return { action: 'SUCCESS' };
    if (response.status === 429) {
      const retryAfter = response.headers.get('retry-after');
      const seconds = retryAfter === null || retryAfter.trim().length === 0 ? Number.NaN : Number(retryAfter);
      const date = retryAfter === null ? Number.NaN : Date.parse(retryAfter);
      return {
        action: 'RATE_LIMITED',
        backoffMs: Number.isFinite(seconds) && seconds >= 0 ? seconds * 1_000
          : Number.isFinite(date) ? Math.max(0, date - Date.now()) : 1_000,
      };
    }
    if (response.status >= 500 && response.status < 600) return { action: 'RETRY' };
    return { action: 'FAIL' };
  },
};

const shopifySourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/shopify',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['shop', 'access_token', 'start_date'],
    additionalProperties: false,
    properties: {
      shop: {
        type: 'string',
        minLength: 1,
        pattern: '^[a-z0-9][a-z0-9-]*\\.myshopify\\.com$',
        description: 'Shopify store domain, such as example.myshopify.com.',
      },
      access_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Shopify Admin API access token for a custom app.',
      },
      start_date: {
        type: 'string',
        minLength: 1,
        format: 'date-time',
        description: 'Initial lower bound for incremental streams in ISO 8601 format.',
      },
      api_version: {
        type: 'string',
        pattern: '^20[0-9]{2}-(01|04|07|10)$',
        default: DEFAULT_API_VERSION,
        description: 'Shopify Admin GraphQL API version.',
      },
      lookback_window_minutes: {
        type: 'integer',
        minimum: 0,
        default: DEFAULT_LOOKBACK_MINUTES,
        description: 'Minutes to re-read before an incremental cursor.',
      },
      page_size: {
        type: 'integer',
        minimum: 1,
        maximum: 250,
        default: DEFAULT_PAGE_SIZE,
        description: 'Number of records requested per GraphQL page.',
      },
    },
  },
};

export interface ShopifySourceOptions {
  fetcher?: typeof fetch;
}

interface ShopifyStreamDefinition {
  name: string;
  kind: 'single' | 'connection' | 'rest';
  field?: string;
  selection: string;
  incremental: boolean;
  searchable?: boolean;
  sortKey?: string;
  fixedArguments?: string[];
  restPath?: string;
  responseField?: string;
  cursorField?: string;
  filterField?: string;
  orderField?: string;
  initialParams?: Record<string, string | number | boolean>;
}

class ShopifyGraphqlCostBudget implements HttpApiBudgetController {
  private available = 1_000;
  private maximum = 1_000;
  private restoreRate = 50;
  private updatedAt = Date.now();

  async acquireCall(_input: string | URL, _init: RequestInit, signal?: AbortSignal): Promise<void> {
    const reservation = Math.min(100, this.maximum);
    while (true) {
      if (signal?.aborted) throw signal.reason ?? new Error('Shopify GraphQL request was aborted');
      this.restoreAvailable();
      if (this.available >= reservation) {
        this.available -= reservation;
        return;
      }
      const waitMs = Math.max(50, Math.ceil((reservation - this.available) / this.restoreRate * 1_000));
      await waitForShopifyBudget(waitMs, signal);
    }
  }

  async updateFromResponse(_input: string | URL, _init: RequestInit, response: Response): Promise<void> {
    const body: unknown = await response.clone().json().catch(() => undefined);
    const cost = readObjectPath(body, ['extensions', 'cost']);
    const status = cost === undefined ? undefined : readObjectPath(cost, ['throttleStatus']);
    if (status === undefined) return;
    const current = status.currentlyAvailable;
    const maximum = status.maximumAvailable;
    const restore = status.restoreRate;
    if (typeof current === 'number' && Number.isFinite(current)) this.available = Math.max(0, current);
    if (typeof maximum === 'number' && Number.isFinite(maximum) && maximum > 0) {
      this.maximum = maximum;
      this.available = Math.min(this.available, maximum);
    }
    if (typeof restore === 'number' && Number.isFinite(restore) && restore > 0) this.restoreRate = restore;
    this.updatedAt = Date.now();
  }

  private restoreAvailable(): void {
    const now = Date.now();
    this.available = Math.min(this.maximum, this.available + (now - this.updatedAt) / 1_000 * this.restoreRate);
    this.updatedAt = now;
  }
}

class ShopifyGraphqlBudgets {
  private readonly budgets = new WeakMap<JsonObject, ShopifyGraphqlCostBudget>();

  attach(client: HttpClient, configuration: JsonObject): void {
    let budget = this.budgets.get(configuration);
    if (budget === undefined) {
      budget = new ShopifyGraphqlCostBudget();
      this.budgets.set(configuration, budget);
    }
    client.setApiBudget(configuration, budget);
  }
}

export class ShopifySource extends HttpApiSource {
  constructor(options: ShopifySourceOptions = {}) {
    const client = new HttpClient({
      ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
      maxRetries: SHOPIFY_RETRY_HANDLER.maxRetries,
      retryBaseDelayMs: 500,
      retryMaxDelayMs: 30_000,
    });
    const budgets = new ShopifyGraphqlBudgets();
    super({
      specification: shopifySourceSpecification,
      authenticator: new ApiKeyAuthenticator('access_token', 'X-Shopify-Access-Token'),
      client,
      concurrencyLevel: 1,
      streams: () => createShopifyStreams(client, budgets),
    });
  }
}

function createShopifyStreams(client: HttpClient, budgets: ShopifyGraphqlBudgets): HttpStream[] {
  const definitions: ShopifyStreamDefinition[] = [
    {
      name: 'shop',
      kind: 'single',
      incremental: false,
      selection: 'id name myshopifyDomain currencyCode ianaTimezone timezoneAbbreviation',
    },
    {
      name: 'orders',
      kind: 'connection',
      field: 'orders',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: [
        'id legacyResourceId name email phone currencyCode createdAt updatedAt processedAt cancelledAt closedAt',
        'displayFinancialStatus displayFulfillmentStatus test tags',
        'subtotalPriceSet { shopMoney { amount currencyCode } }',
        'totalPriceSet { shopMoney { amount currencyCode } }',
        'shippingAddress { address1 city provinceCode zip countryCodeV2 }',
      ].join(' '),
    },
    {
      name: 'customers',
      kind: 'connection',
      field: 'customers',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: [
        'id legacyResourceId createdAt updatedAt displayName email phone firstName lastName state',
        'verifiedEmail taxExempt tags numberOfOrders',
        'amountSpent { amount currencyCode }',
        'defaultAddress { address1 address2 city company country countryCodeV2 province provinceCode zip phone name }',
      ].join(' '),
    },
    {
      name: 'products',
      kind: 'connection',
      field: 'products',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: [
        'id legacyResourceId title handle descriptionHtml productType vendor status tags createdAt updatedAt publishedAt onlineStoreUrl',
        'priceRangeV2 { minVariantPrice { amount currencyCode } maxVariantPrice { amount currencyCode } }',
      ].join(' '),
    },
    {
      name: 'articles',
      kind: 'connection',
      field: 'articles',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: 'id legacyResourceId title handle body summary isPublished publishedAt createdAt updatedAt tags blog { id title handle }',
    },
    {
      name: 'blogs',
      kind: 'connection',
      field: 'blogs',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: 'id legacyResourceId title handle commentPolicy createdAt updatedAt',
    },
    {
      name: 'collections',
      kind: 'connection',
      field: 'collections',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: 'id legacyResourceId title handle description descriptionHtml updatedAt sortOrder templateSuffix',
    },
    {
      name: 'draft_orders',
      kind: 'connection',
      field: 'draftOrders',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: [
        'id legacyResourceId name email phone currencyCode createdAt updatedAt completedAt invoiceSentAt status note taxesIncluded taxExempt',
        'subtotalPriceSet { shopMoney { amount currencyCode } } totalPriceSet { shopMoney { amount currencyCode } }',
        'customer { id legacyResourceId email firstName lastName }',
      ].join(' '),
    },
    {
      name: 'locations',
      kind: 'connection',
      field: 'locations',
      incremental: false,
      fixedArguments: ['includeInactive: true', 'includeLegacy: true'],
      selection: 'id legacyResourceId name isActive fulfillsOnlineOrders hasActiveInventory createdAt updatedAt address { address1 address2 city provinceCode zip countryCode }',
    },
    {
      name: 'pages',
      kind: 'connection',
      field: 'pages',
      incremental: true,
      searchable: true,
      sortKey: 'UPDATED_AT',
      selection: 'id legacyResourceId title handle body bodySummary isPublished publishedAt createdAt updatedAt',
    },
    {
      name: 'abandoned_checkouts',
      kind: 'rest',
      restPath: 'checkouts.json',
      responseField: 'checkouts',
      incremental: true,
      cursorField: 'updated_at',
      filterField: 'updated_at_min',
      orderField: 'updated_at',
      initialParams: { status: 'any' },
      selection: '',
    },
    {
      name: 'balance_transactions',
      kind: 'rest',
      restPath: 'shopify_payments/balance/transactions.json',
      responseField: 'transactions',
      incremental: true,
      cursorField: 'id',
      filterField: 'since_id',
      orderField: 'id',
      selection: '',
    },
    {
      name: 'collects',
      kind: 'rest',
      restPath: 'collects.json',
      responseField: 'collects',
      incremental: true,
      cursorField: 'id',
      filterField: 'since_id',
      orderField: 'id',
      selection: '',
    },
    {
      name: 'custom_collections',
      kind: 'rest',
      restPath: 'custom_collections.json',
      responseField: 'custom_collections',
      incremental: true,
      cursorField: 'updated_at',
      filterField: 'updated_at_min',
      orderField: 'updated_at',
      selection: '',
    },
    {
      name: 'disputes',
      kind: 'rest',
      restPath: 'shopify_payments/disputes.json',
      responseField: 'disputes',
      incremental: true,
      cursorField: 'id',
      filterField: 'since_id',
      orderField: 'id',
      selection: '',
    },
    {
      name: 'price_rules',
      kind: 'rest',
      restPath: 'price_rules.json',
      responseField: 'price_rules',
      incremental: true,
      cursorField: 'updated_at',
      filterField: 'updated_at_min',
      orderField: 'updated_at',
      selection: '',
    },
    {
      name: 'smart_collections',
      kind: 'rest',
      restPath: 'smart_collections.json',
      responseField: 'smart_collections',
      incremental: true,
      cursorField: 'updated_at',
      filterField: 'updated_at_min',
      orderField: 'updated_at',
      selection: '',
    },
    {
      name: 'tender_transactions',
      kind: 'rest',
      restPath: 'tender_transactions.json',
      responseField: 'tender_transactions',
      incremental: true,
      cursorField: 'processed_at',
      filterField: 'processed_at_min',
      orderField: 'processed_at',
      selection: '',
    },
  ];
  return definitions.map((definition) => createShopifyStream(definition, client, budgets));
}

function createShopifyStream(
  definition: ShopifyStreamDefinition,
  client: HttpClient,
  budgets: ShopifyGraphqlBudgets,
): HttpStream {
  const cursorField = [definition.cursorField ?? 'updatedAt'];
  const connectionQuery = definition.kind === 'connection' ? shopifyPageQuery(definition) : undefined;
  const shopQuery = definition.kind === 'single' ? `query ShopifyShop { shop { ${definition.selection} } }` : undefined;
  return new HttpStream({
    name: definition.name,
    url: (context) => definition.kind === 'rest'
      ? shopifyRestUrl(context.config, definition.restPath)
      : shopifyGraphqlUrl(context.config),
    jsonSchema: shopifySchema(definition),
    primaryKey: [['id']],
    ...(definition.incremental ? {
      cursorField,
      catalogCursorField: cursorField,
      supportsIncremental: true,
      sourceDefinedCursor: true,
    } : {}),
    requestMethod: () => definition.kind === 'rest' ? 'GET' : 'POST',
    retryable: true,
    requestHeaders: () => definition.kind === 'rest' ? {} : { 'content-type': 'application/json' },
    requestParams: (context) => definition.kind === 'rest'
      ? shopifyRestRequestParams(definition, context)
      : {},
    requestBody: (context) => {
      if (definition.kind === 'rest') return undefined;
      budgets.attach(client, context.config);
      if (definition.kind === 'single') return { query: shopQuery ?? '' };
      const pageSize = shopifyPageSize(context.config);
      const after = context.nextPageToken?.cursor;
      const search = definition.searchable
        ? context.syncMode === 'incremental' && definition.incremental
          ? `updated_at:>=${shopifyCursorLowerBound(context)}`
          : null
        : undefined;
      return {
        query: connectionQuery ?? '',
        variables: {
          first: pageSize,
          after: typeof after === 'string' ? after : null,
          ...(search === undefined ? {} : { search }),
        },
      };
    },
    parseResponse: (body) => definition.kind === 'rest'
      ? shopifyRestRecords(body, definition.responseField)
      : definition.kind === 'connection'
        ? shopifyConnectionRecords(body, definition.name)
        : [shopifyShopRecord(body)],
    nextPageToken: (body, response, context) => {
      if (definition.kind === 'rest') return shopifyRestNextPageToken(response, definition, context.config);
      if (definition.kind === 'single') return undefined;
      const connection = shopifyConnection(body, definition.name);
      const pageInfo = connection.pageInfo;
      if (!isJsonObject(pageInfo) || pageInfo.hasNextPage !== true) return undefined;
      if (typeof pageInfo.endCursor !== 'string' || pageInfo.endCursor.length === 0) {
        throw new ConfigurationError(`Shopify ${definition.name} response is missing pageInfo.endCursor`);
      }
      return { cursor: pageInfo.endCursor };
    },
    errorHandler: SHOPIFY_RETRY_HANDLER,
    ...(definition.cursorField === 'id' ? {
      compareCursorValues: (left, right) => Number(left) - Number(right),
    } : {}),
  });
}

function shopifyPageQuery(definition: ShopifyStreamDefinition): string {
  if (definition.kind !== 'connection' || definition.field === undefined) {
    throw new ConfigurationError(`Shopify stream ${definition.name} needs a GraphQL connection field`);
  }
  const variables = ['$first: Int!', '$after: String'];
  const argumentsList = ['first: $first', 'after: $after'];
  if (definition.searchable) {
    variables.push('$search: String');
    argumentsList.push('query: $search');
  }
  if (definition.sortKey !== undefined) argumentsList.push(`sortKey: ${definition.sortKey}`);
  if (definition.fixedArguments !== undefined) argumentsList.push(...definition.fixedArguments);
  return `query ShopifyPage(${variables.join(', ')}) { ${definition.name}: ${definition.field}(${argumentsList.join(', ')}) { edges { cursor node { ${definition.selection} } } pageInfo { hasNextPage endCursor } } }`;
}

function shopifySchema(definition: ShopifyStreamDefinition): AirbyteJsonSchema {
  const properties: JsonObject = {
    id: { type: ['null', 'string', 'number'] },
    name: { type: 'string' },
    title: { type: 'string' },
    createdAt: { type: 'string', format: 'date-time' },
    updatedAt: { type: 'string', format: 'date-time' },
    created_at: { type: ['null', 'string'], format: 'date-time' },
    updated_at: { type: ['null', 'string'], format: 'date-time' },
    processed_at: { type: ['null', 'string'], format: 'date-time' },
  };
  if (definition.cursorField !== undefined) {
    setJsonProperty(properties, definition.cursorField, definition.cursorField === 'id'
      ? { type: ['null', 'string', 'number'] }
      : { type: ['null', 'string'], format: 'date-time' });
  }
  return {
    type: 'object',
    properties,
    additionalProperties: true,
  };
}

function shopifyRestUrl(config: JsonObject, restPath: string | undefined): URL {
  if (restPath === undefined) throw new ConfigurationError('Shopify REST stream is missing its resource path');
  const url = shopifyGraphqlUrl(config);
  const prefix = url.pathname.slice(0, url.pathname.lastIndexOf('/') + 1);
  url.pathname = `${prefix}${restPath}`;
  url.search = '';
  return url;
}

function shopifyRestRequestParams(
  definition: ShopifyStreamDefinition,
  context: HttpRequestContext,
): Record<string, HttpRequestParameterValue> {
  const pageQuery = context.nextPageToken?.query;
  if (isJsonObject(pageQuery)) {
    const params = Object.create(null) as Record<string, HttpRequestParameterValue>;
    for (const [name, value] of Object.entries(pageQuery)) {
      if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
        params[name] = value;
      }
    }
    return params;
  }

  const params = Object.assign(Object.create(null) as Record<string, HttpRequestParameterValue>, {
    limit: shopifyPageSize(context.config),
  });
  if (definition.orderField !== undefined) params.order = `${definition.orderField} asc`;
  if (definition.filterField !== undefined) {
    const saved = context.syncMode === 'incremental' && definition.incremental
      && Object.hasOwn(context.streamState, definition.cursorField ?? 'updatedAt')
      ? context.streamState[definition.cursorField ?? 'updatedAt']
      : undefined;
    if (definition.filterField === 'since_id') {
      params[definition.filterField] = typeof saved === 'string' || typeof saved === 'number' ? saved : 0;
    } else {
      const start = typeof saved === 'string'
        ? saved
        : typeof context.config.start_date === 'string'
          ? context.config.start_date
          : undefined;
      if (start !== undefined) params[definition.filterField] = start;
    }
  }
  Object.assign(params, definition.initialParams);
  return params;
}

function shopifyRestRecords(body: unknown, responseField: string | undefined): JsonObject[] {
  if (responseField === undefined || !isJsonObject(body)) {
    throw new ConfigurationError('Shopify REST response is missing its resource field');
  }
  const records = Object.hasOwn(body, responseField) ? body[responseField] : undefined;
  if (!Array.isArray(records)) throw new ConfigurationError(`Shopify REST response is missing ${responseField}`);
  return records.filter(isJsonObject);
}

function shopifyRestNextPageToken(
  response: Response,
  definition: ShopifyStreamDefinition,
  config: JsonObject,
): JsonObject | undefined {
  const link = response.headers.get('link');
  if (link === null) return undefined;
  const next = /<([^>]+)>;\s*rel="?next"?/iu.exec(link)?.[1];
  if (next === undefined) return undefined;
  const url = new URL(next, response.url || shopifyRestUrl(config, definition.restPath));
  const query: JsonObject = {};
  url.searchParams.forEach((value, name) => { setJsonProperty(query, name, value); });
  return { query };
}

function shopifyGraphqlUrl(config: JsonObject): URL {
  const shop = config.shop;
  if (typeof shop !== 'string' || !/^[a-z0-9][a-z0-9-]*\.myshopify\.com$/u.test(shop)) {
    throw new ConfigurationError('Shopify shop must be a store domain such as example.myshopify.com');
  }
  const version = config.api_version === undefined ? DEFAULT_API_VERSION : config.api_version;
  if (typeof version !== 'string' || !/^20[0-9]{2}-(01|04|07|10)$/u.test(version)) {
    throw new ConfigurationError('Shopify api_version must use the YYYY-MM quarterly version format');
  }
  return new URL(`https://${shop}/admin/api/${version}/graphql.json`);
}

function shopifyPageSize(config: JsonObject): number {
  const value = config.page_size === undefined ? DEFAULT_PAGE_SIZE : config.page_size;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 250) {
    throw new ConfigurationError('Shopify page_size must be an integer between 1 and 250');
  }
  return value;
}

function shopifyCursorLowerBound(context: HttpRequestContext): string {
  const saved = context.streamState.updatedAt;
  const value = typeof saved === 'string' ? saved : context.config.start_date;
  if (typeof value !== 'string' || !Number.isFinite(Date.parse(value))) {
    throw new ConfigurationError('Shopify start_date and saved cursors must be valid ISO 8601 dates');
  }
  const lookback = context.config.lookback_window_minutes === undefined
    ? DEFAULT_LOOKBACK_MINUTES
    : context.config.lookback_window_minutes;
  if (typeof lookback !== 'number' || !Number.isSafeInteger(lookback) || lookback < 0) {
    throw new ConfigurationError('Shopify lookback_window_minutes must be a non-negative integer');
  }
  return new Date(Date.parse(value) - lookback * 60_000).toISOString();
}

function shopifyConnectionRecords(body: unknown, name: string): JsonObject[] {
  const connection = shopifyConnection(body, name);
  if (!Array.isArray(connection.edges)) {
    throw new ConfigurationError(`Shopify ${name} response is missing its GraphQL edges`);
  }
  return connection.edges.map((edge) => {
    if (!isJsonObject(edge) || !isJsonObject(edge.node)) {
      throw new ConfigurationError(`Shopify ${name} response contains a GraphQL edge without a node`);
    }
    return edge.node;
  });
}

function shopifyShopRecord(body: unknown): JsonObject {
  const data = shopifyData(body);
  if (!isJsonObject(data.shop)) throw new ConfigurationError('Shopify GraphQL response is missing data.shop');
  return data.shop;
}

function shopifyConnection(body: unknown, name: string): JsonObject {
  const data = shopifyData(body);
  const connection = data[name];
  if (!isJsonObject(connection)) throw new ConfigurationError(`Shopify GraphQL response is missing data.${name}`);
  return connection;
}

function shopifyData(body: unknown): JsonObject {
  if (!isJsonObject(body)) throw new ConfigurationError('Shopify GraphQL response must be an object');
  if (Array.isArray(body.errors) && body.errors.length > 0) {
    const messages = body.errors
      .filter(isJsonObject)
      .map((error) => error.message)
      .filter((message): message is string => typeof message === 'string');
    throw new ConfigurationError(
      `Shopify GraphQL request returned errors${messages.length > 0 ? `: ${messages.join('; ')}` : ''}`,
    );
  }
  if (!isJsonObject(body.data)) throw new ConfigurationError('Shopify GraphQL response is missing data');
  return body.data;
}

function readObjectPath(value: unknown, path: string[]): JsonObject | undefined {
  let current: unknown = value;
  for (const part of path) {
    if (!isJsonObject(current) || !Object.hasOwn(current, part)) return undefined;
    current = current[part];
  }
  return isJsonObject(current) ? current : undefined;
}

function waitForShopifyBudget(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('Shopify GraphQL request was aborted'));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(signal?.reason ?? new Error('Shopify GraphQL request was aborted'));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
