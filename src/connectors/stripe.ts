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

const STRIPE_API_VERSION = '2022-11-15';
const DEFAULT_PAGE_SIZE = 100;
const DEFAULT_LOOKBACK_DAYS = 1;
const DEFAULT_CALL_RATE = 10;
const STRIPE_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 8,
  maxTimeMs: 15 * 60 * 1_000,
  resolve: ({ response }) => {
    if (response === undefined) return { action: 'RETRY' };
    if (response.status >= 200 && response.status < 300) return { action: 'SUCCESS' };
    if (response.status === 429) {
      return { action: 'RATE_LIMITED', backoffMs: stripeRetryAfterMs(response) };
    }
    if (response.status >= 500 && response.status < 600) return { action: 'RETRY' };
    return { action: 'FAIL' };
  },
};

const stripeSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/stripe',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['api_key', 'start_date'],
    additionalProperties: false,
    properties: {
      api_key: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Stripe restricted API key with read access to the selected resources.',
      },
      start_date: {
        type: 'string',
        format: 'date-time',
        description: 'Initial lower bound for incremental streams in ISO 8601 format.',
      },
      account_id: {
        type: 'string',
        pattern: '^acct_[A-Za-z0-9]+$',
        description: 'Optional connected account ID sent with the Stripe-Account header.',
      },
      api_base_url: {
        type: 'string',
        format: 'uri',
        default: 'https://api.stripe.com/v1/',
        description: 'Stripe API base URL.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow API requests to use HTTP for trusted private or local endpoints.',
      },
      stripe_api_version: {
        type: 'string',
        default: STRIPE_API_VERSION,
        description: 'Stripe API version sent with each request.',
      },
      lookback_window_days: {
        type: 'integer',
        minimum: 0,
        default: DEFAULT_LOOKBACK_DAYS,
        description: 'Days to re-read before an incremental created cursor.',
      },
      page_size: {
        type: 'integer',
        minimum: 1,
        maximum: 100,
        default: DEFAULT_PAGE_SIZE,
        description: 'Number of records requested per Stripe API page.',
      },
      call_rate_limit_per_second: {
        type: 'integer',
        minimum: 1,
        maximum: 100,
        default: DEFAULT_CALL_RATE,
        description: 'Maximum API request rate for this source.',
      },
    },
  },
};

export interface StripeSourceOptions {
  fetcher?: typeof fetch;
}

interface StripeStreamDefinition {
  name: string;
  endpoint: string;
  cursorField?: string[];
  queryParameters?: Record<string, HttpRequestParameterValue>;
  objectResponse?: boolean;
}

class StripeRequestRateBudget implements HttpApiBudgetController {
  private nextRequestAt = 0;

  constructor(private readonly requestsPerSecond: number) {}

  async acquireCall(_input: string | URL, _init: RequestInit, signal?: AbortSignal): Promise<void> {
    const interval = 1_000 / this.requestsPerSecond;
    const now = Date.now();
    const scheduledAt = Math.max(now, this.nextRequestAt);
    this.nextRequestAt = scheduledAt + interval;
    const waitMs = scheduledAt - now;
    if (waitMs > 0) await waitForStripeRateLimit(waitMs, signal);
  }

  updateFromResponse(_input: string | URL, _init: RequestInit, response: Response): void {
    if (response.status === 429) {
      this.nextRequestAt = Math.max(this.nextRequestAt, Date.now() + stripeRetryAfterMs(response));
    }
  }
}

class StripeRateBudgets {
  private readonly budgets = new WeakMap<JsonObject, StripeRequestRateBudget>();

  attach(client: HttpClient, config: JsonObject): void {
    let budget = this.budgets.get(config);
    if (budget === undefined) {
      budget = new StripeRequestRateBudget(stripeCallRate(config));
      this.budgets.set(config, budget);
    }
    client.setApiBudget(config, budget);
  }
}

export class StripeSource extends HttpApiSource {
  constructor(options: StripeSourceOptions = {}) {
    const client = new HttpClient({
      ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
      maxRetries: STRIPE_ERROR_HANDLER.maxRetries,
      retryBaseDelayMs: 500,
      retryMaxDelayMs: 60_000,
    });
    const rateBudgets = new StripeRateBudgets();
    super({
      specification: stripeSourceSpecification,
      authenticator: new BearerTokenAuthenticator('api_key'),
      client,
      concurrencyLevel: 4,
      streams: () => createStripeStreams(client, rateBudgets),
    });
  }
}

function createStripeStreams(client: HttpClient, rateBudgets: StripeRateBudgets): HttpStream[] {
  const definitions: StripeStreamDefinition[] = [
    { name: 'account', endpoint: 'account', objectResponse: true },
    { name: 'charges', endpoint: 'charges', cursorField: ['created'] },
    { name: 'customers', endpoint: 'customers', cursorField: ['created'] },
    { name: 'invoices', endpoint: 'invoices', cursorField: ['created'] },
    { name: 'payment_intents', endpoint: 'payment_intents', cursorField: ['created'] },
    { name: 'payouts', endpoint: 'payouts', cursorField: ['created'] },
    { name: 'prices', endpoint: 'prices', cursorField: ['created'] },
    { name: 'products', endpoint: 'products', cursorField: ['created'] },
    { name: 'refunds', endpoint: 'refunds', cursorField: ['created'] },
    {
      name: 'subscriptions',
      endpoint: 'subscriptions',
      cursorField: ['created'],
      queryParameters: { status: 'all' },
    },
    { name: 'balance_transactions', endpoint: 'balance_transactions', cursorField: ['created'] },
    { name: 'events', endpoint: 'events', cursorField: ['created'] },
  ];
  return definitions.map((definition) => createStripeStream(definition, client, rateBudgets));
}

function createStripeStream(
  definition: StripeStreamDefinition,
  client: HttpClient,
  rateBudgets: StripeRateBudgets,
): HttpStream {
  const hasCursor = definition.cursorField !== undefined;
  return new HttpStream({
    name: definition.name,
    url: (context) => stripeApiUrl(context.config, definition.endpoint),
    jsonSchema: stripeSchema(),
    primaryKey: [['id']],
    ...(definition.cursorField === undefined ? {} : {
      cursorField: definition.cursorField,
      catalogCursorField: definition.cursorField,
      supportsIncremental: true,
      sourceDefinedCursor: true,
    }),
    requestHeaders: (context) => {
      rateBudgets.attach(client, context.config);
      const headers = new Headers({
        'stripe-version': stripeApiVersion(context.config),
      });
      if (typeof context.config.account_id === 'string') {
        headers.set('stripe-account', context.config.account_id);
      }
      return headers;
    },
    requestParams: (context) => {
      const params: Record<string, HttpRequestParameterValue> = {
        limit: stripePageSize(context.config),
        ...definition.queryParameters,
      };
      const startingAfter = context.nextPageToken?.starting_after;
      if (typeof startingAfter === 'string') params.starting_after = startingAfter;
      if (hasCursor && context.syncMode === 'incremental') {
        params['created[gte]'] = stripeCursorLowerBound(context);
      }
      return params;
    },
    parseResponse: (body) => definition.objectResponse
      ? [stripeObject(body, definition.name)]
      : stripeRecords(body, definition.name),
    nextPageToken: (body, _response, _context, records) => {
      if (definition.objectResponse || !isJsonObject(body) || body.has_more !== true) return undefined;
      const lastId = records.at(-1)?.id;
      if (typeof lastId !== 'string' || lastId.length === 0) {
        throw new ConfigurationError(`Stripe ${definition.name} response has more records but no final record ID`);
      }
      return { starting_after: lastId };
    },
    errorHandler: STRIPE_ERROR_HANDLER,
  });
}

function stripeSchema(): AirbyteJsonSchema {
  return {
    type: 'object',
    properties: {
      id: { type: 'string' },
      object: { type: 'string' },
      created: { type: 'integer' },
      livemode: { type: 'boolean' },
    },
    additionalProperties: true,
  };
}

function stripeApiUrl(config: JsonObject, endpoint: string): URL {
  const value = config.api_base_url;
  const baseValue = typeof value === 'string' && value.trim().length > 0
    ? value.trim()
    : 'https://api.stripe.com/v1/';
  let base: URL;
  try {
    base = new URL(baseValue);
  } catch {
    throw new ConfigurationError('Stripe api_base_url must be an absolute URL');
  }
  assertSecureApiUrl(base, config, 'Stripe api_base_url');
  if ((base.protocol !== 'https:' && base.protocol !== 'http:')
    || base.username.length > 0 || base.password.length > 0 || base.search.length > 0 || base.hash.length > 0) {
    throw new ConfigurationError('Stripe api_base_url must be an HTTP or HTTPS base URL without credentials, query, or fragment');
  }
  if (!base.pathname.endsWith('/')) base.pathname += '/';
  return new URL(endpoint, base);
}

function stripeApiVersion(config: JsonObject): string {
  const value = config.stripe_api_version === undefined ? STRIPE_API_VERSION : config.stripe_api_version;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError('Stripe stripe_api_version must be a non-empty string');
  }
  return value;
}

function stripePageSize(config: JsonObject): number {
  const value = config.page_size === undefined ? DEFAULT_PAGE_SIZE : config.page_size;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 100) {
    throw new ConfigurationError('Stripe page_size must be an integer between 1 and 100');
  }
  return value;
}

function stripeCallRate(config: JsonObject): number {
  const value = config.call_rate_limit_per_second === undefined
    ? DEFAULT_CALL_RATE
    : config.call_rate_limit_per_second;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 100) {
    throw new ConfigurationError('Stripe call_rate_limit_per_second must be an integer between 1 and 100');
  }
  return value;
}

function stripeCursorLowerBound(context: HttpRequestContext): number {
  const saved = context.streamState.created;
  const startDate = context.config.start_date;
  const timestamp = typeof saved === 'number'
    ? saved
    : typeof startDate === 'string' ? Math.floor(Date.parse(startDate) / 1_000) : Number.NaN;
  if (!Number.isFinite(timestamp) || timestamp < 0) {
    throw new ConfigurationError('Stripe start_date and saved created cursors must be valid dates');
  }
  const lookback = context.config.lookback_window_days === undefined
    ? DEFAULT_LOOKBACK_DAYS
    : context.config.lookback_window_days;
  if (typeof lookback !== 'number' || !Number.isSafeInteger(lookback) || lookback < 0) {
    throw new ConfigurationError('Stripe lookback_window_days must be a non-negative integer');
  }
  return Math.max(0, Math.floor(timestamp - lookback * 86_400));
}

function stripeRecords(body: unknown, streamName: string): JsonObject[] {
  if (!isJsonObject(body) || !Array.isArray(body.data)) {
    throw new ConfigurationError(`Stripe ${streamName} response must contain a data array`);
  }
  return body.data.map((record) => {
    if (!isJsonObject(record)) throw new ConfigurationError(`Stripe ${streamName} response contains a non-object record`);
    return record;
  });
}

function stripeObject(body: unknown, streamName: string): JsonObject {
  if (!isJsonObject(body) || typeof body.id !== 'string') {
    throw new ConfigurationError(`Stripe ${streamName} response must be an object with an ID`);
  }
  return body;
}

function stripeRetryAfterMs(response: Response): number {
  const header = response.headers.get('retry-after');
  if (header !== null) {
    const seconds = Number(header);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
    const date = Date.parse(header);
    if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  }
  return 1_000;
}

function waitForStripeRateLimit(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('Stripe request was aborted'));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(signal?.reason ?? new Error('Stripe request was aborted'));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
