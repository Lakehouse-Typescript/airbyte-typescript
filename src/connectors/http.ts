import { createHash } from 'node:crypto';
import { chmodSync, closeSync, mkdirSync, openSync } from 'node:fs';
import { resolve } from 'node:path';
import Database from 'better-sqlite3';
import { Agent } from 'undici';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { compareIsoDatetimes, hasInvalidIsoCalendarDate } from '../core/iso-datetime.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { httpCacheAge, httpCacheTiming, isHttpCacheFresh } from './http-cache-freshness.js';
import { readJsonText } from './json-response.js';
import { stateEnvelope } from '../protocol/messages.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteFailureType,
  AirbyteMessage,
  AirbyteRecordMessageFileReference,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteSyncMode,
  AirbyteStream,
  AirbyteJsonSchema,
  AirbyteTraceMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import {
  PageSizeReductionRequiredError,
  PaginationResetRequiredError,
  RequestWindowSplitRequiredError,
} from '../error-definitions.js';


const MAX_TIMER_DELAY_MS = 2_147_483_647;
const MAX_CACHED_RESPONSE_BYTES = 16 * 1024 * 1024;
export const DEFAULT_HTTP_RESPONSE_SIZE_BYTES = 128 * 1024 * 1024;
const MAX_MEMORY_CACHE_BYTES = 64 * 1024 * 1024;
const MAX_MEMORY_CACHE_ENTRIES = 256;
const MAX_PERSISTENT_CACHE_BYTES = 256 * 1024 * 1024;
const MAX_PERSISTENT_CACHE_ENTRIES = 4_096;

export interface HttpRequestContext {
  config: JsonObject;
  streamState: JsonObject;
  currentState?: JsonObject;
  streamPartition?: JsonObject;
  streamExtraFields?: JsonObject;
  configuredSchema?: AirbyteJsonSchema;
  cursorSlice?: JsonObject;
  cursorRange?: { start: number; end: number; exclusiveEnd?: boolean };
  stopPagination?: boolean;
  creationResponse?: unknown;
  pollingResponse?: unknown;
  downloadTarget?: unknown;
  syncMode?: AirbyteSyncMode;
  cursorField?: string[];
  pageNumber: number;
  pageRecordCount?: number;
  pageSizeOverride?: number;
  nextPageToken?: JsonObject;
  signal?: AbortSignal;
  requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter;
}

export interface HttpApiBudgetController {
  acquireCall(input: string | URL, init: RequestInit, signal?: AbortSignal): Promise<void>;
  updateFromResponse(input: string | URL, init: RequestInit, response: Response): void | Promise<void>;
}

export interface HttpQueryPropertiesContext {
  client: HttpClient;
  config: JsonObject;
  authenticator?: HttpAuthenticator;
  signal?: AbortSignal;
  requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter;
  configuredStream?: ConfiguredAirbyteStream;
}

export interface HttpQueryProperties {
  getPropertyChunks(context: HttpQueryPropertiesContext): string[][] | Promise<string[][]>;
  mergeKey?: string[];
}

export type HttpRequestParameterValue = string | number | boolean | Array<string | number | boolean>;

export interface HttpParseResult {
  records: JsonObject[];
  paginationRecordCount?: number;
  paginationBody?: unknown;
}

export interface HttpStreamingParseResult {
  records: AsyncIterable<JsonObject>;
  paginationRecordCount(): number;
}

export interface HttpAuthenticator {
  apply(headers: Headers, configuration: JsonObject): void | Promise<void>;
  refreshAfterRejection?(configuration: JsonObject, requestHeaders?: HeadersInit): void | Promise<void>;
  prepareAttempt?(
    input: string | URL,
    init: RequestInit,
    configuration: JsonObject,
    context: HttpRequestContext,
  ): RequestInit | void | Promise<RequestInit | void>;
  observeResponse?(
    input: string | URL,
    init: RequestInit,
    response: Response,
    context: HttpRequestContext,
  ): void | Promise<void>;
  retryWithoutBackoff?(
    input: string | URL,
    init: RequestInit,
    response: Response,
    context: HttpRequestContext,
  ): boolean | Promise<boolean>;
}

export interface HttpStreamSlice {
  partition?: JsonObject;
  extraFields?: JsonObject;
  dependencyState?: JsonObject;
  creationResponse?: unknown;
  pollingResponse?: unknown;
  downloadTarget?: unknown;
  cursorSlice?: JsonObject;
  cursorRange?: { start: number; end: number; exclusiveEnd?: boolean };
  afterCheck?: () => void | Promise<void>;
  afterSlice?: () => void | Promise<void>;
  onAbandon?: () => void | Promise<void>;
}

async function abandonHttpSlice(slice: HttpStreamSlice): Promise<void> {
  try {
    await slice.onAbandon?.();
  } catch {
    // Preserve the original read failure or cancellation.
  }
}

async function* trackHttpSlices(slices: AsyncIterable<HttpStreamSlice>): AsyncGenerator<HttpStreamSlice> {
  for await (const slice of slices) {
    let consumed = false;
    try {
      yield slice;
      consumed = true;
    } finally {
      if (!consumed) await abandonHttpSlice(slice);
    }
  }
}

export interface HttpPartitionProviderContext {
  client: HttpClient;
  config: JsonObject;
  initialState: JsonObject;
  authenticator?: HttpAuthenticator;
  signal?: AbortSignal;
  requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter;
  syncMode: AirbyteSyncMode;
  stateForStream?(name: string, namespace?: string | null): JsonObject;
  stateForPartition?(partition: JsonObject): JsonObject;
  globalCursorLookbackWindowMs?: number;
}

export interface HttpCustomRetrieverContext {
  client?: HttpClient;
  authenticator?: HttpAuthenticator;
  config: JsonObject;
  streamName: string;
  streamSlice: JsonObject;
  recordsSchema: AirbyteJsonSchema;
  configuredSchema?: AirbyteJsonSchema;
  streamState: JsonObject;
  syncMode: AirbyteSyncMode;
  cursorField?: string[];
  signal?: AbortSignal;
}

export type HttpCustomRecordIterable = Iterable<unknown> | AsyncIterable<unknown>;

export class BearerTokenAuthenticator implements HttpAuthenticator {
  constructor(private readonly tokenField: string, private readonly prefix = 'Bearer') {}

  apply(headers: Headers, configuration: JsonObject): void {
    const token = requiredConfigString(configuration, this.tokenField);
    headers.set('authorization', this.prefix.length === 0 ? token : `${this.prefix} ${token}`);
  }
}

export class ApiKeyAuthenticator implements HttpAuthenticator {
  constructor(
    private readonly apiKeyField: string,
    private readonly headerName: string,
    private readonly prefix = '',
  ) {
    if (headerName.trim().length === 0) throw new TypeError('API key headerName must not be empty');
  }

  apply(headers: Headers, configuration: JsonObject): void {
    const key = requiredConfigString(configuration, this.apiKeyField);
    headers.set(this.headerName, this.prefix + key);
  }
}

export class BasicAuthenticator implements HttpAuthenticator {
  constructor(private readonly usernameField: string, private readonly passwordField: string) {}

  apply(headers: Headers, configuration: JsonObject): void {
    const username = requiredConfigString(configuration, this.usernameField);
    const password = requiredConfigString(configuration, this.passwordField);
    headers.set('authorization', `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`);
  }
}

export type OAuth2GrantType = 'refresh_token' | 'client_credentials';
export type OAuth2ClientAuthentication = 'request_body' | 'basic_auth_header' | 'none';

export interface OAuth2TokenUpdate {
  accessToken: string;
  refreshToken?: string;
  expiresAt?: number;
}

export interface OAuth2AuthenticatorOptions {
  tokenUrl: string | ((configuration: JsonObject) => string | URL);
  clientIdField: string;
  clientSecretField?: string;
  grantType?: OAuth2GrantType;
  refreshTokenField?: string;
  clientAuthentication?: OAuth2ClientAuthentication;
  scopes?: string[];
  accessTokenField?: string;
  tokenExpiryDateField?: string;
  accessTokenName?: string;
  refreshTokenName?: string;
  expiresInName?: string;
  refreshRequestBody?: Record<string, string | number | boolean>
    | ((configuration: JsonObject) => Record<string, string | number | boolean>);
  refreshRequestHeaders?: HeadersInit | ((configuration: JsonObject) => HeadersInit);
  sendRefreshRequestAsQueryParams?: boolean;
  accessTokenPrefix?: string;
  refreshSkewMs?: number;
  client?: HttpClient;
  onTokenRefreshed?(update: OAuth2TokenUpdate): void | Promise<void>;
}

interface CachedOAuth2Token {
  accessToken: string;
  refreshToken?: string;
  expiresAt?: number;
}

/** Adds OAuth 2.0 bearer authentication and refreshes tokens before they expire. */
export class OAuth2Authenticator implements HttpAuthenticator {
  private readonly grantType: OAuth2GrantType;
  private readonly clientAuthentication: OAuth2ClientAuthentication;
  private readonly accessTokenName: string;
  private readonly refreshTokenName: string;
  private readonly expiresInName: string;
  private readonly accessTokenPrefix: string;
  private readonly refreshSkewMs: number;
  private readonly client: HttpClient;
  private readonly tokens = new WeakMap<JsonObject, CachedOAuth2Token>();
  private readonly pendingTokens = new WeakMap<JsonObject, Promise<CachedOAuth2Token>>();

  constructor(private readonly options: OAuth2AuthenticatorOptions) {
    if (options.clientIdField.trim().length === 0) throw new TypeError('clientIdField must not be empty');
    if (options.clientSecretField?.trim().length === 0) throw new TypeError('clientSecretField must not be empty');
    if (options.accessTokenField?.trim().length === 0) throw new TypeError('accessTokenField must not be empty');
    if (options.tokenExpiryDateField?.trim().length === 0) throw new TypeError('tokenExpiryDateField must not be empty');
    if (options.refreshTokenField?.trim().length === 0) throw new TypeError('refreshTokenField must not be empty');
    this.grantType = options.grantType ?? 'refresh_token';
    this.clientAuthentication = options.clientAuthentication ?? 'request_body';
    if (this.grantType !== 'refresh_token' && this.grantType !== 'client_credentials') {
      throw new TypeError(`Unsupported OAuth grant type ${String(this.grantType)}`);
    }
    if (!['request_body', 'basic_auth_header', 'none'].includes(this.clientAuthentication)) {
      throw new TypeError(`Unsupported OAuth client authentication method ${String(this.clientAuthentication)}`);
    }
    if (this.clientAuthentication === 'basic_auth_header' && options.clientSecretField === undefined) {
      throw new TypeError('clientSecretField is required for basic_auth_header authentication');
    }
    if (this.grantType === 'refresh_token'
      && (options.refreshTokenField === undefined || options.refreshTokenField.trim().length === 0)) {
      throw new TypeError('refreshTokenField is required for refresh_token grant');
    }
    this.accessTokenName = nonBlankOption(options.accessTokenName, 'access_token', 'accessTokenName');
    this.refreshTokenName = nonBlankOption(options.refreshTokenName, 'refresh_token', 'refreshTokenName');
    this.expiresInName = nonBlankOption(options.expiresInName, 'expires_in', 'expiresInName');
    this.accessTokenPrefix = options.accessTokenPrefix ?? 'Bearer';
    this.refreshSkewMs = nonNegativeInteger(options.refreshSkewMs, 60_000, 'refreshSkewMs');
    this.client = options.client ?? new HttpClient({ maxRetries: 0 });
    if (options.scopes?.some((scope) => scope.trim().length === 0)) {
      throw new TypeError('OAuth scopes must not be empty');
    }
  }

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    const token = await this.getToken(configuration);
    headers.set(
      'authorization',
      this.accessTokenPrefix.length === 0 ? token.accessToken : `${this.accessTokenPrefix} ${token.accessToken}`,
    );
  }

  async refreshAfterRejection(configuration: JsonObject, requestHeaders?: HeadersInit): Promise<void> {
    const sentAuthorization = new Headers(requestHeaders).get('authorization');
    const current = this.tokens.get(configuration) ?? this.initialToken(configuration);
    if (current !== undefined && sentAuthorization !== null) {
      const currentAuthorization = this.accessTokenPrefix.length === 0
        ? current.accessToken
        : `${this.accessTokenPrefix} ${current.accessToken}`;
      if (sentAuthorization !== currentAuthorization) return;
    }

    const pending = this.pendingTokens.get(configuration);
    if (pending !== undefined) {
      this.tokens.set(configuration, await pending);
      return;
    }

    const refresh = this.refreshToken(configuration, current);
    this.pendingTokens.set(configuration, refresh);
    try {
      this.tokens.set(configuration, await refresh);
    } finally {
      this.pendingTokens.delete(configuration);
    }
  }

  private async getToken(configuration: JsonObject): Promise<CachedOAuth2Token> {
    const cached = this.tokens.get(configuration) ?? this.initialToken(configuration);
    if (cached !== undefined && !this.isExpiring(cached)) {
      this.tokens.set(configuration, cached);
      return cached;
    }

    const pending = this.pendingTokens.get(configuration);
    if (pending !== undefined) return pending;

    const refresh = this.refreshToken(configuration, cached);
    this.pendingTokens.set(configuration, refresh);
    try {
      const token = await refresh;
      this.tokens.set(configuration, token);
      return token;
    } finally {
      this.pendingTokens.delete(configuration);
    }
  }

  private initialToken(configuration: JsonObject): CachedOAuth2Token | undefined {
    if (this.options.accessTokenField === undefined) return undefined;
    const accessToken = optionalConfigString(configuration, this.options.accessTokenField);
    if (accessToken === undefined) return undefined;
    const expiryValue = this.options.tokenExpiryDateField === undefined
      ? undefined
      : optionalConfigString(configuration, this.options.tokenExpiryDateField);
    const expiresAt = expiryValue === undefined ? undefined : Date.parse(expiryValue);
    if (expiresAt !== undefined && !Number.isFinite(expiresAt)) {
      throw new ConfigurationError(`Connector configuration field ${this.options.tokenExpiryDateField} must be a valid date`);
    }
    return { accessToken, ...(expiresAt === undefined ? {} : { expiresAt }) };
  }

  private async refreshToken(
    configuration: JsonObject,
    previous: CachedOAuth2Token | undefined,
  ): Promise<CachedOAuth2Token> {
    const clientId = requiredConfigString(configuration, this.options.clientIdField);
    const clientSecret = this.options.clientSecretField === undefined || this.clientAuthentication === 'none'
      ? undefined
      : requiredConfigString(configuration, this.options.clientSecretField);
    const refreshToken = this.grantType === 'refresh_token'
      ? previous?.refreshToken ?? requiredConfigString(configuration, this.options.refreshTokenField!)
      : undefined;
    const tokenUrl = this.resolveTokenUrl(configuration);
    const parameters = new URLSearchParams();
    const extraBody = typeof this.options.refreshRequestBody === 'function'
      ? this.options.refreshRequestBody(configuration)
      : this.options.refreshRequestBody;
    for (const [name, value] of Object.entries(extraBody ?? {})) parameters.set(name, String(value));
    parameters.set('grant_type', this.grantType);
    if (this.clientAuthentication !== 'basic_auth_header') parameters.set('client_id', clientId);
    if (clientSecret !== undefined && this.clientAuthentication === 'request_body') {
      parameters.set('client_secret', clientSecret);
    }
    if (refreshToken !== undefined) parameters.set('refresh_token', refreshToken);
    if (this.options.scopes !== undefined && this.options.scopes.length > 0) {
      parameters.set('scope', this.options.scopes.join(' '));
    }

    const requestUrl = new URL(tokenUrl);
    const headers = new Headers(typeof this.options.refreshRequestHeaders === 'function'
      ? this.options.refreshRequestHeaders(configuration)
      : this.options.refreshRequestHeaders);
    if (this.clientAuthentication === 'basic_auth_header' && clientSecret !== undefined) {
      headers.set('authorization', `Basic ${Buffer.from(`${clientId}:${clientSecret}`).toString('base64')}`);
    }
    let body: string | undefined;
    if (this.options.sendRefreshRequestAsQueryParams === true) {
      parameters.forEach((value, key) => requestUrl.searchParams.set(key, value));
    } else {
      if (!headers.has('content-type')) headers.set('content-type', 'application/x-www-form-urlencoded');
      body = parameters.toString();
    }

    const response = await this.client.send(requestUrl, {
      method: 'POST',
      headers,
      ...(body === undefined ? {} : { body }),
      redirect: 'error',
    }, { retryable: false });
    const responseBody = await parseJsonResponse(response);
    if (!isJsonObject(responseBody)) {
      throw new ConfigurationError('OAuth token endpoint must return a JSON object');
    }
    const accessToken = responseBody[this.accessTokenName];
    if (typeof accessToken !== 'string' || accessToken.length === 0) {
      throw new ConfigurationError(`OAuth token response must include ${this.accessTokenName}`);
    }
    const returnedRefreshToken = responseBody[this.refreshTokenName];
    if (returnedRefreshToken !== undefined && returnedRefreshToken !== null
      && (typeof returnedRefreshToken !== 'string' || returnedRefreshToken.length === 0)) {
      throw new ConfigurationError(`OAuth token response field ${this.refreshTokenName} must be a non-empty string`);
    }
    const expiresIn = responseBody[this.expiresInName];
    let expiresInSeconds: number | undefined;
    if (expiresIn !== undefined) {
      expiresInSeconds = typeof expiresIn === 'number'
        ? expiresIn
        : typeof expiresIn === 'string' && expiresIn.trim().length > 0 ? Number(expiresIn) : Number.NaN;
      if (!Number.isFinite(expiresInSeconds) || expiresInSeconds < 0) {
        throw new ConfigurationError(`OAuth token response field ${this.expiresInName} must be a non-negative number`);
      }
    }
    const expiresAt = expiresInSeconds === undefined ? undefined : Date.now() + expiresInSeconds * 1000;
    const token: CachedOAuth2Token = {
      accessToken,
      ...(typeof returnedRefreshToken === 'string'
        ? { refreshToken: returnedRefreshToken }
        : refreshToken === undefined ? {} : { refreshToken }),
      ...(expiresAt === undefined ? {} : { expiresAt }),
    };
    await this.options.onTokenRefreshed?.({
      accessToken: token.accessToken,
      ...(token.refreshToken === undefined ? {} : { refreshToken: token.refreshToken }),
      ...(token.expiresAt === undefined ? {} : { expiresAt: token.expiresAt }),
    });
    return token;
  }

  private resolveTokenUrl(configuration: JsonObject): URL {
    const value = typeof this.options.tokenUrl === 'function'
      ? this.options.tokenUrl(configuration)
      : this.options.tokenUrl;
    let url: URL;
    try {
      url = new URL(value);
    } catch {
      throw new ConfigurationError('OAuth tokenUrl must be an absolute URL');
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw new ConfigurationError('OAuth tokenUrl must use HTTP or HTTPS');
    }
    return url;
  }

  private isExpiring(token: CachedOAuth2Token): boolean {
    return token.expiresAt !== undefined && token.expiresAt - this.refreshSkewMs <= Date.now();
  }
}

export interface HttpClientOptions {
  fetcher?: typeof fetch;
  timeoutMs?: number;
  maxRetries?: number;
  retryBaseDelayMs?: number;
  retryMaxDelayMs?: number;
  maxResponseBytes?: number | null;
}

export interface HttpSendOptions {
  retryable?: boolean;
  useCache?: boolean;
  /** Cache lifetime follows this object and stays in memory. */
  cacheContext?: object;
  cacheScope?: string;
  maxResponseBytes?: number | null;
  connectTimeoutMs?: number;
  readTimeoutMs?: number;
  useTcpKeepalive?: boolean;
  streamResponse?: boolean;
  concurrencyLimiter?: HttpRequestConcurrencyLimiter;
  errorHandler?: HttpResponseErrorHandler;
  context?: HttpRequestContext;
  prepareAttempt?(
    input: string | URL,
    init: RequestInit,
    attempt: number,
  ): RequestInit | void | Promise<RequestInit | void>;
  refreshAuthentication?(
    input: string | URL,
    init: RequestInit,
    response: Response | undefined,
    attempt: number,
  ): void | Promise<void>;
  onRateLimited?(
    input: string | URL,
    init: RequestInit,
    response: Response | undefined,
    attempt: number,
  ): void | Promise<void>;
  observeResponse?(
    input: string | URL,
    init: RequestInit,
    response: Response,
    attempt: number,
  ): void | Promise<void>;
  retryWithoutBackoff?(
    input: string | URL,
    init: RequestInit,
    response: Response,
    attempt: number,
  ): boolean | Promise<boolean>;
}

export type HttpResponseAction =
  | 'SUCCESS'
  | 'FAIL'
  | 'IGNORE'
  | 'RETRY'
  | 'RATE_LIMITED'
  | 'REFRESH_TOKEN_THEN_RETRY'
  | 'REDUCE_PAGE_SIZE'
  | 'RESET_PAGINATION'
  | 'SPLIT_REQUEST_WINDOW';

export interface HttpResponseErrorContext {
  response?: Response;
  error?: unknown;
  context?: HttpRequestContext;
  attempt: number;
}

export interface HttpResponseErrorResolution {
  action: HttpResponseAction;
  message?: string;
  failureType?: AirbyteFailureType;
  backoffMs?: number;
}

export interface HttpResponseErrorHandler {
  maxRetries: number;
  maxTimeMs: number;
  resolve(context: HttpResponseErrorContext): HttpResponseErrorResolution | Promise<HttpResponseErrorResolution>;
}

export interface HttpSendResult {
  response: Response;
  ignored: boolean;
}

export interface HttpRequestConcurrencyLimiter {
  acquire(signal?: AbortSignal): Promise<() => void>;
}

export interface HttpPaginationStrategy {
  initialPageToken?: JsonObject;
  requestParams(context: HttpRequestContext): Record<string, string | number | boolean>;
  nextPageToken(
    body: unknown,
    response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): JsonObject | undefined | Promise<JsonObject | undefined>;
}

export interface OffsetIncrementPaginationOptions {
  pageSize: number;
  limitParameter?: string;
  offsetParameter?: string;
  includeZeroOffset?: boolean;
}

export class OffsetIncrementPagination implements HttpPaginationStrategy {
  private readonly pageSize: number;
  private readonly limitParameter: string;
  private readonly offsetParameter: string;

  constructor(private readonly options: OffsetIncrementPaginationOptions) {
    this.pageSize = positiveInteger(options.pageSize, 0, 'pageSize');
    this.limitParameter = options.limitParameter ?? 'limit';
    this.offsetParameter = options.offsetParameter ?? 'offset';
    if (!this.limitParameter || !this.offsetParameter) {
      throw new TypeError('Pagination parameter names must not be empty');
    }
  }

  requestParams(context: HttpRequestContext): Record<string, string | number | boolean> {
    const pageSize = context.pageSizeOverride ?? this.pageSize;
    const offset = numericPageToken(context.nextPageToken, 'offset') ?? context.pageNumber * pageSize;
    return {
      [this.limitParameter]: pageSize,
      ...(context.pageNumber > 0 || this.options.includeZeroOffset === true
        ? { [this.offsetParameter]: offset }
        : {}),
    };
  }

  nextPageToken(
    _body: unknown,
    _response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): JsonObject | undefined {
    const pageSize = context.pageSizeOverride ?? this.pageSize;
    const pageRecordCount = context.pageRecordCount ?? records.length;
    if (pageRecordCount < pageSize) return undefined;
    const offset = numericPageToken(context.nextPageToken, 'offset') ?? context.pageNumber * pageSize;
    return { offset: offset + pageRecordCount };
  }
}

export interface PageIncrementPaginationOptions {
  pageSize: number;
  pageParameter?: string;
  pageSizeParameter?: string;
  startPage?: number;
}

export class PageIncrementPagination implements HttpPaginationStrategy {
  private readonly pageSize: number;
  private readonly pageParameter: string;
  private readonly pageSizeParameter: string;
  private readonly startPage: number;

  constructor(options: PageIncrementPaginationOptions) {
    this.pageSize = positiveInteger(options.pageSize, 0, 'pageSize');
    this.pageParameter = options.pageParameter ?? 'page';
    this.pageSizeParameter = options.pageSizeParameter ?? 'page_size';
    this.startPage = nonNegativeInteger(options.startPage, 1, 'startPage');
    if (!this.pageParameter || !this.pageSizeParameter) {
      throw new TypeError('Pagination parameter names must not be empty');
    }
  }

  requestParams(context: HttpRequestContext): Record<string, string | number | boolean> {
    const page = numericPageToken(context.nextPageToken, 'page') ?? this.startPage + context.pageNumber;
    const pageSize = context.pageSizeOverride ?? this.pageSize;
    return { [this.pageParameter]: page, [this.pageSizeParameter]: pageSize };
  }

  nextPageToken(
    _body: unknown,
    _response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): JsonObject | undefined {
    const pageSize = context.pageSizeOverride ?? this.pageSize;
    if ((context.pageRecordCount ?? records.length) < pageSize) return undefined;
    const page = numericPageToken(context.nextPageToken, 'page') ?? this.startPage + context.pageNumber;
    return { page: page + 1 };
  }
}

export interface CursorPaginationOptions {
  parameter: string;
  getCursor(
    body: unknown,
    response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): string | number | undefined;
}

export class CursorPagination implements HttpPaginationStrategy {
  constructor(private readonly options: CursorPaginationOptions) {
    if (options.parameter.trim().length === 0) throw new TypeError('Cursor parameter must not be empty');
  }

  requestParams(context: HttpRequestContext): Record<string, string | number | boolean> {
    const cursor = context.nextPageToken?.cursor;
    return cursor === undefined ? {} : { [this.options.parameter]: pageParameter(cursor) };
  }

  nextPageToken(
    body: unknown,
    response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): JsonObject | undefined {
    const cursor = this.options.getCursor(body, response, context, records);
    return cursor === undefined ? undefined : { cursor };
  }
}

export class HttpRequestError extends SyncError {
  constructor(
    message: string,
    readonly statusCode?: number,
    options?: ErrorOptions,
    failureType?: AirbyteFailureType,
  ) {
    super(message, options, failureType);
    this.name = 'HttpRequestError';
  }
}

export { PageSizeReductionRequiredError } from '../error-definitions.js';

export { PaginationResetRequiredError } from '../error-definitions.js';

export { RequestWindowSplitRequiredError } from '../error-definitions.js';

const MAX_REQUEST_WINDOW_SPLIT_DEPTH = 10;

function requestWindowSplitExhaustedError(
  options: HttpRequestWindowSplittingOptions,
  error: RequestWindowSplitRequiredError,
  reason: string,
): HttpRequestError {
  const rejection = error.message.trim().length === 0 ? '' : ` The API response was: ${error.message}.`;
  const failureMessage = options.failureMessage?.trim();
  const suffix = failureMessage === undefined || failureMessage.length === 0 ? '' : ` ${failureMessage}`;
  return new HttpRequestError(`${reason}${rejection}${suffix}`, error.statusCode, { cause: error });
}

export interface HttpPageSizeReductionOptions {
  configuredPageSize: number;
  reductionFactor: number;
  minimumPageSize: number;
  maxAttempts: number;
  backoffSeconds: number;
  retriesAtMinimumPageSize: number;
  resetPolicy: 'NEVER' | 'AFTER_SUCCESSFUL_PAGE';
  failureMessage?: string;
}

export interface HttpPaginationResetOptions {
  action: 'RESET' | 'SPLIT_USING_CURSOR';
  numberOfRecords?: number;
  reduceSlice?(slice: HttpStreamSlice, lastRecord: JsonObject): HttpStreamSlice;
}

export interface HttpRequestWindowSplittingOptions {
  minSplitWindowMs?: number;
  failureMessage?: string;
  splitSlice(slice: HttpStreamSlice): readonly [HttpStreamSlice, HttpStreamSlice] | undefined;
}

class PageSizeReducer {
  private currentPageSize: number | undefined;
  private attempts = 0;
  private retriesAtMinimum = 0;

  constructor(private readonly options: HttpPageSizeReductionOptions, private readonly streamName: string) {
    positiveInteger(options.configuredPageSize, options.configuredPageSize, 'configuredPageSize');
    if (!Number.isFinite(options.reductionFactor) || options.reductionFactor <= 1) {
      throw new ConfigurationError('reductionFactor must be a finite number greater than 1');
    }
    positiveInteger(options.minimumPageSize, options.minimumPageSize, 'minimumPageSize');
    positiveInteger(options.maxAttempts, options.maxAttempts, 'maxAttempts');
    nonNegativeInteger(options.retriesAtMinimumPageSize, options.retriesAtMinimumPageSize, 'retriesAtMinimumPageSize');
    if (!Number.isFinite(options.backoffSeconds) || options.backoffSeconds < 0) {
      throw new ConfigurationError('backoffSeconds must be a non-negative finite number');
    }
    if (options.minimumPageSize >= options.configuredPageSize) {
      throw new ConfigurationError(
        `Stream ${streamName} minimum page size ${options.minimumPageSize} must be smaller than its configured page size ${options.configuredPageSize}`,
      );
    }
    if (options.resetPolicy !== 'NEVER' && options.resetPolicy !== 'AFTER_SUCCESSFUL_PAGE') {
      throw new ConfigurationError(`Stream ${streamName} has an unsupported page size reset policy`);
    }
  }

  get pageSizeOverride(): number | undefined {
    return this.currentPageSize;
  }

  async reduce(message: string | undefined, signal?: AbortSignal): Promise<void> {
    const currentPageSize = this.currentPageSize ?? this.options.configuredPageSize;
    const rejection = message === undefined || message.length === 0 ? '' : `; the API rejected the page: ${message}`;
    const reducedPageSize = Math.max(
      this.options.minimumPageSize,
      Math.floor(currentPageSize / this.options.reductionFactor),
    );
    if (reducedPageSize >= currentPageSize) {
      if (this.retriesAtMinimum < this.options.retriesAtMinimumPageSize) {
        this.retriesAtMinimum += 1;
        await delay(this.options.backoffSeconds * this.retriesAtMinimum * 1_000, signal);
        return;
      }
      throw new HttpRequestError(this.failureMessage(currentPageSize, rejection));
    }

    if (this.attempts >= this.options.maxAttempts) {
      throw new HttpRequestError(this.failureMessage(currentPageSize, rejection));
    }
    this.attempts += 1;
    this.currentPageSize = reducedPageSize;
    await delay(this.options.backoffSeconds * this.attempts * 1_000, signal);
  }

  onSuccessfulPage(): void {
    this.attempts = 0;
    this.retriesAtMinimum = 0;
    if (this.options.resetPolicy === 'AFTER_SUCCESSFUL_PAGE') this.currentPageSize = undefined;
  }

  private failureMessage(pageSize: number, rejection: string): string {
    const detail = `The source keeps rejecting pages of stream ${this.streamName} at ${pageSize} records per page.`;
    const failureMessage = this.options.failureMessage?.trim();
    return `${detail}${failureMessage ? ` ${failureMessage}` : ''}${rejection}`;
  }
}

interface CachedHttpResponse {
  url: string;
  status: number;
  statusText: string;
  headers: Array<[string, string]>;
  body: Uint8Array;
  receivedAtMs?: number;
  initialAgeMs?: number;
}

interface CachedHttpResponseRow {
  response_url: string;
  status: number;
  status_text: string;
  headers_json: string;
  body: Buffer;
  received_at_ms: number | null;
  initial_age_ms: number | null;
}

class HttpResponseCache {
  private readonly memory = new Map<string, CachedHttpResponse>();
  private memorySizeBytes = 0;
  private readonly lookupStatement: Database.Statement | undefined;
  private readonly deleteStatement: Database.Statement | undefined;
  private readonly touchStatement: Database.Statement | undefined;
  private readonly persistenceTransaction:
    Database.Transaction<(key: string, response: CachedHttpResponse) => void> | undefined;

  constructor(persistent = true) {
    if (!persistent) return;
    const cacheDirectory = process.env.REQUEST_CACHE_PATH;
    if (cacheDirectory === undefined || cacheDirectory.trim().length === 0) return;
    const directory = resolve(cacheDirectory);
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    const databasePath = resolve(directory, 'airbyte-typescript-http-cache.sqlite');
    const databaseFile = openSync(databasePath, 'a', 0o600);
    try {
      chmodSync(databasePath, 0o600);
      for (const suffix of ['-wal', '-shm', '-journal']) {
        try {
          chmodSync(databasePath + suffix, 0o600);
        } catch (error) {
          if (!(typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT')) {
            throw error;
          }
        }
      }
    } finally {
      closeSync(databaseFile);
    }
    const database = new Database(databasePath);
    database.pragma('journal_mode = WAL');
    database.pragma('synchronous = NORMAL');
    database.pragma('busy_timeout = 5000');
    database.transaction(() => {
      database.exec(`
      CREATE TABLE IF NOT EXISTS http_response_cache (
        cache_key TEXT PRIMARY KEY,
        response_url TEXT NOT NULL,
        status INTEGER NOT NULL,
        status_text TEXT NOT NULL,
        headers_json TEXT NOT NULL,
        body BLOB NOT NULL,
        received_at_ms INTEGER,
        initial_age_ms INTEGER,
        last_accessed_at_ms INTEGER
      ) WITHOUT ROWID
      `);
      const columns = new Set((database.pragma('table_info(http_response_cache)') as Array<{ name: string }>)
        .map((column) => column.name));
      if (!columns.has('received_at_ms')) database.exec('ALTER TABLE http_response_cache ADD COLUMN received_at_ms INTEGER');
      if (!columns.has('initial_age_ms')) database.exec('ALTER TABLE http_response_cache ADD COLUMN initial_age_ms INTEGER');
      if (!columns.has('last_accessed_at_ms')) database.exec('ALTER TABLE http_response_cache ADD COLUMN last_accessed_at_ms INTEGER');
      database.exec(`
        UPDATE http_response_cache
        SET last_accessed_at_ms = COALESCE(received_at_ms, 0)
        WHERE last_accessed_at_ms IS NULL
      `);
      database.exec(`
        CREATE INDEX IF NOT EXISTS http_response_cache_lru
        ON http_response_cache (last_accessed_at_ms, cache_key)
      `);
    }).immediate();
    this.lookupStatement = database.prepare(`
      SELECT response_url, status, status_text, headers_json, body, received_at_ms, initial_age_ms
      FROM http_response_cache WHERE cache_key = ?
    `);
    const storeStatement = database.prepare(`
      INSERT OR REPLACE INTO http_response_cache
        (cache_key, response_url, status, status_text, headers_json, body, received_at_ms, initial_age_ms, last_accessed_at_ms)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    this.deleteStatement = database.prepare('DELETE FROM http_response_cache WHERE cache_key = ?');
    this.touchStatement = database.prepare('UPDATE http_response_cache SET last_accessed_at_ms = ? WHERE cache_key = ?');
    const pruneStatement = database.prepare(`
      WITH sized AS (
        SELECT
          cache_key,
          ROW_NUMBER() OVER (ORDER BY last_accessed_at_ms DESC, cache_key DESC) AS lru_rank,
          128 +
            length(CAST(cache_key AS BLOB))
            + length(CAST(response_url AS BLOB))
            + length(CAST(status_text AS BLOB))
            + length(CAST(headers_json AS BLOB))
            + length(body) AS entry_bytes
        FROM http_response_cache
      ), ranked AS (
        SELECT
          cache_key,
          lru_rank,
          entry_bytes,
          SUM(entry_bytes) OVER (
            ORDER BY lru_rank ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS cumulative_bytes
        FROM sized
      )
      DELETE FROM http_response_cache
      WHERE cache_key IN (
        SELECT cache_key FROM ranked
        WHERE lru_rank > ? OR cumulative_bytes > ? OR entry_bytes > ?
      )
    `);
    this.persistenceTransaction = database.transaction((key: string, response: CachedHttpResponse) => {
      storeStatement.run(
        key,
        response.url,
        response.status,
        response.statusText,
        JSON.stringify(response.headers),
        Buffer.from(response.body),
        response.receivedAtMs ?? null,
        response.initialAgeMs ?? null,
        Date.now(),
      );
      pruneStatement.run(
        MAX_PERSISTENT_CACHE_ENTRIES,
        MAX_PERSISTENT_CACHE_BYTES,
        MAX_CACHED_RESPONSE_BYTES,
      );
    });
    pruneStatement.run(
      MAX_PERSISTENT_CACHE_ENTRIES,
      MAX_PERSISTENT_CACHE_BYTES,
      MAX_CACHED_RESPONSE_BYTES,
    );
  }

  get(key: string, allowStale = false): CachedHttpResponse | undefined {
    const inMemory = this.memory.get(key);
    if (inMemory !== undefined) {
      if (isCachedHttpResponseReusable(inMemory, Date.now(), allowStale)) {
        this.memory.delete(key);
        this.memory.set(key, inMemory);
        this.touchStatement?.run(Date.now(), key);
        return inMemory;
      }
      this.delete(key);
      return undefined;
    }
    const row = this.lookupStatement?.get(key) as CachedHttpResponseRow | undefined;
    if (row === undefined) return undefined;
    let headers: Array<[string, string]>;
    try {
      headers = JSON.parse(row.headers_json) as Array<[string, string]>;
      if (!Array.isArray(headers) || headers.some((entry) => (
        !Array.isArray(entry) || entry.length !== 2
        || typeof entry[0] !== 'string' || typeof entry[1] !== 'string'
      ))) return undefined;
    } catch {
      return undefined;
    }
    const response: CachedHttpResponse = {
      url: row.response_url,
      status: row.status,
      statusText: row.status_text,
      headers,
      body: new Uint8Array(row.body),
      ...(row.received_at_ms === null ? {} : { receivedAtMs: row.received_at_ms }),
      ...(row.initial_age_ms === null ? {} : { initialAgeMs: row.initial_age_ms }),
    };
    if (!isCachedHttpResponseReusable(response, Date.now(), allowStale)) {
      this.delete(key);
      return undefined;
    }
    this.touchStatement?.run(Date.now(), key);
    this.remember(key, response);
    return response;
  }

  set(key: string, response: CachedHttpResponse): void {
    if (cachedHttpResponseSize(key, response) > MAX_CACHED_RESPONSE_BYTES) {
      this.delete(key);
      return;
    }
    this.remember(key, response);
    this.persistenceTransaction?.(key, response);
  }

  delete(key: string): void {
    this.forget(key);
    this.deleteStatement?.run(key);
  }

  private remember(key: string, response: CachedHttpResponse): void {
    this.forget(key);
    this.memory.set(key, response);
    this.memorySizeBytes += cachedHttpResponseSize(key, response);
    while (this.memory.size > MAX_MEMORY_CACHE_ENTRIES || this.memorySizeBytes > MAX_MEMORY_CACHE_BYTES) {
      const oldestKey = this.memory.keys().next().value;
      if (oldestKey === undefined) break;
      this.forget(oldestKey);
    }
  }

  private forget(key: string): void {
    const response = this.memory.get(key);
    if (response === undefined) return;
    this.memory.delete(key);
    this.memorySizeBytes -= cachedHttpResponseSize(key, response);
  }
}

function cachedHttpResponseSize(key: string, response: CachedHttpResponse): number {
  return Buffer.byteLength(key)
    + Buffer.byteLength(response.url)
    + Buffer.byteLength(response.statusText)
    + Buffer.byteLength(JSON.stringify(response.headers))
    + response.body.byteLength;
}

async function readCacheableResponseBody(response: Response): Promise<Uint8Array | undefined> {
  const declaredLength = response.headers.get('content-length');
  if (declaredLength !== null) {
    const parsedLength = Number(declaredLength);
    if (Number.isSafeInteger(parsedLength) && parsedLength > MAX_CACHED_RESPONSE_BYTES) return undefined;
  }
  let body: ReadableStream<Uint8Array> | null;
  try {
    body = response.clone().body;
  } catch {
    return undefined;
  }
  if (body === null) return new Uint8Array();
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      totalBytes += value.byteLength;
      if (totalBytes > MAX_CACHED_RESPONSE_BYTES) {
        void reader.cancel().catch(() => undefined);
        return undefined;
      }
      chunks.push(value);
    }
  } catch {
    return undefined;
  } finally {
    reader.releaseLock();
  }
  const result = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result;
}

function cachedHttpResponse(entry: CachedHttpResponse): Response {
  const body = entry.status === 204 || entry.status === 205 || entry.status === 304
    ? null
    : entry.body.slice().buffer;
  const headers = new Headers(entry.headers);
  if (entry.receivedAtMs !== undefined && entry.initialAgeMs !== undefined) {
    const age = httpCacheAge({ receivedAtMs: entry.receivedAtMs, initialAgeMs: entry.initialAgeMs }, Date.now());
    if (age !== undefined) headers.set('age', String(Math.floor(age / 1_000)));
  }
  const response = new Response(body, {
    status: entry.status,
    statusText: entry.statusText,
    headers,
  });
  Object.defineProperty(response, 'url', { value: entry.url });
  return response;
}

function isCachedHttpResponseReusable(entry: CachedHttpResponse, nowMs: number, allowStale = false): boolean {
  const timing = entry.receivedAtMs === undefined || entry.initialAgeMs === undefined
    ? undefined : { receivedAtMs: entry.receivedAtMs, initialAgeMs: entry.initialAgeMs };
  const headers = new Headers(entry.headers);
  if (isHttpCacheFresh(headers, timing, nowMs)) return true;
  if (allowStale && timing !== undefined) {
    return httpCacheAge(timing, nowMs) !== undefined
      && !hasCacheDirective(headers.get('cache-control'), 'must-revalidate')
      && isHttpCacheFresh(headers, timing, timing.receivedAtMs);
  }
  return false;
}

const discardResponseBodies = new WeakMap<Response, () => void>();

function discardHttpResponse(response: Response): void {
  const discard = discardResponseBodies.get(response);
  if (discard !== undefined) discard();
  else void response.body?.cancel().catch(() => undefined);
}

function releaseConcurrencyAfterBody(response: Response, release: () => void): Response {
  if (response.body === null || response.status === 0) {
    release();
    return response;
  }
  const reader = response.body.getReader();
  let released = false;
  const releaseOnce = (): void => {
    if (released) return;
    released = true;
    release();
  };
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const item = await reader.read();
        if (item.done) {
          releaseOnce();
          controller.close();
        } else {
          controller.enqueue(item.value);
        }
      } catch (error) {
        releaseOnce();
        controller.error(error);
      }
    },
    async cancel(reason) {
      try {
        await reader.cancel(reason);
      } finally {
        releaseOnce();
      }
    },
  });
  try {
    const wrapped = new Response(body, {
      status: response.status,
      statusText: response.statusText,
      headers: response.headers,
    });
    Object.defineProperties(wrapped, {
      url: { value: response.url, enumerable: true },
      redirected: { value: response.redirected, enumerable: true },
      type: { value: response.type, enumerable: true },
    });
    discardResponseBodies.set(wrapped, () => {
      releaseOnce();
      void reader.cancel().catch(() => undefined);
    });
    return wrapped;
  } catch {
    void reader.cancel().catch(() => undefined);
    releaseOnce();
    return response;
  }
}

export class HttpResponseSizeLimitError extends SyncError {
  constructor(limitBytes: number) {
    super(
      `HTTP response exceeded max_response_size_bytes (${limitBytes})`,
      undefined,
      'config_error',
    );
  }
}

function httpResponseByteLimit(value: number | null | undefined, name: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new TypeError(`${name} must be a positive safe integer or null`);
  }
  return value;
}

export function limitHttpResponseBody(response: Response, limitBytes: number | undefined): Response {
  if (limitBytes === undefined || response.body === null) return response;
  const contentEncoding = response.headers.get('content-encoding')?.trim().toLowerCase();
  if (contentEncoding === undefined || contentEncoding === '' || contentEncoding === 'identity') {
    const declaredLength = response.headers.get('content-length');
    if (declaredLength !== null && /^\d+$/u.test(declaredLength.trim())) {
      const parsedLength = Number(declaredLength);
      if (Number.isSafeInteger(parsedLength) && parsedLength > limitBytes) {
        void response.body.cancel().catch(() => undefined);
        throw new HttpResponseSizeLimitError(limitBytes);
      }
    }
  }

  const reader = response.body.getReader();
  let totalBytes = 0;
  let readerReleased = false;
  const releaseReader = (): void => {
    if (readerReleased) return;
    readerReleased = true;
    reader.releaseLock();
  };
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const item = await reader.read();
        if (item.done) {
          releaseReader();
          controller.close();
          return;
        }
        if (item.value.byteLength > limitBytes - totalBytes) {
          const error = new HttpResponseSizeLimitError(limitBytes);
          await reader.cancel(error).catch(() => undefined);
          releaseReader();
          controller.error(error);
          return;
        }
        totalBytes += item.value.byteLength;
        controller.enqueue(item.value);
      } catch (error) {
        releaseReader();
        controller.error(error);
      }
    },
    async cancel(reason) {
      try {
        await reader.cancel(reason);
      } finally {
        releaseReader();
      }
    },
  });
  const limited = new Response(body, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
  Object.defineProperties(limited, {
    url: { value: response.url, enumerable: true },
    redirected: { value: response.redirected, enumerable: true },
    type: { value: response.type, enumerable: true },
  });
  discardResponseBodies.set(limited, () => {
    discardHttpResponse(response);
    void reader.cancel().catch(() => undefined).finally(releaseReader);
  });
  return limited;
}

function httpResponseCacheKey(input: string | URL, init: RequestInit, scope: string | undefined): string | undefined {
  const method = (init.method ?? 'GET').toUpperCase();
  if ((method !== 'GET' && method !== 'HEAD') || (init.body !== undefined && init.body !== null)) return undefined;
  if (init.cache === 'no-store') return undefined;
  const requestHeaders = new Headers(init.headers);
  if (hasCacheDirective(requestHeaders.get('cache-control'), 'no-cache')
    || hasCacheDirective(requestHeaders.get('cache-control'), 'no-store')
    || hasCacheDirective(requestHeaders.get('cache-control'), 'max-age')
    || hasCacheDirective(requestHeaders.get('cache-control'), 'min-fresh')
    || requestHeaders.get('pragma')?.toLowerCase().includes('no-cache') === true) return undefined;
  const headers = [...requestHeaders.entries()].sort(([left], [right]) => left.localeCompare(right));
  const value = JSON.stringify([
    scope ?? '',
    method,
    String(input),
    headers,
    '',
    init.credentials ?? '',
    init.integrity ?? '',
    init.mode ?? '',
    init.redirect ?? '',
    init.referrer ?? '',
    init.referrerPolicy ?? '',
  ]);
  return createHash('sha256').update(value, 'utf8').digest('hex');
}

function hasCacheDirective(value: string | null, directive: string): boolean {
  return value?.split(',').some((part) => part.trim().split('=', 1)[0]?.toLowerCase() === directive) ?? false;
}

export class HttpClient {
  private readonly fetcher: typeof fetch;
  private readonly usesDefaultFetcher: boolean;
  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly retryBaseDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly maxResponseBytes: number | undefined;
  private readonly apiBudgets = new WeakMap<JsonObject, HttpApiBudgetController>();
  private readonly dispatchers = new Map<string, Agent>();
  private readonly cacheFlights = new WeakMap<HttpResponseCache, Map<string, Promise<void>>>();
  private readonly scopedResponseCaches = new WeakMap<object, HttpResponseCache>();
  private responseCache: HttpResponseCache | undefined;

  constructor(options: HttpClientOptions = {}) {
    this.usesDefaultFetcher = options.fetcher === undefined;
    this.fetcher = options.fetcher ?? fetch;
    this.timeoutMs = positiveInteger(options.timeoutMs, 30_000, 'timeoutMs');
    if (this.timeoutMs > MAX_TIMER_DELAY_MS) {
      throw new TypeError('timeoutMs must be no greater than 2147483647');
    }
    this.maxRetries = nonNegativeInteger(options.maxRetries, 4, 'maxRetries');
    this.retryBaseDelayMs = positiveInteger(options.retryBaseDelayMs, 500, 'retryBaseDelayMs');
    this.retryMaxDelayMs = positiveInteger(options.retryMaxDelayMs, 30_000, 'retryMaxDelayMs');
    if (this.retryMaxDelayMs < this.retryBaseDelayMs) {
      throw new TypeError('retryMaxDelayMs must be greater than or equal to retryBaseDelayMs');
    }
    this.maxResponseBytes = options.maxResponseBytes === undefined
      ? DEFAULT_HTTP_RESPONSE_SIZE_BYTES
      : httpResponseByteLimit(options.maxResponseBytes, 'maxResponseBytes');
  }

  setApiBudget(configuration: JsonObject, budget: HttpApiBudgetController): void {
    this.apiBudgets.set(configuration, budget);
  }

  private cacheFor(context: object | undefined): HttpResponseCache {
    if (context === undefined) return this.responseCache ??= new HttpResponseCache();
    let cache = this.scopedResponseCaches.get(context);
    if (cache === undefined) {
      cache = new HttpResponseCache(false);
      this.scopedResponseCaches.set(context, cache);
    }
    return cache;
  }

  async send(
    input: string | URL,
    init: RequestInit = {},
    options: HttpSendOptions = {},
  ): Promise<Response> {
    const result = await this.sendWithResult(input, init, options);
    return result.response;
  }

  async sendWithResult(
    input: string | URL,
    init: RequestInit = {},
    options: HttpSendOptions = {},
  ): Promise<HttpSendResult> {
    let releaseFlight: (() => void) | undefined;
    try {
      return await this.sendRequest(input, init, options, (release) => { releaseFlight = release; });
    } finally {
      releaseFlight?.();
    }
  }

  private async sendRequest(
    input: string | URL,
    init: RequestInit,
    options: HttpSendOptions,
    onCacheFlight: (release: () => void) => void,
  ): Promise<HttpSendResult> {
    const method = (init.method ?? 'GET').toUpperCase();
    const retryable = options.retryable ?? (method === 'GET' || method === 'HEAD');
    const retries = options.errorHandler?.maxRetries ?? (retryable ? this.maxRetries : 0);
    const maxRetryTimeMs = options.errorHandler?.maxTimeMs ?? Number.POSITIVE_INFINITY;
    if (!Number.isSafeInteger(retries) || retries < 0) throw new TypeError('maxRetries must be a non-negative integer');
    if (maxRetryTimeMs < 0 || Number.isNaN(maxRetryTimeMs)) throw new TypeError('maxRetryTimeMs must be non-negative');
    const dispatcher = this.dispatcherFor(options);
    const maxResponseBytes = options.maxResponseBytes === undefined
      ? this.maxResponseBytes
      : httpResponseByteLimit(options.maxResponseBytes, 'maxResponseBytes');
    const phaseTimeoutsConfigured = options.connectTimeoutMs !== undefined || options.readTimeoutMs !== undefined;
    const usePhaseTimeouts = phaseTimeoutsConfigured && this.usesDefaultFetcher;
    const retryStartedAt = Date.now();
    const parentSignal = init.signal ?? undefined;
    const apiBudget = options.context === undefined ? undefined : this.apiBudgets.get(options.context.config);
    let lastError: unknown;
    let lastStatusCode: number | undefined;
    let lastFailureType: AirbyteFailureType | undefined;
    let refreshOutcome: 'refreshed' | 'failed' | undefined;
    const checkRetryBudget = (attempt: number): void => {
      if (attempt > 0 && Date.now() - retryStartedAt > maxRetryTimeMs) {
        throw new HttpRequestError(
          'HTTP request exceeded its retry time limit',
          lastStatusCode,
          lastError === undefined ? undefined : { cause: lastError },
          lastFailureType,
        );
      }
    };
    const refreshAfterAction = async (
      attemptInit: RequestInit,
      response: Response | undefined,
      attempt: number,
    ): Promise<void> => {
      if (options.refreshAuthentication === undefined) return;
      await response?.body?.cancel().catch(() => undefined);
      if (refreshOutcome !== undefined) {
        const refreshed = refreshOutcome === 'refreshed';
        throw new SyncError(
          refreshed
            ? `HTTP ${method} request was rejected again after the OAuth token was refreshed; the token refresh action is limited to one attempt per request.`
            : `HTTP ${method} request was rejected again after the OAuth token refresh failed; the token refresh action is limited to one attempt per request.`,
          undefined,
          refreshed ? 'config_error' : 'transient_error',
        );
      }
      try {
        await options.refreshAuthentication(input, attemptInit, response, attempt);
        refreshOutcome = 'refreshed';
      } catch (error) {
        if (error instanceof ConfigurationError) throw error;
        if (error instanceof HttpRequestError
          && error.statusCode !== undefined
          && error.statusCode >= 400
          && error.statusCode < 500
          && error.statusCode !== 429) {
          throw new SyncError(
            `OAuth token endpoint rejected the refresh request with HTTP ${error.statusCode}.`,
            { cause: error },
            'config_error',
          );
        }
        if (error instanceof SyncError && error.failureType === 'config_error') throw error;
        refreshOutcome = 'failed';
      }
    };

    for (let attempt = 0; attempt <= retries; attempt += 1) {
      throwIfAborted(parentSignal);
      checkRetryBudget(attempt);
      const preparedInit = await options.prepareAttempt?.(input, init, attempt);
      const attemptInit = preparedInit ?? init;
      const cacheKey = options.useCache === true
        ? httpResponseCacheKey(input, attemptInit, options.cacheScope)
        : undefined;
      const cacheMode = attemptInit.cache ?? 'default';
      if (cacheMode === 'only-if-cached' && (attemptInit.mode !== 'same-origin' || cacheKey === undefined)) {
        throw new TypeError('only-if-cached requires same-origin mode and an enabled cache');
      }
      if (attempt === 0 && cacheKey !== undefined) {
        const cache = this.cacheFor(options.cacheContext);
        let flights = this.cacheFlights.get(cache);
        if (flights === undefined) {
          flights = new Map();
          this.cacheFlights.set(cache, flights);
        }
        for (;;) {
          throwIfAborted(parentSignal);
          const refresh = cacheMode === 'reload' || cacheMode === 'no-cache';
          if (!refresh) {
            const cached = cache.get(cacheKey, cacheMode === 'force-cache' || cacheMode === 'only-if-cached');
            if (cached !== undefined) {
              return {
                response: limitHttpResponseBody(cachedHttpResponse(cached), maxResponseBytes),
                ignored: false,
              };
            }
          }
          if (cacheMode === 'only-if-cached') throw new TypeError('No matching cached HTTP response');
          const existing = flights.get(cacheKey);
          if (existing !== undefined) {
            await waitForCacheFlight(existing, parentSignal);
            continue;
          }
          if (refresh) cache.delete(cacheKey);
          let finish = (): void => undefined;
          const flight = new Promise<void>((resolve) => { finish = resolve; });
          flights.set(cacheKey, flight);
          onCacheFlight(() => {
            if (flights.get(cacheKey) === flight) flights.delete(cacheKey);
            finish();
          });
          break;
        }
      }
      await apiBudget?.acquireCall(input, attemptInit, parentSignal);
      let response: Response;
      let releaseConcurrency: (() => void) | undefined;
      releaseConcurrency = await options.concurrencyLimiter?.acquire(parentSignal);
      try {
        throwIfAborted(parentSignal);
        checkRetryBudget(attempt);
      } catch (error) {
        releaseConcurrency?.();
        throw error;
      }
      const timeoutSignal = usePhaseTimeouts ? undefined : AbortSignal.timeout(this.timeoutMs);
      const signal = parentSignal === undefined
        ? timeoutSignal
        : timeoutSignal === undefined
          ? parentSignal
          : AbortSignal.any([parentSignal, timeoutSignal]);
      const requestAtMs = Date.now();
      let receivedAtMs = requestAtMs;
      try {
        response = await this.fetcher(input, {
          ...attemptInit,
          redirect: requestCarriesCredentials(input, attemptInit, options.context?.config)
            ? 'error'
            : attemptInit.redirect ?? 'follow',
          ...(signal === undefined ? {} : { signal }),
          ...(dispatcher === undefined ? {} : { dispatcher }),
        });
        receivedAtMs = Date.now();
        if (releaseConcurrency !== undefined || options.observeResponse !== undefined
          || options.onRateLimited !== undefined || options.retryWithoutBackoff !== undefined
          || options.errorHandler !== undefined || apiBudget !== undefined) {
          response = releaseConcurrencyAfterBody(response, releaseConcurrency ?? (() => undefined));
          releaseConcurrency = undefined;
        }
        response = limitHttpResponseBody(response, maxResponseBytes);
        if (options.readTimeoutMs !== undefined && options.streamResponse !== true) {
          response = await this.bufferResponseBody(response);
        }
      } catch (error) {
        releaseConcurrency?.();
        if (error instanceof HttpResponseSizeLimitError) throw error;
        if (parentSignal?.aborted) throw abortReason(parentSignal);
        lastError = error;
        lastStatusCode = undefined;
        lastFailureType = undefined;
        const resolution = options.errorHandler === undefined
          ? undefined
          : await options.errorHandler.resolve({
            error,
            ...(options.context === undefined ? {} : { context: options.context }),
            attempt,
          });
        if (resolution?.action === 'RESET_PAGINATION') {
          throw new PaginationResetRequiredError(
            resolution.message ?? `HTTP ${method} request failed`,
            { cause: error },
          );
        }
        lastFailureType = resolution?.failureType ?? (options.errorHandler === undefined ? 'transient_error' : undefined);
        if (resolution?.action === 'IGNORE') {
          return { response: new Response(null, { status: 204 }), ignored: true };
        }
        if (resolution?.action === 'SPLIT_REQUEST_WINDOW') {
          throw new RequestWindowSplitRequiredError(
            resolution.message ?? `HTTP ${method} request failed`,
            undefined,
            { cause: error },
          );
        }
        if (resolution?.action === 'RATE_LIMITED') {
          await options.onRateLimited?.(input, attemptInit, undefined, attempt);
        }
        if (resolution?.action === 'REFRESH_TOKEN_THEN_RETRY') {
          await refreshAfterAction(attemptInit, undefined, attempt);
        } else if (resolution !== undefined
          && resolution.action !== 'RETRY'
          && resolution.action !== 'RATE_LIMITED') {
          throw new HttpRequestError(
            resolution.message ?? `HTTP ${method} request failed`,
            undefined,
            { cause: error },
            resolution.failureType,
          );
        }
        if (attempt >= retries) {
          throw new HttpRequestError(
            resolution?.message ?? `HTTP ${method} request failed${isTimeout(error) ? ' after timing out' : ''}`,
            undefined,
            { cause: error },
            resolution?.failureType ?? (options.errorHandler === undefined ? 'transient_error' : undefined),
          );
        }
        const defaultBackoff = options.errorHandler === undefined ? this.backoffDelay(attempt) : 5_000 * 2 ** attempt;
        const waitMs = this.retryDelay(resolution?.backoffMs ?? defaultBackoff);
        if (Date.now() - retryStartedAt + waitMs > maxRetryTimeMs) {
          throw new HttpRequestError(
            `HTTP ${method} request exceeded its retry time limit`,
            undefined,
            { cause: error },
            resolution?.failureType ?? (options.errorHandler === undefined ? 'transient_error' : undefined),
          );
        }
        await delay(waitMs, parentSignal);
        continue;
      }

      try {
        await apiBudget?.updateFromResponse(input, attemptInit, response);
        await options.observeResponse?.(input, attemptInit, response, attempt);

        if (response.ok) {
          const timing = httpCacheTiming(response.headers, requestAtMs, receivedAtMs);
          if (cacheKey !== undefined && response.status === 200 && timing !== undefined
            && isHttpCacheFresh(response.headers, timing, Date.now())) {
            const body = await readCacheableResponseBody(response);
            if (body !== undefined) {
              this.cacheFor(options.cacheContext).set(cacheKey, {
                url: response.url || String(input),
                status: response.status,
                statusText: response.statusText,
                headers: [...response.headers.entries()],
                body,
                ...timing,
              });
            }
          }
          return { response, ignored: false };
        }
        lastError = undefined;
        lastStatusCode = response.status;
        lastFailureType = defaultHttpFailureType(response.status);
        if (options.errorHandler !== undefined) {
          const resolution = await options.errorHandler.resolve({
            response,
            ...(options.context === undefined ? {} : { context: options.context }),
            attempt,
          });
          lastFailureType = resolution.failureType;
          if (resolution.action === 'SUCCESS') return { response, ignored: false };
          if (resolution.action === 'IGNORE') {
            await response.body?.cancel().catch(() => undefined);
            return { response, ignored: true };
          }
          if (resolution.action === 'RESET_PAGINATION') {
            await response.body?.cancel().catch(() => undefined);
            throw new PaginationResetRequiredError(
              resolution.message ?? `HTTP ${method} request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`,
            );
          }
          if (resolution.action === 'SPLIT_REQUEST_WINDOW') {
            await response.body?.cancel().catch(() => undefined);
            throw new RequestWindowSplitRequiredError(
              resolution.message ?? `HTTP ${method} request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`,
              response.status,
            );
          }
          if (resolution.action === 'REDUCE_PAGE_SIZE') {
            await response.body?.cancel().catch(() => undefined);
            throw new PageSizeReductionRequiredError(
              resolution.message ?? `HTTP ${method} request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`,
              response.status,
            );
          }
          if (resolution.action === 'RATE_LIMITED') {
            await options.onRateLimited?.(input, attemptInit, response, attempt);
          }
          if (resolution.action === 'REFRESH_TOKEN_THEN_RETRY') {
            await refreshAfterAction(attemptInit, response, attempt);
          }
          if (resolution.action === 'FAIL' || attempt >= retries) {
            await response.body?.cancel().catch(() => undefined);
            throw new HttpRequestError(
              resolution.message ?? `HTTP ${method} request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`,
              response.status,
              undefined,
              resolution.failureType,
            );
          }
          const retryAfter = parseRetryAfter(response.headers.get('retry-after'));
          const defaultBackoff = options.errorHandler === undefined ? this.backoffDelay(attempt) : 5_000 * 2 ** attempt;
          const waitMs = await options.retryWithoutBackoff?.(input, attemptInit, response, attempt)
            ? 0
            : this.retryDelay(resolution.backoffMs ?? retryAfter ?? defaultBackoff);
          if (Date.now() - retryStartedAt + waitMs > maxRetryTimeMs) {
            await response.body?.cancel().catch(() => undefined);
            throw new HttpRequestError(
              'HTTP request exceeded its retry time limit',
              response.status,
              undefined,
              resolution.failureType,
            );
          }
          await response.body?.cancel().catch(() => undefined);
          await delay(waitMs, parentSignal);
          continue;
        }
        const fallbackAction = defaultHttpResponseAction(response.status);
        if (fallbackAction === 'SUCCESS') return { response, ignored: false };
        if (fallbackAction === 'RATE_LIMITED') {
          await options.onRateLimited?.(input, attemptInit, response, attempt);
        }
        if (retryable && isRetryableStatus(response.status) && attempt < retries) {
          const retryAfter = parseRetryAfter(response.headers.get('retry-after'));
          await response.body?.cancel().catch(() => undefined);
          const waitMs = await options.retryWithoutBackoff?.(input, attemptInit, response, attempt)
            ? 0
            : this.retryDelay(retryAfter ?? this.backoffDelay(attempt));
          await delay(waitMs, parentSignal);
          continue;
        }

        await response.body?.cancel().catch(() => undefined);
        throw new HttpRequestError(
          `HTTP ${method} request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`,
          response.status,
          undefined,
          defaultHttpFailureType(response.status),
        );
      } catch (error) {
        discardHttpResponse(response);
        throw error;
      }
    }

    throw new HttpRequestError(`HTTP ${method} request failed`, undefined, { cause: lastError }, 'transient_error');
  }

  private backoffDelay(attempt: number): number {
    return Math.min(this.retryMaxDelayMs, this.retryBaseDelayMs * 2 ** attempt);
  }

  private retryDelay(delayMs: number): number {
    if (!Number.isFinite(delayMs) || delayMs < 0) throw new TypeError('Retry delay must be a non-negative finite number');
    return delayMs;
  }

  private dispatcherFor(options: HttpSendOptions): Agent | undefined {
    const connectTimeoutMs = positiveHttpTimeoutMs(options.connectTimeoutMs, 'connectTimeoutMs');
    const readTimeoutMs = positiveHttpTimeoutMs(options.readTimeoutMs, 'readTimeoutMs');
    if (options.useTcpKeepalive !== undefined && typeof options.useTcpKeepalive !== 'boolean') {
      throw new TypeError('useTcpKeepalive must be a boolean');
    }
    if (connectTimeoutMs === undefined && readTimeoutMs === undefined && options.useTcpKeepalive === undefined) {
      return undefined;
    }
    const key = JSON.stringify([
      connectTimeoutMs ?? null,
      readTimeoutMs ?? null,
      options.useTcpKeepalive ?? null,
    ]);
    const existing = this.dispatchers.get(key);
    if (existing !== undefined) return existing;

    const dispatcher = new Agent({
      ...(connectTimeoutMs === undefined ? {} : { connectTimeout: connectTimeoutMs }),
      headersTimeout: readTimeoutMs ?? 0,
      bodyTimeout: readTimeoutMs ?? 0,
      connect: {
        ...(options.useTcpKeepalive === undefined ? {} : { keepAlive: options.useTcpKeepalive }),
        ...(options.useTcpKeepalive === true ? { keepAliveInitialDelay: 60_000 } : {}),
      },
    });
    if (this.dispatchers.size >= 32) {
      const oldest = this.dispatchers.entries().next().value as [string, Agent] | undefined;
      if (oldest !== undefined) {
        this.dispatchers.delete(oldest[0]);
        void oldest[1].close().catch(() => undefined);
      }
    }
    this.dispatchers.set(key, dispatcher);
    return dispatcher;
  }

  private async bufferResponseBody(response: Response): Promise<Response> {
    const body = response.body === null ? null : await response.arrayBuffer();
    const buffered = new Response(body, {
      status: response.status,
      statusText: response.statusText,
      headers: response.headers,
    });
    Object.defineProperties(buffered, {
      url: { value: response.url, enumerable: true },
      redirected: { value: response.redirected, enumerable: true },
      type: { value: response.type, enumerable: true },
    });
    return buffered;
  }
}

function positiveHttpTimeoutMs(value: number | undefined, name: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new TypeError(`${name} must be a positive integer no greater than 2147483647`);
  }
  return value;
}

const CREDENTIAL_FIELD_NAME = /(?:access[_-]?(?:key|token)|api[_-]?key|auth(?:entication)?[_-]?(?:key|method|token|type)|authorization|client[_-]?(?:id|secret)|credential|password|refresh[_-]?token|secret|session[_-]?token|signature|token)/iu;

function isCredentialFieldName(name: string): boolean {
  return /^key$/iu.test(name) || CREDENTIAL_FIELD_NAME.test(name);
}

function requestCarriesCredentials(input: string | URL, init: RequestInit, configuration?: JsonObject): boolean {
  const headers = new Headers(init.headers);
  for (const name of headers.keys()) {
    if (isCredentialFieldName(name)) return true;
  }

  const pending: unknown[] = configuration === undefined ? [] : [configuration];
  const seen = new Set<object>();
  while (pending.length > 0) {
    const current = pending.pop();
    if (typeof current !== 'object' || current === null || seen.has(current)) continue;
    seen.add(current);
    for (const [name, value] of Object.entries(current)) {
      if (isCredentialFieldName(name) && typeof value === 'string' && value.length > 0) return true;
      if (typeof value === 'object' && value !== null) pending.push(value);
    }
  }

  const url = input instanceof URL ? input : new URL(input);
  for (const name of url.searchParams.keys()) {
    if (isCredentialFieldName(name)) return true;
  }
  return false;
}

type HttpRateLimitSendEvent =
  | { type: 'RATE_LIMITED'; trace: AirbyteTraceMessage }
  | { type: 'RESULT'; result: HttpSendResult };

async function* sendWithRateLimitEvents(
  client: HttpClient,
  input: string | URL,
  init: RequestInit,
  options: HttpSendOptions,
  streamName: string,
  namespace: string | null | undefined,
): AsyncGenerator<HttpRateLimitSendEvent> {
  const controller = new AbortController();
  const parentSignal = init.signal ?? undefined;
  const requestInit = {
    ...init,
    signal: parentSignal === undefined
      ? controller.signal
      : AbortSignal.any([parentSignal, controller.signal]),
  };
  const events: AirbyteTraceMessage[] = [];
  let wake: (() => void) | undefined;
  const outcome: {
    current:
      | { type: 'PENDING' }
      | { type: 'RESULT'; result: HttpSendResult }
      | { type: 'ERROR'; error: unknown };
  } = { current: { type: 'PENDING' } };
  const notify = (): void => {
    const resolve = wake;
    wake = undefined;
    resolve?.();
  };
  const sendOptions: HttpSendOptions = {
    ...options,
    onRateLimited: async (attemptInput, attemptInit, response, attempt) => {
      await options.onRateLimited?.(attemptInput, attemptInit, response, attempt);
      events.push({
        type: 'STREAM_STATUS',
        emitted_at: Date.now(),
        stream_status: {
          stream_descriptor: { name: streamName, ...(namespace === undefined ? {} : { namespace }) },
          status: 'RUNNING',
          reasons: [{ type: 'RATE_LIMITED' }],
        },
      });
      notify();
    },
  };
  void client.sendWithResult(input, requestInit, sendOptions).then(
    (result) => {
      outcome.current = { type: 'RESULT', result };
      notify();
    },
    (error: unknown) => {
      outcome.current = { type: 'ERROR', error };
      notify();
    },
  );

  try {
    while (true) {
      const trace = events.shift();
      if (trace !== undefined) {
        yield { type: 'RATE_LIMITED', trace };
        continue;
      }
      const currentOutcome = outcome.current;
      if (currentOutcome.type === 'RESULT') {
        yield { type: 'RESULT', result: currentOutcome.result };
        return;
      }
      if (currentOutcome.type === 'ERROR') throw currentOutcome.error;
      await new Promise<void>((resolve) => {
        wake = resolve;
      });
    }
  } finally {
    if (outcome.current.type === 'PENDING') controller.abort();
  }
}

export interface HttpRecursivePartition {
  recordIdField: string;
  hasChildrenField: string;
  partitionField: string;
  maxDepth: number;
  parentSequenceNumber?: boolean;
}

export interface HttpStreamOptions {
  name: string;
  url(context: HttpRequestContext): string | URL | Promise<string | URL>;
  jsonSchema: AirbyteJsonSchema;
  /** Authentication already applied by requestHeaders, with per-attempt hooks. */
  requestAuthenticator?: HttpAuthenticator;
  namespace?: string | null;
  parentStreamKeys?: string[];
  primaryKey?: string[][];
  cursorField?: string[];
  catalogCursorField?: string[];
  cursorFieldMustBeTopLevel?: boolean;
  /** Set to false only when records are ordered by cursor across the entire slice. */
  checkpointOnSliceComplete?: boolean;
  partitions?: JsonObject[];
  partitionProvider?(context: HttpPartitionProviderContext): AsyncIterable<HttpStreamSlice>;
  statePartitioned?: boolean;
  requestPartitioned?: boolean;
  globalSubstreamCursor?: boolean;
  recursivePartition?: HttpRecursivePartition;
  sourceDefinedCursor?: boolean;
  supportsIncremental?: boolean;
  isFileBased?: boolean;
  fileUploader?(
    record: JsonObject,
    fileTransfer: AirbyteFileTransferConfig,
    signal?: AbortSignal,
  ): Promise<AirbyteRecordMessageFileReference>;
  customReadRecords?(context: HttpCustomRetrieverContext): HttpCustomRecordIterable
    | Promise<HttpCustomRecordIterable>;
  processCustomRecord?(record: JsonObject, context: HttpRequestContext): JsonObject[]
    | Promise<JsonObject[]>;
  customCheck?(config: JsonObject, signal?: AbortSignal): void | Promise<void>;
  stateType?: string;
  recordsPath?: string[];
  pagination?: HttpPaginationStrategy;
  checkpointInterval?: number;
  maxPages?: number;
  stateMigrations?: HttpStateMigration[];
  pageSizeReduction?: HttpPageSizeReductionOptions;
  paginationReset?: HttpPaginationResetOptions;
  requestWindowSplitting?: HttpRequestWindowSplittingOptions;
  requestMethod?(context: HttpRequestContext): string | Promise<string>;
  requestHeaders?(context: HttpRequestContext): HeadersInit | Promise<HeadersInit>;
  requestParams?(context: HttpRequestContext): Record<string, HttpRequestParameterValue>
    | Promise<Record<string, HttpRequestParameterValue>>;
  queryProperties?: HttpQueryProperties;
  useCache?: boolean;
  cacheContext?: object;
  cacheScope?: string;
  maxResponseBytes?: number | null;
  connectTimeoutMs?: number;
  readTimeoutMs?: number;
  useTcpKeepalive?: boolean;
  errorHandler?: HttpResponseErrorHandler;
  requestBody?(context: HttpRequestContext): HttpRequestBody | undefined
    | Promise<HttpRequestBody | undefined>;
  parseResponse?(body: unknown, response: Response, context: HttpRequestContext): JsonObject[] | HttpParseResult
    | Promise<JsonObject[] | HttpParseResult>;
  decodeResponse?(response: Response, context: HttpRequestContext): unknown | Promise<unknown>;
  streamResponse?(response: Response, context: HttpRequestContext): HttpStreamingParseResult;
  retainStreamedRecordsForPagination?: boolean;
  compareCursorValues?(left: string | number, right: string | number): number;
  nextPageToken?(body: unknown, response: Response, context: HttpRequestContext, records: JsonObject[]): JsonObject
    | undefined | Promise<JsonObject | undefined>;
  getUpdatedState?(currentState: JsonObject, record: JsonObject): JsonObject;
  getUpdatedStateAfterPass?(
    currentState: JsonObject,
    body: unknown,
    response: Response,
    context: HttpRequestContext,
  ): JsonObject | undefined | Promise<JsonObject | undefined>;
  retryable?: boolean | ((context: HttpRequestContext) => boolean);
}

export type HttpRequestBody = JsonObject | BodyInit;

export interface HttpStateMigration {
  shouldMigrate(streamState: JsonObject): boolean;
  migrate(streamState: JsonObject): JsonObject;
}

interface HttpStreamReadResult {
  record?: JsonObject;
  trace?: AirbyteTraceMessage;
  streamState: JsonObject;
  streamPartition?: JsonObject;
  streamSlice?: JsonObject;
  stateOnly?: boolean;
}

class AsyncBoundedQueue<T> {
  private readonly values: T[] = [];
  private readonly readers: Array<{
    resolve(value: IteratorResult<T>): void;
    reject(reason: unknown): void;
  }> = [];
  private readonly writers: Array<() => void> = [];
  private closed = false;
  private failed = false;
  private failure: unknown;

  constructor(private readonly capacity: number) {}

  async push(value: T): Promise<void> {
    while (this.values.length >= this.capacity && !this.closed) {
      await new Promise<void>((resolve) => this.writers.push(resolve));
    }
    if (this.failed) throw this.failure;
    if (this.closed) return;
    const reader = this.readers.shift();
    if (reader !== undefined) reader.resolve({ done: false, value });
    else this.values.push(value);
  }

  close(error?: unknown): void {
    if (this.closed) return;
    this.closed = true;
    if (error !== undefined) {
      this.failed = true;
      this.failure = error;
    }
    for (const resolve of this.writers.splice(0)) resolve();
    for (const reader of this.readers.splice(0)) {
      if (this.failed) reader.reject(this.failure);
      else if (this.values.length === 0) reader.resolve({ done: true, value: undefined });
      else this.readers.push(reader);
    }
  }

  async next(): Promise<IteratorResult<T>> {
    if (this.failed) throw this.failure;
    const value = this.values.shift();
    if (value !== undefined) {
      this.writers.shift()?.();
      return { done: false, value };
    }
    if (this.closed) return { done: true, value: undefined };
    return new Promise<IteratorResult<T>>((resolve, reject) => this.readers.push({ resolve, reject }));
  }
}

class AsyncSemaphore implements HttpRequestConcurrencyLimiter {
  private active = 0;
  private readonly waiters: Array<{
    signal?: AbortSignal;
    abort?: () => void;
    resolve(release: () => void): void;
    reject(reason: unknown): void;
  }> = [];

  constructor(private readonly limit: number) {
    if (!Number.isSafeInteger(limit) || limit < 1) {
      throw new TypeError('HTTP request concurrency limit must be a positive integer');
    }
  }

  acquire(signal?: AbortSignal): Promise<() => void> {
    throwIfAborted(signal);
    if (this.active < this.limit && this.waiters.length === 0) {
      this.active += 1;
      return Promise.resolve(this.releaseHandle());
    }
    return new Promise((resolve, reject) => {
      const waiter: (typeof this.waiters)[number] = {
        ...(signal === undefined ? {} : { signal }),
        resolve,
        reject,
      };
      waiter.abort = () => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        signal?.removeEventListener('abort', waiter.abort!);
        reject(abortReason(signal!));
        this.dispatch();
      };
      signal?.addEventListener('abort', waiter.abort, { once: true });
      if (signal?.aborted) waiter.abort();
      else this.waiters.push(waiter);
    });
  }

  private releaseHandle(): () => void {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active -= 1;
      this.dispatch();
    };
  }

  private dispatch(): void {
    while (this.active < this.limit && this.waiters.length > 0) {
      const waiter = this.waiters.shift()!;
      waiter.signal?.removeEventListener('abort', waiter.abort!);
      if (waiter.signal?.aborted) {
        waiter.reject(abortReason(waiter.signal));
        continue;
      }
      this.active += 1;
      waiter.resolve(this.releaseHandle());
    }
  }
}

export class HttpStream {
  readonly name: string;
  readonly namespace: string | null | undefined;
  readonly parentStreamKeys: string[];
  readonly jsonSchema: AirbyteJsonSchema;
  readonly primaryKey: string[][] | undefined;
  readonly cursorField: string[] | undefined;
  readonly catalogCursorField: string[] | undefined;
  readonly sourceDefinedCursor: boolean;
  readonly supportsIncremental: boolean;
  readonly checkpointInterval: number;
  readonly maxPages: number;
  private readonly options: HttpStreamOptions;

  constructor(options: HttpStreamOptions) {
    if (typeof options.name !== 'string') throw new TypeError('HTTP stream name must be a string');
    if (options.recursivePartition !== undefined) {
      const { recordIdField, hasChildrenField, partitionField, maxDepth } = options.recursivePartition;
      if (!recordIdField || !hasChildrenField || !partitionField || partitionField === 'parent_slice'
        || !Number.isSafeInteger(maxDepth) || maxDepth < 0) {
        throw new ConfigurationError('Recursive HTTP partitions require fields and a non-negative depth');
      }
    }
    if (options.cursorField !== undefined && options.cursorField.length === 0) {
      throw new TypeError('HTTP stream cursorField must contain at least one field');
    }
    if (options.catalogCursorField !== undefined && options.catalogCursorField.length === 0) {
      throw new TypeError('HTTP stream catalogCursorField must contain at least one field');
    }
    if (options.pageSizeReduction !== undefined && options.queryProperties !== undefined) {
      throw new ConfigurationError(`HTTP stream ${options.name} cannot combine page size reduction with query properties`);
    }
    if (options.pageSizeReduction !== undefined && options.pagination instanceof PageIncrementPagination) {
      throw new ConfigurationError(`HTTP stream ${options.name} cannot reduce page size with PageIncrement pagination`);
    }
    if (options.pageSizeReduction !== undefined) new PageSizeReducer(options.pageSizeReduction, options.name);
    if (options.paginationReset !== undefined) {
      if (options.paginationReset.action !== 'RESET' && options.paginationReset.action !== 'SPLIT_USING_CURSOR') {
        throw new ConfigurationError(`HTTP stream ${options.name} has an unsupported pagination reset action`);
      }
      if (options.paginationReset.numberOfRecords !== undefined) {
        positiveInteger(options.paginationReset.numberOfRecords, 0, 'paginationReset.numberOfRecords');
      }
      if (options.paginationReset.action === 'SPLIT_USING_CURSOR'
        && options.paginationReset.reduceSlice === undefined) {
        throw new ConfigurationError(`HTTP stream ${options.name} needs a cursor range reducer for SPLIT_USING_CURSOR`);
      }
    }
    if (options.requestWindowSplitting !== undefined) {
      if (options.queryProperties !== undefined) {
        throw new ConfigurationError(`HTTP stream ${options.name} cannot split request windows with query properties`);
      }
      if (options.requestWindowSplitting.minSplitWindowMs !== undefined
        && (!Number.isFinite(options.requestWindowSplitting.minSplitWindowMs)
          || options.requestWindowSplitting.minSplitWindowMs <= 0)) {
        throw new ConfigurationError(`HTTP stream ${options.name} minSplitWindowMs must be a positive finite number`);
      }
    }
    this.options = { ...options };
    this.name = options.name;
    this.namespace = options.namespace;
    this.parentStreamKeys = [...new Set(options.parentStreamKeys ?? [])];
    this.jsonSchema = structuredClone(options.jsonSchema);
    this.primaryKey = options.primaryKey === undefined ? undefined : structuredClone(options.primaryKey);
    this.cursorField = options.cursorField === undefined ? undefined : [...options.cursorField];
    this.catalogCursorField = options.catalogCursorField === undefined
      ? this.cursorField
      : [...options.catalogCursorField];
    this.supportsIncremental = options.supportsIncremental
      ?? (options.cursorField !== undefined || options.getUpdatedStateAfterPass !== undefined);
    this.sourceDefinedCursor = options.sourceDefinedCursor
      ?? (options.cursorField !== undefined || options.getUpdatedStateAfterPass !== undefined);
    this.checkpointInterval = positiveInteger(options.checkpointInterval, 100, 'checkpointInterval');
    this.maxPages = positiveInteger(options.maxPages, 10_000, 'maxPages');
  }

  get hasFileUploader(): boolean {
    return this.options.fileUploader !== undefined;
  }

  enableDefaultRequestCache(): void {
    if (this.options.useCache !== undefined) return;
    this.options.useCache = true;
    // Implicit parent caches belong to this stream build.
    this.options.cacheContext = {};
  }

  get isFileBased(): boolean {
    return this.options.isFileBased ?? this.hasFileUploader;
  }

  migrateState(streamState: JsonObject): { streamState: JsonObject; migrated: boolean } {
    let migratedState = structuredClone(streamState);
    let migrated = false;
    for (const migration of this.options.stateMigrations ?? []) {
      const shouldMigrate: unknown = migration.shouldMigrate(structuredClone(migratedState));
      if (isPromiseLike(shouldMigrate)) {
        void Promise.resolve(shouldMigrate).catch(() => undefined);
        throw new ConfigurationError(`HTTP stream ${this.name} state migration shouldMigrate must be synchronous`);
      }
      if (typeof shouldMigrate !== 'boolean') {
        throw new ConfigurationError(`HTTP stream ${this.name} state migration shouldMigrate must return a boolean`);
      }
      if (!shouldMigrate) continue;

      const nextState: unknown = migration.migrate(structuredClone(migratedState));
      if (isPromiseLike(nextState)) {
        void Promise.resolve(nextState).catch(() => undefined);
        throw new ConfigurationError(`HTTP stream ${this.name} state migration migrate must be synchronous`);
      }
      if (!isJsonObject(nextState)) {
        throw new ConfigurationError(`HTTP stream ${this.name} state migration migrate must return an object`);
      }
      migratedState = structuredClone(nextState);
      migrated = true;
    }
    return { streamState: migratedState, migrated };
  }

  toAirbyteStream(): AirbyteStream {
    return {
      name: this.name,
      json_schema: structuredClone(this.jsonSchema),
      supported_sync_modes: !this.supportsIncremental
        ? ['full_refresh']
        : ['full_refresh', 'incremental'],
      source_defined_cursor: this.sourceDefinedCursor,
      default_cursor_field: this.catalogCursorField === undefined ? [] : [...this.catalogCursorField],
      source_defined_primary_key: this.primaryKey === undefined ? [] : structuredClone(this.primaryKey),
      ...(this.isFileBased ? { is_file_based: true } : {}),
      ...(this.namespace === undefined ? {} : { namespace: this.namespace }),
    };
  }

  async uploadFile(
    record: JsonObject,
    fileTransfer: AirbyteFileTransferConfig | undefined,
    signal?: AbortSignal,
    _initialState: JsonObject = {},
  ): Promise<AirbyteRecordMessageFileReference | undefined> {
    if (this.options.fileUploader === undefined) return undefined;
    if (fileTransfer === undefined) {
      throw new ConfigurationError(`HTTP stream ${this.name} needs a file transfer staging directory`);
    }
    throwIfAborted(signal);
    return this.options.fileUploader(structuredClone(record), fileTransfer, signal);
  }

  async check(
    client: HttpClient,
    config: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    if (this.options.customCheck !== undefined) {
      throwIfAborted(signal);
      await this.options.customCheck(config, signal);
      return;
    }
    if (this.options.partitions?.length === 0) {
      throw new ConfigurationError(`HTTP stream ${this.name} has no partitions to check`);
    }
    let checkSlice: HttpStreamSlice | undefined = this.options.partitionProvider === undefined
      ? { partition: this.options.partitions?.[0] ?? {} }
      : undefined;
    if (this.options.partitionProvider !== undefined) {
      const slices = this.options.partitionProvider({
        client,
        config,
        initialState: {},
        ...(authenticator === undefined ? {} : { authenticator }),
        ...(signal === undefined ? {} : { signal }),
        syncMode: this.supportsIncremental ? 'incremental' : 'full_refresh',
      });
      for await (const slice of slices) {
        if (slice.partition === undefined) continue;
        checkSlice = slice;
        break;
      }
      if (checkSlice?.partition === undefined) {
        throw new ConfigurationError(`HTTP stream ${this.name} has no parent partitions to check`);
      }
    }
    const context: HttpRequestContext = {
      config,
      streamState: {},
      currentState: {},
      pageNumber: 0,
      ...(this.options.pagination?.initialPageToken === undefined
        ? {}
        : { nextPageToken: structuredClone(this.options.pagination.initialPageToken) }),
      ...(checkSlice?.partition === undefined ? {} : { streamPartition: structuredClone(checkSlice.partition) }),
      ...(checkSlice?.extraFields === undefined ? {} : { streamExtraFields: structuredClone(checkSlice.extraFields) }),
      ...(checkSlice?.creationResponse === undefined ? {} : { creationResponse: checkSlice.creationResponse }),
      ...(checkSlice?.pollingResponse === undefined ? {} : { pollingResponse: checkSlice.pollingResponse }),
      ...(checkSlice?.downloadTarget === undefined ? {} : { downloadTarget: checkSlice.downloadTarget }),
      ...(checkSlice?.cursorSlice === undefined ? {} : { cursorSlice: structuredClone(checkSlice.cursorSlice) }),
      ...(checkSlice?.cursorRange === undefined ? {} : { cursorRange: { ...checkSlice.cursorRange } }),
      syncMode: this.supportsIncremental ? 'incremental' : 'full_refresh',
      ...(signal === undefined ? {} : { signal }),
    };
    let queryPropertyChunks: string[][] | undefined;
    try {
      queryPropertyChunks = await this.options.queryProperties?.getPropertyChunks({
        client,
        config,
        ...(authenticator === undefined ? {} : { authenticator }),
        ...(signal === undefined ? {} : { signal }),
      });
      if (queryPropertyChunks !== undefined && queryPropertyChunks.length === 0) {
        throw new ConfigurationError(`HTTP stream ${this.name} returned no query property chunks`);
      }
    } catch (error) {
      if (checkSlice !== undefined) await abandonHttpSlice(checkSlice);
      throw error;
    }
    let checkContext = queryPropertyChunks === undefined
      ? context
      : {
        ...context,
        streamExtraFields: {
          ...(context.streamExtraFields ?? {}),
          query_properties: [...queryPropertyChunks[0]!],
        },
      };
    let requestFailed = false;
    let requestError: unknown;
    let paginationResetCount = 0;
    let requestWindowSplitDepth = 0;
    try {
      const reducer = this.options.pageSizeReduction === undefined
        ? undefined
        : new PageSizeReducer(this.options.pageSizeReduction, this.name);
      while (true) {
        const requestContext = reducer?.pageSizeOverride === undefined
          ? checkContext
          : { ...checkContext, pageSizeOverride: reducer.pageSizeOverride };
        const request = await this.buildRequest(requestContext);
        try {
          const result = await client.sendWithResult(request.url, request.init, {
            retryable: this.isRetryable(requestContext, request.init.method ?? 'GET'),
            useCache: this.options.useCache === true,
            ...(this.options.cacheContext === undefined ? {} : { cacheContext: this.options.cacheContext }),
            ...(this.options.cacheScope === undefined ? {} : { cacheScope: this.options.cacheScope }),
            ...(this.options.maxResponseBytes === undefined ? {} : { maxResponseBytes: this.options.maxResponseBytes }),
            ...this.authenticatorSendOptions(authenticator, requestContext),
            ...(this.options.errorHandler === undefined
              ? {}
              : { errorHandler: this.options.errorHandler, context: requestContext }),
          });
          await result.response.body?.cancel().catch(() => undefined);
          reducer?.onSuccessfulPage();
          break;
        } catch (error) {
          if (error instanceof RequestWindowSplitRequiredError) {
            const splitting = this.options.requestWindowSplitting;
            if (splitting === undefined) {
              throw new ConfigurationError(
                `HTTP stream ${this.name} received SPLIT_REQUEST_WINDOW without request_window_splitting configuration`,
                { cause: error },
              );
            }
            if (requestWindowSplitDepth >= MAX_REQUEST_WINDOW_SPLIT_DEPTH) {
              throw requestWindowSplitExhaustedError(
                splitting,
                error,
                `Stream ${this.name} could not split its request window within ${MAX_REQUEST_WINDOW_SPLIT_DEPTH} levels.`,
              );
            }
            const children = splitting.splitSlice(checkSlice ?? { partition: {} });
            if (children === undefined) {
              throw requestWindowSplitExhaustedError(
                splitting,
                error,
                `The API kept rejecting stream ${this.name}'s request window at its smallest supported size.`,
              );
            }
            const child = children[0];
            checkSlice = child;
            delete checkContext.cursorSlice;
            delete checkContext.cursorRange;
            if (child.cursorSlice !== undefined) checkContext.cursorSlice = structuredClone(child.cursorSlice);
            if (child.cursorRange !== undefined) checkContext.cursorRange = { ...child.cursorRange };
            requestWindowSplitDepth += 1;
            continue;
          }
          if (error instanceof PaginationResetRequiredError) {
            const reset = this.options.paginationReset;
            if (reset === undefined) {
              throw new ConfigurationError(
                `HTTP stream ${this.name} received RESET_PAGINATION without pagination_reset configuration`,
                { cause: error },
              );
            }
            if (reset.action !== 'RESET') {
              throw new ConfigurationError(
                `HTTP stream ${this.name} cannot apply SPLIT_USING_CURSOR during a connection check because no cursor record has been read`,
                { cause: error },
              );
            }
            if (paginationResetCount >= 1) {
              throw new ConfigurationError(`HTTP stream ${this.name} repeated RESET_PAGINATION for the same connection check`);
            }
            paginationResetCount += 1;
            continue;
          }
          if (!(error instanceof PageSizeReductionRequiredError)) throw error;
          if (reducer === undefined) {
            throw new ConfigurationError(
              `HTTP stream ${this.name} received REDUCE_PAGE_SIZE without page_size_reduction configuration`,
              { cause: error },
            );
          }
          await reducer.reduce(error.message, signal);
        }
      }
    } catch (error) {
      requestFailed = true;
      requestError = error;
    }
    try {
      await checkSlice?.afterCheck?.();
    } catch (error) {
      if (!requestFailed) throw error;
    }
    if (requestFailed) throw requestError;
  }

  async *readRecords(
    client: HttpClient,
    config: JsonObject,
    initialState: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal?: AbortSignal,
    syncMode: AirbyteSyncMode = 'full_refresh',
    stateForStream?: (name: string, namespace?: string | null) => JsonObject,
    cursorFieldOverride?: string[],
    configuredStream?: ConfiguredAirbyteStream,
    cursorSliceOverride?: JsonObject,
    sliceOverride?: HttpStreamSlice[],
    requestWindowSplitDepth = 0,
    maxConcurrentPartitions = 1,
    propertyChunksOverride?: string[][],
    requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter,
    recursionDepth = 0,
  ): AsyncGenerator<HttpStreamReadResult> {
    const cursorField = cursorFieldOverride ?? this.cursorField;
    if (cursorField !== undefined && cursorField.length === 0) {
      throw new ConfigurationError(`HTTP stream ${this.name} cursorField must contain at least one field`);
    }
    if (cursorField !== undefined && this.options.cursorFieldMustBeTopLevel && cursorField.length !== 1) {
      throw new ConfigurationError(`HTTP stream ${this.name} cursorField must contain one top-level field`);
    }
    const hasPartitionSlices = this.options.partitions !== undefined || this.options.partitionProvider !== undefined;
    const globalSubstreamCursor = this.options.globalSubstreamCursor === true && syncMode === 'incremental';
    const isPartitioned = (this.options.statePartitioned ?? hasPartitionSlices) && !globalSubstreamCursor;
    // Each partition must read from the same starting cursor before the shared cursor advances.
    const sharedPartitionCursor = hasPartitionSlices && !isPartitioned
      && syncMode === 'incremental' && cursorField !== undefined && sliceOverride === undefined;
    const requestPartitioned = this.options.requestPartitioned
      ?? (hasPartitionSlices || this.options.recursivePartition !== undefined);
    const partitions = this.options.partitions ?? [{}];
    if (this.options.partitionProvider === undefined && this.options.partitions !== undefined && partitions.length === 0) return;
    const uniquePartitionKeys = new Set(partitions.map((partition) => stableJson(partition)));
    const hasPartitionCursorState = cursorField !== undefined
      || this.options.getUpdatedStateAfterPass !== undefined
      || this.options.stateType === 'sync_token';
    const canParallelizeState = syncMode === 'full_refresh'
      || isPartitioned && !globalSubstreamCursor && hasPartitionCursorState;
    if (maxConcurrentPartitions > 1
      && this.options.partitionProvider === undefined
      && this.options.partitions !== undefined
      && partitions.length > 1
      && uniquePartitionKeys.size === partitions.length
      && this.options.queryProperties === undefined
      && sliceOverride === undefined
      && canParallelizeState) {
      yield* this.readSlicesConcurrently(
        client,
        config,
        initialState,
        authenticator,
        signal,
        syncMode,
        stateForStream,
        cursorFieldOverride,
        configuredStream,
        cursorSliceOverride,
        requestWindowSplitDepth,
        partitions.map((partition) => ({ partition: structuredClone(partition) })),
        maxConcurrentPartitions,
        false,
        undefined,
        requestConcurrencyLimiter,
      );
      return;
    }
    const propertyChunks = propertyChunksOverride ?? (this.options.queryProperties === undefined
      ? undefined
      : await this.options.queryProperties.getPropertyChunks({
        client,
        config,
        ...(authenticator === undefined ? {} : { authenticator }),
        ...(signal === undefined ? {} : { signal }),
        ...(requestConcurrencyLimiter === undefined ? {} : { requestConcurrencyLimiter }),
        ...(configuredStream === undefined ? {} : { configuredStream }),
      }));
    if (propertyChunks !== undefined && propertyChunks.length === 0) {
      throw new ConfigurationError(`HTTP stream ${this.name} returned no query property chunks`);
    }
    if (this.options.stateType === 'sync_token' && syncMode === 'incremental' && !isPartitioned
      && initialState.state_type === 'sync_token' && Array.isArray(initialState.states)) {
      throw new ConfigurationError('Unpartitioned SyncTokenCursor state cannot contain partitioned tokens');
    }

    const initialCursorState = globalSubstreamCursor
      ? globalSubstreamCursorState(initialState, cursorField, this.options.compareCursorValues)
      : cursorState(initialState);
    let requestState = syncMode === 'incremental' && !isPartitioned
      ? structuredClone(initialCursorState)
      : {};
    let sharedCursorState = structuredClone(requestState);
    const initialGlobalCursorState = globalSubstreamCursor ? structuredClone(requestState) : undefined;
    const globalCursorLookbackWindowMs = globalSubstreamCursor
      ? globalSubstreamLookbackWindowMs(initialState)
      : undefined;
    const globalCursorSyncStartedAt = performance.now();
    const hasPassState = this.options.getUpdatedStateAfterPass !== undefined;
    const partitionStates = isPartitioned && syncMode === 'incremental'
      && (cursorField !== undefined || hasPassState)
      ? loadPartitionStates(
        initialState,
        this.options.partitionProvider === undefined ? partitions : [],
        this.options.stateType,
      )
      : undefined;
    let dependencyState = isJsonObject(initialState.parent_state)
      ? structuredClone(initialState.parent_state)
      : undefined;
    const seenPartitionKeys = new Set<string>();
    const pageSizeReducers = new Map<string, PageSizeReducer>();
    const slices: AsyncIterable<HttpStreamSlice> = sliceOverride !== undefined
      ? (async function* () {
        for (const slice of sliceOverride) yield slice;
      }())
      : this.options.partitionProvider === undefined
        ? (async function* () {
          for (const partition of partitions) yield { partition: structuredClone(partition) };
        }())
        : this.options.partitionProvider({
        client,
        config,
        initialState: structuredClone(initialState),
        ...(authenticator === undefined ? {} : { authenticator }),
        ...(signal === undefined ? {} : { signal }),
        ...(requestConcurrencyLimiter === undefined ? {} : { requestConcurrencyLimiter }),
        syncMode,
        ...(stateForStream === undefined ? {} : { stateForStream }),
        ...(globalCursorLookbackWindowMs === undefined ? {} : { globalCursorLookbackWindowMs }),
        stateForPartition: (partition) => {
          if (initialGlobalCursorState !== undefined) return structuredClone(initialGlobalCursorState);
          const partitionState = partitionStates === undefined
            ? undefined
            : findPartitionState(partitionStates, partition)?.cursor;
          return structuredClone(partitionState ?? (partitionStates === undefined
            ? requestState
            : this.options.stateType === 'sync_token' ? {} : defaultPartitionCursor(initialState)));
        },
        });

    if (maxConcurrentPartitions > 1
      && this.options.partitionProvider !== undefined
      && sliceOverride === undefined
      && !globalSubstreamCursor
      && (syncMode === 'full_refresh' || partitionStates !== undefined)
      && canParallelizeState) {
      yield* this.readProvidedSlicesConcurrently(
        client,
        config,
        initialState,
        authenticator,
        signal,
        syncMode,
        stateForStream,
        cursorFieldOverride,
        configuredStream,
        cursorSliceOverride,
        requestWindowSplitDepth,
        slices,
        propertyChunks,
        partitionStates,
        dependencyState,
        maxConcurrentPartitions,
        (nextDependencyState) => { dependencyState = structuredClone(nextDependencyState); },
        requestConcurrencyLimiter,
      );
      return;
    }

    for await (const slice of trackHttpSlices(slices)) {
      throwIfAborted(signal);
      if (slice.partition === undefined) {
        if (slice.dependencyState !== undefined) {
          dependencyState = structuredClone(slice.dependencyState);
          if (!globalSubstreamCursor && !sharedPartitionCursor) {
            const baseState = partitionStates === undefined
              ? requestState
              : serializePartitionStates(partitionStates, dependencyState, this.options.stateType);
            const streamState = withDependencyState(baseState, dependencyState);
            yield { streamState, stateOnly: true };
          }
        }
        continue;
      }
      let currentSlice = slice;
      const streamPartition = slice.partition;
      const partitionKey = stableJson(streamPartition);
      seenPartitionKeys.add(partitionKey);
      if (partitionStates !== undefined) findPartitionState(partitionStates, streamPartition);
      if (partitionStates !== undefined && !partitionStates.has(partitionKey)) {
        partitionStates.set(partitionKey, {
          partition: structuredClone(streamPartition),
          cursor: this.options.stateType === 'sync_token' ? {} : defaultPartitionCursor(initialState),
        });
      }
      let streamState = partitionStates?.get(partitionKey)?.cursor ?? structuredClone(requestState);
      const checkpointCursor = structuredClone(streamState);
      const deferCheckpoint = this.options.checkpointOnSliceComplete !== false
        && syncMode === 'incremental' && cursorField !== undefined;
      const orderedCheckpoints = this.options.checkpointOnSliceComplete === false
        && syncMode === 'incremental' && cursorField !== undefined && !globalSubstreamCursor;
      let completedCursor = structuredClone(streamState);
      let lastRecordCursor: string | number | undefined;
      let orderedCheckpointsSuspended = false;
      const mergeChildCursor = (childState: JsonObject): JsonObject => {
        if (cursorField === undefined) return childState;
        const current = readPath(streamState, cursorField);
        const child = readPath(childState, cursorField);
        if ((typeof current === 'string' || typeof current === 'number')
          && (typeof child === 'string' || typeof child === 'number')
          && (this.options.compareCursorValues ?? compareCursor)(current, child) > 0) {
          return { ...childState, ...streamState };
        }
        return childState;
      };
      const updateRecordState = (record: JsonObject): void => {
        if (syncMode !== 'incremental' || cursorField === undefined) return;
        if (orderedCheckpoints && !orderedCheckpointsSuspended) {
          const value = readPath(record, cursorField);
          if (typeof value !== 'string' && (typeof value !== 'number' || !Number.isFinite(value))) {
            throw new ConfigurationError(`Record is missing cursor field ${cursorField.join('.')}`);
          }
          if (lastRecordCursor !== undefined) {
            const comparison = (this.options.compareCursorValues ?? compareCursor)(value, lastRecordCursor);
            if (comparison < 0) {
              throw new ConfigurationError(`HTTP stream ${this.name} returned cursors out of order`);
            }
            if (comparison > 0) {
              completedCursor = structuredClone(streamState);
              if (partitionStates !== undefined) {
                partitionStates.set(partitionKey, {
                  partition: structuredClone(streamPartition),
                  cursor: structuredClone(completedCursor),
                });
              }
            }
          }
          lastRecordCursor = value;
        }
        streamState = this.options.getUpdatedState
          ? this.options.getUpdatedState(streamState, record)
          : updateCursorState(streamState, record, cursorField, this.options.compareCursorValues);
        if (partitionStates !== undefined && !deferCheckpoint && !orderedCheckpoints) {
          partitionStates.set(partitionKey, {
            partition: structuredClone(streamPartition),
            cursor: structuredClone(streamState),
          });
        }
      };
      const partitionRequestState = structuredClone(streamState);
      let pageSizeReducer = pageSizeReducers.get(partitionKey);
      if (pageSizeReducer === undefined && this.options.pageSizeReduction !== undefined) {
        pageSizeReducer = new PageSizeReducer(this.options.pageSizeReduction, this.name);
        pageSizeReducers.set(partitionKey, pageSizeReducer);
      }
      const initialPageToken = this.options.pagination?.initialPageToken === undefined
        ? undefined
        : structuredClone(this.options.pagination.initialPageToken);
      let nextPageToken = initialPageToken === undefined ? undefined : structuredClone(initialPageToken);
      const seenPageTokens = new Set<string>();
      if (initialPageToken !== undefined) seenPageTokens.add(stableJson(initialPageToken));
      let emittedRecords = 0;
      let splitStateChanged = false;
      let passRecordCount = 0;
      let lastPassRecord: JsonObject | undefined;
      let sameSliceResetCount = 0;
      let passCompleted = false;
      let completedPage: {
        body: unknown;
        response: Response;
        context: HttpRequestContext;
      } | undefined;

      let pageNumber = 0;
      let recursiveSequenceNumber = 0;
      const resetPaginationPass = (cause?: unknown): void => {
        const reset = this.options.paginationReset;
        if (reset === undefined) {
          throw new ConfigurationError(
            `HTTP stream ${this.name} received RESET_PAGINATION without pagination_reset configuration`,
            cause === undefined ? undefined : { cause },
          );
        }
        if (reset.action === 'RESET') {
          if (sameSliceResetCount >= 1) {
            throw new ConfigurationError(`HTTP stream ${this.name} repeated RESET_PAGINATION for the same slice`);
          }
          sameSliceResetCount += 1;
        } else {
          if (lastPassRecord === undefined || reset.reduceSlice === undefined) {
            throw new ConfigurationError(
              `HTTP stream ${this.name} cannot split pagination without a cursor record from the current pass`,
              cause === undefined ? undefined : { cause },
            );
          }
          const reducedSlice = reset.reduceSlice(currentSlice, lastPassRecord);
          const previousStart = currentSlice.cursorRange?.start;
          const nextStart = reducedSlice.cursorRange?.start;
          if (previousStart === undefined || nextStart === undefined || nextStart <= previousStart) {
            throw new ConfigurationError(
              `HTTP stream ${this.name} SPLIT_USING_CURSOR did not advance its datetime cursor range`,
              cause === undefined ? undefined : { cause },
            );
          }
          currentSlice = reducedSlice;
          sameSliceResetCount = 0;
        }
        if (orderedCheckpoints && emittedRecords > 0) orderedCheckpointsSuspended = true;
        nextPageToken = initialPageToken === undefined ? undefined : structuredClone(initialPageToken);
        seenPageTokens.clear();
        if (initialPageToken !== undefined) seenPageTokens.add(stableJson(initialPageToken));
        pageNumber = 0;
        passRecordCount = 0;
        lastPassRecord = undefined;
        passCompleted = false;
        completedPage = undefined;
      };

      while (true) {
        throwIfAborted(signal);
        const context: HttpRequestContext = {
          config,
          streamState: structuredClone(partitionRequestState),
          currentState: structuredClone(streamState),
          ...(requestPartitioned ? { streamPartition: structuredClone(streamPartition) } : {}),
          ...(currentSlice.extraFields === undefined ? {} : { streamExtraFields: structuredClone(currentSlice.extraFields) }),
          ...(configuredStream === undefined
            ? {}
            : { configuredSchema: structuredClone(configuredStream.stream.json_schema) }),
          ...(currentSlice.creationResponse === undefined ? {} : { creationResponse: currentSlice.creationResponse }),
          ...(currentSlice.pollingResponse === undefined ? {} : { pollingResponse: currentSlice.pollingResponse }),
          ...(currentSlice.downloadTarget === undefined ? {} : { downloadTarget: currentSlice.downloadTarget }),
          ...(currentSlice.cursorSlice === undefined && cursorSliceOverride === undefined
            ? {}
            : { cursorSlice: { ...structuredClone(cursorSliceOverride ?? {}), ...structuredClone(currentSlice.cursorSlice ?? {}) } }),
          ...(currentSlice.cursorRange === undefined ? {} : { cursorRange: { ...currentSlice.cursorRange } }),
          syncMode,
          ...(cursorField === undefined ? {} : { cursorField: [...cursorField] }),
          pageNumber,
          ...(requestConcurrencyLimiter === undefined ? {} : { requestConcurrencyLimiter }),
          ...(pageSizeReducer?.pageSizeOverride === undefined
            ? {}
            : { pageSizeOverride: pageSizeReducer.pageSizeOverride }),
          ...(nextPageToken === undefined ? {} : { nextPageToken }),
          ...(signal === undefined ? {} : { signal }),
        };
        const pageRecords: JsonObject[] = [];
        const paginationRecords: JsonObject[] = [];
        const mergedRecords = new Map<string, JsonObject>();
        const unmergedRecords: JsonObject[] = [];
        let ignoredResponse = false;
        let response: Response | undefined;
        let body: unknown;
        let paginationBody: unknown;
        let pageRecordCount = 0;
        let paginationContext = context;
        const chunks = propertyChunks ?? [undefined];
        const mergeKeyFields = propertyChunks === undefined
          ? undefined
          : this.options.queryProperties?.mergeKey;
        const mergeQueryChunks = mergeKeyFields !== undefined;
        const emitRecord = (record: JsonObject): {
          record: JsonObject;
          streamState: JsonObject;
          streamPartition: JsonObject;
          streamSlice: JsonObject;
        } => {
          updateRecordState(record);
          emittedRecords += 1;
          passRecordCount += 1;
          lastPassRecord = structuredClone(record);
          return {
            record,
            streamState: sharedPartitionCursor ? structuredClone(initialState) : globalSubstreamCursor
              ? structuredClone(initialState)
              : withDependencyState(
                partitionStates === undefined
                  ? orderedCheckpoints ? completedCursor : deferCheckpoint ? checkpointCursor : streamState
                  : serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
                dependencyState,
              ),
            streamPartition: structuredClone(streamPartition),
            streamSlice: {
              ...structuredClone(streamPartition),
              ...(currentSlice.cursorSlice === undefined ? {} : structuredClone(currentSlice.cursorSlice)),
              ...(currentSlice.extraFields === undefined ? {} : { extra_fields: structuredClone(currentSlice.extraFields) }),
            },
          };
        };
        const recursivePartition = this.options.recursivePartition;
        const stream = this;
        const emitExpandedRecord = async function* (record: JsonObject): AsyncGenerator<HttpStreamReadResult> {
          const sequenceNumber = recursiveSequenceNumber++;
          if (recursivePartition !== undefined && record[recursivePartition.hasChildrenField]
            && recursionDepth < recursivePartition.maxDepth) {
            const id = record[recursivePartition.recordIdField];
            if (typeof id !== 'string' && typeof id !== 'number' || id === '') {
              throw new ConfigurationError('Recursive HTTP record is missing its partition ID');
            }
            const childSlice: HttpStreamSlice = {
              partition: { [recursivePartition.partitionField]: id, parent_slice: {} },
              ...(currentSlice.cursorSlice === undefined ? {} : { cursorSlice: structuredClone(currentSlice.cursorSlice) }),
              ...(currentSlice.cursorRange === undefined ? {} : { cursorRange: { ...currentSlice.cursorRange } }),
            };
            const children = stream.readRecords(
              client, config, initialState, authenticator, signal, syncMode, stateForStream,
              cursorFieldOverride, configuredStream, cursorSliceOverride, [childSlice],
              requestWindowSplitDepth, 1, propertyChunks, requestConcurrencyLimiter, recursionDepth + 1,
            );
            for await (const child of children) {
              if (child.trace !== undefined) {
                yield child;
              } else if (child.record !== undefined) {
                const emitted = emitRecord(child.record);
                yield {
                  ...emitted,
                  ...(child.streamPartition === undefined ? {} : { streamPartition: child.streamPartition }),
                  ...(child.streamSlice === undefined ? {} : { streamSlice: child.streamSlice }),
                };
              }
            }
          }
          if (recursivePartition?.parentSequenceNumber && isJsonObject(record.parent)) {
            record = { ...record, parent: { ...record.parent, sequence_number: sequenceNumber } };
          }
          yield emitRecord(record);
        };
        const emitProcessedRecord = async function* (record: JsonObject): AsyncGenerator<HttpStreamReadResult> {
          const processed = stream.options.processCustomRecord === undefined
            ? [record]
            : await stream.options.processCustomRecord(record, context);
          for (const item of processed) {
            throwIfAborted(signal);
            if (recursivePartition === undefined) yield emitRecord(item);
            else yield* emitExpandedRecord(item);
          }
        };
        if (this.options.customReadRecords !== undefined) {
          const customRecords = await this.options.customReadRecords({
            client,
            ...(authenticator === undefined ? {} : { authenticator }),
            config,
            streamName: this.name,
            streamSlice: {
              ...structuredClone(streamPartition),
              ...(currentSlice.cursorSlice === undefined ? {} : structuredClone(currentSlice.cursorSlice)),
              ...(currentSlice.extraFields === undefined
                ? {}
                : { extra_fields: structuredClone(currentSlice.extraFields) }),
            },
            recordsSchema: structuredClone(this.jsonSchema),
            ...(configuredStream === undefined
              ? {}
              : { configuredSchema: structuredClone(configuredStream.stream.json_schema) }),
            streamState: structuredClone(partitionRequestState),
            syncMode,
            ...(cursorField === undefined ? {} : { cursorField: [...cursorField] }),
            ...(signal === undefined ? {} : { signal }),
          });
          for await (const rawRecord of customRecords) {
            throwIfAborted(signal);
            if (!isJsonObject(rawRecord)) {
              throw new ConfigurationError(`Custom retriever for ${this.name} must emit object records`);
            }
            yield* emitProcessedRecord(rawRecord);
          }
          passCompleted = true;
          break;
        }
        let reductionRequired: PageSizeReductionRequiredError | undefined;
        let paginationResetRequired: PaginationResetRequiredError | undefined;
        let requestWindowSplitRequired: RequestWindowSplitRequiredError | undefined;
        for (const chunk of chunks) {
          throwIfAborted(signal);
          const chunkContext: HttpRequestContext = chunk === undefined
            ? context
            : {
              ...context,
              streamExtraFields: {
                ...(context.streamExtraFields ?? {}),
                query_properties: [...chunk],
              },
            };
          paginationContext = chunkContext;
          const request = await this.buildRequest(chunkContext);
          let result: HttpSendResult | undefined;
          try {
            for await (const sendEvent of sendWithRateLimitEvents(client, request.url, request.init, {
              retryable: this.isRetryable(chunkContext, request.init.method ?? 'GET'),
              useCache: this.options.useCache === true,
              ...(this.options.cacheContext === undefined ? {} : { cacheContext: this.options.cacheContext }),
              ...(this.options.cacheScope === undefined ? {} : { cacheScope: this.options.cacheScope }),
              ...(this.options.maxResponseBytes === undefined ? {} : { maxResponseBytes: this.options.maxResponseBytes }),
              ...(this.options.connectTimeoutMs === undefined ? {} : { connectTimeoutMs: this.options.connectTimeoutMs }),
              ...(this.options.readTimeoutMs === undefined ? {} : { readTimeoutMs: this.options.readTimeoutMs }),
              ...(this.options.useTcpKeepalive === undefined ? {} : { useTcpKeepalive: this.options.useTcpKeepalive }),
              ...(requestConcurrencyLimiter === undefined ? {} : { concurrencyLimiter: requestConcurrencyLimiter }),
              streamResponse: this.options.streamResponse !== undefined,
              ...this.authenticatorSendOptions(authenticator, chunkContext),
              ...(this.options.errorHandler === undefined
                ? {}
                : { errorHandler: this.options.errorHandler, context: chunkContext }),
            }, this.name, this.namespace)) {
              if (sendEvent.type === 'RATE_LIMITED') {
                yield { streamState: structuredClone(streamState), trace: sendEvent.trace };
              } else {
                result = sendEvent.result;
              }
            }
          } catch (error) {
            if (error instanceof RequestWindowSplitRequiredError) {
              requestWindowSplitRequired = error;
              break;
            }
            if (error instanceof PaginationResetRequiredError) {
              paginationResetRequired = error;
              break;
            }
            if (!(error instanceof PageSizeReductionRequiredError)) throw error;
            reductionRequired = error;
            break;
          }
          if (result === undefined) throw new SyncError(`HTTP stream ${this.name} request completed without a response`);
          if (result.ignored) {
            ignoredResponse = true;
            break;
          }
          response = result.response;
          let records: JsonObject[];
          let chunkPageRecordCount: number;
          if (this.options.streamResponse !== undefined) {
            const streamResult = this.options.streamResponse(response, chunkContext);
            records = [];
            const retainRecords = this.options.retainStreamedRecordsForPagination ?? true;
            for await (const record of streamResult.records) {
              throwIfAborted(signal);
              if (!mergeQueryChunks) {
                if (retainRecords) paginationRecords.push(record);
                yield* emitProcessedRecord(record);
              } else {
                records.push(record);
              }
            }
            chunkPageRecordCount = streamResult.paginationRecordCount();
            body = undefined;
            paginationBody = undefined;
          } else {
            body = this.options.decodeResponse === undefined
              ? await parseJsonResponse(response)
              : await this.options.decodeResponse(response, chunkContext);
            paginationBody = body;
            const parseResult = this.options.parseResponse
              ? await this.options.parseResponse(body, response, chunkContext)
              : extractRecords(body, this.options.recordsPath);
            records = Array.isArray(parseResult) ? parseResult : parseResult.records;
            chunkPageRecordCount = Array.isArray(parseResult)
              ? records.length
              : parseResult.paginationRecordCount ?? records.length;
            if (!Array.isArray(parseResult) && Object.hasOwn(parseResult, 'paginationBody')) {
              paginationBody = parseResult.paginationBody;
            }
            if (!mergeQueryChunks) {
              paginationRecords.push(...records);
              for (const record of records) {
                throwIfAborted(signal);
                yield* emitProcessedRecord(record);
              }
            }
          }
          pageRecordCount += chunkPageRecordCount;
          if (chunkContext.stopPagination === true) context.stopPagination = true;
          for (const record of records) {
            if (mergeKeyFields === undefined) continue;
            const mergeKey = httpQueryMergeKey(record, mergeKeyFields);
            if (mergeKey === undefined) {
              unmergedRecords.push(record);
              yield* emitProcessedRecord(record);
              continue;
            }
            const existing = mergedRecords.get(mergeKey);
            if (existing === undefined) mergedRecords.set(mergeKey, structuredClone(record));
            else mergeHttpQueryRecord(existing, record);
          }
        }
        if (reductionRequired !== undefined) {
          if (pageSizeReducer === undefined) {
            throw new ConfigurationError(
              `HTTP stream ${this.name} received REDUCE_PAGE_SIZE without page_size_reduction configuration`,
              { cause: reductionRequired },
            );
          }
          await pageSizeReducer.reduce(reductionRequired.message, signal);
          continue;
        }
        if (requestWindowSplitRequired !== undefined) {
          const splitting = this.options.requestWindowSplitting;
          if (splitting === undefined) {
            throw new ConfigurationError(
              `HTTP stream ${this.name} received SPLIT_REQUEST_WINDOW without request_window_splitting configuration`,
              { cause: requestWindowSplitRequired },
            );
          }
          if (requestWindowSplitDepth >= MAX_REQUEST_WINDOW_SPLIT_DEPTH) {
            throw requestWindowSplitExhaustedError(
              splitting,
              requestWindowSplitRequired,
              `Stream ${this.name} could not split its request window within ${MAX_REQUEST_WINDOW_SPLIT_DEPTH} levels.`,
            );
          }
          const children = splitting.splitSlice(currentSlice);
          if (children === undefined) {
            throw requestWindowSplitExhaustedError(
              splitting,
              requestWindowSplitRequired,
              `The API kept rejecting stream ${this.name}'s request window at its smallest supported size.`,
            );
          }
          if (orderedCheckpoints && emittedRecords > 0) orderedCheckpointsSuspended = true;
          const childInitialState = (child: HttpStreamSlice): JsonObject => {
            if (globalSubstreamCursor) {
              return {
                state: structuredClone(checkpointCursor),
                ...(dependencyState === undefined ? {} : { parent_state: structuredClone(dependencyState) }),
              };
            }
            if (partitionStates === undefined) return withDependencyState(checkpointCursor, dependencyState);
            const childStates = new Map(partitionStates);
            const childPartition = child.partition ?? streamPartition;
            const childKey = stableJson(childPartition);
            if (childKey !== partitionKey) childStates.delete(partitionKey);
            childStates.set(childKey, { partition: structuredClone(childPartition), cursor: structuredClone(checkpointCursor) });
            return serializePartitionStates(childStates, dependencyState, this.options.stateType);
          };
          const originalStreamSlice = {
            ...structuredClone(streamPartition),
            ...(slice.cursorSlice === undefined ? {} : structuredClone(slice.cursorSlice)),
            ...(slice.extraFields === undefined ? {} : { extra_fields: structuredClone(slice.extraFields) }),
          };
          for (const child of children) {
            const childSlice: HttpStreamSlice = { ...child };
            delete childSlice.afterCheck;
            delete childSlice.afterSlice;
            delete childSlice.dependencyState;
            const childRecords = this.readRecords(
              client,
              config,
              childInitialState(childSlice),
              authenticator,
              signal,
              syncMode,
              stateForStream,
              cursorFieldOverride,
              configuredStream,
              cursorSliceOverride,
              [childSlice],
              requestWindowSplitDepth + 1,
              1,
              propertyChunks,
              requestConcurrencyLimiter,
              recursionDepth,
            );
            for await (const childResult of childRecords) {
              if (childResult.trace !== undefined) {
                yield childResult;
                continue;
              }
              if (childResult.record !== undefined) {
                updateRecordState(childResult.record);
                emittedRecords += 1;
                yield {
                  ...childResult,
                  ...(sharedPartitionCursor ? { streamState: structuredClone(initialState) } : deferCheckpoint || orderedCheckpoints ? { streamState: withDependencyState(
                    partitionStates === undefined ? orderedCheckpoints ? completedCursor : checkpointCursor
                      : serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
                    dependencyState,
                  ) } : {}),
                  streamSlice: structuredClone(originalStreamSlice),
                };
                continue;
              }
              if (!childResult.stateOnly) continue;
              splitStateChanged = true;
              if (orderedCheckpoints) {
                const childState = partitionStates === undefined
                  ? cursorState(childResult.streamState)
                  : loadPartitionStates(childResult.streamState, [], this.options.stateType)
                    .get(stableJson(childSlice.partition ?? streamPartition))?.cursor;
                if (childState !== undefined) streamState = mergeChildCursor(childState);
                continue;
              }
              if (globalSubstreamCursor) {
                streamState = mergeChildCursor(globalSubstreamCursorState(
                  childResult.streamState,
                  cursorField,
                  this.options.compareCursorValues,
                ));
              } else if (partitionStates !== undefined) {
                const childStates = loadPartitionStates(
                  childResult.streamState,
                  [],
                  this.options.stateType,
                );
                const childState = childStates.get(stableJson(childSlice.partition ?? streamPartition));
                if (childState !== undefined) {
                  streamState = mergeChildCursor(structuredClone(childState.cursor));
                  partitionStates.set(partitionKey, { partition: structuredClone(streamPartition), cursor: streamState });
                }
              } else {
                streamState = mergeChildCursor(cursorState(childResult.streamState));
              }
            }
          }
          break;
        }
        if (paginationResetRequired !== undefined) {
          resetPaginationPass(paginationResetRequired);
          continue;
        }
        if (ignoredResponse || response === undefined) break;
        if (mergeQueryChunks) {
          pageRecords.push(...unmergedRecords, ...mergedRecords.values());
          pageRecordCount = pageRecords.length;
        }
        if (mergeQueryChunks) {
          for (const record of mergedRecords.values()) {
            throwIfAborted(signal);
            yield* emitProcessedRecord(record);
          }
        }
        if (!Number.isSafeInteger(pageRecordCount) || pageRecordCount < 0) {
          throw new ConfigurationError(`HTTP stream ${this.name} returned an invalid pagination record count`);
        }

        const pageContext = {
          ...paginationContext,
          currentState: structuredClone(streamState),
          pageRecordCount,
          ...(context.stopPagination === true || paginationContext.stopPagination === true
            ? { stopPagination: true }
            : {}),
        };
        const paginationRecordsForPage = mergeQueryChunks ? pageRecords : paginationRecords;
        const recordLimitReached = this.options.paginationReset?.numberOfRecords !== undefined
          && passRecordCount >= this.options.paginationReset.numberOfRecords;
        const pageToken = pageContext.stopPagination || recordLimitReached ? undefined : await (this.options.nextPageToken
          ? await this.options.nextPageToken(paginationBody, response, pageContext, paginationRecordsForPage)
          : this.options.pagination?.nextPageToken(paginationBody, response, pageContext, paginationRecordsForPage));
        pageSizeReducer?.onSuccessfulPage();
        if (recordLimitReached) {
          resetPaginationPass();
          continue;
        }
        if (pageToken === undefined) {
          passCompleted = true;
          completedPage = { body: paginationBody, response, context: pageContext };
          break;
        }
        const serializedToken = stableJson(pageToken);
        if (seenPageTokens.has(serializedToken)) {
          throw new ConfigurationError(`HTTP stream ${this.name} returned a repeated pagination token`);
        }
        seenPageTokens.add(serializedToken);
        nextPageToken = pageToken;
        if (pageNumber >= this.maxPages - 1) {
          throw new ConfigurationError(`HTTP stream ${this.name} exceeded its ${this.maxPages} page limit`);
        }
        pageNumber += 1;
      }

      await currentSlice.afterSlice?.();

      let stateChangedAfterPass = splitStateChanged;
      if ((deferCheckpoint || orderedCheckpoints) && stableJson(streamState) !== stableJson(checkpointCursor)) {
        if (partitionStates !== undefined) {
          partitionStates.set(partitionKey, {
            partition: structuredClone(streamPartition),
            cursor: structuredClone(streamState),
          });
        }
        stateChangedAfterPass = true;
      }
      if (syncMode === 'incremental' && passCompleted && completedPage !== undefined && hasPassState) {
        const updated = await this.options.getUpdatedStateAfterPass!(
          streamState,
          completedPage.body,
          completedPage.response,
          completedPage.context,
        );
        if (updated !== undefined && stableJson(updated) !== stableJson(streamState)) {
          streamState = structuredClone(updated);
          if (partitionStates !== undefined) {
            partitionStates.set(partitionKey, {
              partition: structuredClone(streamPartition),
              cursor: structuredClone(streamState),
            });
          }
          stateChangedAfterPass = true;
        }
      }

      if (sharedPartitionCursor && cursorField !== undefined) {
        const current = readPath(sharedCursorState, cursorField);
        const candidate = readPath(streamState, cursorField);
        if ((typeof candidate === 'string' || typeof candidate === 'number')
          && (typeof current !== 'string' && typeof current !== 'number'
            || (this.options.compareCursorValues ?? compareCursor)(candidate, current) >= 0)) {
          sharedCursorState = structuredClone(streamState);
        }
        if (slice.dependencyState !== undefined) dependencyState = structuredClone(slice.dependencyState);
        continue;
      }

      if (globalSubstreamCursor) {
        if (slice.dependencyState !== undefined) dependencyState = structuredClone(slice.dependencyState);
      } else if (slice.dependencyState !== undefined) {
        dependencyState = structuredClone(slice.dependencyState);
        yield {
          streamState: withDependencyState(
            partitionStates === undefined
              ? streamState
              : serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
            dependencyState,
          ),
          stateOnly: true,
        };
      } else if (stateChangedAfterPass) {
        yield {
          streamState: partitionStates === undefined
            ? withDependencyState(streamState, dependencyState)
            : serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
          stateOnly: true,
        };
      } else if (emittedRecords === 0 && partitionStates !== undefined) {
        yield {
          streamState: serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
          stateOnly: true,
        };
      }
      if (partitionStates === undefined && syncMode === 'incremental') {
        requestState = structuredClone(streamState);
      }
    }

    if (sharedPartitionCursor) {
      const streamState = globalSubstreamCursor
        ? serializeGlobalSubstreamCursorState(
          sharedCursorState, dependencyState, Math.max(1, Math.ceil((performance.now() - globalCursorSyncStartedAt) / 1000)),
        )
        : withDependencyState(sharedCursorState, dependencyState);
      yield { streamState, stateOnly: true };
      return;
    }

    if (this.options.stateType === 'sync_token' && partitionStates !== undefined
      && this.options.partitionProvider !== undefined) {
      let removedState = false;
      for (const partitionKey of partitionStates.keys()) {
        if (seenPartitionKeys.has(partitionKey)) continue;
        partitionStates.delete(partitionKey);
        removedState = true;
      }
      if (removedState) {
        yield {
          streamState: serializePartitionStates(partitionStates, dependencyState, this.options.stateType),
          stateOnly: true,
        };
      }
    }
    if (globalSubstreamCursor) {
      yield {
        streamState: serializeGlobalSubstreamCursorState(
          requestState,
          dependencyState,
          Math.max(1, Math.ceil((performance.now() - globalCursorSyncStartedAt) / 1000)),
        ),
        stateOnly: true,
      };
    }
  }

  private async *readProvidedSlicesConcurrently(
    client: HttpClient,
    config: JsonObject,
    initialState: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal: AbortSignal | undefined,
    syncMode: AirbyteSyncMode,
    stateForStream: ((name: string, namespace?: string | null) => JsonObject) | undefined,
    cursorFieldOverride: string[] | undefined,
    configuredStream: ConfiguredAirbyteStream | undefined,
    cursorSliceOverride: JsonObject | undefined,
    requestWindowSplitDepth: number,
    slices: AsyncIterable<HttpStreamSlice>,
    propertyChunks: string[][] | undefined,
    partitionStates: Map<string, HttpPartitionState> | undefined,
    initialDependencyState: JsonObject | undefined,
    maxConcurrency: number,
    onDependencyState: (dependencyState: JsonObject) => void,
    requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter,
  ): AsyncGenerator<HttpStreamReadResult> {
    const workerLimit = Math.max(1, maxConcurrency);
    const seenPartitionKeys = new Set<string>();
    let dependencyState = initialDependencyState === undefined
      ? undefined
      : structuredClone(initialDependencyState);
    let batch: HttpStreamSlice[] = [];
    let batchPartitionKeys = new Set<string>();
    const pendingSlices = new Set<HttpStreamSlice>();
    const stream = this;
    const flushBatch = async function* (): AsyncGenerator<HttpStreamReadResult> {
      if (batch.length === 0) return;
      const batchSlices = batch;
      batch = [];
      batchPartitionKeys = new Set<string>();
      const batchInitialState = partitionStates === undefined
        ? withDependencyState(initialState, dependencyState)
        : serializePartitionStates(partitionStates, dependencyState, stream.options.stateType);
      for await (const result of stream.readSlicesConcurrently(
        client,
        config,
        batchInitialState,
        authenticator,
        signal,
        syncMode,
        stateForStream,
        cursorFieldOverride,
        configuredStream,
        cursorSliceOverride,
        requestWindowSplitDepth,
        batchSlices,
        workerLimit,
        true,
        propertyChunks,
        requestConcurrencyLimiter,
      )) {
        if (partitionStates !== undefined && Array.isArray(result.streamState.states)) {
          const nextStates = loadPartitionStates(result.streamState, [], stream.options.stateType);
          partitionStates.clear();
          for (const [key, value] of nextStates) partitionStates.set(key, value);
        }
        yield result;
      }
      for (const slice of batchSlices) pendingSlices.delete(slice);
    };

    try {
      for await (const slice of trackHttpSlices(slices)) {
        pendingSlices.add(slice);
        throwIfAborted(signal);
        if (slice.partition === undefined) {
          yield* flushBatch();
          if (slice.dependencyState !== undefined) {
            dependencyState = structuredClone(slice.dependencyState);
            onDependencyState(dependencyState);
            const state = partitionStates === undefined
              ? withDependencyState(initialState, dependencyState)
              : serializePartitionStates(partitionStates, dependencyState, stream.options.stateType);
            yield { streamState: withDependencyState(state, dependencyState), stateOnly: true };
          }
          pendingSlices.delete(slice);
          continue;
        }

        const partitionKey = stableJson(slice.partition);
        seenPartitionKeys.add(partitionKey);
        if (partitionStates !== undefined) findPartitionState(partitionStates, slice.partition);
        if (batch.length >= workerLimit || batchPartitionKeys.has(partitionKey)) {
          yield* flushBatch();
        }
        batch.push(slice);
        batchPartitionKeys.add(partitionKey);
        if (slice.dependencyState !== undefined) {
          yield* flushBatch();
          dependencyState = structuredClone(slice.dependencyState);
          onDependencyState(dependencyState);
          const state = partitionStates === undefined
            ? withDependencyState(initialState, dependencyState)
            : serializePartitionStates(partitionStates, dependencyState, stream.options.stateType);
          yield { streamState: withDependencyState(state, dependencyState), stateOnly: true };
        } else if (batch.length >= workerLimit) {
          yield* flushBatch();
        }
      }
      yield* flushBatch();

      if (stream.options.stateType === 'sync_token' && partitionStates !== undefined) {
        let removedState = false;
        for (const partitionKey of partitionStates.keys()) {
          if (seenPartitionKeys.has(partitionKey)) continue;
          partitionStates.delete(partitionKey);
          removedState = true;
        }
        if (removedState) {
          yield {
            streamState: serializePartitionStates(partitionStates, dependencyState, stream.options.stateType),
            stateOnly: true,
          };
        }
      }
    } finally {
      for (const slice of pendingSlices) await abandonHttpSlice(slice);
    }
  }

  private async *readSlicesConcurrently(
    client: HttpClient,
    config: JsonObject,
    initialState: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal: AbortSignal | undefined,
    syncMode: AirbyteSyncMode,
    stateForStream: ((name: string, namespace?: string | null) => JsonObject) | undefined,
    cursorFieldOverride: string[] | undefined,
    configuredStream: ConfiguredAirbyteStream | undefined,
    cursorSliceOverride: JsonObject | undefined,
    requestWindowSplitDepth: number,
    slices: HttpStreamSlice[],
    maxConcurrency: number,
    preserveExistingStates: boolean,
    propertyChunks: string[][] | undefined,
    requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter,
  ): AsyncGenerator<HttpStreamReadResult> {
    throwIfAborted(signal);
    const partitions = slices.flatMap((slice) => (
      slice.partition === undefined ? [] : [slice.partition]
    ));
    const workerCount = Math.min(maxConcurrency, slices.length);
    if (workerCount === 0) return;
    const queue = new AsyncBoundedQueue<{
      partition: JsonObject;
      result: HttpStreamReadResult;
    }>(Math.max(1, workerCount * 2));
    const controller = new AbortController();
    const abortFromParent = (): void => {
      controller.abort(signal?.reason);
      queue.close(signal === undefined ? new Error('HTTP partition read was cancelled') : abortReason(signal));
    };
    signal?.addEventListener('abort', abortFromParent, { once: true });
    if (signal?.aborted) abortFromParent();
    const committedStates = loadPartitionStates(
      initialState,
      preserveExistingStates ? [] : partitions,
      this.options.stateType,
    );
    for (const partition of partitions) {
      const key = stableJson(partition);
      if (!committedStates.has(key)) {
        committedStates.set(key, {
          partition: structuredClone(partition),
          cursor: this.options.stateType === 'sync_token' ? {} : defaultPartitionCursor(initialState),
        });
      }
    }
    const dependencyState = isJsonObject(initialState.parent_state)
      ? structuredClone(initialState.parent_state)
      : undefined;
    let nextSliceIndex = 0;
    let activeWorkers = workerCount;
    const runWorker = async (): Promise<void> => {
      try {
        while (nextSliceIndex < slices.length) {
          throwIfAborted(controller.signal);
          const slice = slices[nextSliceIndex++]!;
          if (slice.partition === undefined) {
            throw new ConfigurationError('Concurrent HTTP reads require a partition on every slice');
          }
          const partition = slice.partition;
          const records = this.readRecords(
            client,
            config,
            initialState,
            authenticator,
            controller.signal,
            syncMode,
            stateForStream,
            cursorFieldOverride,
            configuredStream,
            cursorSliceOverride,
            [slice],
            requestWindowSplitDepth,
            1,
            propertyChunks,
            requestConcurrencyLimiter,
          );
          for await (const result of records) {
            await queue.push({ partition, result });
          }
        }
      } catch (error) {
        queue.close(error);
        controller.abort(error);
        throw error;
      } finally {
        activeWorkers -= 1;
        if (activeWorkers === 0) queue.close();
      }
    };
    const workers = Array.from({ length: workerCount }, () => runWorker());

    let completed = false;
    try {
      while (true) {
        throwIfAborted(signal);
        const item = await queue.next();
        if (item.done) break;
        const { partition, result } = item.value;
        const { parent_state: _parentState, ...baseState } = result.streamState;
        let streamState = withDependencyState(baseState, dependencyState);
        if (syncMode === 'incremental') {
          if (Array.isArray(result.streamState.states) || result.streamState.state_type === 'sync_token') {
            const partitionKey = stableJson(partition);
            const workerStates = loadPartitionStates(result.streamState, [], this.options.stateType);
            const updatedState = workerStates.get(partitionKey);
            if (updatedState !== undefined) committedStates.set(partitionKey, structuredClone(updatedState));
          }
          streamState = serializePartitionStates(committedStates, dependencyState, this.options.stateType);
        }
        yield { ...result, streamState };
      }
      completed = true;
    } finally {
      if (!controller.signal.aborted) controller.abort(new Error(`HTTP stream ${this.name} read was cancelled`));
      queue.close();
      signal?.removeEventListener('abort', abortFromParent);
      await Promise.allSettled(workers);
      if (!completed) for (const slice of slices) await abandonHttpSlice(slice);
    }
  }

  private async buildRequest(
    context: HttpRequestContext,
  ): Promise<{ url: URL; init: RequestInit }> {
    const url = new URL(await this.options.url(context));
    const paginationParams = this.options.pagination?.requestParams(context);
    const requestParams = await this.options.requestParams?.(context);
    for (const [key, value] of Object.entries({ ...paginationParams, ...requestParams })) {
      url.searchParams.delete(key);
      if (Array.isArray(value)) {
        for (const item of value) url.searchParams.append(key, String(item));
      } else {
        url.searchParams.set(key, String(value));
      }
    }
    const headers = new Headers(await this.options.requestHeaders?.(context));
    const requestBody = await this.options.requestBody?.(context);
    const method = await this.options.requestMethod?.(context) ?? 'GET';
    const isJsonBody = isPlainJsonObject(requestBody);
    const body = requestBody === undefined
      ? undefined
      : isJsonBody ? JSON.stringify(requestBody) : requestBody;
    if (isJsonBody && !headers.has('content-type')) headers.set('content-type', 'application/json');
    return {
      url,
      init: {
        method,
        headers,
        ...(body === undefined ? {} : { body }),
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      },
    };
  }

  private authenticatorSendOptions(
    authenticator: HttpAuthenticator | undefined,
    context: HttpRequestContext,
  ): Pick<HttpSendOptions, 'prepareAttempt' | 'refreshAuthentication' | 'observeResponse' | 'retryWithoutBackoff'> {
    const activeAuthenticator = authenticator ?? this.options.requestAuthenticator;
    if (activeAuthenticator === undefined) return {};
    return {
      prepareAttempt: async (input, init, attempt) => {
        const attemptInit = { ...init, headers: new Headers(init.headers) };
        const prepared = await activeAuthenticator.prepareAttempt?.(input, attemptInit, context.config, context);
        if (prepared !== undefined) return prepared;
        if (authenticator !== undefined || attempt > 0) {
          await activeAuthenticator.apply(attemptInit.headers as Headers, context.config);
        }
        return attemptInit;
      },
      ...(activeAuthenticator.refreshAfterRejection === undefined ? {} : {
        refreshAuthentication: (_input: string | URL, init: RequestInit) => (
          activeAuthenticator.refreshAfterRejection!(context.config, init.headers)
        ),
      }),
      ...(activeAuthenticator.observeResponse === undefined ? {} : {
        observeResponse: (input: string | URL, init: RequestInit, response: Response) => (
          activeAuthenticator.observeResponse!(input, init, response, context)
        ),
      }),
      ...(activeAuthenticator.retryWithoutBackoff === undefined ? {} : {
        retryWithoutBackoff: (input: string | URL, init: RequestInit, response: Response) => (
          activeAuthenticator.retryWithoutBackoff!(input, init, response, context)
        ),
      }),
    };
  }

  private isRetryable(context: HttpRequestContext, method: string): boolean {
    const configured = this.options.retryable;
    return typeof configured === 'function'
      ? configured(context)
      : configured ?? isRetryableMethod(method);
  }
}

export class StateDelegatingHttpStream extends HttpStream {
  constructor(
    private readonly fullRefreshStream: HttpStream,
    private readonly incrementalStream: HttpStream,
    private readonly shouldUseFullRefresh: (state: JsonObject) => boolean = (state) => Object.keys(state).length === 0,
  ) {
    super({
      name: incrementalStream.name,
      ...(incrementalStream.namespace === undefined ? {} : { namespace: incrementalStream.namespace }),
      parentStreamKeys: [...new Set([
        ...fullRefreshStream.parentStreamKeys,
        ...incrementalStream.parentStreamKeys,
      ])],
      jsonSchema: incrementalStream.jsonSchema,
      sourceDefinedCursor: incrementalStream.sourceDefinedCursor,
      supportsIncremental: true,
      checkpointInterval: incrementalStream.checkpointInterval,
      maxPages: incrementalStream.maxPages,
      url: () => {
        throw new ConfigurationError('StateDelegatingStream must resolve a branch before building a request');
      },
    });
    if (fullRefreshStream.name !== incrementalStream.name) {
      throw new ConfigurationError('StateDelegatingStream branch names must match');
    }
    if ((fullRefreshStream.namespace ?? null) !== (incrementalStream.namespace ?? null)) {
      throw new ConfigurationError('StateDelegatingStream branch namespaces must match');
    }
    if (!incrementalStream.supportsIncremental) {
      throw new ConfigurationError('StateDelegatingStream incremental_stream must support incremental syncs');
    }
  }

  override toAirbyteStream(): AirbyteStream {
    return {
      ...this.incrementalStream.toAirbyteStream(),
      supported_sync_modes: ['full_refresh', 'incremental'],
      ...(this.isFileBased ? { is_file_based: true } : {}),
    };
  }

  override get hasFileUploader(): boolean {
    return this.fullRefreshStream.hasFileUploader || this.incrementalStream.hasFileUploader;
  }

  override enableDefaultRequestCache(): void {
    this.fullRefreshStream.enableDefaultRequestCache();
    this.incrementalStream.enableDefaultRequestCache();
  }

  override get isFileBased(): boolean {
    return this.fullRefreshStream.isFileBased || this.incrementalStream.isFileBased;
  }

  override uploadFile(
    record: JsonObject,
    fileTransfer: AirbyteFileTransferConfig | undefined,
    signal?: AbortSignal,
    initialState: JsonObject = {},
  ): Promise<AirbyteRecordMessageFileReference | undefined> {
    const selectedStream = this.shouldUseFullRefresh(initialState)
      ? this.fullRefreshStream
      : this.incrementalStream;
    return selectedStream.uploadFile(record, fileTransfer, signal, initialState);
  }

  override check(
    client: HttpClient,
    config: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.fullRefreshStream.check(client, config, authenticator, signal);
  }

  override async *readRecords(
    client: HttpClient,
    config: JsonObject,
    initialState: JsonObject,
    authenticator: HttpAuthenticator | undefined,
    signal?: AbortSignal,
    syncMode: AirbyteSyncMode = 'full_refresh',
    stateForStream?: (name: string, namespace?: string | null) => JsonObject,
    cursorFieldOverride?: string[],
    configuredStream?: ConfiguredAirbyteStream,
    cursorSliceOverride?: JsonObject,
    sliceOverride?: HttpStreamSlice[],
    requestWindowSplitDepth = 0,
    maxConcurrentPartitions = 1,
    propertyChunksOverride?: string[][],
    requestConcurrencyLimiter?: HttpRequestConcurrencyLimiter,
  ): AsyncGenerator<HttpStreamReadResult> {
    const useFullRefresh = this.shouldUseFullRefresh(initialState);
    const selectedStream = useFullRefresh ? this.fullRefreshStream : this.incrementalStream;
    const selectedState = useFullRefresh ? {} : initialState;
    if (useFullRefresh && Object.keys(initialState).length > 0 && syncMode === 'incremental') {
      yield { streamState: {}, stateOnly: true };
    }
    yield* selectedStream.readRecords(
      client,
      config,
      selectedState,
      authenticator,
      signal,
      syncMode,
      stateForStream,
      cursorFieldOverride,
      configuredStream,
      cursorSliceOverride,
      sliceOverride,
      requestWindowSplitDepth,
      maxConcurrentPartitions,
      propertyChunksOverride,
      requestConcurrencyLimiter,
    );
  }
}

function httpQueryMergeKey(record: JsonObject, fields: string[]): string | undefined {
  if (fields.length === 0) return undefined;
  const values: Array<string | number | boolean> = [];
  for (const field of fields) {
    if (!Object.hasOwn(record, field)) return undefined;
    const value = record[field];
    if (value === undefined || value === null) return undefined;
    if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
      throw new ConfigurationError(`QueryProperties merge key ${field} must be a string, number, or boolean`);
    }
    values.push(value);
  }
  return JSON.stringify(values);
}

function mergeHttpQueryRecord(target: JsonObject, source: JsonObject): void {
  for (const [key, value] of Object.entries(source)) {
    const current = Object.hasOwn(target, key) ? target[key] : undefined;
    if (isJsonObject(current) && isJsonObject(value)) mergeHttpQueryRecord(current, value);
    else Object.defineProperty(target, key, {
      value: structuredClone(value), enumerable: true, writable: true, configurable: true,
    });
  }
}

export interface HttpApiSourceOptions {
  specification: ConnectorSpecification;
  streams: HttpStream[] | ((config: JsonObject) => HttpStream[]);
  authenticator?: HttpAuthenticator;
  client?: HttpClient;
  concurrencyLevel?: number;
  streamGroups?: ReadonlyMap<string, string>;
  supportsFileTransfer?: boolean;
}

export class HttpApiSource implements AirbyteSource {
  private readonly client: HttpClient;
  readonly supportsFileTransfer: boolean;

  constructor(private readonly options: HttpApiSourceOptions) {
    this.client = options.client ?? new HttpClient();
    this.supportsFileTransfer = options.supportsFileTransfer
      ?? (Array.isArray(options.streams) && options.streams.some((stream) => stream.hasFileUploader));
    if (options.concurrencyLevel !== undefined
      && (!Number.isSafeInteger(options.concurrencyLevel) || options.concurrencyLevel < 1)) {
      throw new TypeError('HTTP API source concurrencyLevel must be a positive integer');
    }
  }

  spec(): ConnectorSpecification {
    return structuredClone(this.options.specification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const streams = this.streamsFor(config);
      if (streams.length === 0) return { status: 'FAILED', message: 'The source does not define any streams' };
      await streams[0]!.check(this.client, config, this.options.authenticator, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: safeErrorMessage(error) };
    }
  }

  discover(config: JsonObject, signal?: AbortSignal): AirbyteCatalog {
    throwIfAborted(signal);
    return { streams: this.streamsFor(config).map((stream) => stream.toAirbyteStream()) };
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    _dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteMessage> {
    const manager = new ConnectorStateManager(state ?? []);
    const streams = this.streamsFor(config);
    const streamsByKey = new Map(streams.map((stream) => [streamKey(stream.name, stream.namespace), stream]));
    const concurrencyLevel = this.options.concurrencyLevel ?? 1;
    type StreamTask = {
      configured: ConfiguredAirbyteStream;
      stream: HttpStream;
      name: string;
      namespace: string | null | undefined;
      key: string;
      dependencies: string[];
      group?: string;
      completion: Promise<void>;
      complete(): void;
    };
    const tasks: StreamTask[] = catalog.streams.map((configured) => {
      throwIfAborted(signal);
      const name = configured.stream.name;
      const namespace = configured.stream.namespace;
      const key = streamKey(name, namespace);
      const stream = streamsByKey.get(key);
      if (!stream) throw new ConfigurationError(`Configured stream ${name} is not available from this source`);
      if (!stream.toAirbyteStream().supported_sync_modes.includes(configured.sync_mode)) {
        throw new ConfigurationError(`Stream ${name} does not support ${configured.sync_mode} syncs`);
      }
      if (stream.hasFileUploader && configured.include_files !== false && fileTransfer === undefined) {
        throw new ConfigurationError(`Stream ${name} needs a file transfer staging directory`);
      }
      let complete!: () => void;
      const completion = new Promise<void>((resolve) => { complete = resolve; });
      const group = this.options.streamGroups?.get(key);
      return {
        configured,
        stream,
        name,
        namespace,
        key,
        dependencies: [],
        ...(group === undefined ? {} : { group }),
        completion,
        complete,
      };
    });
    const tasksByKey = new Map<string, StreamTask[]>();
    for (const task of tasks) {
      const matches = tasksByKey.get(task.key) ?? [];
      matches.push(task);
      tasksByKey.set(task.key, matches);
    }
    for (const task of tasks) {
      task.dependencies = task.stream.parentStreamKeys.filter((key) => tasksByKey.has(key));
    }
    const visiting = new Set<string>();
    const visited = new Set<string>();
    const validateDependencies = (key: string): void => {
      if (visiting.has(key)) {
        const task = tasksByKey.get(key)?.[0];
        throw new ConfigurationError(`Configured stream dependencies contain a cycle at ${task?.name ?? key}`);
      }
      if (visited.has(key)) return;
      visiting.add(key);
      for (const dependency of tasksByKey.get(key)?.[0]?.dependencies ?? []) validateDependencies(dependency);
      visiting.delete(key);
      visited.add(key);
    };
    for (const task of tasks) validateDependencies(task.key);

    const client = this.client;
    const authenticator = this.options.authenticator;
    const readStream = async function* (
      task: StreamTask,
      taskSignal: AbortSignal,
      requestLimiter: HttpRequestConcurrencyLimiter,
      partitionConcurrency: number,
    ): AsyncGenerator<AirbyteMessage> {
      const { configured, stream, name, namespace } = task;
      let streamState = manager.getStreamState(name, namespace);
      let hasEmittedState = false;
      if (configured.sync_mode === 'incremental') {
        const migration = stream.migrateState(streamState);
        streamState = migration.streamState;
        if (migration.migrated) {
          manager.setStreamState(name, namespace, streamState);
          yield streamStateEnvelope(name, namespace, streamState, 0);
          hasEmittedState = true;
        }
      }
      const uploaderState = structuredClone(streamState);
      let recordsSinceCheckpoint = 0;
      let recordsRead = 0;
      const records = stream.readRecords(
        client,
        config,
        streamState,
        authenticator,
        taskSignal,
        configured.sync_mode,
        (parentName, parentNamespace) => manager.getStreamState(parentName, parentNamespace),
        configured.stream.source_defined_cursor === true ? undefined : configured.cursor_field,
        configured,
        undefined,
        undefined,
        0,
        partitionConcurrency,
        undefined,
        requestLimiter,
      );
      for await (const result of records) {
        if (result.trace !== undefined) {
          yield { type: 'TRACE', trace: result.trace };
          continue;
        }
        if (result.record === undefined) {
          streamState = result.streamState;
          if (configured.sync_mode === 'incremental') {
            manager.setStreamState(name, namespace, streamState);
            yield streamStateEnvelope(name, namespace, streamState, recordsSinceCheckpoint);
            recordsSinceCheckpoint = 0;
            hasEmittedState = true;
          }
          continue;
        }
        const fileReference = configured.include_files === false
          ? undefined
          : await stream.uploadFile(result.record, fileTransfer, taskSignal, uploaderState);
        yield {
          type: 'RECORD',
          record: {
            stream: name,
            data: result.record,
            emitted_at: Date.now(),
            ...(namespace === undefined ? {} : { namespace }),
            ...(fileReference === undefined ? {} : { file_reference: fileReference }),
          },
        };
        recordsRead += 1;
        streamState = result.streamState;
        if (configured.sync_mode === 'incremental') {
          recordsSinceCheckpoint += 1;
          if (recordsSinceCheckpoint >= stream.checkpointInterval) {
            manager.setStreamState(name, namespace, streamState);
            yield streamStateEnvelope(name, namespace, streamState, recordsSinceCheckpoint);
            recordsSinceCheckpoint = 0;
            hasEmittedState = true;
          }
        }
      }
      if (configured.sync_mode === 'incremental'
        && (recordsSinceCheckpoint > 0 || !hasEmittedState)) {
        manager.setStreamState(name, namespace, streamState);
        yield streamStateEnvelope(name, namespace, streamState, recordsSinceCheckpoint);
      } else if (configured.sync_mode === 'full_refresh') {
        yield streamStateEnvelope(name, namespace, {}, recordsRead);
      }
    };

    const queue = new AsyncBoundedQueue<AirbyteMessage>(Math.max(1, concurrencyLevel * 2));
    const controller = new AbortController();
    const abortFromParent = (): void => {
      controller.abort(signal?.reason);
      queue.close();
    };
    signal?.addEventListener('abort', abortFromParent, { once: true });
    if (signal?.aborted) abortFromParent();
    const streamLimiter = new AsyncSemaphore(concurrencyLevel);
    const requestLimiter = new AsyncSemaphore(concurrencyLevel);
    const groupLocks = new Map<string, AsyncSemaphore>();
    const partitionConcurrency = Math.max(
      1,
      Math.floor(concurrencyLevel / Math.min(concurrencyLevel, Math.max(1, tasks.length))),
    );
    const producers = tasks.map(async (task) => {
      let releaseGroup: (() => void) | undefined;
      let releaseStream: (() => void) | undefined;
      try {
        const dependencies = task.dependencies.flatMap((key) => tasksByKey.get(key) ?? []);
        await Promise.all(dependencies.map((dependency) => dependency.completion));
        throwIfAborted(controller.signal);
        if (task.group !== undefined) {
          let groupLock = groupLocks.get(task.group);
          if (groupLock === undefined) {
            groupLock = new AsyncSemaphore(1);
            groupLocks.set(task.group, groupLock);
          }
          releaseGroup = await groupLock.acquire(controller.signal);
        }
        releaseStream = await streamLimiter.acquire(controller.signal);
        for await (const message of readStream(task, controller.signal, requestLimiter, partitionConcurrency)) {
          await queue.push(message);
        }
      } catch (error) {
        if (!controller.signal.aborted) {
          controller.abort(error);
          queue.close(error);
        }
        throw error;
      } finally {
        releaseStream?.();
        releaseGroup?.();
        task.complete();
      }
    });
    void Promise.allSettled(producers).then(() => queue.close());

    try {
      while (true) {
        throwIfAborted(signal);
        const item = await queue.next();
        if (item.done) break;
        yield item.value;
      }
      throwIfAborted(signal);
    } finally {
      if (!controller.signal.aborted) {
        controller.abort(new Error('HTTP API source read was cancelled'));
      }
      queue.close();
      signal?.removeEventListener('abort', abortFromParent);
      await Promise.allSettled(producers);
    }
  }

  private streamsFor(config: JsonObject): HttpStream[] {
    const streams = typeof this.options.streams === 'function'
      ? this.options.streams(config)
      : this.options.streams;
    const keys = new Set<string>();
    for (const stream of streams) {
      const key = streamKey(stream.name, stream.namespace);
      if (keys.has(key)) throw new ConfigurationError(`HTTP source contains duplicate stream ${stream.name}`);
      keys.add(key);
    }
    return streams;
  }
}

function streamStateEnvelope(
  name: string,
  namespace: string | null | undefined,
  streamState: JsonObject,
  recordCount: number,
): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
      stream_state: structuredClone(streamState),
    },
    sourceStats: { recordCount },
  });
}

function extractRecords(body: unknown, path?: string[]): JsonObject[] {
  const selected = path === undefined ? defaultRecordArray(body) : readPath(body, path);
  if (!Array.isArray(selected)) throw new ConfigurationError('HTTP response record selection must resolve to an array');
  return selected.map((record, index) => {
    if (!isJsonObject(record)) throw new ConfigurationError(`HTTP response record at index ${index} must be an object`);
    return record;
  });
}

function defaultRecordArray(body: unknown): unknown {
  if (Array.isArray(body)) return body;
  if (!isJsonObject(body)) {
    if (body === null) return [];
    throw new ConfigurationError('HTTP response must be a JSON object or array');
  }
  for (const key of ['data', 'results', 'items']) {
    if (Object.hasOwn(body, key) && Array.isArray(body[key])) return body[key];
  }
  return [body];
}

function updateCursorState(
  currentState: JsonObject,
  record: JsonObject,
  cursorField: string[],
  compareValues: (left: string | number, right: string | number) => number = compareCursor,
): JsonObject {
  const value = readPath(record, cursorField);
  if (typeof value !== 'string' && typeof value !== 'number') {
    throw new ConfigurationError(`Record is missing cursor field ${cursorField.join('.')}`);
  }
  const current = readPath(currentState, cursorField);
  if (typeof current === 'string' || typeof current === 'number') {
    if (compareValues(value, current) <= 0) return currentState;
  } else {
    // Validate the first cursor too, before it can become a checkpoint.
    compareValues(value, value);
  }
  return writePath(currentState, cursorField, value);
}

interface HttpPartitionState {
  partition: JsonObject;
  cursor: JsonObject;
}

function findPartitionState(
  states: Map<string, HttpPartitionState>,
  partition: JsonObject,
): HttpPartitionState | undefined {
  const key = stableJson(partition);
  const existing = states.get(key);
  if (existing !== undefined) return existing;
  if (!isJsonObject(partition.parent_slice) || Object.keys(partition.parent_slice).length !== 0) return undefined;

  // Legacy migrations omit the empty parent slice used by substream routers.
  const { parent_slice: _parentSlice, ...legacyPartition } = partition;
  const legacyKey = stableJson(legacyPartition);
  const legacy = states.get(legacyKey);
  if (legacy === undefined) return undefined;
  const normalized = { partition: structuredClone(partition), cursor: legacy.cursor };
  states.delete(legacyKey);
  states.set(key, normalized);
  return normalized;
}

function loadPartitionStates(
  initialState: JsonObject,
  partitions: JsonObject[],
  stateType?: string,
): Map<string, HttpPartitionState> {
  const states = new Map<string, HttpPartitionState>();
  if (stateType === 'sync_token') {
    if (initialState.state_type === 'sync_token') {
      if (Object.hasOwn(initialState, 'token')) {
        throw new ConfigurationError('Partitioned SyncTokenCursor state cannot contain an unpartitioned token');
      }
      if (initialState.states !== undefined && !Array.isArray(initialState.states)) {
        throw new ConfigurationError('Partitioned SyncTokenCursor state must contain a states array');
      }
      if (Array.isArray(initialState.states)) {
        for (const value of initialState.states) {
          if (!isJsonObject(value) || !isJsonObject(value.partition) || !isJsonObject(value.cursor)
            || typeof value.cursor.token !== 'string' || value.cursor.token.length === 0) {
            throw new ConfigurationError('Partitioned SyncTokenCursor state contains an invalid partition token');
          }
          const partition = structuredClone(value.partition);
          states.set(stableJson(partition), { partition, cursor: structuredClone(value.cursor) });
        }
      }
    }
  } else if (Array.isArray(initialState.states)) {
    for (const value of initialState.states) {
      if (!isJsonObject(value) || !isJsonObject(value.partition) || !isJsonObject(value.cursor)) continue;
      const partition = structuredClone(value.partition);
      states.set(stableJson(partition), { partition, cursor: structuredClone(value.cursor) });
    }
  }

  const fallbackCursor = stateType === 'sync_token' ? {} : defaultPartitionCursor(initialState);
  if (stateType === 'sync_token' && partitions.length > 0) {
    const activePartitions = new Set(partitions.map((partition) => stableJson(partition)));
    for (const partitionKey of states.keys()) {
      if (!activePartitions.has(partitionKey)) states.delete(partitionKey);
    }
  }
  for (const partition of partitions) {
    const key = stableJson(partition);
    if (!states.has(key)) {
      states.set(key, { partition: structuredClone(partition), cursor: structuredClone(fallbackCursor) });
    }
  }
  return states;
}

function serializePartitionStates(
  states: Map<string, HttpPartitionState>,
  dependencyState?: JsonObject,
  stateType?: string,
): JsonObject {
  const serializedStates = [...states.values()]
    .filter(({ cursor }) => stateType !== 'sync_token'
      || typeof cursor.token === 'string' && cursor.token.length > 0)
    .map(({ partition, cursor }) => ({
      partition: structuredClone(partition),
      cursor: structuredClone(cursor),
    }));
  return {
    ...(stateType === undefined ? {} : { state_type: stateType }),
    ...(dependencyState === undefined ? {} : { parent_state: structuredClone(dependencyState) }),
    ...(stateType === undefined ? { use_global_cursor: false } : {}),
    states: serializedStates,
  };
}

function defaultPartitionCursor(initialState: JsonObject): JsonObject {
  if (initialState.use_global_cursor === true && isJsonObject(initialState.state)) {
    return structuredClone(initialState.state);
  }
  if (Array.isArray(initialState.states) || initialState.use_global_cursor === false) return {};
  return cursorState(initialState);
}

function cursorState(initialState: JsonObject): JsonObject {
  const { parent_state: _parentState, ...state } = initialState;
  return structuredClone(state);
}

function globalSubstreamCursorState(
  initialState: JsonObject,
  cursorField: string[] | undefined,
  compareValues: ((left: string | number, right: string | number) => number) | undefined,
): JsonObject {
  if (isJsonObject(initialState.state)) return structuredClone(initialState.state);
  if (Array.isArray(initialState.states)) {
    let latestState: JsonObject | undefined;
    let latestValue: string | number | undefined;
    for (const entry of initialState.states) {
      if (!isJsonObject(entry) || !isJsonObject(entry.cursor)) continue;
      const value = cursorField === undefined ? undefined : readPath(entry.cursor, cursorField);
      if (typeof value !== 'string' && typeof value !== 'number') {
        latestState ??= structuredClone(entry.cursor);
        continue;
      }
      if (latestValue === undefined || (compareValues ?? compareCursor)(value, latestValue) > 0) {
        latestValue = value;
        latestState = structuredClone(entry.cursor);
      }
    }
    if (latestState !== undefined) return latestState;
  }
  const {
    parent_state: _parentState,
    state_type: _stateType,
    states: _states,
    lookback_window: _lookbackWindow,
    use_global_cursor: _useGlobalCursor,
    ...state
  } = initialState;
  return structuredClone(state);
}

function globalSubstreamLookbackWindowMs(initialState: JsonObject): number | undefined {
  const lookbackSeconds = initialState.lookback_window;
  if (lookbackSeconds === undefined) return undefined;
  if (!Number.isSafeInteger(lookbackSeconds) || (lookbackSeconds as number) < 0) {
    throw new ConfigurationError('Global substream cursor lookback_window must be a non-negative integer');
  }
  const lookbackWindowMs = (lookbackSeconds as number) * 1000;
  if (!Number.isSafeInteger(lookbackWindowMs)) {
    throw new ConfigurationError('Global substream cursor lookback_window is too large');
  }
  return lookbackWindowMs;
}

function serializeGlobalSubstreamCursorState(
  cursorStateValue: JsonObject,
  dependencyState: JsonObject | undefined,
  lookbackWindowSeconds: number,
): JsonObject {
  return {
    state: structuredClone(cursorStateValue),
    ...(dependencyState === undefined ? {} : { parent_state: structuredClone(dependencyState) }),
    lookback_window: lookbackWindowSeconds,
  };
}

function withDependencyState(state: JsonObject, dependencyState?: JsonObject): JsonObject {
  if (dependencyState === undefined) return structuredClone(state);
  return { ...structuredClone(state), parent_state: structuredClone(dependencyState) };
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  if (isJsonObject(value)) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${stableJson(value[key])}`).join(',')}}`;
  }
  return JSON.stringify(value) ?? 'undefined';
}

function compareCursor(left: string | number, right: string | number): number {
  if (typeof left !== typeof right) {
    throw new ConfigurationError('Cursor values changed type during an incremental sync');
  }
  if (typeof left === 'number' && typeof right === 'number') return left - right;
  const leftString = String(left);
  const rightString = String(right);
  if (hasInvalidIsoCalendarDate(leftString.trim()) || hasInvalidIsoCalendarDate(rightString.trim())) {
    throw new ConfigurationError('HTTP cursor contains an invalid ISO calendar date');
  }
  const preciseComparison = compareIsoDatetimes(leftString, rightString);
  if (preciseComparison !== undefined) return preciseComparison;
  if (isDateCursor(leftString) && isDateCursor(rightString)) {
    return Date.parse(leftString) - Date.parse(rightString);
  }
  return leftString < rightString ? -1 : leftString > rightString ? 1 : 0;
}

function isDateCursor(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}(?:[Tt ].*)?$/u.test(value) && Number.isFinite(Date.parse(value));
}

function readPath(value: unknown, path: string[]): unknown {
  let current = value;
  for (const segment of path) {
    if (!isJsonObject(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function writePath(value: JsonObject, path: string[], nextValue: JsonValue): JsonObject {
  const result = structuredClone(value);
  let current = result;
  for (const segment of path.slice(0, -1)) {
    const child = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (isJsonObject(child)) {
      current = child;
    } else {
      const nested: JsonObject = {};
      defineJsonProperty(current, segment, nested);
      current = nested;
    }
  }
  const last = path.at(-1);
  if (last === undefined) throw new ConfigurationError('Cursor field cannot be empty');
  defineJsonProperty(current, last, nextValue);
  return result;
}

function defineJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

async function parseJsonResponse(response: Response): Promise<unknown> {
  const text = await readJsonText(response, 'HTTP response');
  if (text.length === 0) return null;
  try {
    return parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new ConfigurationError(`HTTP response: ${error.message}`, { cause: error });
    }
    throw new ConfigurationError('HTTP response was not valid JSON', { cause: error });
  }
}

function parseRetryAfter(value: string | null): number | undefined {
  if (value === null) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds * 1000;
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : undefined;
}

function numericPageToken(token: JsonObject | undefined, key: string): number | undefined {
  if (token === undefined || token[key] === undefined) return undefined;
  const value = token[key];
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(`Pagination token ${key} must be a non-negative whole number`);
  }
  return value;
}

function pageParameter(value: JsonValue): string | number {
  if (typeof value === 'string' || typeof value === 'number') return value;
  throw new ConfigurationError('Cursor pagination tokens must be strings or numbers');
}

export function defaultHttpResponseAction(status: number): HttpResponseAction {
  if (status >= 200 && status < 400) return 'SUCCESS';
  if (status === 429) return 'RATE_LIMITED';
  if (status === 400 || status === 401 || status === 403 || status === 404 || status === 405) return 'FAIL';
  return 'RETRY';
}

export function defaultHttpFailureType(status: number): AirbyteFailureType {
  if (status === 401 || status === 403) return 'config_error';
  if (status === 408 || status === 429 || status === 500 || status === 502 || status === 503 || status === 504) {
    return 'transient_error';
  }
  return 'system_error';
}

function isRetryableStatus(status: number): boolean {
  const action = defaultHttpResponseAction(status);
  return action === 'RETRY' || action === 'RATE_LIMITED';
}

function isRetryableMethod(method: string): boolean {
  const normalized = method.toUpperCase();
  return normalized === 'GET' || normalized === 'HEAD';
}

function requiredConfigString(config: JsonObject, name: string): string {
  const value = config[name];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Connector configuration must include ${name}`);
  }
  return value;
}

function optionalConfigString(config: JsonObject, name: string): string | undefined {
  const value = config[name];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Connector configuration field ${name} must be a non-empty string`);
  }
  return value;
}

function nonBlankOption(value: string | undefined, fallback: string, name: string): string {
  const resolved = value ?? fallback;
  if (resolved.trim().length === 0) throw new TypeError(`${name} must not be empty`);
  return resolved;
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 1) throw new TypeError(`${name} must be a positive integer`);
  return resolved;
}

function nonNegativeInteger(value: number | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 0) throw new TypeError(`${name} must be a non-negative integer`);
  return resolved;
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

async function waitForCacheFlight(flight: Promise<void>, signal?: AbortSignal): Promise<void> {
  if (signal === undefined) return flight;
  throwIfAborted(signal);
  await new Promise<void>((resolve, reject) => {
    const abort = (): void => {
      signal.removeEventListener('abort', abort);
      reject(abortReason(signal));
    };
    signal.addEventListener('abort', abort, { once: true });
    void flight.then(() => {
      signal.removeEventListener('abort', abort);
      resolve();
    });
    if (signal.aborted) abort();
  });
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

function isTimeout(error: unknown, seen = new Set<object>()): boolean {
  if ((typeof error !== 'object' && typeof error !== 'function') || error === null || seen.has(error)) return false;
  seen.add(error);
  const candidate = error as { name?: unknown; code?: unknown; cause?: unknown };
  if (candidate.name === 'TimeoutError'
    || candidate.name === 'AbortError'
    || typeof candidate.code === 'string' && (
      candidate.code === 'ETIMEDOUT'
      || candidate.code.includes('TIMEOUT')
    )) {
    return true;
  }
  return candidate.cause !== undefined && isTimeout(candidate.cause, seen);
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPlainJsonObject(value: unknown): value is JsonObject {
  if (!isJsonObject(value)) return false;
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (typeof value === 'object' && value !== null || typeof value === 'function')
    && typeof (value as { then?: unknown }).then === 'function';
}

function safeErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function streamKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

async function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  if (!Number.isFinite(milliseconds) || !Number.isSafeInteger(Math.ceil(milliseconds))) {
    throw new TypeError('Delay must be a finite number within the safe integer range');
  }
  let remaining = Math.max(0, Math.ceil(milliseconds));
  while (remaining > 0) {
    const duration = Math.min(remaining, MAX_TIMER_DELAY_MS);
    await delayChunk(duration, signal);
    remaining -= duration;
  }
}

function delayChunk(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    throwIfAborted(signal);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const abort = () => {
      if (timer !== undefined) clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(abortReason(signal!));
    };
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) {
      abort();
      return;
    }
    timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
  });
}
