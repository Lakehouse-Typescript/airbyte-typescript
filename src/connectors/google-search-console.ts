import { JWT, OAuth2Client } from 'google-auth-library';
import type { AuthClient } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { readJsonResponse } from './json-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { airbyteStreamState } from '../protocol/state.js';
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
import type { DeclarativeOAuthTokenUpdateCallback } from './declarative.js';

const SEARCH_CONSOLE_API = 'https://www.googleapis.com/webmasters/v3/';
const SEARCH_CONSOLE_SCOPE = 'https://www.googleapis.com/auth/webmasters.readonly';
const DEFAULT_START_DATE = '2021-01-01';
const DEFAULT_ROWS_PER_REQUEST = 5_000;
const DEFAULT_REQUESTS_PER_MINUTE = 1_200;
const MAX_REQUESTS_PER_MINUTE = 1_200;
const DATE_WINDOW_DAYS = 3;
const MAX_RETRIES = 5;
const LOAD_QUOTA_BACKOFF_MS = 15 * 60 * 1_000;
const MAX_LOAD_QUOTA_RETRIES = 1;
const MAX_SEARCH_ANALYTICS_START_ROW = 250_000;

type SearchConsoleStreamKind = 'sites' | 'sitemaps' | 'analytics';
type AnalyticsDimension = 'date' | 'country' | 'device' | 'page' | 'query';

interface AnalyticsReport {
  dimensions: AnalyticsDimension[];
  searchTypes: string[];
  aggregationType: 'auto' | 'byPage' | 'byProperty';
  searchAppearance?: boolean;
}

interface SearchConsoleStreamDefinition {
  name: string;
  kind: SearchConsoleStreamKind;
  schema: AirbyteJsonSchema;
  primaryKey: string[][];
  report?: AnalyticsReport;
}

interface SearchConsoleConfiguration {
  siteUrls: string[];
  startDate: string;
  endDate?: string;
  dataState: 'final' | 'all';
  requestsPerMinute: number;
  alwaysUseAggregationTypeAuto: boolean;
  customReports: Array<{ name: string; dimensions: AnalyticsDimension[] }>;
}

interface RequestBudget {
  nextRequestAt: number;
}

interface RequestOptions {
  method?: 'GET' | 'POST';
  body?: JsonObject;
}

const SEARCH_TYPES_WIDE = ['web', 'news', 'image', 'video', 'discover', 'googleNews', 'webMultimodal'];
const SEARCH_TYPES_STANDARD = ['web', 'news', 'image', 'video', 'googleNews', 'webMultimodal'];
const SEARCH_TYPES_QUERY = ['web', 'news', 'image', 'video', 'webMultimodal'];

const SEARCH_ANALYTICS_REPORTS: Array<{ name: string; report: AnalyticsReport }> = [
  {
    name: 'search_analytics_all_fields',
    report: { dimensions: ['date', 'country', 'device', 'page', 'query'], searchTypes: SEARCH_TYPES_QUERY, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_by_country',
    report: { dimensions: ['date', 'country'], searchTypes: SEARCH_TYPES_WIDE, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_by_date',
    report: { dimensions: ['date'], searchTypes: SEARCH_TYPES_WIDE, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_by_device',
    report: { dimensions: ['date', 'device'], searchTypes: SEARCH_TYPES_STANDARD, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_by_page',
    report: { dimensions: ['date', 'page'], searchTypes: SEARCH_TYPES_WIDE, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_by_query',
    report: { dimensions: ['date', 'query'], searchTypes: SEARCH_TYPES_QUERY, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_page_report',
    report: { dimensions: ['date', 'country', 'device', 'page'], searchTypes: SEARCH_TYPES_STANDARD, aggregationType: 'auto' },
  },
  {
    name: 'search_analytics_site_report_by_page',
    report: { dimensions: ['date', 'country', 'device'], searchTypes: SEARCH_TYPES_STANDARD, aggregationType: 'byPage' },
  },
  {
    name: 'search_analytics_site_report_by_site',
    report: { dimensions: ['date', 'country', 'device'], searchTypes: SEARCH_TYPES_STANDARD, aggregationType: 'byProperty' },
  },
  {
    name: 'search_analytics_keyword_page_report',
    report: {
      dimensions: ['date', 'country', 'device', 'query', 'page'],
      searchTypes: SEARCH_TYPES_QUERY,
      aggregationType: 'auto',
      searchAppearance: true,
    },
  },
  {
    name: 'search_analytics_keyword_site_report_by_page',
    report: {
      dimensions: ['date', 'country', 'device', 'query'],
      searchTypes: SEARCH_TYPES_QUERY,
      aggregationType: 'byPage',
      searchAppearance: true,
    },
  },
  {
    name: 'search_analytics_keyword_site_report_by_site',
    report: {
      dimensions: ['date', 'country', 'device', 'query'],
      searchTypes: SEARCH_TYPES_QUERY,
      aggregationType: 'byProperty',
      searchAppearance: true,
    },
  },
];

const SEARCH_CONSOLE_STREAMS: SearchConsoleStreamDefinition[] = [
  {
    name: 'sites',
    kind: 'sites',
    schema: {
      type: 'object',
      properties: {
        siteUrl: { type: ['string', 'null'] },
        permissionLevel: { type: ['string', 'null'] },
      },
      additionalProperties: true,
    },
    primaryKey: [['siteUrl']],
  },
  {
    name: 'sitemaps',
    kind: 'sitemaps',
    schema: {
      type: 'object',
      properties: {
        site_url: { type: ['string', 'null'] },
        path: { type: ['string', 'null'] },
        lastSubmitted: { type: ['string', 'null'], format: 'date-time' },
        isPending: { type: ['boolean', 'null'] },
        isSitemapsIndex: { type: ['boolean', 'null'] },
        type: { type: ['string', 'null'] },
        lastDownloaded: { type: ['string', 'null'], format: 'date-time' },
        warnings: { type: ['string', 'null'] },
        errors: { type: ['string', 'null'] },
        contents: { type: ['array', 'null'], items: { type: 'object', additionalProperties: true } },
      },
      additionalProperties: true,
    },
    primaryKey: [['site_url'], ['path']],
  },
  ...SEARCH_ANALYTICS_REPORTS.map(({ name, report }) => ({
    name,
    kind: 'analytics' as const,
    schema: analyticsSchema(report.dimensions, report.searchAppearance === true),
    primaryKey: analyticsPrimaryKey(report.dimensions, report.searchAppearance === true),
    report,
  })),
];

const googleSearchConsoleSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-search-console',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['site_urls', 'authorization'],
    additionalProperties: true,
    properties: {
      site_urls: {
        type: 'array',
        minItems: 1,
        items: { type: 'string', minLength: 1 },
        description: 'Search Console properties in their exact URL-prefix or sc-domain form.',
      },
      start_date: {
        type: 'string',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        default: DEFAULT_START_DATE,
        description: 'First date included in Search Analytics reports.',
      },
      end_date: {
        type: 'string',
        pattern: '^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'Last date included in Search Analytics reports. Omit to use the latest available data.',
      },
      authorization: {
        type: 'object',
        required: ['auth_type'],
        additionalProperties: true,
        properties: {
          auth_type: { type: 'string', enum: ['Client', 'Service'] },
          client_id: { type: 'string', minLength: 1, airbyte_secret: true },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
          access_token: { type: 'string', minLength: 1, airbyte_secret: true },
          service_account_info: { type: 'string', minLength: 1, airbyte_secret: true },
          email: { type: 'string', minLength: 1 },
        },
        oneOf: [
          {
            title: 'Google OAuth',
            required: ['auth_type', 'client_id', 'client_secret', 'refresh_token'],
            properties: { auth_type: { const: 'Client' } },
          },
          {
            title: 'Service Account Key Authentication',
            required: ['auth_type', 'service_account_info', 'email'],
            properties: { auth_type: { const: 'Service' } },
          },
        ],
      },
      custom_reports: {
        type: 'string',
        airbyte_hidden: true,
        description: 'Legacy JSON array of custom analytics reports.',
      },
      custom_reports_array: {
        type: 'array',
        items: {
          type: 'object',
          required: ['name', 'dimensions'],
          properties: {
            name: { type: 'string', minLength: 1 },
            dimensions: {
              type: 'array',
              items: { type: 'string', enum: ['country', 'date', 'device', 'page', 'query'] },
            },
          },
        },
      },
      data_state: {
        type: 'string',
        enum: ['final', 'all'],
        default: 'final',
        description: 'Choose finalized reports or include recent data that can continue to update.',
      },
      requests_per_minute: {
        type: 'integer',
        minimum: 1,
        maximum: MAX_REQUESTS_PER_MINUTE,
        default: DEFAULT_REQUESTS_PER_MINUTE,
        description: 'Maximum Search Analytics requests per minute for this source.',
      },
      always_use_aggregation_type_auto: {
        type: 'boolean',
        default: false,
        description: 'Use automatic aggregation for Search Analytics reports.',
      },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    predicate_key: ['authorization', 'auth_type'],
    predicate_value: 'Client',
    oauth_config_specification: {
      oauth_connector_input_specification: {
        consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fwebmasters.readonly&access_type=offline&{{state_param}}&include_granted_scopes=true&prompt=consent',
        access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
        scope: SEARCH_CONSOLE_SCOPE,
        extract_output: ['refresh_token', 'access_token'],
        client_id_key: 'client_id',
        client_secret_key: 'client_secret',
      },
      complete_oauth_output_specification: {
        type: 'object',
        properties: {
          access_token: { type: 'string', path_in_connector_config: ['authorization', 'access_token'] },
          refresh_token: { type: 'string', path_in_connector_config: ['authorization', 'refresh_token'] },
        },
      },
      complete_oauth_server_input_specification: {
        type: 'object',
        properties: { client_id: { type: 'string' }, client_secret: { type: 'string', airbyte_secret: true } },
      },
      complete_oauth_server_output_specification: {
        type: 'object',
        properties: {
          client_id: { type: 'string', path_in_connector_config: ['authorization', 'client_id'] },
          client_secret: { type: 'string', path_in_connector_config: ['authorization', 'client_secret'] },
        },
      },
    },
  },
};

export interface GoogleSearchConsoleSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

/** Reads Search Console properties, sitemaps, and Search Analytics reports. */
export class GoogleSearchConsoleSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly pendingTokenUpdates = new WeakMap<AuthClient, Promise<void>>();
  private readonly budgets = new WeakMap<JsonObject, RequestBudget>();

  constructor(private readonly options: GoogleSearchConsoleSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleSearchConsoleSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const settings = parseConfiguration(configuration);
      for (const siteUrl of settings.siteUrls) {
        throwIfAborted(signal);
        const result = await this.requestJson(
          configuration,
          siteUrlUrl(siteUrl),
          {},
          signal,
          `Search Console property ${siteUrl} could not be verified or accessed`,
        );
        if (!isJsonObject(result)) throw new ConfigurationError(`Search Console property ${siteUrl} returned invalid metadata`);
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  discover(configuration: JsonObject, signal?: AbortSignal): AirbyteCatalog {
    throwIfAborted(signal);
    const settings = parseConfiguration(configuration);
    return { streams: streamDefinitions(settings).map((stream) => airbyteStream(stream)) };
  }

  async *read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state: AirbyteStateMessage[] = [],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    const settings = parseConfiguration(configuration);
    const definitions = new Map(streamDefinitions(settings).map((stream) => [stream.name, stream]));
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const definition = definitions.get(configured.stream.name);
      if (definition === undefined) {
        throw new ConfigurationError(`Google Search Console stream ${configured.stream.name} is not available in this configuration`);
      }
      const namespace = configured.stream.namespace ?? undefined;
      if (definition.kind === 'sites') {
        requireFullRefresh(configured.stream.name, configured.sync_mode);
        for (const siteUrl of settings.siteUrls) {
          const response = await this.requestJson(configuration, siteUrlUrl(siteUrl), {}, signal);
          const record = toJsonObject(response);
          if (typeof record.siteUrl !== 'string') record.siteUrl = siteUrl;
          yield recordMessage(configured.stream.name, record, namespace);
        }
        continue;
      }
      if (definition.kind === 'sitemaps') {
        requireFullRefresh(configured.stream.name, configured.sync_mode);
        for (const siteUrl of settings.siteUrls) {
          const response = await this.requestJson(configuration, sitemapsUrl(siteUrl), {}, signal);
          if (!isJsonObject(response) || (response.sitemap !== undefined && !Array.isArray(response.sitemap))) {
            throw new SyncError(`Google Search Console returned an invalid sitemap response for ${siteUrl}`);
          }
          for (const sitemap of Array.isArray(response.sitemap) ? response.sitemap : []) {
            const record = toJsonObject(sitemap);
            record.site_url = siteUrl;
            yield recordMessage(configured.stream.name, record, namespace);
          }
        }
        continue;
      }
      if (configured.sync_mode !== 'full_refresh' && configured.sync_mode !== 'incremental') {
        throw new ConfigurationError(`Google Search Console stream ${configured.stream.name} does not support ${configured.sync_mode} syncs`);
      }
      const report = definition.report;
      if (report === undefined) throw new SyncError(`Google Search Console stream ${definition.name} has no report definition`);
      const previousCursor = configured.sync_mode === 'incremental'
        ? streamCursor(state, configured.stream.name, namespace)
        : undefined;
      const cursorStart = previousCursor === undefined ? settings.startDate : laterDate(settings.startDate, nextDate(previousCursor));
      const endDate = effectiveEndDate(settings);
      for (const interval of dateIntervals(cursorStart, endDate)) {
        throwIfAborted(signal);
        for (const siteUrl of settings.siteUrls) {
          for (const searchType of report.searchTypes) {
            throwIfAborted(signal);
            if (report.searchAppearance === true) {
              const appearances = await this.searchAppearances(
                configuration,
                settings,
                siteUrl,
                searchType,
                interval.start,
                interval.end,
                signal,
              );
              for (const appearance of appearances) {
                for await (const row of this.searchAnalyticsRows(
                  configuration,
                  settings,
                  siteUrl,
                  searchType,
                  report,
                  interval.start,
                  interval.end,
                  appearance,
                  signal,
                )) {
                  yield recordMessage(configured.stream.name, row, namespace);
                }
              }
            } else {
              for await (const row of this.searchAnalyticsRows(
                configuration,
                settings,
                siteUrl,
                searchType,
                report,
                interval.start,
                interval.end,
                undefined,
                signal,
              )) {
                yield recordMessage(configured.stream.name, row, namespace);
              }
            }
          }
        }
        if (configured.sync_mode === 'incremental') {
          yield streamStateMessage(configured.stream.name, namespace, { date: interval.end });
        }
      }
    }
  }

  private async *searchAnalyticsRows(
    configuration: JsonObject,
    settings: SearchConsoleConfiguration,
    siteUrl: string,
    searchType: string,
    report: AnalyticsReport,
    startDate: string,
    endDate: string,
    searchAppearance: string | undefined,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    const url = searchAnalyticsUrl(siteUrl);
    let startRow = 0;
    for (;;) {
      throwIfAborted(signal);
      const aggregationType = settings.alwaysUseAggregationTypeAuto
        || (report.aggregationType === 'byProperty' && (searchType === 'discover' || searchType === 'googleNews'))
        ? 'auto'
        : report.aggregationType;
      const body: JsonObject = {
        startDate,
        endDate,
        dimensions: report.dimensions,
        type: searchType,
        aggregationType,
        dataState: settings.dataState,
        rowLimit: DEFAULT_ROWS_PER_REQUEST,
        startRow,
      };
      if (searchAppearance !== undefined) {
        body.dimensionFilterGroups = [{
          groupType: 'and',
          filters: [{
            dimension: 'searchAppearance',
            operator: 'equals',
            expression: searchAppearance,
          }],
        }];
      }
      const response = await this.requestJson(
        configuration,
        url,
        { method: 'POST', body },
        signal,
        `Search Analytics query failed for ${siteUrl}`,
      );
      if (!isJsonObject(response) || (response.rows !== undefined && !Array.isArray(response.rows))) {
        throw new SyncError(`Google Search Console returned an invalid Search Analytics response for ${siteUrl}`);
      }
      const rows = Array.isArray(response.rows) ? response.rows : [];
      for (const row of rows) {
        if (!isJsonObject(row)) continue;
        yield analyticsRecord(row, siteUrl, searchType, report.dimensions, searchAppearance);
      }
      if (rows.length < DEFAULT_ROWS_PER_REQUEST) return;
      startRow += rows.length;
      if (startRow >= MAX_SEARCH_ANALYTICS_START_ROW) return;
    }
  }

  private async searchAppearances(
    configuration: JsonObject,
    settings: SearchConsoleConfiguration,
    siteUrl: string,
    searchType: string,
    startDate: string,
    endDate: string,
    signal?: AbortSignal,
  ): Promise<string[]> {
    const appearances = new Set<string>();
    const url = searchAnalyticsUrl(siteUrl);
    let startRow = 0;
    for (;;) {
      const response = await this.requestJson(configuration, url, {
        method: 'POST',
        body: {
          startDate,
          endDate,
          dimensions: ['searchAppearance'],
          type: searchType,
          aggregationType: 'auto',
          dataState: settings.dataState,
          rowLimit: DEFAULT_ROWS_PER_REQUEST,
          startRow,
        },
      }, signal, `Search Appearance lookup failed for ${siteUrl}`);
      if (!isJsonObject(response) || (response.rows !== undefined && !Array.isArray(response.rows))) {
        throw new SyncError(`Google Search Console returned an invalid Search Appearance response for ${siteUrl}`);
      }
      const rows = Array.isArray(response.rows) ? response.rows : [];
      for (const row of rows) {
        if (!isJsonObject(row) || !Array.isArray(row.keys)) continue;
        const value = row.keys[0];
        if (typeof value === 'string' && value.length > 0) appearances.add(value);
      }
      if (rows.length < DEFAULT_ROWS_PER_REQUEST) return [...appearances];
      startRow += rows.length;
      if (startRow >= MAX_SEARCH_ANALYTICS_START_ROW) return [...appearances];
    }
  }

  private async requestJson(
    configuration: JsonObject,
    url: URL,
    options: RequestOptions,
    signal?: AbortSignal,
    forbiddenMessage?: string,
  ): Promise<unknown> {
    let loadQuotaRetries = 0;
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
      throwIfAborted(signal);
      await this.acquireBudget(configuration, signal);
      const client = await this.authClient(configuration);
      const headers = new Headers(await client.getRequestHeaders(url.toString()));
      await this.pendingTokenUpdates.get(client);
      headers.set('accept', 'application/json');
      if (options.body !== undefined) headers.set('content-type', 'application/json');
      const requestSignal = signal === undefined
        ? AbortSignal.timeout(30_000)
        : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
      let response: Response;
      try {
        response = await this.fetcher(url, {
          method: options.method ?? 'GET',
          headers,
          ...(options.body === undefined ? {} : { body: JSON.stringify(options.body) }),
          redirect: 'error',
          signal: requestSignal,
        });
      } catch (error) {
        if (signal?.aborted) throw abortReason(signal);
        if (attempt >= MAX_RETRIES) {
          throw new SyncError('Google Search Console API request failed after retrying', { cause: error }, 'transient_error');
        }
        await waitFor(retryDelay(attempt), signal);
        continue;
      }
      if (response.ok) {
        return readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google Search Console API');
      }
      const body = await readResponseBody(response);
      const rateLimitKind = searchConsoleRateLimitKind(response.status, body);
      if (response.status === 401 && attempt < MAX_RETRIES) {
        this.authClients.delete(configuration);
        continue;
      }
      if (rateLimitKind === 'load' && loadQuotaRetries < MAX_LOAD_QUOTA_RETRIES) {
        loadQuotaRetries += 1;
        await waitFor(LOAD_QUOTA_BACKOFF_MS, signal);
        continue;
      }
      if (rateLimitKind === 'qps' && attempt < MAX_RETRIES) {
        await waitFor(retryAfterMs(response) ?? retryDelay(attempt), signal);
        continue;
      }
      const detail = googleErrorDetail(body);
      if (rateLimitKind !== undefined) {
        throw new SyncError(
          `Google Search Console ${rateLimitKind} quota remained exceeded after retrying. ${detail}`,
          undefined,
          'transient_error',
        );
      }
      if ([400, 401, 403, 404].includes(response.status)) {
        const message = response.status === 403 && forbiddenMessage !== undefined
          ? forbiddenMessage
          : googleErrorMessage(response.status, detail);
        throw new ConfigurationError(message);
      }
      throw new SyncError(googleErrorMessage(response.status, detail), undefined, response.status >= 500 ? 'transient_error' : undefined);
    }
    throw new SyncError('Google Search Console API request exceeded its retry limit', undefined, 'transient_error');
  }

  private async authClient(configuration: JsonObject): Promise<AuthClient> {
    let pending = this.authClients.get(configuration);
    if (pending !== undefined) return pending;
    pending = this.createAuthClient(configuration);
    this.authClients.set(configuration, pending);
    void pending.catch(() => this.authClients.delete(configuration));
    return pending;
  }

  private async createAuthClient(configuration: JsonObject): Promise<AuthClient> {
    const authorization = objectOption(configuration.authorization, 'authorization');
    const authType = requiredString(authorization, 'auth_type', 'authorization');
    if (authType === 'Client') {
      const client = new OAuth2Client(
        requiredString(authorization, 'client_id', 'authorization'),
        requiredString(authorization, 'client_secret', 'authorization'),
      );
      client.setCredentials({
        refresh_token: requiredString(authorization, 'refresh_token', 'authorization'),
      });
      if (this.options.onOAuthTokenUpdated !== undefined) {
        client.on('tokens', (tokens) => {
          if (typeof tokens.access_token !== 'string') return;
          const pendingUpdate = Promise.resolve(this.options.onOAuthTokenUpdated!({
            accessToken: tokens.access_token,
            ...(typeof tokens.refresh_token !== 'string' ? {} : { refreshToken: tokens.refresh_token }),
            ...(typeof tokens.expiry_date !== 'number' ? {} : { expiresAt: tokens.expiry_date }),
          }));
          this.pendingTokenUpdates.set(client, pendingUpdate);
        });
      }
      return client;
    }
    if (authType === 'Service') {
      let serviceAccount: unknown;
      try {
        serviceAccount = JSON.parse(requiredString(authorization, 'service_account_info', 'authorization')) as unknown;
      } catch (error) {
        throw new ConfigurationError('Google service_account_info must contain valid JSON', { cause: error });
      }
      if (!isJsonObject(serviceAccount)
        || serviceAccount.type !== 'service_account'
        || typeof serviceAccount.client_email !== 'string'
        || typeof serviceAccount.private_key !== 'string') {
        throw new ConfigurationError('Google service_account_info must contain a service-account client_email and private_key');
      }
      return new JWT({
        email: serviceAccount.client_email,
        key: serviceAccount.private_key,
        subject: requiredString(authorization, 'email', 'authorization'),
        scopes: [SEARCH_CONSOLE_SCOPE],
      });
    }
    throw new ConfigurationError('Google Search Console authorization.auth_type must be Client or Service');
  }

  private async acquireBudget(configuration: JsonObject, signal?: AbortSignal): Promise<void> {
    let budget = this.budgets.get(configuration);
    if (budget === undefined) {
      budget = { nextRequestAt: 0 };
      this.budgets.set(configuration, budget);
    }
    const rpm = requestsPerMinute(configuration);
    const interval = Math.max(50, Math.ceil(60_000 / rpm));
    const now = Date.now();
    const requestAt = Math.max(now, budget.nextRequestAt);
    budget.nextRequestAt = requestAt + interval;
    if (requestAt > now) await waitFor(requestAt - now, signal);
  }
}

function streamDefinitions(settings: SearchConsoleConfiguration): SearchConsoleStreamDefinition[] {
  const custom = settings.customReports.map(({ name, dimensions }) => {
    const reportDimensions = withDateDimension(dimensions);
    return {
      name,
      kind: 'analytics' as const,
      schema: analyticsSchema(reportDimensions, false),
      primaryKey: analyticsPrimaryKey(reportDimensions, false),
      report: { dimensions: reportDimensions, searchTypes: SEARCH_TYPES_QUERY, aggregationType: 'auto' as const },
    };
  });
  return [...SEARCH_CONSOLE_STREAMS, ...custom];
}

function airbyteStream(definition: SearchConsoleStreamDefinition): AirbyteStream {
  const incremental = definition.kind === 'analytics';
  return {
    name: definition.name,
    json_schema: structuredClone(definition.schema),
    supported_sync_modes: incremental ? ['full_refresh', 'incremental'] : ['full_refresh'],
    source_defined_cursor: incremental,
    default_cursor_field: incremental ? ['date'] : [],
    source_defined_primary_key: structuredClone(definition.primaryKey),
    is_resumable: false,
  };
}

function analyticsSchema(dimensions: AnalyticsDimension[], includeSearchAppearance: boolean): AirbyteJsonSchema {
  const properties: JsonObject = {
    site_url: { type: ['string', 'null'] },
    search_type: { type: ['string', 'null'] },
  };
  for (const dimension of dimensions) {
    setJsonProperty(properties, dimension, dimension === 'date'
      ? { type: ['string', 'null'], format: 'date' }
      : { type: ['string', 'null'] });
  }
  if (includeSearchAppearance) properties.search_appearance = { type: ['string', 'null'] };
  properties.clicks = { type: ['integer', 'null'] };
  properties.impressions = { type: ['integer', 'null'] };
  properties.ctr = { type: ['number', 'null'] };
  properties.position = { type: ['number', 'null'] };
  return { type: 'object', properties, additionalProperties: false };
}

function analyticsPrimaryKey(dimensions: AnalyticsDimension[], includeSearchAppearance: boolean): string[][] {
  const names = ['site_url', ...dimensions, 'search_type'];
  if (includeSearchAppearance) names.push('search_appearance');
  return names.map((name) => [name]);
}

function analyticsRecord(
  row: JsonObject,
  siteUrl: string,
  searchType: string,
  dimensions: AnalyticsDimension[],
  searchAppearance: string | undefined,
): JsonObject {
  const record: JsonObject = { site_url: siteUrl, search_type: searchType };
  const keys = Array.isArray(row.keys) ? row.keys : [];
  dimensions.forEach((dimension, index) => {
    const value = keys[index];
    setJsonProperty(record, dimension, typeof value === 'string' ? value : null);
  });
  if (searchAppearance !== undefined) record.search_appearance = searchAppearance;
  record.clicks = metricInteger(row.clicks);
  record.impressions = metricInteger(row.impressions);
  record.ctr = metricNumber(row.ctr);
  record.position = metricNumber(row.position);
  return record;
}

function metricInteger(value: unknown): JsonValue {
  return typeof value === 'number' && Number.isFinite(value) ? Math.trunc(value) : null;
}

function metricNumber(value: unknown): JsonValue {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function parseConfiguration(configuration: JsonObject): SearchConsoleConfiguration {
  const authorization = objectOption(configuration.authorization, 'authorization');
  const authType = requiredString(authorization, 'auth_type', 'authorization');
  if (authType === 'Client') {
    requiredString(authorization, 'client_id', 'authorization');
    requiredString(authorization, 'client_secret', 'authorization');
    requiredString(authorization, 'refresh_token', 'authorization');
  } else if (authType === 'Service') {
    requiredString(authorization, 'service_account_info', 'authorization');
    requiredString(authorization, 'email', 'authorization');
  } else {
    throw new ConfigurationError('Google Search Console authorization.auth_type must be Client or Service');
  }

  const rawSiteUrls = configuration.site_urls;
  if (!Array.isArray(rawSiteUrls) || rawSiteUrls.length === 0) {
    throw new ConfigurationError('Google Search Console site_urls must contain at least one property');
  }
  const siteUrls = rawSiteUrls.map((value) => {
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new ConfigurationError('Google Search Console site_urls entries must be non-empty strings');
    }
    return value.trim();
  });
  if (new Set(siteUrls).size !== siteUrls.length) {
    throw new ConfigurationError('Google Search Console site_urls entries must be unique');
  }

  const startDate = configuration.start_date === undefined
    ? DEFAULT_START_DATE
    : requiredConfigString(configuration.start_date, 'start_date');
  validateDate(startDate, 'start_date');
  const endDate = configuration.end_date === undefined || configuration.end_date === ''
    ? undefined
    : requiredConfigString(configuration.end_date, 'end_date');
  if (endDate !== undefined) {
    validateDate(endDate, 'end_date');
    if (endDate < startDate) throw new ConfigurationError('Google Search Console end_date must be on or after start_date');
  }
  const dataState = configuration.data_state === undefined
    ? 'final'
    : requiredConfigString(configuration.data_state, 'data_state');
  if (dataState !== 'final' && dataState !== 'all') {
    throw new ConfigurationError('Google Search Console data_state must be final or all');
  }
  const requests = configuration.requests_per_minute ?? DEFAULT_REQUESTS_PER_MINUTE;
  if (typeof requests !== 'number' || !Number.isSafeInteger(requests) || requests < 1 || requests > MAX_REQUESTS_PER_MINUTE) {
    throw new ConfigurationError(`Google Search Console requests_per_minute must be an integer from 1 to ${MAX_REQUESTS_PER_MINUTE}`);
  }
  const alwaysUseAggregationTypeAuto = configuration.always_use_aggregation_type_auto ?? false;
  if (typeof alwaysUseAggregationTypeAuto !== 'boolean') {
    throw new ConfigurationError('Google Search Console always_use_aggregation_type_auto must be a boolean');
  }

  return {
    siteUrls,
    startDate,
    ...(endDate === undefined ? {} : { endDate }),
    dataState,
    requestsPerMinute: requests,
    alwaysUseAggregationTypeAuto,
    customReports: parseCustomReports(configuration),
  };
}

function parseCustomReports(configuration: JsonObject): Array<{ name: string; dimensions: AnalyticsDimension[] }> {
  let value: unknown = configuration.custom_reports_array;
  if (value === undefined && typeof configuration.custom_reports === 'string' && configuration.custom_reports.trim().length > 0) {
    try {
      value = JSON.parse(configuration.custom_reports) as unknown;
    } catch (error) {
      throw new ConfigurationError('Google Search Console custom_reports must contain valid JSON', { cause: error });
    }
  }
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new ConfigurationError('Google Search Console custom_reports_array must be an array');
  const seen = new Set(SEARCH_CONSOLE_STREAMS.map((stream) => stream.name));
  return value.map((entry) => {
    if (!isJsonObject(entry)) throw new ConfigurationError('Google Search Console custom report entries must be objects');
    const name = requiredString(entry, 'name', 'custom report');
    if (seen.has(name)) throw new ConfigurationError(`Google Search Console stream name ${name} is already in use`);
    seen.add(name);
    if (!Array.isArray(entry.dimensions)) {
      throw new ConfigurationError(`Google Search Console custom report ${name} needs a dimensions array`);
    }
    const dimensions = entry.dimensions.map((dimension) => {
      if (dimension !== 'country' && dimension !== 'date' && dimension !== 'device' && dimension !== 'page' && dimension !== 'query') {
        throw new ConfigurationError(`Google Search Console custom report ${name} has an unsupported dimension`);
      }
      return dimension;
    });
    if (new Set(dimensions).size !== dimensions.length) {
      throw new ConfigurationError(`Google Search Console custom report ${name} dimensions must be unique`);
    }
    return { name, dimensions };
  });
}

function withDateDimension(dimensions: AnalyticsDimension[]): AnalyticsDimension[] {
  return dimensions.includes('date') ? [...dimensions] : [...dimensions, 'date'];
}

function siteUrlUrl(siteUrl: string): URL {
  return new URL(`sites/${encodeURIComponent(siteUrl)}`, SEARCH_CONSOLE_API);
}

function sitemapsUrl(siteUrl: string): URL {
  return new URL(`sites/${encodeURIComponent(siteUrl)}/sitemaps`, SEARCH_CONSOLE_API);
}

function searchAnalyticsUrl(siteUrl: string): URL {
  return new URL(`sites/${encodeURIComponent(siteUrl)}/searchAnalytics/query`, SEARCH_CONSOLE_API);
}

function requireFullRefresh(name: string, mode: string): void {
  if (mode !== 'full_refresh') {
    throw new ConfigurationError(`Google Search Console stream ${name} supports full_refresh syncs`);
  }
}

function effectiveEndDate(settings: SearchConsoleConfiguration): string {
  const today = new Date().toISOString().slice(0, 10);
  const latestAvailable = settings.dataState === 'final' ? addDays(today, -3) : today;
  return settings.endDate === undefined ? latestAvailable : earlierDate(settings.endDate, latestAvailable);
}

function dateIntervals(startDate: string, endDate: string): Array<{ start: string; end: string }> {
  const intervals: Array<{ start: string; end: string }> = [];
  let start = startDate;
  while (start <= endDate) {
    const end = earlierDate(addDays(start, DATE_WINDOW_DAYS - 1), endDate);
    intervals.push({ start, end });
    start = addDays(end, 1);
  }
  return intervals;
}

function streamCursor(
  states: AirbyteStateMessage[],
  name: string,
  namespace: string | undefined,
): string | undefined {
  const streamState = airbyteStreamState(states, name, namespace);
  if (typeof streamState.date === 'string') return streamState.date;
  const latest = states.at(-1);
  return latest && (latest.type === 'LEGACY' || latest.type === undefined)
    && isJsonObject(latest.data) && typeof latest.data.date === 'string' ? latest.data.date : undefined;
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
      data,
      emitted_at: Date.now(),
      ...(namespace === undefined ? {} : { namespace }),
    },
  };
}

function toJsonObject(value: unknown): JsonObject {
  if (!isJsonObject(value)) return {};
  const output: JsonObject = {};
  for (const [key, entry] of Object.entries(value)) {
    const json = toJsonValue(entry);
    if (json !== undefined) setJsonProperty(output, key, json);
  }
  return output;
}

function toJsonValue(value: unknown): JsonValue | undefined {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (Array.isArray(value)) return value.map((entry) => toJsonValue(entry) ?? null);
  if (isJsonObject(value)) return toJsonObject(value);
  return undefined;
}

function validateDate(value: string, name: string): void {
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(value) || !Number.isFinite(Date.parse(`${value}T00:00:00Z`))
    || new Date(`${value}T00:00:00Z`).toISOString().slice(0, 10) !== value) {
    throw new ConfigurationError(`Google Search Console ${name} must use YYYY-MM-DD`);
  }
}

function addDays(value: string, days: number): string {
  const date = new Date(`${value}T00:00:00Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function nextDate(value: string): string {
  validateDate(value, 'state date');
  return addDays(value, 1);
}

function laterDate(left: string, right: string): string {
  return left > right ? left : right;
}

function earlierDate(left: string, right: string): string {
  return left < right ? left : right;
}

function requestsPerMinute(configuration: JsonObject): number {
  const value = configuration.requests_per_minute;
  if (value === undefined) return DEFAULT_REQUESTS_PER_MINUTE;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > MAX_REQUESTS_PER_MINUTE) {
    throw new ConfigurationError(`Google Search Console requests_per_minute must be an integer from 1 to ${MAX_REQUESTS_PER_MINUTE}`);
  }
  return value;
}

function objectOption(value: unknown, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(`Google Search Console ${name} must be an object`);
  return value;
}

function requiredString(value: JsonObject, name: string, parent: string): string {
  const entry = value[name];
  if (typeof entry !== 'string' || entry.trim().length === 0) {
    throw new ConfigurationError(`Google Search Console ${parent}.${name} is required`);
  }
  return entry.trim();
}

function requiredConfigString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Google Search Console ${name} must be a non-empty string`);
  }
  return value.trim();
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function searchConsoleRateLimitKind(status: number, body: string): 'qps' | 'load' | undefined {
  const lower = body.toLowerCase();
  if (lower.includes('search analytics load quota exceeded')) return 'load';
  if (lower.includes('search analytics qps quota exceeded') || status === 429) return 'qps';
  return undefined;
}

function googleErrorDetail(body: string): string {
  try {
    const parsed: unknown = JSON.parse(body);
    if (isJsonObject(parsed) && isJsonObject(parsed.error) && typeof parsed.error.message === 'string') {
      return parsed.error.message;
    }
  } catch {
    // Google can return plain text for gateway errors.
  }
  return body;
}

function googleErrorMessage(status: number, detail: string): string {
  if (status === 403) return `Google denied access to the Search Console property. ${detail}`;
  if (status === 404) return `Google could not find the Search Console property. ${detail}`;
  if (status === 401) return `Google rejected the Search Console credentials. ${detail}`;
  return `Google Search Console API returned HTTP ${status}${detail.length === 0 ? '' : `: ${detail}`}`;
}

async function readResponseBody(response: Response): Promise<string> {
  return readErrorResponseBody(response);
}

function retryAfterMs(response: Response): number | undefined {
  const value = response.headers.get('retry-after');
  if (value === null) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
  const date = Date.parse(value);
  if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  return undefined;
}

function retryDelay(attempt: number): number {
  return Math.min(60_000, 1_000 * 2 ** attempt);
}

function waitFor(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(abortReason(signal));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(abortReason(signal));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal | undefined): Error {
  return signal?.reason instanceof Error ? signal.reason : new Error('Google Search Console request was aborted');
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : 'Google Search Console operation failed';
}
