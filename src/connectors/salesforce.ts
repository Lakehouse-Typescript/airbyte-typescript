import { ConfigurationError, SyncError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseDecimalWithNumberFidelity } from '../core/json.js';
import { CsvRowParser } from './csv-file.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { parseJsonResponse, readJsonText } from './json-response.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { stateEnvelope } from '../protocol/messages.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

interface SalesforceSettings {
  authType: 'client' | 'client_credentials';
  clientId: string;
  clientSecret: string;
  refreshToken?: string;
  domainUrl?: string;
  sandbox: boolean;
  apiVersion: string;
  objectNames?: string[];
  cursorFields: Record<string, string>;
  startDate?: string;
  endDate?: string;
  lookbackWindowMs: number;
  checkpointInterval: number;
  bulkApi: boolean;
  forceBulkApi: boolean;
  includeDeleted: boolean;
  jobPollIntervalMs: number;
  jobTimeoutMs: number;
}

interface SalesforceGlobalObject {
  name: string;
  label?: string;
  queryable?: boolean;
}

interface SalesforceField {
  name: string;
  type: string;
  label?: string;
  nillable?: boolean;
  accessible?: boolean;
  filterable?: boolean;
  compoundFieldName?: string | null;
}

interface SalesforceObjectDescription {
  name?: string;
  queryable?: boolean;
  fields?: SalesforceField[];
}

interface SalesforceQueryResponse {
  records?: unknown[];
  done?: boolean;
  nextRecordsUrl?: string | null;
}

interface SalesforceBulkJob {
  id?: string;
  state?: string;
  errorMessage?: string;
}

interface SalesforceTokenResponse {
  access_token?: string;
  instance_url?: string;
  refresh_token?: string;
}

type SalesforceReadItem =
  | { kind: 'bulkPageEnd' }
  | { kind: 'record'; data: JsonObject }
  | { kind: 'message'; message: AirbyteMessage };

export interface SalesforceSourceOptions {
  fetcher?: typeof fetch;
  onRefreshTokenUpdated?: (refreshToken: string) => void | Promise<void>;
}

const salesforceSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/salesforce',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['client_id', 'client_secret'],
    additionalProperties: false,
    properties: {
      auth_type: {
        type: 'string',
        enum: ['Client', 'ClientCredentials'],
        default: 'Client',
        description: 'Use a refresh token or an External Client App client-credentials grant.',
      },
      client_id: { type: 'string', minLength: 1, description: 'Salesforce OAuth consumer key.' },
      client_secret: { type: 'string', minLength: 1, airbyte_secret: true, description: 'Salesforce OAuth consumer secret.' },
      refresh_token: { type: 'string', minLength: 1, airbyte_secret: true, description: 'Required for Client authentication. Salesforce token rotation updates this value during syncs.' },
      is_sandbox: { type: 'boolean', default: false, description: 'Use the Salesforce sandbox login endpoint for Client authentication.' },
      domain_url: { type: 'string', format: 'uri', description: 'My Domain URL for ClientCredentials authentication.' },
      api_version: { type: 'string', default: '62.0', pattern: '^v?[0-9]+\\.[0-9]+$', description: 'Salesforce REST API version.' },
      object_names: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string', minLength: 1 },
        description: 'Optional Salesforce object API names to discover. By default, all queryable objects available to the user are included.',
      },
      cursor_fields: {
        type: 'object',
        additionalProperties: { type: 'string', minLength: 1 },
        description: 'Optional incremental cursor field for each Salesforce object API name. Defaults to SystemModstamp, LastModifiedDate, or CreatedDate when available.',
      },
      start_date: { type: 'string', description: 'Initial incremental start date in YYYY-MM-DD or ISO 8601 format. Defaults to two years ago.' },
      end_date: { type: 'string', description: 'Exclusive upper bound for incremental syncs in YYYY-MM-DD or ISO 8601 format.' },
      lookback_window: { type: 'string', default: 'PT10M', description: 'ISO 8601 duration re-read before the last cursor to account for API visibility delays.' },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 1000 },
      use_bulk_api: { type: 'boolean', default: true, description: 'Use Bulk API 2.0 query jobs when the selected fields support them; other streams use REST query pagination.' },
      force_use_bulk_api: { type: 'boolean', default: false, description: 'Require Bulk API 2.0 for every selected stream.' },
      include_deleted: { type: 'boolean', default: true, description: 'Use queryAll to include soft-deleted and archived records.' },
      job_poll_interval_ms: { type: 'integer', minimum: 100, default: 2000 },
      job_timeout_minutes: { type: 'integer', minimum: 1, default: 30 },
    },
    allOf: [
      {
        if: { properties: { auth_type: { const: 'Client' } }, required: ['auth_type'] },
        then: { required: ['refresh_token'] },
      },
      {
        if: { properties: { auth_type: { const: 'ClientCredentials' } }, required: ['auth_type'] },
        then: { required: ['domain_url'] },
      },
    ],
  },
};

export class SalesforceSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly onRefreshTokenUpdated: SalesforceSourceOptions['onRefreshTokenUpdated'];

  constructor(options: SalesforceSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
    this.onRefreshTokenUpdated = options.onRefreshTokenUpdated;
  }

  spec(): ConnectorSpecification {
    return salesforceSourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    try {
      const settings = parseSalesforceSettings(config);
      const client = new SalesforceClient(settings, this.fetcher);
      await client.getJson(`/services/data/${settings.apiVersion}/limits`, signal);
      await this.persistRotatedRefreshToken(client);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: safeSalesforceError(error, config) };
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseSalesforceSettings(config);
    const client = new SalesforceClient(settings, this.fetcher);
    try {
      const summaries = await listSalesforceObjects(client, settings, signal);
      const selected = selectSalesforceObjects(settings, summaries);
      const descriptions = await mapWithConcurrency(selected, 4, async (object) => {
        throwIfAborted(signal);
        const description = await describeSalesforceObject(client, settings, object.name, signal);
        return { object, description };
      });
      return {
        streams: descriptions
          .filter(({ description }) => description.queryable !== false)
          .map(({ object, description }) => salesforceStream(object, description, settings)),
      };
    } finally {
      await this.persistRotatedRefreshToken(client);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseSalesforceSettings(config);
    const client = new SalesforceClient(settings, this.fetcher);
    const stateManager = new ConnectorStateManager(state ?? []);

    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const objectName = configured.stream.name;
      assertSalesforceIdentifier(objectName, 'stream name');
      const description = await describeSalesforceObject(client, settings, objectName, signal);
      if (description.queryable === false) {
        throw new ConfigurationError(`Salesforce object ${objectName} is not queryable`);
      }
      const fields = readableSalesforceFields(description);
      const cursorField = configured.sync_mode === 'incremental'
        ? resolveSalesforceCursor(configured, settings, fields)
        : undefined;
      const queryFields = selectQueryFields(configured, fields, cursorField);
      const previousState = configured.sync_mode === 'incremental'
        ? stateManager.getStreamState(objectName, configured.stream.namespace)
        : {};
      const syncUpperBound = settings.endDate ?? new Date().toISOString();
      const query = buildSalesforceQuery({
        objectName,
        fields: queryFields,
        ...(cursorField === undefined ? {} : { cursorField }),
        previousState,
        settings,
        syncUpperBound,
      });
      const shouldUseBulk = settings.forceBulkApi
        || (settings.bulkApi && queryFields.every((field) => bulkSupportsField(field)));
      const checkpointInterval = settings.checkpointInterval;
      let recordsSinceCheckpoint = 0;
      let recordsRead = 0;
      const previousCursor = cursorField === undefined ? undefined : getJsonProperty(previousState, cursorField.name);
      let latestCursor = typeof previousCursor === 'string' ? previousCursor : undefined;
      let emittedCheckpoint = false;
      let usedBulkApi = false;

      const applyReadItem = async function* (
        items: AsyncIterable<SalesforceReadItem>,
      ): AsyncGenerator<AirbyteMessage> {
        for await (const item of items) {
          throwIfAborted(signal);
          if (item.kind === 'message') {
            yield item.message;
            continue;
          }

          if (item.kind === 'record') {
            const sourceCursor = cursorField === undefined ? undefined : getJsonProperty(item.data, cursorField.name);
            const data = projectAirbyteRecordData(item.data, configured.stream.json_schema);
            if (cursorField !== undefined) {
              const cursorValue = sourceCursor ?? getJsonProperty(data, cursorField.name);
              if (typeof cursorValue !== 'string' || !Number.isFinite(Date.parse(cursorValue))) {
                throw new ConfigurationError(`Salesforce record ${objectName} has an invalid cursor ${cursorField.name}`);
              }
              // A lookback can return only rows older than the saved cursor.
              if (latestCursor === undefined || Date.parse(cursorValue) > Date.parse(latestCursor)) {
                latestCursor = cursorValue;
              }
            }
            yield {
              type: 'RECORD',
              record: {
                stream: objectName,
                ...(configured.stream.namespace == null ? {} : { namespace: configured.stream.namespace }),
                data,
                emitted_at: Date.now(),
              },
            };
            recordsSinceCheckpoint += 1;
            recordsRead += 1;
            // A truncated Bulk page can only be detected at its end. Stream rows now and
            // release their checkpoint once the CSV and advertised count are verified.
            if (usedBulkApi) continue;
          }

          if (configured.sync_mode === 'incremental'
            && cursorField !== undefined
            && recordsSinceCheckpoint >= checkpointInterval) {
            const checkpointState: JsonObject = { [cursorField.name]: latestCursor! };
            stateManager.setStreamState(objectName, configured.stream.namespace, checkpointState);
            yield streamStateMessage(configured, checkpointState, recordsSinceCheckpoint);
            recordsSinceCheckpoint = 0;
            emittedCheckpoint = true;
          }
        }
      };

      if (shouldUseBulk) {
        try {
          usedBulkApi = true;
          yield* applyReadItem(readBulkSalesforceRecords(
            client,
            settings,
            objectName,
            query,
            queryFields,
            configured.stream.json_schema,
            signal,
          ));
        } catch (error) {
          if (signal?.aborted) throw abortReason(signal);
          if (settings.forceBulkApi || recordsRead > 0 || !(error instanceof BulkUnsupportedError)) throw error;
          usedBulkApi = false;
        }
      }

      if (!usedBulkApi) {
        yield* applyReadItem(readRestSalesforceRecords(
          client,
          settings,
          objectName,
          query,
          signal,
        ));
      }

      if (configured.sync_mode === 'incremental' && cursorField !== undefined) {
        if (latestCursor === undefined || recordsRead === 0) {
          const upperCursor = salesforceCursorLiteral(syncUpperBound, cursorField.type);
          if (latestCursor === undefined || Date.parse(upperCursor) > Date.parse(latestCursor)) {
            latestCursor = upperCursor;
          }
        }
        const finalState: JsonObject = { [cursorField.name]: latestCursor };
        stateManager.setStreamState(objectName, configured.stream.namespace, finalState);
        if (recordsSinceCheckpoint > 0 || !emittedCheckpoint) {
          yield streamStateMessage(configured, finalState, recordsSinceCheckpoint);
        }
      } else {
        stateManager.setStreamState(objectName, configured.stream.namespace, {});
        yield streamStateMessage(configured, {}, recordsRead);
      }
    }
  }

  private async persistRotatedRefreshToken(client: SalesforceClient): Promise<void> {
    const rotatedRefreshToken = client.takeRotatedRefreshToken();
    if (rotatedRefreshToken !== undefined) await this.onRefreshTokenUpdated?.(rotatedRefreshToken);
  }
}

class SalesforceClient {
  private accessToken: string | undefined;
  private tokenExpiresAt = 0;
  private instanceUrl: string | undefined;
  private tokenPromise: Promise<void> | undefined;
  private rotatedRefreshToken: string | undefined;

  constructor(
    private readonly settings: SalesforceSettings,
    private readonly fetcher: typeof fetch,
  ) {}

  async getJson(path: string, signal?: AbortSignal): Promise<unknown> {
    const response = await this.request(path, { headers: { accept: 'application/json' } }, signal);
    const payload = await readResponseJson(response);
    if (!response.ok) throw salesforceApiError(response, payload);
    return payload;
  }

  async postJson(path: string, body: JsonObject, signal?: AbortSignal): Promise<unknown> {
    const response = await this.request(path, {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }, signal);
    const payload = await readResponseJson(response);
    if (!response.ok) throw salesforceApiError(response, payload);
    return payload;
  }

  async patchJson(path: string, body: JsonObject, signal?: AbortSignal): Promise<void> {
    const response = await this.request(path, {
      method: 'PATCH',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }, signal);
    if (!response.ok) throw salesforceApiError(response, await readResponseJson(response));
  }

  async request(path: string, init: RequestInit = {}, signal?: AbortSignal): Promise<Response> {
    let authenticationRetries = 0;
    let networkRetries = 0;
    for (;;) {
      throwIfAborted(signal);
      await this.ensureAccessToken(signal);
      const url = this.apiUrl(path);
      const headers = new Headers(init.headers);
      headers.set('authorization', `Bearer ${this.accessToken!}`);
      const requestInit: RequestInit = {
        ...init,
        headers,
        redirect: 'error',
        ...(signal === undefined ? {} : { signal }),
      };

      let response: Response;
      try {
        response = await this.fetcher(url, requestInit);
      } catch (error) {
        if (signal?.aborted) throw abortReason(signal);
        if (networkRetries >= 4) throw new Error('Salesforce API request failed after repeated network errors', { cause: error });
        await waitBeforeRetry(undefined, networkRetries++, signal);
        continue;
      }

      if (response.status === 401 && authenticationRetries === 0) {
        this.accessToken = undefined;
        this.tokenExpiresAt = 0;
        authenticationRetries += 1;
        continue;
      }

      const rateLimited = response.status === 429
        || (response.status === 403 && isSalesforceRateLimitBody(await readErrorResponseBody(response.clone())));
      if ((rateLimited || response.status >= 500) && networkRetries < 5) {
        await waitBeforeRetry(response.headers.get('retry-after'), networkRetries++, signal);
        continue;
      }
      return response;
    }
  }

  takeRefreshTokenControlMessage(): AirbyteMessage | undefined {
    const refreshToken = this.takeRotatedRefreshToken();
    if (refreshToken === undefined) return undefined;
    return {
      type: 'CONTROL',
      control: {
        type: 'CONNECTOR_CONFIG',
        emitted_at: Date.now(),
        connectorConfig: { config: { refresh_token: refreshToken } },
      },
    };
  }

  takeRotatedRefreshToken(): string | undefined {
    const refreshToken = this.rotatedRefreshToken;
    this.rotatedRefreshToken = undefined;
    return refreshToken;
  }

  private async ensureAccessToken(signal?: AbortSignal): Promise<void> {
    if (this.accessToken !== undefined && this.tokenExpiresAt > Date.now()) return;
    if (this.tokenPromise) return this.tokenPromise;
    const pending = this.refreshAccessToken(signal);
    this.tokenPromise = pending;
    try {
      await pending;
    } finally {
      if (this.tokenPromise === pending) this.tokenPromise = undefined;
    }
  }

  private async refreshAccessToken(signal?: AbortSignal): Promise<void> {
    throwIfAborted(signal);
    const loginUrl = this.settings.authType === 'client_credentials'
      ? this.settings.domainUrl!
      : this.settings.sandbox ? 'https://test.salesforce.com' : 'https://login.salesforce.com';
    const tokenUrl = new URL('/services/oauth2/token', loginUrl);
    const body = new URLSearchParams({
      grant_type: this.settings.authType === 'client_credentials' ? 'client_credentials' : 'refresh_token',
      client_id: this.settings.clientId,
      client_secret: this.settings.clientSecret,
      ...(this.settings.authType === 'client_credentials'
        ? {}
        : { refresh_token: this.settings.refreshToken! }),
    });
    let response: Response;
    try {
      response = await this.fetcher(tokenUrl, {
        method: 'POST',
        headers: { accept: 'application/json', 'content-type': 'application/x-www-form-urlencoded' },
        body,
        redirect: 'error',
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      throw new Error('Salesforce OAuth token request failed', { cause: error });
    }
    const payload = await readResponseJson(response);
    if (!response.ok) throw salesforceApiError(response, payload, 'Salesforce OAuth authentication failed');
    const tokenResponse = asObject(payload, 'Salesforce OAuth response') as SalesforceTokenResponse;
    if (typeof tokenResponse.access_token !== 'string' || tokenResponse.access_token.length === 0) {
      throw new Error('Salesforce OAuth response did not contain an access token');
    }
    const instance = tokenResponse.instance_url
      ?? (this.settings.authType === 'client_credentials' ? this.settings.domainUrl : undefined);
    if (typeof instance !== 'string') throw new Error('Salesforce OAuth response did not contain an instance URL');
    this.instanceUrl = normalizeHttpsBaseUrl(instance, 'Salesforce instance URL');
    this.accessToken = tokenResponse.access_token;
    this.tokenExpiresAt = Date.now() + 30 * 60 * 1000;
    if (this.settings.authType === 'client'
      && typeof tokenResponse.refresh_token === 'string'
      && tokenResponse.refresh_token.length > 0
      && tokenResponse.refresh_token !== this.settings.refreshToken) {
      this.settings.refreshToken = tokenResponse.refresh_token;
      this.rotatedRefreshToken = tokenResponse.refresh_token;
    }
  }

  private apiUrl(path: string): string {
    if (this.instanceUrl === undefined) throw new Error('Salesforce instance URL is unavailable');
    const url = new URL(path, `${this.instanceUrl}/`);
    if (url.origin !== new URL(this.instanceUrl).origin) {
      throw new ConfigurationError('Salesforce API returned a pagination URL outside the authenticated instance');
    }
    return url.toString();
  }
}

async function* readRestSalesforceRecords(
  client: SalesforceClient,
  settings: SalesforceSettings,
  objectName: string,
  soql: string,
  signal?: AbortSignal,
): AsyncGenerator<SalesforceReadItem> {
  let nextPath: string | undefined = `/services/data/${settings.apiVersion}/${settings.includeDeleted ? 'queryAll' : 'query'}?${new URLSearchParams({ q: soql })}`;
  const seenPaths = new Set<string>();
  while (nextPath !== undefined) {
    throwIfAborted(signal);
    if (seenPaths.has(nextPath)) throw new SyncError(`Salesforce ${objectName} query returned a repeated pagination path`);
    seenPaths.add(nextPath);
    const response = await client.request(nextPath, { headers: { accept: 'application/json' } }, signal);
    const update = client.takeRefreshTokenControlMessage();
    if (update) yield { kind: 'message', message: update };
    const payload = await readResponseJson(response);
    if (!response.ok) throw salesforceApiError(response, payload);
    const page = asObject(payload, `Salesforce ${objectName} query response`) as SalesforceQueryResponse;
    if (!Array.isArray(page.records)) throw new Error(`Salesforce ${objectName} query response did not contain records`);
    if (page.done === false && (typeof page.nextRecordsUrl !== 'string' || !page.nextRecordsUrl.trim())) {
      throw new SyncError(`Salesforce ${objectName} query returned an incomplete page without a pagination URL`);
    }
    for (const value of page.records) {
      const record = asJsonObject(value, `Salesforce ${objectName} record`);
      delete record.attributes;
      yield { kind: 'record', data: record };
    }
    nextPath = page.done === true || typeof page.nextRecordsUrl !== 'string'
      ? undefined
      : page.nextRecordsUrl;
  }
}

async function* readBulkSalesforceRecords(
  client: SalesforceClient,
  settings: SalesforceSettings,
  objectName: string,
  soql: string,
  fields: SalesforceField[],
  schema: JsonObject,
  signal?: AbortSignal,
): AsyncGenerator<SalesforceReadItem> {
  let jobId: string | undefined;
  let completed = false;
  try {
    const created = asObject(await client.postJson(
      `/services/data/${settings.apiVersion}/jobs/query`,
      {
        operation: settings.includeDeleted ? 'queryAll' : 'query',
        query: soql,
        contentType: 'CSV',
        columnDelimiter: 'COMMA',
        lineEnding: 'LF',
      },
      signal,
    ), 'Salesforce Bulk API job response') as SalesforceBulkJob;
    const createUpdate = client.takeRefreshTokenControlMessage();
    if (createUpdate) yield { kind: 'message', message: createUpdate };
    if (typeof created.id !== 'string' || created.id.length === 0) {
      throw new Error(`Salesforce Bulk API did not return a job ID for ${objectName}`);
    }
    jobId = created.id;

    const deadline = Date.now() + settings.jobTimeoutMs;
    let status = created;
    while (status.state !== 'JobComplete') {
      throwIfAborted(signal);
      if (status.state === 'Failed') {
        const message = status.errorMessage ?? `Salesforce Bulk API query failed for ${objectName}`;
        if (/unsupported|not supported|invalid type|malformed_query|unknown field|compound/i.test(message)) {
          throw new BulkUnsupportedError(message);
        }
        throw new Error(message);
      }
      if (status.state === 'Aborted') throw new Error(`Salesforce Bulk API query was aborted for ${objectName}`);
      if (Date.now() >= deadline) throw new Error(`Salesforce Bulk API query timed out for ${objectName}`);
      await abortableDelay(settings.jobPollIntervalMs, signal);
      status = asObject(await client.getJson(
        `/services/data/${settings.apiVersion}/jobs/query/${encodeURIComponent(jobId)}`,
        signal,
      ), 'Salesforce Bulk API job status') as SalesforceBulkJob;
      const update = client.takeRefreshTokenControlMessage();
      if (update) yield { kind: 'message', message: update };
    }

    let locator: string | undefined;
    const seenLocators = new Set<string>();
    do {
      throwIfAborted(signal);
      const resultUrl = new URL(
        `/services/data/${settings.apiVersion}/jobs/query/${encodeURIComponent(jobId)}/results`,
        'https://salesforce.invalid',
      );
      resultUrl.searchParams.set('maxRecords', '20000');
      if (locator !== undefined) resultUrl.searchParams.set('locator', locator);
      const response = await client.request(resultUrl.pathname + resultUrl.search, {
        headers: { accept: 'text/csv' },
      }, signal);
      const update = client.takeRefreshTokenControlMessage();
      if (update) yield { kind: 'message', message: update };
      if (!response.ok) throw salesforceApiError(response, await readResponseJson(response));
      if (response.body === null) throw new Error(`Salesforce Bulk API returned an empty result for ${objectName}`);
      const countHeader = response.headers.get('Sforce-NumberOfRecords');
      const expectedRows = countHeader === null ? undefined : Number(countHeader);
      if (countHeader !== null && (!/^\d+$/u.test(countHeader) || !Number.isSafeInteger(expectedRows))) {
        await response.body.cancel().catch(() => undefined);
        throw new SyncError(`Salesforce Bulk API returned an invalid Sforce-NumberOfRecords for ${objectName}`);
      }
      let project: ((row: string[]) => JsonObject) | undefined;
      let singleColumn = false;
      let rowCount = 0;
      for await (const row of parseCsv(response.body)) {
        throwIfAborted(signal);
        if (project === undefined) {
          project = bulkCsvProjector(row, fields, schema);
          singleColumn = row.length === 1;
          continue;
        }
        if (singleColumn && row.length === 1 && row[0] === '') continue;
        rowCount++;
        if (expectedRows !== undefined && rowCount > expectedRows) {
          throw new SyncError(`Salesforce Bulk API exceeded Sforce-NumberOfRecords for ${objectName}`);
        }
        yield { kind: 'record', data: project(row) };
      }
      if (project === undefined) throw new SyncError(`Salesforce Bulk API returned no CSV header for ${objectName}`);
      if (expectedRows !== undefined && rowCount !== expectedRows) {
        throw new SyncError(`Salesforce Bulk API row count for ${objectName} was ${rowCount}, expected ${expectedRows}`);
      }
      const nextLocator = response.headers.get('Sforce-Locator');
      locator = nextLocator === null || nextLocator.toLowerCase() === 'null' || nextLocator.length === 0
        ? undefined
        : nextLocator;
      if (locator !== undefined) {
        if (seenLocators.has(locator)) {
          throw new SyncError(`Salesforce Bulk API query returned a repeated result locator for ${objectName}`);
        }
        seenLocators.add(locator);
      }
      yield { kind: 'bulkPageEnd' };
    } while (locator !== undefined);
    completed = true;
  } catch (error) {
    if (error instanceof SalesforceApiError && isBulkUnsupportedError(error)) {
      throw new BulkUnsupportedError(error.message, { cause: error });
    }
    throw error;
  } finally {
    if (jobId !== undefined && !completed) {
      await client.patchJson(
        `/services/data/${settings.apiVersion}/jobs/query/${encodeURIComponent(jobId)}`,
        { state: 'Aborted' },
        signal?.aborted ? undefined : signal,
      ).catch(() => undefined);
    }
  }
}

async function* parseCsv(body: ReadableStream<Uint8Array>): AsyncGenerator<string[]> {
  const reader = body.getReader();
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const parser = new CsvRowParser('from Salesforce Bulk API', ',');
  let finished = false;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      finished = done;
      let text: string;
      try {
        text = decoder.decode(value, { stream: !done });
      } catch (cause) {
        throw new SyncError('Salesforce Bulk API returned invalid UTF-8', { cause });
      }
      yield* parser.push(text);
      if (done) break;
    }
    yield* parser.finish();
  } finally {
    if (!finished) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function bulkCsvProjector(headers: string[], fields: SalesforceField[], schema: JsonObject): (row: string[]) => JsonObject {
  const indexByName = new Map(headers.map((name, index) => [name, index]));
  if (indexByName.size !== headers.length || headers.some((name) => !name.trim())) {
    throw new SyncError('Salesforce Bulk API returned a duplicate or blank CSV header');
  }
  const properties = isObject(schema.properties) ? schema.properties : {};
  const columns = fields.map((field) => {
    const index = indexByName.get(field.name);
    if (index === undefined) throw new SyncError(`Salesforce Bulk API CSV header is missing field ${field.name}`);
    const property = Object.hasOwn(properties, field.name) ? properties[field.name] : salesforceFieldSchema(field);
    return { field, index, nullable: schemaAllowsNull(property) };
  });
  return (row) => {
    if (row.length !== headers.length) {
      throw new SyncError(`Salesforce Bulk API CSV row has ${row.length} fields, expected ${headers.length}`);
    }
    const output: JsonObject = {};
    for (const { field, index, nullable } of columns) {
      const value = row[index]!;
      setJsonProperty(output, field.name, value === '' && nullable ? null : convertBulkValue(value, field));
    }
    return output;
  };
}

function convertBulkValue(value: string, field: SalesforceField): JsonValue {
  const type = field.type.toLowerCase();
  if (type === 'boolean') {
    if (/^(true|false)$/iu.test(value)) return value.toLowerCase() === 'true';
    throw new SyncError(`Salesforce Bulk API returned an invalid boolean for ${field.name}`);
  }
  if (type === 'int' || type === 'double' || type === 'currency' || type === 'percent') {
    let parsed: number;
    try {
      parsed = parseDecimalWithNumberFidelity(value);
    } catch (cause) {
      const reason = cause instanceof JsonNumberPrecisionError
        ? 'a number that cannot be represented without losing precision'
        : 'an invalid number';
      throw new SyncError(`Salesforce Bulk API returned ${reason} for ${field.name}`, { cause });
    }
    if (type === 'int' && !Number.isSafeInteger(parsed)) {
      throw new SyncError(`Salesforce Bulk API returned an invalid or unsafe integer for ${field.name}`);
    }
    return parsed;
  }
  return value;
}

async function listSalesforceObjects(
  client: SalesforceClient,
  settings: SalesforceSettings,
  signal?: AbortSignal,
): Promise<SalesforceGlobalObject[]> {
  const payload = asObject(
    await client.getJson(`/services/data/${settings.apiVersion}/sobjects/`, signal),
    'Salesforce object catalog',
  );
  if (!Array.isArray(payload.sobjects)) throw new Error('Salesforce object catalog did not contain sobjects');
  return payload.sobjects.flatMap((item) => {
    if (!isObject(item) || typeof item.name !== 'string' || item.name.length === 0) return [];
    return [{
      name: item.name,
      ...(typeof item.label === 'string' ? { label: item.label } : {}),
      ...(typeof item.queryable === 'boolean' ? { queryable: item.queryable } : {}),
    }];
  }).filter((object) => object.queryable !== false);
}

function selectSalesforceObjects(
  settings: SalesforceSettings,
  summaries: SalesforceGlobalObject[],
): SalesforceGlobalObject[] {
  if (settings.objectNames === undefined) {
    return summaries.sort((left, right) => left.name.localeCompare(right.name));
  }
  const byName = new Map(summaries.map((object) => [object.name, object]));
  const unavailable = settings.objectNames.filter((name) => !byName.has(name));
  if (unavailable.length > 0) {
    throw new ConfigurationError(`Salesforce objects are unavailable or not queryable: ${unavailable.join(', ')}`);
  }
  return settings.objectNames.map((name) => byName.get(name)!);
}

async function describeSalesforceObject(
  client: SalesforceClient,
  settings: SalesforceSettings,
  objectName: string,
  signal?: AbortSignal,
): Promise<SalesforceObjectDescription> {
  assertSalesforceIdentifier(objectName, 'object name');
  const payload = await client.getJson(
    `/services/data/${settings.apiVersion}/sobjects/${encodeURIComponent(objectName)}/describe/`,
    signal,
  );
  const description = asObject(payload, `Salesforce ${objectName} describe response`) as SalesforceObjectDescription;
  if (!Array.isArray(description.fields)) {
    throw new Error(`Salesforce ${objectName} describe response did not contain fields`);
  }
  return description;
}

function salesforceStream(
  object: SalesforceGlobalObject,
  description: SalesforceObjectDescription,
  settings: SalesforceSettings,
): AirbyteStream {
  const fields = readableSalesforceFields(description);
  const properties = Object.create(null) as Record<string, JsonObject>;
  const required: string[] = [];
  for (const field of fields) {
    properties[field.name] = salesforceFieldSchema(field);
    if (field.nillable === false) required.push(field.name);
  }
  const cursor = resolveConfiguredDiscoveryCursor(object.name, settings, fields);
  return {
    name: object.name,
    json_schema: {
      type: 'object',
      properties,
      ...(required.length === 0 ? {} : { required }),
      additionalProperties: false,
    },
    supported_sync_modes: cursor === undefined ? ['full_refresh'] : ['full_refresh', 'incremental'],
    ...(cursor === undefined ? {} : { source_defined_cursor: true, default_cursor_field: [cursor.name] }),
    ...(fields.some((field) => field.name === 'Id') ? { source_defined_primary_key: [['Id']] } : {}),
  };
}

function readableSalesforceFields(description: SalesforceObjectDescription): SalesforceField[] {
  return (description.fields ?? [])
    .filter((field) => typeof field.name === 'string'
      && field.name.length > 0
      && typeof field.type === 'string'
      && field.accessible !== false
      && field.name !== 'attributes')
    .sort((left, right) => left.name.localeCompare(right.name));
}

function resolveConfiguredDiscoveryCursor(
  objectName: string,
  settings: SalesforceSettings,
  fields: SalesforceField[],
): SalesforceField | undefined {
  const configured = settings.cursorFields[objectName];
  if (configured === undefined) return defaultSalesforceCursor(fields);
  const field = fields.find((candidate) => candidate.name === configured);
  if (field === undefined) throw new ConfigurationError(`Salesforce cursor field ${configured} was not found on ${objectName}`);
  validateSalesforceCursorField(field, objectName);
  return field;
}

function resolveSalesforceCursor(
  configured: ConfiguredAirbyteStream,
  settings: SalesforceSettings,
  fields: SalesforceField[],
): SalesforceField {
  const objectName = configured.stream.name;
  const requested = configured.cursor_field?.length === 1
    ? configured.cursor_field[0]
    : configured.cursor_field !== undefined
      ? undefined
      : settings.cursorFields[objectName]
        ?? configured.stream.default_cursor_field?.[0]
        ?? defaultSalesforceCursor(fields)?.name;
  if (requested === undefined) {
    throw new ConfigurationError(`Salesforce stream ${objectName} needs one supported date or datetime cursor field for incremental syncs`);
  }
  const field = fields.find((candidate) => candidate.name === requested);
  if (field === undefined) throw new ConfigurationError(`Salesforce cursor field ${requested} was not found on ${objectName}`);
  validateSalesforceCursorField(field, objectName);
  return field;
}

function defaultSalesforceCursor(fields: SalesforceField[]): SalesforceField | undefined {
  for (const name of ['SystemModstamp', 'LastModifiedDate', 'CreatedDate']) {
    const field = fields.find((candidate) => candidate.name === name);
    if (field !== undefined && isSalesforceCursorType(field.type) && field.filterable !== false) return field;
  }
  return undefined;
}

function validateSalesforceCursorField(field: SalesforceField, objectName: string): void {
  if (!isSalesforceCursorType(field.type) || field.filterable === false) {
    throw new ConfigurationError(`Salesforce cursor ${objectName}.${field.name} must be a filterable date or datetime field`);
  }
}

function isSalesforceCursorType(type: string): boolean {
  const normalized = type.toLowerCase();
  return normalized === 'date' || normalized === 'datetime';
}

function salesforceFieldSchema(field: SalesforceField): JsonObject {
  const type = field.type.toLowerCase();
  let schemaType: string;
  let format: string | undefined;
  switch (type) {
    case 'boolean': schemaType = 'boolean'; break;
    case 'int': schemaType = 'integer'; break;
    case 'double':
    case 'currency':
    case 'percent': schemaType = 'number'; break;
    case 'date': schemaType = 'string'; format = 'date'; break;
    case 'datetime': schemaType = 'string'; format = 'date-time'; break;
    case 'time': schemaType = 'string'; format = 'time'; break;
    case 'address':
    case 'location':
      return {
        type: field.nillable === false ? 'object' : ['object', 'null'],
        additionalProperties: true,
        ...(field.label === undefined ? {} : { description: field.label }),
      };
    default: schemaType = 'string';
  }
  return {
    type: field.nillable === false ? schemaType : [schemaType, 'null'],
    ...(format === undefined ? {} : { format }),
    ...(field.label === undefined ? {} : { description: field.label }),
  };
}

function selectQueryFields(
  configured: ConfiguredAirbyteStream,
  fields: SalesforceField[],
  cursorField?: SalesforceField,
): SalesforceField[] {
  const metadataByName = new Map(fields.map((field) => [field.name, field]));
  const schemaProperties = isObject(configured.stream.json_schema.properties)
    ? configured.stream.json_schema.properties
    : undefined;
  const names = schemaProperties === undefined
    ? fields.map((field) => field.name)
    : Object.keys(schemaProperties).filter((name) => metadataByName.has(name));
  if (metadataByName.has('Id')) names.push('Id');
  if (cursorField !== undefined) names.push(cursorField.name);
  const unique = [...new Set(names)];
  if (unique.length === 0) throw new ConfigurationError(`Salesforce stream ${configured.stream.name} has no readable fields`);
  return unique.map((name) => {
    assertSalesforceIdentifier(name, 'field name');
    const field = metadataByName.get(name);
    if (field === undefined) throw new ConfigurationError(`Salesforce field ${name} is no longer readable on ${configured.stream.name}`);
    return field;
  });
}

interface BuildQueryOptions {
  objectName: string;
  fields: SalesforceField[];
  cursorField?: SalesforceField;
  previousState: JsonObject;
  settings: SalesforceSettings;
  syncUpperBound: string;
}

function buildSalesforceQuery(options: BuildQueryOptions): string {
  const { objectName, fields, cursorField, previousState, settings, syncUpperBound } = options;
  assertSalesforceIdentifier(objectName, 'object name');
  const select = fields.map((field) => {
    assertSalesforceIdentifier(field.name, 'field name');
    return field.name;
  }).join(', ');
  let query = `SELECT ${select} FROM ${objectName}`;
  if (cursorField !== undefined) {
    const clauses: string[] = [];
    const stateValue = getJsonProperty(previousState, cursorField.name);
    const lowerStart = typeof stateValue === 'string'
      ? subtractDuration(stateValue, settings.lookbackWindowMs)
      : settings.startDate ?? subtractDuration(new Date().toISOString(), 2 * 365 * 24 * 60 * 60 * 1000);
    const upperEnd = settings.endDate ?? syncUpperBound;
    clauses.push(`${cursorField.name} >= ${salesforceCursorLiteral(lowerStart, cursorField.type)}`);
    clauses.push(`${cursorField.name} < ${salesforceCursorLiteral(upperEnd, cursorField.type)}`);
    query += ` WHERE ${clauses.join(' AND ')}`;
    query += ` ORDER BY ${cursorField.name} ASC`;
  }
  return query;
}

function bulkSupportsField(field: SalesforceField): boolean {
  return !['address', 'location', 'base64', 'complexvalue'].includes(field.type.toLowerCase());
}

function streamStateMessage(
  configured: ConfiguredAirbyteStream,
  streamState: JsonObject,
  recordCount: number,
): AirbyteMessage {
  return stateEnvelope({
    type: 'STREAM',
    stream: {
      stream_descriptor: {
        name: configured.stream.name,
        ...(configured.stream.namespace === undefined ? {} : { namespace: configured.stream.namespace }),
      },
      stream_state: structuredClone(streamState),
    },
    sourceStats: { recordCount },
  });
}

function parseSalesforceSettings(config: JsonObject): SalesforceSettings {
  const rawAuthType = optionalString(config, 'auth_type') ?? 'Client';
  const normalizedAuthType = rawAuthType.toLowerCase().replace(/[_-]/gu, '');
  const authType = normalizedAuthType === 'client'
    ? 'client'
    : normalizedAuthType === 'clientcredentials'
      ? 'client_credentials'
      : undefined;
  if (authType === undefined) throw new ConfigurationError('Configuration field auth_type must be Client or ClientCredentials');
  const clientId = requiredString(config, 'client_id');
  const clientSecret = requiredString(config, 'client_secret');
  const refreshToken = optionalString(config, 'refresh_token');
  if (authType === 'client' && refreshToken === undefined) {
    throw new ConfigurationError('Configuration field refresh_token is required for Client authentication');
  }
  const domainUrl = optionalString(config, 'domain_url');
  if (authType === 'client_credentials' && domainUrl === undefined) {
    throw new ConfigurationError('Configuration field domain_url is required for ClientCredentials authentication');
  }
  const normalizedDomain = domainUrl === undefined ? undefined : normalizeHttpsBaseUrl(domainUrl, 'domain_url');
  const rawVersion = optionalString(config, 'api_version') ?? '62.0';
  if (!/^v?\d+\.\d+$/u.test(rawVersion)) {
    throw new ConfigurationError('Configuration field api_version must be a Salesforce version such as 62.0');
  }
  const apiVersion = rawVersion.startsWith('v') ? rawVersion : `v${rawVersion}`;
  const startDate = optionalDateTime(config, 'start_date');
  const endDate = optionalDateTime(config, 'end_date');
  if (startDate !== undefined && endDate !== undefined && Date.parse(startDate) >= Date.parse(endDate)) {
    throw new ConfigurationError('Configuration field end_date must be later than start_date');
  }
  const objectNames = optionalStringArray(config, 'object_names');
  for (const name of objectNames ?? []) assertSalesforceIdentifier(name, 'object_names entry');
  const cursorFields = optionalStringMap(config, 'cursor_fields');
  for (const [objectName, fieldName] of Object.entries(cursorFields)) {
    assertSalesforceIdentifier(objectName, 'cursor_fields object name');
    assertSalesforceIdentifier(fieldName, 'cursor_fields value');
  }
  return {
    authType,
    clientId,
    clientSecret,
    ...(refreshToken === undefined ? {} : { refreshToken }),
    ...(normalizedDomain === undefined ? {} : { domainUrl: normalizedDomain }),
    sandbox: optionalBoolean(config, 'is_sandbox', false),
    apiVersion,
    ...(objectNames === undefined ? {} : { objectNames }),
    cursorFields,
    ...(startDate === undefined ? {} : { startDate }),
    ...(endDate === undefined ? {} : { endDate }),
    lookbackWindowMs: parseIsoDuration(optionalString(config, 'lookback_window') ?? 'PT10M', 'lookback_window'),
    checkpointInterval: positiveInteger(config, 'checkpoint_interval', 1000),
    bulkApi: optionalBoolean(config, 'use_bulk_api', true),
    forceBulkApi: optionalBoolean(config, 'force_use_bulk_api', false),
    includeDeleted: optionalBoolean(config, 'include_deleted', true),
    jobPollIntervalMs: positiveInteger(config, 'job_poll_interval_ms', 2000),
    jobTimeoutMs: positiveInteger(config, 'job_timeout_minutes', 30) * 60 * 1000,
  };
}

function salesforceCursorLiteral(value: string, type: string): string {
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) throw new ConfigurationError(`Salesforce cursor value ${value} is not a valid date`);
  const iso = new Date(timestamp).toISOString();
  return type.toLowerCase() === 'date' ? iso.slice(0, 10) : iso.replace(/\.000Z$/u, 'Z');
}

function optionalDateTime(config: JsonObject, key: string): string | undefined {
  const value = optionalString(config, key);
  if (value === undefined) return undefined;
  const date = /^\d{4}-\d{2}-\d{2}$/u.test(value) ? `${value}T00:00:00.000Z` : value;
  if (!Number.isFinite(Date.parse(date))) throw new ConfigurationError(`Configuration field ${key} must be a valid date or ISO 8601 timestamp`);
  return new Date(date).toISOString();
}

function subtractDuration(value: string, milliseconds: number): string {
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) throw new ConfigurationError(`Salesforce cursor state ${value} is not a valid date`);
  return new Date(timestamp - milliseconds).toISOString();
}

function parseIsoDuration(value: string, fieldName: string): number {
  const match = /^P(?:(\d+(?:\.\d+)?)D)?(?:T(?:(\d+(?:\.\d+)?)H)?(?:(\d+(?:\.\d+)?)M)?(?:(\d+(?:\.\d+)?)S)?)?$/u.exec(value);
  if (match === null || !match.slice(1).some((part) => part !== undefined)) {
    throw new ConfigurationError(`Configuration field ${fieldName} must be an ISO 8601 duration such as PT10M or P1D`);
  }
  const [days, hours, minutes, seconds] = match.slice(1).map((part) => part === undefined ? 0 : Number(part));
  const milliseconds = days! * 86_400_000 + hours! * 3_600_000 + minutes! * 60_000 + seconds! * 1_000;
  if (!Number.isFinite(milliseconds) || milliseconds < 0) {
    throw new ConfigurationError(`Configuration field ${fieldName} must be a non-negative ISO 8601 duration`);
  }
  return milliseconds;
}

async function mapWithConcurrency<T, R>(
  values: T[],
  concurrency: number,
  mapper: (value: T) => Promise<R>,
): Promise<R[]> {
  const output = new Array<R>(values.length);
  let nextIndex = 0;
  await Promise.all(Array.from({ length: Math.min(concurrency, values.length) }, async () => {
    for (;;) {
      const index = nextIndex;
      nextIndex += 1;
      if (index >= values.length) return;
      output[index] = await mapper(values[index]!);
    }
  }));
  return output;
}

async function readResponseJson(response: Response): Promise<unknown> {
  const text = response.ok
    ? await readJsonText(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Salesforce API')
    : await readErrorResponseBody(response);
  if (text.length === 0) return {};
  if (response.ok) return parseJsonResponse(text, 'Salesforce API');
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return { message: text.slice(0, 500) };
  }
}

function salesforceApiError(response: Response, payload: unknown, prefix?: string): SalesforceApiError {
  const errors = Array.isArray(payload) ? payload : [payload];
  const first = errors.find(isObject);
  const code = first && typeof first.errorCode === 'string'
    ? first.errorCode
    : first && typeof first.error === 'string' ? first.error : undefined;
  const message = first && typeof first.message === 'string'
    ? first.message
    : first && typeof first.error_description === 'string'
      ? first.error_description
    : `Salesforce returned HTTP ${response.status}`;
  return new SalesforceApiError(response.status, code, prefix === undefined ? message : `${prefix}: ${message}`);
}

function isBulkUnsupportedError(error: SalesforceApiError): boolean {
  return ['MALFORMED_QUERY', 'INVALID_TYPE', 'UNSUPPORTED_OPERATION', 'INVALID_FIELD'].includes(error.code ?? '')
    || /bulk api.*(unsupported|not supported)|compound|invalid field|malformed query/iu.test(error.message);
}

function isSalesforceRateLimitBody(text: string): boolean {
  return /REQUEST_LIMIT_EXCEEDED|API usage limit exceeded|rate limit/iu.test(text);
}

async function waitBeforeRetry(retryAfter: string | null | undefined, retryNumber: number, signal?: AbortSignal): Promise<void> {
  let delay = Math.min(500 * (2 ** retryNumber), 10_000);
  if (retryAfter !== undefined && retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) delay = Math.min(seconds * 1000, 60_000);
    else {
      const retryTime = Date.parse(retryAfter);
      if (Number.isFinite(retryTime)) delay = Math.max(0, Math.min(retryTime - Date.now(), 60_000));
    }
  }
  await abortableDelay(delay, signal);
}

function abortableDelay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(abortReason(signal!));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function normalizeHttpsBaseUrl(value: string, fieldName: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new ConfigurationError(`Configuration field ${fieldName} must be an HTTPS URL`);
  }
  if (url.protocol !== 'https:' || url.username.length > 0 || url.password.length > 0 || url.search.length > 0 || url.hash.length > 0) {
    throw new ConfigurationError(`Configuration field ${fieldName} must be an HTTPS base URL without credentials, query, or fragment`);
  }
  return url.origin + url.pathname.replace(/\/$/u, '');
}

function safeSalesforceError(error: unknown, config: JsonObject): string {
  const raw = error instanceof Error ? error.message : String(error);
  const secrets = ['client_secret', 'refresh_token', 'access_token'].flatMap((name) => {
    const value = config[name];
    return typeof value === 'string' && value.length > 0 ? [value] : [];
  });
  return secrets.reduce((message, secret) => message.split(secret).join('[redacted]'), raw);
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function optionalStringArray(config: JsonObject, key: string): string[] | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.some((item) => typeof item !== 'string' || item.trim().length === 0)) {
    throw new ConfigurationError(`Configuration field ${key} must be an array of non-empty strings`);
  }
  const values = value as string[];
  if (new Set(values).size !== values.length) throw new ConfigurationError(`Configuration field ${key} must not contain duplicates`);
  return values;
}

function optionalStringMap(config: JsonObject, key: string): Record<string, string> {
  const value = config[key];
  if (value === undefined) return {};
  if (!isObject(value)) throw new ConfigurationError(`Configuration field ${key} must be an object of string values`);
  const result: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const [name, field] of Object.entries(value)) {
    if (typeof field !== 'string' || field.trim().length === 0) {
      throw new ConfigurationError(`Configuration field ${key}.${name} must be a non-empty string`);
    }
    result[name] = field;
  }
  return result;
}

function optionalBoolean(config: JsonObject, key: string, fallback: boolean): boolean {
  const value = config[key];
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`Configuration field ${key} must be a boolean`);
  return value;
}

function positiveInteger(config: JsonObject, key: string, fallback: number): number {
  const value = config[key];
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`Configuration field ${key} must be a positive integer`);
  }
  return value;
}

function assertSalesforceIdentifier(value: string, label: string): void {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(value)) {
    throw new ConfigurationError(`Salesforce ${label} must be a valid API identifier`);
  }
}

function asObject(value: unknown, label: string): Record<string, unknown> {
  if (!isObject(value)) throw new Error(`${label} must be a JSON object`);
  return value;
}

function asJsonObject(value: unknown, label: string): JsonObject {
  const object = asObject(value, label);
  for (const entry of Object.values(object)) {
    if (!isJsonValue(entry)) throw new Error(`${label} contains a value that is not valid JSON`);
  }
  return object as JsonObject;
}

function isJsonValue(value: unknown): value is JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isObject(value) && Object.values(value).every(isJsonValue);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function schemaAllowsNull(value: unknown): boolean {
  if (!isObject(value)) return false;
  const type = value.type;
  return type === 'null' || (Array.isArray(type) && type.includes('null'));
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

class SalesforceApiError extends Error {
  constructor(readonly status: number, readonly code: string | undefined, message: string) {
    super(message);
    this.name = 'SalesforceApiError';
  }
}

class BulkUnsupportedError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'BulkUnsupportedError';
  }
}
