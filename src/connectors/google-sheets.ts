import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import type { AuthClient, JWTInput } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { readJsonResponse } from './json-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteSource,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

const GOOGLE_SHEETS_API = 'https://sheets.googleapis.com/v4/';
const GOOGLE_SCOPES = [
  'https://www.googleapis.com/auth/spreadsheets.readonly',
  'https://www.googleapis.com/auth/drive.readonly',
];
const DEFAULT_ROW_BATCH_SIZE = 1_000_000;
const MAX_HEADER_RANGES_PER_REQUEST = 50;
const MAX_RETRIES = 5;

interface GoogleSheetProperties {
  sheetId?: number;
  title?: string;
  index?: number;
  sheetType?: string;
  rowCount?: number;
  columnCount?: number;
  gridProperties?: {
    rowCount?: number;
    columnCount?: number;
  } | null;
}

interface GoogleColumn {
  index: number;
  sourceName: string;
  fieldName: string;
}

interface GoogleSheetStream {
  sourceName: string;
  streamName: string;
  rowCount: number;
  columnCount: number;
  columns: GoogleColumn[];
}

interface GoogleBudget {
  nextRequestAt: number;
}

const googleSheetsSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-sheets',
  supportsIncremental: false,
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'spreadsheet_id'],
    additionalProperties: true,
    properties: {
      credentials: {
        type: 'object',
        required: ['auth_type'],
        additionalProperties: true,
        properties: {
          auth_type: {
            type: 'string',
            enum: ['Client', 'Service'],
            description: 'OAuth refresh-token or Google service-account authentication.',
          },
          client_id: { type: 'string', minLength: 1 },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
          service_account_info: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'The complete Google service-account JSON key serialized as a string.',
          },
        },
        allOf: [
          {
            if: { properties: { auth_type: { const: 'Client' } }, required: ['auth_type'] },
            then: { required: ['client_id', 'client_secret', 'refresh_token'] },
          },
          {
            if: { properties: { auth_type: { const: 'Service' } }, required: ['auth_type'] },
            then: { required: ['service_account_info'] },
          },
        ],
      },
      spreadsheet_id: {
        type: 'string',
        minLength: 1,
        description: 'A Google Sheets spreadsheet ID or URL.',
      },
      batch_size: {
        type: 'integer',
        minimum: 1,
        default: DEFAULT_ROW_BATCH_SIZE,
        description: 'Number of data rows requested per API call.',
      },
      num_workers: {
        type: 'integer',
        minimum: 1,
        maximum: 10,
        default: 2,
        description: 'Number of sheet streams read concurrently.',
      },
      read_empty_header_columns: {
        type: 'boolean',
        default: false,
        description: 'Include columns whose first-row header cells are empty.',
      },
      names_conversion: {
        type: 'boolean',
        default: false,
        description: 'Convert column names to lowercase, SQL-friendly names.',
      },
      allow_leading_numbers: {
        type: 'boolean',
        default: false,
        description: 'Keep a leading number at the start of converted column names.',
      },
      combine_letter_number_pairs: {
        type: 'boolean',
        default: false,
        description: 'Join adjacent letter-number pairs in converted column names.',
      },
      combine_number_word_pairs: {
        type: 'boolean',
        default: false,
        description: 'Join adjacent number-word pairs in converted column names.',
      },
      stream_name_overrides: {
        type: 'array',
        default: [],
        items: {
          type: 'object',
          required: ['source_stream_name', 'custom_stream_name'],
          additionalProperties: false,
          properties: {
            source_stream_name: { type: 'string', minLength: 1 },
            custom_stream_name: { type: 'string', minLength: 1 },
          },
        },
      },
    },
  },
};

export interface GoogleSheetsSourceOptions {
  fetcher?: typeof fetch;
}

/** Reads each grid sheet in one spreadsheet as a full-refresh Airbyte stream. */
export class GoogleSheetsSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly budgets = new WeakMap<JsonObject, GoogleBudget>();

  constructor(options: GoogleSheetsSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleSheetsSourceSpecification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      await this.loadStreams(config, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    const streams = await this.loadStreams(config, signal);
    return {
      streams: streams.map((stream) => ({
        name: stream.streamName,
        json_schema: schemaForColumns(stream.columns),
        supported_sync_modes: ['full_refresh'],
        source_defined_cursor: false,
        default_cursor_field: [],
        source_defined_primary_key: [],
      })),
    };
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _state: import('../protocol/types.js').AirbyteStateMessage[] = [],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    const streams = await this.loadStreams(config, signal);
    const streamsByName = new Map(streams.map((stream) => [stream.streamName, stream]));
    const selectedStreams: Array<{ stream: GoogleSheetStream; namespace?: string | null }> = [];
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      if (configured.sync_mode !== 'full_refresh') {
        throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} supports full_refresh syncs`);
      }
      const stream = streamsByName.get(configured.stream.name);
      if (stream === undefined) {
        throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} is not available in this spreadsheet`);
      }
      selectedStreams.push({
        stream,
        ...(configured.stream.namespace === undefined ? {} : { namespace: configured.stream.namespace }),
      });
    }
    const spreadsheetId = parseSpreadsheetId(requiredString(config, 'spreadsheet_id'));
    const iterators = selectedStreams.map((stream) => (
      this.readSheetRecords(
        config,
        spreadsheetId,
        stream.stream,
        stream.namespace,
        rowBatchSize(config),
        signal,
      )[Symbol.asyncIterator]()
    ));
    yield* mergeAsyncIterators(iterators, streamConcurrency(config));
  }

  private async *readSheetRecords(
    config: JsonObject,
    spreadsheetId: string,
    stream: GoogleSheetStream,
    namespace: string | null | undefined,
    batchSize: number,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    if (stream.rowCount <= 1 || stream.columns.length === 0) return;
    for (let firstDataRow = 2; firstDataRow <= stream.rowCount; firstDataRow += batchSize) {
      throwIfAborted(signal);
      const lastDataRow = Math.min(stream.rowCount, firstDataRow + batchSize - 1);
      const range = `${quoteSheetName(stream.sourceName)}!A${firstDataRow}:${columnName(stream.columnCount)}${lastDataRow}`;
      const values = await this.getValues(config, spreadsheetId, range, signal);
      for (const row of values) {
        throwIfAborted(signal);
        const record = rowToRecord(row, stream.columns);
        if (record === undefined) continue;
        yield {
          type: 'RECORD',
          record: {
            stream: stream.streamName,
            data: record,
            emitted_at: Date.now(),
            ...(namespace === undefined ? {} : { namespace }),
          },
        };
      }
    }
  }

  private async loadStreams(config: JsonObject, signal?: AbortSignal): Promise<GoogleSheetStream[]> {
    const spreadsheetId = parseSpreadsheetId(requiredString(config, 'spreadsheet_id'));
    const metadataUrl = new URL(`spreadsheets/${encodeURIComponent(spreadsheetId)}`, GOOGLE_SHEETS_API);
    metadataUrl.searchParams.set('includeGridData', 'false');
    metadataUrl.searchParams.set(
      'fields',
      'spreadsheetId,sheets(properties(sheetId,title,index,sheetType,gridProperties(rowCount,columnCount)))',
    );
    const metadata = await this.requestJson(config, metadataUrl, signal);
    if (!isJsonObject(metadata) || !Array.isArray(metadata.sheets)) {
      throw new ConfigurationError('Google Sheets metadata response must include a sheets array');
    }
    const gridSheets = metadata.sheets.flatMap((value): GoogleSheetProperties[] => {
      if (!isJsonObject(value) || !isJsonObject(value.properties)) return [];
      const properties = value.properties;
      const grid = properties.gridProperties;
      if (properties.sheetType !== 'GRID' || typeof properties.title !== 'string' || !isJsonObject(grid)) return [];
      const rowCount = typeof grid.rowCount === 'number' ? grid.rowCount : 0;
      const columnCount = typeof grid.columnCount === 'number' ? grid.columnCount : 0;
      if (rowCount <= 0 || columnCount <= 0) return [];
      return [{
        title: properties.title,
        rowCount,
        columnCount,
        ...(typeof properties.sheetId === 'number' ? { sheetId: properties.sheetId } : {}),
        ...(typeof properties.index === 'number' ? { index: properties.index } : {}),
      }];
    });

    const headers = await this.loadHeaders(config, spreadsheetId, gridSheets, signal);
    const overrides = streamNameOverrides(config);
    const namesConversion = booleanConfig(config, 'names_conversion', false);
    const allowLeadingNumbers = booleanConfig(config, 'allow_leading_numbers', false);
    const combineLetterNumberPairs = booleanConfig(config, 'combine_letter_number_pairs', false);
    const combineNumberWordPairs = booleanConfig(config, 'combine_number_word_pairs', false);
    const readEmptyHeaders = booleanConfig(config, 'read_empty_header_columns', false);
    const outputNames = new Set<string>();

    return gridSheets.map((sheet, index) => {
      const sourceName = sheet.title!;
      const streamName = overrides.get(sourceName) ?? sourceName;
      if (outputNames.has(streamName)) {
        throw new ConfigurationError(`Google Sheets stream name ${streamName} is used by more than one tab`);
      }
      outputNames.add(streamName);
      const headerRow = headers[index] ?? [];
      const width = Math.min(
        sheet.columnCount ?? headerRow.length,
        Math.max(headerRow.length, readEmptyHeaders ? sheet.columnCount ?? 0 : 0),
      );
      const rawColumns = Array.from({ length: width }, (_, columnIndex) => {
        const header = headerRow[columnIndex];
        const sourceHeader = typeof header === 'string' || typeof header === 'number' || typeof header === 'boolean'
          ? String(header)
          : '';
        if (sourceHeader.trim().length === 0 && !readEmptyHeaders) return undefined;
        const fallback = `column_${columnName(columnIndex + 1).toLowerCase()}`;
        const normalized = sourceHeader.trim().length === 0
          ? fallback
          : namesConversion
            ? convertColumnName(sourceHeader, allowLeadingNumbers, combineLetterNumberPairs, combineNumberWordPairs)
            : sourceHeader;
        return { index: columnIndex, sourceName: sourceHeader, fieldName: normalized || fallback };
      }).filter((column): column is GoogleColumn => column !== undefined);
      const columns = makeUniqueColumns(rawColumns);
      return {
        sourceName,
        streamName,
        rowCount: sheet.rowCount ?? 0,
        columnCount: sheet.columnCount ?? width,
        columns,
      };
    });
  }

  private async loadHeaders(
    config: JsonObject,
    spreadsheetId: string,
    sheets: GoogleSheetProperties[],
    signal?: AbortSignal,
  ): Promise<unknown[][]> {
    const output: unknown[][] = Array.from({ length: sheets.length }, () => []);
    for (let offset = 0; offset < sheets.length; offset += MAX_HEADER_RANGES_PER_REQUEST) {
      const batch = sheets.slice(offset, offset + MAX_HEADER_RANGES_PER_REQUEST);
      const url = new URL(`spreadsheets/${encodeURIComponent(spreadsheetId)}/values:batchGet`, GOOGLE_SHEETS_API);
      for (const sheet of batch) url.searchParams.append('ranges', `${quoteSheetName(sheet.title!)}!1:1`);
      url.searchParams.set('valueRenderOption', 'FORMATTED_VALUE');
      url.searchParams.set('majorDimension', 'ROWS');
      const response = await this.requestJson(config, url, signal);
      if (!isJsonObject(response) || !Array.isArray(response.valueRanges)) {
        throw new ConfigurationError('Google Sheets header response must include a valueRanges array');
      }
      response.valueRanges.forEach((value, index) => {
        if (!isJsonObject(value) || !Array.isArray(value.values) || !Array.isArray(value.values[0])) return;
        output[offset + index] = value.values[0];
      });
    }
    return output;
  }

  private async getValues(
    config: JsonObject,
    spreadsheetId: string,
    range: string,
    signal?: AbortSignal,
  ): Promise<unknown[][]> {
    const url = new URL(
      `spreadsheets/${encodeURIComponent(spreadsheetId)}/values/${encodeURIComponent(range)}`,
      GOOGLE_SHEETS_API,
    );
    url.searchParams.set('valueRenderOption', 'FORMATTED_VALUE');
    url.searchParams.set('majorDimension', 'ROWS');
    const response = await this.requestJson(config, url, signal);
    if (!isJsonObject(response)) throw new ConfigurationError('Google Sheets values response must be an object');
    if (response.values === undefined) return [];
    if (!Array.isArray(response.values)) throw new ConfigurationError('Google Sheets values response must contain a row array');
    const rows: unknown[][] = [];
    for (const row of response.values) if (Array.isArray(row)) rows.push(row);
    return rows;
  }

  private async requestJson(config: JsonObject, url: URL, signal?: AbortSignal): Promise<unknown> {
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
      throwIfAborted(signal);
      await this.acquireBudget(config, signal);
      const client = await this.getAuthClient(config);
      const headers = await client.getRequestHeaders(url);
      let response: Response;
      try {
        response = await this.fetcher(url, {
          method: 'GET',
          headers,
          redirect: 'error',
          ...(signal === undefined ? {} : { signal }),
        });
      } catch (error) {
        if (signal?.aborted) throw abortReason(signal);
        if (attempt >= MAX_RETRIES) throw new SyncError('Google Sheets API request failed after retrying', { cause: error }, 'transient_error');
        await waitFor(retryDelay(attempt), signal);
        continue;
      }

      if (response.ok) {
        return readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google Sheets API');
      }
      if (response.status === 401 && attempt < MAX_RETRIES) {
        this.authClients.delete(config);
        await response.body?.cancel().catch(() => undefined);
        continue;
      }
      if ((response.status === 429 || response.status === 500 || response.status === 502 || response.status === 503)
        && attempt < MAX_RETRIES) {
        await response.body?.cancel().catch(() => undefined);
        await waitFor(response.status === 429 ? retryAfterMs(response) : retryDelay(attempt), signal);
        continue;
      }
      const errorBody = await readResponseBody(response);
      const message = googleErrorMessage(response.status, errorBody);
      if ([400, 401, 403, 404].includes(response.status)) {
        throw new ConfigurationError(message);
      }
      throw new SyncError(message, undefined, response.status >= 500 ? 'transient_error' : undefined);
    }
    throw new SyncError('Google Sheets API request exceeded its retry limit', undefined, 'transient_error');
  }

  private async getAuthClient(config: JsonObject): Promise<AuthClient> {
    let pending = this.authClients.get(config);
    if (pending === undefined) {
      pending = this.createAuthClient(config);
      this.authClients.set(config, pending);
      void pending.catch(() => this.authClients.delete(config));
    }
    return pending;
  }

  private async createAuthClient(config: JsonObject): Promise<AuthClient> {
    const credentials = requiredObject(config, 'credentials');
    const authType = requiredString(credentials, 'auth_type');
    if (authType === 'Client') {
      const client = new OAuth2Client(
        requiredString(credentials, 'client_id'),
        requiredString(credentials, 'client_secret'),
      );
      client.setCredentials({ refresh_token: requiredString(credentials, 'refresh_token') });
      return client;
    }
    if (authType === 'Service') {
      const raw = requiredString(credentials, 'service_account_info');
      let serviceAccount: unknown;
      try {
        serviceAccount = JSON.parse(raw) as unknown;
      } catch (error) {
        throw new ConfigurationError('Google service_account_info must be valid JSON', { cause: error });
      }
      if (!isJsonObject(serviceAccount)
        || serviceAccount.type !== 'service_account'
        || typeof serviceAccount.client_email !== 'string'
        || typeof serviceAccount.private_key !== 'string') {
        throw new ConfigurationError('Google service_account_info must contain a service-account client_email and private_key');
      }
      const auth = new GoogleAuth({
        credentials: serviceAccount as unknown as JWTInput,
        scopes: GOOGLE_SCOPES,
      });
      return auth.getClient();
    }
    throw new ConfigurationError('Google credentials.auth_type must be Client or Service');
  }

  private async acquireBudget(config: JsonObject, signal?: AbortSignal): Promise<void> {
    let budget = this.budgets.get(config);
    if (budget === undefined) {
      budget = { nextRequestAt: 0 };
      this.budgets.set(config, budget);
    }
    const now = Date.now();
    const requestAt = Math.max(now, budget.nextRequestAt);
    budget.nextRequestAt = requestAt + 200;
    if (requestAt > now) await waitFor(requestAt - now, signal);
  }
}

function schemaForColumns(columns: GoogleColumn[]): AirbyteJsonSchema {
  const properties: Record<string, AirbyteJsonSchema> = {};
  for (const column of columns) setJsonProperty(properties, column.fieldName, { type: ['string', 'null'] });
  return { type: 'object', properties, additionalProperties: false };
}

function rowToRecord(row: unknown[], columns: GoogleColumn[]): JsonObject | undefined {
  const values = row.slice(0, Math.max(...columns.map((column) => column.index + 1), 0));
  if (values.every((value) => value === undefined || value === null || value === '')) return undefined;
  const record: JsonObject = {};
  for (const column of columns) {
    const value = row[column.index];
    setJsonProperty(record, column.fieldName, value === undefined || value === null ? null : String(value));
  }
  return record;
}

function makeUniqueColumns(columns: GoogleColumn[]): GoogleColumn[] {
  const counts = new Map<string, number>();
  for (const column of columns) counts.set(column.fieldName, (counts.get(column.fieldName) ?? 0) + 1);
  const used = new Set<string>();
  return columns.map((column) => {
    const duplicate = (counts.get(column.fieldName) ?? 0) > 1;
    const base = duplicate ? `${column.fieldName}_${columnName(column.index + 1)}1` : column.fieldName;
    let fieldName = base;
    let suffix = 2;
    while (used.has(fieldName)) fieldName = `${base}_${suffix++}`;
    used.add(fieldName);
    return { ...column, fieldName };
  });
}

function convertColumnName(
  value: string,
  allowLeadingNumbers: boolean,
  combineLetterNumberPairs: boolean,
  combineNumberWordPairs: boolean,
): string {
  let name = value.normalize('NFKD').replace(/\p{M}/gu, '').trim();
  if (!combineLetterNumberPairs) name = name.replace(/([\p{L}])([0-9])/gu, '$1_$2');
  if (!combineNumberWordPairs) name = name.replace(/([0-9])([\p{L}])/gu, '$1_$2');
  name = name.toLowerCase().replace(/[^\p{L}\p{N}_]+/gu, '_').replace(/_+/g, '_').replace(/^_+|_+$/g, '');
  if (!allowLeadingNumbers && /^[0-9]/.test(name)) name = `_${name}`;
  return name;
}

function streamNameOverrides(config: JsonObject): Map<string, string> {
  const raw = config.stream_name_overrides;
  if (raw === undefined) return new Map();
  if (!Array.isArray(raw)) throw new ConfigurationError('Google stream_name_overrides must be an array');
  const overrides = new Map<string, string>();
  for (const value of raw) {
    if (!isJsonObject(value)) throw new ConfigurationError('Google stream_name_overrides entries must be objects');
    const sourceName = requiredString(value, 'source_stream_name');
    const customName = requiredString(value, 'custom_stream_name');
    if (sourceName.includes('\0') || customName.includes('\0')) {
      throw new ConfigurationError('Google stream names cannot contain null characters');
    }
    if (overrides.has(sourceName)) throw new ConfigurationError(`Google stream ${sourceName} has more than one name override`);
    overrides.set(sourceName, customName);
  }
  return overrides;
}

function parseSpreadsheetId(value: string): string {
  const trimmed = value.trim();
  if (/^[A-Za-z0-9_-]{10,}$/.test(trimmed)) return trimmed;
  let url: URL;
  try {
    url = new URL(trimmed);
  } catch {
    throw new ConfigurationError('Google spreadsheet_id must be a spreadsheet ID or supported Google Sheets URL');
  }
  if (url.protocol !== 'https:') {
    throw new ConfigurationError('Google spreadsheet links must use HTTPS');
  }
  const match = url.pathname.match(/\/spreadsheets\/(?:u\/\d+\/)?d\/([A-Za-z0-9_-]+)/)
    ?? url.pathname.match(/\/v4\/spreadsheets\/([A-Za-z0-9_-]+)/);
  if (match?.[1] === undefined) {
    throw new ConfigurationError('Google spreadsheet URL must contain a spreadsheet ID');
  }
  return match[1];
}

function quoteSheetName(name: string): string {
  return `'${name.replace(/'/g, "''")}'`;
}

function columnName(index: number): string {
  let value = index;
  let name = '';
  while (value > 0) {
    value -= 1;
    name = String.fromCharCode(65 + value % 26) + name;
    value = Math.floor(value / 26);
  }
  return name;
}

function rowBatchSize(config: JsonObject): number {
  const value = config.batch_size ?? DEFAULT_ROW_BATCH_SIZE;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError('Google Sheets batch_size must be a positive integer');
  }
  return value;
}

function streamConcurrency(config: JsonObject): number {
  const value = config.num_workers ?? 2;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 10) {
    throw new ConfigurationError('Google Sheets num_workers must be an integer between 1 and 10');
  }
  return value;
}

async function* mergeAsyncIterators<T>(iterators: AsyncIterator<T>[], concurrency: number): AsyncGenerator<T> {
  const pending = new Map<number, Promise<{ index: number; result: IteratorResult<T> }>>();
  let nextIndex = 0;
  const schedule = (index: number): void => {
    pending.set(index, Promise.resolve(iterators[index]!.next()).then((result) => ({ index, result })));
  };
  while (nextIndex < Math.min(concurrency, iterators.length)) schedule(nextIndex++);
  try {
    while (pending.size > 0) {
      const { index, result } = await Promise.race(pending.values());
      pending.delete(index);
      if (result.done) {
        if (nextIndex < iterators.length) schedule(nextIndex++);
        continue;
      }
      yield result.value;
      schedule(index);
    }
  } finally {
    await Promise.allSettled(iterators.map(async (iterator) => iterator.return?.()));
  }
}

function booleanConfig(config: JsonObject, name: string, fallback: boolean): boolean {
  const value = config[name];
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`Google Sheets ${name} must be a boolean`);
  return value;
}

function requiredString(config: JsonObject, name: string): string {
  const value = config[name];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Google Sheets configuration field ${name} is required`);
  }
  return value.trim();
}

function requiredObject(config: JsonObject, name: string): JsonObject {
  const value = config[name];
  if (!isJsonObject(value)) throw new ConfigurationError(`Google Sheets configuration field ${name} must be an object`);
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function googleErrorMessage(status: number, body: string): string {
  let detail = body;
  try {
    const parsed: unknown = JSON.parse(body);
    if (isJsonObject(parsed) && isJsonObject(parsed.error) && typeof parsed.error.message === 'string') {
      detail = parsed.error.message;
    }
  } catch {
    // Google can return plain text for gateway errors.
  }
  if (status === 403) return `Google denied access to the spreadsheet. ${detail}`;
  if (status === 404) return `Google could not find the spreadsheet. ${detail}`;
  if (status === 401) return `Google rejected the credentials. ${detail}`;
  return `Google Sheets API returned HTTP ${status}${detail.length === 0 ? '' : `: ${detail}`}`;
}

async function readResponseBody(response: Response): Promise<string> {
  return readErrorResponseBody(response);
}

function retryAfterMs(response: Response): number {
  const value = response.headers.get('retry-after');
  if (value !== null) {
    const seconds = Number(value);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
    const date = Date.parse(value);
    if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  }
  return 1_000;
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
  return signal?.reason instanceof Error ? signal.reason : new Error('Google Sheets request was aborted');
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : 'Google Sheets operation failed';
}
