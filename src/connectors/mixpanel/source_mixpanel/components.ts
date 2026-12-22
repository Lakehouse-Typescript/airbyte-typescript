import { ConfigurationError, SyncError } from '../../../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../../../core/json.js';
import { setJsonProperty } from '../../../core/json-value.js';
import type {
  DeclarativeCustomDecoder,
  DeclarativeCustomDecoderInitContext,
  DeclarativeCustomErrorHandler,
  DeclarativeCustomErrorHandlerContext,
  DeclarativeCustomPartitionRouter,
  DeclarativeCustomPartitionRouterInitContext,
  DeclarativeCustomPartitionRouterRequestContext,
  DeclarativeCustomPartitionRouterStreamContext,
  DeclarativeCustomPaginationContext,
  DeclarativeCustomPaginationStrategy,
  DeclarativeCustomRecordComponentInitContext,
  DeclarativeCustomRecordExtractor,
  DeclarativeCustomRequester,
  DeclarativeCustomRequesterContext,
  DeclarativeCustomRequesterInitContext,
  DeclarativeCustomTransformation,
  DeclarativeCustomTransformationContext,
  DeclarativeCustomTransformationInitContext,
} from '../../declarative.js';
import type { HttpRequestParameterValue, HttpStreamSlice } from '../../http.js';
import type { JsonObject, JsonValue } from '../../../protocol/types.js';

export class MixpanelHttpRequester implements DeclarativeCustomRequester {
  protected readonly configuration: JsonObject;
  protected readonly url: string | undefined;
  protected readonly urlBase: string | undefined;
  protected readonly path: string | undefined;

  constructor(context: DeclarativeCustomRequesterInitContext) {
    this.configuration = context.configuration;
    this.url = context.url;
    this.urlBase = context.urlBase;
    this.path = context.path;
  }

  getUrl(): string {
    if (this.url !== undefined) return this.url;
    if (this.urlBase === undefined) {
      throw new ConfigurationError('Mixpanel requester requires a url_base');
    }
    if (this.path === undefined || this.path.length === 0) return this.urlBase;
    return `${this.urlBase.replace(/\/+$/u, '')}/${this.path.replace(/^\/+/, '')}`;
  }

  getRequestHeaders(): HeadersInit {
    return { Accept: 'application/json' };
  }

  getRequestParams(_context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> {
    const projectId = credentialProjectId(this.configuration);
    return projectId === undefined ? {} : { project_id: projectId };
  }
}

export class EngagesHttpRequester extends MixpanelHttpRequester {
  override getRequestParams(context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> {
    const params = super.getRequestParams(context);
    const startTime = context.streamSlice.start_time;
    if (typeof startTime === 'string') {
      params.where = `properties["$last_seen"] >= "${startTime}"`;
    } else {
      const startDate = this.configuration.start_date;
      if (typeof startDate === 'string' && startDate.length > 0) {
        params.where = `properties["$last_seen"] >= "${startDate}"`;
      }
    }
    return params;
  }
}

export class AnnotationsHttpRequester extends MixpanelHttpRequester {
  override getRequestParams(_context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> {
    return {};
  }
}

export class FunnelsHttpRequester extends MixpanelHttpRequester {
  override getRequestParams(_context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> {
    return { ...super.getRequestParams(_context), unit: 'day' };
  }
}

export class ExportHttpRequester extends MixpanelHttpRequester {
  override getRequestParams(context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> {
    const params: Record<string, HttpRequestParameterValue> = { ...super.getRequestParams(context) };
    const startValue = context.streamSlice.start_time;
    const startTime = typeof startValue === 'string'
      ? Date.parse(startValue)
      : Number.NaN;
    if (!Number.isFinite(startTime)) {
      throw new ConfigurationError('Mixpanel export requires a valid stream start time');
    }
    const attributionWindow = nonNegativeInteger(this.configuration.attribution_window, 5);
    const exportLookback = nonNegativeInteger(this.configuration.export_lookback_window, 0);
    const fromDateLookbackSeconds = Math.max(exportLookback, attributionWindow * 86_400);
    const timeLookbackSeconds = exportLookback;
    const fromDate = new Date(startTime - fromDateLookbackSeconds * 1000).toISOString().slice(0, 10);
    const toDate = this.configuration.end_date;
    if (typeof toDate !== 'string' || toDate.length === 0) {
      throw new ConfigurationError('Mixpanel export requires an end_date');
    }
    const cursorEpochSeconds = Math.floor((startTime - timeLookbackSeconds * 1000) / 1000);
    params.from_date = fromDate;
    params.to_date = toDate;
    params.where = `properties["$time"]>=datetime(${cursorEpochSeconds})`;
    return params;
  }
}

export class EngagePaginationStrategy implements DeclarativeCustomPaginationStrategy {
  private readonly pageSize: number;

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.pageSize = positiveInteger(context.configuration.page_size, 1000);
  }

  getPageSize(): number {
    return this.pageSize;
  }

  nextPageToken(
    body: unknown,
    _response: Response,
    context: DeclarativeCustomPaginationContext,
  ): JsonObject | undefined {
    if (!isObject(body)) return undefined;
    const page = body.page;
    const total = body.total ?? context.nextPageToken?.total;
    if (typeof page !== 'number' || !Number.isFinite(page)
      || typeof total !== 'number' || !Number.isFinite(total)
      || total <= this.pageSize * (page + 1)) return undefined;
    return {
      session_id: isString(body.session_id) ? body.session_id : '',
      page: page + 1,
      total,
    };
  }
}

export class EngageTransformation implements DeclarativeCustomTransformation {
  transform(record: JsonObject, _context: DeclarativeCustomTransformationContext): JsonObject {
    if (Object.hasOwn(record, '$distinct_id')) {
      record.distinct_id = record.$distinct_id as JsonValue;
      delete record.$distinct_id;
    }
    const properties = record.$properties;
    delete record.$properties;
    if (isObject(properties)) {
      for (const [name, value] of Object.entries(properties)) {
        setJsonProperty(record, name.startsWith('$') ? name.slice(1) : name, value as JsonValue);
      }
    }
    return record;
  }
}

export class EngagePropertiesDpathExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    const properties = isObject(body) && isObject(body.results) ? body.results : undefined;
    if (properties === undefined) return [];
    const definitions = Object.entries(properties).flatMap(([name, value]) => (
      isObject(value) ? [{ name, ...jsonObject(value) }] : [{ name }]
    ));
    return [{ properties: definitions }];
  }
}

export class FunnelsDpathExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    if (!isObject(body) || !isObject(body.data)) return [];
    const data = body.data;
    const results = isObject(data.results) ? data.results : data;
    return Object.entries(results).flatMap(([date, value]) => (
      date.startsWith('$') || !isObject(value) ? [] : [{ date, ...jsonObject(value) }]
    ));
  }
}

export class ExportDpathExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    if (Array.isArray(body)) return body.filter(isObject).map((record) => jsonObject(record));
    return isObject(body) ? [jsonObject(body)] : [];
  }
}

export class ExportPropertiesDpathExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    if (!isObject(body)) return [];
    return [{ properties: Object.keys(body).map((name) => ({ name })) }];
  }
}

export class CohortMembersSubstreamPartitionRouter implements DeclarativeCustomPartitionRouter {
  constructor(_context: DeclarativeCustomPartitionRouterInitContext) {}

  async *streamSlices(
    context: DeclarativeCustomPartitionRouterStreamContext,
  ): AsyncGenerator<HttpStreamSlice> {
    if (context.readParentStreamRecords === undefined) return;
    for await (const parent of context.readParentStreamRecords(0)) {
      const cohortId = parent.record.id ?? parent.streamPartition.id;
      if (isScalar(cohortId)) yield { partition: { id: cohortId } };
    }
  }

  requestBodyJson(context: DeclarativeCustomPartitionRouterRequestContext): JsonObject {
    const cohortId = context.streamPartition?.id;
    if (!isScalar(cohortId)) {
      throw new ConfigurationError('Mixpanel cohort members request requires a cohort id');
    }
    return { filter_by_cohort: JSON.stringify({ id: cohortId }) };
  }
}

export class FunnelsSubstreamPartitionRouter implements DeclarativeCustomPartitionRouter {
  constructor(_context: DeclarativeCustomPartitionRouterInitContext) {}

  async *streamSlices(
    context: DeclarativeCustomPartitionRouterStreamContext,
  ): AsyncGenerator<HttpStreamSlice> {
    if (context.readParentStreamRecords === undefined) return;
    for await (const parent of context.readParentStreamRecords(0)) {
      const funnelId = parent.record.funnel_id ?? parent.streamPartition.funnel_id;
      if (!isScalar(funnelId)) continue;
      const funnelName = parent.record.name;
      yield {
        partition: { funnel_id: funnelId },
        cursorSlice: isScalar(funnelName) ? { funnel_name: funnelName } : {},
      };
    }
  }
}

export class ExportErrorHandler implements DeclarativeCustomErrorHandler {
  readonly maxRetries = 10;

  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  interpretResponse(context: DeclarativeCustomErrorHandlerContext): {
    action: 'FAIL' | 'RATE_LIMITED' | 'RETRY';
    failureType?: 'config_error' | 'transient_error';
    message?: string;
  } {
    if (context.error !== undefined) {
      return {
        action: 'RETRY',
        failureType: 'transient_error',
        message: errorMessage(context.error),
      };
    }
    if (context.response?.headers.has('retry-after') || context.response?.status === 429) {
      return { action: 'RATE_LIMITED', failureType: 'transient_error' };
    }
    if ((context.response?.status ?? 0) >= 500) {
      return { action: 'RETRY', failureType: 'transient_error' };
    }
    return { action: 'FAIL', failureType: 'config_error' };
  }

  backoffTime(context: DeclarativeCustomErrorHandlerContext): number {
    return Math.min(30 * 2 ** Math.max(0, context.attemptCount - 1), 600);
  }
}

export class ExportJsonlDecoder implements DeclarativeCustomDecoder {
  constructor(_context: DeclarativeCustomDecoderInitContext) {}

  async decode(response: Response): Promise<JsonObject[]> {
    const bytes = await response.arrayBuffer();
    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    } catch (error) {
      throw new SyncError('Mixpanel export returned invalid UTF-8', { cause: error });
    }
    return parseJsonlWithRecovery(text);
  }
}

export class PropertiesTransformation implements DeclarativeCustomTransformation {
  private readonly propertiesField: string | undefined;

  constructor(context: DeclarativeCustomTransformationInitContext) {
    this.propertiesField = isString(context.parameters.properties_field)
      ? context.parameters.properties_field
      : undefined;
  }

  transform(record: JsonObject, _context: DeclarativeCustomTransformationContext): JsonObject {
    const target = this.propertiesField === undefined
      ? record
      : Object.hasOwn(record, this.propertiesField) && isObject(record[this.propertiesField])
        ? record[this.propertiesField] as JsonObject
        : undefined;
    if (target === undefined) return record;
    const normalized: JsonObject = {};
    for (const { sourceName, transformedName } of transformPropertyNames(Object.keys(target))) {
      setJsonProperty(normalized, transformedName, target[sourceName] as JsonValue);
    }
    if (this.propertiesField === undefined) {
      for (const key of Object.keys(record)) delete record[key];
      for (const [key, value] of Object.entries(normalized)) setJsonProperty(record, key, value);
    } else {
      setJsonProperty(record, this.propertiesField, normalized);
    }
    return record;
  }
}

function parseJsonlWithRecovery(value: string): JsonObject[] {
  const records: JsonObject[] = [];
  let parts: string[] = [];
  let startLine = 0;
  const parseLine = (line: string, lineNumber: number): JsonObject | undefined => {
    try {
      const parsed = parseJsonWithNumberFidelity(line);
      return isObject(parsed) ? jsonObject(parsed) : undefined;
    } catch (error) {
      if (error instanceof JsonNumberPrecisionError) {
        throw new SyncError(`Mixpanel export at line ${lineNumber} returned a JSON number that cannot be represented without losing precision`, { cause: error });
      }
      return undefined;
    }
  };

  for (const [index, rawLine] of value.split(/\r?\n/u).entries()) {
    const lineNumber = index + 1;
    const line = rawLine.trim();
    if (line.length === 0) continue;
    if (line === 'terminated early') {
      throw new SyncError('Mixpanel export terminated early. Reduce date_window_size and retry.', undefined, 'transient_error');
    }
    const parsed = parseLine(line, lineNumber);
    if (parsed !== undefined) {
      if (parts.length > 0) throw new SyncError(`Mixpanel export returned invalid JSON at line ${startLine}`);
      records.push(parsed);
      continue;
    }
    if (parts.length === 0) startLine = lineNumber;
    parts.push(rawLine);
    if (parts.length > 1) {
      const combined = parseLine(parts.join('\n'), startLine);
      if (combined !== undefined) {
        records.push(combined);
        parts = [];
      }
    }
  }
  if (parts.length > 0) throw new SyncError(`Mixpanel export returned invalid JSON at line ${startLine}`);
  return records;
}

function transformPropertyNames(names: string[]): Array<{ sourceName: string; transformedName: string }> {
  const lowercaseProperties = new Set<string>();
  return [...names].sort().map((sourceName) => {
    const baseName = sourceName.startsWith('$') ? sourceName.slice(1) : sourceName;
    let transformedName = baseName;
    let prefix = '';
    while (lowercaseProperties.has(transformedName.toLowerCase())) {
      prefix += '_';
      transformedName = `${prefix}${baseName}`;
    }
    lowercaseProperties.add(transformedName.toLowerCase());
    return { sourceName, transformedName };
  });
}

function credentialProjectId(config: JsonObject): number | undefined {
  const credentials = isObject(config.credentials) ? config.credentials : undefined;
  const projectId = credentials?.project_id;
  return typeof projectId === 'number' && Number.isSafeInteger(projectId) ? projectId : undefined;
}

function positiveInteger(value: unknown, fallback: number): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function nonNegativeInteger(value: unknown, fallback: number): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function jsonObject(value: Record<string, unknown>): JsonObject {
  const result: JsonObject = {};
  for (const [key, child] of Object.entries(value)) {
    const converted = toJsonValue(child);
    if (converted !== undefined) setJsonProperty(result, key, converted);
  }
  return result;
}

function toJsonValue(value: unknown): JsonValue | undefined {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : undefined;
  if (Array.isArray(value)) {
    const values: JsonValue[] = [];
    for (const child of value) {
      const converted = toJsonValue(child);
      if (converted === undefined) return undefined;
      values.push(converted);
    }
    return values;
  }
  if (isObject(value)) return jsonObject(value);
  return undefined;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isScalar(value: unknown): value is string | number | boolean {
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
}

function isString(value: unknown): value is string {
  return typeof value === 'string';
}
