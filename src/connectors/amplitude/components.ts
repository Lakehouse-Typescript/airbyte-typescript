import { ConfigurationError } from '../../core/errors.js';
import { setJsonProperty } from '../../core/json-value.js';
import type {
  DeclarativeCustomRecordExtractor,
  DeclarativeCustomTransformation,
  DeclarativeCustomTransformationContext,
  DeclarativeCustomTransformationInitContext,
} from '../declarative.js';
import type { JsonObject, JsonValue } from '../../protocol/types.js';

export class AverageSessionLengthRecordExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    const data = responseData(body);
    if (data === undefined || !Array.isArray(data.series) || !Array.isArray(data.xValues)) return [];

    const values = data.series[0];
    if (!Array.isArray(values)) return [];

    const records: JsonObject[] = [];
    const count = Math.min(data.xValues.length, values.length);
    for (let index = 0; index < count; index += 1) {
      const date = toJsonValue(data.xValues[index]);
      const length = toJsonValue(values[index]);
      if (date === undefined || length === undefined) continue;
      records.push({ date, length });
    }
    return records;
  }
}

export class ActiveUsersRecordExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    const data = responseData(body);
    if (data === undefined || !Array.isArray(data.series) || !Array.isArray(data.xValues)
      || !Array.isArray(data.seriesLabels)) return [];

    const columns = data.series.filter(Array.isArray) as unknown[][];
    const labels = data.seriesLabels.filter((label): label is string => typeof label === 'string');
    const records: JsonObject[] = [];
    for (let index = 0; index < data.xValues.length; index += 1) {
      const date = toJsonValue(data.xValues[index]);
      if (date === undefined) continue;
      const statistics: JsonObject = {};
      for (let column = 0; column < Math.min(labels.length, columns.length); column += 1) {
        const value = toJsonValue(columns[column]?.[index]);
        if (value !== undefined) setJsonProperty(statistics, labels[column]!, value);
      }
      records.push({ date, statistics });
    }
    return records;
  }
}

export class TransformDatetimesToRFC3339 implements DeclarativeCustomTransformation {
  private readonly datetimeFields = new Set([
    'event_time',
    'server_upload_time',
    'processed_time',
    'server_received_time',
    'user_creation_time',
    'client_upload_time',
    'client_event_time',
  ]);

  constructor(_context: DeclarativeCustomTransformationInitContext) {}

  transform(
    record: JsonObject,
    _context: DeclarativeCustomTransformationContext,
  ): JsonObject {
    for (const field of this.datetimeFields) {
      const value = Object.hasOwn(record, field) ? record[field] : undefined;
      if (typeof value !== 'string' || value.length === 0) continue;
      record[field] = toRfc3339(value, field);
    }
    return record;
  }
}

function responseData(body: unknown): Record<string, unknown> | undefined {
  if (!isObject(body) || !isObject(body.data)) return undefined;
  return body.data;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function toJsonValue(value: unknown): JsonValue | undefined {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : undefined;
  if (Array.isArray(value)) {
    const result: JsonValue[] = [];
    for (const entry of value) {
      const converted = toJsonValue(entry);
      if (converted === undefined) return undefined;
      result.push(converted);
    }
    return result;
  }
  if (isObject(value)) {
    const result: JsonObject = {};
    for (const [key, child] of Object.entries(value)) {
      const converted = toJsonValue(child);
      if (converted === undefined) return undefined;
      setJsonProperty(result, key, converted);
    }
    return result;
  }
  return undefined;
}

function toRfc3339(value: string, field: string): string {
  const trimmed = value.trim();
  let normalized = trimmed.replace(' ', 'T');
  normalized = normalized.replace(/([+-]\d{2})(\d{2})$/u, '$1:$2');
  if (!/(?:Z|[+-]\d{2}:\d{2})$/iu.test(normalized)) normalized += 'Z';

  const timestamp = Date.parse(normalized);
  if (!Number.isFinite(timestamp)) {
    throw new ConfigurationError(`Amplitude event field ${field} has an invalid datetime: ${value}`);
  }

  const iso = new Date(timestamp).toISOString();
  const base = iso.slice(0, 19);
  const fraction = trimmed.match(/[T ]\d{2}:\d{2}:\d{2}\.(\d+)/u)?.[1];
  return `${base}${fraction === undefined || !/[1-9]/u.test(fraction) ? '' : `.${fraction}`}Z`;
}
