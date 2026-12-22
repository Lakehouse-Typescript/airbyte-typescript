import { ConfigurationError } from '../../core/errors.js';
import { setJsonProperty } from '../../core/json-value.js';
import type { JsonObject, JsonValue } from '../../protocol/types.js';
import type {
  DeclarativeCustomConfigTransformation,
  DeclarativeCustomRecordComponentInitContext,
  DeclarativeCustomRecordExtractor,
  DeclarativeCustomValidationStrategy,
} from '../declarative.js';

export class CombinedExtractor implements DeclarativeCustomRecordExtractor {
  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  extractRecords(body: unknown): Iterable<JsonObject> {
    const response = asRecord(body);
    const dimensionHeaders = headerNames(response.dimensionHeaders);
    const metricHeaders = headerNames(response.metricHeaders);
    const rows = Array.isArray(response.rows) ? response.rows : [];

    return rows.flatMap((rawRow) => {
      const row = asRecord(rawRow);
      const record: JsonObject = {};
      addValues(record, dimensionHeaders, row.dimensionValues);
      addValues(record, metricHeaders, row.metricValues);
      return Object.keys(record).length === 0 ? [] : [record];
    });
  }
}

export class KeyValueExtractor implements DeclarativeCustomRecordExtractor {
  private readonly parameters: JsonObject;

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.parameters = context.parameters;
  }

  extractRecords(body: unknown): Iterable<JsonObject> {
    const keysExtractor = asRecord(this.parameters.keys_extractor);
    const valuesExtractor = asRecord(this.parameters.values_extractor);
    const keys = valuesAtPath(body, nestedPath(keysExtractor));
    const values = valuesAtPath(body, nestedPath(valuesExtractor));
    if (keys.length === 0) return [];

    const records: JsonObject[] = [];
    for (let offset = 0; offset + keys.length <= values.length; offset += keys.length) {
      const record: JsonObject = {};
      keys.forEach((key, index) => {
        if (typeof key === 'string' && values[offset + index] !== undefined) {
          setJsonProperty(record, key, values[offset + index] as JsonValue);
        }
      });
      records.push(record);
    }
    return records;
  }
}

export class DimensionFilterConfigTransformation implements DeclarativeCustomConfigTransformation {
  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  transform(config: JsonObject): void {
    if (!Array.isArray(config.custom_reports_array)) return;
    for (const rawReport of config.custom_reports_array) {
      const report = asMutableRecord(rawReport);
      if (report === undefined || !Object.hasOwn(report, 'dimensionFilter')) continue;
      report.dimensionFilter = transformDimensionFilter(report.dimensionFilter);
    }
  }
}

export class CustomReportsValidationStrategy implements DeclarativeCustomValidationStrategy {
  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  validate(value: unknown): void {
    if (value === undefined || value === null) return;
    if (!Array.isArray(value)) throw new ConfigurationError('custom_reports_array must be an array');

    for (const [index, report] of value.entries()) {
      const position = `custom_reports_array[${index}]`;
      if (isRecord(report)) {
        for (const [key, fieldValue] of Object.entries(report)) {
          if (/^source_config_\d+$/u.test(key)) {
            throw new ConfigurationError(`Invalid custom report configuration at ${position}.${key}: this key is reserved and cannot be set in a custom report`);
          }
          validateReportValue(fieldValue, `${position}.${key}`, key === 'name' || key === 'dimensions' || key === 'metrics');
        }
      } else {
        validateReportValue(report, position, false);
      }
    }
  }
}

export class PropertyIdsValidationStrategy implements DeclarativeCustomValidationStrategy {
  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  validate(value: unknown): void {
    if (!Array.isArray(value)) throw new ConfigurationError('property_ids must be an array');
    for (const [index, propertyId] of value.entries()) {
      if (typeof propertyId !== 'string' || !/^[0-9]*$/u.test(propertyId)) {
        throw new ConfigurationError(`Invalid configuration at property_ids[${index}]: property IDs must contain only digits`);
      }
    }
  }
}

export class BooleanFieldValidationStrategy implements DeclarativeCustomValidationStrategy {
  private readonly fieldName: string;

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.fieldName = typeof context.parameters.field_name === 'string'
      ? context.parameters.field_name
      : 'configuration field';
  }

  validate(value: unknown): void {
    if (typeof value !== 'boolean') {
      throw new ConfigurationError(`Invalid configuration at ${this.fieldName}: the value must be true or false`);
    }
  }
}

export class DateFieldValidationStrategy implements DeclarativeCustomValidationStrategy {
  private readonly fieldName: string;

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.fieldName = typeof context.parameters.field_name === 'string'
      ? context.parameters.field_name
      : 'date field';
  }

  validate(value: unknown): void {
    if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/u.test(value)) {
      throw new ConfigurationError(`Invalid configuration at ${this.fieldName}: the value must be a date in YYYY-MM-DD format`);
    }
  }
}

function headerNames(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((entry) => {
    const name = asRecord(entry).name;
    return typeof name === 'string' ? [name] : [];
  });
}

function addValues(record: JsonObject, names: string[], values: unknown): void {
  if (!Array.isArray(values)) return;
  names.forEach((name, index) => {
    const entry = asRecord(values[index]);
    if (values[index] === null) setJsonProperty(record, name, null);
    else if (typeof entry.value === 'string') setJsonProperty(record, name, entry.value);
  });
}

function nestedPath(extractor: Record<string, unknown>): unknown[] {
  const path = extractor.field_path;
  return Array.isArray(path) ? path : [];
}

function valuesAtPath(root: unknown, path: unknown[]): unknown[] {
  let values = [root];
  for (const rawSegment of path) {
    const next: unknown[] = [];
    for (const value of values) {
      if (rawSegment === '*') {
        if (Array.isArray(value)) {
          for (let index = 0; index < value.length; index += 1) {
            if (Object.hasOwn(value, index)) next.push(value[index]);
          }
        }
      } else if (typeof rawSegment === 'string' && isRecord(value) && Object.hasOwn(value, rawSegment)) {
        next.push(value[rawSegment]);
      }
    }
    values = next;
  }
  return values;
}

function transformDimensionFilter(value: unknown): JsonObject {
  const filter = asRecord(value);
  const filterType = filter.filter_type;
  if (filterType === 'andGroup' || filterType === 'orGroup') {
    const expressions = Array.isArray(filter.expressions)
      ? filter.expressions.map(transformExpression)
      : [];
    return expressions.length === 0 ? {} : { [filterType]: { expressions } };
  }
  if (filterType === 'notExpression') {
    return { notExpression: transformExpression(filter.expression) };
  }
  if (filterType === 'filter') return transformExpression(filter);
  return {};
}

function transformExpression(value: unknown): JsonObject {
  const expression = asRecord(value);
  const inputFilter = asRecord(expression.filter);
  const filterName = inputFilter.filter_name;
  const fieldName = typeof expression.field_name === 'string' ? expression.field_name : '';
  let converted: JsonObject;
  if (filterName === 'stringFilter') {
    converted = {
      stringFilter: {
        ...optionalProperty('matchType', firstValue(inputFilter.matchType)),
        ...optionalProperty('value', inputFilter.value),
        ...optionalProperty('caseSensitive', inputFilter.caseSensitive),
      },
    };
  } else if (filterName === 'inListFilter') {
    converted = {
      inListFilter: {
        ...optionalProperty('values', inputFilter.values),
        ...optionalProperty('caseSensitive', inputFilter.caseSensitive),
      },
    };
  } else if (filterName === 'numericFilter') {
    const numericValue = asRecord(inputFilter.value);
    converted = {
      numericFilter: {
        ...optionalProperty('operation', firstValue(inputFilter.operation)),
        value: typedFilterValue(numericValue),
      },
    };
  } else if (filterName === 'betweenFilter') {
    converted = { betweenFilter: {
      fromValue: typedFilterValue(asRecord(inputFilter.fromValue)),
      toValue: typedFilterValue(asRecord(inputFilter.toValue)),
    } };
  } else {
    throw new ConfigurationError(`Unsupported Google Analytics dimension filter type ${String(filterName)}`);
  }

  return { filter: { fieldName, ...converted } };
}

function typedFilterValue(value: Record<string, unknown>): JsonObject {
  const valueType = value.value_type;
  if (typeof valueType !== 'string' || value.value === undefined) {
    throw new ConfigurationError('Google Analytics numeric filters need a value_type and value');
  }
  let converted = value.value;
  if (valueType === 'doubleValue' && typeof converted === 'string') {
    const number = Number(converted);
    if (!Number.isFinite(number)) throw new ConfigurationError('Google Analytics double filter values must be numeric');
    converted = number;
  }
  return { [valueType]: converted as JsonValue };
}

function firstValue(value: unknown): unknown {
  return Array.isArray(value) ? value[0] : value;
}

function optionalProperty(name: string, value: unknown): JsonObject {
  return value === undefined ? {} : { [name]: value as JsonValue };
}

function validateReportValue(value: unknown, position: string, strict: boolean): void {
  if (typeof value === 'string') {
    const disallowed = strict ? ['{', '\\'] : ['{{', '{%', '{#'];
    if (disallowed.some((token) => value.includes(token))) {
      throw new ConfigurationError(`Invalid custom report configuration at ${position}: the value contains characters that are not permitted in this field`);
    }
  } else if (Array.isArray(value)) {
    value.forEach((child, index) => validateReportValue(child, `${position}[${index}]`, strict));
  } else if (isRecord(value)) {
    for (const [key, child] of Object.entries(value)) {
      if (/^source_config_\d+$/u.test(key)) {
        throw new ConfigurationError(`Invalid custom report configuration at ${position}.${key}: this key is reserved and cannot be set in a custom report`);
      }
      validateReportValue(key, `${position}.${key}`, false);
      validateReportValue(child, `${position}.${key}`, false);
    }
  } else if (typeof value === 'number' && !Number.isFinite(value)) {
    throw new ConfigurationError(`Invalid custom report configuration at ${position}: numeric values must be finite`);
  }
}

function asMutableRecord(value: unknown): Record<string, JsonValue> | undefined {
  return isRecord(value) ? value as Record<string, JsonValue> : undefined;
}

function asRecord(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
