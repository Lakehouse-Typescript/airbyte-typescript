import {
  DuckDBBlobValue,
  DuckDBStructType,
  DuckDBStructValue,
  DuckDBVariantValue,
  JsonDuckDBValueConverter,
} from '@duckdb/node-api';
import type { DuckDBValueConverter, Json } from '@duckdb/node-api';
import { ConfigurationError } from '../core/errors.js';

export const duckDbJsonValue: DuckDBValueConverter<Json> = (value, type, convert) => {
  if (value instanceof DuckDBBlobValue) return Buffer.from(value.bytes).toString('base64');
  if (value instanceof DuckDBVariantValue && value.type !== undefined) {
    return convert(value.value, value.type, convert);
  }
  if (value instanceof DuckDBStructValue && type instanceof DuckDBStructType) {
    return Object.fromEntries(type.entryNames.map((name, index) => {
      const entry = value.entries[name];
      const entryType = type.entryTypes[index];
      if (!Object.hasOwn(value.entries, name) || entry === undefined || entryType === undefined) {
        throw new ConfigurationError(`DuckDB could not read struct field ${name}`);
      }
      return [name, convert(entry, entryType, convert)];
    }));
  }
  return JsonDuckDBValueConverter(value, type, convert);
};
