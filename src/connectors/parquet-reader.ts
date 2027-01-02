import { readParquetLayout, streamParquet } from 'parquet-typescript';
import type { ParquetFileLayout, ParquetReadOptions, RangeFile } from 'parquet-typescript';
import { parquetListElement } from 'parquet-typescript/format';
import { decodeVariant, isVariantScalar, variantBytes, type VariantScalar } from 'parquet-typescript/variant';
import { ConfigurationError } from '../core/errors.js';
import { parseJsonWithNumberFidelity } from '../core/json.js';
import { setJsonProperty } from '../core/json-value.js';
import type { JsonObject, JsonValue } from '../protocol/types.js';

type Node = ParquetFileLayout['tree'];

interface Plan {
  decode?: (value: unknown) => unknown;
  fields?: Map<string, Plan>;
  item?: Plan;
  key?: Plan;
}

function timestamp(value: bigint, divisor: bigint): Date {
  // Floor negative instants to the preceding millisecond.
  return new Date(Number(value / divisor - (value % divisor < 0n ? 1n : 0n)));
}

function plan(node: Node): Plan {
  const { logical_type: logical, converted_type: converted, type } = node.element;
  const annotation = logical?.type ?? converted;
  if (annotation === 'DATE') return { decode: (value) => new Date(Number(value) * 86_400_000) };
  if (annotation === 'TIMESTAMP' || annotation === 'TIMESTAMP_MICROS' ||
      annotation === 'TIMESTAMP_MILLIS' || type === 'INT96') {
    const divisor = logical?.type === 'TIMESTAMP' && logical.unit === 'NANOS' ? 1_000_000n : 1000n;
    return { decode: (value) => timestamp(value as bigint, divisor) };
  }
  if (annotation === 'JSON') return { decode: (value) => parseJsonWithNumberFidelity(String(value)) };
  if (annotation === 'VARIANT') return { decode: (value) => decodeVariant(variantBytes(value)) };
  if (annotation === 'LIST') {
    const item = parquetListElement(node);
    return item ? { item: plan(item) } : {};
  }
  if (annotation === 'MAP') {
    const [key, item] = node.children[0]?.children ?? [];
    return { ...(key && { key: plan(key) }), ...(item && { item: plan(item) }) };
  }
  if (node.children.length === 0) return {};
  return { fields: new Map(node.children.map((child) => [child.element.name, plan(child)])) };
}

function variantPrimitive(value: VariantScalar): unknown {
  switch (value.type) {
    case 'date': return new Date(value.value * 86_400_000);
    case 'timestamp': case 'timestamptz': return timestamp(value.value, 1000n);
    case 'timestamp_ns': case 'timestamptz_ns': return timestamp(value.value, 1_000_000n);
    case 'decimal': {
      if (value.scale === 0) return value.unscaled.toString();
      const digits = value.unscaled.toString().replace(/^-/, '').padStart(value.scale + 1, '0');
      return (value.unscaled < 0n ? '-' : '') + digits.slice(0, -value.scale) + '.' + digits.slice(-value.scale);
    }
    default: return value.value;
  }
}

function recordToJson(row: object, location: string, schema: Plan | undefined, depth: number): JsonObject {
  const result: JsonObject = {};
  for (const [key, entry] of Object.entries(row)) {
    setJsonProperty(result, key, valueToJson(entry, location + '.' + key, schema?.fields?.get(key), depth));
  }
  return result;
}

function valueToJson(raw: unknown, location: string, schema: Plan | undefined, depth: number): JsonValue {
  if (depth > 64) throw new SyntaxError(`Parquet value at ${location} is nested too deeply`);
  if (raw === null || raw === undefined) return null;
  let value = schema?.decode ? schema.decode(raw) : raw;
  if (isVariantScalar(value)) value = variantPrimitive(value);
  if (value === null) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') return Number.isSafeInteger(Number(value)) ? Number(value) : value.toString();
  if (value instanceof Date) return Number.isFinite(value.valueOf()) ? value.toISOString() : null;
  if (value instanceof Uint8Array || value instanceof DataView) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64');
  }
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('base64');
  if (Array.isArray(value) || ArrayBuffer.isView(value)) {
    return Array.from(value as ArrayLike<unknown>, (entry, index) =>
      valueToJson(entry, `${location}[${index}]`, schema?.item, depth + 1));
  }
  if (value instanceof Map) {
    const result: JsonObject = {};
    for (const [key, entry] of value) {
      const name = String(valueToJson(key, location, schema?.key, depth + 1));
      setJsonProperty(result, name, valueToJson(entry, location + '.' + name, schema?.item, depth + 1));
    }
    return result;
  }
  if (typeof value === 'object') return recordToJson(value, location, schema, depth + 1);
  throw new SyntaxError(`Parquet value at ${location} cannot be represented as JSON`);
}

export async function* readParquetRows(file: RangeFile, uri: string, options: ParquetReadOptions): AsyncGenerator<JsonObject> {
  // Reuse header and footer reads during scan setup. Data pages stay streamed.
  const cache = new Map<string, Uint8Array>();
  let readingLayout = true;
  const source: RangeFile = {
    size: file.size,
    async read(offset, length, signal) {
      signal?.throwIfAborted();
      const key = offset + ':' + length;
      const cached = cache.get(key);
      if (cached) return cached;
      const bytes = await file.read(offset, length, signal);
      if (readingLayout) cache.set(key, bytes);
      return bytes;
    },
  };
  const { metadata, tree } = await readParquetLayout(source, options.signal ? { signal: options.signal } : {});
  readingLayout = false;
  let count = 0n;
  for (const group of metadata.row_groups) {
    count += group.num_rows;
    if (group.num_rows < 0n || count > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new ConfigurationError(`Parquet file ${uri} contains an unsupported row count`);
    }
  }
  const schema = plan(tree);
  for await (const row of streamParquet(source, { ...options, rowGroupConcurrency: 1 })) {
    options.signal?.throwIfAborted();
    yield recordToJson(row, uri, schema, 0);
  }
}
