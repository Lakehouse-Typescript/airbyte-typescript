import type { AirbyteJsonSchema, JsonObject, JsonValue } from './types.js';
import { resolveSchemaReference } from './schema-path.js';

const maximumCachedChildren = 256;
const childSchemaCache = new WeakMap<JsonObject, WeakMap<JsonObject, Map<string, unknown>>>();
const patternCache = new WeakMap<JsonObject, Array<{ pattern: RegExp; schema: unknown }>>();
const containerTypeCache = new WeakMap<JsonObject, WeakMap<JsonObject, Map<string, boolean>>>();

type Child = { property: string } | { index: number };

export function projectAirbyteRecordData(data: JsonObject, schema: AirbyteJsonSchema): JsonObject {
  const projected = projectValue(data, [schema], schema);
  return isJsonObject(projected) ? projected : {};
}

class ProjectionFrame {
  readonly keys: string[] | undefined;
  readonly output: JsonObject | JsonValue[];
  readonly length: number;
  index = 0;

  constructor(readonly source: JsonObject | JsonValue[], readonly schemas: unknown[]) {
    this.keys = Array.isArray(source) ? undefined : Object.keys(source);
    this.length = this.keys?.length ?? (source as JsonValue[]).length;
    this.output = Array.isArray(source) ? new Array<JsonValue>(source.length) : {};
  }
}

function projectValue(
  value: JsonValue,
  schemas: unknown[],
  rootSchema: JsonObject,
): JsonValue | undefined {
  const initial = prepareProjection(value, schemas, rootSchema);
  if (!(initial instanceof ProjectionFrame)) return initial;
  const frames = [initial];
  const active = new WeakSet<object>([initial.source]);
  while (frames.length > 0) {
    const frame = frames[frames.length - 1]!;
    if (frame.index === frame.length) {
      active.delete(frame.source);
      frames.pop();
      continue;
    }
    const index = frame.index++;
    const key = frame.keys?.[index];
    if (Array.isArray(frame.source) && !Object.hasOwn(frame.source, index)) continue;
    const child = key === undefined ? { index } : { property: key };
    const entry = key === undefined ? (frame.source as JsonValue[])[index]!
      : (frame.source as JsonObject)[key]!;
    const projected = prepareProjection(entry, [childSchemas(frame.schemas, rootSchema, child)], rootSchema);
    const output = projected instanceof ProjectionFrame ? projected.output : projected;
    if (Array.isArray(frame.output)) {
      frame.output[index] = output ?? null;
    } else if (output !== undefined && key !== undefined) {
      Object.defineProperty(frame.output, key, { value: output, enumerable: true, configurable: true, writable: true });
    }
    if (projected instanceof ProjectionFrame) {
      if (active.has(projected.source)) throw new TypeError('Record data contains a circular reference');
      active.add(projected.source);
      frames.push(projected);
    }
  }
  return initial.output;
}

function prepareProjection(
  value: JsonValue,
  schemas: unknown[],
  rootSchema: JsonObject,
): JsonValue | ProjectionFrame | undefined {
  if (schemas.includes(false)) return undefined;
  if (schemas.every((schema) => schema === true || schema === undefined)) return value;
  const containerType = Array.isArray(value) ? 'array' : isJsonObject(value) ? 'object' : undefined;
  if (containerType !== undefined && schemas.some((schema) => !matchesContainerType(schema, rootSchema, containerType))) {
    return value;
  }
  return Array.isArray(value) || isJsonObject(value) ? new ProjectionFrame(value, schemas) : value;
}

function matchesContainerType(schema: unknown, root: JsonObject, type: 'object' | 'array'): boolean {
  if (!isJsonObject(schema)) return schema !== false;
  let bySchema = containerTypeCache.get(root);
  if (bySchema === undefined) {
    bySchema = new WeakMap();
    containerTypeCache.set(root, bySchema);
  }
  let cached = bySchema.get(schema);
  if (cached === undefined) {
    cached = new Map();
    bySchema.set(schema, cached);
  }
  const existing = cached.get(type);
  if (existing !== undefined) return existing;
  const result = matchesContainerTypeInSchema(schema, root, type, new Set());
  cached.set(type, result);
  return result;
}

function matchesContainerTypeInSchema(
  schema: unknown, root: JsonObject, type: 'object' | 'array', references: Set<string>,
): boolean {
  if (!isJsonObject(schema)) return schema !== false;
  const types = Array.isArray(schema.type) ? schema.type : schema.type === undefined ? [] : [schema.type];
  if (types.length > 0 && !types.includes(type)) return false;
  const reference = schema.$ref;
  if (typeof reference === 'string' && !references.has(reference)) {
    const next = new Set(references);
    next.add(reference);
    if (!matchesContainerTypeInSchema(resolveSchemaReference(root, reference), root, type, next)) return false;
  }
  if (Array.isArray(schema.allOf)
    && !schema.allOf.every((branch) => matchesContainerTypeInSchema(branch, root, type, references))) return false;
  for (const keyword of ['anyOf', 'oneOf'] as const) {
    const branches = schema[keyword];
    if (Array.isArray(branches)
      && !branches.some((branch) => matchesContainerTypeInSchema(branch, root, type, references))) return false;
  }
  return true;
}

function childSchemas(schemas: unknown[], root: JsonObject, child: Child): unknown {
  const sole = schemas.length === 1 && isJsonObject(schemas[0]) ? schemas[0] : undefined;
  const key = 'property' in child ? 'p:' + child.property : 'i:' + child.index;
  let cache: Map<string, unknown> | undefined;
  if (sole !== undefined) {
    let bySchema = childSchemaCache.get(root);
    if (bySchema === undefined) {
      bySchema = new WeakMap();
      childSchemaCache.set(root, bySchema);
    }
    cache = bySchema.get(sole);
    if (cache === undefined) {
      cache = new Map();
      bySchema.set(sole, cache);
    }
    if (cache.has(key)) return cache.get(key);
  }
  const result = combineSchemas(schemas.map((schema) => childSchema(schema, root, child, new Set())), 'allOf');
  if (cache !== undefined && cache.size < maximumCachedChildren) cache.set(key, result);
  return result;
}

function childSchema(schema: unknown, root: JsonObject, child: Child, references: Set<string>): unknown {
  if (typeof schema === 'boolean') return schema;
  if (!isJsonObject(schema)) return true;
  const containerType = 'property' in child ? 'object' : 'array';
  const types = Array.isArray(schema.type) ? schema.type : schema.type === undefined ? [] : [schema.type];
  if (types.length > 0 && !types.includes(containerType)) return false;

  const constraints: unknown[] = [];
  if ('property' in child) {
    let matched = false;
    if (isJsonObject(schema.properties) && Object.hasOwn(schema.properties, child.property)) {
      constraints.push(schema.properties[child.property]);
      matched = true;
    }
    for (const pattern of schemaPatterns(schema)) {
      if (pattern.pattern.test(child.property)) {
        constraints.push(pattern.schema);
        matched = true;
      }
    }
    if (!matched && schema.additionalProperties !== undefined) constraints.push(schema.additionalProperties);
  } else if (Array.isArray(schema.prefixItems)) {
    constraints.push(child.index < schema.prefixItems.length
      ? schema.prefixItems[child.index]
      : schema.items ?? true);
  } else if (Array.isArray(schema.items)) {
    constraints.push(schema.items[child.index] ?? schema.additionalItems ?? true);
  } else if (schema.items !== undefined) {
    constraints.push(schema.items);
  }

  const reference = schema.$ref;
  if (typeof reference === 'string' && !references.has(reference)) {
    const next = new Set(references);
    next.add(reference);
    constraints.push(childSchema(resolveSchemaReference(root, reference), root, child, next));
  }
  for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
    const branches = schema[keyword];
    if (Array.isArray(branches)) {
      constraints.push(combineSchemas(
        branches.map((branch) => childSchema(branch, root, child, references)),
        keyword === 'allOf' ? 'allOf' : 'anyOf',
      ));
    }
  }
  return combineSchemas(constraints, 'allOf');
}

function combineSchemas(schemas: unknown[], keyword: 'allOf' | 'anyOf'): unknown {
  const absorbing = keyword === 'allOf' ? false : true;
  const identity = !absorbing;
  if (schemas.includes(absorbing)) return absorbing;
  const remaining = schemas.filter((schema) => schema !== identity && schema !== undefined);
  if (remaining.length === 0) return identity;
  if (remaining.length === 1) return remaining[0];
  return { [keyword]: remaining };
}

function schemaPatterns(schema: JsonObject): Array<{ pattern: RegExp; schema: unknown }> {
  const cached = patternCache.get(schema);
  if (cached !== undefined) return cached;
  const patterns: Array<{ pattern: RegExp; schema: unknown }> = [];
  if (isJsonObject(schema.patternProperties)) {
    for (const [pattern, propertySchema] of Object.entries(schema.patternProperties)) {
      try {
        patterns.push({ pattern: new RegExp(pattern, 'u'), schema: propertySchema });
      } catch {
        // Ignore invalid patterns when projecting records.
      }
    }
  }
  patternCache.set(schema, patterns);
  return patterns;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
