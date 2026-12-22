import { resolveSchemaReference } from './schema-path.js';
import type { JsonObject } from './types.js';

const valueKeywords = [
  '$schema', '$id', '$anchor', '$dynamicRef', 'type', 'const', 'enum', 'required', 'dependentRequired',
  'minimum', 'exclusiveMinimum', 'maximum', 'exclusiveMaximum', 'multipleOf',
  'minLength', 'maxLength', 'pattern', 'format', 'contentEncoding', 'contentMediaType', 'airbyte_type', 'nullable',
  'minItems', 'maxItems', 'uniqueItems', 'minContains', 'maxContains', 'minProperties', 'maxProperties',
];
const schemaKeywords = [
  'items', 'additionalItems', 'additionalProperties', 'unevaluatedProperties', 'propertyNames', 'contains',
  'unevaluatedItems', 'not', 'if', 'then', 'else', 'contentSchema',
];

export function schemaValidationSignature(schema: unknown, root: JsonObject, omitRootProperties = false): string {
  return JSON.stringify(normalizeSchema(schema, root, omitRootProperties, new Set()));
}

function normalizeSchema(schema: unknown, root: JsonObject, omitProperties: boolean, active: Set<object>): unknown {
  if (!isObject(schema)) return schema;
  if (active.has(schema)) return { $recursive: true };
  active.add(schema);
  try {
    const entries: Array<[string, unknown]> = [];
    for (const key of valueKeywords) {
      if (schema[key] === undefined) continue;
      const value = schema[key];
      if (key === 'type' && typeof value === 'string') {
        entries.push([key, [value]]);
      } else if ((key === 'type' || key === 'enum' || key === 'required') && Array.isArray(value)) {
        entries.push([key, value.map(canonicalValue).sort(compareValues)]);
      } else if (key === 'dependentRequired' && isObject(value)) {
        entries.push([key, Object.fromEntries(Object.entries(value).sort(([a], [b]) => compareStrings(a, b))
          .map(([name, fields]) => [name, Array.isArray(fields) ? fields.map(canonicalValue).sort(compareValues) : fields]))]);
      } else entries.push([key, canonicalValue(value)]);
    }
    for (const key of ['properties', 'patternProperties', 'dependentSchemas', 'dependencies']) {
      const value = schema[key];
      if (!isObject(value) || (key === 'properties' && omitProperties)) continue;
      const normalized = Object.entries(value).sort(([a], [b]) => compareStrings(a, b)).map(([name, child]) => {
        const result = key === 'dependencies' && Array.isArray(child)
          ? child.map(canonicalValue).sort(compareValues) : normalizeSchema(child, root, false, active);
        return [name, result];
      });
      entries.push([key, Object.fromEntries(normalized)]);
    }
    for (const key of schemaKeywords) {
      const value = schema[key];
      if (value === undefined) continue;
      const normalized = Array.isArray(value)
        ? value.map((child) => normalizeSchema(child, root, key === 'items' && omitProperties, active))
        : normalizeSchema(value, root, key === 'items' && omitProperties, active);
      entries.push([key, normalized]);
    }
    for (const key of ['allOf', 'anyOf', 'oneOf', 'prefixItems']) {
      const branches = schema[key];
      if (!Array.isArray(branches)) continue;
      const normalized = branches.map((branch) => normalizeSchema(branch, root, key === 'prefixItems' ? false : omitProperties, active));
      if (key !== 'prefixItems') normalized.sort(compareValues);
      entries.push([key, normalized]);
    }
    if (typeof schema.$ref === 'string') {
      const target = resolveSchemaReference(root, schema.$ref);
      const reference = target === undefined ? schema.$ref : normalizeSchema(target, root, omitProperties, active);
      if (entries.length === 0) return reference;
      entries.push(['$ref', reference]);
    }
    return Object.fromEntries(entries.sort(([a], [b]) => compareStrings(a, b)));
  } finally {
    active.delete(schema);
  }
}

function canonicalValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalValue);
  if (!isObject(value)) return value;
  return Object.fromEntries(Object.entries(value).sort(([a], [b]) => compareStrings(a, b))
    .map(([key, child]) => [key, canonicalValue(child)]));
}

function compareValues(left: unknown, right: unknown): number {
  return compareStrings(JSON.stringify(left) ?? '', JSON.stringify(right) ?? '');
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
