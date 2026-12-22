import { resolveSchemaReference } from '../protocol/schema-path.js';
import { SchemaProjectionError } from '../protocol/schema-projection.js';
import type { JsonObject, JsonValue } from '../protocol/types.js';

export function declaredStreamFields(schema: JsonObject, root: JsonObject): Set<string> {
  const names = new Set<string>();
  const visited = new Set<object>();
  const visit = (node: unknown): void => {
    if (!isObject(node) || visited.has(node)) return;
    visited.add(node);
    if (isObject(node.properties)) {
      for (const [name, property] of Object.entries(node.properties)) if (property !== false) names.add(name);
    }
    if (typeof node.$ref === 'string') visit(resolveSchemaReference(root, node.$ref));
    for (const key of ['allOf', 'anyOf', 'oneOf']) {
      const branches = node[key];
      if (Array.isArray(branches)) for (const branch of branches) visit(branch);
    }
  };
  visit(schema);
  return names;
}

export function mapStreamSchema(
  schema: JsonObject,
  root: JsonObject,
  field: string,
  output: string | undefined,
  changesType: boolean,
  transformProperty: (property: JsonValue) => JsonValue,
): JsonObject {
  const rename = (name: string): string | undefined => name === field ? output : name;
  const mapNames = (names: JsonValue[]): JsonValue[] => {
    const result: JsonValue[] = [];
    for (const name of names) {
      const mapped = typeof name === 'string' ? rename(name) : name;
      if (mapped !== undefined) result.push(mapped);
    }
    return result;
  };
  const visit = (node: unknown, active: Set<object>, atRoot: boolean): JsonValue => {
    if (typeof node === 'boolean') return node;
    if (!isObject(node) || active.has(node)) throw new SchemaProjectionError('Invalid or recursive mapped schema');
    if (!atRoot && node.$id !== undefined) throw new SchemaProjectionError('Nested schema IDs cannot be mapped');
    active.add(node);
    try {
      const unsupported = ['const', 'enum', 'not', 'if', 'then', 'else', 'propertyNames', 'unevaluatedProperties',
        '$dynamicRef', '$recursiveRef', ...(output === undefined ? ['minProperties', 'maxProperties'] : [])];
      const keyword = unsupported.find((key) => node[key] !== undefined);
      if (keyword !== undefined) throw new SchemaProjectionError(`Field mapping cannot rewrite ${keyword} constraints`);
      if (changesType && isObject(node.additionalProperties)
        && !(isObject(node.properties) && Object.hasOwn(node.properties, field))) {
        throw new SchemaProjectionError('Field mapping cannot rewrite additional property constraints');
      }
      if (isObject(node.patternProperties)) {
        for (const pattern of Object.keys(node.patternProperties)) {
          try {
            const expression = new RegExp(pattern, 'u');
            if (expression.test(field) || (output !== undefined && expression.test(output))) {
              throw new SchemaProjectionError('Field mapping cannot rewrite matching property patterns');
            }
          } catch (error) {
            if (error instanceof SchemaProjectionError) throw error;
            throw new SchemaProjectionError(`Invalid schema property pattern ${pattern}`);
          }
        }
      }
      const result: JsonObject = { ...node };
      if (isObject(node.properties)) {
        const entries: Array<[string, JsonValue]> = [];
        for (const [name, property] of Object.entries(node.properties)) {
          const mapped = rename(name);
          if (mapped !== undefined) entries.push([mapped, name === field ? transformProperty(property) : property]);
        }
        result.properties = Object.fromEntries(entries);
      }
      if (Array.isArray(node.required)) result.required = mapNames(node.required);
      for (const key of ['dependentRequired', 'dependentSchemas', 'dependencies']) {
        const dependencies = node[key];
        if (!isObject(dependencies)) continue;
        const entries: Array<[string, JsonValue]> = [];
        for (const [name, dependency] of Object.entries(dependencies)) {
          const mapped = rename(name);
          if (mapped === undefined) continue;
          if (entries.some(([existing]) => existing === mapped)) {
            throw new SchemaProjectionError(`Field mapping creates a duplicate ${key} entry`);
          }
          entries.push([mapped, Array.isArray(dependency) ? mapNames(dependency) : visit(dependency, active, false)]);
        }
        result[key] = Object.fromEntries(entries);
      }
      for (const key of ['allOf', 'anyOf', 'oneOf']) {
        const branches = node[key];
        if (!Array.isArray(branches)) continue;
        if (key !== 'allOf' && (branches.length !== 2 || branches.filter(isNullSchema).length !== 1)) {
          throw new SchemaProjectionError(`Field mapping cannot rewrite ambiguous ${key} schemas`);
        }
        result[key] = branches.map((branch) => visit(branch, active, false));
      }
      if (typeof node.$ref === 'string') {
        const target = resolveSchemaReference(root, node.$ref);
        if (!isObject(target) && typeof target !== 'boolean') {
          throw new SchemaProjectionError('Field mapping could not resolve a schema reference');
        }
        const mapped = visit(target, active, false);
        delete result.$ref;
        result.allOf = [mapped, ...(Array.isArray(result.allOf) ? result.allOf : [])];
      }
      return result;
    } finally {
      active.delete(node);
    }
  };
  return visit(schema, new Set(), true) as JsonObject;
}

function isNullSchema(value: JsonValue): boolean {
  return isObject(value) && value.type === 'null'
    && Object.keys(value).every((key) => ['type', 'title', 'description', '$comment'].includes(key));
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
