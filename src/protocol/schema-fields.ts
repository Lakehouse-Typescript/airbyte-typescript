import { resolveSchemaReference, schemaAllowsPath, schemaConditionalBranches, schemaIfBranches, schemaPathSchemas } from './schema-path.js';
import { schemaValidationSignature } from './schema-validation.js';
import type { JsonObject } from './types.js';

interface FieldTypes {
  path: string[];
  types: Set<string>;
  hasTypes: boolean;
  formats: Set<string>;
  schemas: Set<unknown>;
}

export interface SchemaField {
  path: string[];
  typeSignature: string;
  validationSignature: string;
}

export function schemaTypeNames(schema: unknown, root: JsonObject): string[] | undefined {
  const types = schemaTypes(schema, root, new Set());
  if (types === undefined) return undefined;
  if (types.has('number')) types.delete('integer');
  return [...types].sort();
}

export function schemaFieldTypeSignature(root: JsonObject, path: readonly string[]): string | undefined {
  const schemas = schemaPathSchemas(root, path);
  if (schemas.length === 0) return undefined;
  const field = newFieldTypes([...path]);
  for (const schema of schemas) addFieldSchema(field, schema, root);
  return formatFieldTypes(field);
}

export function schemaRequiresPath(root: JsonObject, path: readonly string[]): boolean {
  if (path.length === 0) return false;
  if (path.length > 1 && hasAlternatives(root, root, new Set())) return false;
  for (let index = 0; index < path.length; index++) {
    const field = path[index]!;
    if (index === 0) {
      if (!requiresProperty(root, field, root, new Set())) return false;
      continue;
    }
    const parents = schemaPathSchemas(root, path.slice(0, index), false);
    if (parents.length === 0 || !parents.every((parent) => {
      const types = schemaTypeNames(parent, root);
      return types?.length === 1 && types[0] === 'object' && !hasAlternatives(parent, root, new Set())
        && requiresProperty(parent, field, root, new Set());
    })) return false;
  }
  return true;
}

function hasAlternatives(schema: unknown, root: JsonObject, visited: Set<object>): boolean {
  if (!isObject(schema) || visited.has(schema)) return false;
  visited.add(schema);
  if (Array.isArray(schema.anyOf) || Array.isArray(schema.oneOf)) return true;
  if (typeof schema.$ref === 'string' && hasAlternatives(resolveSchemaReference(root, schema.$ref), root, visited)) {
    return true;
  }
  return Array.isArray(schema.allOf) && schema.allOf.some((branch) => hasAlternatives(branch, root, visited));
}

function requiresProperty(schema: unknown, field: string, root: JsonObject, active: Set<object>): boolean {
  if (schema === false) return true;
  if (!isObject(schema) || active.has(schema)) return false;
  active.add(schema);
  try {
    if (Array.isArray(schema.required) && schema.required.includes(field)) return true;
    if (typeof schema.$ref === 'string'
      && requiresProperty(resolveSchemaReference(root, schema.$ref), field, root, active)) return true;
    if (Array.isArray(schema.allOf)
      && schema.allOf.some((branch) => requiresProperty(branch, field, root, active))) return true;
    for (const key of ['anyOf', 'oneOf'] as const) {
      const branches = schema[key];
      if (Array.isArray(branches) && branches.length > 0
        && branches.every((branch) => requiresProperty(branch, field, root, active))) return true;
    }
    if (Object.hasOwn(schema, 'if')) {
      if (schema.if === true) return requiresProperty(schema.then, field, root, active);
      if (schema.if === false) return requiresProperty(schema.else, field, root, active);
      if (requiresProperty(schema.then, field, root, active)
        && requiresProperty(schema.else, field, root, active)) return true;
    }
    return false;
  } finally {
    active.delete(schema);
  }
}

export function schemaFields(root: JsonObject): Map<string, SchemaField> {
  const fields = new Map<string, FieldTypes>();
  const active = new Set<object>();
  const visited = new WeakMap<object, Set<string>>();

  const walk = (schema: unknown, path: string[]): void => {
    if (!isObject(schema) || active.has(schema)) return;
    const pathKey = JSON.stringify(path);
    let paths = visited.get(schema);
    if (paths?.has(pathKey)) return;
    if (paths === undefined) {
      paths = new Set();
      visited.set(schema, paths);
    }
    paths.add(pathKey);
    active.add(schema);
    try {
      if (isObject(schema.properties)) {
        for (const [name, property] of Object.entries(schema.properties)) {
          if (property === false) continue;
          const fieldPath = [...path, name];
          const key = JSON.stringify(fieldPath);
          let field = fields.get(key);
          if (!field) {
            field = newFieldTypes(fieldPath);
            fields.set(key, field);
          }
          addFieldSchema(field, property, root);
          walk(property, fieldPath);
        }
      }
      if (typeof schema.$ref === 'string') walk(resolveSchemaReference(root, schema.$ref), path);
      for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
        if (Array.isArray(schema[keyword])) {
          for (const branch of schema[keyword]) walk(branch, path);
        }
      }
      for (const branch of schemaConditionalBranches(schema)) walk(branch, path);
      if (Array.isArray(schema.prefixItems)) {
        for (const item of schema.prefixItems) walk(item, path);
      }
      if (Array.isArray(schema.items)) {
        for (const item of schema.items) walk(item, path);
        walk(schema.additionalItems, path);
      } else {
        walk(schema.items, path);
      }
    } finally {
      active.delete(schema);
    }
  };

  walk(root, []);
  return new Map([...fields].filter(([, field]) => schemaAllowsPath(root, field.path)).map(([key, field]) => [key, {
    path: field.path,
    typeSignature: formatFieldTypes(field),
    validationSignature: [...field.schemas].map((schema) => schemaValidationSignature(schema, root, true)).sort().join('\n'),
  }]));
}

function newFieldTypes(path: string[]): FieldTypes {
  return { path, types: new Set(), hasTypes: false, formats: new Set(), schemas: new Set() };
}

function addFieldSchema(field: FieldTypes, schema: unknown, root: JsonObject): void {
  field.schemas.add(schema);
  const types = schemaTypes(schema, root, new Set());
  if (types !== undefined) {
    field.hasTypes = true;
    for (const type of types) field.types.add(type);
  }
  collectFormats(schema, root, field, new Set());
}

function collectFormats(schema: unknown, root: JsonObject, field: FieldTypes, seen: Set<object>): void {
  if (!isObject(schema) || seen.has(schema)) return;
  seen.add(schema);
  try {
    if (typeof schema.format === 'string') field.formats.add(schema.format);
    if (typeof schema.$ref === 'string') collectFormats(resolveSchemaReference(root, schema.$ref), root, field, seen);
    for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
      if (Array.isArray(schema[keyword])) {
        for (const branch of schema[keyword]) collectFormats(branch, root, field, seen);
      }
    }
    for (const branch of schemaIfBranches(schema)) collectFormats(branch, root, field, seen);
  } finally {
    seen.delete(schema);
  }
}

function formatFieldTypes(field: FieldTypes): string {
  return JSON.stringify([field.hasTypes ? [...field.types].sort() : null, [...field.formats].sort()]);
}

function schemaTypes(schema: unknown, root: JsonObject, seen: Set<object>): Set<string> | undefined {
  if (schema === false) return new Set();
  if (!isObject(schema) || seen.has(schema)) return undefined;
  seen.add(schema);
  try {
    const declared = Array.isArray(schema.type) ? schema.type : [schema.type];
    let types: Set<string> | undefined;
    if (declared.some((type) => typeof type === 'string')) {
      types = new Set();
      for (const type of declared) {
        if (typeof type !== 'string') continue;
        if (type === 'number') {
          types.add('integer');
          types.add('number');
        } else types.add(type);
      }
    }
    if (typeof schema.$ref === 'string') {
      types = intersectTypes(types, schemaTypes(resolveSchemaReference(root, schema.$ref), root, seen));
    }
    if (Array.isArray(schema.allOf)) {
      for (const branch of schema.allOf) types = intersectTypes(types, schemaTypes(branch, root, seen));
    }
    for (const keyword of ['anyOf', 'oneOf'] as const) {
      const branches = schema[keyword];
      if (!Array.isArray(branches)) continue;
      const alternatives = branches.map((branch) => schemaTypes(branch, root, seen));
      const union = alternatives.some((entry) => entry === undefined)
        ? undefined : new Set(alternatives.flatMap((entry) => entry === undefined ? [] : [...entry]));
      types = intersectTypes(types, union);
    }
    const conditional = schemaIfBranches(schema);
    if (conditional.length > 0) {
      const alternatives = conditional.map((branch) => schemaTypes(branch, root, seen));
      const union = alternatives.some((entry) => entry === undefined)
        ? undefined : new Set(alternatives.flatMap((entry) => entry === undefined ? [] : [...entry]));
      types = intersectTypes(types, union);
    }
    return types;
  } finally {
    seen.delete(schema);
  }
}

function intersectTypes(left: Set<string> | undefined, right: Set<string> | undefined): Set<string> | undefined {
  if (left === undefined) return right;
  if (right === undefined) return left;
  return new Set([...left].filter((type) => right.has(type)));
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
