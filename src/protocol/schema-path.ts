import type { JsonObject } from './types.js';

export function schemaDeclaresPath(root: JsonObject, path: readonly string[]): boolean {
  return schemaPathSchemas(root, path).length > 0 && schemaAllowsPath(root, path);
}

/** Return declared root properties in their first declared order. */
export function schemaPropertyNames(root: JsonObject): string[] {
  const names = new Set<string>();
  const visited = new Set<object>();
  const visit = (schema: unknown): void => {
    if (!isObject(schema) || visited.has(schema)) return;
    visited.add(schema);
    if (isObject(schema.properties)) {
      for (const [name, property] of Object.entries(schema.properties)) {
        if (property !== false) names.add(name);
      }
    }
    if (typeof schema.$ref === 'string') visit(resolveSchemaReference(root, schema.$ref));
    for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
      const branches = schema[keyword];
      if (Array.isArray(branches)) for (const branch of branches) visit(branch);
    }
    for (const branch of schemaConditionalBranches(schema)) visit(branch);
  };
  visit(root);
  return [...names].filter((name) => schemaAllowsPath(root, [name]));
}

export function schemaAllowsPath(root: JsonObject, path: readonly string[]): boolean {
  if (path.length === 0) return false;
  const visiting = new Map<object, Set<number>>();
  const allows = (schema: unknown, index: number): boolean => {
    if (schema === false) return false;
    if (schema === true || schema === undefined) return true;
    if (!isObject(schema)) return false;
    let indexes = visiting.get(schema);
    if (indexes?.has(index)) return true;
    if (indexes === undefined) {
      indexes = new Set();
      visiting.set(schema, indexes);
    }
    indexes.add(index);
    try {
      if (typeof schema.$ref === 'string') {
        const target = resolveSchemaReference(root, schema.$ref);
        if (target === undefined || !allows(target, index)) return false;
      }
      if (Array.isArray(schema.allOf) && !schema.allOf.every((branch) => allows(branch, index))) return false;
      for (const keyword of ['anyOf', 'oneOf'] as const) {
        const branches = schema[keyword];
        if (Array.isArray(branches) && !branches.some((branch) => allows(branch, index))) return false;
      }
      const conditional = schemaIfBranches(schema);
      if (conditional.length > 0 && !conditional.some((branch) => allows(branch, index))) return false;
      if (index === path.length) return true;

      const types = Array.isArray(schema.type) ? schema.type : [schema.type];
      const untyped = !types.some((type) => typeof type === 'string');
      const field = path[index]!;
      if (untyped || types.includes('object')) {
        const matching: unknown[] = [];
        let dependenciesAllow = true;
        for (const key of ['dependentSchemas', 'dependencies'] as const) {
          const dependencies = schema[key];
          if (isObject(dependencies) && Object.hasOwn(dependencies, field)) {
            const dependency = dependencies[field];
            if (!Array.isArray(dependency) && !allows(dependency, index)) dependenciesAllow = false;
          }
        }
        if (isObject(schema.properties) && Object.hasOwn(schema.properties, field)) {
          matching.push(schema.properties[field]);
        }
        if (isObject(schema.patternProperties)) {
          for (const [pattern, property] of Object.entries(schema.patternProperties)) {
            try { if (new RegExp(pattern, 'u').test(field)) matching.push(property); } catch { continue; }
          }
        }
        if (matching.length === 0) matching.push(schema.additionalProperties ?? true);
        if (dependenciesAllow && matching.every((property) => allows(property, index + 1))) return true;
      }
      if (index > 0 && (types.includes('array') || (untyped
        && (schema.items !== undefined || schema.prefixItems !== undefined)))) {
        if (Array.isArray(schema.prefixItems) && schema.prefixItems.some((item) => allows(item, index))) return true;
        const items = schema.items;
        if (Array.isArray(items)) {
          return items.some((item) => allows(item, index)) || allows(schema.additionalItems, index);
        }
        return allows(items, index);
      }
      return false;
    } finally {
      indexes.delete(index);
      if (indexes.size === 0) visiting.delete(schema);
    }
  };
  return allows(root, 0);
}

export function schemaPathSchemas(root: JsonObject, path: readonly string[], includeConditional = true): unknown[] {
  if (path.length === 0) return [];
  const found: unknown[] = [];
  const visiting = new Map<object, Set<number>>();

  const visit = (schema: unknown, index: number): void => {
    if (index === path.length) {
      if (schema === true || isObject(schema)) found.push(schema);
      return;
    }
    if (!isObject(schema)) return;
    let indexes = visiting.get(schema);
    if (indexes?.has(index)) return;
    if (indexes === undefined) {
      indexes = new Set();
      visiting.set(schema, indexes);
    }
    indexes.add(index);
    try {
      const field = path[index]!;
      if (isObject(schema.properties) && Object.hasOwn(schema.properties, field)) {
        visit(schema.properties[field], index + 1);
      }

      if (isObject(schema.patternProperties)) {
        for (const [pattern, property] of Object.entries(schema.patternProperties)) {
          let matches = false;
          try { matches = new RegExp(pattern, 'u').test(field); } catch { continue; }
          if (matches) visit(property, index + 1);
        }
      }

      if (typeof schema.$ref === 'string') {
        const target = resolveSchemaReference(root, schema.$ref);
        if (target !== undefined) visit(target, index);
      }
      for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
        const branches = schema[keyword];
        if (Array.isArray(branches)) for (const branch of branches) visit(branch, index);
      }
      if (includeConditional) for (const branch of schemaConditionalBranches(schema)) visit(branch, index);

      if (Array.isArray(schema.prefixItems)) {
        for (const item of schema.prefixItems) visit(item, index);
      }
      const items = schema.items;
      if (Array.isArray(items)) {
        for (const item of items) visit(item, index);
        if (schema.additionalItems !== undefined) visit(schema.additionalItems, index);
      } else if (items !== undefined) visit(items, index);
    } finally {
      indexes.delete(index);
      if (indexes.size === 0) visiting.delete(schema);
    }
  };

  visit(root, 0);
  return found;
}

/** Return subschemas that can apply to the same instance. */
export function schemaConditionalBranches(schema: Record<string, unknown>): unknown[] {
  const branches = schemaIfBranches(schema).filter((branch) => branch !== true);
  for (const key of ['dependentSchemas', 'dependencies'] as const) {
    const dependencies = schema[key];
    if (!isObject(dependencies)) continue;
    for (const branch of Object.values(dependencies)) {
      if (typeof branch === 'boolean' || isObject(branch)) branches.push(branch);
    }
  }
  return branches;
}

/** Missing conditional branches impose no constraints. */
export function schemaIfBranches(schema: Record<string, unknown>): unknown[] {
  if (!Object.hasOwn(schema, 'if')) return [];
  const then = schema.then === undefined ? true : schema.then;
  const otherwise = schema.else === undefined ? true : schema.else;
  if (schema.if === true) return [then];
  if (schema.if === false) return [otherwise];
  return [then, otherwise];
}

export function resolveSchemaReference(root: unknown, reference: string): unknown {
  if (!reference.startsWith('#')) return undefined;
  let pointer: string;
  try { pointer = decodeURIComponent(reference.slice(1)); } catch { return undefined; }
  if (pointer === '') return root;
  if (!pointer.startsWith('/')) return undefined;
  let current: unknown = root;
  for (const segment of pointer.slice(1).split('/')) {
    if (/~(?:[^01]|$)/u.test(segment)) return undefined;
    const key = segment.replaceAll('~1', '/').replaceAll('~0', '~');
    if (Array.isArray(current) && !/^(?:0|[1-9]\d*)$/u.test(key)) return undefined;
    if ((!isObject(current) && !Array.isArray(current)) || !Object.hasOwn(current, key)) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return current;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
