import { resolveSchemaReference, schemaAllowsPath, schemaDeclaresPath } from './schema-path.js';
import type { JsonObject, JsonValue } from './types.js';
import { SchemaProjectionError } from '../error-definitions.js';


type Schema = JsonObject | boolean;

interface ProjectionContext {
  definitions: Record<string, JsonObject>;
  references: WeakSet<object>;
  unrestricted: Map<string, JsonObject>;
}

interface ReferenceRebaseState {
  count: number;
  nestedId: boolean;
  localReferences?: WeakSet<object>;
}

export { SchemaProjectionError } from '../error-definitions.js';

export function projectSelectedSchema(
  root: JsonObject, paths: readonly string[][], sourceKeys: readonly string[][] = [],
): JsonObject {
  for (const path of paths) {
    if (!isSelectableSchemaPath(root, path, sourceKeys)) {
      throw new SchemaProjectionError(`Selected field ${path.join('.')} was not found in the stream schema`);
    }
  }
  const context: ProjectionContext = { definitions: {}, references: new WeakSet(), unrestricted: new Map() };
  const projected = projectNode(root, paths, root, context);
  const hasDefinitions = Object.keys(context.definitions).length > 0;
  const result = rebaseProjectedSchema(projected, root, hasDefinitions ? context.references : undefined);
  if (hasDefinitions) {
    result.definitions = { ...(isObject(result.definitions) ? result.definitions : {}), ...context.definitions };
  }
  return result;
}

export function preserveSchemaReferences(projected: JsonObject, root: JsonObject): JsonObject {
  return rebaseProjectedSchema(projected, root);
}

function rebaseProjectedSchema(projected: JsonObject, root: JsonObject, localReferences?: WeakSet<object>): JsonObject {
  const references: ReferenceRebaseState = { count: 0, nestedId: false, ...(localReferences ? { localReferences } : {}) };
  const definitions = isObject(projected.definitions) ? projected.definitions : {};
  let name = '__airbyte_source_schema';
  for (let index = 1; Object.hasOwn(definitions, name); index++) name = `__airbyte_source_schema_${index}`;
  const prefix = `#/definitions/${name}`;
  const result = rebaseReferences(projected, prefix, references, true) as JsonObject;
  if (references.nestedId && (references.count > 0 || localReferences !== undefined)) {
    throw new SchemaProjectionError('Selected fields with nested schema IDs cannot be projected');
  }
  if (references.count === 0) return result;
  const sourceReferences = { count: 0, nestedId: false };
  const source = rebaseReferences(root, prefix, sourceReferences, true) as JsonObject;
  if (sourceReferences.nestedId) throw new SchemaProjectionError('Referenced schemas with nested IDs cannot be projected');
  delete source.$id;
  delete source.$schema;
  const rebasedDefinitions = isObject(result.definitions) ? result.definitions : {};
  result.definitions = { ...rebasedDefinitions, [name]: source };
  return result;
}

export function isSelectableSchemaPath(root: JsonObject, path: string[], sourceKeys: readonly string[][]): boolean {
  if (schemaDeclaresPath(root, path)) return true;
  return path.length > 0 && sourceKeys.some((key) => path.every((field, index) => field === key[index]))
    && schemaAllowsPath(root, path);
}

function projectUnrestricted(paths: readonly string[][], context: ProjectionContext): JsonObject {
  const key = JSON.stringify(paths);
  const cached = context.unrestricted.get(key);
  if (cached !== undefined) return cached;
  const name = `__airbyte_selected_fields_${Object.keys(context.definitions).length}`;
  const reference: JsonObject = { $ref: `#/definitions/${name}` };
  context.references.add(reference);
  context.unrestricted.set(key, reference);
  context.definitions[name] = {};

  const grouped = new Map<string, string[][]>();
  for (const path of paths) {
    const field = path[0];
    if (field === undefined) throw new SchemaProjectionError('Selected field paths cannot be empty');
    const group = grouped.get(field) ?? [];
    group.push(path.slice(1));
    grouped.set(field, group);
  }
  const properties = Object.fromEntries([...grouped].map(([field, remaining]) => [field,
    remaining.some((path) => path.length === 0) ? true : projectUnrestricted(remaining, context)]));
  // Open schemas can contain nested arrays as well as objects and scalar values.
  context.definitions[name] = { anyOf: [
    { type: 'object', properties, additionalProperties: false },
    { type: 'array', items: reference },
    { type: ['string', 'number', 'boolean', 'null'] },
  ] };
  return reference;
}

function projectNode(schema: Schema, paths: readonly string[][], root: JsonObject, context: ProjectionContext): JsonObject {
  if (schema === true || (isObject(schema) && Object.keys(schema).length === 0)) {
    return projectUnrestricted(paths, context);
  }
  const layers: JsonObject[] = [];
  collectLayers(schema, root, layers, new Set());
  if (layers.every((layer) => Object.keys(layer).every((key) => key === '$ref' || key === 'allOf'))) {
    return projectUnrestricted(paths, context);
  }
  const types = layers.flatMap((layer) => {
    const declared = Array.isArray(layer.type) ? layer.type : layer.type === undefined ? [] : [layer.type];
    return declared.length === 0 ? [] : [declared.filter((type) => type !== 'null')];
  });
  if (types.some((entry) => entry.some((type) => type !== 'object' && type !== 'array'))) {
    throw new SchemaProjectionError('Nested field selection requires an object or array schema');
  }
  const possible = ['object', 'array'].filter((type) => types.every((entry) => entry.includes(type)));
  const hasItems = layers.some((layer) => layer.items !== undefined || Array.isArray(layer.prefixItems));
  const hasProperties = layers.some((layer) => layer.properties !== undefined || layer.patternProperties !== undefined);
  const kind = types.length === 0 ? (hasItems && !hasProperties ? 'array' : 'object')
    : possible.length === 1 ? possible[0] : undefined;
  if (kind === undefined || (hasItems && hasProperties)) {
    throw new SchemaProjectionError('Selected fields require an unambiguous object or array schema');
  }
  const unsupported = [
    'const', 'enum', 'not',
    'propertyNames', 'minProperties', 'maxProperties', 'unevaluatedProperties', 'additionalItems',
    'contains', 'minContains', 'maxContains', 'unevaluatedItems',
  ];
  for (const layer of layers) {
    const keyword = unsupported.find((name) => layer[name] !== undefined);
    if (keyword !== undefined || layer.uniqueItems === true) {
      throw new SchemaProjectionError(`Selected fields cannot project ${keyword ?? 'uniqueItems'} constraints`);
    }
  }
  const result = schemaAnnotations(isObject(schema) ? schema : {});
  if (types.length > 0) result.type = acceptsNull(schema, root, new Set()) ? [kind, 'null'] : kind;
  if (kind === 'array') {
    if (layers.some((layer) => (Object.hasOwn(layer, 'if') && (layer.then !== undefined || layer.else !== undefined))
      || ['dependencies', 'dependentRequired', 'dependentSchemas'].some((key) => layer[key] !== undefined))) {
      throw new SchemaProjectionError('Selected fields cannot project conditional array constraints');
    }
    if (layers.some((layer) => Array.isArray(layer.prefixItems))) {
      if (layers.some((layer) => Array.isArray(layer.items))) {
        throw new SchemaProjectionError('Selected fields cannot combine tuple schema dialects');
      }
      const prefixLength = Math.max(...layers.map((layer) => Array.isArray(layer.prefixItems) ? layer.prefixItems.length : 0));
      const maxItems = Math.min(...layers.map((layer) => typeof layer.maxItems === 'number' ? layer.maxItems : Infinity));
      const projectItem = (index: number): Schema => {
        const constraints = layers.flatMap((layer) => {
          if (Array.isArray(layer.prefixItems) && index < layer.prefixItems.length) return [layer.prefixItems[index]!];
          return layer.items === undefined ? [] : [layer.items];
        });
        if (constraints.includes(false)) return false;
        const item = combineSchemas(constraints);
        if (item === true) return projectUnrestricted(paths, context);
        const itemLayers: JsonObject[] = [];
        collectLayers(item, root, itemLayers, new Set());
        const scalarOnly = itemLayers.some((layer) => {
          const declared = Array.isArray(layer.type) ? layer.type : layer.type === undefined ? [] : [layer.type];
          return declared.length > 0 && !declared.includes('object') && !declared.includes('array');
        });
        return scalarOnly ? item : projectNode(item, paths, root, context);
      };
      result.prefixItems = Array.from({ length: prefixLength }, (_, index) => index >= maxItems ? false : projectItem(index));
      result.items = prefixLength >= maxItems ? false : projectItem(prefixLength);
    } else {
      const items = layers.flatMap((layer) => layer.items === undefined ? [] : [layer.items]);
      if (items.length === 0 || items.some(Array.isArray)) {
        throw new SchemaProjectionError('Nested field selection requires a single array item schema');
      }
      result.items = projectNode(combineSchemas(items), paths, root, context);
    }
    for (const layer of layers) {
      if (typeof layer.minItems === 'number') result.minItems = Math.max(Number(result.minItems ?? 0), layer.minItems);
      if (typeof layer.maxItems === 'number') {
        result.maxItems = Math.min(Number(result.maxItems ?? Infinity), layer.maxItems);
      }
    }
    return result;
  }

  const grouped = new Map<string, string[][]>();
  for (const path of paths) {
    const name = path[0];
    if (name === undefined) throw new SchemaProjectionError('Selected field paths cannot be empty');
    const group = grouped.get(name) ?? [];
    group.push(path.slice(1));
    grouped.set(name, group);
  }
  for (const layer of layers) {
    if (!isObject(layer.properties)) continue;
    for (const name of Object.keys(layer.properties)) {
      if (name.startsWith('_ab_cdc_') && !grouped.has(name)) grouped.set(name, [[]]);
    }
  }
  const properties: JsonObject = {};
  for (const [name, remaining] of grouped) {
    const property = combineSchemas(selectedPropertyConstraints(layers, name));
    const selected = remaining.some((path) => path.length === 0) ? property : projectNode(property, remaining, root, context);
    Object.defineProperty(properties, name, { value: selected, enumerable: true, configurable: true, writable: true });
  }
  const required = new Set<string>();
  for (const layer of layers) {
    if (Array.isArray(layer.required)) {
      for (const name of layer.required) if (typeof name === 'string' && grouped.has(name)) required.add(name);
    }
  }
  result.properties = properties;
  result.additionalProperties = false;
  if (required.size > 0) result.required = [...required];
  const conditions: JsonObject[] = [];
  for (const layer of layers) {
    if (Object.hasOwn(layer, 'if') && (layer.then !== undefined || layer.else !== undefined)) {
      if (paths.some((path) => path.length !== 1)
        || !predicateUsesSelectedFields(layer.if, grouped, root, new Set())) {
        throw new SchemaProjectionError('Selected fields cannot project a condition on omitted or partially selected fields');
      }
      const condition: JsonObject = { if: layer.if! };
      if (layer.if !== false && layer.then !== undefined) condition.then = projectConditionBranch(layer.then, grouped, root);
      if (layer.if !== true && layer.else !== undefined) condition.else = projectConditionBranch(layer.else, grouped, root);
      conditions.push(condition);
    }
    for (const key of ['dependentSchemas', 'dependentRequired', 'dependencies'] as const) {
      const dependencies = layer[key];
      if (dependencies === undefined) continue;
      if (!isObject(dependencies) || paths.some((path) => path.length !== 1)) {
        throw new SchemaProjectionError('Selected fields cannot project partially selected dependencies');
      }
      const projected: JsonObject = {};
      for (const [trigger, dependency] of Object.entries(dependencies)) {
        if (!grouped.has(trigger)) throw new SchemaProjectionError('Selected fields cannot project a dependency on an omitted field');
        let value: JsonValue;
        if (key === 'dependentRequired' || (key === 'dependencies' && Array.isArray(dependency))) {
          if (!Array.isArray(dependency) || dependency.some((name) => typeof name !== 'string')) {
            throw new SchemaProjectionError('Selected fields cannot project an invalid dependency');
          }
          value = dependency.filter((name) => typeof name === 'string' && grouped.has(name));
        } else value = projectConditionBranch(dependency, grouped, root);
        Object.defineProperty(projected, trigger, { value, enumerable: true, configurable: true, writable: true });
      }
      conditions.push({ [key]: projected });
    }
  }
  if (conditions.length > 0) result.allOf = conditions;
  return result;
}

function selectedPropertyConstraints(layers: JsonObject[], name: string): JsonValue[] {
  const constraints: JsonValue[] = [];
  for (const layer of layers) {
    const matches: JsonValue[] = [];
    if (isObject(layer.properties) && Object.hasOwn(layer.properties, name)) matches.push(layer.properties[name]!);
    if (isObject(layer.patternProperties)) {
      for (const [pattern, property] of Object.entries(layer.patternProperties)) {
        try { if (new RegExp(pattern, 'u').test(name)) matches.push(property); }
        catch { throw new SchemaProjectionError(`Invalid schema property pattern ${pattern}`); }
      }
    }
    if (matches.length === 0 && layer.additionalProperties !== undefined) matches.push(layer.additionalProperties);
    constraints.push(...matches);
  }
  return constraints;
}

function predicateUsesSelectedFields(
  predicate: unknown, selected: Map<string, string[][]>, root: JsonObject, active: Set<object>,
): boolean {
  if (typeof predicate === 'boolean') return true;
  if (!isObject(predicate) || active.has(predicate)) return false;
  const allowed = new Set(['$ref', '$comment', 'title', 'description', 'type', 'properties', 'required',
    'allOf', 'anyOf', 'oneOf', 'not', 'default', 'examples', 'deprecated', 'readOnly', 'writeOnly']);
  if (Object.keys(predicate).some((key) => !allowed.has(key))) return false;
  active.add(predicate);
  try {
    if (typeof predicate.$ref === 'string'
      && !predicateUsesSelectedFields(resolveSchemaReference(root, predicate.$ref), selected, root, active)) return false;
    if (predicate.properties !== undefined && (!isObject(predicate.properties)
      || Object.keys(predicate.properties).some((name) => !selected.has(name)))) return false;
    if (predicate.required !== undefined && (!Array.isArray(predicate.required)
      || predicate.required.some((name) => typeof name !== 'string' || !selected.has(name)))) return false;
    for (const key of ['allOf', 'anyOf', 'oneOf'] as const) {
      const branches = predicate[key];
      if (branches !== undefined && (!Array.isArray(branches)
        || !branches.every((branch) => predicateUsesSelectedFields(branch, selected, root, active)))) return false;
    }
    return predicate.not === undefined || predicateUsesSelectedFields(predicate.not, selected, root, active);
  } finally {
    active.delete(predicate);
  }
}

function projectConditionBranch(branch: JsonValue, selected: Map<string, string[][]>, root: JsonObject): Schema {
  if (typeof branch === 'boolean') return branch;
  const layers: JsonObject[] = [];
  collectLayers(branch, root, layers, new Set());
  const allowed = new Set(['$ref', '$defs', 'definitions', '$comment', 'title', 'description',
    'default', 'examples', 'deprecated', 'readOnly', 'writeOnly', 'airbyte_type', 'type', 'properties',
    'patternProperties', 'additionalProperties', 'required', 'allOf', 'anyOf', 'oneOf']);
  let objectPossible = true;
  for (const layer of layers) {
    if (Object.keys(layer).some((key) => !allowed.has(key))) {
      throw new SchemaProjectionError('Selected fields cannot project conditional branch constraints');
    }
    const types = Array.isArray(layer.type) ? layer.type : layer.type === undefined ? [] : [layer.type];
    if (types.some((type) => type !== 'object' && type !== 'null')) {
      throw new SchemaProjectionError('Selected fields cannot project conditional non-object types');
    }
    if (types.length > 0 && !types.includes('object')) objectPossible = false;
  }
  const nullable = acceptsNull(branch, root, new Set());
  if (!objectPossible) return nullable ? { type: 'null' } : false;
  const properties: JsonObject = {};
  for (const name of selected.keys()) {
    const constraints = selectedPropertyConstraints(layers, name);
    const property = constraints.includes(false) ? false : combineSchemas(constraints);
    Object.defineProperty(properties, name, { value: property, enumerable: true, configurable: true, writable: true });
  }
  const required = new Set<string>();
  for (const layer of layers) {
    if (Array.isArray(layer.required)) {
      for (const name of layer.required) if (typeof name === 'string' && selected.has(name)) required.add(name);
    }
  }
  const typed = layers.some((layer) => layer.type !== undefined);
  return {
    ...(typed ? { type: nullable ? ['object', 'null'] : 'object' } : !nullable ? { not: { type: 'null' } } : {}),
    properties,
    ...(required.size === 0 ? {} : { required: [...required] }),
  };
}

function collectLayers(schema: unknown, root: JsonObject, layers: JsonObject[], active: Set<object>): void {
  if (schema === true) return;
  if (!isObject(schema)) throw new SchemaProjectionError('Selected fields have an invalid or closed schema');
  if (active.has(schema)) throw new SchemaProjectionError('Selected fields contain a recursive schema at the same path');
  active.add(schema);
  try {
    layers.push(schema);
    if (typeof schema.$ref === 'string') collectLayers(resolveSchemaReference(root, schema.$ref), root, layers, active);
    if (Array.isArray(schema.allOf)) {
      for (const branch of schema.allOf) collectLayers(branch, root, layers, active);
    }
    for (const keyword of ['anyOf', 'oneOf'] as const) {
      const branches = schema[keyword];
      if (!Array.isArray(branches)) continue;
      const nonNull = branches.filter((branch) => !isNullSchema(branch));
      if (branches.length !== 2 || nonNull.length !== 1) {
        throw new SchemaProjectionError(`Selected fields cannot project ambiguous ${keyword} schemas`);
      }
      collectLayers(nonNull[0], root, layers, active);
    }
  } finally {
    active.delete(schema);
  }
}

function isNullSchema(schema: JsonValue): boolean {
  return isObject(schema) && schema.type === 'null'
    && Object.keys(schema).every((key) => ['type', 'title', 'description', '$comment'].includes(key));
}

function acceptsNull(schema: unknown, root: JsonObject, active: Set<object>): boolean {
  if (schema === true) return true;
  if (!isObject(schema) || active.has(schema)) return false;
  active.add(schema);
  try {
    if (schema.type !== undefined && schema.type !== 'null'
      && !(Array.isArray(schema.type) && schema.type.includes('null'))) return false;
    if (typeof schema.$ref === 'string' && !acceptsNull(resolveSchemaReference(root, schema.$ref), root, active)) return false;
    if (Array.isArray(schema.allOf) && !schema.allOf.every((branch) => acceptsNull(branch, root, active))) return false;
    if (Array.isArray(schema.anyOf) && !schema.anyOf.some((branch) => acceptsNull(branch, root, active))) return false;
    if (Array.isArray(schema.oneOf)
      && schema.oneOf.filter((branch) => acceptsNull(branch, root, active)).length !== 1) return false;
    return true;
  } finally {
    active.delete(schema);
  }
}

function combineSchemas(values: JsonValue[]): Schema {
  if (values.includes(false)) throw new SchemaProjectionError('A selected field is excluded by the stream schema');
  const schemas = [...new Set(values.filter((value) => value !== true))];
  if (schemas.length === 0) return true;
  if (!schemas.every(isObject)) throw new SchemaProjectionError('A selected field has an invalid schema');
  if (schemas.length === 1) return schemas[0]!;
  const typed = schemas.find((schema) => schema.type !== undefined);
  return { ...(typed?.type === undefined ? {} : { type: typed.type }), allOf: schemas };
}

function schemaAnnotations(schema: JsonObject): JsonObject {
  const result: JsonObject = {};
  for (const key of ['$schema', '$id', '$comment', 'title', 'description', 'default', 'examples', 'deprecated',
    'readOnly', 'writeOnly', 'airbyte_type']) {
    if (schema[key] !== undefined) result[key] = schema[key];
  }
  return result;
}

function rebaseReferences(
  schema: Schema, prefix: string, state: ReferenceRebaseState, root: boolean,
): Schema {
  if (!isObject(schema)) return schema;
  if (state.localReferences?.has(schema)) return schema;
  if (!root && schema.$id !== undefined) state.nestedId = true;
  const result: JsonObject = { ...schema };
  if (typeof schema.$ref === 'string' && schema.$ref.startsWith('#')) {
    let fragment: string;
    try { fragment = decodeURIComponent(schema.$ref.slice(1)); }
    catch { throw new SchemaProjectionError('Invalid local schema reference'); }
    if (fragment !== '' && !fragment.startsWith('/')) {
      throw new SchemaProjectionError('Named schema anchors cannot be projected');
    }
    result.$ref = prefix + fragment.split('/').map((segment) => encodeURIComponent(segment).replaceAll('%24', '$')).join('/');
    state.count++;
  }
  for (const key of ['properties', 'patternProperties', 'definitions', '$defs', 'dependentSchemas', 'dependencies']) {
    const entries = schema[key];
    if (!isObject(entries)) continue;
    result[key] = Object.fromEntries(Object.entries(entries).map(([name, value]) => [name,
      isObject(value) || typeof value === 'boolean' ? rebaseReferences(value, prefix, state, false) : value]));
  }
  for (const key of ['allOf', 'anyOf', 'oneOf', 'prefixItems', 'items']) {
    const entries = schema[key];
    if (Array.isArray(entries)) {
      result[key] = entries.map((value) => isObject(value) || typeof value === 'boolean'
        ? rebaseReferences(value, prefix, state, false) : value);
    }
  }
  for (const key of ['items', 'additionalItems', 'additionalProperties', 'unevaluatedProperties', 'propertyNames',
    'contains', 'not', 'if', 'then', 'else', 'unevaluatedItems', 'contentSchema']) {
    const value = schema[key];
    if (isObject(value) || typeof value === 'boolean') result[key] = rebaseReferences(value, prefix, state, false);
  }
  return result;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
