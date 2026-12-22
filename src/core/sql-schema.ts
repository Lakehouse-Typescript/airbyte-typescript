import { resolveSchemaReference, schemaConditionalBranches, schemaIfBranches } from '../protocol/schema-path.js';
import { schemaTypeNames } from '../protocol/schema-fields.js';
import type { JsonObject, JsonValue } from '../protocol/types.js';
import { ConfigurationError } from './errors.js';

const fieldAnnotations = [
  'format', 'contentEncoding', 'airbyte_type', 'x-bigquery-type', 'x-bigquery-range-element-type',
] as const;

export function destinationSchemaProperties(schema: JsonObject, root: JsonObject = schema): Record<string, JsonObject> {
  const alternatives = objectUnionBranches(schema, root);
  if (alternatives !== undefined) {
    const flatten = (branch: JsonObject): JsonObject[] => {
      const nested = objectUnionBranches(branch, root);
      return nested === undefined ? [branch] : nested.flatMap(flatten);
    };
    const branches = alternatives.flatMap(flatten).map((branch) => ({
      fields: destinationSchemaProperties(branch, root), layers: objectLayers(branch, root),
    }));
    const names = new Set(branches.flatMap((branch) => Object.keys(branch.fields)));
    const properties: Record<string, JsonObject> = Object.create(null) as Record<string, JsonObject>;
    for (const name of names) {
      const variants: JsonObject[] = [];
      for (const branch of branches) {
        if (Object.hasOwn(branch.fields, name)) {
          variants.push(branch.fields[name]!);
          continue;
        }
        const constraints = propertyConstraints(branch.layers, name);
        if (constraints.length === 0 || constraints.every((value) => value === true) || constraints.includes(false)) continue;
        const field = intersectConstraints(constraints);
        if (schemaTypeNames(field, root)?.length !== 0) variants.push(destinationFieldSchema(field, root, name));
      }
      properties[name] = conditionalFieldSchema(variants, root, name);
    }
    return properties;
  }
  const layers = objectLayers(schema, root);
  const names = new Set<string>();
  for (const layer of layers) {
    if (isObject(layer.properties)) for (const name of Object.keys(layer.properties)) names.add(name);
  }
  const properties: Record<string, JsonObject> = Object.create(null) as Record<string, JsonObject>;
  for (const name of names) {
    const constraints = propertyConstraints(layers, name);
    if (constraints.includes(false)) throw new ConfigurationError(`Schema column ${name} is excluded by its schema`);
    properties[name] = destinationFieldSchema(intersectConstraints(constraints), root, name);
  }

  const contexts: Array<{ layers: JsonObject[]; chain: JsonObject[]; names: Set<string> }> = [];
  const conditionalNames = new Set<string>();
  const collect = (current: JsonObject[], ancestors: JsonObject[], active: Set<object>): void => {
    for (const layer of current) {
      for (const branch of schemaConditionalBranches(layer)) {
        if (typeof branch === 'boolean') continue;
        if (!isObject(branch)) throw new ConfigurationError('Invalid SQL conditional schema');
        const branchLayers = objectLayers(branch, root);
        if (branchLayers.some((entry) => active.has(entry))) {
          throw new ConfigurationError('Recursive SQL conditional schema');
        }
        const chain = [...ancestors, ...branchLayers];
        const branchNames = new Set(branchLayers.flatMap((entry) => isObject(entry.properties) ? Object.keys(entry.properties) : []));
        contexts.push({ layers: branchLayers, chain, names: branchNames });
        for (const name of branchNames) conditionalNames.add(name);
        const next = new Set(active);
        for (const entry of branchLayers) next.add(entry);
        collect(branchLayers, chain, next);
      }
    }
  };
  collect(layers, layers, new Set(layers));
  if (contexts.length > 0) for (const name of names) conditionalNames.add(name);
  for (const name of conditionalNames) {
    const base = properties[name];
    const variants: JsonObject[] = base === undefined ? [] : [base];
    for (const context of contexts) {
      if (!context.names.has(name)) {
        const constraints = propertyConstraints(context.layers, name);
        if (constraints.length === 0 || constraints.every((value) => value === true)) continue;
      }
      const constraints = propertyConstraints(context.chain, name);
      if (constraints.includes(false)) continue;
      const field = intersectConstraints(constraints);
      if (schemaTypeNames(field, root)?.length === 0) continue;
      variants.push(destinationFieldSchema(field, root, name));
    }
    if (base !== undefined && variants.length === 1) continue;
    if (variants.length > 0) properties[name] = conditionalFieldSchema(variants, root, name);
  }
  return properties;
}

function objectUnionBranches(schema: JsonObject, root: JsonObject): JsonObject[] | undefined {
  if (!Array.isArray(schema.anyOf) || !Object.keys(schema).every((key) => (
    key === 'type' || key === 'anyOf' || key === 'x-bigquery-json-envelope' || fieldAnnotations.some((name) => name === key)
  ))) return undefined;
  const branches: JsonObject[] = [];
  for (const branch of schema.anyOf) {
    if (branch === false) continue;
    if (!isObject(branch)) return undefined;
    const types = schemaTypeNames(branch, root);
    if (types?.length === 1 && types[0] === 'null') continue;
    if (types === undefined || !types.includes('object') || types.some((type) => type !== 'object' && type !== 'null')) return undefined;
    branches.push(branch);
  }
  return branches.length > 0 ? branches : undefined;
}

function propertyConstraints(layers: JsonObject[], name: string): JsonValue[] {
  const constraints: JsonValue[] = [];
  for (const layer of layers) {
    const matches: JsonValue[] = [];
    if (isObject(layer.properties) && Object.hasOwn(layer.properties, name)) matches.push(layer.properties[name]!);
    if (isObject(layer.patternProperties)) {
      for (const [pattern, property] of Object.entries(layer.patternProperties)) {
        try { if (new RegExp(pattern, 'u').test(name)) matches.push(property); }
        catch { throw new ConfigurationError(`Invalid schema property pattern ${pattern}`); }
      }
    }
    if (matches.length === 0 && layer.additionalProperties !== undefined) matches.push(layer.additionalProperties);
    constraints.push(...matches);
  }
  return constraints;
}

function intersectConstraints(constraints: JsonValue[]): JsonValue {
  const schemas = constraints.filter((value) => value !== true);
  return schemas.length === 0 ? {} : schemas.length === 1 ? schemas[0]! : { allOf: schemas };
}

function conditionalFieldSchema(variants: JsonObject[], root: JsonObject, name: string): JsonObject {
  const types = schemaTypeNames({ anyOf: variants }, root);
  if (types === undefined || types.length === 0 || types.filter((type) => type !== 'null').length > 1) {
    throw new ConfigurationError(`Schema column ${name} has an ambiguous type`);
  }
  if (variants.length === 1) return variants[0]!;
  const nonNull = variants.filter((variant) => schemaTypeNames(variant, root)?.some((type) => type !== 'null'));
  const result: JsonObject = { type: types.length === 1 ? types[0]! : types };
  for (const key of [...fieldAnnotations, 'x-bigquery-json-envelope']) {
    const values = new Set(nonNull.map((variant) => variant[key]));
    const defined = [...values].filter((value) => value !== undefined);
    if (defined.length > 1) throw new ConfigurationError(`Schema column ${name} has conflicting ${key} values`);
    if (values.size === 1 && defined[0] !== undefined) result[key] = defined[0];
  }
  if (types.includes('object') || types.includes('array')) {
    const signatures = new Set(nonNull.map((variant) => JSON.stringify(variant)));
    const annotationsMatch = nonNull.every((variant) => [...fieldAnnotations, 'x-bigquery-json-envelope']
      .every((key) => variant[key] === result[key]));
    if (!annotationsMatch || (types.includes('array') && signatures.size !== 1)) {
      throw new ConfigurationError(`Schema column ${name} has an ambiguous type`);
    }
    if (signatures.size !== 1) return { ...result, anyOf: variants };
    return { ...nonNull[0]!, ...result };
  }
  const lengths = nonNull.map((variant) => variant.maxLength);
  if (lengths.length > 0 && lengths.every((length): length is number => typeof length === 'number')) {
    result.maxLength = Math.max(...lengths);
  }
  return result;
}

export function destinationRequiredFields(schema: JsonObject, root: JsonObject = schema): Set<string> {
  const alternatives = objectUnionBranches(schema, root);
  if (alternatives !== undefined) {
    const required = alternatives.map((branch) => destinationRequiredFields(branch, root));
    return new Set([...required[0]!].filter((name) => required.every((fields) => fields.has(name))));
  }
  const required = new Set<string>();
  for (const layer of objectLayers(schema, root)) {
    if (Array.isArray(layer.required)) {
      for (const name of layer.required) if (typeof name === 'string') required.add(name);
    }
  }
  return required;
}

export function destinationFieldSchema(schema: JsonValue, root: JsonObject, name: string): JsonObject {
  if (schema === true) return {};
  if (!isObject(schema)) throw new ConfigurationError(`Schema column ${name} has an invalid schema`);
  const types = schemaTypeNames(schema, root);
  const composed = ['$ref', 'allOf', 'anyOf', 'oneOf'].some((key) => schema[key] !== undefined)
    || (Object.hasOwn(schema, 'if') && (schema.then !== undefined || schema.else !== undefined));
  if (types?.length === 0 || (composed && (types?.filter((type) => type !== 'null').length ?? 0) > 1)) {
    throw new ConfigurationError(`Schema column ${name} has an ambiguous type`);
  }
  const layers = fieldLayers(schema, root, new Set(), name);
  if (types === undefined && (layers.length > 1 || composed)) {
    throw new ConfigurationError(`Schema column ${name} has no unambiguous type`);
  }
  const result: JsonObject = { ...schema };
  if (types !== undefined && types.filter((type) => type !== 'null').length <= 1) {
    result.type = types.length === 1 ? types[0]! : types;
  }
  for (const key of fieldAnnotations) {
    const values = new Set(layers.flatMap((layer) => typeof layer[key] === 'string' ? [layer[key] as string] : []));
    if (values.size > 1) throw new ConfigurationError(`Schema column ${name} has conflicting ${key} values`);
    if (values.size === 1) result[key] = [...values][0]!;
  }
  const jsonEnvelopes = new Set(layers.flatMap((layer) => typeof layer['x-bigquery-json-envelope'] === 'boolean'
    ? [layer['x-bigquery-json-envelope']] : []));
  if (jsonEnvelopes.size > 1) throw new ConfigurationError(`Schema column ${name} has conflicting BigQuery JSON envelopes`);
  if (jsonEnvelopes.size === 1) result['x-bigquery-json-envelope'] = [...jsonEnvelopes][0]!;
  const lengths = layers.flatMap((layer) => typeof layer.maxLength === 'number' ? [layer.maxLength] : []);
  if (lengths.length > 0) result.maxLength = Math.min(...lengths);
  const items = layers.flatMap((layer) => layer.items === undefined ? [] : [layer.items]);
  if (items.length === 1) result.items = items[0]!;
  else if (items.length > 1 && !items.some(Array.isArray)) result.items = { allOf: items };
  return result;
}

function objectLayers(schema: JsonObject, root: JsonObject): JsonObject[] {
  const layers: JsonObject[] = [];
  const visit = (value: unknown, active: Set<object>): void => {
    if (value === true) return;
    if (!isObject(value) || active.has(value)) throw new ConfigurationError('Invalid or recursive SQL object schema');
    active.add(value);
    try {
      layers.push(value);
      if (typeof value.$ref === 'string') visit(resolveSchemaReference(root, value.$ref), active);
      if (Array.isArray(value.allOf)) for (const branch of value.allOf) visit(branch, active);
      for (const keyword of ['anyOf', 'oneOf'] as const) {
        const branches = value[keyword];
        if (!Array.isArray(branches)) continue;
        const nonNull = branches.filter((branch) => !isNullSchema(branch));
        if (branches.length !== 2 || nonNull.length !== 1) {
          throw new ConfigurationError(`SQL columns require an unambiguous object schema for ${keyword}`);
        }
        visit(nonNull[0], active);
      }
    } finally {
      active.delete(value);
    }
  };
  visit(schema, new Set());
  return layers;
}

function fieldLayers(schema: JsonObject, root: JsonObject, active: Set<object>, name: string): JsonObject[] {
  if (active.has(schema)) throw new ConfigurationError('Recursive SQL field schema');
  active.add(schema);
  try {
    const layers = [schema];
    if (typeof schema.$ref === 'string') {
      const target = resolveSchemaReference(root, schema.$ref);
      if (target !== true) {
        if (!isObject(target)) throw new ConfigurationError('SQL field schema reference could not be resolved');
        layers.push(...fieldLayers(target, root, active, name));
      }
    }
    if (Array.isArray(schema.allOf)) {
      for (const branch of schema.allOf) if (isObject(branch)) layers.push(...fieldLayers(branch, root, active, name));
    }
    for (const keyword of ['anyOf', 'oneOf'] as const) {
      const branches = schema[keyword];
      if (!Array.isArray(branches)) continue;
      const nonNull = branches.filter((branch) => !isNullSchema(branch));
      if (branches.length === 2 && nonNull.length === 1 && isObject(nonNull[0])) {
        layers.push(...fieldLayers(nonNull[0], root, active, name));
      }
    }
    const alternatives = Object.hasOwn(schema, 'if') && (schema.then !== undefined || schema.else !== undefined)
      ? schemaIfBranches(schema).filter((branch) => branch !== false && schemaTypeNames(branch, root)?.join(',') !== 'null') : [];
    if (alternatives.length > 0) {
      const branches = alternatives.map((branch) => isObject(branch) ? fieldLayers(branch, root, active, name) : []);
      const shared: JsonObject = {};
      for (const key of [...fieldAnnotations, 'x-bigquery-json-envelope']) {
        const values = branches.map((branch) => {
          const found = new Set(branch.flatMap((entry) => entry[key] === undefined ? [] : [entry[key]]));
          if (found.size > 1) throw new ConfigurationError(`Schema column ${name} has conflicting ${key} values`);
          return [...found][0];
        });
        const defined = new Set(values.filter((value) => value !== undefined));
        if (defined.size > 1) throw new ConfigurationError(`Schema column ${name} has conflicting ${key} values`);
        if (defined.size === 1 && values.every((value) => value !== undefined)) shared[key] = [...defined][0]!;
      }
      const lengths = branches.map((branch) => {
        const found = branch.flatMap((entry) => typeof entry.maxLength === 'number' ? [entry.maxLength] : []);
        return found.length === 0 ? undefined : Math.min(...found);
      });
      if (lengths.every((length): length is number => length !== undefined)) shared.maxLength = Math.max(...lengths);
      const items = branches.map((branch) => branch.flatMap((entry) => entry.items === undefined ? [] : [entry.items]));
      if (items.some((entry) => entry.length > 0)) {
        const signatures = items.map((entry) => JSON.stringify(intersectConstraints(entry)));
        if (new Set(signatures).size !== 1) throw new ConfigurationError(`Schema column ${name} has ambiguous item schemas`);
        shared.items = intersectConstraints(items[0]!);
      }
      layers.push(shared);
    }
    return layers;
  } finally {
    active.delete(schema);
  }
}

function isNullSchema(value: unknown): boolean {
  return isObject(value) && value.type === 'null'
    && Object.keys(value).every((key) => ['type', 'title', 'description', '$comment'].includes(key));
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
