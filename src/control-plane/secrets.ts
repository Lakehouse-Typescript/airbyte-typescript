import type { ConnectorSpecification, JsonObject, JsonValue } from '../protocol/types.js';
import { resolveSchemaReference } from '../protocol/schema-path.js';

export const maskedSecretValue = '**********';

type SchemaObject = Record<string, unknown>;
const unresolvedSchemaReference: SchemaObject = Object.freeze({});

export function createSecretTextRedactor(
  configurations: Array<{
    configuration: JsonObject;
    specification?: ConnectorSpecification | undefined;
  }>,
  additionalSecretValues: Iterable<string> = [],
): (text: string) => string {
  const secrets = new Set<string>();
  for (const secret of additionalSecretValues) {
    if (secret.length > 0) secrets.add(secret);
  }
  for (const { configuration, specification } of configurations) {
    const schema = specification?.connectionSpecification;
    if (schema && isObject(schema)) collectSecretValues(configuration, [schema], schema, secrets);
    else collectScalarValues(configuration, secrets);
  }
  const values = [...secrets].filter((value) => value.length > 0).sort((left, right) => right.length - left.length);
  return (text) => values.reduce(
    (redacted, secret) => redacted.replaceAll(secret, maskedSecretValue),
    text,
  );
}

export function maskConfigurationSecrets(
  configuration: JsonObject,
  specification?: ConnectorSpecification,
): JsonObject {
  if (!specification) return maskAllValues(configuration) as JsonObject;
  const schema = specification.connectionSpecification;
  if (!isObject(schema)) return maskAllValues(configuration) as JsonObject;
  return maskValue(configuration, [schema], schema) as JsonObject;
}

export function preserveMaskedSecretValues(
  update: JsonObject,
  existing: JsonObject,
  specification: ConnectorSpecification,
): JsonObject {
  const schema = specification.connectionSpecification;
  if (!isObject(schema)) throw new Error('The connector specification does not include a configuration schema');
  return preserveValue(update, existing, [schema], schema) as JsonObject;
}

function maskValue(value: JsonValue, schemas: unknown[], root: SchemaObject): JsonValue {
  const expanded = expandSchemas(schemas, root, value);
  if (expanded.includes(unresolvedSchemaReference)) return maskAllValues(value);
  if (expanded.some((schema) => schema.airbyte_secret === true)) return maskedSecretValue;
  if (Array.isArray(value)) {
    return value.map((item, index) => maskValue(item, itemSchemasFor(expanded, index), root));
  }
  if (!isObject(value)) return value;

  const masked: JsonObject = {};
  for (const [key, child] of Object.entries(value)) {
    const childSchemas = childSchemasFor(expanded, key);
    setJsonProperty(masked, key, maskValue(child, childSchemas, root));
  }
  return masked;
}

function preserveValue(
  next: JsonValue,
  previous: JsonValue | undefined,
  schemas: unknown[],
  root: SchemaObject,
): JsonValue {
  const expanded = expandSchemas(schemas, root, next);
  if (expanded.includes(unresolvedSchemaReference)) return preserveMaskedValues(next, previous);
  if (expanded.some((schema) => schema.airbyte_secret === true)) {
    if (next === maskedSecretValue) {
      if (previous === undefined) throw new Error('A masked secret has no saved value to preserve');
      return structuredClone(previous);
    }
    return structuredClone(next);
  }
  if (Array.isArray(next)) {
    const previousItems = Array.isArray(previous) ? previous : [];
    return next.map((item, index) => preserveValue(item, previousItems[index], itemSchemasFor(expanded, index), root));
  }
  if (!isObject(next)) return next;

  const preserved: JsonObject = {};
  const previousObject = isObject(previous) ? previous : {};
  for (const [key, child] of Object.entries(next)) {
    const childSchemas = childSchemasFor(expanded, key);
    const previousChild = Object.hasOwn(previousObject, key) ? previousObject[key] : undefined;
    setJsonProperty(preserved, key, childSchemas.length === 0
      ? structuredClone(child)
      : preserveValue(child, previousChild, childSchemas, root));
  }
  return preserved;
}

function preserveMaskedValues(next: JsonValue, previous: JsonValue | undefined): JsonValue {
  if (next === maskedSecretValue) {
    if (previous === undefined) throw new Error('A masked secret has no saved value');
    return structuredClone(previous);
  }
  if (Array.isArray(next)) {
    const previousItems = Array.isArray(previous) ? previous : [];
    return next.map((item, index) => preserveMaskedValues(item, previousItems[index]));
  }
  if (!isObject(next)) return next;
  const previousObject = isObject(previous) ? previous : {};
  return Object.fromEntries(Object.entries(next).map(([key, value]) => [key,
    preserveMaskedValues(value, Object.hasOwn(previousObject, key) ? previousObject[key] : undefined),
  ]));
}

function childSchemasFor(schemas: SchemaObject[], key: string): unknown[] {
  return schemas.flatMap((schema) => {
    const matches: unknown[] = [];
    let matched = false;
    const properties = schema.properties;
    if (isObject(properties) && Object.hasOwn(properties, key)) {
      matches.push(properties[key]);
      matched = true;
    }
    if (isObject(schema.patternProperties)) {
      for (const [pattern, property] of Object.entries(schema.patternProperties)) {
        try {
          if (new RegExp(pattern, 'u').test(key)) {
            matches.push(property);
            matched = true;
          }
        }
        catch { matches.push(property); }
      }
    }
    if (!matched && schema.additionalProperties !== undefined) {
      matches.push(schema.additionalProperties);
      matched = true;
    }
    if (!matched && schema.unevaluatedProperties !== undefined) matches.push(schema.unevaluatedProperties);
    return matches;
  });
}

function itemSchemasFor(schemas: SchemaObject[], index: number): unknown[] {
  return schemas.flatMap((schema) => {
    const matches: unknown[] = [];
    if (Array.isArray(schema.prefixItems) && index < schema.prefixItems.length) {
      matches.push(schema.prefixItems[index]);
    } else if (Array.isArray(schema.items)) {
      if (index < schema.items.length) matches.push(schema.items[index]);
      else if (schema.additionalItems !== undefined) matches.push(schema.additionalItems);
    } else if (schema.items !== undefined) matches.push(schema.items);
    if (schema.contains !== undefined) matches.push(schema.contains);
    if (schema.unevaluatedItems !== undefined) matches.push(schema.unevaluatedItems);
    return matches;
  });
}

function expandSchemas(schemas: unknown[], root: SchemaObject, value: JsonValue, stack = new Set<string>()): SchemaObject[] {
  const expanded: SchemaObject[] = [];
  for (const schema of schemas) {
    if (!isObject(schema)) continue;
    expanded.push(schema);
    // References inside nested schema resources need their own base URI.
    if (schema !== root && typeof schema.$id === 'string'
      || typeof schema.$dynamicRef === 'string' || typeof schema.$recursiveRef === 'string') {
      expanded.push(unresolvedSchemaReference);
    }
    const reference = schema.$ref;
    if (typeof reference === 'string' && !stack.has(reference)) {
      const resolved = resolveSchemaReference(root, reference);
      if (resolved !== undefined && (typeof resolved === 'boolean' || isObject(resolved))) {
        const nextStack = new Set(stack);
        nextStack.add(reference);
        expanded.push(...expandSchemas([resolved], root, value, nextStack));
      } else expanded.push(unresolvedSchemaReference);
    }
    for (const keyword of ['allOf', 'anyOf', 'oneOf']) {
      const alternatives = schema[keyword];
      if (Array.isArray(alternatives)) expanded.push(...expandSchemas(alternatives, root, value, stack));
    }
    for (const keyword of ['if', 'then', 'else', 'not']) {
      if (schema[keyword] !== undefined) expanded.push(...expandSchemas([schema[keyword]], root, value, stack));
    }
    if (isObject(value)) {
      for (const keyword of ['dependentSchemas', 'dependencies']) {
        const dependencies = schema[keyword];
        if (!isObject(dependencies)) continue;
        for (const [key, dependency] of Object.entries(dependencies)) {
          if (Object.hasOwn(value, key)) expanded.push(...expandSchemas([dependency], root, value, stack));
        }
      }
    }
  }
  return expanded;
}

function collectSecretValues(
  value: JsonValue,
  schemas: unknown[],
  root: SchemaObject,
  secrets: Set<string>,
): void {
  const expanded = expandSchemas(schemas, root, value);
  if (expanded.includes(unresolvedSchemaReference) || expanded.some((schema) => schema.airbyte_secret === true)) {
    collectScalarValues(value, secrets);
    return;
  }
  if (Array.isArray(value)) {
    value.forEach((item, index) => collectSecretValues(item, itemSchemasFor(expanded, index), root, secrets));
    return;
  }
  if (!isObject(value)) return;
  for (const [key, child] of Object.entries(value)) {
    collectSecretValues(child, childSchemasFor(expanded, key), root, secrets);
  }
}

function collectScalarValues(value: JsonValue, values: Set<string>): void {
  if (typeof value === 'string' && value.length > 0) values.add(value);
  else if (typeof value === 'number' || typeof value === 'boolean') values.add(String(value));
  else if (Array.isArray(value)) for (const child of value) collectScalarValues(child, values);
  else if (isObject(value)) for (const child of Object.values(value)) collectScalarValues(child, values);
}

function maskAllValues(value: JsonValue): JsonValue {
  if (Array.isArray(value)) return value.map(maskAllValues);
  if (isObject(value)) {
    const masked: JsonObject = {};
    for (const [key, child] of Object.entries(value)) setJsonProperty(masked, key, maskAllValues(child));
    return masked;
  }
  return maskedSecretValue;
}

function setJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
