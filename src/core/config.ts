import { createRequire } from 'node:module';
import type { AnySchema, ValidateFunction } from 'ajv';
import { ConfigurationError } from './errors.js';
import type { ConnectorSpecification, JsonObject } from '../protocol/types.js';

export function mergeConfiguration(existing: JsonObject, update: JsonObject): JsonObject {
  const merged = structuredClone(existing);
  for (const [key, value] of Object.entries(update)) {
    const previous = Object.hasOwn(merged, key) ? merged[key] : undefined;
    const nextValue = isJsonObject(previous) && isJsonObject(value)
      ? mergeConfiguration(previous, value)
      : structuredClone(value);
    Object.defineProperty(merged, key, {
      value: nextValue,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
  return merged;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

const require = createRequire(import.meta.url);
export function validateConfiguration(
  specification: ConnectorSpecification,
  configuration: JsonObject,
): void {
  const Ajv = require('ajv') as typeof import('ajv').default;
  const addFormats = require('ajv-formats') as typeof import('ajv-formats').default;
  const schema = specification.connectionSpecification;
  const validator = new Ajv({ allErrors: true, ownProperties: true, strict: false, allowUnionTypes: true });
  addFormats(validator);

  let validate: ValidateFunction;
  try {
    validate = validator.compile(schema as AnySchema);
  } catch (error) {
    throw new ConfigurationError('The connector configuration schema could not be compiled', { cause: error });
  }

  if (validate(configuration)) return;

  const details = (validate.errors ?? [])
    .map((issue) => `${issue.instancePath || '/'} ${issue.message ?? 'is invalid'}`)
    .join('; ');
  throw new ConfigurationError(`Configuration is invalid: ${details}`);
}

export function requireSuccessfulCheck(
  status: { status: 'SUCCEEDED' | 'FAILED'; message?: string },
  actorName: string,
): void {
  if (status.status === 'SUCCEEDED') return;
  throw new ConfigurationError(`${actorName} check failed${status.message ? `: ${status.message}` : ''}`);
}
