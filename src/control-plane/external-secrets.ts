import type { JsonObject, JsonValue } from '../protocol/types.js';
import { ConfigurationError } from '../core/errors.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';

export const externalSecretCoordinatePrefix = 'secret_coordinate::';

export interface ExternalSecretResolverContext {
  workspaceId: string;
  signal?: AbortSignal;
}

export type ExternalSecretResolver = (
  coordinate: string,
  context: ExternalSecretResolverContext,
) => string | Promise<string>;

export interface ResolvedExternalSecrets {
  configuration: JsonObject;
  secretValues: string[];
}

export async function resolveExternalSecretReferences(
  configuration: JsonObject,
  workspaceId: string,
  resolver: ExternalSecretResolver | undefined,
  signal?: AbortSignal,
): Promise<ResolvedExternalSecrets> {
  const resolvedByCoordinate = new Map<string, Promise<string>>();
  const resolveValue = async (value: JsonValue): Promise<JsonValue> => {
    if (typeof value === 'string' && value.startsWith(externalSecretCoordinatePrefix)) {
      const coordinate = value.slice(externalSecretCoordinatePrefix.length);
      if (coordinate.trim().length === 0) {
        throw new ConfigurationError('External secret reference has an empty coordinate');
      }
      if (!resolver) {
        throw new ConfigurationError('An external secret reference requires the externalSecretResolver option');
      }
      signal?.throwIfAborted();
      let pending = resolvedByCoordinate.get(coordinate);
      if (!pending) {
        pending = resolveSecret(coordinate, workspaceId, resolver, signal);
        resolvedByCoordinate.set(coordinate, pending);
      }
      return pending;
    }
    if (Array.isArray(value)) return Promise.all(value.map(resolveValue));
    if (isObject(value)) {
      const entries = await Promise.all(Object.entries(value).map(async ([key, child]) => [
        key,
        await resolveValue(child),
      ] as const));
      return Object.fromEntries(entries);
    }
    return value;
  };

  const resolvedConfiguration = await resolveValue(configuration);
  return {
    configuration: resolvedConfiguration as JsonObject,
    secretValues: [...new Set(await Promise.all(resolvedByCoordinate.values()))],
  };
}

async function resolveSecret(
  coordinate: string,
  workspaceId: string,
  resolver: ExternalSecretResolver,
  signal?: AbortSignal,
): Promise<string> {
  let secret: string;
  try {
    secret = await resolver(coordinate, { workspaceId, ...(signal === undefined ? {} : { signal }) });
  } catch (error) {
    signal?.throwIfAborted();
    throw new Error('External secret could not be resolved', { cause: error });
  }
  signal?.throwIfAborted();
  if (typeof secret !== 'string') {
    throw new ConfigurationError('External secret resolver must return a string');
  }
  return secret;
}

export function preserveExternalSecretReferences(
  updated: JsonObject,
  saved: JsonObject,
  resolved: JsonObject,
): JsonObject {
  const preserveValue = (
    value: JsonValue,
    savedValue: JsonValue | undefined,
    resolvedValue: JsonValue | undefined,
  ): JsonValue => {
    if (typeof savedValue === 'string'
      && savedValue.startsWith(externalSecretCoordinatePrefix)
      && typeof resolvedValue === 'string'
      && value === resolvedValue) {
      return savedValue;
    }
    if (Array.isArray(value)) {
      const savedItems = Array.isArray(savedValue) ? savedValue : [];
      const resolvedItems = Array.isArray(resolvedValue) ? resolvedValue : [];
      return value.map((item, index) => preserveValue(item, savedItems[index], resolvedItems[index]));
    }
    if (isObject(value)) {
      const savedObject = isObject(savedValue) ? savedValue : {};
      const resolvedObject = isObject(resolvedValue) ? resolvedValue : {};
      const result: JsonObject = {};
      for (const [key, child] of Object.entries(value)) {
        setJsonProperty(result, key, preserveValue(
          child,
          getJsonProperty(savedObject, key),
          getJsonProperty(resolvedObject, key),
        ));
      }
      return result;
    }
    return value;
  };
  return preserveValue(updated, saved, resolved) as JsonObject;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
