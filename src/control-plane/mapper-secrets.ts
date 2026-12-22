import type { JsonObject, JsonValue } from '../protocol/types.js';
import type { ConnectionResource } from './types.js';

type MapperContainer = Pick<ConnectionResource, 'catalog' | 'configurations'>;
type MapperKeyTransformer = (
  key: JsonValue,
  address: string,
  previousKey: JsonValue | undefined,
) => JsonValue | Promise<JsonValue>;

export async function transformConnectionMapperKeys<T extends MapperContainer>(
  connection: T,
  transform: MapperKeyTransformer,
  previous?: MapperContainer,
): Promise<T> {
  const previousKeys = collectMapperKeys(previous);
  const output = structuredClone(connection);
  if (output.catalog) {
    const streams = await allCompleted(output.catalog.streams.map(async (stream) => {
      if (!stream.mappers) return stream;
      const name = stream.stream.name;
      const namespace = stream.stream.namespace ?? null;
      return {
        ...stream,
        mappers: await allCompleted(stream.mappers.map((mapper, index) => transformMapper(
          mapper,
          mapperAddress(name, namespace, index),
          transform,
          previousKeys,
        ))),
      };
    }));
    output.catalog = { ...output.catalog, streams };
  }
  if (output.configurations) {
    const streams = await allCompleted(output.configurations.streams.map(async (stream) => {
      if (!stream.mappers) return stream;
      const name = stream.name ?? stream.streamName;
      const namespace = stream.namespace ?? stream.streamNamespace ?? null;
      return {
        ...stream,
        mappers: await allCompleted(stream.mappers.map((mapper, index) => transformMapper(
          mapper,
          mapperAddress(name ?? '', namespace, index),
          transform,
          previousKeys,
        ))),
      };
    }));
    output.configurations = { ...output.configurations, streams };
  }
  return output;
}

async function allCompleted<T>(tasks: Promise<T>[]): Promise<T[]> {
  // Wait for every secret write before the caller cleans up a failed transformation.
  const results = await Promise.allSettled(tasks);
  return results.map((result) => {
    if (result.status === 'rejected') throw result.reason;
    return result.value;
  });
}

export function connectionMapperSecretCoordinates(connection: MapperContainer): string[] {
  const coordinates = new Set<string>();
  const collect = (mappers: JsonObject[] | undefined) => {
    for (const mapper of mappers ?? []) {
      const key = encryptionKeyValue(mapper);
      if (isObject(key) && typeof key._secret === 'string') coordinates.add(key._secret);
    }
  };
  for (const stream of connection.catalog?.streams ?? []) collect(stream.mappers);
  for (const stream of connection.configurations?.streams ?? []) collect(stream.mappers);
  return [...coordinates];
}

function collectMapperKeys(connection: MapperContainer | undefined): Map<string, JsonValue> {
  const keys = new Map<string, JsonValue>();
  if (!connection) return keys;
  for (const stream of connection.catalog?.streams ?? []) {
    for (const [index, mapper] of (stream.mappers ?? []).entries()) {
      const key = encryptionKeyValue(mapper);
      if (key !== undefined) keys.set(mapperAddress(stream.stream.name, stream.stream.namespace ?? null, index), key);
    }
  }
  for (const stream of connection.configurations?.streams ?? []) {
    const name = stream.name ?? stream.streamName ?? '';
    const namespace = stream.namespace ?? stream.streamNamespace ?? null;
    for (const [index, mapper] of (stream.mappers ?? []).entries()) {
      const key = encryptionKeyValue(mapper);
      if (key !== undefined) keys.set(mapperAddress(name, namespace, index), key);
    }
  }
  return keys;
}

async function transformMapper(
  mapper: JsonObject,
  address: string,
  transform: MapperKeyTransformer,
  previousKeys: Map<string, JsonValue>,
): Promise<JsonObject> {
  const name = typeof mapper.name === 'string'
    ? mapper.name
    : typeof mapper.type === 'string' ? mapper.type : undefined;
  if (name !== undefined && normalizeMapperName(name) === 'encryption') {
    const configurationKey = ['config', 'mapperConfiguration', 'mapper_configuration', 'configuration']
      .find((key) => isObject(mapper[key]));
    if (configurationKey) {
      return {
        ...mapper,
        [configurationKey]: await transformEncryptionConfiguration(
          mapper[configurationKey] as JsonObject,
          address,
          transform,
          previousKeys,
        ),
      };
    }
    return transformEncryptionConfiguration(mapper, address, transform, previousKeys);
  }

  const wrappedEncryption = Object.entries(mapper).find(([key, value]) => (
    normalizeMapperName(key) === 'encryption' && isObject(value)
  ));
  if (!wrappedEncryption) return mapper;
  const [key, value] = wrappedEncryption;
  if (!isObject(value)) return mapper;
  return {
    ...mapper,
    [key]: await transformEncryptionConfiguration(value, address, transform, previousKeys),
  };
}

async function transformEncryptionConfiguration(
  configuration: JsonObject,
  address: string,
  transform: MapperKeyTransformer,
  previousKeys: Map<string, JsonValue>,
): Promise<JsonObject> {
  if (isObject(configuration.config)) {
    return {
      ...configuration,
      config: await transformEncryptionConfiguration(configuration.config, address, transform, previousKeys),
    };
  }
  const nestedEncryption = Object.entries(configuration).find(([key, value]) => (
    normalizeMapperName(key) === 'encryption' && isObject(value)
  ));
  if (nestedEncryption) {
    const [key, value] = nestedEncryption;
    if (!isObject(value)) return configuration;
    return {
      ...configuration,
      [key]: await transformEncryptionConfiguration(value, address, transform, previousKeys),
    };
  }
  if (!Object.hasOwn(configuration, 'key')) return configuration;
  return {
    ...configuration,
    key: await transform(configuration.key as JsonValue, address, previousKeys.get(address)),
  };
}

function encryptionKeyValue(mapper: JsonObject): JsonValue | undefined {
  const name = typeof mapper.name === 'string'
    ? mapper.name
    : typeof mapper.type === 'string' ? mapper.type : undefined;
  if (name !== undefined && normalizeMapperName(name) === 'encryption') {
    const configurationKey = ['config', 'mapperConfiguration', 'mapper_configuration', 'configuration']
      .find((key) => isObject(mapper[key]));
    return configurationKey
      ? encryptionKeyFromConfiguration(mapper[configurationKey] as JsonObject)
      : encryptionKeyFromConfiguration(mapper);
  }
  const wrappedEncryption = Object.entries(mapper).find(([key, value]) => (
    normalizeMapperName(key) === 'encryption' && isObject(value)
  ));
  return wrappedEncryption ? encryptionKeyFromConfiguration(wrappedEncryption[1] as JsonObject) : undefined;
}

function encryptionKeyFromConfiguration(configuration: JsonObject): JsonValue | undefined {
  if (isObject(configuration.config)) return encryptionKeyFromConfiguration(configuration.config);
  const nestedEncryption = Object.entries(configuration).find(([key, value]) => (
    normalizeMapperName(key) === 'encryption' && isObject(value)
  ));
  if (nestedEncryption) return encryptionKeyFromConfiguration(nestedEncryption[1] as JsonObject);
  return Object.hasOwn(configuration, 'key') ? configuration.key : undefined;
}

function mapperAddress(name: string, namespace: string | null, index: number): string {
  return JSON.stringify([name, namespace, index]);
}

function normalizeMapperName(value: string): string {
  return value.trim().toLowerCase().replace(/mapper$/u, '').replaceAll('_', '-');
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
