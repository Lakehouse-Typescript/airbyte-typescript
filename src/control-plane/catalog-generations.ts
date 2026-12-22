import type {
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  StreamDescriptor,
} from '../protocol/types.js';
import type { RefreshMode } from './types.js';
import { preserveMappingRefreshMetadata } from './mapping-refresh.js';

export interface StreamGenerationMetadata {
  generationId: number;
  minimumGenerationId: number;
  hasSynced: boolean;
}

export type StreamGenerationMap = Record<string, StreamGenerationMetadata>;

export interface PreparedSyncCatalog {
  catalog: ConfiguredAirbyteCatalog;
  generations: StreamGenerationMap;
}

export function activateJobCatalogGenerations(
  catalog: ConfiguredAirbyteCatalog,
  generations: StreamGenerationMap,
  jobCatalog: ConfiguredAirbyteCatalog,
  jobType: 'sync' | 'clear' | 'reset' | 'refresh',
  descriptors?: StreamDescriptor[],
): PreparedSyncCatalog {
  validateCatalogGenerationMetadata(jobCatalog);
  const selected = jobType === 'sync' || descriptors === undefined
    ? undefined : new Set(descriptors.map(streamGenerationKey));
  const jobStreams = new Map(jobCatalog.streams.map((stream) => [streamGenerationKey(stream.stream), stream]));
  const nextGenerations = { ...generations };
  const streams = catalog.streams.map((configured) => {
    const key = streamGenerationKey(configured.stream);
    if (selected !== undefined && !selected.has(key)) return configured;
    const prepared = jobStreams.get(key);
    if (prepared === undefined) return configured;
    const generationId = numericId(prepared.generation_id, 'generation_id');
    const minimumGenerationId = numericId(prepared.minimum_generation_id, 'minimum_generation_id');
    if (generationId === undefined || minimumGenerationId === undefined) {
      throw new Error('Prepared job catalog is missing generation metadata');
    }
    const previous = generations[key];
    const currentGeneration = previous?.generationId ?? numericId(configured.generation_id, 'generation_id') ?? 0;
    const currentMinimum = previous?.minimumGenerationId
      ?? numericId(configured.minimum_generation_id, 'minimum_generation_id') ?? 0;
    if (currentGeneration > generationId || currentMinimum > minimumGenerationId) {
      throw new Error('Connection generation advanced after the job was prepared');
    }
    nextGenerations[key] = { generationId, minimumGenerationId, hasSynced: true };
    return {
      ...configured,
      generation_id: generationId,
      minimum_generation_id: minimumGenerationId,
      ...(prepared.sync_id === undefined ? {} : { sync_id: prepared.sync_id }),
    };
  });
  return { catalog: { ...catalog, streams }, generations: nextGenerations };
}

export function streamGenerationKey(stream: Pick<StreamDescriptor, 'name' | 'namespace'>): string {
  return JSON.stringify([stream.name, stream.namespace ?? null]);
}

export function preserveCatalogGenerationMetadata(
  catalog: ConfiguredAirbyteCatalog,
  previous: ConfiguredAirbyteCatalog | undefined,
): ConfiguredAirbyteCatalog {
  catalog = preserveMappingRefreshMetadata(catalog, previous);
  if (!previous) return catalog;
  const previousByKey = new Map(previous.streams.map((stream) => [streamGenerationKey(stream.stream), stream]));
  return {
    ...catalog,
    streams: catalog.streams.map((stream) => {
      const earlier = previousByKey.get(streamGenerationKey(stream.stream));
      if (!earlier) return stream;
      const preserved = { ...stream };
      delete preserved.generation_id;
      delete preserved.minimum_generation_id;
      delete preserved.sync_id;
      if (earlier.generation_id !== undefined) preserved.generation_id = earlier.generation_id;
      if (earlier.minimum_generation_id !== undefined) preserved.minimum_generation_id = earlier.minimum_generation_id;
      if (earlier.sync_id !== undefined) preserved.sync_id = earlier.sync_id;
      return preserved;
    }),
  };
}

export function validateCatalogGenerationMetadata(catalog: ConfiguredAirbyteCatalog): void {
  for (const configured of catalog.streams) {
    const generationId = numericId(configured.generation_id, 'generation_id');
    const minimumGenerationId = numericId(configured.minimum_generation_id, 'minimum_generation_id');
    numericId(configured.sync_id, 'sync_id');
    if (generationId !== undefined && minimumGenerationId !== undefined
      && minimumGenerationId > generationId) {
      throw new TypeError('minimum_generation_id cannot be greater than generation_id');
    }
  }
}

export function prepareSyncCatalog(
  catalog: ConfiguredAirbyteCatalog,
  generations: StreamGenerationMap,
  syncId: number,
): PreparedSyncCatalog {
  if (!Number.isSafeInteger(syncId) || syncId < 1) {
    throw new TypeError('sync_id must be a positive safe integer');
  }
  validateCatalogGenerationMetadata(catalog);
  const nextGenerations = { ...generations };
  const streams = catalog.streams.map((configured) => {
    const key = streamGenerationKey(configured.stream);
    const previous = nextGenerations[key];
    const generationId = previous?.generationId
      ?? numericId(configured.generation_id, 'generation_id')
      ?? 0;
    const minimumGenerationId = previous?.minimumGenerationId
      ?? numericId(configured.minimum_generation_id, 'minimum_generation_id')
      ?? 0;
    const hasSynced = previous?.hasSynced
      ?? (configured.sync_id !== undefined && configured.sync_id !== null);
    const nextGenerationId = configured.sync_mode === 'full_refresh' && hasSynced
      ? generationId + 1
      : generationId;
    if (!Number.isSafeInteger(nextGenerationId)) {
      throw new TypeError('generation_id exceeds the safe integer range');
    }
    const replacesPriorGeneration = configured.sync_mode === 'full_refresh'
      && (configured.destination_sync_mode === 'overwrite'
        || configured.destination_sync_mode === 'append_dedup');
    const nextMinimumGenerationId = replacesPriorGeneration
      ? nextGenerationId
      : minimumGenerationId;

    nextGenerations[key] = {
      generationId: nextGenerationId,
      minimumGenerationId: nextMinimumGenerationId,
      hasSynced: true,
    };
    return {
      ...configured,
      generation_id: nextGenerationId,
      minimum_generation_id: nextMinimumGenerationId,
      sync_id: syncId,
    };
  });

  return { catalog: { ...catalog, streams }, generations: nextGenerations };
}

export function prepareClearCatalog(
  catalog: ConfiguredAirbyteCatalog,
  generations: StreamGenerationMap,
  streamDescriptors?: StreamDescriptor[],
): PreparedSyncCatalog {
  validateCatalogGenerationMetadata(catalog);
  const selectedKeys = streamDescriptors === undefined
    ? undefined
    : new Set(streamDescriptors.map((descriptor) => streamGenerationKey(descriptor)));
  const catalogKeys = new Set(catalog.streams.map((configured) => streamGenerationKey(configured.stream)));
  if (selectedKeys && [...selectedKeys].some((key) => !catalogKeys.has(key))) {
    return { catalog, generations };
  }

  const nextGenerations = { ...generations };
  const streams = catalog.streams.map((configured) => {
    const key = streamGenerationKey(configured.stream);
    if (selectedKeys && !selectedKeys.has(key)) return configured;

    const previous = nextGenerations[key];
    const generationId = previous?.generationId
      ?? numericId(configured.generation_id, 'generation_id')
      ?? 0;
    const nextGenerationId = generationId + 1;
    if (!Number.isSafeInteger(nextGenerationId)) {
      throw new TypeError('generation_id exceeds the safe integer range');
    }
    nextGenerations[key] = {
      generationId: nextGenerationId,
      minimumGenerationId: nextGenerationId,
      hasSynced: true,
    };
    return {
      ...configured,
      generation_id: nextGenerationId,
      minimum_generation_id: nextGenerationId,
    };
  });

  return { catalog: { ...catalog, streams }, generations: nextGenerations };
}

export function refreshModeSupportsStream(
  configured: ConfiguredAirbyteStream,
  refreshMode: RefreshMode,
): boolean {
  if (configured.sync_mode !== 'incremental') return false;
  if (refreshMode === 'remove_records') return configured.destination_sync_mode === 'append_dedup';
  return configured.destination_sync_mode === 'append' || configured.destination_sync_mode === 'append_dedup';
}

export function prepareRefreshCatalog(
  catalog: ConfiguredAirbyteCatalog,
  generations: StreamGenerationMap,
  syncId: number,
  streamDescriptors: StreamDescriptor[],
  refreshMode: RefreshMode,
): PreparedSyncCatalog {
  const selectedKeys = new Set(streamDescriptors.map((descriptor) => streamGenerationKey(descriptor)));
  const catalogByKey = new Map(catalog.streams.map((configured) => [
    streamGenerationKey(configured.stream),
    configured,
  ]));
  if (selectedKeys.size === 0 || [...selectedKeys].some((key) => {
    const configured = catalogByKey.get(key);
    return configured === undefined || !refreshModeSupportsStream(configured, refreshMode);
  })) {
    return { catalog, generations };
  }

  const selectedCatalog = { ...catalog, streams: catalog.streams.filter((stream) => (
    selectedKeys.has(streamGenerationKey(stream.stream))
  )) };
  const preparedSync = prepareSyncCatalog(selectedCatalog, generations, syncId);
  const nextGenerations = { ...preparedSync.generations };
  const preparedByKey = new Map(preparedSync.catalog.streams.map((stream) => [streamGenerationKey(stream.stream), stream]));
  const streams = catalog.streams.map((original) => {
    const configured = preparedByKey.get(streamGenerationKey(original.stream)) ?? original;
    const key = streamGenerationKey(configured.stream);
    if (!selectedKeys.has(key)) return configured;

    const generationId = nextGenerations[key]?.generationId
      ?? numericId(configured.generation_id, 'generation_id')
      ?? 0;
    const nextGenerationId = generationId + 1;
    if (!Number.isSafeInteger(nextGenerationId)) {
      throw new TypeError('generation_id exceeds the safe integer range');
    }
    const minimumGenerationId = refreshMode === 'remove_records'
      ? nextGenerationId
      : nextGenerations[key]?.minimumGenerationId ?? 0;
    nextGenerations[key] = {
      generationId: nextGenerationId,
      minimumGenerationId,
      hasSynced: true,
    };
    return {
      ...configured,
      generation_id: nextGenerationId,
      minimum_generation_id: minimumGenerationId,
    };
  });

  return { catalog: { ...preparedSync.catalog, streams }, generations: nextGenerations };
}

export function maximumSyncId(catalog: ConfiguredAirbyteCatalog): number {
  return catalog.streams.reduce((maximum, stream) => {
    const syncId = numericId(stream.sync_id, 'sync_id');
    return syncId === undefined ? maximum : Math.max(maximum, syncId);
  }, 0);
}

function numericId(value: number | null | undefined, name: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be a non-negative safe integer or null`);
  }
  return value;
}
