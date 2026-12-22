import { createHash, randomUUID } from 'node:crypto';
import { ConfigurationError } from '../core/errors.js';
import type { AirbyteCatalog, ConfiguredAirbyteCatalog, JsonObject, JsonValue, StreamDescriptor } from '../protocol/types.js';
import type { ConnectionConfigurations, JobResource } from './types.js';

const metadataKey = '_local_mapping_refresh';

interface MappingRevision {
  fingerprint: string;
  revision?: string;
  required?: boolean;
}

type MappingRevisions = Record<string, MappingRevision>;

function keyOf(stream: StreamDescriptor): string {
  return JSON.stringify([stream.name, stream.namespace ?? null]);
}

function canonical(value: JsonValue): JsonValue {
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key] as JsonValue)]));
  }
  return value;
}

function fingerprint(mappers: JsonObject[], selectedFields: string[][] | null): string {
  const mapping = { mappers, selectedFields };
  return createHash('sha256').update(JSON.stringify(canonical(mapping))).digest('hex');
}

function fieldSelection(entry: ConnectionConfigurations['streams'][number]): string[][] | null {
  const value = entry.selectedFields ?? entry.selected_fields;
  if (!Array.isArray(value) || value.length === 0) return null;
  const paths = value.map((field): string[] => {
    if (Array.isArray(field)) return field.filter((part): part is string => typeof part === 'string');
    if (field !== null && typeof field === 'object' && !Array.isArray(field)) {
      const path = field.fieldPath ?? field.field_path;
      if (Array.isArray(path)) return path.filter((part): part is string => typeof part === 'string');
    }
    return [];
  }).filter((path) => path.length > 0);
  return [...new Map(paths.map((path) => [JSON.stringify(path), path])).values()]
    .sort((left, right) => {
      const leftKey = JSON.stringify(left);
      const rightKey = JSON.stringify(right);
      return leftKey < rightKey ? -1 : leftKey > rightKey ? 1 : 0;
    });
}

function revisions(catalog: ConfiguredAirbyteCatalog | undefined): MappingRevisions {
  const value = catalog?.[metadataKey];
  if (value === undefined || value === null || typeof value !== 'object' || Array.isArray(value)) return {};
  const entries: Array<[string, MappingRevision]> = [];
  for (const [key, entry] of Object.entries(value)) {
    if (entry === null || typeof entry !== 'object' || Array.isArray(entry)
      || typeof entry.fingerprint !== 'string' || !/^[a-f0-9]{64}$/u.test(entry.fingerprint)) continue;
    const revision = typeof entry.revision === 'string' ? entry.revision : undefined;
    entries.push([key, {
      fingerprint: entry.fingerprint,
      ...(revision === undefined ? {} : { revision }),
      ...(revision !== undefined && entry.required === true ? { required: true } : {}),
    }]);
  }
  return Object.fromEntries(entries);
}

function mappings(
  catalog: ConfiguredAirbyteCatalog | undefined,
  configurations: ConnectionConfigurations | undefined,
  source: AirbyteCatalog | undefined,
): Map<string, string> {
  const result = new Map<string, string>();
  const sourceByName = new Map<string, AirbyteCatalog['streams']>();
  const catalogMappers = new Map<string, JsonObject[]>();
  for (const stream of source?.streams ?? []) {
    const matches = sourceByName.get(stream.name);
    if (matches) matches.push(stream);
    else sourceByName.set(stream.name, [stream]);
  }
  for (const entry of catalog?.streams ?? []) {
    const key = keyOf(entry.stream);
    catalogMappers.set(key, entry.mappers ?? []);
    result.set(key, fingerprint(entry.mappers ?? [], null));
  }
  for (const entry of configurations?.streams ?? []) {
    const name = entry.name ?? entry.streamName;
    if (name === undefined) continue;
    const qualified = Object.hasOwn(entry, 'namespace') || Object.hasOwn(entry, 'streamNamespace');
    const namespace = Object.hasOwn(entry, 'namespace') ? entry.namespace : entry.streamNamespace;
    const matches = sourceByName.get(name);
    const resolved = qualified ? namespace : matches?.length === 1 ? matches[0]?.namespace : undefined;
    const key = keyOf({ name, ...(resolved === undefined ? {} : { namespace: resolved }) });
    const selectedFields = fieldSelection(entry);
    if (entry.mappers !== undefined || selectedFields !== null || !result.has(key)) {
      result.set(key, fingerprint(entry.mappers ?? catalogMappers.get(key) ?? [], selectedFields));
    }
  }
  return result;
}

export function preserveMappingRefreshMetadata(
  catalog: ConfiguredAirbyteCatalog,
  previous: ConfiguredAirbyteCatalog | undefined,
): ConfiguredAirbyteCatalog {
  const next = { ...catalog };
  delete next[metadataKey];
  if (previous?.[metadataKey] !== undefined) next[metadataKey] = previous[metadataKey];
  return next;
}

export function updateMappingRefreshMetadata(
  catalog: ConfiguredAirbyteCatalog,
  previous: ConfiguredAirbyteCatalog | undefined,
  previousConfigurations: ConnectionConfigurations | undefined,
  configurations: ConnectionConfigurations | undefined,
  previousSource: AirbyteCatalog | undefined,
  source: AirbyteCatalog | undefined,
): ConfiguredAirbyteCatalog {
  const oldMappings = mappings(previous, previousConfigurations, previousSource);
  const newMappings = mappings(catalog, configurations, source);
  const next = { ...revisions(previous) };
  for (const [key, hash] of oldMappings) {
    if (next[key] === undefined) next[key] = { fingerprint: hash };
  }
  for (const [key, hash] of newMappings) {
    const earlier = next[key];
    if (earlier === undefined) next[key] = { fingerprint: hash };
    else if (earlier.fingerprint !== hash) {
      if (oldMappings.get(key) === hash) {
        next[key] = {
          fingerprint: hash,
          ...(earlier.revision === undefined ? {} : { revision: earlier.revision }),
          ...(earlier.required === true ? { required: true } : {}),
        };
      } else {
        next[key] = { fingerprint: hash, revision: randomUUID(), required: true };
      }
    }
  }
  const result = preserveMappingRefreshMetadata(catalog, undefined);
  if (Object.keys(next).length > 0) result[metadataKey] = next;
  return result;
}

export function withoutMappingRefreshMetadata(catalog: ConfiguredAirbyteCatalog): ConfiguredAirbyteCatalog {
  return preserveMappingRefreshMetadata(catalog, undefined);
}

export function requiredMappingRefreshStreams(catalog: ConfiguredAirbyteCatalog | undefined): StreamDescriptor[] {
  const state = revisions(catalog);
  return (catalog?.streams ?? []).filter((entry) => state[keyOf(entry.stream)]?.required === true)
    .map(({ stream }) => ({ name: stream.name, ...(stream.namespace === undefined ? {} : { namespace: stream.namespace }) }));
}

function isFullRefreshReplacement(entry: ConfiguredAirbyteCatalog['streams'][number] | undefined): boolean {
  return entry?.sync_mode === 'full_refresh'
    && (entry.destination_sync_mode === 'overwrite' || entry.destination_sync_mode === 'append_dedup');
}

export function mappingRefreshBlocksSync(catalog: ConfiguredAirbyteCatalog | undefined): boolean {
  const state = revisions(catalog);
  return (catalog?.streams ?? []).some((entry) => (
    state[keyOf(entry.stream)]?.required === true && !isFullRefreshReplacement(entry)
  ));
}

export function assertMappingJobAllowed(
  current: ConfiguredAirbyteCatalog | undefined,
  snapshot: ConfiguredAirbyteCatalog | undefined,
  job: Pick<JobResource, 'jobType' | 'streamDescriptors' | 'refreshMode'>,
): void {
  if (current === undefined) return;
  const selected = job.jobType === 'sync' || job.streamDescriptors === undefined
    ? new Set((snapshot ?? current).streams.map((entry) => keyOf(entry.stream)))
    : new Set(job.streamDescriptors.map(keyOf));
  const currentState = revisions(current);
  const snapshotState = revisions(snapshot ?? current);
  const currentKeys = new Set(current.streams.map((entry) => keyOf(entry.stream)));
  for (const key of selected) {
    if (!currentKeys.has(key) || currentState[key]?.revision !== snapshotState[key]?.revision) {
      throw new ConfigurationError('Stream mappings changed after this job was prepared. Start a new job.');
    }
    const currentStream = current.streams.find((entry) => keyOf(entry.stream) === key);
    if (currentState[key]?.required
      && job.jobType !== 'clear' && job.jobType !== 'reset'
      && !(job.jobType === 'sync' && isFullRefreshReplacement(currentStream))
      && !(job.jobType === 'refresh' && job.refreshMode === 'remove_records')) {
      throw new ConfigurationError('Updated stream mappings or field selection require a clear or replacement refresh before syncing.');
    }
  }
}

export function completeMappingRefresh(
  current: ConfiguredAirbyteCatalog,
  snapshot: ConfiguredAirbyteCatalog | undefined,
  job: Pick<JobResource, 'jobType' | 'streamDescriptors' | 'refreshMode'>,
): ConfiguredAirbyteCatalog {
  if (!snapshot) return current;
  const selected = job.streamDescriptors === undefined
    ? new Set(snapshot.streams.map((entry) => keyOf(entry.stream))) : new Set(job.streamDescriptors.map(keyOf));
  const resetStreams = job.jobType === 'clear' || job.jobType === 'reset'
    || job.jobType === 'refresh' && job.refreshMode === 'remove_records';
  const replacementStreams = job.jobType === 'sync' && snapshot.streams.some((entry) => (
    selected.has(keyOf(entry.stream)) && isFullRefreshReplacement(entry)
  ));
  if (!resetStreams && !replacementStreams) return current;
  const state = revisions(current);
  const prepared = revisions(snapshot);
  const replaceable = new Set(snapshot.streams.filter(isFullRefreshReplacement).map((entry) => keyOf(entry.stream)));
  let changed = false;
  const next = { ...state };
  for (const key of selected) {
    const entry = state[key];
    const selectedRefreshComplete = resetStreams || replaceable.has(key);
    if (selectedRefreshComplete && entry?.required && entry.revision !== undefined
      && entry.revision === prepared[key]?.revision) {
      next[key] = { fingerprint: entry.fingerprint, revision: entry.revision };
      changed = true;
    }
  }
  return changed ? { ...current, [metadataKey]: next } : current;
}
