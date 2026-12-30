import { mkdir, mkdtemp, realpath, stat } from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { isAbsolute, join, relative, resolve, sep } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import type { ConnectorIPCOptions } from '../connectors/registry.js';
import { assertSeparateLocalFiles } from './local-files.js';
import { mergeConfiguration, validateConfiguration, requireSuccessfulCheck } from '../core/config.js';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { removeTemporaryDirectory } from '../core/temporary-directory.js';
import { TemporaryValueStore } from '../core/temporary-values.js';
import { reportCleanupWarning } from '../core/cleanup-warning.js';
import { isCompatibleDestinationSyncMode, preferredDestinationSyncMode } from '../core/sync-modes.js';
import { assertCanResetSelectedState, excludedSharedStateStreams, excludedSharedStreams } from '../core/state-reset.js';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../runtime/process-actor.js';
import { assertSupportedAirbyteProtocolVersion } from '../protocol/compatibility.js';
import {
  airbyteStateScope as stateScope,
  airbyteStateType as stateType,
  normalizeAirbyteStateSnapshot,
} from '../protocol/state.js';
import { assertAirbyteMessage, assertConfiguredAirbyteCatalog } from '../protocol/messages.js';
import { schemaAllowsPath, schemaDeclaresPath } from '../protocol/schema-path.js';
import type {
  AirbyteDestination,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteFailureType,
  AirbyteControlMessage,
  AirbyteMessage,
  AirbyteRecordMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteTraceEnvelope,
  AirbyteTraceMessage,
  AirbyteSyncMode,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  StreamDescriptor,
} from '../protocol/types.js';

export interface StateStore {
  localFilePath?: string;
  localFileLockPath?(): Promise<string>;
  acquireLock?(signal?: AbortSignal): Promise<() => void | Promise<void>>;
  load(): Promise<AirbyteStateMessage[] | undefined>;
  save(states: AirbyteStateMessage[]): Promise<void>;
}

export interface SyncMessageEvent {
  actor: 'source' | 'destination' | 'runtime';
  message: AirbyteMessage;
}

export interface SyncControlMessageEvent {
  actor: 'source' | 'destination';
  message: AirbyteControlMessage;
  configuration: JsonObject;
}

export interface SyncOptions {
  source: AirbyteSource;
  destination: AirbyteDestination;
  sourceConfig: JsonObject;
  destinationConfig: JsonObject;
  catalog?: ConfiguredAirbyteCatalog;
  /** Destination streams correspond to source streams in catalog order. */
  destinationCatalog?: ConfiguredAirbyteCatalog;
  stateResetStreams?: StreamDescriptor[];
  onStateResetComplete?: () => void | Promise<void>;
  /** Resume an initialized job, including a job recovered by a new worker. */
  resumeFromCheckpoint?: boolean;
  onInitialStateReady?: () => void | Promise<void>;
  disableSocketDataChannel?: boolean;
  socketCount?: number;
  /** Transform an independent copy of a source record, or return undefined to skip it. */
  transformRecord?: (record: AirbyteRecordMessage) => AirbyteRecordMessage | undefined;
  stateStore?: StateStore;
  attemptNumber?: number;
  signal?: AbortSignal;
  /** Observe a snapshot of each message. */
  onMessage?: (event: SyncMessageEvent) => void | Promise<void>;
  /** Receive a snapshot of a connector configuration update. */
  onControlMessage?: (event: SyncControlMessageEvent) => void | Promise<void>;
}

export interface SyncResult {
  status: 'SUCCEEDED';
  /** Socket totals include only records reported by checkpoints. */
  recordCountsScope?: 'checkpointed';
  recordsCommitted: number;
  recordsRejected: number;
  recordsRead: number;
  recordsPassedToDestination: number;
  checkpointsCommitted: number;
  startedAt: string;
  completedAt: string;
  catalog: ConfiguredAirbyteCatalog;
}

export interface SyncProgress {
  /** Socket totals include only records reported by checkpoints. */
  recordCountsScope?: 'checkpointed';
  recordsCommitted: number;
  recordsRejected: number;
  recordsRead: number;
  recordsPassedToDestination: number;
  checkpointsCommitted: number;
}

interface PendingCheckpoint {
  state: AirbyteStateMessage;
  destinationState: AirbyteStateMessage;
  recordsPassed: number | undefined;
}

export class SyncAttemptError extends SyncError {
  constructor(
    message: string,
    readonly progress: SyncProgress,
    failureType?: AirbyteFailureType,
    options?: ErrorOptions,
  ) {
    super(message, options, failureType);
  }
}

export function configureCatalog(
  discovered: { streams: ConfiguredAirbyteStream['stream'][] },
  destinationSpecification: ConnectorSpecification,
): ConfiguredAirbyteCatalog {
  const destinationModes = destinationSpecification.supported_destination_sync_modes?.length
    ? destinationSpecification.supported_destination_sync_modes
    : ['append' as const];

  const streams = discovered.streams.map((stream): ConfiguredAirbyteStream => {
    const sourceModes: AirbyteSyncMode[] = stream.supported_sync_modes?.length
      ? stream.supported_sync_modes
      : ['full_refresh'];
    const syncMode = sourceModes.includes('full_refresh') ? 'full_refresh' : sourceModes[0];
    if (!syncMode) throw new ConfigurationError(`Source stream ${stream.name} does not advertise a sync mode`);
    const destinationSyncMode = preferredDestinationSyncMode(syncMode, destinationModes);
    if (!destinationSyncMode) {
      throw new ConfigurationError(`Destination does not advertise a mode compatible with ${syncMode} stream ${stream.name}`);
    }

    const configured: ConfiguredAirbyteStream = {
      stream,
      sync_mode: syncMode,
      destination_sync_mode: destinationSyncMode,
    };
    if (syncMode === 'incremental' && !stream.source_defined_cursor) {
      if (stream.default_cursor_field?.length) {
        configured.cursor_field = stream.default_cursor_field;
      } else {
        throw new ConfigurationError(`Incremental stream ${stream.name} needs a default cursor field`);
      }
    }
    if (stream.source_defined_primary_key?.length) {
      configured.primary_key = stream.source_defined_primary_key;
    }
    return configured;
  });

  return { streams };
}

export function validateConfiguredCatalog(
  catalog: ConfiguredAirbyteCatalog,
  discovered: ConfiguredAirbyteCatalog['streams'][number]['stream'][],
  destinationSpecification: ConnectorSpecification,
): void {
  const knownStreams = new Map(discovered.map((stream) => [streamKey(stream.name, stream.namespace), stream]));
  const seenStreams = new Set<string>();
  const destinationModes = destinationSpecification.supported_destination_sync_modes?.length
    ? destinationSpecification.supported_destination_sync_modes
    : ['append' as const];

  for (const configured of catalog.streams) {
    const key = streamKey(configured.stream.name, configured.stream.namespace);
    const discoveredStream = knownStreams.get(key);
    if (!discoveredStream) throw new ConfigurationError(`Configured stream ${configured.stream.name} was not discovered`);
    if (seenStreams.has(key)) throw new ConfigurationError(`Configured stream ${configured.stream.name} appears more than once`);
    seenStreams.add(key);
    validateGenerationId(configured.generation_id, 'generation_id', configured.stream.name);
    validateGenerationId(configured.minimum_generation_id, 'minimum_generation_id', configured.stream.name);
    validateGenerationId(configured.sync_id, 'sync_id', configured.stream.name);
    if (typeof configured.generation_id === 'number'
      && typeof configured.minimum_generation_id === 'number'
      && configured.minimum_generation_id > configured.generation_id) {
      throw new ConfigurationError(
        `minimum_generation_id for stream ${configured.stream.name} cannot exceed generation_id`,
      );
    }
    const supportedModes = discoveredStream.supported_sync_modes?.length
      ? discoveredStream.supported_sync_modes
      : ['full_refresh'];
    if (!supportedModes.includes(configured.sync_mode)) {
      throw new ConfigurationError(`Source stream ${configured.stream.name} does not support ${configured.sync_mode}`);
    }
    if (configured.sync_mode === 'incremental'
      && !discoveredStream.source_defined_cursor
      && !configured.cursor_field?.length) {
      throw new ConfigurationError(`Incremental stream ${configured.stream.name} needs a cursor field`);
    }
    if (configured.sync_mode === 'incremental' && !discoveredStream.source_defined_cursor
      && configured.cursor_field?.length) {
      validateStreamFieldPath(configured, discoveredStream, configured.cursor_field, 'Cursor field');
    }
    if (!destinationModes.includes(configured.destination_sync_mode)) {
      throw new ConfigurationError(`Destination does not support ${configured.destination_sync_mode}`);
    }
    if (!isCompatibleDestinationSyncMode(configured.sync_mode, configured.destination_sync_mode)) {
      throw new ConfigurationError(`Destination mode ${configured.destination_sync_mode} is incompatible with ${configured.sync_mode} stream ${configured.stream.name}`);
    }
    if (configured.destination_sync_mode === 'append_dedup'
      || configured.destination_sync_mode === 'update'
      || configured.destination_sync_mode === 'soft_delete') {
      const primaryKey = configured.primary_key?.length
        ? configured.primary_key : configured.stream.source_defined_primary_key;
      if (!primaryKey?.length) {
        throw new ConfigurationError(
          `Destination sync mode ${configured.destination_sync_mode} for stream ${configured.stream.name} needs a primary key`,
        );
      }
      for (const path of primaryKey) {
        const sourceDefined = discoveredStream.source_defined_primary_key?.some((sourcePath) => (
          sourcePath.length === path.length && sourcePath.every((field, index) => field === path[index])
        ));
        validateStreamFieldPath(configured, discoveredStream, path, 'Primary key', sourceDefined);
      }
    }
  }
}

function validateStreamFieldPath(
  configured: ConfiguredAirbyteStream,
  discovered: ConfiguredAirbyteStream['stream'],
  path: string[],
  label: string,
  sourceDefined = false,
): void {
  const acceptsPath = sourceDefined ? schemaAllowsPath : schemaDeclaresPath;
  if (!acceptsPath(discovered.json_schema, path)) {
    throw new ConfigurationError(`${label} ${JSON.stringify(path)} is not declared in discovered stream ${discovered.name}`);
  }
  if (!acceptsPath(configured.stream.json_schema, path)) {
    throw new ConfigurationError(`${label} ${JSON.stringify(path)} is not included in configured stream ${discovered.name}`);
  }
}

function validateGenerationId(value: number | null | undefined, field: string, streamName: string): void {
  if (value === undefined || value === null) return;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(`${field} for stream ${streamName} must be a non-negative safe integer or null`);
  }
}

function validateDestinationRouting(
  source: ConfiguredAirbyteCatalog,
  destination: ConfiguredAirbyteCatalog,
  specification: ConnectorSpecification,
  hasTransform: boolean,
): { routes: Map<string, StreamDescriptor>; targets: Set<string> } {
  if (source.streams.length !== destination.streams.length) {
    throw new ConfigurationError('Destination catalog must correspond to the source catalog in stream order');
  }
  const modes = specification.supported_destination_sync_modes?.length
    ? specification.supported_destination_sync_modes
    : ['append' as const];
  const targets = new Set<string>();
  const routes = new Map<string, StreamDescriptor>();
  for (const [index, configured] of source.streams.entries()) {
    const target = destination.streams[index]!;
    const sourceKey = streamKey(configured.stream.name, configured.stream.namespace);
    const targetKey = streamKey(target.stream.name, target.stream.namespace);
    if (targets.has(targetKey)) {
      throw new ConfigurationError(`Duplicate destination stream ${target.stream.name}`);
    }
    if (!hasTransform && sourceKey !== targetKey) {
      throw new ConfigurationError(`Destination stream ${target.stream.name} requires a record transform`);
    }
    if (!modes.includes(target.destination_sync_mode)) {
      throw new ConfigurationError(`Destination does not support destination sync mode ${target.destination_sync_mode}`);
    }
    if (!isCompatibleDestinationSyncMode(configured.sync_mode, target.destination_sync_mode)) {
      throw new ConfigurationError(`Destination mode ${target.destination_sync_mode} is incompatible with ${configured.sync_mode} stream ${configured.stream.name}`);
    }
    if ((target.destination_sync_mode === 'append_dedup' || target.destination_sync_mode === 'update'
      || target.destination_sync_mode === 'soft_delete')
      && !target.primary_key?.length && !target.stream.source_defined_primary_key?.length) {
      throw new ConfigurationError(`Destination stream ${target.stream.name} needs a primary key`);
    }
    targets.add(targetKey);
    routes.set(sourceKey, {
      name: target.stream.name,
      ...(target.stream.namespace === undefined ? {} : { namespace: target.stream.namespace }),
    });
  }
  return { routes, targets };
}

function routeCheckpointToDestination(
  state: AirbyteStateMessage, routes: Map<string, StreamDescriptor> | undefined,
): AirbyteStateMessage {
  if (routes === undefined) return state;
  const route = (descriptor: StreamDescriptor): StreamDescriptor | undefined => {
    const target = routes.get(streamKey(descriptor.name, descriptor.namespace));
    if (target === undefined) return undefined;
    if (descriptor.name === target.name && (descriptor.namespace ?? null) === (target.namespace ?? null)) return descriptor;
    const mapped = { ...descriptor, name: target.name };
    if (target.namespace === undefined) delete mapped.namespace;
    else mapped.namespace = target.namespace;
    return mapped;
  };
  if (stateType(state) === 'STREAM' && state.stream) {
    const descriptor = route(state.stream.stream_descriptor);
    if (descriptor === undefined) throw new SyncError('Source checkpoint has no destination stream');
    return { ...state, stream: { ...state.stream, stream_descriptor: descriptor } };
  }
  if (stateType(state) === 'GLOBAL' && state.global) {
    const streamStates = state.global.stream_states.flatMap((entry) => {
      const descriptor = route(entry.stream_descriptor);
      return descriptor === undefined ? [] : [{ ...entry, stream_descriptor: descriptor }];
    });
    return { ...state, global: { ...state.global, stream_states: streamStates } };
  }
  return state;
}

function streamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function checkpointKey(scope: string, sequence: number): string {
  return `${scope}\u0000${sequence}`;
}

function resetFullRefreshStateForNewJob(
  states: AirbyteStateMessage[],
  catalog: ConfiguredAirbyteCatalog,
  discoveredStreams: Set<string>,
  stateResetStreams?: StreamDescriptor[],
): AirbyteStateMessage[] {
  const configuredStreams = configuredStreamsByKey(catalog);
  const explicitlyReset = new Set(stateResetStreams?.map((descriptor) => streamKey(
    descriptor.name,
    descriptor.namespace,
  )) ?? []);
  const isResetStream = (configured: ConfiguredAirbyteStream): boolean => (
    configured.sync_mode === 'full_refresh'
    || explicitlyReset.has(streamKey(configured.stream.name, configured.stream.namespace))
  );
  if (![...configuredStreams.values()].some(isResetStream)) return states;

  const allStreamsReset = catalog.streams.length > 0 && catalog.streams.every(isResetStream);
  const allStreamsExplicitlyReset = stateResetStreams === undefined
    ? allStreamsReset
    : catalog.streams.length > 0 && catalog.streams.every((configured) => (
      explicitlyReset.has(streamKey(configured.stream.name, configured.stream.namespace))
    ));
  if (stateResetStreams !== undefined) {
    assertCanResetSelectedState(states, allStreamsExplicitlyReset);
  } else if (!allStreamsReset && catalog.streams.some((configured) => (
    configured.sync_mode === 'full_refresh' && configured.stream.is_resumable === true
  ))) {
    // A shared cursor cannot be cleared for a new resumable stream without also resetting incremental streams.
    if (states.some((state) => (stateType(state) === 'LEGACY' && state.data != null)
      || (state.type === 'GLOBAL' && state.global?.shared_state != null))) {
      throw new ConfigurationError(
        'Shared state cannot reset a resumable full refresh independently of incremental streams. Use per-stream state or separate connections.',
      );
    }
  }
  if (allStreamsReset && states.some((state) => stateType(state) === 'LEGACY' && hasCheckpointData(state))
    && [...discoveredStreams].some((key) => !configuredStreams.has(key))) {
    throw new ConfigurationError(
      'A full refresh cannot reset LEGACY state while streams are deselected. Reset all connection state to continue.',
    );
  }
  if (allStreamsReset && states.some((state) => state.type === 'GLOBAL' && state.global?.shared_state != null)) {
    const hasUnselectedState = states.some((state) => state.type === 'GLOBAL' && (
      excludedSharedStreams(state).some((key) => !configuredStreams.has(key))
      || state.global?.stream_states.some((entry) => entry.stream_state != null
        && !configuredStreams.has(streamKey(entry.stream_descriptor.name, entry.stream_descriptor.namespace)))
    ));
    if (hasUnselectedState || [...discoveredStreams].some((key) => !configuredStreams.has(key))) {
      throw new ConfigurationError(
        'A full refresh cannot reset shared GLOBAL state while deselected streams have checkpoints. Reset all connection state to continue.',
      );
    }
    return [];
  }

  if (states.some((state) => state.type === 'GLOBAL')) {
    return states.map((state) => updateGlobalStreamState(
      state,
      configuredStreams,
      (configured) => !isResetStream(configured),
    ));
  }
  if (states.some((state) => stateType(state) !== 'STREAM')) {
    if (stateResetStreams !== undefined) {
      if (!allStreamsExplicitlyReset) {
        throw new ConfigurationError(
          'Selected stream refresh requires a source that supports per-stream or global state',
        );
      }
      return [];
    }
    return catalog.streams.some((configured) => configured.sync_mode === 'incremental') ? states : [];
  }

  return states.filter((state) => {
    const descriptor = state.stream?.stream_descriptor;
    const configured = descriptor === undefined
      ? undefined
      : configuredStreams.get(streamKey(descriptor.name, descriptor.namespace));
    return !configured || !isResetStream(configured);
  });
}

function configuredStreamsByKey(
  catalog: ConfiguredAirbyteCatalog,
): Map<string, ConfiguredAirbyteStream> {
  return new Map(catalog.streams.map((configured) => [
    streamKey(configured.stream.name, configured.stream.namespace),
    configured,
  ]));
}

function updateGlobalStreamState(
  state: AirbyteStateMessage,
  configuredStreams: Map<string, ConfiguredAirbyteStream>,
  shouldUseStreamState: (configured: ConfiguredAirbyteStream) => boolean,
): AirbyteStateMessage {
  const global = state.global;
  if (state.type !== 'GLOBAL' || !global) return state;

  return {
    ...state,
    global: {
      ...global,
      stream_states: global.stream_states.map((streamState) => {
        const descriptor = streamState.stream_descriptor;
        const configured = configuredStreams.get(streamKey(descriptor.name, descriptor.namespace));
        if (!configured || shouldUseStreamState(configured)) return streamState;
        return { ...streamState, stream_state: null };
      }),
    },
  };
}

function stateForAttempt(
  states: AirbyteStateMessage[],
  catalog: ConfiguredAirbyteCatalog,
  destinationCatalog: ConfiguredAirbyteCatalog,
  resumeFromCheckpoint: boolean,
): AirbyteStateMessage[] {
  if (!states.some(hasCheckpointData)) return [];
  states = states.map((state) => {
    const sourceState = { ...state };
    delete sourceState[excludedSharedStateStreams];
    return sourceState;
  });

  const restartStreams = new Set<string>();
  if (resumeFromCheckpoint) {
    if (catalog.streams.length !== destinationCatalog.streams.length) {
      throw new ConfigurationError('Destination catalog must correspond to the source catalog in stream order');
    }
    for (const [index, configured] of catalog.streams.entries()) {
      const mode = destinationCatalog.streams[index]!.destination_sync_mode;
      if (configured.sync_mode === 'full_refresh' && (mode === 'overwrite' || mode === 'append_dedup')) {
        restartStreams.add(streamKey(configured.stream.name, configured.stream.namespace));
      }
    }
  }
  const needsRestart = (configured: ConfiguredAirbyteStream): boolean =>
    restartStreams.has(streamKey(configured.stream.name, configured.stream.namespace));
  const hasResumableReplacement = catalog.streams.some((configured) =>
    configured.stream.is_resumable === true && needsRestart(configured));
  const hasOtherStateConsumers = catalog.streams.some((configured) =>
    !needsRestart(configured) && (configured.sync_mode === 'incremental' || configured.stream.is_resumable === true));
  if (hasResumableReplacement && states.some((state) => stateType(state) !== 'STREAM')) {
    if (!hasOtherStateConsumers) return [];
    if (states.some((state) => stateType(state) === 'LEGACY' || state.global?.shared_state != null)) {
      throw new ConfigurationError(
        'A replacement full refresh cannot restart alongside other streams with shared state. Use per-stream state to retry.',
      );
    }
  }

  const hasIncrementalStream = catalog.streams.some((configured) => configured.sync_mode === 'incremental');
  if (states.some((state) => state.type === 'GLOBAL')) {
    const hasResumableFullRefreshRetry = resumeFromCheckpoint
      && catalog.streams.some((configured) => configured.sync_mode === 'full_refresh'
        && configured.stream.is_resumable === true);
    if (!hasIncrementalStream && !hasResumableFullRefreshRetry) return [];
    const configuredStreams = configuredStreamsByKey(catalog);
    const selectedStates = states.map((state) => updateGlobalStreamState(
      state,
      configuredStreams,
      (configured) => configured.sync_mode === 'incremental'
        || resumeFromCheckpoint && configured.stream.is_resumable === true && !needsRestart(configured),
    )).map((state) => state.global == null ? state : {
      ...state,
      global: { ...state.global, stream_states: state.global.stream_states.filter((entry) => (
        configuredStreams.has(streamKey(entry.stream_descriptor.name, entry.stream_descriptor.namespace))
      )) },
    });
    return selectedStates.some(hasCheckpointData) ? selectedStates : [];
  }
  if (states.some((state) => stateType(state) !== 'STREAM')) {
    if (hasIncrementalStream) return states;
    const allStreamsAreResumableFullRefresh = catalog.streams.length > 0
      && catalog.streams.every((configured) => configured.sync_mode === 'full_refresh'
        && configured.stream.is_resumable === true);
    return resumeFromCheckpoint && allStreamsAreResumableFullRefresh ? states : [];
  }

  const configuredStreams = configuredStreamsByKey(catalog);
  return states.filter((state) => {
    const descriptor = state.stream?.stream_descriptor;
    if (!descriptor) return true;
    const configured = configuredStreams.get(streamKey(descriptor.name, descriptor.namespace));
    if (!configured) return false;
    if (configured.sync_mode === 'incremental') return true;
    return resumeFromCheckpoint && configured.stream.is_resumable === true && !needsRestart(configured);
  });
}

function mergeAcknowledgedState(
  states: AirbyteStateMessage[],
  state: AirbyteStateMessage,
  selectedStreams: Set<string>,
  discoveredStreams: Set<string>,
): AirbyteStateMessage[] {
  if (stateType(state) === 'LEGACY') {
    const previous = states.find((entry) => stateType(entry) === 'LEGACY');
    return [trackSharedStateStreams(previous, state, !isDeepStrictEqual(previous?.data, state.data),
      selectedStreams, discoveredStreams)];
  }
  if (state.type !== 'GLOBAL' || !state.global) return mergeStateSnapshot(states, state);
  const previousState = states.find((entry) => entry.type === 'GLOBAL');
  const previous = previousState?.global?.stream_states ?? [];
  const isSelected = (entry: typeof previous[number]): boolean => selectedStreams.has(streamKey(
    entry.stream_descriptor.name, entry.stream_descriptor.namespace,
  ));
  const merged = trackSharedStateStreams(previousState, state,
    !isDeepStrictEqual(previousState?.global?.shared_state, state.global.shared_state), selectedStreams, discoveredStreams);
  return [{
    ...merged,
    global: {
      ...state.global,
      stream_states: [...state.global.stream_states.filter(isSelected), ...previous.filter((entry) => !isSelected(entry))],
    },
  }];
}

function trackSharedStateStreams(
  previous: AirbyteStateMessage | undefined,
  state: AirbyteStateMessage,
  advanced: boolean,
  selectedStreams: Set<string>,
  discoveredStreams: Set<string>,
): AirbyteStateMessage {
  const excluded = new Set(previous === undefined ? [] : excludedSharedStreams(previous));
  if (advanced) {
    // A shared cursor can advance past data for streams outside this sync.
    for (const key of discoveredStreams) if (!selectedStreams.has(key)) excluded.add(key);
  }
  const merged = { ...state };
  delete merged[excludedSharedStateStreams];
  if (excluded.size > 0) merged[excludedSharedStateStreams] = [...excluded];
  return merged;
}

function mergeStateSnapshot(
  states: AirbyteStateMessage[],
  state: AirbyteStateMessage,
): AirbyteStateMessage[] {
  const type = stateType(state);
  if (type !== 'STREAM') return [state];

  const descriptor = state.stream?.stream_descriptor;
  if (!descriptor) throw new SyncError('A STREAM state must include its stream descriptor');
  if (states.some((entry) => stateType(entry) !== 'STREAM')) return [state];

  const index = states.findIndex((entry) => {
    const entryDescriptor = entry.stream?.stream_descriptor;
    return entryDescriptor !== undefined
      && entryDescriptor.name === descriptor.name
      && (entryDescriptor.namespace ?? null) === (descriptor.namespace ?? null);
  });
  if (index < 0) return [...states, state];
  const snapshot = [...states];
  snapshot[index] = state;
  return snapshot;
}

function hasCheckpointData(state: AirbyteStateMessage): boolean {
  switch (stateType(state)) {
    case 'STREAM': return state.stream?.stream_state != null;
    case 'GLOBAL': return state.global?.shared_state != null
      || state.global?.stream_states.some((stream) => stream.stream_state != null) === true;
    case 'LEGACY': return state.data != null;
  }
}

export async function runLocalSync(options: SyncOptions): Promise<SyncResult> {
  throwIfAborted(options.signal);
  await assertSeparateLocalFiles([
    { role: 'source', path: options.source.localFilePath?.(options.sourceConfig) },
    { role: 'destination', path: options.destination.localFilePath?.(options.destinationConfig) },
    { role: 'destination lock', path: await options.destination.localFileLockPath?.(options.destinationConfig) },
    { role: 'state', path: options.stateStore?.localFilePath },
    { role: 'state lock', path: await options.stateStore?.localFileLockPath?.() },
  ]);
  const release = await options.stateStore?.acquireLock?.(options.signal);
  try {
    return await runLocalSyncWithLock(options);
  } finally {
    try {
      await release?.();
    } catch (error) {
      const reason = typeof error === 'object' && error !== null && 'code' in error
        ? String(error.code)
        : error instanceof Error ? error.name : 'unknown error';
      await reportCleanupWarning(
        `Could not release the state lock (${reason}). Check the state store before starting another sync.`,
        syncCleanupWarningListener(options),
      );
    }
  }
}

function syncCleanupWarningListener(options: SyncOptions): ((message: string) => Promise<void>) | undefined {
  const onMessage = options.onMessage;
  if (onMessage === undefined) return undefined;
  return async (message) => {
    await onMessage({ actor: 'runtime', message: { type: 'LOG', log: { level: 'WARN', message } } });
  };
}

async function runLocalSyncWithLock(options: SyncOptions): Promise<SyncResult> {
  validateSocketCount(options.socketCount);
  const attemptNumber = options.attemptNumber ?? 1;
  if (!Number.isSafeInteger(attemptNumber) || attemptNumber < 1) {
    throw new TypeError('Sync attempt number must be a positive integer');
  }
  const started = new Date();
  throwIfAborted(options.signal);
  const sourceSpecification = await options.source.spec(options.signal);
  assertAirbyteMessage({ type: 'SPEC', spec: sourceSpecification }, 'Source specification');
  assertSupportedAirbyteProtocolVersion(sourceSpecification, 'Source');
  throwIfAborted(options.signal);
  const destinationSpecification = await options.destination.spec(options.signal);
  assertAirbyteMessage({ type: 'SPEC', spec: destinationSpecification }, 'Destination specification');
  assertSupportedAirbyteProtocolVersion(destinationSpecification, 'Destination');
  throwIfAborted(options.signal);
  validateConfiguration(sourceSpecification, options.sourceConfig);
  validateConfiguration(destinationSpecification, options.destinationConfig);
  const sourceCheck = await options.source.check(options.sourceConfig, options.signal);
  assertAirbyteMessage({ type: 'CONNECTION_STATUS', connectionStatus: sourceCheck }, 'Source connection check');
  requireSuccessfulCheck(sourceCheck, 'Source');
  throwIfAborted(options.signal);
  const destinationCheck = await options.destination.check(options.destinationConfig, options.signal);
  assertAirbyteMessage(
    { type: 'CONNECTION_STATUS', connectionStatus: destinationCheck },
    'Destination connection check',
  );
  requireSuccessfulCheck(destinationCheck, 'Destination');
  throwIfAborted(options.signal);

  const discovered = await options.source.discover(options.sourceConfig, options.signal);
  assertAirbyteMessage({ type: 'CATALOG', catalog: discovered }, 'Source discovery catalog');
  throwIfAborted(options.signal);
  const configuredCatalog = options.catalog
    ?? configureCatalog(discovered, destinationSpecification);
  const destinationCatalog = options.destinationCatalog ?? configuredCatalog;
  assertConfiguredAirbyteCatalog(configuredCatalog, 'Sync catalog');
  assertConfiguredAirbyteCatalog(destinationCatalog, 'Destination catalog');
  validateConfiguredCatalog(configuredCatalog, discovered.streams, destinationSpecification);
  const routing = options.destinationCatalog === undefined ? undefined : validateDestinationRouting(
    configuredCatalog, destinationCatalog, destinationSpecification, options.transformRecord !== undefined,
  );
  const destinationRoutes = routing?.routes;
  const selectedStreams = new Set(configuredCatalog.streams.map((stream) => (
    streamKey(stream.stream.name, stream.stream.namespace)
  )));
  const destinationStreams = routing?.targets ?? selectedStreams;
  const discoveredStreams = new Set(discovered.streams.map((stream) => streamKey(stream.name, stream.namespace)));

  const initialState = await options.stateStore?.load();
  throwIfAborted(options.signal);
  let committedStates = normalizeAirbyteStateSnapshot(structuredClone(initialState ?? []));
  if (committedStates.some((state) => excludedSharedStreams(state).some((key) => selectedStreams.has(key)))) {
    throw new ConfigurationError(
      'A reselected stream shares a cursor that advanced while it was deselected. Reset all connection state before syncing.',
    );
  }
  const resumeFromCheckpoint = options.resumeFromCheckpoint ?? attemptNumber > 1;
  if (!resumeFromCheckpoint || options.stateResetStreams !== undefined) {
    const resetStates = resetFullRefreshStateForNewJob(
      committedStates,
      configuredCatalog,
      discoveredStreams,
      options.stateResetStreams,
    );
    if (!isDeepStrictEqual(resetStates, committedStates)) {
      await options.stateStore?.save(structuredClone(resetStates));
      committedStates = resetStates;
    }
    if (options.stateResetStreams !== undefined) {
      await options.onStateResetComplete?.();
    }
    await options.onInitialStateReady?.();
  }
  const sourceState = stateForAttempt(committedStates, configuredCatalog, destinationCatalog, resumeFromCheckpoint);
  const savedState = committedStates.find(hasCheckpointData)
    ?? committedStates.find((state) => excludedSharedStreams(state).length > 0);
  const savedStateType = savedState === undefined ? undefined : stateType(savedState);
  const syncController = new AbortController();
  const syncSignal = options.signal === undefined
    ? syncController.signal
    : AbortSignal.any([options.signal, syncController.signal]);
  const allFileStreamsExcludeFiles = allConfiguredFileStreamsExcludeFiles(configuredCatalog);
  const fileTransferRequired = requiresFileTransfer(options, configuredCatalog);
  // Socket records bypass the runtime's stream-selection filter.
  const hasUnselectedStreams = [...discoveredStreams].some((key) => !selectedStreams.has(key));
  const dataChannelFormat = socketDataChannelFormat(options, fileTransferRequired, hasUnselectedStreams);
  const socketCount = dataChannelFormat === undefined
    ? undefined
    : selectedSocketCount(options);
  const needsFileTransferWorkspace = fileTransferRequired
    || (!allFileStreamsExcludeFiles
      && dataChannelFormat === undefined
      && (options.source instanceof ProcessAirbyteSource
        || options.destination instanceof ProcessAirbyteDestination));
  let fileTransfer: AirbyteFileTransferConfig | undefined;
  let dataChannel: AirbyteDataChannelConfig | undefined;
  using pendingStates = new TemporaryValueStore<PendingCheckpoint>();
  const recordsSinceCheckpointByStream = new Map<string, number>();
  const nextSourceStateSequence = new Map<string, number>();
  const nextDestinationStateSequence = new Map<string, number>();
  let sourceCheckpointCount = 0;
  let recordsCommitted = 0;
  let recordsRejected = 0;
  let recordsRead = 0;
  let recordsPassedToDestination = 0;
  let checkpointsCommitted = 0;
  let sourceCompleted = false;
  let emittedStateType: 'STREAM' | 'GLOBAL' | 'LEGACY' | undefined;
  let sourceConfiguration = structuredClone(options.sourceConfig);
  let destinationConfiguration = structuredClone(options.destinationConfig);
  let syncCompleted = false;
  let traceFailure: SyncError | undefined;

  const observeTrace = async (actor: 'source' | 'destination', message: AirbyteTraceEnvelope): Promise<void> => {
    // A connector may catch a callback rejection. Never accept another acknowledgement after a fatal trace.
    traceFailure ??= actor === 'source'
      ? traceSyncError('Source', message.trace, selectedStreams)
      : traceSyncError('Destination', message.trace, destinationStreams);
    await options.onMessage?.({ actor, message: structuredClone(message) });
    if (traceFailure) throw traceFailure;
  };

  const sourceMessages = async function* (): AsyncGenerator<AirbyteMessage> {
    const messages = await options.source.read(
      sourceConfiguration,
      configuredCatalog,
      // A source may advance nested cursors in place before the destination acknowledges them.
      sourceState.length > 0 ? structuredClone(sourceState) : undefined,
      syncSignal,
      dataChannel,
      fileTransfer,
    );
    // JavaScript sources can also return a synchronous iterable.
    const iterator = messages[Symbol.asyncIterator]?.();
    const input = iterator === undefined ? messages : {
      [Symbol.asyncIterator]() { return this; },
      next: () => iterator.next(),
      async return() {
        // A source may wait for its signal while closing an unfinished stream.
        syncController.abort(new SyncError('Source stream closed before completion'));
        return iterator.return ? iterator.return() : { done: true as const, value: undefined };
      },
    };
    for await (const incoming of input) {
      if (traceFailure) throw traceFailure;
      throwIfAborted(syncSignal);
      assertAirbyteMessage(incoming, 'Source');
      if (incoming.type === 'TRACE') {
        await observeTrace('source', incoming);
        continue;
      }
      // Sources may reuse message objects while destinations buffer earlier records.
      const message = structuredClone(incoming);
      const sourceCheckpoint = message.type === 'STATE' ? message.state : undefined;
      if (message.type === 'RECORD') {
        if (dataChannel) {
          throw new SyncError('Source emitted a RECORD message on STDIO while using the SOCKET data channel');
        }
        recordsRead += 1;
      }
      await options.onMessage?.({
        actor: 'source',
        message: structuredClone(message),
      });
      if (message.type === 'RECORD') {
        if (!selectedStreams.has(streamKey(message.record.stream, message.record.namespace))) continue;
        const sourceStream = message.record.stream;
        const key = streamKey(message.record.stream, message.record.namespace);
        const transformedRecord = options.transformRecord
          ? options.transformRecord(message.record)
          : message.record;
        if (transformedRecord === undefined) continue;
        const transformedMessage = { ...message, record: transformedRecord };
        assertAirbyteMessage(transformedMessage, 'Record transform');
        const target = destinationRoutes?.get(key);
        const targetKey = target === undefined ? key : streamKey(target.name, target.namespace);
        if ((destinationRoutes !== undefined && target === undefined)
          || targetKey !== streamKey(transformedRecord.stream, transformedRecord.namespace)) {
          throw new SyncError(`Record transform routed ${sourceStream} to an unexpected destination stream`);
        }
        await validateStagedFileReference(transformedRecord, fileTransfer);
        recordsPassedToDestination += 1;
        recordsSinceCheckpointByStream.set(key, (recordsSinceCheckpointByStream.get(key) ?? 0) + 1);
        yield transformedMessage;
      } else if (message.type === 'STATE') {
        // Keep the source checkpoint independent of objects passed to callbacks and destinations.
        const checkpointState = sourceCheckpoint!;
        const currentStateType = stateType(checkpointState);
        if (emittedStateType !== undefined && emittedStateType !== currentStateType) {
          throw new SyncError('Source changed state type during a sync');
        }
        emittedStateType = currentStateType;
        const descriptor = currentStateType === 'STREAM' ? checkpointState.stream?.stream_descriptor : undefined;
        if (descriptor !== undefined && !selectedStreams.has(streamKey(descriptor.name, descriptor.namespace))) {
          continue;
        }
        if (savedStateType !== undefined && savedStateType !== currentStateType) {
          throw new ConfigurationError(
            `Source changed checkpoint type from ${savedStateType} to ${currentStateType}. Reset all connection state before syncing.`,
          );
        }
        // Socket records bypass this process. An omitted count is unknown, even on an empty checkpoint.
        const recordsPassed = dataChannel
          ? checkpointCount(checkpointState.sourceStats?.recordCount, 'sourceStats.recordCount')
          : snapshotCheckpointRecords(checkpointState, recordsSinceCheckpointByStream);
        if (dataChannel && recordsPassed !== undefined) {
          recordsRead += recordsPassed;
          recordsPassedToDestination += recordsPassed;
        }
        const routedState = routeCheckpointToDestination(checkpointState, destinationRoutes);
        const adjustCount = recordsPassed !== undefined && dataChannel === undefined
          && (options.transformRecord !== undefined || hasUnselectedStreams);
        const destinationState = adjustCount ? {
          ...routedState,
          sourceStats: { ...routedState.sourceStats, recordCount: recordsPassed },
        } : routedState;
        const scope = stateScope(destinationState);
        const sequence = nextSourceStateSequence.get(scope) ?? 0;
        nextSourceStateSequence.set(scope, sequence + 1);
        pendingStates.set(checkpointKey(scope, sequence), {
          state: checkpointState,
          destinationState,
          recordsPassed,
        });
        sourceCheckpointCount += 1;
        yield { ...message, state: structuredClone(destinationState) };
      } else if (message.type === 'CONTROL') {
        const update = message.control.connectorConfig?.config;
        if (update) {
          sourceConfiguration = mergeConfiguration(sourceConfiguration, update);
          validateConfiguration(sourceSpecification, sourceConfiguration);
          await options.onControlMessage?.(structuredClone({
            actor: 'source',
            message: message.control,
            configuration: sourceConfiguration,
          }));
        }
      } else if (message.type !== 'LOG') {
        throw new SyncError(`Source emitted ${message.type} during read`);
      }
    }
    sourceCompleted = true;
  };

  try {
    if (needsFileTransferWorkspace) fileTransfer = await createFileTransferWorkspace();
    if (dataChannelFormat !== undefined) {
      dataChannel = await createSocketDataChannel(dataChannelFormat, syncSignal, socketCount);
    }
    const acknowledgements = await options.destination.write(
      destinationConfiguration,
      destinationCatalog,
      sourceMessages(),
      async (message) => {
        throwIfAborted(syncSignal);
        assertAirbyteMessage(message, 'Destination');
        if (message.type === 'STATE') return;
        if (message.type === 'CONTROL') {
          await options.onMessage?.({ actor: 'destination', message: structuredClone(message) });
          const update = message.control.connectorConfig?.config;
          if (update) {
            destinationConfiguration = mergeConfiguration(destinationConfiguration, update);
            validateConfiguration(destinationSpecification, destinationConfiguration);
            await options.onControlMessage?.(structuredClone({
              actor: 'destination',
              message: message.control,
              configuration: destinationConfiguration,
            }));
          }
          return;
        }
        if (message.type === 'TRACE') return observeTrace('destination', message);
        if (message.type === 'LOG') {
          await options.onMessage?.({ actor: 'destination', message: structuredClone(message) });
          return;
        }
        throw new SyncError(`Destination emitted ${message.type} during write`);
      },
      syncSignal,
      dataChannel,
      fileTransfer,
    );

    for await (const acknowledgement of acknowledgements) {
      if (traceFailure) throw traceFailure;
      const state = structuredClone(acknowledgement);
      assertAirbyteMessage({ type: 'STATE', state }, 'Destination state acknowledgement');
      const scope = stateScope(state);
      const sequence = nextDestinationStateSequence.get(scope) ?? 0;
      const checkpoint = checkpointKey(scope, sequence);
      const expected = pendingStates.get(checkpoint);
      if (!expected) {
        throw new SyncError('Destination committed a state that was not emitted or returned states out of order');
      }
      if (!isDeepStrictEqual(sourceStateFields(state), sourceStateFields(expected.destinationState))) {
        throw new SyncError('Destination returned a state different from the source checkpoint');
      }
      const reported = checkpointCount(state.destinationStats?.recordCount, 'destinationStats.recordCount');
      const rejected = checkpointCount(state.destinationStats?.rejectedRecordCount, 'destinationStats.rejectedRecordCount') ?? 0;
      if (reported !== undefined && expected.recordsPassed !== undefined && reported !== expected.recordsPassed) {
        throw new SyncError(`Checkpoint destinationStats.recordCount was ${reported}, expected ${expected.recordsPassed}`);
      }
      const recordsAtCheckpoint = reported ?? expected.recordsPassed;
      if (recordsAtCheckpoint !== undefined && rejected > recordsAtCheckpoint) {
        throw new SyncError(`Checkpoint destinationStats.rejectedRecordCount was ${rejected}, expected at most ${recordsAtCheckpoint}`);
      }
      recordsRejected += rejected;
      if (recordsAtCheckpoint !== undefined) recordsCommitted += recordsAtCheckpoint - rejected;
      const acknowledgedSourceState = { ...expected.state };
      delete acknowledgedSourceState.destinationStats;
      if (state.destinationStats !== undefined) acknowledgedSourceState.destinationStats = state.destinationStats;
      const updatedStates = mergeAcknowledgedState(
        committedStates,
        acknowledgedSourceState,
        selectedStreams,
        discoveredStreams,
      );
      await options.stateStore?.save(structuredClone(updatedStates));
      committedStates = updatedStates;
      checkpointsCommitted += 1;
      pendingStates.delete(checkpoint);
      nextDestinationStateSequence.set(scope, sequence + 1);
      await options.onMessage?.({ actor: 'destination', message: { type: 'STATE', state: structuredClone(state) } });
    }

    if (traceFailure) throw traceFailure;
    throwIfAborted(options.signal);
    if (!sourceCompleted) throw new SyncError('Destination finished before consuming the complete source stream');
    if (checkpointsCommitted !== sourceCheckpointCount) {
      throw new SyncError(`Destination acknowledged ${checkpointsCommitted} of ${sourceCheckpointCount} source checkpoints`);
    }

    const recordsAfterLastCheckpoint = [...recordsSinceCheckpointByStream.values()]
      .reduce((total, count) => total + count, 0);
    recordsCommitted += recordsAfterLastCheckpoint;
    const result: SyncResult = {
      status: 'SUCCEEDED',
      ...(dataChannel === undefined ? {} : { recordCountsScope: 'checkpointed' }),
      recordsCommitted,
      recordsRejected,
      recordsRead,
      recordsPassedToDestination,
      checkpointsCommitted,
      startedAt: started.toISOString(),
      completedAt: new Date().toISOString(),
      catalog: destinationCatalog,
    };
    syncCompleted = true;
    return result;
  } catch (error) {
    if (error instanceof SyncAttemptError) throw error;
    const failureType = error instanceof ConfigurationError
      ? 'config_error'
      : error instanceof SyncError ? error.failureType : undefined;
    throw new SyncAttemptError(
      error instanceof Error ? error.message : String(error),
      {
        ...(dataChannel === undefined ? {} : { recordCountsScope: 'checkpointed' }),
        recordsCommitted, recordsRejected, recordsRead, recordsPassedToDestination, checkpointsCommitted,
      },
      failureType,
      { cause: error },
    );
  } finally {
    if (!syncCompleted) syncController.abort(new SyncError('Sync stopped before completion'));
    const onCleanupWarning = syncCleanupWarningListener(options);
    if (dataChannel !== undefined) {
      if (!syncCompleted) dataChannel.abort?.();
      dataChannel.dispose?.();
      await removeTemporaryDirectory(dataChannel.directory, onCleanupWarning);
    }
    if (fileTransfer !== undefined) {
      await removeTemporaryDirectory(fileTransfer.directory, onCleanupWarning);
    }
  }
}

function requiresFileTransfer(
  options: SyncOptions,
  catalog: ConfiguredAirbyteCatalog,
): boolean {
  if (allConfiguredFileStreamsExcludeFiles(catalog)) return false;
  return options.source.supportsFileTransfer === true
    || options.destination.supportsFileTransfer === true
    || catalog.streams.some((configured) => configured.stream.is_file_based === true
      && configured.include_files !== false);
}

async function validateStagedFileReference(
  record: AirbyteRecordMessage,
  fileTransfer: AirbyteFileTransferConfig | undefined,
): Promise<void> {
  const stagingFileUrl = record.file_reference?.staging_file_url;
  if (typeof stagingFileUrl !== 'string') return;
  if (fileTransfer === undefined) {
    throw new SyncError('Source emitted a file reference without a staging directory');
  }
  if (!isAbsolute(stagingFileUrl) || stagingFileUrl.includes('\0')) {
    throw new SyncError('Source file reference must use an absolute path inside the staging directory');
  }

  let stagingRoot: string;
  let stagedFile: string;
  try {
    [stagingRoot, stagedFile] = await Promise.all([
      realpath(resolve(fileTransfer.stagingDirectory)),
      realpath(stagingFileUrl),
    ]);
  } catch (error) {
    throw new SyncError('Source file reference does not resolve to a staged file', { cause: error });
  }

  const relativePath = relative(stagingRoot, stagedFile);
  if (relativePath.length === 0
    || relativePath === '..'
    || relativePath.startsWith(`..${sep}`)
    || isAbsolute(relativePath)) {
    throw new SyncError('Source file reference must stay inside the staging directory');
  }
  if (!(await stat(stagedFile)).isFile()) {
    throw new SyncError('Source file reference must point to a file inside the staging directory');
  }
}

function allConfiguredFileStreamsExcludeFiles(catalog: ConfiguredAirbyteCatalog): boolean {
  return catalog.streams.length > 0
    && catalog.streams.every((configured) => configured.stream.is_file_based === true
      && configured.include_files === false);
}

function selectedSocketCount(options: SyncOptions): number {
  const override = validateSocketCount(options.socketCount);
  if (override !== undefined) return override;
  const fallbackCpuLimit = availableParallelism();
  const sourceCpuLimit = validCpuLimit(options.source.cpuLimit) ?? fallbackCpuLimit;
  const destinationCpuLimit = validCpuLimit(options.destination.cpuLimit) ?? fallbackCpuLimit;
  return Math.min(1024, Math.max(1, Math.ceil(Math.min(sourceCpuLimit, destinationCpuLimit) * 2)));
}

function validateSocketCount(value: number | undefined): number | undefined {
  const override = value;
  if (override !== undefined) {
    if (!Number.isSafeInteger(override) || override < 1 || override > 1024) {
      throw new ConfigurationError('socketCount must be a whole number from 1 to 1024');
    }
  }
  return override;
}

function validCpuLimit(value: number | undefined): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : undefined;
}

function socketDataChannelFormat(
  options: SyncOptions,
  fileTransferRequired: boolean,
  hasUnselectedStreams: boolean,
): AirbyteDataChannelConfig['format'] | undefined {
  const requiresStdio = options.disableSocketDataChannel === true
    || options.transformRecord !== undefined
    || options.stateResetStreams !== undefined
    || fileTransferRequired
    || hasUnselectedStreams;
  const sourceOptions = (options.source as AirbyteSource & {
    connectorIPCOptions?: ConnectorIPCOptions;
  }).connectorIPCOptions;
  const destinationOptions = (options.destination as AirbyteDestination & {
    connectorIPCOptions?: ConnectorIPCOptions;
  }).connectorIPCOptions;
  const sourceDataChannel = sourceOptions?.dataChannel;
  const destinationDataChannel = destinationOptions?.dataChannel;
  if (!sourceDataChannel || !destinationDataChannel) return undefined;
  const socketVersionCompatible = typeof sourceDataChannel.version === 'string'
    && sourceDataChannel.version.length > 0
    && sourceDataChannel.version === destinationDataChannel.version
    && sourceDataChannel.supportedTransport?.includes('SOCKET') === true
    && destinationDataChannel.supportedTransport?.includes('SOCKET') === true;
  const protobufCompatible = sourceDataChannel.supportedSerialization?.includes('PROTOBUF') === true
    && destinationDataChannel.supportedSerialization?.includes('PROTOBUF') === true;
  const jsonlCompatible = sourceDataChannel.supportedSerialization?.includes('JSONL') === true
    && destinationDataChannel.supportedSerialization?.includes('JSONL') === true;
  if (!requiresStdio && socketVersionCompatible) {
    if (protobufCompatible) return 'PROTOBUF';
    if (jsonlCompatible) return 'JSONL';
  }

  const stdioCompatible = sourceDataChannel.supportedTransport?.includes('STDIO') === true
    && destinationDataChannel.supportedTransport?.includes('STDIO') === true
    && jsonlCompatible;
  if (stdioCompatible) return undefined;
  if (hasUnselectedStreams) {
    throw new ConfigurationError('Partial stream selection requires a shared STDIO JSONL data channel');
  }
  throw new ConfigurationError('Source and destination do not share a supported data channel');
}

async function createFileTransferWorkspace(): Promise<AirbyteFileTransferConfig> {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-file-transfer-'));
  const stagingDirectory = join(directory, 'staging', 'files');
  try {
    await mkdir(stagingDirectory, { recursive: true, mode: 0o700 });
    return { directory, stagingDirectory };
  } catch (error) {
    await removeTemporaryDirectory(directory);
    throw error;
  }
}

async function createSocketDataChannel(
  format: AirbyteDataChannelConfig['format'],
  parentSignal: AbortSignal | undefined,
  socketCount: number | undefined,
): Promise<AirbyteDataChannelConfig> {
  // Unix socket limits apply to the full path, including the caller's temporary directory.
  const directory = await mkdtemp(join(tmpdir(), 'ab-'));
  const controller = new AbortController();
  const forwardAbort = () => controller.abort(parentSignal?.reason);
  if (parentSignal?.aborted) forwardAbort();
  else parentSignal?.addEventListener('abort', forwardAbort, { once: true });
  return {
    medium: 'SOCKET',
    format,
    directory,
    socketPaths: Array.from({ length: socketCount ?? 1 }, (_, index) => (
      join(directory, `${index + 1}.sock`)
    )),
    signal: controller.signal,
    abort: () => controller.abort(new SyncError('Socket data channel was stopped')),
    dispose: () => parentSignal?.removeEventListener('abort', forwardAbort),
  };
}

function sourceStateFields(state: AirbyteStateMessage): Omit<AirbyteStateMessage, 'destinationStats'> {
  const sourceState = { ...state };
  delete sourceState.destinationStats;
  sourceState.type ??= 'LEGACY';
  for (const field of ['stream', 'global', 'data', 'sourceStats'] as const) {
    if (sourceState[field] === null) delete sourceState[field];
  }
  return sourceState;
}

function snapshotCheckpointRecords(
  state: AirbyteStateMessage,
  recordsSinceCheckpointByStream: Map<string, number>,
): number {
  const type = stateType(state);
  if (type === 'STREAM' && state.stream) {
    const descriptor = state.stream.stream_descriptor;
    const key = streamKey(descriptor.name, descriptor.namespace);
    const count = recordsSinceCheckpointByStream.get(key) ?? 0;
    recordsSinceCheckpointByStream.delete(key);
    return count;
  }

  const count = [...recordsSinceCheckpointByStream.values()].reduce((total, value) => total + value, 0);
  recordsSinceCheckpointByStream.clear();
  return count;
}

function traceSyncError(
  actor: 'Source' | 'Destination',
  trace: AirbyteTraceMessage,
  selectedStreams: ReadonlySet<string>,
): SyncError | undefined {
  if (trace.type === 'STREAM_STATUS' && trace.stream_status?.status === 'INCOMPLETE') {
    const { name, namespace } = trace.stream_status.stream_descriptor;
    if (selectedStreams.has(streamKey(name, namespace))) {
      const stream = namespace == null ? name : `${namespace}.${name}`;
      return new SyncError(`${actor} reported INCOMPLETE for stream ${stream}`);
    }
  }
  if (trace.type !== 'ERROR') return undefined;
  const message = typeof trace.error?.message === 'string' ? trace.error.message : undefined;
  return new SyncError(
    `${actor} emitted an error trace${message ? `: ${message}` : ''}`,
    undefined,
    trace.error?.failure_type,
  );
}

function checkpointCount(value: number | undefined, field: string): number | undefined {
  if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
    throw new SyncError(`Checkpoint ${field} must be a non-negative safe integer`);
  }
  return value;
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (!signal?.aborted) return;
  throw signal.reason instanceof Error ? signal.reason : new SyncError('Sync was cancelled');
}
