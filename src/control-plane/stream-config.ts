import { validateConfiguredCatalog } from '../engine/sync.js';
import { isCompatibleDestinationSyncMode, preferredDestinationSyncMode } from '../core/sync-modes.js';
import { compileStreamMappers, StreamMapperError } from './stream-mappers.js';
import { findStreamConfiguration } from './stream-configuration-match.js';
import { schemaAllowsPath, schemaDeclaresPath as schemaHasPath } from '../protocol/schema-path.js';
import { schemaFields, schemaFieldTypeSignature, schemaRequiresPath } from '../protocol/schema-fields.js';
import { schemaValidationSignature } from '../protocol/schema-validation.js';
import { isSelectableSchemaPath, projectSelectedSchema, SchemaProjectionError } from '../protocol/schema-projection.js';
import type { SchemaField } from '../protocol/schema-fields.js';
import type {
  AirbyteCatalog,
  AirbyteDestinationSyncMode,
  AirbyteRecordMessage,
  AirbyteStream,
  AirbyteSyncMode,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import type {
  ConnectionConfigurations,
  ConnectionStreamConfiguration,
} from './types.js';
import { StreamConfigurationError } from '../error-definitions.js';


export { StreamConfigurationError } from '../error-definitions.js';

export interface BuiltConnectionConfiguration {
  catalog: ConfiguredAirbyteCatalog;
  configurations: ConnectionConfigurations;
}

export interface SourceCatalogMerge {
  configurations: ConnectionConfigurations;
  addedStreams: string[];
  removedStreams: string[];
  addedFields: string[];
  removedFields: string[];
  modifiedFields: string[];
  breakingChanges: string[];
}

interface SyncModePair {
  syncMode: AirbyteSyncMode;
  destinationSyncMode: AirbyteDestinationSyncMode;
}

export function buildConnectionConfiguration(
  rawConfigurations: unknown,
  discovered: AirbyteCatalog,
  destinationSpecification: ConnectorSpecification,
): BuiltConnectionConfiguration {
  const destinationModes = destinationSpecification.supported_destination_sync_modes?.length
    ? destinationSpecification.supported_destination_sync_modes
    : ['append' as const];
  const normalized = rawConfigurations === undefined
    ? undefined
    : parseConfigurations(rawConfigurations);
  const streamConfigurations: ConnectionStreamConfiguration[] = normalized?.streams ?? discovered.streams.map((stream) => ({
    name: stream.name,
    ...(stream.namespace === undefined ? {} : { namespace: stream.namespace }),
  }));
  const seen = new Set<string>();
  const configuredStreams: ConfiguredAirbyteStream[] = [];

  for (const streamConfiguration of streamConfigurations) {
    const sourceStream = findStream(discovered.streams, streamConfiguration);
    const key = streamKey(sourceStream.name, sourceStream.namespace);
    if (seen.has(key)) {
      throw new StreamConfigurationError(`Stream ${sourceStream.name} appears more than once in configurations.streams`);
    }
    seen.add(key);
    if (streamConfiguration.selected === false) continue;

    const sourceModes = sourceStream.supported_sync_modes?.length
      ? sourceStream.supported_sync_modes
      : ['full_refresh' as const];
    const configuredSyncMode = readOptionalString(streamConfiguration, 'syncMode', 'sync_mode');
    const defaultSyncMode = sourceModes.includes('full_refresh')
      ? 'full_refresh' as const
      : sourceModes[0];
    if (!configuredSyncMode && !defaultSyncMode) {
      throw new StreamConfigurationError(`Source stream ${sourceStream.name} does not advertise a sync mode`);
    }
    const modes = configuredSyncMode === undefined
      ? {
        syncMode: defaultSyncMode as AirbyteSyncMode,
        destinationSyncMode: readDestinationSyncMode(streamConfiguration)
          ?? defaultDestinationMode(defaultSyncMode as AirbyteSyncMode, destinationModes, sourceStream.name),
      }
      : parseSyncMode(streamConfiguration);
    if (!sourceModes.includes(modes.syncMode)) {
      throw new StreamConfigurationError(
        `Source stream ${sourceStream.name} does not support ${modes.syncMode}`,
      );
    }
    if (!destinationModes.includes(modes.destinationSyncMode)) {
      throw new StreamConfigurationError(
        `Destination does not support ${modes.destinationSyncMode} for stream ${sourceStream.name}`,
      );
    }
    if (!isCompatibleDestinationSyncMode(modes.syncMode, modes.destinationSyncMode)) {
      throw new StreamConfigurationError(
        `Destination mode ${modes.destinationSyncMode} is incompatible with ${modes.syncMode} stream ${sourceStream.name}`,
      );
    }

    const configured: ConfiguredAirbyteStream = {
      stream: sourceStream,
      sync_mode: modes.syncMode,
      destination_sync_mode: modes.destinationSyncMode,
    };
    if (streamConfiguration.mappers !== undefined) configured.mappers = streamConfiguration.mappers;
    const generationId = readOptionalNullableInteger(streamConfiguration, 'generationId', 'generation_id');
    const minimumGenerationId = readOptionalNullableInteger(
      streamConfiguration,
      'minimumGenerationId',
      'minimum_generation_id',
    );
    const syncId = readOptionalNullableInteger(streamConfiguration, 'syncId', 'sync_id');
    if (generationId !== undefined) configured.generation_id = generationId;
    if (minimumGenerationId !== undefined) configured.minimum_generation_id = minimumGenerationId;
    if (syncId !== undefined) configured.sync_id = syncId;
    const cursorField = readStringArray(streamConfiguration, 'cursorField', 'cursor_field');
    if (modes.syncMode === 'incremental' && !sourceStream.source_defined_cursor) {
      if (!sourceStream.default_cursor_field?.length) {
        if (cursorField === undefined) {
          throw new StreamConfigurationError(
            `Incremental stream ${sourceStream.name} needs a cursorField or a source default`,
          );
        }
      }
      if (cursorField !== undefined) {
        configured.cursor_field = cursorField;
      } else if (sourceStream.default_cursor_field?.length) {
        configured.cursor_field = sourceStream.default_cursor_field;
      }
    }

    const primaryKey = readPrimaryKey(streamConfiguration);
    if (primaryKey !== undefined) configured.primary_key = primaryKey;
    else if (sourceStream.source_defined_primary_key?.length) {
      configured.primary_key = sourceStream.source_defined_primary_key;
    }

    const destinationObjectName = readOptionalString(
      streamConfiguration,
      'destinationObjectName',
      'destination_object_name',
    );
    if (destinationObjectName !== undefined) {
      configured.destination_object_name = destinationObjectName;
    }
    const includeFiles = readOptionalBoolean(streamConfiguration, 'includeFiles', 'include_files');
    if (includeFiles !== undefined) configured.include_files = includeFiles;

    const selectedFields = readSelectedFields(streamConfiguration);
    if (selectedFields !== undefined && selectedFields.length > 0) {
      validateSelectedRequiredFields(
        selectedFields,
        configured,
        sourceStream,
        modes.syncMode,
        modes.destinationSyncMode,
      );
      configured.stream = {
        ...sourceStream,
        json_schema: projectSchema(sourceStream, selectedFields),
      };
    }
    configuredStreams.push(configured);
  }

  if (normalized && configuredStreams.length === 0) {
    throw new StreamConfigurationError('At least one stream must be selected');
  }

  const catalog = { streams: configuredStreams };
  const validationSpecification = {
    ...destinationSpecification,
    supported_destination_sync_modes: destinationModes,
  };
  try {
    validateConfiguredCatalog(catalog, discovered.streams, validationSpecification);
  } catch (error) {
    throw new StreamConfigurationError(error instanceof Error ? error.message : String(error));
  }
  try {
    compileStreamMappers(catalog, normalized?.configurations);
  } catch (error) {
    if (error instanceof StreamMapperError) throw new StreamConfigurationError(error.message);
    throw error;
  }

  return {
    catalog,
    configurations: normalized?.configurations ?? {
      streams: configuredStreams.map((stream) => configurationFromCatalogStream(stream)),
    },
  };
}

export function mergeSourceCatalogChanges(
  configurations: ConnectionConfigurations,
  previousCatalog: AirbyteCatalog | undefined,
  discovered: AirbyteCatalog,
  previousConfiguredCatalog?: ConfiguredAirbyteCatalog,
  includeNewStreams = true,
): SourceCatalogMerge {
  for (const configuration of configurations.streams) {
    const name = configurationName(configuration);
    const hasNamespace = Object.hasOwn(configuration, 'namespace')
      || Object.hasOwn(configuration, 'streamNamespace');
    if (name !== undefined && !hasNamespace
      && discovered.streams.filter((stream) => stream.name === name).length > 1) {
      throw new StreamConfigurationError(`Stream ${name} has multiple namespaces; specify namespace`);
    }
  }

  const previousStreams = new Map(
    (previousCatalog?.streams ?? []).map((stream) => [streamKey(stream.name, stream.namespace), stream]),
  );
  const previousConfiguredStreams = new Map(
    (previousConfiguredCatalog?.streams ?? []).map((stream) => [
      streamKey(stream.stream.name, stream.stream.namespace),
      stream,
    ]),
  );
  const discoveredStreams = new Map(
    discovered.streams.map((stream) => [streamKey(stream.name, stream.namespace), stream]),
  );
  const addedStreams = previousCatalog === undefined
    ? []
    : discovered.streams
      .filter((stream) => !previousStreams.has(streamKey(stream.name, stream.namespace)))
      .map((stream) => streamLabel(stream.name, stream.namespace));
  const removedStreams = previousCatalog === undefined
    ? []
    : (previousCatalog.streams ?? [])
      .filter((stream) => !discoveredStreams.has(streamKey(stream.name, stream.namespace)))
      .map((stream) => streamLabel(stream.name, stream.namespace));
  const addedFields: string[] = [];
  const removedFields: string[] = [];
  const modifiedFields: string[] = [];
  if (previousCatalog !== undefined) {
    for (const sourceStream of discovered.streams) {
      const previous = previousStreams.get(streamKey(sourceStream.name, sourceStream.namespace));
      if (!previous) continue;
      const priorFieldChanges = addedFields.length + removedFields.length + modifiedFields.length;
      const label = streamLabel(sourceStream.name, sourceStream.namespace) + '.';
      const previousFields = schemaFields(previous.json_schema);
      const discoveredFields = schemaFields(sourceStream.json_schema);
      for (const path of addedFieldPaths(previousFields, discoveredFields)) {
        addedFields.push(label + path.join('.'));
      }
      for (const [key, field] of previousFields) {
        if (!discoveredFields.has(key)) removedFields.push(label + field.path.join('.'));
      }
      for (const [key, field] of discoveredFields) {
        const earlier = previousFields.get(key);
        if (earlier && (earlier.typeSignature !== field.typeSignature
          || earlier.validationSignature !== field.validationSignature)) modifiedFields.push(label + field.path.join('.'));
      }
      const fieldChanges = addedFields.length + removedFields.length + modifiedFields.length !== priorFieldChanges;
      const rootChanged = schemaValidationSignature(previous.json_schema, previous.json_schema, true)
        !== schemaValidationSignature(sourceStream.json_schema, sourceStream.json_schema, true);
      const schemaChanged = !fieldChanges
        && schemaValidationSignature(previous.json_schema, previous.json_schema)
          !== schemaValidationSignature(sourceStream.json_schema, sourceStream.json_schema);
      if (rootChanged || schemaChanged) {
        modifiedFields.push(streamLabel(sourceStream.name, sourceStream.namespace));
      }
    }
  }
  const breakingChanges: string[] = [];
  const mergedStreams: ConnectionStreamConfiguration[] = [];

  for (const sourceStream of discovered.streams) {
    const key = streamKey(sourceStream.name, sourceStream.namespace);
    const matches = configurations.streams.filter((configuration) => (
      configurationName(configuration) === sourceStream.name
      && configurationMatchesNamespace(configuration, sourceStream.namespace)
    ));
    if (matches.length > 1) {
      throw new StreamConfigurationError(
        `Stream ${sourceStream.name} appears more than once in configurations.streams`,
      );
    }
    const existing = matches[0];
    const previous = previousStreams.get(key);
    const previousConfigured = previousConfiguredStreams.get(key);
    if (existing === undefined && (previousCatalog === undefined || previous !== undefined)) {
      continue;
    }
    if (existing === undefined && !includeNewStreams) {
      continue;
    }
    const configuration = existing === undefined
      ? {
        name: sourceStream.name,
        ...(sourceStream.namespace === undefined ? {} : { namespace: sourceStream.namespace }),
      }
      : {
        ...existing,
        name: sourceStream.name,
        ...(sourceStream.namespace === undefined ? {} : { namespace: sourceStream.namespace }),
      };

    if (existing !== undefined) {
      const breakingChange = findBreakingSchemaChange(configuration, previous, previousConfigured, sourceStream);
      if (breakingChange) breakingChanges.push(breakingChange);

      const selectedFields = readSelectedFields(configuration);
      if (selectedFields !== undefined && selectedFields.length > 0) {
        const remaining = selectedFields.filter((path) => (
          isSelectableSchemaPath(sourceStream.json_schema, path, sourceStream.source_defined_primary_key ?? [])
        ));
        const newlyAdded = previous === undefined
          ? []
          : addedSchemaPaths(previous.json_schema, sourceStream.json_schema);
        for (const path of newlyAdded) {
          if (!remaining.some((selected) => pathStartsWith(path, selected))) remaining.push(path);
        }
        configuration.selectedFields = remaining;
        delete configuration.selected_fields;
        if (remaining.length === 0) configuration.selected = false;
      }
    }
    mergedStreams.push(configuration);
  }

  return {
    configurations: { ...configurations, streams: mergedStreams },
    addedStreams,
    removedStreams,
    addedFields,
    removedFields,
    modifiedFields,
    breakingChanges,
  };
}

export function normalizeConnectionConfigurations(value: unknown): ConnectionConfigurations {
  return parseConfigurations(value).configurations;
}

function findBreakingSchemaChange(
  configuration: ConnectionStreamConfiguration,
  previous: AirbyteStream | undefined,
  previousConfigured: ConfiguredAirbyteStream | undefined,
  discovered: AirbyteStream,
): string | undefined {
  if (configuration.selected === false) return undefined;
  const fieldTypeChanged = (path: string[]): boolean => {
    if (!previous) return false;
    const earlier = schemaFieldTypeSignature(previous.json_schema, path);
    const current = schemaFieldTypeSignature(discovered.json_schema, path);
    return earlier !== undefined && current !== undefined && earlier !== current;
  };
  const fieldBecameOptional = (path: string[]): boolean => previous !== undefined
    && schemaRequiresPath(previous.json_schema, path) && !schemaRequiresPath(discovered.json_schema, path);
  const configuredSyncMode = readOptionalString(configuration, 'syncMode', 'sync_mode');
  const defaultSourceModes = (previous ?? discovered).supported_sync_modes ?? [];
  const isIncremental = configuredSyncMode === undefined
    ? previousConfigured === undefined
      ? defaultSourceModes.includes('incremental') && !defaultSourceModes.includes('full_refresh')
      : previousConfigured.sync_mode === 'incremental'
    : configuredSyncMode === 'incremental' || configuredSyncMode.startsWith('incremental_');
  if (isIncremental) {
    const sourceManaged = (previous ?? discovered).source_defined_cursor === true;
    if (previous && sourceManaged !== (discovered.source_defined_cursor === true)) {
      return `Cursor management for stream ${streamLabel(discovered.name, discovered.namespace)} changed`;
    }
    if (sourceManaged && previous
      && !samePath(previous.default_cursor_field ?? [], discovered.default_cursor_field ?? [])) {
      return `Source cursor field for stream ${streamLabel(discovered.name, discovered.namespace)} changed or was removed`;
    }
    const cursor = sourceManaged
      ? previous?.default_cursor_field ?? discovered.default_cursor_field
      : readStringArray(configuration, 'cursorField', 'cursor_field')
        ?? previousConfigured?.cursor_field ?? previous?.default_cursor_field;
    if (!sourceManaged && cursor?.length && !schemaHasPath(discovered.json_schema, cursor)) {
      return `Selected cursor field ${cursor.join('.')} was removed from stream ${streamLabel(discovered.name, discovered.namespace)}`;
    }
    if (cursor?.length && fieldTypeChanged(cursor)) {
      return `Selected cursor field ${cursor.join('.')} changed type or format in stream ${streamLabel(discovered.name, discovered.namespace)}`;
    }
    if (cursor?.length && fieldBecameOptional(cursor)) {
      return `Cursor field ${cursor.join('.')} is no longer required in stream ${streamLabel(discovered.name, discovered.namespace)}`;
    }
  }

  const previousSourceKeys = previous?.source_defined_primary_key;
  const configuredKeys = readPrimaryKey(configuration);
  const mode = configuredSyncMode === undefined || configuredSyncMode === 'full_refresh' || configuredSyncMode === 'incremental'
    ? readDestinationSyncMode(configuration) ?? previousConfigured?.destination_sync_mode
    : parseSyncMode(configuration).destinationSyncMode;
  const usesPrimaryKey = mode === 'append_dedup' || mode === 'update' || mode === 'soft_delete'
    || (mode === undefined && (configuredKeys?.length ?? 0) > 0);
  const usesSourceKeys = isIncremental && previous?.source_defined_cursor === true;
  const configuredPrimaryKeys = configuredKeys ?? previousConfigured?.primary_key;
  if (previousSourceKeys?.length
    && (usesSourceKeys || (usesPrimaryKey && (!configuredPrimaryKeys?.length
      || samePrimaryKey(configuredPrimaryKeys, previousSourceKeys))))
    && !samePrimaryKey(previousSourceKeys, discovered.source_defined_primary_key ?? [])) {
    return `Source primary key for stream ${streamLabel(discovered.name, discovered.namespace)} changed or was removed`;
  }
  const primaryKeys = usesPrimaryKey
    ? (configuredPrimaryKeys?.length ? configuredPrimaryKeys : previousSourceKeys)
    : undefined;
  const activeKeys = [...(primaryKeys ?? []), ...(usesSourceKeys ? previousSourceKeys ?? [] : [])];
  const removedKey = activeKeys.find((path) => {
    const sourceDefined = discovered.source_defined_primary_key?.some((sourcePath) => samePath(sourcePath, path));
    return !(sourceDefined ? schemaAllowsPath : schemaHasPath)(discovered.json_schema, path);
  });
  if (removedKey) {
    return `Selected key field ${removedKey.join('.')} was removed from stream ${streamLabel(discovered.name, discovered.namespace)}`;
  }
  const changedKey = activeKeys.find(fieldTypeChanged);
  if (changedKey) {
    return `Selected key field ${changedKey.join('.')} changed type or format in stream ${streamLabel(discovered.name, discovered.namespace)}`;
  }
  const optionalKey = activeKeys.find(fieldBecameOptional);
  if (optionalKey) {
    return `Key field ${optionalKey.join('.')} is no longer required in stream ${streamLabel(discovered.name, discovered.namespace)}`;
  }
  return undefined;
}

function samePrimaryKey(left: string[][], right: string[][]): boolean {
  return left.length === right.length && left.every((path, index) => {
    const candidate = right[index];
    return candidate !== undefined && samePath(path, candidate);
  });
}

function addedSchemaPaths(previous: JsonObject, discovered: JsonObject): string[][] {
  return addedFieldPaths(schemaFields(previous), schemaFields(discovered));
}

function addedFieldPaths(previous: Map<string, SchemaField>, discovered: Map<string, SchemaField>): string[][] {
  return [...discovered].flatMap(([key, field]) => {
    if (previous.has(key)) return [];
    const parent = field.path.slice(0, -1);
    return parent.length === 0 || previous.has(JSON.stringify(parent)) ? [field.path] : [];
  });
}

function pathStartsWith(path: string[], prefix: string[]): boolean {
  return prefix.length <= path.length && prefix.every((field, index) => field === path[index]);
}

function samePath(left: string[], right: string[]): boolean {
  return left.length === right.length && left.every((field, index) => field === right[index]);
}

function configurationName(configuration: ConnectionStreamConfiguration): string | undefined {
  const name = configuration.name ?? configuration.streamName;
  return typeof name === 'string' ? name : undefined;
}

function configurationNamespace(configuration: ConnectionStreamConfiguration): string | null | undefined {
  return Object.hasOwn(configuration, 'namespace')
    ? configuration.namespace
    : configuration.streamNamespace;
}

function configurationMatchesNamespace(
  configuration: ConnectionStreamConfiguration,
  namespace: string | null | undefined,
): boolean {
  const hasNamespace = Object.hasOwn(configuration, 'namespace')
    || Object.hasOwn(configuration, 'streamNamespace');
  return !hasNamespace || (configurationNamespace(configuration) ?? null) === (namespace ?? null);
}

function streamLabel(name: string, namespace?: string | null): string {
  return namespace ? namespace + '.' + name : name;
}

function parseConfigurations(value: unknown): {
  configurations: ConnectionConfigurations;
  streams: ConnectionStreamConfiguration[];
} {
  const body = requireObject(value, 'configurations must be an object');
  if (!Array.isArray(body.streams)) {
    throw new StreamConfigurationError('configurations must contain a streams array');
  }
  const streams = body.streams.map((value, index) => parseStreamConfiguration(value, index));
  return {
    configurations: body as unknown as ConnectionConfigurations,
    streams,
  };
}

function parseStreamConfiguration(value: unknown, index: number): ConnectionStreamConfiguration {
  const body = requireObject(value, `configurations.streams[${index}] must be an object`);
  const name = readOptionalStreamName(body);
  const namespace = readOptionalNullableString(body, 'namespace', 'streamNamespace');
  if (name === undefined) {
    throw new StreamConfigurationError(`configurations.streams[${index}] must contain a name`);
  }
  if (body.selected !== undefined && typeof body.selected !== 'boolean') {
    throw new StreamConfigurationError(`configurations.streams[${index}].selected must be a boolean`);
  }
  const syncMode = readOptionalString(body, 'syncMode', 'sync_mode');
  const cursorField = readStringArray(body, 'cursorField', 'cursor_field');
  const primaryKey = readPrimaryKey(body);
  const destinationSyncMode = readDestinationSyncMode(body);
  const generationId = readOptionalNullableInteger(body, 'generationId', 'generation_id');
  const minimumGenerationId = readOptionalNullableInteger(body, 'minimumGenerationId', 'minimum_generation_id');
  const syncId = readOptionalNullableInteger(body, 'syncId', 'sync_id');
  const destinationObjectName = readOptionalString(body, 'destinationObjectName', 'destination_object_name');
  const includeFiles = readOptionalBoolean(body, 'includeFiles', 'include_files');
  const mappers = readMappers(body, index);
  const selectedFields = readSelectedFields(body);
  return {
    ...body,
    name,
    ...(namespace === undefined ? {} : { namespace }),
    ...(body.selected === undefined ? {} : { selected: body.selected as boolean }),
    ...(syncMode === undefined ? {} : { syncMode }),
    ...(cursorField === undefined ? {} : { cursorField }),
    ...(primaryKey === undefined ? {} : { primaryKey }),
    ...(destinationSyncMode === undefined ? {} : { destinationSyncMode }),
    ...(generationId === undefined ? {} : { generationId }),
    ...(minimumGenerationId === undefined ? {} : { minimumGenerationId }),
    ...(syncId === undefined ? {} : { syncId }),
    ...(destinationObjectName === undefined ? {} : { destinationObjectName }),
    ...(includeFiles === undefined ? {} : { includeFiles }),
    ...(mappers === undefined ? {} : { mappers }),
    ...(selectedFields === undefined ? {} : { selectedFields }),
  };
}

function readMappers(body: JsonObject, streamIndex: number): JsonObject[] | undefined {
  const value = body.mappers;
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) {
    throw new StreamConfigurationError(`configurations.streams[${streamIndex}].mappers must be an array`);
  }
  return value.map((mapper, index) => {
    if (!isObject(mapper)) {
      throw new StreamConfigurationError(
        `configurations.streams[${streamIndex}].mappers[${index}] must be an object`,
      );
    }
    return mapper;
  });
}

function parseSyncMode(configuration: ConnectionStreamConfiguration): SyncModePair {
  const raw = readOptionalString(configuration, 'syncMode', 'sync_mode');
  if (raw === undefined) throw new StreamConfigurationError('syncMode must be a string');
  const destinationMode = readDestinationSyncMode(configuration);
  const pairs: Record<string, SyncModePair> = {
    full_refresh_overwrite: { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' },
    full_refresh_overwrite_deduped: { syncMode: 'full_refresh', destinationSyncMode: 'append_dedup' },
    full_refresh_append: { syncMode: 'full_refresh', destinationSyncMode: 'append' },
    full_refresh_update: { syncMode: 'full_refresh', destinationSyncMode: 'update' },
    full_refresh_soft_delete: { syncMode: 'full_refresh', destinationSyncMode: 'soft_delete' },
    incremental_append: { syncMode: 'incremental', destinationSyncMode: 'append' },
    incremental_deduped_history: { syncMode: 'incremental', destinationSyncMode: 'append_dedup' },
    incremental_append_dedup: { syncMode: 'incremental', destinationSyncMode: 'append_dedup' },
    incremental_append_deduped: { syncMode: 'incremental', destinationSyncMode: 'append_dedup' },
    incremental_update: { syncMode: 'incremental', destinationSyncMode: 'update' },
    incremental_soft_delete: { syncMode: 'incremental', destinationSyncMode: 'soft_delete' },
  };
  const composite = Object.hasOwn(pairs, raw) ? pairs[raw] : undefined;
  if (composite) {
    if (destinationMode !== undefined && destinationMode !== composite.destinationSyncMode) {
      throw new StreamConfigurationError(
        `syncMode ${raw} conflicts with destinationSyncMode ${destinationMode}`,
      );
    }
    return composite;
  }
  if (raw === 'full_refresh' || raw === 'incremental') {
    if (destinationMode === undefined) {
      throw new StreamConfigurationError(
        `destinationSyncMode is required when syncMode is ${raw}`,
      );
    }
    return { syncMode: raw, destinationSyncMode: destinationMode };
  }
  throw new StreamConfigurationError(`Unsupported stream syncMode: ${raw}`);
}

function defaultDestinationMode(
  syncMode: AirbyteSyncMode,
  supportedModes: AirbyteDestinationSyncMode[],
  streamName: string,
): AirbyteDestinationSyncMode {
  const mode = preferredDestinationSyncMode(syncMode, supportedModes);
  if (!mode) {
    throw new StreamConfigurationError(
      `Destination does not advertise a mode compatible with ${syncMode} stream ${streamName}`,
    );
  }
  return mode;
}

function findStream(
  streams: AirbyteStream[],
  configuration: ConnectionStreamConfiguration,
): AirbyteStream {
  const name = readOptionalStreamName(configuration);
  if (name === undefined) throw new StreamConfigurationError('Every configured stream needs a name');
  const namespace = readOptionalNullableString(configuration, 'namespace', 'streamNamespace');
  const matching = streams.filter((stream) => stream.name === name
    && (namespace === undefined || (stream.namespace ?? null) === namespace));
  if (matching.length === 0) throw new StreamConfigurationError(`Source stream ${name} was not discovered`);
  if (matching.length > 1) {
    throw new StreamConfigurationError(`Stream ${name} has multiple namespaces; specify namespace`);
  }
  return matching[0] as AirbyteStream;
}

function readDestinationSyncMode(
  configuration: ConnectionStreamConfiguration | JsonObject,
): AirbyteDestinationSyncMode | undefined {
  const value = aliasedValue(configuration, 'destinationSyncMode', 'destination_sync_mode');
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || !isDestinationSyncMode(value)) {
    throw new StreamConfigurationError('destinationSyncMode is not a recognized Airbyte destination mode');
  }
  return value;
}

function readStringArray(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): string[] | undefined {
  const value = aliasedValue(configuration, camelName, snakeName);
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new StreamConfigurationError(`${camelName} must be an array of strings`);
  }
  return value as string[];
}

function readPrimaryKey(
  configuration: ConnectionStreamConfiguration | JsonObject,
): string[][] | undefined {
  const value = aliasedValue(configuration, 'primaryKey', 'primary_key');
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((path) => (
    Array.isArray(path) && path.every((entry) => typeof entry === 'string')
  ))) {
    throw new StreamConfigurationError('primaryKey must be an array of string paths');
  }
  return value as string[][];
}

function readSelectedFields(
  configuration: ConnectionStreamConfiguration | JsonObject,
): string[][] | undefined {
  const value = aliasedValue(configuration, 'selectedFields', 'selected_fields');
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) {
    throw new StreamConfigurationError('selectedFields must be an array');
  }
  return value.map((field, index) => {
    if (Array.isArray(field) && field.every((entry) => typeof entry === 'string')) {
      return field as string[];
    }
    if (!isObject(field)) {
      throw new StreamConfigurationError(`selectedFields[${index}] must contain a fieldPath`);
    }
    const path = field.fieldPath ?? field.field_path;
    if (!Array.isArray(path) || path.length === 0 || !path.every((entry) => typeof entry === 'string')) {
      throw new StreamConfigurationError(`selectedFields[${index}].fieldPath must be a non-empty string array`);
    }
    return path as string[];
  });
}

export function compileFieldSelectionTransform(
  catalog: ConfiguredAirbyteCatalog,
  configurations?: ConnectionConfigurations,
): ((record: AirbyteRecordMessage) => AirbyteRecordMessage) | undefined {
  const selectedFieldsByStream = new Map<string, string[][]>();
  for (const configured of catalog.streams) {
    const streamConfiguration = findStreamConfiguration(
      configurations, catalog, configured.stream, (message) => new StreamConfigurationError(message),
    );
    if (!streamConfiguration) continue;
    const selectedFields = readSelectedFields(streamConfiguration);
    if (selectedFields?.length) {
      selectedFieldsByStream.set(streamKey(configured.stream.name, configured.stream.namespace), selectedFields);
    }
  }
  if (selectedFieldsByStream.size === 0) return undefined;

  return (record) => {
    const selectedFields = selectedFieldsByStream.get(streamKey(record.stream, record.namespace));
    if (!selectedFields) return record;
    return { ...record, data: projectRecordData(record.data, selectedFields) };
  };
}

function validateSelectedRequiredFields(
  selectedFields: string[][],
  configured: ConfiguredAirbyteStream,
  sourceStream: AirbyteStream,
  syncMode: AirbyteSyncMode,
  destinationSyncMode: AirbyteDestinationSyncMode,
): void {
  const cursorField = configured.cursor_field?.length
    ? configured.cursor_field
    : sourceStream.default_cursor_field;
  if (syncMode === 'incremental' && cursorField?.length
    && !selectionIncludesPath(selectedFields, cursorField)) {
    throw new StreamConfigurationError(
      `selectedFields must include cursor field ${cursorField.join('.')} for stream ${sourceStream.name}`,
    );
  }

  const requiresPrimaryKey = destinationSyncMode === 'append_dedup'
    || destinationSyncMode === 'update'
    || destinationSyncMode === 'soft_delete';
  const primaryKeys = configured.primary_key?.length
    ? configured.primary_key
    : sourceStream.source_defined_primary_key;
  if (!requiresPrimaryKey || !primaryKeys?.length) return;

  for (const primaryKey of primaryKeys) {
    if (!selectionIncludesPath(selectedFields, primaryKey)) {
      throw new StreamConfigurationError(
        `selectedFields must include primary key ${primaryKey.join('.')} for stream ${sourceStream.name}`,
      );
    }
  }
}

function selectionIncludesPath(selectedFields: string[][], requiredPath: string[]): boolean {
  return selectedFields.some((selectedPath) => selectedPath.length <= requiredPath.length
    && selectedPath.every((field, index) => field === requiredPath[index]));
}

function projectSchema(stream: AirbyteStream, paths: string[][]): JsonObject {
  try {
    return projectSelectedSchema(stream.json_schema, paths, stream.source_defined_primary_key ?? []);
  } catch (error) {
    if (error instanceof SchemaProjectionError) throw new StreamConfigurationError(error.message);
    throw error;
  }
}

function projectRecordData(data: JsonObject, paths: string[][]): JsonObject {
  const grouped = new Map<string, string[][]>();
  for (const path of paths) {
    const field = path[0];
    if (field === undefined) continue;
    const group = grouped.get(field) ?? [];
    group.push(path.slice(1));
    grouped.set(field, group);
  }

  const projected: JsonObject = {};
  for (const [field, remainingPaths] of grouped) {
    if (!Object.hasOwn(data, field)) continue;
    const value = data[field];
    if (value === undefined) continue;
    setJsonProperty(projected, field, remainingPaths.some((path) => path.length === 0)
      ? value
      : projectRecordValue(value, remainingPaths));
  }
  for (const [field, value] of Object.entries(data)) {
    if (field.startsWith('_ab_cdc_') && value !== undefined) setJsonProperty(projected, field, value);
  }
  return projected;
}

function setJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, { value, enumerable: true, configurable: true, writable: true });
}

function projectRecordValue(value: JsonValue, paths: string[][]): JsonValue {
  if (paths.some((path) => path.length === 0)) return value;
  if (Array.isArray(value)) return value.map((item) => projectRecordValue(item, paths));
  if (isObject(value)) return projectRecordData(value, paths);
  return value;
}

function configurationFromCatalogStream(stream: ConfiguredAirbyteStream): ConnectionStreamConfiguration {
  return {
    name: stream.stream.name,
    ...(stream.stream.namespace === undefined ? {} : { namespace: stream.stream.namespace }),
    syncMode: syncModeName(stream.sync_mode, stream.destination_sync_mode),
    ...(stream.cursor_field === undefined ? {} : { cursorField: stream.cursor_field }),
    ...(stream.primary_key === undefined ? {} : { primaryKey: stream.primary_key }),
    ...(stream.generation_id === undefined ? {} : { generationId: stream.generation_id }),
    ...(stream.minimum_generation_id === undefined
      ? {}
      : { minimumGenerationId: stream.minimum_generation_id }),
    ...(stream.sync_id === undefined ? {} : { syncId: stream.sync_id }),
    ...(typeof stream.destination_object_name === 'string'
      ? { destinationObjectName: stream.destination_object_name }
      : {}),
    ...(typeof stream.include_files === 'boolean' ? { includeFiles: stream.include_files } : {}),
  };
}

function syncModeName(
  syncMode: AirbyteSyncMode,
  destinationSyncMode: AirbyteDestinationSyncMode,
): string {
  if (destinationSyncMode === 'append_dedup') {
    return syncMode === 'incremental' ? 'incremental_deduped_history' : 'full_refresh_overwrite_deduped';
  }
  return `${syncMode}_${destinationSyncMode}`;
}

function readOptionalString(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): string | undefined {
  const value = aliasedValue(configuration, camelName, snakeName);
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new StreamConfigurationError(`${camelName} must be a non-empty string`);
  }
  return value;
}

function readOptionalStreamName(configuration: ConnectionStreamConfiguration | JsonObject): string | undefined {
  const value = aliasedValue(configuration, 'name', 'streamName');
  if (value !== undefined && typeof value !== 'string') {
    throw new StreamConfigurationError('name must be a string');
  }
  return value;
}

function readOptionalNullableString(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): string | null | undefined {
  const value = aliasedValue(configuration, camelName, snakeName);
  if (value === undefined) return undefined;
  if (value === null) return null;
  if (typeof value !== 'string') {
    throw new StreamConfigurationError(`${camelName} must be a string or null`);
  }
  return value;
}

function readOptionalBoolean(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): boolean | undefined {
  const value = aliasedValue(configuration, camelName, snakeName);
  if (value === undefined) return undefined;
  if (typeof value !== 'boolean') throw new StreamConfigurationError(`${camelName} must be a boolean`);
  return value;
}

function readOptionalNullableInteger(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): number | null | undefined {
  const value = aliasedValue(configuration, camelName, snakeName);
  if (value === undefined || value === null) return value;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new StreamConfigurationError(`${camelName} must be a non-negative safe integer or null`);
  }
  return value;
}

function requireObject(value: unknown, message: string): JsonObject {
  if (!isObject(value)) throw new StreamConfigurationError(message);
  return value;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function aliasedValue(
  configuration: ConnectionStreamConfiguration | JsonObject,
  camelName: string,
  snakeName: string,
): JsonValue | undefined {
  return Object.hasOwn(configuration, camelName)
    ? configuration[camelName]
    : configuration[snakeName];
}

function isDestinationSyncMode(value: string): value is AirbyteDestinationSyncMode {
  return value === 'append'
    || value === 'overwrite'
    || value === 'append_dedup'
    || value === 'update'
    || value === 'soft_delete';
}

function streamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}
