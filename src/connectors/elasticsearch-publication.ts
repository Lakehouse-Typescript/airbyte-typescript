import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { ConfigurationError, SyncError } from '../core/errors.js';
import type { AirbyteMessage } from '../protocol/types.js';
import type {
  ElasticsearchConnection, ElasticsearchDestinationStream, ElasticsearchSettings, ElasticsearchTarget,
} from './elasticsearch-destination.js';
import { dedupMetadata } from './elasticsearch-dedup.js';
import { withGenerationMapping } from './elasticsearch-generation.js';
import { asObject, errorMessage, throwIfAborted } from './elasticsearch-utils.js';

interface ConcretePublication {
  stream: ElasticsearchDestinationStream;
  original?: { uuid: string; writeBlocked: boolean; replicas?: string };
  backup?: string;
  backupReady: boolean;
  backupUuid?: string;
  originalMetadata?: Record<string, unknown>;
}

export class ElasticsearchRecoveryError extends SyncError {}

export function stagingIndexName(index: string, token: string, prefix = 'airbyte_tmp_'): string {
  const suffix = createHash('sha256').update(index).digest('hex').slice(0, 12);
  return prefix + index.slice(0, 100) + '_' + suffix + '_' + token.replaceAll('-', '');
}

type MessageHandler = ((message: AirbyteMessage) => void | Promise<void>) | undefined;

export function validateConcreteTarget(index: string, target: ElasticsearchTarget): void {
  if (target.kind === 'index' && Object.keys(target.aliases).length > 0) {
    throw new ConfigurationError('Elasticsearch index ' + index + ' has other aliases and cannot be replaced safely');
  }
}

export function validateOverwriteTarget(
  index: string,
  target: ElasticsearchTarget,
  strategy: ElasticsearchSettings['overwriteStrategy'],
): void {
  validateConcreteTarget(index, target);
  if (target.kind !== 'alias') return;
  if (strategy === 'concrete_index') {
    throw new ConfigurationError('Elasticsearch target ' + index + ' is an alias. Use the atomic_alias strategy.');
  }
  aliasOptions(index, target.indices);
}

async function validateManagedTarget(
  connection: ElasticsearchConnection,
  index: string,
  target: ElasticsearchTarget,
  strategy: ElasticsearchSettings['overwriteStrategy'],
  signal?: AbortSignal,
): Promise<string> {
  const indices = target.kind === 'index' ? [index] : target.kind === 'alias' ? target.indices.map((entry) => entry.name) : [];
  const versions: Array<{ name: string; uuid: string; options?: Record<string, unknown> }> = [];
  for (const name of indices) {
    const settings = await connection.indexSettings(name, signal);
    if (settings.lifecycleManaged || settings.hidden) {
      throw new ConfigurationError('Elasticsearch index ' + name + ' is hidden or managed by a lifecycle policy');
    }
    if (settings.restricted || (strategy === 'atomic_alias' && settings.writeBlocked)) {
      throw new ConfigurationError('Elasticsearch index ' + name + ' is protected by an index block');
    }
    const options = target.kind === 'alias' ? target.indices.find((entry) => entry.name === name)?.options : undefined;
    versions.push({ name, uuid: settings.uuid, ...(options === undefined ? {} : { options }) });
  }
  versions.sort((a, b) => a.name.localeCompare(b.name));
  return JSON.stringify([target.kind, versions], (_key, value: unknown) => {
    const object = asObject(value);
    return object === undefined ? value : Object.fromEntries(Object.entries(object).sort(([a], [b]) => a.localeCompare(b)));
  });
}

function validateTargetVersion(stream: ElasticsearchDestinationStream, version: string): void {
  if (stream.targetVersion !== version) {
    throw new SyncError('Elasticsearch target changed during overwrite: ' + stream.index);
  }
}

function mappingSource(index: string, target: ElasticsearchTarget): string | undefined {
  if (target.kind === 'missing') return undefined;
  if (target.kind === 'index') return index;
  if (target.indices.length === 1) return target.indices[0]?.name;
  const writers = target.indices.filter(({ options }) => options.is_write_index === true);
  if (writers.length === 1) return writers[0]?.name;
  throw new ConfigurationError('Elasticsearch alias ' + index + ' needs one write index to preserve its mapping');
}

function compatibleIndexSettings(settings: Record<string, unknown>): Record<string, unknown> {
  const exact = new Set([
    'index.number_of_shards', 'index.number_of_replicas', 'index.number_of_routing_shards',
    'index.routing_partition_size', 'index.auto_expand_replicas', 'index.codec', 'index.mode',
    'index.refresh_interval',
  ]);
  const prefixes = ['index.analysis.', 'index.similarity.', 'index.mapping.', 'index.sort.',
    'index.max_', 'index.search.', 'index.queries.', 'index.translog.', 'index.merge.', 'index.routing.allocation.'];
  return Object.fromEntries(Object.entries(settings).filter(([key]) => exact.has(key)
    || (prefixes.some((prefix) => key.startsWith(prefix)) && !key.startsWith('index.routing.allocation.initial_recovery.'))));
}

function validateStagingPipelines(index: string, settings: Record<string, unknown>): void {
  for (const key of ['index.default_pipeline', 'index.final_pipeline']) {
    const pipeline = settings[key];
    if (pipeline !== undefined && pipeline !== '_none' && pipeline !== '') {
      throw new ConfigurationError('Elasticsearch overwrite target ' + index
        + ' uses an ingest pipeline. Use a staging template without pipelines or infer a fresh mapping.');
    }
  }
}

function aliasOptions(
  index: string,
  indices: Array<{ name: string; options: Record<string, unknown> }>,
): Record<string, unknown> {
  let common: Record<string, unknown> | undefined;
  for (const { options } of indices) {
    const current: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(options)) {
      if (key === 'is_write_index') continue;
      if (key !== 'filter' && key !== 'is_hidden') {
        throw new ConfigurationError('Elasticsearch alias ' + index + ' uses unsupported routing or options');
      }
      current[key] = value;
    }
    if (common !== undefined && !isDeepStrictEqual(common, current)) {
      throw new ConfigurationError('Elasticsearch alias ' + index + ' has different options across its indices');
    }
    common = current;
  }
  return common ?? {};
}

export async function createStage(
  connection: ElasticsearchConnection,
  stream: ElasticsearchDestinationStream,
  settings: ElasticsearchSettings,
  signal?: AbortSignal,
): Promise<void> {
  const target = await connection.target(stream.index, signal);
  validateOverwriteTarget(stream.index, target, settings.overwriteStrategy);
  stream.targetVersion = await validateManagedTarget(connection, stream.index, target, settings.overwriteStrategy, signal);
  const source = settings.mappingStrategy === 'preserve_existing' ? mappingSource(stream.index, target) : undefined;
  const definition = source === undefined ? undefined : await connection.indexDefinition(source, signal);
  if (definition !== undefined && source !== undefined) validateStagingPipelines(source, definition.settings);
  const originalMapping = definition?.mapping ?? {};
  const mapping = stream.generationId === undefined ? originalMapping : withGenerationMapping(originalMapping, stream.index);
  const metadata = { ...asObject(mapping._meta) };
  delete metadata.airbyte_typescript_dedup;
  if (stream.dedupKeys !== undefined) {
    metadata.airbyte_typescript_dedup = dedupMetadata(stream.index, stream.dedupKeys);
  }
  const indexSettings = compatibleIndexSettings(definition?.settings ?? {});
  if (settings.overwriteStrategy === 'concrete_index') {
    delete indexSettings['index.auto_expand_replicas'];
    indexSettings['index.number_of_replicas'] = 0;
  }
  const body = JSON.stringify({
    settings: indexSettings,
    mappings: { ...mapping, _meta: { ...metadata, airbyte_typescript: { target: stream.index, token: stream.stagingToken } } },
  });
  const result = asObject(await connection.requestJson('PUT', encodeURIComponent(stream.writeIndex), body,
    signal, undefined, 'application/json'));
  if (result?.acknowledged !== true) throw new SyncError('Elasticsearch did not confirm staging index creation');
  const stageTarget = await connection.target(stream.writeIndex, signal);
  if (stageTarget.kind !== 'index' || Object.keys(stageTarget.aliases).length > 0) {
    throw new ConfigurationError('Elasticsearch staging index ' + stream.writeIndex + ' acquired an alias from a template');
  }
  validateStagingPipelines(stream.writeIndex, await connection.rawIndexSettings(stream.writeIndex, signal));
}

export async function deleteOwnedIndex(
  connection: ElasticsearchConnection,
  index: string,
  target: string,
  token?: string,
  allowAliases = false,
): Promise<void> {
  const metadata = await connection.target(index);
  if (metadata.kind !== 'index' || (!allowAliases && Object.keys(metadata.aliases).length > 0)) return;
  if (await connection.ownsIndex(index, target, token)) await connection.deleteIndexIfExists(index);
}

export async function updateAliases(
  connection: ElasticsearchConnection,
  actions: Array<Record<string, unknown>>,
  signal?: AbortSignal,
): Promise<void> {
  const result = asObject(await connection.requestJson('POST', '_aliases', JSON.stringify({ actions }),
    signal, undefined, 'application/json'));
  if (result?.acknowledged !== true || result.errors === true) {
    throw new SyncError('Elasticsearch did not confirm every alias action');
  }
}

export async function publishAtomicAliases(
  connection: ElasticsearchConnection,
  streams: ElasticsearchDestinationStream[],
  onMessage: MessageHandler,
  signal?: AbortSignal,
): Promise<void> {
  const actions: Array<Record<string, unknown>> = [];
  const previous: Array<{ index: string; target: string }> = [];
  for (const stream of streams) {
    const target = await connection.target(stream.index, signal);
    validateOverwriteTarget(stream.index, target, 'atomic_alias');
    validateTargetVersion(stream, await validateManagedTarget(connection, stream.index, target, 'atomic_alias', signal));
    let options: Record<string, unknown> = {};
    if (target.kind === 'index') {
      actions.push({ remove_index: { index: stream.index } });
    } else if (target.kind === 'alias') {
      options = aliasOptions(stream.index, target.indices);
      for (const { name } of target.indices) {
        actions.push({ remove: { index: name, alias: stream.index, must_exist: true } });
        previous.push({ index: name, target: stream.index });
      }
    }
    actions.push({ add: { ...options, index: stream.writeIndex, alias: stream.index, is_write_index: true } });
  }
  try {
    await updateAliases(connection, actions, signal);
  } catch (error) {
    let published: boolean[];
    try {
      published = await Promise.all(streams.map(async (stream) => {
        const target = await connection.target(stream.index);
        return target.kind === 'alias' && target.indices.length === 1 && target.indices[0]?.name === stream.writeIndex;
      }));
    } catch (verificationError) {
      throw new SyncError('Elasticsearch publication could not be verified. Check the staging indices: '
        + streams.map((stream) => stream.writeIndex).join(', '), { cause: verificationError });
    }
    if (!published.every(Boolean)) {
      if (published.some(Boolean)) {
        throw new SyncError('Elasticsearch publication was partially applied. Check targets: '
          + streams.map((stream) => stream.index + ' -> ' + stream.writeIndex).join(', '), { cause: error });
      }
      throw error;
    }
  }
  for (const { index, target } of previous) {
    try {
      await deleteOwnedIndex(connection, index, target);
    } catch {
      await warn(onMessage, 'Check Elasticsearch previous index cleanup for ' + index);
    }
  }
}

export async function publishConcreteIndices(
  connection: ElasticsearchConnection,
  streams: ElasticsearchDestinationStream[],
  onMessage: MessageHandler,
  signal?: AbortSignal,
): Promise<void> {
  const publications: ConcretePublication[] = [];
  try {
    for (const stream of streams) {
      const target = await connection.target(stream.index, signal);
      validateOverwriteTarget(stream.index, target, 'concrete_index');
      validateTargetVersion(stream, await validateManagedTarget(connection, stream.index, target, 'concrete_index', signal));
      const publication: ConcretePublication = { stream, backupReady: false };
      if (target.kind === 'index') {
        const original = await connection.indexSettings(stream.index, signal);
        if (original.lifecycleManaged) {
          throw new ConfigurationError('Elasticsearch index ' + stream.index + ' is managed by a lifecycle policy');
        }
        if (original.autoExpand !== undefined && original.autoExpand !== 'false') {
          throw new ConfigurationError('Elasticsearch index ' + stream.index + ' uses auto-expanded replicas');
        }
        await connection.waitForIndex(stream.index, 'green', signal);
        publication.original = original;
        publication.backup = stagingIndexName(stream.index, randomUUID(), 'airbyte_previous_');
      }
      await connection.blockWrites(stream.writeIndex, signal);
      await connection.waitForIndex(stream.writeIndex, 'green', signal);
      publications.push(publication);
    }

    for (const publication of publications) {
      const { stream, original, backup } = publication;
      throwIfAborted(signal);
      if (original !== undefined && backup !== undefined) {
        const current = await connection.indexSettings(stream.index, signal);
        if (current.uuid !== original.uuid) throw new SyncError('Elasticsearch target changed during overwrite: ' + stream.index);
        if (!current.writeBlocked) await connection.blockWrites(stream.index, signal);
        await connection.cloneBlockedIndex(stream.index, backup, '0', signal);
        const backupTarget = await connection.target(backup, signal);
        if (backupTarget.kind !== 'index' || Object.keys(backupTarget.aliases).length > 0) {
          throw new SyncError('Elasticsearch recovery index has unexpected aliases: ' + backup);
        }
        const mapping = await connection.indexMapping(backup, signal);
        publication.originalMetadata = asObject(mapping._meta) ?? {};
        await connection.setIndexMetadata(backup, { ...publication.originalMetadata,
          airbyte_typescript_recovery: { target: stream.index, token: stream.stagingToken } }, signal);
        publication.backupUuid = (await connection.indexSettings(backup, signal)).uuid;
        publication.backupReady = true;
        const blocked = await connection.indexSettings(stream.index, signal);
        if (blocked.uuid !== original.uuid) throw new SyncError('Elasticsearch target changed during overwrite: ' + stream.index);
        await connection.deleteIndexIfExists(stream.index, signal);
      }
      await connection.cloneBlockedIndex(stream.writeIndex, stream.index, original?.replicas, signal);
      if (!await connection.ownsIndex(stream.index, stream.index, stream.stagingToken, signal)) {
        throw new SyncError('Elasticsearch did not confirm the installed index ' + stream.index);
      }
      if (original?.writeBlocked !== true) await connection.unblockWrites(stream.index, signal);
    }
  } catch (error) {
    const failures: string[] = [];
    for (const publication of [...publications].reverse()) {
      try {
        await restoreConcreteIndex(connection, publication);
      } catch (recoveryError) {
        failures.push(publication.stream.index + (publication.backup === undefined ? '' : ' (backup ' + publication.backup + ')')
          + ': ' + errorMessage(recoveryError));
      }
    }
    if (failures.length > 0) {
      throw new ElasticsearchRecoveryError('Elasticsearch overwrite recovery needs attention. ' + failures.join(' | '), { cause: error });
    }
    for (const publication of publications) await cleanupBackup(connection, publication, onMessage);
    throw error;
  }
  for (const publication of publications) await cleanupBackup(connection, publication, onMessage);
}

async function restoreConcreteIndex(
  connection: ElasticsearchConnection,
  publication: ConcretePublication,
): Promise<void> {
  const { stream, original, backup, backupReady } = publication;
  const target = await connection.target(stream.index);
  if (target.kind === 'alias') throw new SyncError('Target is now an alias');
  if (target.kind === 'index') {
    const current = await connection.indexSettings(stream.index);
    if (original !== undefined && current.uuid === original.uuid) {
      if (!original.writeBlocked && current.writeBlocked) await connection.unblockWrites(stream.index);
      return;
    }
    if (original !== undefined && await isRecoveryIndex(connection, stream)) {
      await finishRestoredIndex(connection, publication);
      return;
    }
    if (!await connection.ownsIndex(stream.index, stream.index, stream.stagingToken)) {
      throw new SyncError('Target was replaced by another writer');
    }
    if (original !== undefined && !backupReady) throw new SyncError('Recovery copy is unavailable');
    if (Object.keys(target.aliases).length > 0) throw new SyncError('Installed target has other aliases');
    if (original !== undefined) await verifyRecoveryIndex(connection, publication);
    await connection.deleteIndexIfExists(stream.index);
  }
  if (original === undefined) return;
  const currentBackup = await verifyRecoveryIndex(connection, publication);
  if (backup === undefined) throw new SyncError('Recovery copy is unavailable');
  if (!currentBackup.writeBlocked) await connection.blockWrites(backup);
  try {
    await connection.cloneBlockedIndex(backup, stream.index, original.replicas);
  } catch (error) {
    if (!await isRecoveryIndex(connection, stream)) throw error;
    await connection.waitForIndex(stream.index, 'yellow');
  }
  await finishRestoredIndex(connection, publication);
}

async function isRecoveryIndex(connection: ElasticsearchConnection, stream: ElasticsearchDestinationStream): Promise<boolean> {
  try {
    const mapping = await connection.indexMapping(stream.index);
    const marker = asObject(asObject(mapping._meta)?.airbyte_typescript_recovery);
    return marker?.target === stream.index && marker.token === stream.stagingToken && stream.stagingToken !== undefined;
  } catch {
    return false;
  }
}

async function finishRestoredIndex(connection: ElasticsearchConnection, publication: ConcretePublication): Promise<void> {
  const { stream, original, originalMetadata } = publication;
  if (original === undefined || originalMetadata === undefined) throw new SyncError('Recovery metadata is unavailable');
  if (!original.writeBlocked) {
    try {
      await connection.unblockWrites(stream.index);
    } catch (error) {
      if ((await connection.indexSettings(stream.index)).writeBlocked) throw error;
    }
  }
  try {
    await connection.setIndexMetadata(stream.index, originalMetadata);
  } catch (error) {
    const mapping = await connection.indexMapping(stream.index);
    if (!isDeepStrictEqual(asObject(mapping._meta) ?? {}, originalMetadata)) throw error;
  }
}

async function verifyRecoveryIndex(
  connection: ElasticsearchConnection,
  publication: ConcretePublication,
): Promise<{ uuid: string; writeBlocked: boolean }> {
  const { backup, backupReady, backupUuid } = publication;
  if (!backupReady || backup === undefined || backupUuid === undefined) {
    throw new SyncError('Recovery copy is unavailable');
  }
  const current = await connection.indexSettings(backup);
  if (current.uuid !== backupUuid) throw new SyncError('Recovery copy was replaced');
  await connection.waitForIndex(backup, 'green');
  return current;
}

async function cleanupBackup(
  connection: ElasticsearchConnection,
  publication: ConcretePublication,
  onMessage: MessageHandler,
): Promise<void> {
  const { backup, backupReady, backupUuid } = publication;
  if (backup === undefined) return;
  try {
    const target = await connection.target(backup);
    if (target.kind === 'missing') return;
    if (!backupReady || backupUuid === undefined || target.kind !== 'index' || Object.keys(target.aliases).length > 0
      || (await connection.indexSettings(backup)).uuid !== backupUuid) {
      await warn(onMessage, 'Check Elasticsearch recovery index ' + backup);
      return;
    }
    await connection.deleteIndexIfExists(backup);
  } catch {
    await warn(onMessage, 'Check Elasticsearch recovery index ' + backup);
  }
}

export async function warn(onMessage: MessageHandler, message: string): Promise<void> {
  try {
    await onMessage?.({ type: 'LOG', log: { level: 'WARN', message } });
  } catch {
    // Cleanup must preserve the original operation's result.
  }
}

