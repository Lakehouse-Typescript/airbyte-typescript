import { isDeepStrictEqual } from 'node:util';
import { ConfigurationError, SyncError } from '../core/errors.js';
import type { ElasticsearchConnection, ElasticsearchDestinationStream } from './elasticsearch-destination.js';
import { asObject } from './elasticsearch-utils.js';

export function dedupMetadata(index: string, paths: string[][]): Record<string, unknown> {
  return { version: 1, target: index, paths };
}

export async function prepareDedupIndex(
  connection: ElasticsearchConnection,
  stream: ElasticsearchDestinationStream,
  signal?: AbortSignal,
): Promise<{ index: string; uuid: string }> {
  const paths = stream.dedupKeys;
  if (paths === undefined) throw new ConfigurationError('Elasticsearch append_dedup requires primary key paths');
  let target = await connection.target(stream.index, signal);
  if (target.kind === 'missing') {
    await connection.ensureIndex(stream.index, signal);
    target = await connection.target(stream.index, signal);
  }
  if (target.kind === 'missing' || target.kind === 'alias' && target.indices.length !== 1) {
    throw new ConfigurationError('Elasticsearch append_dedup needs a single destination index for ' + stream.index);
  }
  if (target.kind === 'alias') {
    const options = target.indices[0]!.options;
    if (options.is_write_index === false || Object.keys(options).some((key) =>
      !['is_write_index', 'is_hidden', 'filter'].includes(key))) {
      throw new ConfigurationError('Elasticsearch append_dedup needs an unrouted write alias for ' + stream.index);
    }
  }
  const physical = target.kind === 'index' ? stream.index : target.indices[0]!.name;
  const settings = await connection.rawIndexSettings(physical, signal);
  const uuid = settings['index.uuid'];
  if (typeof uuid !== 'string') throw new SyncError('Elasticsearch returned an invalid index identity for ' + physical);
  for (const key of ['index.default_pipeline', 'index.final_pipeline']) {
    if (settings[key] !== undefined && settings[key] !== '_none' && settings[key] !== '') {
      throw new ConfigurationError('Elasticsearch append_dedup needs a destination without ingest pipelines: ' + stream.index);
    }
  }
  const mapping = await connection.indexMapping(physical, signal);
  const metadata = asObject(mapping._meta) ?? {};
  const expected = dedupMetadata(stream.index, paths);
  if (isDeepStrictEqual(metadata.airbyte_typescript_dedup, expected)) return { index: physical, uuid };
  if (target.kind === 'alias' || Object.keys(target.aliases).length > 0) {
    throw new ConfigurationError('Run full-refresh append_dedup for Elasticsearch target ' + stream.index + ' to establish its keys');
  }
  const refresh = asObject(await connection.requestJson('POST', encodeURIComponent(physical) + '/_refresh', undefined, signal));
  if (asObject(refresh?._shards)?.failed !== 0) {
    throw new SyncError('Elasticsearch could not refresh ' + physical + ' before checking its primary keys');
  }
  const count = asObject(await connection.requestJson('GET', encodeURIComponent(physical) + '/_count', undefined, signal));
  const shards = asObject(count?._shards);
  if (count?.count !== 0 || shards?.failed !== 0) {
    throw new ConfigurationError('Run full-refresh append_dedup for Elasticsearch target ' + stream.index + ' to establish its keys');
  }
  await connection.setIndexMetadata(physical, { ...metadata, airbyte_typescript_dedup: expected }, signal);
  const confirmed = asObject((await connection.indexMapping(physical, signal))._meta);
  if (!isDeepStrictEqual(confirmed?.airbyte_typescript_dedup, expected)) {
    throw new SyncError('Elasticsearch did not confirm the primary keys for ' + stream.index);
  }
  return { index: physical, uuid };
}

export async function verifyDedupIndex(
  connection: ElasticsearchConnection,
  stream: ElasticsearchDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  if (stream.dedupIndexUuid === undefined || stream.dedupKeys === undefined) return;
  const target = await connection.target(stream.index, signal);
  const physical = target.kind === 'index' ? stream.index
    : target.kind === 'alias' && target.indices.length === 1 ? target.indices[0]!.name : undefined;
  if (physical !== stream.writeIndex || target.kind === 'alias'
    && (target.indices[0]!.options.is_write_index === false || Object.keys(target.indices[0]!.options)
      .some((key) => !['is_write_index', 'is_hidden', 'filter'].includes(key)))) {
    throw new SyncError('Elasticsearch destination changed during append_dedup: ' + stream.index);
  }
  const settings = await connection.rawIndexSettings(physical, signal);
  if (settings['index.uuid'] !== stream.dedupIndexUuid
    || ['index.default_pipeline', 'index.final_pipeline'].some((key) =>
      settings[key] !== undefined && settings[key] !== '_none' && settings[key] !== '')) {
    throw new SyncError('Elasticsearch destination changed during append_dedup: ' + stream.index);
  }
  const metadata = asObject((await connection.indexMapping(physical, signal))._meta);
  if (!isDeepStrictEqual(metadata?.airbyte_typescript_dedup, dedupMetadata(stream.index, stream.dedupKeys))) {
    throw new SyncError('Elasticsearch primary keys changed during append_dedup: ' + stream.index);
  }
}

export async function invalidateDedupIndex(
  connection: ElasticsearchConnection,
  index: string,
  signal?: AbortSignal,
): Promise<void> {
  const target = await connection.target(index, signal);
  if (target.kind === 'missing') return;
  const indices = target.kind === 'index' ? [index] : target.indices.map((entry) => entry.name);
  for (const name of indices) {
    const mapping = await connection.indexMapping(name, signal);
    const metadata = asObject(mapping._meta);
    if (metadata === undefined || !Object.hasOwn(metadata, 'airbyte_typescript_dedup')) continue;
    const next = { ...metadata };
    delete next.airbyte_typescript_dedup;
    await connection.setIndexMetadata(name, next, signal);
  }
}
