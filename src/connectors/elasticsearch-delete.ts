import { SyncError } from '../core/errors.js';
import type { ElasticsearchConnection } from './elasticsearch-destination.js';
import { asObject } from './elasticsearch-utils.js';

export async function deleteMatchingDocuments(
  connection: ElasticsearchConnection,
  index: string,
  query: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<void> {
  const path = encodeURIComponent(index);
  const refresh = asObject(await connection.requestJson('POST', path + '/_refresh', undefined, signal));
  if (asObject(refresh?._shards)?.failed !== 0) {
    throw new SyncError('Elasticsearch could not refresh ' + index + ' before deleting documents');
  }
  const result = asObject(await connection.requestJson('POST',
    path + '/_delete_by_query?refresh=true&conflicts=abort&wait_for_completion=true',
    JSON.stringify({ query }), signal, undefined, 'application/json'));
  if (result?.timed_out !== false || result.version_conflicts !== 0
    || !Array.isArray(result.failures) || result.failures.length !== 0 || typeof result.deleted !== 'number') {
    throw new SyncError('Elasticsearch could not complete document deletion for ' + index);
  }
}
