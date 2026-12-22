import { ConfigurationError } from '../core/errors.js';
import type { ElasticsearchConnection, ElasticsearchDestinationStream } from './elasticsearch-destination.js';
import { deleteMatchingDocuments } from './elasticsearch-delete.js';
import { asObject } from './elasticsearch-utils.js';

export const GENERATION_FIELD = '_airbyte_generation_id';

export function configureGeneration(stream: ElasticsearchDestinationStream): void {
  const { configured } = stream;
  if (configured.destination_sync_mode !== 'append_dedup') return;
  const generation = configured.generation_id;
  const minimum = configured.minimum_generation_id ?? 0;
  if ((generation != null && (!Number.isSafeInteger(generation) || generation < 0))
    || !Number.isSafeInteger(minimum) || minimum < 0 || minimum > (generation ?? 0)) {
    throw new ConfigurationError('Invalid Elasticsearch generation IDs for ' + configured.stream.name);
  }
  const properties = asObject(configured.stream.json_schema.properties) ?? {};
  if (Object.hasOwn(properties, GENERATION_FIELD)) {
    throw new ConfigurationError('Elasticsearch append_dedup reserves ' + GENERATION_FIELD);
  }
  if (generation != null) stream.generationId = generation;
  stream.minimumGenerationId = minimum;
}

export function withGenerationMapping(mapping: Record<string, unknown>, index: string): Record<string, unknown> {
  const properties = asObject(mapping.properties) ?? {};
  const existing = asObject(properties[GENERATION_FIELD]);
  if (mapping.enabled === false || (Object.hasOwn(properties, GENERATION_FIELD)
    && (existing?.type !== 'long' || existing.index === false || existing.doc_values === false
      || existing.null_value !== undefined || existing.ignore_malformed === true))) {
    throw new ConfigurationError('Elasticsearch index ' + index + ' has an incompatible generation mapping');
  }
  return { ...mapping, properties: { ...properties, [GENERATION_FIELD]: existing ?? { type: 'long' } } };
}

export async function ensureGenerationMapping(
  connection: ElasticsearchConnection,
  stream: ElasticsearchDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  if (stream.generationId === undefined) return;
  const mapping = await connection.indexMapping(stream.writeIndex, signal);
  const next = withGenerationMapping(mapping, stream.writeIndex);
  if (Object.hasOwn(asObject(mapping.properties) ?? {}, GENERATION_FIELD)) return;
  const properties = asObject(next.properties) ?? {};
  await connection.requestJson('PUT', encodeURIComponent(stream.writeIndex) + '/_mapping',
    JSON.stringify({ properties: { [GENERATION_FIELD]: properties[GENERATION_FIELD] } }), signal, undefined, 'application/json');
  const confirmed = await connection.indexMapping(stream.writeIndex, signal);
  withGenerationMapping(confirmed, stream.writeIndex);
  if (!Object.hasOwn(asObject(confirmed.properties) ?? {}, GENERATION_FIELD)) {
    throw new ConfigurationError('Elasticsearch did not confirm the generation mapping for ' + stream.index);
  }
}

export async function cleanPreviousGenerations(
  connection: ElasticsearchConnection,
  stream: ElasticsearchDestinationStream,
  signal?: AbortSignal,
): Promise<void> {
  const minimum = stream.minimumGenerationId ?? 0;
  if (minimum === 0) return;
  await deleteMatchingDocuments(connection, stream.writeIndex, {
    bool: {
      should: [
        { range: { [GENERATION_FIELD]: { lt: minimum } } },
        { bool: { must_not: [{ exists: { field: GENERATION_FIELD } }] } },
      ],
      minimum_should_match: 1,
    },
  }, signal);
}
