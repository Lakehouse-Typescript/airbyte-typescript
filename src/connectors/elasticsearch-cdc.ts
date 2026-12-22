import type { JsonObject } from '../protocol/types.js';
import type { ElasticsearchDestinationStream } from './elasticsearch-destination.js';
import { asObject } from './elasticsearch-utils.js';

export function cdcAction(
  stream: ElasticsearchDestinationStream,
  incoming: JsonObject,
  document: JsonObject,
): 'index' | 'update' | 'delete' | 'truncate' {
  if (stream.configured.destination_sync_mode !== 'append_dedup') return 'index';
  if (incoming._ab_cdc_truncate === true) return 'truncate';
  if (incoming._ab_cdc_deleted_at != null) return 'delete';
  const properties = asObject(stream.configured.stream.json_schema.properties) ?? {};
  const cdc = Object.keys(properties).some((key) => key.startsWith('_ab_cdc_'))
    || Object.keys(incoming).some((key) => key.startsWith('_ab_cdc_'));
  if (cdc && Object.keys(properties).some((key) => !key.startsWith('_ab_cdc_')
    && key !== '_airbyte_generation_id' && !Object.hasOwn(document, key))) return 'update';
  return 'index';
}
