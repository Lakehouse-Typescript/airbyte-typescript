import type { JsonObject } from '../protocol/types.js';

export function needsStagedRecordBaseline(data: JsonObject, columns: Iterable<string>): boolean {
  for (const name of columns) {
    if (name !== '_airbyte_generation_id' && name !== '_ab_cdc_truncate'
      && name !== '_ab_cdc_deleted_at' && !Object.hasOwn(data, name)) return true;
  }
  return false;
}
