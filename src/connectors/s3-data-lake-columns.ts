import type { RestTable } from 'iceberg-typescript/rest';
import { ConfigurationError } from '../core/errors.js';

type Column = RestTable['schema']['fields'][number];
const sourceMarker = 'airbyte.source-name.v1=';
const normalizedReservedNames = new Set([
  'constraint', 'current_date', 'current_time', 'current_timestamp',
  'current_user', 'localtime', 'localtimestamp',
]);

function normalizeColumnName(value: string): string {
  const normalized = value.normalize('NFD').replace(/\p{M}/gu, '')
    .replace(/[^A-Za-z0-9_]/gu, '_').toLowerCase();
  const safe = normalized.length === 0 ? '_' : normalized;
  return normalizedReservedNames.has(safe) ? `_${safe}` : safe;
}

function mappingError(path: string, field: string): ConfigurationError {
  return new ConfigurationError(
    `Ambiguous Iceberg column mapping for ${path}.${field}. ` +
    'Verify the original source names and add airbyte.source-name.v1 annotations to the field docs, or sync to a new table.',
  );
}

function annotatedSource(column: Column, path: string): string | undefined {
  const lines = column.doc?.split(/\r?\n/u).filter(line => line.startsWith('airbyte.source-name.')) ?? [];
  if (lines.length === 0) return undefined;
  if (lines.length === 1 && lines[0]!.startsWith(sourceMarker)) {
    try {
      const name: unknown = JSON.parse(lines[0]!.slice(sourceMarker.length));
      if (typeof name === 'string') return name;
    } catch {
      // Report the physical column and the recovery steps below.
    }
  }
  throw mappingError(path, column.name);
}

// A field doc travels with its Iceberg ID in the same schema commit, including
// fields inside lists. Suffixes are allocated only for newly observed names.
export function normalizedColumns(
  sources: string[], existing: readonly Column[], path: string,
): Map<string, { name: string; doc: string }> {
  const used = new Set(existing.map(field => field.name));
  const mapped = new Map<string, { name: string; doc: string }>();
  const legacy = new Map<string, Column>();
  for (const field of existing) {
    const source = annotatedSource(field, path);
    if (source === undefined) {
      legacy.set(field.name, field);
    } else {
      if (mapped.has(source)) throw mappingError(path, field.name);
      mapped.set(source, { name: field.name, doc: field.doc! });
    }
  }

  // Before annotations, a collision was resolved by JSON property order.
  // Only adopt a legacy column when its source can be identified uniquely.
  const pending = new Map<string, string[]>();
  for (const source of sources) {
    if (mapped.has(source)) continue;
    const base = normalizeColumnName(source);
    const group = pending.get(base) ?? [];
    group.push(source);
    pending.set(base, group);
  }
  for (const [name, field] of legacy) {
    const group = pending.get(name);
    // A literal "a_b_1" can also be the old suffix for a second "a_b".
    // An exact spelling in today's catalog cannot disambiguate a removed sibling.
    const base = name.replace(/_[1-9]\d*$/u, '');
    if (base !== name && used.has(`${base}_1`) && (pending.has(base) || (group && used.has(base)))) {
      throw mappingError(path, name);
    }
    if (group === undefined) continue;
    if (group.length > 1) throw mappingError(path, name);
    const source = group[0]!;
    const prefix = field.doc ? field.doc + '\n' : '';
    mapped.set(source, { name, doc: prefix + sourceMarker + JSON.stringify(source) });
  }

  const nextSuffix = new Map<string, number>();
  for (const source of sources) {
    if (mapped.has(source)) continue;
    const base = normalizeColumnName(source);
    let name = base;
    let suffix = nextSuffix.get(base) ?? 1;
    while (used.has(name)) name = `${base}_${suffix++}`;
    nextSuffix.set(base, suffix);
    used.add(name);
    mapped.set(source, { name, doc: sourceMarker + JSON.stringify(source) });
  }
  return mapped;
}
