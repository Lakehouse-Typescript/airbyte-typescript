import { types } from 'pg';
import type { Client } from 'pg';
import { parse as parsePostgresArray } from 'postgres-array';
import { ConfigurationError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import type { JsonValue } from '../protocol/types.js';

type TemporalKind = 'date' | 'timestamp' | 'timestamptz';
type TextParser = (value: string) => unknown;

const temporalTypes = new Map<number, TemporalKind>([
  [1082, 'date'], [1114, 'timestamp'], [1184, 'timestamptz'],
]);
const temporalArrays = new Map<number, TemporalKind>([
  [1182, 'date'], [1115, 'timestamp'], [1185, 'timestamptz'],
]);
const sourceParsers = new Map<number, TextParser>();
for (const [oid, kind] of temporalTypes) {
  sourceParsers.set(oid, (value) => postgresTemporalText(value, kind));
}
for (const [oid, kind] of temporalArrays) {
  sourceParsers.set(oid, (value) => parsePostgresArray(value, (entry) => postgresTemporalText(entry, kind)));
}
for (const oid of [114, 3802]) sourceParsers.set(oid, (value) => new PostgresJsonValue(value));
for (const oid of [199, 3807]) sourceParsers.set(oid, (value) => parsePostgresArray(value, (entry) => new PostgresJsonValue(entry)));

export class PostgresSourceTypes {
  private readonly parsers = new Map(sourceParsers);
  private loaded = false;

  async load(client: Client): Promise<void> {
    if (this.loaded) return;
    // Resolve domains and their array types to the same parsers used for built-in types.
    const result = await client.query<{ oid: string; base_oid: string; array_oid: string }>(
      `SELECT oid::text, typbasetype::text AS base_oid, typarray::text AS array_oid
       FROM pg_catalog.pg_type WHERE typtype = 'd' OR oid IN (1082, 1114, 1184)`,
    );
    const bases = new Map<number, number>();
    const elements = new Map<number, number>();
    for (const row of result.rows) {
      const oid = Number(row.oid);
      const base = Number(row.base_oid);
      const array = Number(row.array_oid);
      if (base !== 0) bases.set(oid, base);
      if (array !== 0) elements.set(array, oid);
    }
    const resolving = new Set<number>();
    const resolve = (oid: number): TextParser | undefined => {
      const existing = this.parsers.get(oid);
      if (existing !== undefined) return existing;
      if (resolving.has(oid)) return undefined;
      resolving.add(oid);
      const base = bases.get(oid);
      const element = elements.get(oid);
      const baseParser = base === undefined ? undefined : resolve(base);
      const elementParser = element === undefined ? undefined : resolve(element);
      const parser = baseParser ?? (elementParser === undefined
        ? undefined
        : (value: string) => parsePostgresArray(value, elementParser));
      resolving.delete(oid);
      if (parser !== undefined) this.parsers.set(oid, parser);
      return parser;
    };
    for (const oid of [...bases.keys(), ...elements.keys()]) resolve(oid);
    this.loaded = true;
  }

  parser(oid: number): TextParser | undefined {
    return this.parsers.get(oid);
  }

  getTypeParser(oid: number, format?: 'text' | 'binary'): ReturnType<typeof types.getTypeParser> {
    return (format === undefined || format === 'text' ? this.parser(oid) : undefined)
      ?? types.getTypeParser(oid, format);
  }
}

export class PostgresJsonValue {
  constructor(private readonly text: string) {}

  // Parse outside the driver's row callback so a bad value can close the cursor cleanly.
  toJson(): JsonValue {
    try {
      return parseJsonWithNumberFidelity(this.text) as JsonValue;
    } catch (error) {
      if (error instanceof JsonNumberPrecisionError) throw new ConfigurationError('PostgreSQL JSON: ' + error.message, { cause: error });
      throw new ConfigurationError('PostgreSQL returned invalid JSON', { cause: error });
    }
  }
}

function postgresTemporalText(value: string, kind: TemporalKind): string {
  if (value === 'infinity' || value === '-infinity') return value;
  const match = /^(\d{4,})-(\d{2})-(\d{2})(?: (\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)([+-]\d{2}(?::\d{2}(?::\d{2})?)?)?)?( BC)?$/u.exec(value);
  if (match === null || (kind === 'date' ? match[4] !== undefined : match[4] === undefined)
    || (kind === 'timestamptz' ? !/^\+00(?::00(?::00)?)?$/u.test(match[5] ?? '') : match[5] !== undefined)) {
    throw new ConfigurationError(`PostgreSQL returned an unexpected ${kind} value`);
  }
  const year = BigInt(match[1]!);
  const astronomicalYear = match[6] === undefined ? year : 1n - year;
  const yearText = astronomicalYear < 0n
    ? `-${(-astronomicalYear).toString().padStart(6, '0')}`
    : astronomicalYear > 9999n
      ? `+${astronomicalYear.toString().padStart(6, '0')}`
      : astronomicalYear.toString().padStart(4, '0');
  const date = `${yearText}-${match[2]}-${match[3]}`;
  return kind === 'date' ? date : `${date}T${match[4]}${kind === 'timestamptz' ? 'Z' : ''}`;
}
