import { ConfigurationError } from '../core/errors.js';
import type { JsonObject, JsonValue } from '../protocol/types.js';
import type { HttpStateMigration } from './http.js';
import { evaluateJinjaExpression } from './jinja.js';

interface MigrationContext {
  parameters: JsonObject;
  configuration: JsonObject;
}

type MigrationConstructor = new (context: MigrationContext) => HttpStateMigration;

function isObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function truthy(value: unknown): boolean {
  if (Array.isArray(value)) return value.length > 0;
  if (isObject(value)) return Object.keys(value).length > 0;
  return Boolean(value);
}

function integer(value: unknown): number | undefined {
  let result: number;
  if (typeof value === 'boolean') result = Number(value);
  else if (typeof value === 'number' && Number.isFinite(value)) result = Math.trunc(value);
  else if (typeof value === 'string' && /^[+-]?\d(?:_?\d)*$/u.test(value.trim())) {
    result = Number(value.trim().replaceAll('_', ''));
  } else return undefined;
  return Number.isSafeInteger(result) ? result : undefined;
}

function dateMicroseconds(value: unknown, allowEpoch = true): bigint {
  if (allowEpoch && (typeof value === 'number' || typeof value === 'string' && /^-?\d+$/u.test(value))) {
    const seconds = integer(value);
    if (seconds === undefined || seconds < 0 || String(seconds).length > 10) {
      throw new ConfigurationError('Invalid Unix timestamp in state migration');
    }
    return BigInt(seconds) * 1_000_000n;
  }
  if (typeof value !== 'string') throw new ConfigurationError('Invalid datetime in state migration');
  const result = evaluateJinjaExpression("format_datetime(value, '%epoch_microseconds')", { value });
  if (typeof result !== 'string' || !/^-?\d+$/u.test(result)) {
    throw new ConfigurationError('Invalid datetime in state migration');
  }
  return BigInt(result);
}

function formatDate(value: unknown, format: string): string {
  const micros = dateMicroseconds(value);
  if (format === '%s') return String(micros / 1_000_000n);
  if (format === '%ms') return String(micros / 1_000n);
  if (format === '%epoch_microseconds') return String(micros);
  const isEpoch = typeof value === 'number' || typeof value === 'string' && /^-?\d+$/u.test(value);
  let date = isEpoch ? String(integer(value)) : String(value);
  let outputFormat = format;
  const zone = /[Tt ]\d{2}:\d{2}/u.test(date) ? /(Z|[+-]\d{2}(?::?\d{2})?)$/iu.exec(date)?.[1] : undefined;
  if (zone !== undefined) {
    date = date.slice(0, -zone.length);
    const offset = zone.toUpperCase() === 'Z' ? '+0000' : zone.replace(':', '').padEnd(5, '0');
    outputFormat = format.replace(/%(?:%|z|Z)/gu, (directive) => {
      if (directive === '%%') return directive;
      if (directive === '%z') return offset;
      return offset === '+0000' || offset === '-0000' ? 'UTC' : '';
    });
  }
  const result = evaluateJinjaExpression(
    isEpoch ? "format_datetime(value, format, '%s')" : 'format_datetime(value, format)',
    { value: date, format: outputFormat },
  );
  if (typeof result !== 'string') throw new ConfigurationError('Invalid datetime format in state migration');
  return result;
}

class NestedLegacyToPerPartitionStateMigration implements HttpStateMigration {
  private readonly cursorField: string;
  private readonly partitionFields: string[];
  private readonly integerIds: boolean;

  constructor({ parameters }: MigrationContext) {
    const { cursor_field: cursor, partition_fields: fields, integer_ids: integerIds } = parameters;
    if (typeof cursor !== 'string' || !cursor || !Array.isArray(fields)
      || !fields.every((field): field is string => typeof field === 'string' && field.length > 0)
      || integerIds !== undefined && typeof integerIds !== 'boolean') {
      throw new ConfigurationError('Nested state migration requires cursor_field and partition_fields');
    }
    this.cursorField = cursor;
    this.partitionFields = fields;
    this.integerIds = integerIds ?? true;
  }

  shouldMigrate(state: JsonObject): boolean {
    if (!Object.keys(state).length || Object.hasOwn(state, 'states') || Object.hasOwn(state, 'state')) return false;
    const matches = (node: JsonValue, depth: number): boolean => {
      if (!isObject(node) || !Object.keys(node).length) return false;
      if (depth === this.partitionFields.length) {
        return Object.keys(node).length === 1 && Object.hasOwn(node, this.cursorField);
      }
      return Object.values(node).every((child) => matches(child, depth + 1));
    };
    return Object.values(state).every((node) => matches(node, 0));
  }

  migrate(state: JsonObject): JsonObject {
    const states: JsonObject[] = [];
    const collect = (node: JsonValue, partition: JsonObject, depth: number): void => {
      if (!isObject(node)) throw new ConfigurationError('Invalid nested state migration input');
      if (depth === this.partitionFields.length) {
        const cursor = node[this.cursorField];
        if (cursor === undefined) throw new ConfigurationError('Nested state migration is missing its cursor');
        states.push({ partition, cursor: { [this.cursorField]: cursor } });
        return;
      }
      for (const [key, child] of Object.entries(node)) {
        const id = this.integerIds && /^\d+$/u.test(key) ? integer(key) : key;
        if (id === undefined) throw new ConfigurationError('Partition ID exceeds the supported integer range');
        collect(child, { [this.partitionFields[depth]!]: id, parent_slice: partition }, depth + 1);
      }
    };
    for (const [repository, node] of Object.entries(state)) collect(node, { repository }, 0);
    return { states };
  }
}

class WorkflowJobsLegacyStateMigration implements HttpStateMigration {
  shouldMigrate(state: JsonObject): boolean {
    return Object.keys(state).length > 0
      && !['state', 'states', 'parent_state'].some((key) => Object.hasOwn(state, key))
      && Object.values(state).every((value) => isObject(value)
        && Object.keys(value).length === 1 && Object.hasOwn(value, 'completed_at'));
  }

  migrate(state: JsonObject): JsonObject {
    const entries = Object.entries(state).map(([repository, value]) => {
      if (!isObject(value) || value.completed_at === undefined) {
        throw new ConfigurationError('Invalid workflow jobs state');
      }
      return { repository, cursor: value.completed_at, time: dateMicroseconds(value.completed_at) };
    });
    const earliest = entries.reduce((a, b) => a.time <= b.time ? a : b);
    const parents = Object.fromEntries(entries.map(({ repository, cursor }) => [repository, { updated_at: cursor }]));
    return { use_global_cursor: true, state: { completed_at: earliest.cursor }, parent_state: { workflow_runs: parents } };
  }
}

export class PipelinesSourcePartitionStateMigration implements HttpStateMigration {
  constructor(private readonly context: MigrationContext) {}

  shouldMigrate(state: JsonObject): boolean {
    if (!Array.isArray(state.states)) return false;
    return state.states.some((entry) => {
      if (!isObject(entry)) throw new ConfigurationError('Invalid pipeline partition state');
      const partition = entry.partition;
      return !isObject(partition) || !Object.hasOwn(partition, 'pipeline_source');
    });
  }

  migrate(state: JsonObject): JsonObject {
    if (!Array.isArray(state.states)) throw new ConfigurationError('Pipeline state must contain partitions');
    const start = this.context.configuration.start_date ?? '2014-01-01T00:00:00Z';
    const states: JsonValue[] = [];
    for (const entry of state.states) {
      if (!isObject(entry) || !isObject(entry.partition)) throw new ConfigurationError('Invalid pipeline partition state');
      if (Object.hasOwn(entry.partition, 'pipeline_source')) {
        states.push(entry);
        continue;
      }
      states.push({ ...entry, partition: { ...entry.partition, pipeline_source: 'default' } });
      states.push({ partition: { ...entry.partition, pipeline_source: 'parent_pipeline' }, cursor: { updated_at: start } });
    }
    return { ...state, states };
  }
}

class MigrateEmptyStringState implements HttpStateMigration {
  private readonly cursorField: string;
  private readonly cursorFormat: string | undefined;

  constructor(private readonly context: MigrationContext) {
    const { cursor_field: cursor, cursor_format: format } = context.parameters;
    if (typeof cursor !== 'string' || !cursor || format !== undefined && format !== null && typeof format !== 'string') {
      throw new ConfigurationError('Empty-string state migration requires a cursor_field and optional cursor_format');
    }
    this.cursorField = cursor;
    this.cursorFormat = typeof format === 'string' && format ? format : undefined;
  }

  shouldMigrate(state: JsonObject): boolean {
    return state[this.cursorField] === '';
  }

  migrate(_state: JsonObject): JsonObject {
    const config = this.context.configuration;
    const start = Object.hasOwn(config, 'start_date') ? config.start_date! : '2006-06-01T00:00:00.000Z';
    return { [this.cursorField]: this.cursorFormat === undefined ? start : formatDate(start, this.cursorFormat) };
  }
}

export class SubstreamStateMigration implements HttpStateMigration {
  shouldMigrate(state: JsonObject): boolean {
    return !Object.hasOwn(state, 'parent_state')
      && (Object.hasOwn(state, 'conversations') || Object.hasOwn(state, 'companies'));
  }

  migrate(state: JsonObject): JsonObject {
    const parent: JsonObject = {};
    for (const key of ['conversations', 'companies']) {
      const value = state[key];
      if (truthy(value) && value !== undefined) parent[key] = value;
    }
    return { ...state, parent_state: parent };
  }
}

export class ThreadsStateMigration implements HttpStateMigration {
  constructor(private readonly context: MigrationContext) {}

  shouldMigrate(state: JsonObject): boolean {
    return Object.keys(state).length > 0
      && (!isObject(state.parent_state) || !Object.hasOwn(state.parent_state, 'channel_messages'));
  }

  migrate(state: JsonObject): JsonObject {
    if (!Object.keys(state).length) return {};
    const config = this.context.configuration;
    let latest = Number(dateMicroseconds(config.start_date)) / 1_000_000;
    const timestamp = (value: unknown): number => {
      if (typeof value !== 'number' && (typeof value !== 'string' || !value.trim())) {
        throw new ConfigurationError('Invalid thread timestamp in state migration');
      }
      const result = Number(value);
      if (!Number.isFinite(result)) throw new ConfigurationError('Invalid thread timestamp in state migration');
      return result;
    };
    if (Array.isArray(state.states)) {
      for (const entry of state.states) {
        if (!isObject(entry)) throw new ConfigurationError('Invalid thread partition state');
        const cursor = entry.cursor;
        if (isObject(cursor) && Object.hasOwn(cursor, 'float_ts')) latest = Math.max(latest, timestamp(cursor.float_ts));
      }
    }
    if (truthy(state.float_ts)) latest = Math.max(latest, timestamp(state.float_ts));
    const days = config.lookback_window === undefined ? 0 : timestamp(config.lookback_window);
    return { ...state, parent_state: { channel_messages: { float_ts: Math.trunc(latest) - days * 86_400 } } };
  }
}

class CustomerBalanceTransactionsEventsParentStateMigration implements HttpStateMigration {
  constructor(private readonly context: MigrationContext) {}

  shouldMigrate(state: JsonObject): boolean {
    return !isObject(state.parent_state) || !Object.hasOwn(state.parent_state, 'cbt_customer_events');
  }

  migrate(state: JsonObject): JsonObject {
    const parent = isObject(state.parent_state) ? state.parent_state : {};
    const customer = parent.customers;
    const rawUpdated = isObject(customer) ? customer.updated : undefined;
    const updated = rawUpdated === undefined || rawUpdated === null ? undefined : integer(rawUpdated);
    if (rawUpdated !== undefined && rawUpdated !== null && updated === undefined) {
      throw new ConfigurationError('Invalid customer cursor in Stripe state migration');
    }
    const startValue = this.context.configuration.start_date || '2017-01-25T00:00:00Z';
    const start = Number(dateMicroseconds(startValue, false) / 1_000_000n);
    const now = Math.trunc(Date.now() / 1_000);
    const events = updated === undefined || updated <= start ? now : Math.max(updated, now - 30 * 86_400);
    return { ...state, parent_state: { ...parent, cbt_customer_events: { updated: events } } };
  }
}

class TicketsStateMigration implements HttpStateMigration {
  shouldMigrate(state: JsonObject): boolean {
    return Object.hasOwn(state, 'updated_at');
  }

  migrate(state: JsonObject): JsonObject {
    const floor = 1_772_323_200;
    const cursor = integer(state.updated_at) ?? floor;
    return { generated_timestamp: Math.min(cursor, floor) };
  }
}

export const upstreamStateMigrationClasses: ReadonlyMap<string, MigrationConstructor> = new Map<string, MigrationConstructor>([
  ['source_declarative_manifest.components.NestedLegacyToPerPartitionStateMigration', NestedLegacyToPerPartitionStateMigration],
  ['source_declarative_manifest.components.WorkflowJobsLegacyStateMigration', WorkflowJobsLegacyStateMigration],
  ['source_declarative_manifest.components.PipelinesSourcePartitionStateMigration', PipelinesSourcePartitionStateMigration],
  ['source_gitlab.components.PipelinesSourcePartitionStateMigration', PipelinesSourcePartitionStateMigration],
  ['source_declarative_manifest.components.MigrateEmptyStringState', MigrateEmptyStringState],
  ['source_declarative_manifest.components.SubstreamStateMigration', SubstreamStateMigration],
  ['source_declarative_manifest.components.ThreadsStateMigration', ThreadsStateMigration],
  ['source_slack.components.ThreadsStateMigration', ThreadsStateMigration],
  ['source_declarative_manifest.components.CustomerBalanceTransactionsEventsParentStateMigration', CustomerBalanceTransactionsEventsParentStateMigration],
  ['source_declarative_manifest.components.TicketsStateMigration', TicketsStateMigration],
]);
