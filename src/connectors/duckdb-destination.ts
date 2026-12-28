import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { randomUUID } from 'node:crypto';
import { mkdir } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import type { DuckDBInstance } from '@duckdb/node-api';
import { duckDbDriver } from './duckdb-driver.js';
import { ConfigurationError } from '../core/errors.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  DestinationCatalog,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['destination_path'],
    additionalProperties: false,
    properties: {
      destination_path: {
        type: 'string',
        minLength: 1,
        title: 'Destination database',
        description: 'Local DuckDB database path or a MotherDuck database URI such as md:analytics.',
      },
      motherduck_api_key: {
        type: 'string',
        title: 'MotherDuck API key',
        airbyte_secret: true,
      },
      schema: {
        type: 'string',
        minLength: 1,
        default: 'main',
        title: 'Default schema',
      },
      write_batch_size: {
        type: 'integer',
        minimum: 1,
        default: 500,
        title: 'Write batch size',
      },
    },
  },
};

interface DuckDbStreamPlan {
  configured: ConfiguredAirbyteStream;
  schema: string;
  targetTable: string;
  writeTable: string;
  overwrite: boolean;
  staged: boolean;
}

interface PendingRecord {
  plan: DuckDbStreamPlan;
  data: JsonObject;
  emittedAt: number;
}

export class DuckDbDestination implements AirbyteDestination {
  destinationObjectKey(stream: ConfiguredAirbyteStream, config: JsonObject): string {
    const schema = streamSchema(stream, optionalString(config.schema) ?? 'main');
    const table = destinationTableName(stream);
    return JSON.stringify([schema, table].map((name) => name.replace(/[A-Z]/gu, (letter) => letter.toLowerCase())));
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<DestinationCatalog> {
    throwIfAborted(signal);
    const opened = await openDatabase(config, signal);
    try {
      const schema = optionalString(config.schema) ?? 'main';
      const result = await opened.connection.runAndReadAll(
        'SELECT table_name FROM information_schema.tables '
          + 'WHERE table_catalog = current_database() AND lower(table_schema) = lower($schema) '
          + 'AND table_type = \'BASE TABLE\' ORDER BY table_name',
        { schema },
      );
      let tableNames: string[];
      try {
        tableNames = result.getRowObjectsJson()
          .map((row) => row.table_name)
          .filter((name): name is string => typeof name === 'string' && name.startsWith('_airbyte_raw_'));
      } finally {
        result.closeSync();
      }

      const rawSchema: AirbyteJsonSchema = {
        type: 'object',
        properties: {
          _airbyte_ab_id: { type: 'string' },
          _airbyte_emitted_at: { type: 'string', format: 'date-time' },
          _airbyte_data: { type: 'object' },
        },
        required: ['_airbyte_ab_id', '_airbyte_emitted_at', '_airbyte_data'],
        additionalProperties: false,
      };
      const operations: DestinationCatalog['operations'] = [];
      for (const tableName of tableNames) {
        throwIfAborted(signal);
        const description = await opened.connection.runAndReadAll(
          `DESCRIBE ${qualifiedTable(schema, tableName)}`,
        );
        const columns = new Map<string, string>();
        try {
          for (const row of description.getRowObjectsJson()) {
            if (typeof row.column_name === 'string' && typeof row.column_type === 'string') {
              columns.set(row.column_name.toLowerCase(), row.column_type.toUpperCase());
            }
          }
        } finally {
          description.closeSync();
        }
        const idType = columns.get('_airbyte_ab_id');
        const emittedAtType = columns.get('_airbyte_emitted_at');
        const dataType = columns.get('_airbyte_data');
        if (idType !== 'TEXT' && idType !== 'VARCHAR') continue;
        if (emittedAtType === undefined || !/^(TIMESTAMP|DATETIME)\b/u.test(emittedAtType)) continue;
        if (dataType !== 'JSON') continue;
        for (const sync_mode of ['append', 'overwrite'] as const) {
          operations.push({ object_name: tableName, sync_mode, json_schema: structuredClone(rawSchema) });
        }
      }
      return { operations };
    } finally {
      closeDatabase(opened);
    }
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let opened: Awaited<ReturnType<typeof openDatabase>> | undefined;
    try {
      opened = await openDatabase(config, signal);
      const result = await opened.connection.run('SELECT 1');
      result.closeSync();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError) return { status: 'FAILED', message: error.message };
      return { status: 'FAILED', message: 'DuckDB could not open the configured database for writing' };
    } finally {
      closeDatabase(opened);
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const opened = await openDatabase(config, signal);
    try {
      const defaultSchema = optionalString(config.schema) ?? 'main';
      const names = new Map(catalog.streams.map((stream) => [
        qualifiedTable(streamSchema(stream, defaultSchema), destinationTableName(stream)),
        { schema: streamSchema(stream, defaultSchema), table: destinationTableName(stream) },
      ]));
      for (const [table, name] of names) {
        throwIfAborted(signal);
        const result = await opened.connection.runAndReadAll(
          'SELECT 1 FROM information_schema.tables '
            + 'WHERE table_catalog = current_database() AND lower(table_schema) = lower($schema) '
            + 'AND lower(table_name) = lower($table) LIMIT 1',
          { schema: name.schema, table: name.table },
        );
        const exists = result.getRows().length > 0;
        result.closeSync();
        if (exists) await opened.connection.run(`DELETE FROM ${table}`);
      }
    } finally {
      closeDatabase(opened);
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const batchSize = positiveInteger(config.write_batch_size, 500, 'write_batch_size');
    const plans = buildStreamPlans(catalog, optionalString(config.schema) ?? 'main');
    const streams = new Map(plans.map((plan) => [
      descriptorKey(plan.configured.stream.name, plan.configured.stream.namespace),
      plan,
    ]));
    const hasOverwrite = plans.some((plan) => plan.overwrite);
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const pending: PendingRecord[] = [];
    let publishedStagedTables = false;
    const opened = await openDatabase(config, signal);

    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      throwIfAborted(signal);
      await opened.connection.run('BEGIN TRANSACTION');
      try {
        for (const record of pending) {
          throwIfAborted(signal);
          const table = qualifiedTable(record.plan.schema, record.plan.writeTable);
          await opened.connection.run(
            `INSERT INTO ${table} (_airbyte_ab_id, _airbyte_emitted_at, _airbyte_data) `
              + 'VALUES ($id, CAST($emittedAt AS TIMESTAMP), CAST($data AS JSON))',
            {
              id: randomUUID(),
              emittedAt: new Date(record.emittedAt).toISOString().replace('T', ' ').replace('Z', ''),
              data: JSON.stringify(record.data),
            },
          );
        }
        await opened.connection.run('COMMIT');
        pending.length = 0;
      } catch (error) {
        await rollback(opened.connection);
        throw error;
      }
    };

    try {
      for (const plan of plans) {
        throwIfAborted(signal);
        await opened.connection.run(`CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(plan.schema)}`);
        if (plan.staged) {
          await opened.connection.run(`DROP TABLE IF EXISTS ${qualifiedTable(plan.schema, plan.writeTable)}`);
        }
        await opened.connection.run(
          `CREATE TABLE IF NOT EXISTS ${qualifiedTable(plan.schema, plan.writeTable)} (`
            + '_airbyte_ab_id TEXT PRIMARY KEY, '
            + '_airbyte_emitted_at TIMESTAMP, '
            + '_airbyte_data JSON)',
        );
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const plan = streams.get(descriptorKey(message.record.stream, message.record.namespace));
          if (plan === undefined) continue;
          pending.push({
            plan,
            data: projectAirbyteRecordData(message.record.data, plan.configured.stream.json_schema),
            emittedAt: message.record.emitted_at,
          });
          if (pending.length >= batchSize) await flush();
        } else if (message.type === 'STATE') {
          await flush();
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      await flush();
      if (hasOverwrite) {
        throwIfAborted(signal);
        await opened.connection.run('BEGIN TRANSACTION');
        try {
          for (const plan of plans) {
            if (!plan.staged) continue;
            throwIfAborted(signal);
            if (!plan.overwrite && await duckDbTableExists(opened.connection, plan.schema, plan.targetTable)) {
              const target = qualifiedTable(plan.schema, plan.targetTable);
              const stage = qualifiedTable(plan.schema, plan.writeTable);
              const columns = '_airbyte_ab_id, _airbyte_emitted_at, _airbyte_data';
              await opened.connection.run(`INSERT INTO ${target} (${columns}) SELECT ${columns} FROM ${stage}`);
              await opened.connection.run(`DROP TABLE ${stage}`);
              continue;
            }
            await opened.connection.run(`DROP TABLE IF EXISTS ${qualifiedTable(plan.schema, plan.targetTable)}`);
            await opened.connection.run(
              `ALTER TABLE ${qualifiedTable(plan.schema, plan.writeTable)} RENAME TO ${quoteIdentifier(plan.targetTable)}`,
            );
          }
          await opened.connection.run('COMMIT');
          publishedStagedTables = true;
        } catch (error) {
          await rollback(opened.connection);
          throw error;
        }
        for (const state of deferredStates) yield state;
      }
    } finally {
      if (!publishedStagedTables) {
        for (const plan of plans) {
          if (!plan.staged) continue;
          try {
            await opened.connection.run(`DROP TABLE IF EXISTS ${qualifiedTable(plan.schema, plan.writeTable)}`);
          } catch {
            // Keep the original write error if cleanup cannot remove a stage table.
          }
        }
      }
      closeDatabase(opened);
    }
  }
}

async function openDatabase(config: JsonObject, signal?: AbortSignal): Promise<{
  instance: DuckDBInstance;
  connection: Awaited<ReturnType<DuckDBInstance['connect']>>;
}> {
  throwIfAborted(signal);
  const configuredPath = requiredString(config, 'destination_path');
  const motherDuck = configuredPath.startsWith('md:') || configuredPath.startsWith('motherduck:');
  const path = motherDuck ? configuredPath : resolve(configuredPath);
  if (!motherDuck) await mkdir(dirname(path), { recursive: true });

  const options: Record<string, string> = {};
  const apiKey = optionalString(config.motherduck_api_key);
  if (apiKey !== undefined) options.motherduck_token = apiKey;
  if (motherDuck) options.custom_user_agent = 'airbyte';

  const instance = await duckDbDriver().DuckDBInstance.fromCache(path, options);
  try {
    return { instance, connection: await instance.connect() };
  } catch (error) {
    instance.closeSync();
    throw error;
  }
}

function closeDatabase(opened: Awaited<ReturnType<typeof openDatabase>> | undefined): void {
  if (opened === undefined) return;
  opened.connection.closeSync();
  opened.instance.closeSync();
}

function buildStreamPlans(catalog: ConfiguredAirbyteCatalog, defaultSchema: string): DuckDbStreamPlan[] {
  const modes = catalog.streams.map((configured) => {
    const mode = configured.destination_sync_mode;
    if (mode !== 'append' && mode !== 'overwrite') {
      throw new ConfigurationError(`DuckDB does not support destination sync mode ${mode}`);
    }
    return { configured, overwrite: mode === 'overwrite' };
  });
  const hasOverwrite = modes.some((mode) => mode.overwrite);
  const plans = modes.map(({ configured, overwrite }): DuckDbStreamPlan => {
    const targetTable = destinationTableName(configured);
    return {
      configured,
      schema: streamSchema(configured, defaultSchema),
      targetTable,
      writeTable: hasOverwrite ? `_airbyte_stage_${randomUUID().replaceAll('-', '')}` : targetTable,
      overwrite,
      staged: hasOverwrite,
    };
  });
  const targets = new Set<string>();
  for (const plan of plans) {
    const target = qualifiedTable(plan.schema, plan.targetTable).toLowerCase();
    if (targets.has(target)) throw new ConfigurationError(`DuckDB catalog contains a duplicate destination table ${target}`);
    targets.add(target);
  }
  return plans;
}

async function duckDbTableExists(
  connection: Awaited<ReturnType<DuckDBInstance['connect']>>,
  schema: string,
  table: string,
): Promise<boolean> {
  const result = await connection.runAndReadAll(
    'SELECT 1 FROM information_schema.tables '
      + 'WHERE table_catalog = current_database() AND lower(table_schema) = lower($schema) '
      + 'AND lower(table_name) = lower($table) LIMIT 1',
    { schema, table },
  );
  const exists = result.getRows().length > 0;
  result.closeSync();
  return exists;
}

function streamSchema(configured: ConfiguredAirbyteStream, defaultSchema: string): string {
  const namespace = configured.stream.namespace;
  return namespace === null || namespace === undefined || namespace.length === 0 ? defaultSchema : namespace;
}

function rawTableName(streamName: string): string {
  return `_airbyte_raw_${streamName}`;
}

function destinationTableName(configured: ConfiguredAirbyteStream): string {
  const name = configured.destination_object_name;
  if (name === undefined) return rawTableName(configured.stream.name);
  if (name.length === 0) throw new ConfigurationError('DuckDB destination object names must not be empty');
  return name;
}

function qualifiedTable(schema: string, table: string): string {
  return `${quoteIdentifier(schema)}.${quoteIdentifier(table)}`;
}

function quoteIdentifier(value: string): string {
  if (value.includes('\0')) throw new ConfigurationError('DuckDB identifiers cannot contain NUL characters');
  return `"${value.replaceAll('"', '""')}"`;
}

function descriptorKey(name: string, namespace: string | null | undefined): string {
  return `${namespace ?? ''}\0${name}`;
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`DuckDB configuration field ${key} must be a non-empty string`);
  }
  return value;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  return typeof value === 'string' && value.trim().length > 0 ? value : undefined;
}

function positiveInteger(value: JsonValue | undefined, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`DuckDB ${name} must be a positive integer`);
  }
  return value;
}

async function rollback(connection: Awaited<ReturnType<DuckDBInstance['connect']>>): Promise<void> {
  try {
    await connection.run('ROLLBACK');
  } catch {
    // The transaction may already have been rolled back by DuckDB.
  }
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}
