import Database from 'better-sqlite3';
import type { Pool } from 'pg';
import { migratePostgresControlPlane } from './postgres-migrations.js';
import { scopedAdvisoryKey } from './postgres-locks.js';
import { observePostgresPool, withPostgresTransaction } from './postgres-client.js';

const importTables = [
  'applications',
  'workspaces',
  'tags',
  'workspace_oauth_credentials',
  'oauth_requests',
  'connector_definitions',
  'declarative_source_definitions',
  'sources',
  'destinations',
  'airbyte_secrets',
  'connections',
  'connection_states',
  'connection_tags',
  'jobs',
  'job_attempts',
  'job_events',
  'webhook_deliveries',
] as const;

export type ImportedControlPlaneTable = typeof importTables[number];

export interface SqlitePostgresImportResult {
  rowsByTable: Record<ImportedControlPlaneTable, number>;
  totalRows: number;
}

interface PostgresColumn {
  column_name: string;
  is_nullable: 'YES' | 'NO';
  column_default: string | null;
  is_identity: 'YES' | 'NO';
  is_generated: 'ALWAYS' | 'NEVER';
}

export async function importSqliteControlPlaneToPostgres(
  sqlitePath: string,
  pool: Pool,
): Promise<SqlitePostgresImportResult> {
  const stopObservingPool = observePostgresPool(pool);
  try {
    return await importSqliteControlPlaneToPostgresInternal(sqlitePath, pool);
  } finally {
    stopObservingPool();
  }
}

async function importSqliteControlPlaneToPostgresInternal(
  sqlitePath: string,
  pool: Pool,
): Promise<SqlitePostgresImportResult> {
  await migratePostgresControlPlane(pool);
  const sqlite = new Database(sqlitePath, { readonly: true, fileMustExist: true });
  let sourceTransaction = false;
  try {
    const existingTables = new Set(
      (sqlite.prepare("SELECT name FROM sqlite_master WHERE type = 'table'").all() as Array<{ name: string }>)
        .map((row) => row.name),
    );
    for (const table of importTables) {
      if (table === 'connection_states') continue;
      if (!existingTables.has(table)) throw new Error('The SQLite control-plane database is missing table ' + table);
    }
    sqlite.exec('BEGIN');
    sourceTransaction = true;

    const result = await withPostgresTransaction(pool, async (client) => {
      const rowCounts = {} as Record<ImportedControlPlaneTable, number>;
      const runnerLock = await client.query<{ acquired: boolean }>(
        `SELECT pg_try_advisory_xact_lock(${scopedAdvisoryKey}) AS acquired`,
        ['airbyte_typescript_sync_runner'],
      );
      if (runnerLock.rows[0]?.acquired !== true) {
        throw new Error('Stop the PostgreSQL control-plane worker before importing SQLite data');
      }
      const quotedTables = [...importTables, 'worker_ownership'].map(quoteIdentifier).join(', ');
      await client.query('LOCK TABLE ' + quotedTables + ' IN ACCESS EXCLUSIVE MODE');
      await client.query('DELETE FROM worker_ownership WHERE owner_key = $1', ['sync_runner']);
      for (const table of importTables) {
        const count = await client.query<{ total: string | number }>(
          'SELECT COUNT(*) AS total FROM ' + quoteIdentifier(table),
        );
        if (Number(count.rows[0]?.total ?? 0) !== 0) {
          throw new Error('The PostgreSQL control-plane database must be empty before importing SQLite data');
        }
      }

      let totalRows = 0;
      for (const table of importTables) {
        if (table === 'connection_states' && !existingTables.has(table)) {
          rowCounts[table] = 0;
          continue;
        }
        const sourceColumns = (sqlite.prepare('PRAGMA table_info(' + quoteIdentifier(table) + ')').all() as Array<{
          name: string;
        }>).map((column) => column.name);
        const targetColumns = await client.query<PostgresColumn>(
          'SELECT column_name, is_nullable, column_default, is_identity, is_generated ' +
          'FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ' +
          'ORDER BY ordinal_position',
          [table],
        );
        const targetNames = new Set(targetColumns.rows.map((column) => column.column_name));
        const unsupportedSourceColumn = sourceColumns.find((column) => !targetNames.has(column));
        if (unsupportedSourceColumn) {
          throw new Error(
            'The PostgreSQL control-plane schema does not support the SQLite column ' +
            table + '.' + unsupportedSourceColumn,
          );
        }
        const includedColumns = targetColumns.rows.filter((column) => sourceColumns.includes(column.column_name));
        const includedNames = new Set(includedColumns.map((column) => column.column_name));
        const missingRequired = targetColumns.rows.find((column) =>
          !includedNames.has(column.column_name)
          && column.is_nullable === 'NO'
          && column.column_default === null
          && column.is_identity !== 'YES'
          && column.is_generated === 'NEVER',
        );
        if (missingRequired) {
          throw new Error(
            'The SQLite control-plane schema does not provide the required PostgreSQL column ' +
            table + '.' + missingRequired.column_name,
          );
        }
        const columns = includedColumns.map((column) => column.column_name);
        const sourceQuery = 'SELECT ' + columns.map(quoteIdentifier).join(', ') + ' FROM ' + quoteIdentifier(table);
        const statement = sqlite.prepare(sourceQuery);
        const targetColumnSql = columns.map(quoteIdentifier).join(', ');
        const rowsPerBatch = Math.max(1, Math.floor(60_000 / Math.max(1, columns.length)));
        let batch: unknown[][] = [];
        let copied = 0;

        const insertBatch = async () => {
          if (batch.length === 0) return;
          const values = batch.flat();
          const placeholders = batch.map((_, rowIndex) =>
            '(' + columns.map((__, columnIndex) =>
              '$' + (rowIndex * columns.length + columnIndex + 1),
            ).join(', ') + ')',
          ).join(', ');
          await client.query(
            'INSERT INTO ' + quoteIdentifier(table) + ' (' + targetColumnSql + ') VALUES ' + placeholders,
            values,
          );
          copied += batch.length;
          batch = [];
        };

        for (const sourceRow of statement.iterate()) {
          const row = sourceRow as Record<string, unknown>;
          batch.push(columns.map((column) => row[column]));
          if (batch.length >= rowsPerBatch) await insertBatch();
        }
        await insertBatch();
        rowCounts[table] = copied;
        totalRows += copied;
      }

      await client.query(
        "SELECT setval(pg_get_serial_sequence('job_events', 'sequence'), " +
        'COALESCE(MAX(sequence), 1), MAX(sequence) IS NOT NULL) FROM job_events',
      );
      return { rowsByTable: rowCounts, totalRows };
    });
    sourceTransaction = false;
    try {
      sqlite.exec('ROLLBACK');
    } catch {
      // Closing the read-only connection releases its snapshot.
    }
    return result;
  } catch (error) {
    if (sourceTransaction) {
      try {
        sqlite.exec('ROLLBACK');
      } catch {
        // Preserve the import error.
      }
    }
    throw error;
  } finally {
    sqlite.close();
  }
}

function quoteIdentifier(value: string): string {
  return '"' + value.replaceAll('"', '""') + '"';
}
