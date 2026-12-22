import type { Pool, PoolClient } from 'pg';
import { rethrowAfterCleanup } from '../core/cleanup.js';

export interface PostgresClientGuard {
  release(error?: Error): void;
}

const observedPools = new WeakMap<Pool, { references: number; handleError: (error: Error) => void }>();

export function observePostgresPool(pool: Pool): () => void {
  let observation = observedPools.get(pool);
  if (observation === undefined) {
    const handleError = (error: Error): void => {
      process.emitWarning(`An idle PostgreSQL control-plane connection failed (${error.message}).`);
    };
    observation = { references: 0, handleError };
    observedPools.set(pool, observation);
    pool.on('error', handleError);
  }
  observation.references++;
  return () => {
    if (--observation.references === 0) {
      pool.removeListener('error', observation.handleError);
      observedPools.delete(pool);
    }
  };
}

export function observePostgresClient(client: PoolClient, onError?: (error: Error) => void): PostgresClientGuard {
  let connectionError: Error | undefined;
  let released = false;
  const handleError = (error: Error): void => {
    connectionError = error;
    onError?.(error);
  };
  client.on('error', handleError);
  return {
    release(error?: Error) {
      if (released) return;
      released = true;
      try {
        client.release(error ?? connectionError);
      } finally {
        client.removeListener('error', handleError);
      }
    },
  };
}

export async function withPostgresTransaction<T>(pool: Pool, work: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  const guard = observePostgresClient(client);
  let releaseError: Error | undefined;
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    return await rethrowAfterCleanup(error, async () => {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackError) {
        releaseError = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError));
        throw rollbackError;
      }
    });
  } finally {
    guard.release(releaseError);
  }
}
