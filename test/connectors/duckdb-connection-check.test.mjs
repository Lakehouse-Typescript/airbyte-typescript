import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckDbDestination } from '../../dist/connectors/duckdb-destination.js';
import { DuckDbSource } from '../../dist/connectors/duckdb-source.js';

test('DuckDB checks read and write access and preserves cancellation', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-duckdb-check-'));
  const path = join(directory, 'nested', 'database.duckdb');
  const invalid = join(directory, 'invalid.duckdb');
  const source = new DuckDbSource();
  const destination = new DuckDbDestination();
  try {
    await writeFile(invalid, 'not a DuckDB database');
    assert.deepEqual(await source.check({ path }), {
      status: 'FAILED', message: 'DuckDB could not open the configured database for reading',
    });
    assert.deepEqual(await destination.check({ destination_path: path }), { status: 'SUCCEEDED' });
    assert.deepEqual(await source.check({ path }), { status: 'SUCCEEDED' });
    assert.equal((await source.check({ path: invalid })).status, 'FAILED');
    assert.equal((await destination.check({ destination_path: invalid })).status, 'FAILED');
    assert.equal((await source.check({ path: '' })).status, 'FAILED');
    assert.equal((await destination.check({})).status, 'FAILED');
    const reason = new Error('cancelled');
    const signal = AbortSignal.abort(reason);
    await assert.rejects(source.check({ path }, signal), (error) => error === reason);
    await assert.rejects(destination.check({ destination_path: path }, signal), (error) => error === reason);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
