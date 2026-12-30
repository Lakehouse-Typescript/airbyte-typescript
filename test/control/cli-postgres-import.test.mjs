import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import pg from 'pg';
import { runCli } from '../../dist/cli.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

test('CLI imports SQLite metadata and rejects a nonempty PostgreSQL target', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_URL, timeout: 60000,
}, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cli-import-'));
  const path = join(directory, 'metadata.db');
  const sqlite = new SqliteControlPlaneStore(path, 'a'.repeat(32));
  sqlite.createWorkspace('Imported workspace');
  sqlite.close();
  const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
  const schema = 'airbyte_cli_import_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  const url = new URL(connectionString);
  url.searchParams.set('options', '-c search_path=' + schema);
  let output = '';
  const stdout = t.mock.method(process.stdout, 'write', (chunk) => { output += chunk; return true; });
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    const args = ['import-control-plane', '--from-sqlite', path, '--database-url', url.href];
    assert.equal(await runCli(args), 0);
    const result = JSON.parse(output);
    assert.ok(result.rowsByTable.workspaces >= 1);
    assert.ok(result.totalRows >= result.rowsByTable.workspaces);
    await assert.rejects(runCli(args), /must be empty/u);
    const rows = await admin.query('SELECT name FROM ' + schema + '.workspaces');
    assert.ok(rows.rows.some((row) => row.name === 'Imported workspace'));
  } finally {
    stdout.mock.restore();
    try { await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'); }
    finally { await admin.end(); await rm(directory, { recursive: true, force: true }); }
  }
});
