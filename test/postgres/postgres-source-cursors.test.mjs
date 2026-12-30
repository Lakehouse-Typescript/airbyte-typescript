import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { promisify } from 'node:util';
import test from 'node:test';
import pg from 'pg';

const connectionString = process.env.AIRBYTE_TEST_POSTGRES_URL;
const execFileAsync = promisify(execFile);

test('PostgreSQL temporal cursors preserve precision and resume across time zones', {
  skip: !connectionString,
}, async () => {
  const schema = 'airbyte_cursor_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Pool({ connectionString });
  try {
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (
      id integer PRIMARY KEY, day date, local_time timestamp, instant timestamptz,
      __airbyte_cursor_internal text
    )`);
    await admin.query(`INSERT INTO ${schema}.items VALUES
      (1, '2025-01-01', '2025-01-01 12:00:00.123456', '2025-01-01 12:00:00.123456+00', 'kept')`);
    const script = `
      import assert from 'node:assert/strict';
      import pg from 'pg';
      import { PostgresSource } from ${JSON.stringify(new URL('../../dist/connectors/postgres.js', import.meta.url).href)};
      const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_URL);
      const schema = process.env.AIRBYTE_CURSOR_TEST_SCHEMA;
      const pool = new pg.Pool({ connectionString: url.href });
      const source = new PostgresSource();
      const fields = ['day', 'local_time', 'instant'];
      const legacy = ['2025-01-01T05:00:00.000Z', '2025-01-01T17:00:00.123Z', '2025-01-01T12:00:00.123Z'];
      const saved = [];
      async function read(field, state) {
        const config = { host: url.hostname, port: Number(url.port || 5432), database: decodeURIComponent(url.pathname.slice(1)),
          username: decodeURIComponent(url.username), ssl_mode: 'disable', schemas: [schema],
          ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
          cursor_fields: { [schema + '.items']: field }, checkpoint_interval: 1 };
        const catalog = { streams: (await source.discover(config)).streams.map((stream) => ({
          stream, sync_mode: 'incremental', destination_sync_mode: 'append',
        })) };
        const records = [];
        let checkpoint;
        for await (const message of source.read(config, catalog, state ? [state] : undefined)) {
          if (message.type === 'RECORD') records.push(message.record.data);
          if (message.type === 'STATE') checkpoint = message.state;
        }
        return { records, checkpoint };
      }
      try {
        for (const field of fields) {
          const first = await read(field);
          assert.equal(first.records[0].__airbyte_cursor_internal, 'kept');
          assert.equal(Object.hasOwn(first.records[0], '__airbyte_cursor_internal_'), false);
          saved.push(first.checkpoint);
        }
        assert.match(saved[1].stream.stream_state.local_time, /\\.123456$/u);
        assert.match(saved[2].stream.stream_state.instant, /\\.123456\\+00$/u);
        await pool.query('INSERT INTO ' + schema + ".items VALUES "
          + "(2, '2025-01-02', '2025-01-01 13:00:00.123789', '2025-01-01 13:00:00.123789+00', 'kept'), "
          + "(3, '2025-01-01', '2025-01-01 12:00:00.123455', '2025-01-01 12:00:00.123455+00', 'kept')");
        for (const [index, field] of fields.entries()) {
          const resumed = await read(field, saved[index]);
          assert.deepEqual(resumed.records.map((row) => row.id).sort(), field === 'day' ? [1, 2, 3] : [1, 2]);
          const old = structuredClone(saved[index]);
          old.stream.stream_state[field] = legacy[index];
          const migrated = await read(field, old);
          assert.deepEqual(migrated.records.map((row) => row.id).sort(), [1, 2, 3]);
        }
      } finally { await pool.end(); }
    `;
    await execFileAsync(process.execPath, ['--input-type=module', '-e', script], {
      env: { ...process.env, TZ: 'America/New_York', AIRBYTE_CURSOR_TEST_SCHEMA: schema },
    });
  } finally {
    try { await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); } finally { await admin.end(); }
  }
});
