import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync, randomUUID } from 'node:crypto';
import { createConnection, createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import pg from 'pg';
import ssh2 from 'ssh2';
import { PostgresSource, PostgresDestination } from '../../dist/connectors/postgres.js';

const url = process.env.AIRBYTE_TEST_POSTGRES_URL;
const tlsUrl = process.env.AIRBYTE_TEST_POSTGRES_TLS_URL;

async function startSshBastion() {
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048,
    privateKeyEncoding: { type: 'pkcs1', format: 'pem' }, publicKeyEncoding: { type: 'pkcs1', format: 'pem' } });
  const server = new ssh2.Server({ hostKeys: [privateKey] });
  const key = ssh2.utils.parseKey(privateKey);
  assert.ok(!(key instanceof Error));
  const fingerprint = createHash('sha256').update(key.getPublicSSH()).digest('base64').replace(/=+$/u, '');
  const clients = new Set();
  const sockets = new Set();
  server.on('connection', (client) => {
    clients.add(client);
    client.on('close', () => clients.delete(client));
    client.on('error', () => undefined);
    client.on('authentication', (context) => {
      if (context.method === 'password' && context.username === 'test' && context.password === 'test') context.accept();
      else context.reject();
    });
    client.on('tcpip', (accept, reject, info) => {
      const socket = createConnection({ host: info.destIP, port: info.destPort });
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
      socket.once('error', () => { reject(); });
      socket.once('connect', () => {
        const channel = accept();
        channel.on('error', () => socket.destroy());
        socket.pipe(channel).pipe(socket);
      });
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    config: { tunnel_method: 'SSH_PASSWORD_AUTH', tunnel_host: '127.0.0.1', tunnel_port: server.address().port,
      tunnel_user: 'test', tunnel_user_password: 'test', tunnel_host_key_fingerprint: fingerprint },
    async close() {
      for (const socket of sockets) socket.destroy();
      for (const client of clients) client.end();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

test('cancels a PostgreSQL connection during startup', async () => {
  const server = createServer((socket) => {
    socket.on('error', () => undefined);
    controller.abort(reason);
  });
  const controller = new AbortController();
  const reason = new Error('Cancelled during startup');
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const config = { host: '127.0.0.1', port: server.address().port, database: 'test', username: 'test', ssl_mode: 'disable' };
    await assert.rejects(new PostgresSource().check(config, controller.signal), (error) => error === reason);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

async function waitForLock(admin, schema) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    const result = await admin.query(
      "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE $1",
      ['%' + schema + '%'],
    );
    if (result.rowCount > 0) return;
    await delay(25);
  }
  throw new Error('PostgreSQL query did not reach the lock');
}

async function waitForLockRelease(admin, schema) {
  const deadline = Date.now() + 3000;
  while (Date.now() < deadline) {
    const result = await admin.query(
      "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE $1",
      ['%' + schema + '%'],
    );
    if (result.rowCount === 0) return;
    await delay(25);
  }
  throw new Error('PostgreSQL query remained blocked after cancellation');
}

for (const transport of ['direct', 'ssh', 'tls', 'ssh-tls']) for (const mode of ['read', 'write']) {
  const connectionUrl = transport.includes('tls') ? tlsUrl : url;
  test(`cancels a blocked PostgreSQL ${mode} over ${transport}`, { skip: !connectionUrl, timeout: 20000 }, async () => {
    const parsed = new URL(connectionUrl);
    const config = { host: parsed.searchParams.get('host') ?? parsed.hostname, port: Number(parsed.port || 5432),
      database: decodeURIComponent(parsed.pathname.slice(1)), username: decodeURIComponent(parsed.username),
      ssl_mode: transport.includes('tls') ? 'require' : 'disable',
      ...(parsed.password ? { password: decodeURIComponent(parsed.password) } : {}), write_batch_size: 1 };
    const schema = 'airbyte_cancel_' + randomUUID().replaceAll('-', '');
    const admin = new pg.Client({ connectionString: connectionUrl, ...(transport.includes('tls') ? { ssl: { rejectUnauthorized: false } } : {}) });
    await admin.connect();
    const lock = new pg.Client({ connectionString: connectionUrl, ...(transport.includes('tls') ? { ssl: { rejectUnauthorized: false } } : {}) });
    await lock.connect();
    let pending;
    let iterator;
    let bastion;
    try {
      if (transport.includes('ssh')) {
        bastion = await startSshBastion();
        config.tunnel_method = bastion.config;
      }
      await admin.query(`CREATE SCHEMA "${schema}"`);
      await admin.query(`CREATE TABLE "${schema}".items (id integer)`);
      const stream = { name: 'items', namespace: schema, json_schema: { type: 'object', properties: { id: { type: 'integer' } } },
        supported_sync_modes: ['full_refresh'] };
      const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
      await lock.query('BEGIN');
      await lock.query(`LOCK TABLE "${schema}".items IN ACCESS EXCLUSIVE MODE`);
      const controller = new AbortController();
      const reason = new Error('Cancelled by test');
      async function* messages() {
        yield { type: 'RECORD', record: { stream: 'items', namespace: schema, data: { id: 1 }, emitted_at: 1 } };
        yield { type: 'STATE', state: { type: 'STREAM', stream: {
          stream_descriptor: { name: 'items', namespace: schema }, stream_state: { offset: 1 },
        } } };
      }
      iterator = mode === 'read'
        ? new PostgresSource().read(config, catalog, undefined, controller.signal)
        : new PostgresDestination().write(config, catalog, messages(), undefined, controller.signal);
      pending = iterator.next();
      void pending.catch(() => undefined);
      await waitForLock(admin, schema);
      controller.abort(reason);
      const outcome = await Promise.race([
        pending.then(() => ({ status: 'resolved' }), (error) => ({ status: 'rejected', error })),
        delay(1500, { status: 'timeout' }, { ref: false }),
      ]);
      assert.equal(outcome.status, 'rejected');
      assert.equal(outcome.error, reason);
      await waitForLockRelease(admin, schema);
    } finally {
      await lock.query('ROLLBACK').catch(() => undefined);
      await pending?.catch(() => undefined);
      await iterator?.return?.().catch(() => undefined);
      await bastion?.close();
      await lock.end();
      try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
    }
  });
}

test('returns the abort reason when the PostgreSQL cancellation connection stalls', { skip: !url, timeout: 20000 }, async () => {
  const parsed = new URL(url);
  const schema = 'airbyte_cancel_stall_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Client({ connectionString: url });
  const lock = new pg.Client({ connectionString: url });
  await admin.connect();
  await lock.connect();
  const sockets = new Set();
  let connections = 0;
  const proxy = createServer((socket) => {
    sockets.add(socket);
    socket.on('error', () => undefined);
    socket.once('close', () => sockets.delete(socket));
    if (++connections > 1) {
      socket.resume();
      return;
    }
    const upstream = createConnection({ host: parsed.searchParams.get('host') ?? parsed.hostname, port: Number(parsed.port || 5432) });
    sockets.add(upstream);
    upstream.once('close', () => sockets.delete(upstream));
    upstream.on('error', () => socket.destroy());
    socket.once('close', () => upstream.destroy());
    socket.pipe(upstream).pipe(socket);
  });
  await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
  const controller = new AbortController();
  const reason = new Error('Cancelled with an unavailable cancellation connection');
  let pending;
  let iterator;
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer)`);
    await lock.query('BEGIN');
    await lock.query(`LOCK TABLE "${schema}".items IN ACCESS EXCLUSIVE MODE`);
    const stream = { name: 'items', namespace: schema, json_schema: { type: 'object', properties: { id: { type: 'integer' } } } };
    const config = { host: '127.0.0.1', port: proxy.address().port, database: decodeURIComponent(parsed.pathname.slice(1)),
      username: decodeURIComponent(parsed.username), ssl_mode: 'disable',
      ...(parsed.password ? { password: decodeURIComponent(parsed.password) } : {}) };
    iterator = new PostgresSource().read(config, { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] }, undefined, controller.signal);
    pending = iterator.next();
    void pending.catch(() => undefined);
    await waitForLock(admin, schema);
    controller.abort(reason);
    await assert.rejects(pending, (error) => error === reason);
    assert.equal(connections, 2);
  } finally {
    controller.abort(reason);
    await lock.query('ROLLBACK').catch(() => undefined);
    await pending?.catch(() => undefined);
    await iterator?.return?.().catch(() => undefined);
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => proxy.close(resolve));
    await lock.end();
    try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
  }
});

test('cancellation removes PostgreSQL overwrite staging tables', { skip: !url, timeout: 20000 }, async () => {
  const parsed = new URL(url);
  const config = { host: parsed.searchParams.get('host') ?? parsed.hostname, port: Number(parsed.port || 5432),
    database: decodeURIComponent(parsed.pathname.slice(1)), username: decodeURIComponent(parsed.username), ssl_mode: 'disable',
    ...(parsed.password ? { password: decodeURIComponent(parsed.password) } : {}), write_batch_size: 1 };
  const schema = 'airbyte_cancel_stage_' + randomUUID().replaceAll('-', '');
  const admin = new pg.Client({ connectionString: url });
  await admin.connect();
  const controller = new AbortController();
  const reason = new Error('Cancelled during staging');
  let started;
  const staged = new Promise((resolve) => { started = resolve; });
  async function* messages() {
    yield { type: 'RECORD', record: { stream: 'items', namespace: schema, data: { id: 2 }, emitted_at: 1 } };
    started();
    if (!controller.signal.aborted) await new Promise((resolve) => controller.signal.addEventListener('abort', resolve, { once: true }));
    throw reason;
  }
  const catalog = { streams: [{ stream: { name: 'items', namespace: schema,
    json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
  sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' }] };
  let pending;
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer)`);
    await admin.query(`INSERT INTO "${schema}".items VALUES (1)`);
    pending = new PostgresDestination().write(config, catalog, messages(), undefined, controller.signal).next();
    void pending.catch(() => undefined);
    await Promise.race([staged, pending.then(() => { throw new Error('Write ended before staging'); })]);
    controller.abort(reason);
    await assert.rejects(pending, (error) => error === reason);
    const tables = await admin.query('SELECT tablename FROM pg_tables WHERE schemaname = $1', [schema]);
    assert.deepEqual(tables.rows.map((row) => row.tablename), ['items']);
    assert.deepEqual((await admin.query(`SELECT id FROM "${schema}".items`)).rows, [{ id: 1 }]);
  } finally {
    controller.abort(reason);
    await pending?.catch(() => undefined);
    try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
  }
});
