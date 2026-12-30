import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync } from 'node:crypto';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import test from 'node:test';
import ssh2 from 'ssh2';
import { PostgresDestination, PostgresSource } from '../../dist/connectors/postgres.js';
import { MysqlDestination, MysqlSource } from '../../dist/connectors/mysql.js';

for (const [name, variable, Source, Destination, defaultPort] of [
  ['PostgreSQL', 'AIRBYTE_TEST_POSTGRES_URL', PostgresSource, PostgresDestination, 5432],
  ['MySQL', 'AIRBYTE_TEST_MYSQL_URL', MysqlSource, MysqlDestination, 3306],
]) {
  test(name + ' source and destination connect through a password-authenticated SSH tunnel', {
    skip: !process.env[variable], timeout: 30000,
  }, async (t) => {
    const url = new URL(process.env[variable]);
    const targetHost = url.hostname;
    const targetPort = Number(url.port || defaultPort);
    const hostKey = generateKeyPairSync('rsa', { modulusLength: 2048,
      privateKeyEncoding: { type: 'pkcs1', format: 'pem' },
      publicKeyEncoding: { type: 'pkcs1', format: 'pem' } }).privateKey;
    const parsed = ssh2.utils.parseKey(hostKey);
    assert.ok(!(parsed instanceof Error));
    const fingerprint = createHash('sha256').update(parsed.getPublicSSH()).digest('base64').replace(/=+$/u, '');
    const clients = new Set();
    const sockets = new Set();
    let forwards = 0;
    const server = new ssh2.Server({ hostKeys: [hostKey] });
    server.on('connection', (client) => {
      clients.add(client);
      client.on('close', () => clients.delete(client));
      client.on('error', () => undefined);
      client.on('authentication', (context) => {
        if (context.method === 'password' && context.username === 'fixture' && context.password === 'fixture-password') {
          context.accept();
        } else context.reject();
      });
      client.on('tcpip', (accept, reject, info) => {
        if (info.destIP !== targetHost || info.destPort !== targetPort) return reject();
        const socket = createConnection({ host: targetHost, port: targetPort });
        sockets.add(socket);
        let channel;
        socket.on('close', () => { sockets.delete(socket); channel?.destroy(); });
        socket.on('error', () => { if (channel) channel.destroy(); else reject(); });
        socket.once('connect', () => {
          channel = accept();
          forwards++;
          channel.on('error', () => socket.destroy());
          channel.once('close', () => socket.destroy());
          socket.pipe(channel).pipe(socket);
        });
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(async () => {
      for (const client of clients) client.end();
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => server.close(resolve));
    });
    const config = {
      host: targetHost, port: targetPort, database: decodeURIComponent(url.pathname.slice(1)) || 'information_schema',
      username: decodeURIComponent(url.username), password: decodeURIComponent(url.password),
      ssl_mode: 'disable', connection_timeout_ms: 5000,
      tunnel_method: { tunnel_method: 'SSH_PASSWORD_AUTH', tunnel_host: '127.0.0.1',
        tunnel_port: server.address().port, tunnel_user: 'fixture', tunnel_user_password: 'fixture-password',
        tunnel_host_key_fingerprint: 'SHA256:' + fingerprint },
    };
    const sourceStatus = await new Source().check(config);
    assert.equal(sourceStatus.status, 'SUCCEEDED', sourceStatus.message);
    const destinationStatus = await new Destination().check(config);
    assert.equal(destinationStatus.status, 'SUCCEEDED', destinationStatus.message);
    assert.equal(forwards, 2);
  });
}
