import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync } from 'node:crypto';
import { once } from 'node:events';
import { createServer as createHttpServer } from 'node:http';
import { createConnection } from 'node:net';
import test from 'node:test';
import ssh2 from 'ssh2';
import { ClickHouseDestination, ClickHouseSource } from '../../dist/connectors/clickhouse.js';

test('ClickHouse source and destination use the SSH HTTP agent', { timeout: 20000 }, async (t) => {
  const queries = [];
  const http = createHttpServer(async (request, response) => {
    let query = '';
    for await (const chunk of request) query += chunk;
    queries.push(query);
    response.writeHead(200, { 'content-type': 'application/x-ndjson' });
    response.end(query.includes('EXISTS DATABASE') ? '{"result":1}\n' : '{"connected":1}\n');
  });
  http.listen(0, '127.0.0.1');
  await once(http, 'listening');
  const port = http.address().port;
  const hostKey = generateKeyPairSync('rsa', { modulusLength: 2048,
    privateKeyEncoding: { type: 'pkcs1', format: 'pem' },
    publicKeyEncoding: { type: 'pkcs1', format: 'pem' } }).privateKey;
  const parsed = ssh2.utils.parseKey(hostKey);
  assert.ok(!(parsed instanceof Error));
  const fingerprint = createHash('sha256').update(parsed.getPublicSSH()).digest('base64').replace(/=+$/u, '');
  const clients = new Set();
  const sockets = new Set();
  const ssh = new ssh2.Server({ hostKeys: [hostKey] });
  ssh.on('connection', (client) => {
    clients.add(client);
    client.on('close', () => clients.delete(client));
    client.on('error', () => undefined);
    client.on('authentication', (context) => {
      if (context.method === 'password' && context.username === 'fixture' && context.password === 'fixture-password') {
        context.accept();
      } else context.reject();
    });
    client.on('tcpip', (accept, reject, info) => {
      if (info.destIP !== '127.0.0.1' || info.destPort !== port) return reject();
      const socket = createConnection({ host: '127.0.0.1', port });
      sockets.add(socket);
      let channel;
      socket.on('close', () => { sockets.delete(socket); channel?.destroy(); });
      socket.on('error', () => { if (channel) channel.destroy(); else reject(); });
      socket.once('connect', () => {
        channel = accept();
        channel.on('error', () => socket.destroy());
        channel.once('close', () => socket.destroy());
        socket.pipe(channel).pipe(socket);
      });
    });
  });
  ssh.listen(0, '127.0.0.1');
  await once(ssh, 'listening');
  t.after(async () => {
    for (const client of clients) client.end();
    for (const socket of sockets) socket.destroy();
    await Promise.all([new Promise((resolve) => ssh.close(resolve)), new Promise((resolve) => http.close(resolve))]);
  });
  const config = { host: '127.0.0.1', port, protocol: 'http', database: 'fixture', username: 'fixture',
    tunnel_method: { tunnel_method: 'SSH_PASSWORD_AUTH', tunnel_host: '127.0.0.1', tunnel_port: ssh.address().port,
      tunnel_user: 'fixture', tunnel_user_password: 'fixture-password', tunnel_host_key_fingerprint: 'SHA256:' + fingerprint } };
  const source = await new ClickHouseSource().check(config);
  const destination = await new ClickHouseDestination().check(config);
  assert.equal(source.status, 'SUCCEEDED', source.message);
  assert.equal(destination.status, 'SUCCEEDED', destination.message);
  assert.match(queries[0], /EXISTS DATABASE/u);
  assert.match(queries[1], /SELECT 1 AS connected/u);
});
