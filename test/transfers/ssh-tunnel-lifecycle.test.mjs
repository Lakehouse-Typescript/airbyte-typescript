import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync } from 'node:crypto';
import { once } from 'node:events';
import test from 'node:test';
import ssh2 from 'ssh2';
import { openSshDatabaseTunnel } from '../../dist/connectors/ssh-database-tunnel.js';

function keyPair(passphrase) {
  return generateKeyPairSync('rsa', { modulusLength: 2048,
    privateKeyEncoding: { type: 'pkcs1', format: 'pem',
      ...(passphrase ? { cipher: 'aes-256-cbc', passphrase } : {}) },
    publicKeyEncoding: { type: 'pkcs1', format: 'pem' } }).privateKey;
}

test('opens and closes a key-authenticated database tunnel', { timeout: 20000 }, async (t) => {
  const hostKey = keyPair();
  const passphrase = 'fixture passphrase';
  const userKey = keyPair(passphrase);
  const host = ssh2.utils.parseKey(hostKey);
  const user = ssh2.utils.parseKey(userKey, passphrase);
  assert.ok(!(host instanceof Error) && !(user instanceof Error));
  const fingerprint = createHash('sha256').update(host.getPublicSSH()).digest('base64').replace(/=+$/u, '');
  const clients = new Set();
  const server = new ssh2.Server({ hostKeys: [hostKey] });
  server.on('connection', (client) => {
    clients.add(client);
    client.on('close', () => clients.delete(client));
    client.on('error', () => undefined);
    client.on('authentication', (context) => {
      if (context.method !== 'publickey' || context.username !== 'fixture'
        || !context.key.data.equals(user.getPublicSSH())) return context.reject();
      if (context.signature === undefined || user.verify(context.blob, context.signature, context.hashAlgo) === true) {
        context.accept();
      } else context.reject();
    });
    client.on('tcpip', (accept, reject, info) => {
      if (info.destIP !== '127.0.0.1' || info.destPort !== 5432) return reject();
      const channel = accept();
      channel.on('error', () => undefined);
      channel.pipe(channel);
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  let tunnel;
  t.after(async () => {
    tunnel?.close();
    for (const client of clients) client.end();
    await new Promise((resolve) => server.close(resolve));
  });
  const settings = { tunnel_method: 'SSH_KEY_AUTH', tunnel_host: '127.0.0.1', tunnel_port: server.address().port,
    tunnel_user: 'fixture', ssh_key: userKey, ssh_key_passphrase: passphrase,
    tunnel_host_key_fingerprint: 'SHA256:' + fingerprint };
  const target = { host: '127.0.0.1', port: 5432, timeoutMs: 5000 };
  await assert.rejects(openSshDatabaseTunnel({ tunnel_method: { ...settings,
    tunnel_host_key_fingerprint: 'SHA256:' + Buffer.alloc(32).toString('base64') } }, target), /Could not establish an SSH tunnel/u);
  tunnel = await openSshDatabaseTunnel({ tunnel_method: settings }, target);
  const direct = tunnel.createStream();
  const postgres = tunnel.createPostgresStream();
  postgres.connect();
  for (const socket of [direct, postgres]) {
    if (socket.connecting) await once(socket, 'connect');
    socket.write('hello');
    const [data] = await once(socket, 'data');
    assert.equal(data.toString(), 'hello');
    socket.destroy();
  }
  tunnel.close();
  tunnel.close();
  assert.throws(() => tunnel.createStream(), /tunnel is closed/u);
  assert.throws(() => tunnel.createPostgresStream(), /tunnel is closed/u);
});
