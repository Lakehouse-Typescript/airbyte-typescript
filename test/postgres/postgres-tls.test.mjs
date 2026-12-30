import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { once } from 'node:events';
import { connect as connectSocket } from 'node:net';
import { checkServerIdentity, connect as connectTls } from 'node:tls';
import test from 'node:test';
import { PostgresSource } from '../../dist/connectors/postgres.js';

async function serverCertificate(host, port) {
  const socket = connectSocket({ host, port });
  try {
    await once(socket, 'connect');
    const answer = once(socket, 'data');
    socket.write(Buffer.from([0, 0, 0, 8, 4, 210, 22, 47]));
    const [response] = await answer;
    assert.equal(response.toString(), 'S');
    const secure = connectTls({ socket, rejectUnauthorized: false });
    try {
      await once(secure, 'secureConnect');
      return secure.getPeerCertificate();
    } finally { secure.destroy(); }
  } finally { socket.destroy(); }
}

test('reports unsupported PostgreSQL TLS modes', async () => {
  const result = await new PostgresSource().check({ host: '127.0.0.1', database: 'test',
    username: 'test', ssl_mode: 'unknown' });
  assert.equal(result.status, 'FAILED');
  assert.match(result.message, /ssl_mode must be disable, require, verify-ca, or verify-full/u);
});

test('verifies PostgreSQL certificate authorities and hostnames', {
  skip: !process.env.AIRBYTE_TEST_POSTGRES_TLS_URL, timeout: 20000,
}, async (t) => {
  const url = new URL(process.env.AIRBYTE_TEST_POSTGRES_TLS_URL);
  const host = url.searchParams.get('host') ?? url.hostname;
  const port = Number(url.port || 5432);
  const certificate = await serverCertificate(host, port);
  const x509 = new X509Certificate(certificate.raw);
  if (x509.subject !== x509.issuer) {
    t.skip('The local TLS fixture uses a self-signed certificate');
    return;
  }
  const ca = x509.toString();
  const config = { host, port, database: decodeURIComponent(url.pathname.slice(1)),
    username: decodeURIComponent(url.username), ...(url.password ? { password: decodeURIComponent(url.password) } : {}) };
  const source = new PostgresSource();
  assert.equal((await source.check({ ...config, ssl_mode: 'require' })).status, 'SUCCEEDED');
  assert.equal((await source.check({ ...config, ssl_mode: 'verify-ca', ssl_ca_certificate: ca })).status, 'SUCCEEDED');
  const full = await source.check({ ...config, ssl_mode: 'verify-full', ssl_ca_certificate: ca });
  assert.equal(full.status, checkServerIdentity(host, certificate) ? 'FAILED' : 'SUCCEEDED');
  assert.equal((await source.check({ ...config, ssl_mode: 'verify-ca', ssl_ca_certificate: 'invalid certificate' })).status, 'FAILED');
});
