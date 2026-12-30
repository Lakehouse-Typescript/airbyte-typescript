import assert from 'node:assert/strict';
import test from 'node:test';
import { openSshDatabaseTunnel } from '../../dist/connectors/ssh-database-tunnel.js';

const target = { host: '127.0.0.1', port: 5432, timeoutMs: 1000 };
const fingerprint = 'SHA256:' + Buffer.alloc(32, 7).toString('base64').replace(/=+$/u, '');
const settings = { tunnel_method: 'SSH_PASSWORD_AUTH', tunnel_host: 'localhost', tunnel_port: 22,
  tunnel_user: 'user', tunnel_user_password: 'password', tunnel_host_key_fingerprint: fingerprint };

test('validates database tunnel configuration before connecting', async () => {
  assert.equal(await openSshDatabaseTunnel({}, target), undefined);
  assert.equal(await openSshDatabaseTunnel({ tunnel_method: { tunnel_method: 'NO_TUNNEL' } }, target), undefined);
  for (const [value, error] of [
    [null, /must be an object/u], [[], /must be an object/u],
    [{ ...settings, tunnel_method: 'OTHER' }, /must be NO_TUNNEL/u],
    [{ ...settings, tunnel_host: 'host/path' }, /hostname or IP/u],
    [{ ...settings, tunnel_host: 'host:22' }, /hostname or IP/u],
    [{ ...settings, tunnel_port: 0 }, /integer from 1 to 65535/u],
    [{ ...settings, tunnel_port: '22' }, /integer from 1 to 65535/u],
    [{ ...settings, tunnel_host_key_fingerprint: 'invalid' }, /SHA-256 base64/u],
    [{ ...settings, tunnel_user_password: 'line\nbreak' }, /tunnel_user_password/u],
    [{ ...settings, tunnel_method: 'SSH_KEY_AUTH', ssh_key: 'key\0value' }, /ssh_key must be a non-empty string/u],
    [{ ...settings, tunnel_method: 'SSH_KEY_AUTH', ssh_key: '  \n' }, /ssh_key must be a non-empty string/u],
    [{ ...settings, tunnel_method: 'SSH_KEY_AUTH', ssh_key: 'key', ssh_key_passphrase: '' }, /ssh_key_passphrase/u],
  ]) await assert.rejects(openSshDatabaseTunnel({ tunnel_method: value }, target), error);
});

test('honors cancellation before opening a configured tunnel', async () => {
  const controller = new AbortController();
  const reason = new Error('cancelled');
  controller.abort(reason);
  for (const value of [settings, { ...settings, tunnel_method: 'SSH_KEY_AUTH', ssh_key: 'key',
    ssh_key_passphrase: 'passphrase', tunnel_host: '::1' }]) {
    await assert.rejects(openSshDatabaseTunnel({ tunnel_method: value }, target, controller.signal), (error) => error === reason);
  }
});
