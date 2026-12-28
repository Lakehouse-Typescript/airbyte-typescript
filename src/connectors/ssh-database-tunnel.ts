import { rethrowDriverError } from '../runtime/drivers.js';
import { createHash, timingSafeEqual } from 'node:crypto';
import { createConnection, createServer, isIP, Socket } from 'node:net';
import type { AddressInfo, Server } from 'node:net';
import type { Channel, ConnectConfig, SyncHostVerifier } from 'ssh2';
import { ConfigurationError } from '../core/errors.js';
import type { JsonObject } from '../protocol/types.js';

export interface SshDatabaseTunnel {
  localHost: '127.0.0.1';
  localPort: number;
  createStream(): Socket;
  createPostgresStream(): Socket;
  close(): void;
}

interface TunnelSettings {
  method: 'SSH_KEY_AUTH' | 'SSH_PASSWORD_AUTH';
  host: string;
  port: number;
  user: string;
  password?: string;
  privateKey?: string;
  privateKeyPassphrase?: string;
  hostKeyFingerprint: string;
}

export interface SshDatabaseTunnelTarget {
  host: string;
  port: number;
  timeoutMs: number;
}

export const sshDatabaseTunnelSpecification: JsonObject = {
  type: 'object',
  description: 'Connect directly to the database or through a bastion host using an SSH key or password.',
  default: { tunnel_method: 'NO_TUNNEL' },
  oneOf: [
    {
      type: 'object',
      title: 'No Tunnel',
      required: ['tunnel_method'],
      properties: {
        tunnel_method: { type: 'string', enum: ['NO_TUNNEL'], default: 'NO_TUNNEL' },
      },
      additionalProperties: true,
    },
    {
      type: 'object',
      title: 'SSH Key Authentication',
      required: ['tunnel_method', 'tunnel_host', 'tunnel_port', 'tunnel_user', 'ssh_key', 'tunnel_host_key_fingerprint'],
      properties: {
        tunnel_method: { type: 'string', enum: ['SSH_KEY_AUTH'], default: 'SSH_KEY_AUTH' },
        tunnel_host: { type: 'string', minLength: 1, description: 'Hostname or IP address of the SSH bastion.' },
        tunnel_port: { type: 'integer', minimum: 1, maximum: 65535, default: 22 },
        tunnel_user: { type: 'string', minLength: 1, description: 'Operating-system account on the SSH bastion.' },
        ssh_key: {
          type: 'string',
          minLength: 1,
          multiline: true,
          airbyte_secret: true,
          description: 'Private key used to authenticate the SSH account.',
        },
        ssh_key_passphrase: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Passphrase for an encrypted SSH private key.',
        },
        tunnel_host_key_fingerprint: {
          type: 'string',
          minLength: 1,
          description: 'Required SHA-256 SSH host-key fingerprint, formatted as SHA256:<base64>.',
        },
      },
      additionalProperties: true,
    },
    {
      type: 'object',
      title: 'Password Authentication',
      required: ['tunnel_method', 'tunnel_host', 'tunnel_port', 'tunnel_user', 'tunnel_user_password', 'tunnel_host_key_fingerprint'],
      properties: {
        tunnel_method: { type: 'string', enum: ['SSH_PASSWORD_AUTH'], default: 'SSH_PASSWORD_AUTH' },
        tunnel_host: { type: 'string', minLength: 1, description: 'Hostname or IP address of the SSH bastion.' },
        tunnel_port: { type: 'integer', minimum: 1, maximum: 65535, default: 22 },
        tunnel_user: { type: 'string', minLength: 1, description: 'Operating-system account on the SSH bastion.' },
        tunnel_user_password: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Operating-system account password for the SSH bastion.',
        },
        tunnel_host_key_fingerprint: {
          type: 'string',
          minLength: 1,
          description: 'Required SHA-256 SSH host-key fingerprint, formatted as SHA256:<base64>.',
        },
      },
      additionalProperties: true,
    },
  ],
};

export async function openSshDatabaseTunnel(
  configuration: JsonObject,
  target: SshDatabaseTunnelTarget,
  signal?: AbortSignal,
): Promise<SshDatabaseTunnel | undefined> {
  const settings = tunnelSettings(configuration);
  if (settings === undefined) return undefined;
  throwIfAborted(signal);

  const { Client } = await import('ssh2').catch((error) => rethrowDriverError(error, ['ssh2', '@types/ssh2']));
  throwIfAborted(signal);
  const client = new Client();
  const sockets = new Set<Socket>();
  const channels = new Set<Channel>();
  let server: Server | undefined;
  let localPort: number | undefined;
  let closed = false;
  let ready = false;
  let resolveReady: (() => void) | undefined;
  let rejectReady: ((error: Error) => void) | undefined;
  let readySettled = false;

  const settleReady = (error?: Error): void => {
    if (readySettled) return;
    readySettled = true;
    if (error === undefined) resolveReady?.();
    else rejectReady?.(error);
  };

  const clientReady = new Promise<void>((resolve, reject) => {
    resolveReady = resolve;
    rejectReady = reject;
    client.once('ready', () => {
      ready = true;
      settleReady();
    });
  });

  const close = (endClient = true, error?: Error): void => {
    if (closed) return;
    closed = true;
    signal?.removeEventListener('abort', onAbort);
    if (server?.listening) {
      server.close();
    }
    for (const socket of sockets) socket.destroy(error);
    sockets.clear();
    for (const channel of channels) channel.destroy();
    channels.clear();
    if (endClient) client.end();
  };

  const onClientError = (error: Error): void => {
    if (!ready) settleReady(error);
    close(true, error);
  };
  const onClientClose = (): void => {
    const error = new Error('SSH tunnel connection closed');
    if (!ready) settleReady(error);
    close(false, error);
  };
  const onAbort = (): void => {
    const reason = signal?.reason;
    const error = reason instanceof Error ? reason : new Error('SSH tunnel connection was aborted');
    if (!ready) settleReady(error);
    close(true, error);
  };

  client.on('error', onClientError);
  client.on('close', onClientClose);
  signal?.addEventListener('abort', onAbort, { once: true });
  if (signal?.aborted) onAbort();
  const connection: ConnectConfig = {
    host: settings.host,
    port: settings.port,
    username: settings.user,
    readyTimeout: target.timeoutMs,
    keepaliveInterval: 15000,
    keepaliveCountMax: 3,
    ...(settings.password === undefined ? {} : { password: settings.password }),
    ...(settings.privateKey === undefined ? {} : { privateKey: settings.privateKey }),
    ...(settings.privateKeyPassphrase === undefined ? {} : { passphrase: settings.privateKeyPassphrase }),
    hostVerifier: createHostKeyVerifier(settings.hostKeyFingerprint),
  };

  try {
    throwIfAborted(signal);
    client.connect(connection);
    await clientReady;
    throwIfAborted(signal);
    if (closed) throw new ConfigurationError('SSH tunnel closed before the local listener was created');

    server = createServer((socket) => {
      if (closed) {
        socket.destroy();
        return;
      }
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
      let activeChannel: Channel | undefined;
      socket.on('error', () => activeChannel?.destroy());
      client.forwardOut(
        socket.remoteAddress ?? '127.0.0.1',
        socket.remotePort ?? 0,
        target.host,
        target.port,
        (error, channel) => {
          if (error !== undefined || closed || socket.destroyed) {
            socket.destroy(error);
            channel?.destroy();
            return;
          }
          activeChannel = channel;
          channels.add(channel);
          channel.once('close', () => {
            channels.delete(channel);
            if (!socket.destroyed) socket.destroy();
          });
          channel.on('error', () => socket.destroy());
          socket.once('close', () => channel.destroy());
          socket.pipe(channel).pipe(socket);
        },
      );
    });
    server.on('error', (error) => close(true, error));
    localPort = await listenLoopback(server, signal);
    throwIfAborted(signal);
    if (closed) throw new ConfigurationError('SSH tunnel closed before the local listener was ready');
    const boundPort = localPort;
    if (boundPort === undefined) throw new ConfigurationError('SSH tunnel did not bind a local port');
    return {
      localHost: '127.0.0.1',
      localPort: boundPort,
      createStream: () => {
        if (closed) {
          throw new ConfigurationError('The SSH database tunnel is closed');
        }
        return createConnection({ host: '127.0.0.1', port: boundPort });
      },
      createPostgresStream: () => {
        if (closed) {
          throw new ConfigurationError('The SSH database tunnel is closed');
        }
        const socket = new Socket();
        const connectLocal = socket.connect.bind(socket);
        socket.connect = (() => connectLocal({ host: '127.0.0.1', port: boundPort })) as Socket['connect'];
        return socket;
      },
      close: () => close(),
    };
  } catch (error) {
    close();
    throwIfAborted(signal);
    if (error instanceof ConfigurationError) throw error;
    throw new ConfigurationError(
      `Could not establish an SSH tunnel through ${settings.host}:${settings.port}: ${errorMessage(error)}`,
      { cause: error },
    );
  }
}

function tunnelSettings(configuration: JsonObject): TunnelSettings | undefined {
  const value = configuration.tunnel_method;
  if (value === undefined) return undefined;
  if (!isObject(value)) throw new ConfigurationError('tunnel_method must be an object');
  const method = requiredString(value, 'tunnel_method');
  if (method === 'NO_TUNNEL') return undefined;
  if (method !== 'SSH_KEY_AUTH' && method !== 'SSH_PASSWORD_AUTH') {
    throw new ConfigurationError('tunnel_method.tunnel_method must be NO_TUNNEL, SSH_KEY_AUTH, or SSH_PASSWORD_AUTH');
  }

  const host = requiredString(value, 'tunnel_host').trim();
  if (/[\s/?#@\\]/u.test(host) || host.includes(':') && isIP(host) !== 6) {
    throw new ConfigurationError('tunnel_method.tunnel_host must be a hostname or IP address');
  }
  const user = requiredString(value, 'tunnel_user').trim();
  const rawPort = value.tunnel_port ?? 22;
  if (typeof rawPort !== 'number' || !Number.isSafeInteger(rawPort) || rawPort < 1 || rawPort > 65535) {
    throw new ConfigurationError('tunnel_method.tunnel_port must be an integer from 1 to 65535');
  }

  const hostKeyFingerprint = normalizeFingerprint(requiredString(value, 'tunnel_host_key_fingerprint'));
  if (method === 'SSH_KEY_AUTH') {
    const privateKey = value.ssh_key;
    if (typeof privateKey !== 'string' || privateKey.trim().length === 0 || privateKey.includes('\0')) {
      throw new ConfigurationError('tunnel_method.ssh_key must be a non-empty string');
    }
    const privateKeyPassphrase = optionalNonEmptyString(value.ssh_key_passphrase, 'ssh_key_passphrase');
    return {
      method,
      host,
      port: rawPort,
      user,
      privateKey,
      ...(privateKeyPassphrase === undefined ? {} : { privateKeyPassphrase }),
      hostKeyFingerprint,
    };
  }

  const password = requiredString(value, 'tunnel_user_password');
  return {
    method,
    host,
    port: rawPort,
    user,
    password,
    hostKeyFingerprint,
  };
}

function listenLoopback(server: Server, signal?: AbortSignal): Promise<number> {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      server.removeListener('error', onError);
      server.removeListener('listening', onListening);
      signal?.removeEventListener('abort', onAbort);
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    const onListening = (): void => {
      cleanup();
      const address = server.address();
      if (address === null || typeof address === 'string') {
        reject(new Error('SSH tunnel listener did not bind a TCP port'));
        return;
      }
      resolve((address as AddressInfo).port);
    };
    const onAbort = (): void => {
      cleanup();
      reject(signal?.reason ?? new Error('SSH tunnel listener was aborted'));
    };
    server.once('error', onError);
    server.once('listening', onListening);
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) {
      onAbort();
      return;
    }
    try {
      server.listen(0, '127.0.0.1');
    } catch (error) {
      cleanup();
      reject(error);
    }
  });
}

function createHostKeyVerifier(expectedFingerprint: string): SyncHostVerifier {
  const expected = Buffer.from(expectedFingerprint, 'base64');
  return (key: Buffer) => {
    const actual = createHash('sha256').update(key).digest();
    return actual.length === expected.length && timingSafeEqual(actual, expected);
  };
}

function normalizeFingerprint(value: string): string {
  const normalized = value.trim().replace(/^SHA256:/iu, '').replace(/=+$/u, '');
  if (!/^[A-Za-z0-9+/]{43}$/u.test(normalized)) {
    throw new ConfigurationError('tunnel_method.tunnel_host_key_fingerprint must be a SHA-256 base64 fingerprint');
  }
  return normalized;
}

function requiredString(value: Record<string, unknown>, name: string): string {
  const result = value[name];
  if (typeof result !== 'string' || result.trim().length === 0 || /[\r\n\0]/u.test(result)) {
    throw new ConfigurationError(`tunnel_method.${name} must be a non-empty string`);
  }
  return result;
}

function optionalNonEmptyString(value: unknown, name: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0 || /[\r\n\0]/u.test(value)) {
    throw new ConfigurationError(`tunnel_method.${name} must be a non-empty string`);
  }
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
