import { createHash, timingSafeEqual } from 'node:crypto';
import { posix } from 'node:path';
import { Readable } from 'node:stream';
import { Client } from 'ssh2';
import type { ConnectConfig, FileEntryWithStats, SFTPWrapper, Stats } from 'ssh2';
import { ConfigurationError } from '../core/errors.js';
import type { JsonObject } from '../protocol/types.js';
import type { ConnectorSpecification } from '../protocol/types.js';
import {
  createFileBasedSpecification,
  FileBasedSource,
} from './file-based.js';
import type {
  FileBasedFile,
  FileBasedParser,
  FileBasedStreamReader,
} from './file-based.js';

const DEFAULT_FORMATS = ['csv', 'jsonl', 'json', 'excel', 'excel_binary', 'fwf', 'feather', 'yaml', 'parquet'];
const SFTP_PROTOCOLS = new Set(['sftp:', 'ssh:', 'scp:']);
const EPOCH = new Date(0).toISOString();

export interface SftpFileStreamReaderOptions {
  clientFactory?: (configuration: ConnectConfig) => Client;
}

export interface SftpFileSourceOptions extends SftpFileStreamReaderOptions {
  parsers?: Iterable<FileBasedParser>;
}

export interface SftpFileConfiguration {
  host: string;
  user: string;
  port: number;
  rootDirectory: string;
  password?: string;
  privateKey?: string;
  privateKeyPassphrase?: string;
  hostKeyFingerprint: string;
}

export interface SftpSession {
  sftp: SFTPWrapper;
  close(): void;
  track(stream: Readable): void;
}

export function createSftpFileBasedSpecification(
  formats: string[] = DEFAULT_FORMATS,
): ConnectorSpecification {
  return createFileBasedSpecification({
    host: {
      type: 'string',
      minLength: 1,
      description: 'SFTP server hostname or IP address.',
    },
    user: {
      type: 'string',
      minLength: 1,
      description: 'Account name used to connect to the SFTP server.',
    },
    port: {
      type: 'integer',
      minimum: 1,
      maximum: 65535,
      default: 22,
      description: 'SSH port used by the SFTP server.',
    },
    root_directory: {
      type: 'string',
      minLength: 1,
      default: '.',
      description: 'Remote directory to search when a stream uses globs.',
    },
    password: {
      type: 'string',
      minLength: 1,
      airbyte_secret: true,
      description: 'Optional password for the SFTP account.',
    },
    private_key: {
      type: 'string',
      minLength: 1,
      airbyte_secret: true,
      description: 'Optional OpenSSH private key for the SFTP account.',
    },
    private_key_passphrase: {
      type: 'string',
      minLength: 1,
      airbyte_secret: true,
      description: 'Passphrase for an encrypted private key.',
    },
    host_key_fingerprint: {
      type: 'string',
      minLength: 1,
      description: 'Required SHA-256 SSH host-key fingerprint, formatted as SHA256:<base64>.',
    },
  }, ['host', 'user', 'host_key_fingerprint'], formats);
}

export class SftpFileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = true;
  private readonly clientFactory: NonNullable<SftpFileStreamReaderOptions['clientFactory']>;

  constructor(options: SftpFileStreamReaderOptions = {}) {
    this.clientFactory = options.clientFactory ?? (() => new Client());
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    if (streamConfig.urls !== undefined && streamConfig.globs !== undefined) {
      throw new ConfigurationError('SFTP file streams cannot combine URLs and globs');
    }
    const settings = parseSftpConfiguration(configuration);
    const urls = optionalStringArray(streamConfig.urls, 'stream urls');
    const patterns = urls === undefined
      ? requiredStringArray(streamConfig.globs, 'stream globs')
      : [];
    if (urls !== undefined && (urls.length === 0 || urls.some((url) => url.trim().length === 0))) {
      throw new ConfigurationError('SFTP file streams must include at least one non-empty URL');
    }
    if (urls === undefined && (patterns.length === 0 || patterns.some((pattern) => pattern.trim().length === 0))) {
      throw new ConfigurationError('SFTP file streams must include at least one non-empty glob pattern');
    }
    for (const pattern of patterns) validateSftpGlob(pattern);

    let session: SftpSession | undefined;
    try {
      session = await this.openSession(settings, signal);
      if (urls !== undefined) {
        for (const input of urls) {
          throwIfAborted(signal);
          const path = parseSftpFileUrl(input, settings);
          const details = await stat(session.sftp, path);
          if (!details.isFile()) {
            throw new ConfigurationError('SFTP URL must identify a regular file: ' + input);
          }
          yield createSftpFile(settings, path, undefined, details);
        }
        return;
      }

      const root = await realpath(session.sftp, settings.rootDirectory);
      if (!root.startsWith('/')) {
        throw new ConfigurationError('SFTP root_directory did not resolve to an absolute remote path');
      }
      const pendingDirectories = [root];
      const visitedDirectories = new Set<string>();
      while (pendingDirectories.length > 0) {
        throwIfAborted(signal);
        const directory = pendingDirectories.pop()!;
        if (visitedDirectories.has(directory)) continue;
        visitedDirectories.add(directory);
        const entries = await readdir(session.sftp, directory);
        for (const entry of entries) {
          throwIfAborted(signal);
          if (entry.filename === '.' || entry.filename === '..' || entry.filename.includes('/')
            || entry.filename.includes('\\') || entry.filename.includes('\0')) continue;
          const path = posix.join(directory, entry.filename);
          if (!isInsideRemoteRoot(root, path)) continue;
          if (entry.attrs.isSymbolicLink()) continue;
          if (entry.attrs.isDirectory()) {
            pendingDirectories.push(path);
            continue;
          }
          if (!entry.attrs.isFile()) continue;
          const relativePath = posix.relative(root, path);
          if (!patterns.some((pattern) => posix.matchesGlob(relativePath, pattern))) continue;
          yield createSftpFile(settings, path, root, entry.attrs);
        }
      }
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError) throw error;
      throw new ConfigurationError(
        'Could not list files from the SFTP server ' + settings.host + ': ' + errorMessage(error),
        { cause: error },
      );
    } finally {
      session?.close();
    }
  }

  async *openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): AsyncGenerator<Uint8Array> {
    const settings = parseSftpConfiguration(configuration);
    let session: SftpSession | undefined;
    let stream: Readable | undefined;
    try {
      throwIfAborted(signal);
      const path = parseSftpFileUrl(file.uri, settings);
      session = await this.openSession(settings, signal);
      await validateSftpFileVersion(session.sftp, path, file);
      if (file.sizeBytes === 0) return;
      stream = session.sftp.createReadStream(path, file.sizeBytes === undefined
        ? undefined : { start: 0, end: file.sizeBytes - 1 });
      session.track(stream);
      for await (const chunk of stream) {
        throwIfAborted(signal);
        if (chunk instanceof Uint8Array) yield chunk;
        else if (typeof chunk === 'string') yield Buffer.from(chunk);
        else throw new ConfigurationError('SFTP returned a non-binary file chunk');
      }
      await validateSftpFileVersion(session.sftp, path, file);
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError) throw error;
      throw new ConfigurationError(
        'Could not read SFTP file ' + file.uri + ': ' + errorMessage(error),
        { cause: error },
      );
    } finally {
      stream?.destroy();
      session?.close();
    }
  }

  async readFileRange(
    configuration: JsonObject,
    file: FileBasedFile,
    startByte: number,
    endByte: number,
    signal?: AbortSignal,
  ): Promise<Uint8Array | undefined> {
    throwIfAborted(signal);
    if (file.sizeBytes === undefined) return undefined;
    validateSftpByteRange(startByte, endByte, file.sizeBytes);
    if (startByte === endByte) return new Uint8Array();

    const settings = parseSftpConfiguration(configuration);
    const path = parseSftpFileUrl(file.uri, settings);
    let session: SftpSession | undefined;
    let stream: Readable | undefined;
    try {
      session = await this.openSession(settings, signal);
      await validateSftpFileVersion(session.sftp, path, file);
      stream = session.sftp.createReadStream(path, { start: startByte, end: endByte - 1 });
      session.track(stream);
      const bytes = await collectByteChunks(stream, signal, endByte - startByte);
      await validateSftpFileVersion(session.sftp, path, file);
      return bytes;
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError) throw error;
      throw new ConfigurationError(
        'Could not read a byte range from SFTP file ' + file.uri + ': ' + errorMessage(error),
        { cause: error },
      );
    } finally {
      stream?.destroy();
      session?.close();
    }
  }

  async openSession(settings: SftpFileConfiguration, signal?: AbortSignal): Promise<SftpSession> {
    throwIfAborted(signal);
    const connectionConfiguration: ConnectConfig = {
      host: settings.host,
      port: settings.port,
      username: settings.user,
      readyTimeout: 20000,
      keepaliveInterval: 15000,
      keepaliveCountMax: 3,
      ...(settings.password === undefined ? {} : { password: settings.password }),
      ...(settings.privateKey === undefined ? {} : { privateKey: settings.privateKey }),
      ...(settings.privateKeyPassphrase === undefined ? {} : { passphrase: settings.privateKeyPassphrase }),
      ...(settings.password === undefined && settings.privateKey === undefined && process.env.SSH_AUTH_SOCK
        ? { agent: process.env.SSH_AUTH_SOCK }
        : {}),
      hostVerifier: createHostKeyVerifier(settings.hostKeyFingerprint),
    };
    const client = this.clientFactory(connectionConfiguration);

    return new Promise<SftpSession>((resolve, reject) => {
      let settled = false;
      let closed = false;
      let activeStream: Readable | undefined;
      let sessionSftp: SFTPWrapper | undefined;
      const cleanupAbort = (): void => signal?.removeEventListener('abort', onAbort);
      const cleanupConnection = (): void => {
        client.removeListener('error', onError);
        client.removeListener('close', onClose);
        sessionSftp?.removeListener('error', onError);
      };
      const fail = (error: Error): void => {
        if (settled) return;
        settled = true;
        cleanupAbort();
        client.destroy();
        reject(error);
      };
      const onAbort = (): void => {
        const reason = abortReason(signal);
        activeStream?.destroy(reason);
        if (!settled) fail(reason);
        else client.destroy();
      };
      const onError = (error: Error): void => {
        if (closed) return;
        if (!settled) fail(error);
        else activeStream?.destroy(error);
      };
      const onClose = (): void => {
        if (closed) {
          cleanupConnection();
        } else if (!settled) {
          fail(new Error('SFTP connection closed before the session was ready'));
        } else {
          activeStream?.destroy(new Error('SFTP connection closed while reading a file'));
          cleanupConnection();
        }
      };

      client.on('error', onError);
      client.on('close', onClose);
      if (signal !== undefined) {
        signal.addEventListener('abort', onAbort, { once: true });
        if (signal.aborted) {
          onAbort();
          return;
        }
      }

      client.once('ready', () => {
        client.sftp((error, sftp) => {
          if (error !== undefined) {
            fail(error);
            return;
          }
          if (signal?.aborted) {
            fail(abortReason(signal));
            return;
          }
          settled = true;
          sessionSftp = sftp;
          const session: SftpSession = {
            sftp,
            track: (stream) => {
              activeStream = stream;
              stream.once('close', () => {
                if (activeStream === stream) activeStream = undefined;
              });
              if (signal?.aborted) stream.destroy(abortReason(signal));
            },
            close: () => {
              if (closed) return;
              closed = true;
              cleanupAbort();
              activeStream?.destroy();
              activeStream = undefined;
              sftp.end();
              client.end();
            },
          };
          sftp.on('error', onError);
          resolve(session);
        });
      });

      try {
        client.connect(connectionConfiguration);
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }
}

export class SftpFileSource extends FileBasedSource {
  readonly sftpReader: SftpFileStreamReader;

  constructor(options: SftpFileSourceOptions = {}) {
    const parsers = options.parsers === undefined ? [] : [...options.parsers];
    const formats = [...DEFAULT_FORMATS, ...parsers.map((parser) => parser.format)];
    const reader = new SftpFileStreamReader(options);
    super({
      reader,
      parsers,
      specification: createSftpFileBasedSpecification(formats),
    });
    this.sftpReader = reader;
  }
}

export function parseSftpConfiguration(configuration: JsonObject): SftpFileConfiguration {
  const hostValue = requiredString(configuration, 'host', 'SFTP source configuration');
  const host = normalizeHost(hostValue.trim());
  if (host.length === 0 || /[\s/?#@\\]/u.test(host)) {
    throw new ConfigurationError('SFTP host must be a hostname or IP address');
  }
  const user = requiredString(configuration, 'user', 'SFTP source configuration').trim();
  if (user.length === 0 || /[\r\n\0]/u.test(user)) {
    throw new ConfigurationError('SFTP user must be a non-empty single-line value');
  }
  const port = configuration.port === undefined ? 22 : configuration.port;
  if (typeof port !== 'number' || !Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new ConfigurationError('SFTP port must be an integer from 1 to 65535');
  }
  const rootValue = configuration.root_directory === undefined ? '.' : configuration.root_directory;
  if (typeof rootValue !== 'string' || rootValue.trim().length === 0 || rootValue.includes('\0')) {
    throw new ConfigurationError('SFTP root_directory must be a non-empty remote path');
  }
  const password = optionalNonEmptyString(configuration.password, 'password');
  const privateKey = optionalNonEmptyString(configuration.private_key, 'private_key');
  const privateKeyPassphrase = optionalNonEmptyString(
    configuration.private_key_passphrase,
    'private_key_passphrase',
  );
  if (privateKeyPassphrase !== undefined && privateKey === undefined) {
    throw new ConfigurationError('SFTP private_key_passphrase requires private_key');
  }
  const hostKeyFingerprint = normalizeFingerprint(
    requiredString(configuration, 'host_key_fingerprint', 'SFTP configuration'),
  );
  return {
    host,
    user,
    port,
    rootDirectory: rootValue,
    ...(password === undefined ? {} : { password }),
    ...(privateKey === undefined ? {} : { privateKey }),
    ...(privateKeyPassphrase === undefined ? {} : { privateKeyPassphrase }),
    hostKeyFingerprint,
  };
}

function parseSftpFileUrl(input: string, settings: SftpFileConfiguration): string {
  let url: URL;
  try {
    url = new URL(input);
  } catch (error) {
    throw new ConfigurationError('SFTP file URL is invalid', { cause: error });
  }
  const urlHost = normalizeHost(url.hostname);
  const urlPort = url.port.length === 0 ? settings.port : Number(url.port);
  const urlUser = safeDecode(url.username);
  if (!SFTP_PROTOCOLS.has(url.protocol) || urlHost.toLowerCase() !== settings.host.toLowerCase()
    || urlPort !== settings.port || url.password.length > 0
    || urlUser.length > 0 && urlUser !== settings.user
    || url.search.length > 0 || url.hash.length > 0) {
    throw new ConfigurationError(
      'SFTP file URL must use sftp://, ssh://, or scp:// and match the configured host, port, and user',
    );
  }
  const path = safeDecode(url.pathname);
  if (path.length === 0 || path === '/') {
    throw new ConfigurationError('SFTP file URL must identify a file path');
  }
  return posix.normalize(path);
}

function createSftpFile(
  settings: SftpFileConfiguration,
  path: string,
  root: string | undefined,
  stats: Stats,
): FileBasedFile {
  const modifiedAtDate = new Date(stats.mtime * 1000);
  const modifiedAtReliable = Number.isFinite(stats.mtime) && stats.mtime > 0
    && Number.isFinite(modifiedAtDate.valueOf());
  const modifiedAt = modifiedAtReliable ? modifiedAtDate.toISOString() : EPOCH;
  const relativePath = root === undefined
    ? path.replace(/^\/+/, '')
    : posix.relative(root, path);
  const sizeBytes = Number.isSafeInteger(stats.size) && stats.size >= 0 ? stats.size : undefined;
  const version = sftpFileVersion(stats);
  return {
    uri: sftpFileUri(settings, path),
    path,
    relativePath,
    name: posix.basename(path),
    modifiedAt,
    modifiedAtReliable,
    ...(sizeBytes === undefined ? {} : { sizeBytes }),
    version,
    versionReliable: false,
  };
}

function sftpFileVersion(stats: Stats): string {
  return String(stats.size) + ':' + String(stats.mtime) + ':' + String(stats.mode);
}

async function validateSftpFileVersion(sftp: SFTPWrapper, path: string, file: FileBasedFile): Promise<void> {
  const details = await stat(sftp, path);
  if (!details.isFile() || file.version !== undefined && sftpFileVersion(details) !== file.version
    || file.sizeBytes !== undefined && details.size !== file.sizeBytes) {
    throw new ConfigurationError('SFTP file ' + file.uri + ' changed during the sync; retry with a fresh listing');
  }
}

function sftpFileUri(settings: SftpFileConfiguration, path: string): string {
  const authorityHost = settings.host.includes(':') && !settings.host.startsWith('[')
    ? '[' + settings.host + ']'
    : settings.host;
  const authority = authorityHost + (settings.port === 22 ? '' : ':' + String(settings.port));
  const encodedPath = path.split('/').map((part) => encodeURIComponent(part)).join('/');
  return 'sftp://' + authority + encodedPath;
}

function normalizeHost(value: string): string {
  return value.startsWith('[') && value.endsWith(']') ? value.slice(1, -1) : value;
}

function validateSftpGlob(pattern: string): void {
  if (pattern.startsWith('/') || pattern.includes('\0')
    || pattern.split('/').some((part) => part === '..')) {
    throw new ConfigurationError('SFTP file globs must be relative to root_directory: ' + pattern);
  }
}

function isInsideRemoteRoot(root: string, path: string): boolean {
  const relative = posix.relative(root, path);
  return relative.length === 0 || relative !== '..' && !relative.startsWith('../') && !posix.isAbsolute(relative);
}

function optionalStringArray(value: unknown, label: string): string[] | undefined {
  if (value === undefined) return undefined;
  return requiredStringArray(value, label);
}

function requiredStringArray(value: unknown, label: string): string[] {
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(label + ' must be an array of strings');
  }
  return value;
}

function requiredString(configuration: JsonObject, key: string, label: string): string {
  const value = configuration[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(label + ' requires a non-empty ' + key);
  }
  return value;
}

function optionalNonEmptyString(value: unknown, label: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError('SFTP ' + label + ' must be a non-empty string');
  }
  return value;
}

function normalizeFingerprint(value: string): string {
  const normalized = value.trim().replace(/^SHA256:/iu, '').replace(/=+$/u, '');
  if (!/^[A-Za-z0-9+/]{43}$/u.test(normalized)) {
    throw new ConfigurationError('SFTP host_key_fingerprint must be a SHA-256 base64 fingerprint');
  }
  return normalized;
}

function createHostKeyVerifier(expectedFingerprint: string): (key: Buffer) => boolean {
  const expected = Buffer.from(expectedFingerprint, 'base64');
  return (key) => {
    const actual = createHash('sha256').update(key).digest();
    return actual.length === expected.length && timingSafeEqual(actual, expected);
  };
}

function safeDecode(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (error) {
    throw new ConfigurationError('SFTP file URL contains invalid percent encoding', { cause: error });
  }
}

function realpath(sftp: SFTPWrapper, path: string): Promise<string> {
  return new Promise((resolve, reject) => {
    sftp.realpath(path, (error, resolvedPath) => {
      if (error !== undefined) reject(error);
      else resolve(resolvedPath);
    });
  });
}

function stat(sftp: SFTPWrapper, path: string): Promise<Stats> {
  return new Promise((resolve, reject) => {
    sftp.stat(path, (error, details) => {
      if (error !== undefined) reject(error);
      else resolve(details);
    });
  });
}

function readdir(sftp: SFTPWrapper, path: string): Promise<FileEntryWithStats[]> {
  return new Promise((resolve, reject) => {
    sftp.readdir(path, (error, entries) => {
      if (error !== undefined) reject(error);
      else resolve(entries);
    });
  });
}

function validateSftpByteRange(startByte: number, endByte: number, sizeBytes: number): void {
  if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
    || startByte < 0 || endByte < startByte || endByte > sizeBytes) {
    throw new ConfigurationError('File byte range is outside the known SFTP file size');
  }
}

async function collectByteChunks(
  stream: Readable,
  signal?: AbortSignal,
  expectedLength?: number,
): Promise<Uint8Array> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const rawChunk of stream) {
    throwIfAborted(signal);
    if (typeof rawChunk !== 'string' && !(rawChunk instanceof Uint8Array)) {
      throw new ConfigurationError('SFTP returned a non-binary file chunk');
    }
    const chunk = typeof rawChunk === 'string' ? Buffer.from(rawChunk) : Buffer.from(rawChunk);
    total += chunk.length;
    if (expectedLength !== undefined && total > expectedLength) {
      throw new ConfigurationError('SFTP returned more bytes than the requested file range');
    }
    chunks.push(chunk);
  }
  throwIfAborted(signal);
  if (expectedLength !== undefined && total !== expectedLength) {
    throw new ConfigurationError('SFTP returned fewer bytes than the requested file range');
  }
  return Buffer.concat(chunks, total);
}

function abortReason(signal?: AbortSignal): Error {
  const reason = signal?.reason;
  return reason instanceof Error ? reason : new Error('SFTP file operation aborted');
}

function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
