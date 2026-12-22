import {
  BlobServiceClient,
  StorageSharedKeyCredential,
} from '@azure/storage-blob';
import type { ContainerClient } from '@azure/storage-blob';
import { posix } from 'node:path';
import { Readable } from 'node:stream';
import { ConfigurationError } from '../core/errors.js';
import type { JsonObject, JsonValue } from '../protocol/types.js';
import type { ConnectorSpecification } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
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
const AZURE_BLOB_URI_PROTOCOL = 'azblob:';
const EPOCH = new Date(0).toISOString();

export interface AzureBlobFileStreamReaderOptions {
  clientFactory?: (url: string, credential?: StorageSharedKeyCredential) => BlobServiceClient;
}

export type AzureBlobClientFactory = (url: string, credential?: StorageSharedKeyCredential) => BlobServiceClient;

export interface AzureBlobFileSourceOptions extends AzureBlobFileStreamReaderOptions {
  parsers?: Iterable<FileBasedParser>;
}

export interface AzureBlobFileConfiguration {
  storageAccount: string;
  container: string;
  prefix: string;
  endpoint?: string;
  authenticationType: 'anonymous' | 'shared_key' | 'sas_token';
  sharedKey?: string;
  sasToken?: string;
}

export function createAzureBlobFileBasedSpecification(
  formats: string[] = DEFAULT_FORMATS,
): ConnectorSpecification {
  return createFileBasedSpecification({
    storage_account: {
      type: 'string',
      minLength: 3,
      maxLength: 24,
      pattern: '^[a-z0-9]{3,24}$',
      description: 'Azure storage account that contains the container.',
    },
    container: {
      type: 'string',
      minLength: 3,
      maxLength: 63,
      pattern: '^[a-z0-9](?:[a-z0-9-]*[a-z0-9])$',
      description: 'Blob container to list before applying each stream glob.',
    },
    prefix: {
      type: 'string',
      default: '',
      description: 'Blob name prefix to list before applying each stream glob.',
    },
    endpoint: {
      type: 'string',
      format: 'uri',
      description: 'Optional Blob service endpoint for Azure-compatible storage.',
    },
    allow_insecure_http: {
      type: 'boolean',
      default: false,
      description: 'Allow requests to use HTTP for trusted private or local storage endpoints.',
    },
    authentication: {
      type: 'object',
      default: { type: 'anonymous' },
      required: ['type'],
      additionalProperties: false,
      properties: {
        type: {
          type: 'string',
          enum: ['anonymous', 'shared_key', 'sas_token'],
          default: 'anonymous',
        },
        shared_key: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Storage account shared key.',
        },
        sas_token: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'Container or account SAS token with list and read permissions.',
        },
      },
    },
  }, ['storage_account', 'container'], formats, { supportsUrls: false });
}

export class AzureBlobFileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = false;
  private readonly clientFactory: AzureBlobClientFactory;
  private containersByConfiguration = new WeakMap<JsonObject, ContainerClient>();
  private readonly activeStreams = new Set<Readable>();

  constructor(options: AzureBlobFileStreamReaderOptions = {}) {
    this.clientFactory = options.clientFactory ?? ((url, credential) => new BlobServiceClient(url, credential));
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    if (streamConfig.urls !== undefined) {
      throw new ConfigurationError('Azure Blob file streams use globs rather than URLs');
    }
    const settings = parseAzureBlobConfiguration(configuration);
    const patterns = stringArray(streamConfig.globs, 'stream globs');
    if (patterns.length === 0 || patterns.some((pattern) => pattern.trim().length === 0)) {
      throw new ConfigurationError('Azure Blob file streams must include at least one non-empty glob pattern');
    }
    for (const pattern of patterns) validateAzureGlob(pattern);
    try {
      const container = this.containerForConfiguration(configuration, settings);
      const blobs = container.listBlobsFlat({
        ...(settings.prefix.length === 0 ? {} : { prefix: settings.prefix }),
        ...(signal === undefined ? {} : { abortSignal: signal }),
      });
      for await (const blob of blobs) {
        throwIfAborted(signal);
        if (blob.name.length === 0 || blob.name.endsWith('/')) continue;
        const lastModified = blob.properties.lastModified;
        const modifiedAt = lastModified !== undefined && Number.isFinite(lastModified.valueOf())
          ? lastModified
          : undefined;
        const relativePath = azureRelativePath(settings.prefix, blob.name);
        if (!patterns.some((pattern) => posix.matchesGlob(relativePath, pattern))) continue;
        const sizeBytes = blob.properties.contentLength;
        yield {
          uri: azureBlobUri(settings.storageAccount, settings.container, blob.name),
          relativePath,
          name: posix.basename(blob.name),
          modifiedAt: modifiedAt?.toISOString() ?? EPOCH,
          modifiedAtReliable: modifiedAt !== undefined,
          ...(sizeBytes === undefined || !Number.isSafeInteger(sizeBytes) || sizeBytes < 0 ? {} : { sizeBytes }),
          ...(blob.properties.etag === undefined ? {} : { version: blob.properties.etag }),
        };
      }
    } catch (error) {
      throwIfAborted(signal);
      throw new ConfigurationError(
        `Could not list blobs in Azure container ${settings.container}: ${errorMessage(error)}`,
        { cause: error },
      );
    }
  }

  async openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    throwIfAborted(signal);
    const settings = parseAzureBlobConfiguration(configuration);
    const blobName = parseAzureBlobUri(file.uri, settings);
    try {
      const response = await this.containerForConfiguration(configuration, settings)
        .getBlobClient(blobName)
        .download(undefined, undefined, azureReadOptions(file, signal));
      throwIfAborted(signal);
      const stream = response.readableStreamBody as Readable | undefined;
      validateAzureFileVersion(file, response.etag, stream);
      if (!stream) throw new ConfigurationError(`Azure Blob did not return a readable stream for ${file.uri}`);
      return this.trackStream(stream, signal);
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError) throw error;
      if (isAzurePreconditionFailed(error)) throw azureFileChanged(file);
      throw new ConfigurationError(`Could not read Azure blob ${file.uri}: ${errorMessage(error)}`, { cause: error });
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
    validateByteRange(startByte, endByte, file.sizeBytes);
    if (startByte === endByte) return new Uint8Array();
    const settings = parseAzureBlobConfiguration(configuration);
    const blobName = parseAzureBlobUri(file.uri, settings);
    try {
      const response = await this.containerForConfiguration(configuration, settings)
        .getBlobClient(blobName)
        .download(startByte, endByte - startByte, azureReadOptions(file, signal));
      throwIfAborted(signal);
      const stream = response.readableStreamBody as Readable | undefined;
      validateAzureFileVersion(file, response.etag, stream);
      if (!stream) throw new ConfigurationError(`Azure Blob did not return a byte range for ${file.uri}`);
      return await collectAzureStream(this.trackStream(stream, signal), signal, endByte - startByte);
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError) throw error;
      if (isAzurePreconditionFailed(error)) throw azureFileChanged(file);
      throw new ConfigurationError(`Could not read Azure blob range ${file.uri}: ${errorMessage(error)}`, { cause: error });
    }
  }

  close(): void {
    for (const stream of this.activeStreams) stream.destroy(new Error('Azure Blob reader closed'));
    this.activeStreams.clear();
    this.containersByConfiguration = new WeakMap();
  }

  private containerForConfiguration(
    configuration: JsonObject,
    settings: AzureBlobFileConfiguration,
  ): ContainerClient {
    const existing = this.containersByConfiguration.get(configuration);
    if (existing) return existing;
    let client: ContainerClient;
    try {
      client = createAzureBlobServiceClient(settings, this.clientFactory).getContainerClient(settings.container);
    } catch (error) {
      throw new ConfigurationError('Could not create the Azure Blob client', { cause: error });
    }
    this.containersByConfiguration.set(configuration, client);
    return client;
  }

  private trackStream(stream: Readable, signal?: AbortSignal): Readable {
    this.activeStreams.add(stream);
    const abort = (): void => {
      const reason = signal?.reason;
      stream.destroy(reason instanceof Error ? reason : new Error('Azure Blob read aborted'));
    };
    const cleanup = (): void => {
      this.activeStreams.delete(stream);
      signal?.removeEventListener('abort', abort);
    };
    stream.once('close', cleanup);
    stream.once('end', cleanup);
    stream.once('error', cleanup);
    if (signal !== undefined) {
      if (signal.aborted) abort();
      else signal.addEventListener('abort', abort, { once: true });
    }
    return stream;
  }
}

export class AzureBlobFileSource extends FileBasedSource {
  readonly azureBlobReader: AzureBlobFileStreamReader;

  constructor(options: AzureBlobFileSourceOptions = {}) {
    const parsers = options.parsers === undefined ? [] : [...options.parsers];
    const formats = [...DEFAULT_FORMATS, ...parsers.map((parser) => parser.format)];
    const reader = new AzureBlobFileStreamReader(options);
    super({
      reader,
      parsers,
      specification: createAzureBlobFileBasedSpecification(formats),
    });
    this.azureBlobReader = reader;
  }

  close(): void {
    this.azureBlobReader.close();
  }
}

export function parseAzureBlobConfiguration(configuration: JsonObject): AzureBlobFileConfiguration {
  const storageAccount = requiredString(configuration, 'storage_account').trim();
  if (!/^[a-z0-9]{3,24}$/u.test(storageAccount)) {
    throw new ConfigurationError('storage_account must be 3 to 24 lowercase letters or numbers');
  }
  const container = requiredString(configuration, 'container').trim();
  if (container.length < 3 || container.length > 63
    || !/^[a-z0-9](?:[a-z0-9-]*[a-z0-9])$/u.test(container)
    || container.includes('--')) {
    throw new ConfigurationError('container must be a valid Azure Blob container name');
  }
  const prefix = optionalString(configuration.prefix) ?? '';
  const endpointValue = optionalString(configuration.endpoint);
  const endpoint = endpointValue?.trim();
  if (endpointValue !== undefined && endpoint === '') {
    throw new ConfigurationError('endpoint must be a non-empty URL');
  }
  if (endpoint !== undefined) validateAzureEndpoint(endpoint, configuration);

  const authentication = configuration.authentication === undefined
    ? { type: 'anonymous' }
    : asJsonObject(configuration.authentication, 'authentication');
  const authenticationType = stringOption(authentication.type, 'anonymous', 'authentication.type');
  if (authenticationType !== 'anonymous' && authenticationType !== 'shared_key'
    && authenticationType !== 'sas_token') {
    throw new ConfigurationError('authentication.type must be anonymous, shared_key, or sas_token');
  }
  if (authenticationType !== 'shared_key' && authentication.shared_key !== undefined) {
    throw new ConfigurationError('authentication.shared_key requires authentication.type shared_key');
  }
  if (authenticationType !== 'sas_token' && authentication.sas_token !== undefined) {
    throw new ConfigurationError('authentication.sas_token requires authentication.type sas_token');
  }
  let sharedKey: string | undefined;
  let sasToken: string | undefined;
  if (authenticationType === 'shared_key') {
    sharedKey = requiredString(authentication, 'shared_key').trim();
    if (sharedKey.length === 0) throw new ConfigurationError('authentication.shared_key must be non-empty');
  } else if (authenticationType === 'sas_token') {
    sasToken = requiredString(authentication, 'sas_token').trim().replace(/^\?/u, '');
    if (sasToken.length === 0 || !new URLSearchParams(sasToken).has('sig')) {
      throw new ConfigurationError('authentication.sas_token must be a valid SAS query string');
    }
  }
  return {
    storageAccount,
    container,
    prefix,
    ...(endpoint === undefined ? {} : { endpoint }),
    authenticationType,
    ...(sharedKey === undefined ? {} : { sharedKey }),
    ...(sasToken === undefined ? {} : { sasToken }),
  };
}

export function createAzureBlobServiceClient(
  settings: AzureBlobFileConfiguration,
  clientFactory: AzureBlobClientFactory = (url, credential) => new BlobServiceClient(url, credential),
): BlobServiceClient {
  let endpoint = settings.endpoint ?? `https://${settings.storageAccount}.blob.core.windows.net`;
  let credential: StorageSharedKeyCredential | undefined;
  if (settings.authenticationType === 'shared_key') {
    credential = new StorageSharedKeyCredential(settings.storageAccount, settings.sharedKey!);
  }
  if (settings.authenticationType === 'sas_token') {
    const url = new URL(endpoint);
    url.search = settings.sasToken!.startsWith('?') ? settings.sasToken! : '?' + settings.sasToken!;
    endpoint = url.href;
  }
  try {
    return clientFactory(endpoint, credential);
  } catch (error) {
    throw new ConfigurationError('Could not create the Azure Blob client', { cause: error });
  }
}

function azureBlobUri(storageAccount: string, container: string, blobName: string): string {
  return `${AZURE_BLOB_URI_PROTOCOL}//${storageAccount}/${encodeURIComponent(container)}/${blobName
    .split('/').map(encodeURIComponent).join('/')}`;
}

function parseAzureBlobUri(uri: string, settings: AzureBlobFileConfiguration): string {
  let parsed: URL;
  try {
    parsed = new URL(uri);
  } catch (error) {
    throw new ConfigurationError('Azure Blob URI is invalid', { cause: error });
  }
  if (parsed.protocol !== AZURE_BLOB_URI_PROTOCOL || parsed.hostname !== settings.storageAccount
    || parsed.username.length > 0 || parsed.password.length > 0 || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new ConfigurationError(`Azure Blob URI must identify an object in storage account ${settings.storageAccount}`);
  }
  const segments = parsed.pathname.slice(1).split('/');
  if (segments.length < 2) throw new ConfigurationError('Azure Blob URI must include a container and blob name');
  let container: string;
  let blobName: string;
  try {
    container = decodeURIComponent(segments[0] ?? '');
    blobName = segments.slice(1).map(decodeURIComponent).join('/');
  } catch (error) {
    throw new ConfigurationError('Azure Blob URI contains invalid path encoding', { cause: error });
  }
  if (container !== settings.container || blobName.length === 0) {
    throw new ConfigurationError(`Azure Blob URI must identify an object in container ${settings.container}`);
  }
  return blobName;
}

function azureRelativePath(prefix: string, blobName: string): string {
  if (prefix.length === 0) return blobName;
  const directoryPrefix = prefix.endsWith('/') ? prefix : prefix + '/';
  return blobName.startsWith(directoryPrefix) ? blobName.slice(directoryPrefix.length) : blobName;
}

async function collectAzureStream(
  stream: Readable,
  signal: AbortSignal | undefined,
  expectedBytes?: number,
): Promise<Uint8Array> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  try {
    for await (const chunk of stream) {
      throwIfAborted(signal);
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
      totalBytes += buffer.byteLength;
      if (expectedBytes !== undefined && totalBytes > expectedBytes) {
        throw new ConfigurationError('Azure Blob returned more data than the requested byte range');
      }
      chunks.push(buffer);
    }
  } catch (error) {
    throwIfAborted(signal);
    if (error instanceof ConfigurationError) throw error;
    throw new ConfigurationError(`Azure Blob stream failed: ${errorMessage(error)}`, { cause: error });
  }
  if (expectedBytes !== undefined && totalBytes !== expectedBytes) {
    throw new ConfigurationError('Azure Blob returned an incomplete byte range');
  }
  return Buffer.concat(chunks, totalBytes);
}

function validateByteRange(startByte: number, endByte: number, fileSize: number): void {
  if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
    || startByte < 0 || endByte < startByte || endByte > fileSize) {
    throw new ConfigurationError('Azure Blob byte range must be a valid half-open interval within the file');
  }
}

function validateAzureEndpoint(endpoint: string, configuration: JsonObject): void {
  let parsed: URL;
  try {
    parsed = new URL(endpoint);
  } catch (error) {
    throw new ConfigurationError('endpoint must be an absolute HTTP or HTTPS URL', { cause: error });
  }
  assertSecureApiUrl(parsed, configuration, 'endpoint');
  if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:')
    || parsed.username.length > 0 || parsed.password.length > 0 || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new ConfigurationError('endpoint must use HTTP or HTTPS without credentials, query, or fragment');
  }
}

function validateAzureGlob(pattern: string): void {
  if (pattern.startsWith('/') || pattern.split(/[\\/]/u).some((part) => part === '..')
    || pattern.includes('\0')) {
    throw new ConfigurationError(`Azure Blob glob must be a relative path: ${pattern}`);
  }
}

function stringArray(value: unknown, label: string): string[] {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== 'string')) {
    throw new ConfigurationError(`${label} must be an array of strings`);
  }
  return value as string[];
}

function requiredString(value: JsonObject, key: string): string {
  const result = value[key];
  if (typeof result !== 'string' || result.trim().length === 0) {
    throw new ConfigurationError(`${key} must be a non-empty string`);
  }
  return result;
}

function optionalString(value: JsonValue | undefined): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError('Expected a string value');
  return value;
}

function stringOption(value: unknown, fallback: string, name: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`${name} must be a non-empty string`);
  }
  return value;
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConfigurationError(`${name} must be an object`);
  }
  return value as JsonObject;
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) {
    throw signal.reason instanceof Error ? signal.reason : new Error('Azure Blob operation aborted');
  }
}

function azureReadOptions(file: FileBasedFile, signal?: AbortSignal) {
  return {
    ...(file.version === undefined ? {} : { conditions: { ifMatch: file.version } }),
    ...(signal === undefined ? {} : { abortSignal: signal }),
  };
}

function validateAzureFileVersion(file: FileBasedFile, etag: string | undefined, stream?: Readable): void {
  if (file.version !== undefined && etag !== undefined && file.version !== etag) {
    stream?.destroy();
    throw azureFileChanged(file);
  }
}

function azureFileChanged(file: FileBasedFile): ConfigurationError {
  return new ConfigurationError(`Azure blob ${file.uri} changed during the sync; retry with a fresh listing`);
}

function isAzurePreconditionFailed(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'statusCode' in error && error.statusCode === 412;
}

function errorMessage(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error);
  return message.replace(/([?&](?:sig|se|sp|sr|st|sv|skoid|sktid)=)[^&#\s]*/giu, '$1[redacted]');
}
