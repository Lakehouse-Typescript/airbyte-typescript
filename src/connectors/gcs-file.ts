import { Storage } from '@google-cloud/storage';
import type { StorageOptions } from '@google-cloud/storage';
import { GoogleAuth } from 'google-auth-library';
import type { JWTInput } from 'google-auth-library';
import { posix } from 'node:path';
import { Readable } from 'node:stream';
import { ConfigurationError, SyncError } from '../core/errors.js';
import type { JsonObject } from '../protocol/types.js';
import type { ConnectorSpecification } from '../protocol/types.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, HttpResponseSizeLimitError, limitHttpResponseBody } from './http.js';
import {
  createFileBasedSpecification,
  FileBasedSource,
} from './file-based.js';
import { readErrorResponseBody } from './error-response.js';
import { remoteHttpStatusError, remoteOperationError } from './remote-http-errors.js';
import type {
  FileBasedFile,
  FileBasedParser,
  FileBasedStreamReader,
} from './file-based.js';

const DEFAULT_FORMATS = ['csv', 'jsonl', 'json', 'excel', 'excel_binary', 'fwf', 'feather', 'yaml', 'parquet'];
const GCS_JSON_API = 'https://storage.googleapis.com/storage/v1';
const GCS_READ_SCOPE = 'https://www.googleapis.com/auth/devstorage.read_only';
export const GCS_READ_WRITE_SCOPE = 'https://www.googleapis.com/auth/devstorage.read_write';

export interface GcsFileStreamReaderOptions {
  fetcher?: typeof fetch;
  storageFactory?: (options: StorageOptions) => Storage;
}

export interface GcsFileSourceOptions extends GcsFileStreamReaderOptions {
  parsers?: Iterable<FileBasedParser>;
}

interface GcsServiceAccountCredentials extends JWTInput {
  type: 'service_account';
  client_email: string;
  private_key: string;
}

export interface GcsFileConfiguration {
  bucket: string;
  prefix: string;
  projectId?: string;
  userProject?: string;
  userAgent?: string;
  authenticationType: 'default' | 'anonymous' | 'service_account';
  credentials?: GcsServiceAccountCredentials;
}

interface GcsListedObject {
  name?: string;
  updated?: string;
  etag?: string;
  generation?: string;
  size?: string | number;
}

interface GcsFileBasedFile extends FileBasedFile {
  generation?: string;
}

interface GcsListPage {
  objects: GcsListedObject[];
  nextPageToken?: string;
}

export function createGcsFileBasedSpecification(
  formats: string[] = DEFAULT_FORMATS,
): ConnectorSpecification {
  return createFileBasedSpecification({
    bucket: {
      type: 'string',
      minLength: 3,
      maxLength: 63,
      description: 'Google Cloud Storage bucket that contains the source objects.',
    },
    prefix: {
      type: 'string',
      default: '',
      description: 'Object name prefix to list before applying each stream glob.',
    },
    project_id: {
      type: 'string',
      minLength: 1,
      description: 'Optional Google Cloud project ID for the storage client.',
    },
    user_project: {
      type: 'string',
      minLength: 1,
      description: 'Project charged for requests to a requester-pays bucket.',
    },
    authentication: {
      type: 'object',
      default: { type: 'default' },
      required: ['type'],
      additionalProperties: false,
      properties: {
        type: {
          type: 'string',
          enum: ['default', 'anonymous', 'service_account'],
          default: 'default',
        },
        service_account_json: {
          type: 'string',
          minLength: 1,
          airbyte_secret: true,
          description: 'JSON service-account key used to authenticate to Google Cloud Storage.',
        },
      },
    },
  }, ['bucket'], formats, { supportsUrls: false });
}

export class GcsFileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = false;
  private readonly fetcher: typeof fetch;
  private readonly storageFactory: (options: StorageOptions) => Storage;
  private storagesByConfiguration = new WeakMap<JsonObject, Storage>();
  private readonly activeStreams = new Set<Readable>();

  constructor(options: GcsFileStreamReaderOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
    this.storageFactory = options.storageFactory ?? ((storageOptions) => new Storage(storageOptions));
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<GcsFileBasedFile> {
    if (streamConfig.urls !== undefined) {
      throw new ConfigurationError('GCS file streams use globs rather than URLs');
    }
    const settings = parseGcsConfiguration(configuration);
    const patterns = stringArray(streamConfig.globs, 'stream globs');
    if (patterns.length === 0 || patterns.some((pattern) => pattern.trim().length === 0)) {
      throw new ConfigurationError('GCS file streams must include at least one non-empty glob pattern');
    }
    for (const pattern of patterns) validateGcsGlob(pattern);

    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      let page: GcsListPage;
      try {
        page = settings.authenticationType === 'anonymous'
          ? await this.listAnonymously(settings, pageToken, signal)
          : await this.listWithClient(configuration, settings, pageToken);
      } catch (error) {
        throwIfAborted(signal);
        if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
        throw remoteOperationError(
          error,
          `Could not list objects in GCS bucket ${settings.bucket}: ${errorMessage(error)}`,
        );
      }

      for (const object of page.objects) {
        throwIfAborted(signal);
        if (object.name === undefined || !object.name.startsWith(settings.prefix)) continue;
        const relativePath = object.name.slice(settings.prefix.length);
        if (relativePath.length === 0 || relativePath.endsWith('/')) continue;
        if (!patterns.some((pattern) => posix.matchesGlob(relativePath, pattern))) continue;

        const modifiedAt = parseGcsUpdatedAt(object.updated);
        const sizeBytes = parseGcsSize(object.size, object.name);
        const version = object.generation ?? object.etag;
        yield {
          uri: gcsObjectUri(settings.bucket, object.name),
          relativePath,
          name: relativePath.split('/').at(-1) ?? relativePath,
          modifiedAt: modifiedAt.value,
          modifiedAtReliable: modifiedAt.reliable,
          ...(sizeBytes === undefined ? {} : { sizeBytes }),
          ...(version === undefined ? {} : { version }),
          ...(object.generation === undefined ? {} : { generation: object.generation }),
        };
      }

      if (page.nextPageToken !== undefined) {
        if (seenPageTokens.has(page.nextPageToken)) {
          throw new ConfigurationError('GCS returned a repeated object-list page token');
        }
        seenPageTokens.add(page.nextPageToken);
      }
      pageToken = page.nextPageToken;
    } while (pageToken !== undefined);
  }

  async openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    throwIfAborted(signal);
    const settings = parseGcsConfiguration(configuration);
    const objectName = parseGcsObjectUri(file.uri, settings.bucket);
    const generation = gcsFileGeneration(file);
    if (settings.authenticationType === 'anonymous') {
      const response = await this.fetchPublicObject(settings, objectName, undefined, signal, generation);
      if (!response.ok) {
        await cancelResponseBody(response);
        throw remoteHttpStatusError(response.status, `GCS object ${file.uri} returned HTTP ${response.status}`);
      }
      return response.body ?? emptyBytes();
    }

    try {
      const stream = this.storageForConfiguration(configuration, settings)
        .bucket(settings.bucket, gcsBucketOptions(settings))
        .file(objectName, gcsGenerationOptions(generation))
        .createReadStream({ decompress: false });
      return this.trackStream(verifyGcsGeneration(stream, file, generation), signal);
    } catch (error) {
      throwIfAborted(signal);
      throw remoteOperationError(error, `Could not open GCS object ${file.uri}: ${errorMessage(error)}`);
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

    const settings = parseGcsConfiguration(configuration);
    const objectName = parseGcsObjectUri(file.uri, settings.bucket);
    const generation = gcsFileGeneration(file);
    const expectedBytes = endByte - startByte;
    if (settings.authenticationType === 'anonymous') {
      const headers = gcsRequestHeaders(settings);
      headers.set('range', `bytes=${startByte}-${endByte - 1}`);
      const response = await this.fetchPublicObject(settings, objectName, headers, signal, generation);
      if (response.status === 200) {
        await cancelResponseBody(response);
        return undefined;
      }
      if (response.status !== 206) {
        await cancelResponseBody(response);
        throw remoteHttpStatusError(
          response.status,
          `GCS object ${file.uri} returned HTTP ${response.status} for a byte range`,
        );
      }
      try {
        assertGcsContentRange(response.headers.get('content-range'), startByte, endByte, file.sizeBytes, file.uri);
        return await collectGcsByteChunks(response.body ?? emptyBytes(), signal, expectedBytes);
      } catch (error) {
        await cancelResponseBody(response);
        throw error;
      }
    }

    let stream: Readable;
    try {
      const source =
        this.storageForConfiguration(configuration, settings)
          .bucket(settings.bucket, gcsBucketOptions(settings))
          .file(objectName, gcsGenerationOptions(generation))
          .createReadStream({ start: startByte, end: endByte - 1, decompress: false });
      stream = this.trackStream(verifyGcsGeneration(source, file, generation), signal);
    } catch (error) {
      throwIfAborted(signal);
      throw remoteOperationError(error, `Could not read a byte range from GCS object ${file.uri}: ${errorMessage(error)}`);
    }
    return collectGcsRangeStream(stream, expectedBytes, signal, file.uri);
  }

  close(): void {
    for (const stream of this.activeStreams) stream.destroy();
    this.activeStreams.clear();
    this.storagesByConfiguration = new WeakMap();
  }

  private async listWithClient(
    configuration: JsonObject,
    settings: GcsFileConfiguration,
    pageToken: string | undefined,
  ): Promise<GcsListPage> {
    const [files, nextQuery] = await this.storageForConfiguration(configuration, settings)
      .bucket(settings.bucket, gcsBucketOptions(settings))
      .getFiles({
        prefix: settings.prefix,
        maxResults: 1000,
        autoPaginate: false,
        ...(settings.userProject === undefined ? {} : { userProject: settings.userProject }),
        ...(pageToken === undefined ? {} : { pageToken }),
      });
    return {
      objects: files.map((file) => ({
        name: file.name,
        ...(typeof file.metadata.updated === 'string' ? { updated: file.metadata.updated } : {}),
        ...(typeof file.metadata.etag === 'string' ? { etag: file.metadata.etag } : {}),
        ...(file.metadata.generation === undefined ? {} : { generation: String(file.metadata.generation) }),
        ...(file.metadata.size === undefined ? {} : { size: file.metadata.size }),
      })),
      ...(typeof nextQuery?.pageToken === 'string' && nextQuery.pageToken.length > 0
        ? { nextPageToken: nextQuery.pageToken }
        : {}),
    };
  }

  private async listAnonymously(
    settings: GcsFileConfiguration,
    pageToken: string | undefined,
    signal?: AbortSignal,
  ): Promise<GcsListPage> {
    const url = new URL(`${GCS_JSON_API}/b/${encodeURIComponent(settings.bucket)}/o`);
    url.searchParams.set('prefix', settings.prefix);
    url.searchParams.set('maxResults', '1000');
    url.searchParams.set('fields', 'nextPageToken,items(name,updated,etag,generation,size)');
    if (settings.userProject !== undefined) url.searchParams.set('userProject', settings.userProject);
    if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
    const response = await this.fetcher(url.href, {
      method: 'GET',
      headers: gcsRequestHeaders(settings),
      ...(signal === undefined ? {} : { signal }),
    });
    if (!response.ok) {
      const body = await readErrorResponseBody(response);
      throw remoteHttpStatusError(
        response.status,
        `GCS object listing returned HTTP ${response.status}${body.length === 0 ? '' : `: ${body}`}`,
      );
    }
    let value: unknown;
    try {
      const limitedResponse = limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES);
      value = await limitedResponse.json() as unknown;
    } catch (error) {
      if (error instanceof HttpResponseSizeLimitError) throw error;
      throw new ConfigurationError('GCS returned an invalid object-list response', { cause: error });
    }
    if (!isObject(value) || value.items !== undefined && !Array.isArray(value.items)) {
      throw new ConfigurationError('GCS returned an invalid object-list response');
    }
    const token = optionalString(value.nextPageToken);
    return {
      objects: (value.items ?? []).flatMap((raw) => {
        if (!isObject(raw) || typeof raw.name !== 'string') return [];
        const updated = optionalString(raw.updated);
        const etag = optionalString(raw.etag);
        const generation = optionalString(raw.generation);
        const size = typeof raw.size === 'string' || typeof raw.size === 'number' ? raw.size : undefined;
        return [{
          name: raw.name,
          ...(updated === undefined ? {} : { updated }),
          ...(etag === undefined ? {} : { etag }),
          ...(generation === undefined ? {} : { generation }),
          ...(size === undefined ? {} : { size }),
        }];
      }),
      ...(token === undefined ? {} : { nextPageToken: token }),
    };
  }

  private async fetchPublicObject(
    settings: GcsFileConfiguration,
    objectName: string,
    headers: HeadersInit | undefined,
    signal?: AbortSignal,
    generation?: string,
  ): Promise<Response> {
    const url = new URL(`${GCS_JSON_API}/b/${encodeURIComponent(settings.bucket)}/o/${encodeURIComponent(objectName)}`);
    url.searchParams.set('alt', 'media');
    if (generation !== undefined) url.searchParams.set('generation', generation);
    if (settings.userProject !== undefined) url.searchParams.set('userProject', settings.userProject);
    try {
      const response = await this.fetcher(url.href, {
        method: 'GET',
        ...(headers === undefined ? { headers: gcsRequestHeaders(settings) } : { headers }),
        ...(signal === undefined ? {} : { signal }),
      });
      throwIfAborted(signal);
      return response;
    } catch (error) {
      throwIfAborted(signal);
      throw new ConfigurationError(`Could not read public GCS object ${gcsObjectUri(settings.bucket, objectName)}: ${errorMessage(error)}`, {
        cause: error,
      });
    }
  }

  private storageForConfiguration(configuration: JsonObject, settings: GcsFileConfiguration): Storage {
    let storage = this.storagesByConfiguration.get(configuration);
    if (storage !== undefined) return storage;
    const storageOptions = createGcsStorageOptions(settings);
    storage = this.storageFactory(storageOptions);
    this.storagesByConfiguration.set(configuration, storage);
    return storage;
  }

  private trackStream(stream: Readable, signal?: AbortSignal): Readable {
    this.activeStreams.add(stream);
    const abort = (): void => {
      const reason = signal?.reason;
      stream.destroy(reason instanceof Error ? reason : new Error('GCS file read aborted'));
    };
    const cleanup = (): void => {
      this.activeStreams.delete(stream);
      signal?.removeEventListener('abort', abort);
    };
    stream.once('close', cleanup);
    stream.once('end', cleanup);
    if (signal !== undefined) {
      if (signal.aborted) abort();
      else signal.addEventListener('abort', abort, { once: true });
    }
    return stream;
  }
}

export class GcsFileSource extends FileBasedSource {
  readonly gcsReader: GcsFileStreamReader;

  constructor(options: GcsFileSourceOptions = {}) {
    const parsers = options.parsers === undefined ? [] : [...options.parsers];
    const formats = [...DEFAULT_FORMATS, ...parsers.map((parser) => parser.format)];
    const reader = new GcsFileStreamReader(options);
    super({
      reader,
      parsers,
      specification: createGcsFileBasedSpecification(formats),
    });
    this.gcsReader = reader;
  }

  close(): void {
    this.gcsReader.close();
  }
}

export function parseGcsConfiguration(
  configuration: JsonObject,
  label = 'GCS file source configuration',
): GcsFileConfiguration {
  const bucket = requiredString(configuration, 'bucket', label);
  if (bucket.length < 3 || bucket.length > 63 || !/^[a-z0-9][a-z0-9._-]*[a-z0-9]$/u.test(bucket)
    || bucket.includes('..') || bucket.includes('.-') || bucket.includes('-.')
    || /^\d{1,3}(?:\.\d{1,3}){3}$/u.test(bucket)) {
    throw new ConfigurationError('bucket must be a valid Google Cloud Storage bucket name');
  }
  const prefix = optionalString(configuration.prefix) ?? '';
  const projectIdValue = optionalString(configuration.project_id);
  const projectId = projectIdValue?.trim();
  if (projectIdValue !== undefined && projectId === '') {
    throw new ConfigurationError('project_id must be a non-empty string');
  }
  const userProjectValue = optionalString(configuration.user_project);
  const userProject = userProjectValue?.trim();
  if (userProjectValue !== undefined && userProject === '') {
    throw new ConfigurationError('user_project must be a non-empty string');
  }
  const userAgent = optionalString(configuration.user_agent);
  if (userAgent !== undefined && (userAgent.trim().length === 0 || /[\r\n]/u.test(userAgent))) {
    throw new ConfigurationError('user_agent must be a non-empty single-line value');
  }

  const rawAuthentication = configuration.authentication === undefined
    ? { type: 'default' }
    : asJsonObject(configuration.authentication, 'authentication');
  const authenticationType = stringOption(rawAuthentication.type, 'default', 'authentication.type');
  if (authenticationType !== 'default' && authenticationType !== 'anonymous'
    && authenticationType !== 'service_account') {
    throw new ConfigurationError('authentication.type must be default, anonymous, or service_account');
  }
  let credentials: GcsServiceAccountCredentials | undefined;
  if (authenticationType === 'service_account') {
    credentials = parseServiceAccountCredentials(rawAuthentication.service_account_json);
  } else if (rawAuthentication.service_account_json !== undefined) {
    throw new ConfigurationError('authentication.service_account_json requires authentication.type service_account');
  }
  const credentialProjectId = optionalString(credentials?.project_id)?.trim();
  return {
    bucket,
    prefix,
    ...(projectId === undefined ? {} : { projectId }),
    ...(userProject === undefined ? {} : { userProject }),
    ...(userAgent === undefined ? {} : { userAgent }),
    authenticationType,
    ...(credentials === undefined ? {} : { credentials }),
    ...(projectId === undefined && credentialProjectId !== undefined ? { projectId: credentialProjectId } : {}),
  };
}

function parseServiceAccountCredentials(value: unknown): GcsServiceAccountCredentials {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError('authentication.service_account_json is required for service_account authentication');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConfigurationError('authentication.service_account_json must contain valid JSON', { cause: error });
  }
  if (!isObject(parsed) || parsed.type !== 'service_account'
    || typeof parsed.client_email !== 'string' || parsed.client_email.trim().length === 0
    || typeof parsed.private_key !== 'string' || parsed.private_key.trim().length === 0) {
    throw new ConfigurationError('authentication.service_account_json must be a service-account key with client_email and private_key');
  }
  const projectId = optionalString(parsed.project_id);
  return {
    type: 'service_account',
    client_email: parsed.client_email,
    private_key: parsed.private_key,
    ...(projectId === undefined ? {} : { project_id: projectId }),
  };
}

export function gcsBucketOptions(settings: GcsFileConfiguration): { userProject?: string } {
  return settings.userProject === undefined ? {} : { userProject: settings.userProject };
}

export function createGcsStorageOptions(
  settings: GcsFileConfiguration,
  scope = GCS_READ_SCOPE,
): StorageOptions {
  const authClient = settings.credentials === undefined
    ? undefined
    : new GoogleAuth({ credentials: settings.credentials, scopes: [scope] });
  return {
    ...(settings.projectId === undefined ? {} : { projectId: settings.projectId }),
    ...(settings.userAgent === undefined ? {} : { userAgent: settings.userAgent }),
    ...(authClient === undefined ? {} : { authClient }),
  };
}

function gcsRequestHeaders(settings: GcsFileConfiguration): Headers {
  const headers = new Headers();
  if (settings.userAgent !== undefined) headers.set('user-agent', settings.userAgent);
  return headers;
}

function gcsObjectUri(bucket: string, objectName: string): string {
  const encodedName = objectName.split('/').map((part) => encodeURIComponent(part)).join('/');
  return `gs://${bucket}/${encodedName}`;
}

function gcsFileGeneration(file: FileBasedFile): string | undefined {
  const generation = (file as GcsFileBasedFile).generation;
  if (generation !== undefined && !/^[1-9][0-9]*$/u.test(generation)) {
    throw new ConfigurationError(`GCS object ${file.uri} has an invalid generation`);
  }
  return generation;
}

function gcsGenerationOptions(generation: string | undefined): { generation: string } | undefined {
  if (generation === undefined) return undefined;
  if (!Number.isSafeInteger(Number(generation))) return undefined;
  return { generation };
}

function verifyGcsGeneration(stream: Readable, file: FileBasedFile, generation?: string): Readable {
  if (generation === undefined || Number.isSafeInteger(Number(generation))) return stream;
  // The SDK converts generations to numbers. Verify the response header for larger values.
  let received: string | null = null;
  stream.once('response', (response: { headers?: { get?: (name: string) => string | null } }) => {
    received = response.headers?.get?.('x-goog-generation') ?? null;
  });
  return Readable.from((async function* () {
    for await (const chunk of stream) {
      if (received !== generation) {
        throw new ConfigurationError(`GCS object ${file.uri} changed during the sync; retry with a fresh listing`);
      }
      yield chunk as Uint8Array;
    }
    if (received !== generation) {
      throw new ConfigurationError(`GCS object ${file.uri} changed during the sync; retry with a fresh listing`);
    }
  })(), { objectMode: false });
}

function parseGcsObjectUri(uri: string, expectedBucket: string): string {
  let parsed: URL;
  try {
    parsed = new URL(uri);
  } catch (error) {
    throw new ConfigurationError('GCS file URI is invalid', { cause: error });
  }
  if (parsed.protocol !== 'gs:' || parsed.hostname !== expectedBucket || parsed.username.length > 0
    || parsed.password.length > 0 || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new ConfigurationError(`GCS file URI must reference bucket ${expectedBucket}`);
  }
  const encodedName = parsed.pathname.slice(1);
  if (encodedName.length === 0) throw new ConfigurationError('GCS file URI must include an object name');
  try {
    return encodedName.split('/').map((part) => decodeURIComponent(part)).join('/');
  } catch (error) {
    throw new ConfigurationError('GCS file URI contains invalid path encoding', { cause: error });
  }
}

function parseGcsUpdatedAt(value: string | undefined): { value: string; reliable: boolean } {
  if (value === undefined) return { value: new Date(0).toISOString(), reliable: false };
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) {
    throw new ConfigurationError('GCS returned an invalid object update timestamp');
  }
  return { value: new Date(timestamp).toISOString(), reliable: true };
}

function parseGcsSize(value: string | number | undefined, objectName: string): number | undefined {
  if (value === undefined) return undefined;
  const size = typeof value === 'number' ? value : Number(value);
  if (!Number.isSafeInteger(size) || size < 0) {
    throw new ConfigurationError(`GCS object ${objectName} returned an invalid size`);
  }
  return size;
}

function validateGcsGlob(pattern: string): void {
  if (pattern.startsWith('/') || pattern.split(/[\\/]/u).some((part) => part === '..')
    || pattern.includes('\0')) {
    throw new ConfigurationError(`GCS object glob must be a relative path: ${pattern}`);
  }
}

function validateByteRange(startByte: number, endByte: number, sizeBytes: number): void {
  if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
    || startByte < 0 || endByte < startByte || endByte > sizeBytes) {
    throw new ConfigurationError(`GCS byte range [${startByte}, ${endByte}) is invalid for a ${sizeBytes}-byte object`);
  }
}

function assertGcsContentRange(
  value: string | null,
  startByte: number,
  endByte: number,
  sizeBytes: number,
  uri: string,
): void {
  const match = value === null ? null : /^bytes (\d+)-(\d+)\/(\d+)$/iu.exec(value);
  if (match === null || Number(match[1]) !== startByte || Number(match[2]) !== endByte - 1
    || Number(match[3]) !== sizeBytes) {
    throw new ConfigurationError(`GCS object ${uri} returned an invalid Content-Range header`);
  }
}

async function collectGcsByteChunks(
  source: AsyncIterable<Uint8Array>,
  signal: AbortSignal | undefined,
  maxBytes: number,
): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  let byteLength = 0;
  for await (const chunk of source) {
    throwIfAborted(signal);
    byteLength += chunk.byteLength;
    if (byteLength > maxBytes) {
      throw new ConfigurationError('GCS returned more data than the requested byte range');
    }
    chunks.push(chunk);
  }
  if (byteLength !== maxBytes) {
    throw new ConfigurationError(`GCS returned an incomplete byte range of ${byteLength} bytes; expected ${maxBytes}`);
  }
  return Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)), byteLength);
}

async function collectGcsRangeStream(
  source: Readable,
  expectedBytes: number,
  signal: AbortSignal | undefined,
  uri: string,
): Promise<Uint8Array | undefined> {
  const chunks: Uint8Array[] = [];
  let byteLength = 0;
  for await (const chunk of source) {
    throwIfAborted(signal);
    const bytes = chunk as Uint8Array;
    byteLength += bytes.byteLength;
    if (byteLength > expectedBytes) {
      source.destroy();
      return undefined;
    }
    chunks.push(bytes);
  }
  if (byteLength !== expectedBytes) {
    throw new ConfigurationError(`GCS object ${uri} returned an incomplete byte range`);
  }
  return Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)), byteLength);
}

async function cancelResponseBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

async function* emptyBytes(): AsyncGenerator<Uint8Array> {}

function requiredString(value: JsonObject, key: string, name: string): string {
  const result = value[key];
  if (typeof result !== 'string' || result.trim().length === 0) {
    throw new ConfigurationError(`${name}.${key} must be a non-empty string`);
  }
  return result;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError('Expected a string value');
  return value;
}

function stringOption(value: unknown, fallback: string, name: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string' || value.length === 0) throw new ConfigurationError(`${name} must be a non-empty string`);
  return value;
}

function stringArray(value: unknown, name: string): string[] {
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(`${name} must be an array of strings`);
  }
  return value as string[];
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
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

