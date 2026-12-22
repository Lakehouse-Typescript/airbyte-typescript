import {
  GetObjectCommand,
  ListObjectsV2Command,
  S3Client,
} from '@aws-sdk/client-s3';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import { AssumeRoleCommand, STSClient } from '@aws-sdk/client-sts';
import type { STSClientConfig } from '@aws-sdk/client-sts';
import { XMLParser, XMLValidator } from 'fast-xml-parser';
import { posix } from 'node:path';
import { Readable } from 'node:stream';
import { ConfigurationError, SyncError } from '../core/errors.js';
import type { JsonObject } from '../protocol/types.js';
import type { ConnectorSpecification } from '../protocol/types.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import {
  createFileBasedSpecification,
  FileBasedSource,
} from './file-based.js';
import { remoteHttpStatusError, remoteOperationError } from './remote-http-errors.js';
import { readErrorResponseBody } from './error-response.js';
import type {
  FileBasedFile,
  FileBasedParser,
  FileBasedStreamReader,
} from './file-based.js';

const DEFAULT_FORMATS = ['csv', 'jsonl', 'json', 'avro', 'excel', 'excel_binary', 'fwf', 'feather', 'yaml', 'parquet'];
const S3_URI_PROTOCOL = 's3:';

export interface S3FileStreamReaderOptions {
  fetcher?: typeof fetch;
  clientFactory?: (options: S3ClientConfig) => S3Client;
  stsClientFactory?: (options: STSClientConfig) => STSClient;
}

export interface S3FileSourceOptions extends S3FileStreamReaderOptions {
  parsers?: Iterable<FileBasedParser>;
}

export interface S3FileConfiguration {
  bucket: string;
  prefix: string;
  region: string;
  sdkRegion?: string;
  endpoint?: string;
  forcePathStyle: boolean;
  authenticationType: 'default' | 'anonymous' | 'access_key' | 'assume_role';
  accessKeyId?: string;
  secretAccessKey?: string;
  sessionToken?: string;
  roleArn?: string;
  externalId?: string;
  profile?: string;
  userAgent?: string;
}

export function createS3FileBasedSpecification(
  formats: string[] = DEFAULT_FORMATS,
): ConnectorSpecification {
  return createFileBasedSpecification({
    bucket: {
      type: 'string',
      minLength: 3,
      maxLength: 63,
      description: 'S3 bucket that contains the source objects.',
    },
    prefix: {
      type: 'string',
      default: '',
      description: 'Object key prefix to list before applying each stream glob.',
    },
    region: {
      type: 'string',
      minLength: 1,
      description: 'AWS Region for the bucket. The AWS SDK configuration region is used when omitted.',
    },
    endpoint: {
      type: 'string',
      format: 'uri',
      description: 'Optional endpoint for an S3-compatible object store.',
    },
    force_path_style: {
      type: 'boolean',
      description: 'Address the bucket in the URL path for S3-compatible endpoints.',
    },
    profile: {
      type: 'string',
      minLength: 1,
      description: 'AWS shared configuration profile used by the default credential chain.',
    },
    authentication: {
      type: 'object',
      default: { type: 'default' },
      required: ['type'],
      additionalProperties: false,
      properties: {
        type: {
          type: 'string',
          enum: ['default', 'anonymous', 'access_key', 'assume_role'],
          default: 'default',
        },
        access_key_id: { type: 'string', minLength: 1, airbyte_secret: true },
        secret_access_key: { type: 'string', minLength: 1, airbyte_secret: true },
        session_token: { type: 'string', minLength: 1, airbyte_secret: true },
        role_arn: { type: 'string', minLength: 1 },
        external_id: { type: 'string', minLength: 1, airbyte_secret: true },
      },
    },
  }, ['bucket'], formats, { supportsUrls: false });
}

export class S3FileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = false;
  private readonly fetcher: typeof fetch;
  private readonly clientFactory: (options: S3ClientConfig) => S3Client;
  private readonly stsClientFactory: (options: STSClientConfig) => STSClient;
  private clientsByConfiguration = new WeakMap<JsonObject, S3Client>();
  private roleCredentialsByConfiguration = new WeakMap<JsonObject, S3CredentialProvider>();
  private readonly clients = new Set<S3Client>();
  private readonly stsClients = new Set<STSClient>();
  private readonly xmlParser = new XMLParser({
    ignoreAttributes: true,
    parseTagValue: false,
    trimValues: true,
  });

  constructor(options: S3FileStreamReaderOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
    this.clientFactory = options.clientFactory ?? ((clientOptions) => new S3Client(clientOptions));
    this.stsClientFactory = options.stsClientFactory ?? ((clientOptions) => new STSClient(clientOptions));
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    if (streamConfig.urls !== undefined) {
      throw new ConfigurationError('S3 file streams use globs rather than URLs');
    }
    const settings = parseS3Configuration(configuration);
    const patterns = stringArray(streamConfig.globs, 'stream globs');
    if (patterns.length === 0 || patterns.some((pattern) => pattern.trim().length === 0)) {
      throw new ConfigurationError('S3 file streams must include at least one non-empty glob pattern');
    }
    for (const pattern of patterns) validateS3Glob(pattern);

    let continuationToken: string | undefined;
    const seenContinuationTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      let listed: S3ListedObject[];
      let nextContinuationToken: string | undefined;
      try {
        if (settings.authenticationType === 'anonymous') {
          const page = await this.listAnonymously(settings, continuationToken, signal);
          listed = page.objects;
          nextContinuationToken = page.nextContinuationToken;
        } else {
          const page = await this.listWithClient(
            configuration,
            settings,
            continuationToken,
            signal,
          );
          listed = page.objects;
          nextContinuationToken = page.nextContinuationToken;
        }
      } catch (error) {
        throwIfAborted(signal);
        if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
        throw remoteOperationError(
          error,
          `Could not list S3 objects in bucket ${settings.bucket}: ${errorMessage(error)}`,
        );
      }

      for (const object of listed) {
        throwIfAborted(signal);
        if (object.key === undefined || !object.key.startsWith(settings.prefix)) continue;
        const relativePath = object.key.slice(settings.prefix.length);
        if (relativePath.length === 0 || relativePath.endsWith('/')) continue;
        if (!patterns.some((pattern) => posix.matchesGlob(relativePath, pattern))) continue;

        const modifiedAt = parseS3LastModified(object.lastModified);
        yield {
          uri: s3ObjectUri(settings.bucket, object.key),
          relativePath,
          name: relativePath.split('/').at(-1) ?? relativePath,
          modifiedAt: modifiedAt.value,
          modifiedAtReliable: modifiedAt.reliable,
          ...(object.sizeBytes === undefined ? {} : { sizeBytes: object.sizeBytes }),
          ...(object.etag === undefined ? {} : { version: object.etag }),
        };
      }

      if (nextContinuationToken !== undefined) {
        if (seenContinuationTokens.has(nextContinuationToken)) {
          throw new ConfigurationError('S3 returned a repeated ListObjectsV2 continuation token');
        }
        seenContinuationTokens.add(nextContinuationToken);
      }
      continuationToken = nextContinuationToken;
    } while (continuationToken !== undefined);
  }

  async openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    throwIfAborted(signal);
    const settings = parseS3Configuration(configuration);
    const key = parseS3ObjectUri(file.uri, settings.bucket);
    try {
      if (settings.authenticationType === 'anonymous') {
        const headers = s3RequestHeaders(settings);
        if (file.version !== undefined) headers.set('if-match', file.version);
        const response = await this.fetcher(s3RequestUrl(settings, key).href, {
          method: 'GET',
          headers,
          redirect: 'follow',
          ...(signal === undefined ? {} : { signal }),
        });
        if (response.status === 412 || response.ok && s3VersionChanged(file, response.headers.get('etag'))) {
          await cancelResponseBody(response);
          throw s3FileChanged(file);
        }
        if (!response.ok) {
          await cancelResponseBody(response);
          throw remoteHttpStatusError(response.status, `S3 object ${file.uri} returned HTTP ${response.status}`);
        }
        return response.body ?? emptyBytes();
      }

      const client = this.getClient(configuration, settings);
      const result = await client.send(
        new GetObjectCommand({ Bucket: settings.bucket, Key: key, ...(file.version === undefined ? {} : { IfMatch: file.version }) }),
        signal === undefined ? {} : { abortSignal: signal },
      );
      if (s3VersionChanged(file, result.ETag)) {
        await cancelS3Body(result.Body);
        throw s3FileChanged(file);
      }
      return result.Body === undefined
        ? emptyBytes()
        : result.Body as AsyncIterable<Uint8Array>;
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      if (isS3PreconditionFailed(error)) throw s3FileChanged(file);
      throw remoteOperationError(error, `Could not open S3 object ${file.uri}: ${errorMessage(error)}`);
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
    const settings = parseS3Configuration(configuration);
    const key = parseS3ObjectUri(file.uri, settings.bucket);
    const range = `bytes=${startByte}-${endByte - 1}`;
    try {
      if (settings.authenticationType === 'anonymous') {
        const headers = s3RequestHeaders(settings);
        headers.set('range', range);
        if (file.version !== undefined) headers.set('if-match', file.version);
        const response = await this.fetcher(s3RequestUrl(settings, key).href, {
          method: 'GET',
          headers,
          redirect: 'follow',
          ...(signal === undefined ? {} : { signal }),
        });
        if (response.status === 412 || response.ok && s3VersionChanged(file, response.headers.get('etag'))) {
          await cancelResponseBody(response);
          throw s3FileChanged(file);
        }
        if (response.status === 200) {
          await cancelResponseBody(response);
          return undefined;
        }
        if (response.status !== 206) {
          await cancelResponseBody(response);
          throw remoteHttpStatusError(
            response.status,
            `S3 object ${file.uri} returned HTTP ${response.status} for a byte range`,
          );
        }
        try {
          assertS3ContentRange(response.headers.get('content-range'), startByte, endByte, file.sizeBytes, file.uri);
        } catch (error) {
          await cancelResponseBody(response);
          throw error;
        }
        return collectByteChunks(response.body ?? emptyBytes(), signal, endByte - startByte);
      }

      const result = await this.getClient(configuration, settings).send(
        new GetObjectCommand({ Bucket: settings.bucket, Key: key, Range: range, ...(file.version === undefined ? {} : { IfMatch: file.version }) }),
        signal === undefined ? {} : { abortSignal: signal },
      );
      if (s3VersionChanged(file, result.ETag)) {
        await cancelS3Body(result.Body);
        throw s3FileChanged(file);
      }
      if (result.$metadata.httpStatusCode === 200) {
        await cancelS3Body(result.Body);
        return undefined;
      }
      if (result.$metadata.httpStatusCode !== 206) {
        await cancelS3Body(result.Body);
        throw remoteHttpStatusError(
          result.$metadata.httpStatusCode ?? 0,
          `S3 object ${file.uri} returned HTTP ${String(result.$metadata.httpStatusCode)} for a byte range`,
        );
      }
      try {
        assertS3ContentRange(result.ContentRange ?? null, startByte, endByte, file.sizeBytes, file.uri);
      } catch (error) {
        await cancelS3Body(result.Body);
        throw error;
      }
      return result.Body === undefined
        ? collectByteChunks(emptyBytes(), signal, endByte - startByte)
        : collectByteChunks(result.Body as AsyncIterable<Uint8Array>, signal, endByte - startByte);
    } catch (error) {
      throwIfAborted(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      if (isS3PreconditionFailed(error)) throw s3FileChanged(file);
      throw remoteOperationError(error, `Could not read a byte range from S3 object ${file.uri}: ${errorMessage(error)}`);
    }
  }

  close(): void {
    for (const client of this.clients) client.destroy();
    this.clients.clear();
    for (const client of this.stsClients) client.destroy();
    this.stsClients.clear();
    this.clientsByConfiguration = new WeakMap();
    this.roleCredentialsByConfiguration = new WeakMap();
  }

  private async listWithClient(
    configuration: JsonObject,
    settings: S3FileConfiguration,
    continuationToken: string | undefined,
    signal?: AbortSignal,
  ): Promise<S3ListPage> {
    const result = await this.getClient(configuration, settings).send(
      new ListObjectsV2Command({
        Bucket: settings.bucket,
        Prefix: settings.prefix,
        EncodingType: 'url',
        ...(continuationToken === undefined ? {} : { ContinuationToken: continuationToken }),
      }),
      signal === undefined ? {} : { abortSignal: signal },
    );
    if (result.IsTruncated === true && result.NextContinuationToken === undefined) {
      throw new ConfigurationError('S3 returned a truncated listing without a continuation token');
    }
    return {
      objects: (result.Contents ?? []).flatMap((object) => {
        if (object.Key === undefined) return [];
        const key = decodeS3Key(object.Key);
        return [{
          key,
          ...(object.LastModified === undefined ? {} : { lastModified: object.LastModified.toISOString() }),
          ...(object.ETag === undefined ? {} : { etag: object.ETag }),
          ...(object.Size === undefined ? {} : { sizeBytes: object.Size }),
        }];
      }),
      ...(result.IsTruncated === true && result.NextContinuationToken !== undefined
        ? { nextContinuationToken: result.NextContinuationToken }
        : {}),
    };
  }

  private async listAnonymously(
    settings: S3FileConfiguration,
    continuationToken: string | undefined,
    signal?: AbortSignal,
  ): Promise<S3ListPage> {
    const url = s3RequestUrl(settings);
    url.searchParams.set('list-type', '2');
    url.searchParams.set('encoding-type', 'url');
    url.searchParams.set('max-keys', '1000');
    url.searchParams.set('prefix', settings.prefix);
    if (continuationToken !== undefined) url.searchParams.set('continuation-token', continuationToken);

    const response = await this.fetcher(url.href, {
      method: 'GET',
      headers: s3RequestHeaders(settings),
      redirect: 'follow',
      ...(signal === undefined ? {} : { signal }),
    });
    const xml = response.ok
      ? await limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES).text()
      : await readErrorResponseBody(response);
    throwIfAborted(signal);
    if (!response.ok) {
      throw remoteHttpStatusError(response.status, `S3 object listing returned HTTP ${response.status}: ${s3XmlError(xml)}`);
    }
    if (XMLValidator.validate(xml) !== true) {
      throw new ConfigurationError('S3 returned an invalid ListObjectsV2 XML response');
    }
    const parsed: unknown = this.xmlParser.parse(xml);
    if (!isObject(parsed) || !isObject(parsed.ListBucketResult)) {
      throw new ConfigurationError('S3 returned an invalid ListObjectsV2 response');
    }
    const result = parsed.ListBucketResult;
    const objects = arrayValue(result.Contents).flatMap((raw) => {
      if (!isObject(raw) || typeof raw.Key !== 'string') return [];
      const key = decodeS3Key(raw.Key);
      const lastModified = optionalString(raw.LastModified);
      const etag = optionalString(raw.ETag);
      const sizeBytes = parseS3Size(raw.Size);
      return [{
        key,
        ...(lastModified === undefined ? {} : { lastModified }),
        ...(etag === undefined ? {} : { etag }),
        ...(sizeBytes === undefined ? {} : { sizeBytes }),
      }];
    });
    const isTruncated = result.IsTruncated === 'true' || result.IsTruncated === true;
    const nextContinuationToken = optionalString(result.NextContinuationToken);
    if (isTruncated && nextContinuationToken === undefined) {
      throw new ConfigurationError('S3 returned a truncated listing without a continuation token');
    }
    return {
      objects,
      ...(isTruncated && nextContinuationToken !== undefined ? { nextContinuationToken } : {}),
    };
  }

  private getClient(configuration: JsonObject, settings: S3FileConfiguration): S3Client {
    let client = this.clientsByConfiguration.get(configuration);
    if (client !== undefined) return client;
    const credentials = settings.authenticationType === 'assume_role'
      ? this.getRoleCredentialProvider(configuration, settings)
      : undefined;
    client = this.clientFactory(createS3ClientOptions(settings, credentials));
    this.clientsByConfiguration.set(configuration, client);
    this.clients.add(client);
    return client;
  }

  private getRoleCredentialProvider(
    configuration: JsonObject,
    settings: S3FileConfiguration,
  ): S3CredentialProvider {
    const existing = this.roleCredentialsByConfiguration.get(configuration);
    if (existing !== undefined) return existing;
    const roleArn = settings.roleArn;
    if (roleArn === undefined) throw new ConfigurationError('IAM role authentication requires role_arn');
    const stsClient = this.stsClientFactory({ region: settings.sdkRegion ?? settings.region });
    this.stsClients.add(stsClient);
    const externalId = settings.externalId ?? process.env.AWS_ASSUME_ROLE_EXTERNAL_ID?.trim();
    let cachedCredentials: S3CredentialIdentity | undefined;
    let refresh: Promise<S3CredentialIdentity> | undefined;
    const provider: S3CredentialProvider = async () => {
      if (cachedCredentials?.expiration !== undefined
        && cachedCredentials.expiration.getTime() > Date.now() + 60_000) {
        return cachedCredentials;
      }
      if (refresh !== undefined) return refresh;
      refresh = (async () => {
        const response = await stsClient.send(new AssumeRoleCommand({
          RoleArn: roleArn,
          RoleSessionName: 'airbyte-source-s3',
          ...(externalId === undefined || externalId.length === 0 ? {} : { ExternalId: externalId }),
        }));
        const credentials = response.Credentials;
        if (credentials?.AccessKeyId === undefined || credentials.SecretAccessKey === undefined
          || credentials.SessionToken === undefined || credentials.Expiration === undefined) {
          throw new ConfigurationError('AWS STS returned incomplete credentials for the configured IAM role');
        }
        return {
          accessKeyId: credentials.AccessKeyId,
          secretAccessKey: credentials.SecretAccessKey,
          sessionToken: credentials.SessionToken,
          expiration: credentials.Expiration,
        };
      })();
      try {
        cachedCredentials = await refresh;
        return cachedCredentials;
      } finally {
        refresh = undefined;
      }
    };
    this.roleCredentialsByConfiguration.set(configuration, provider);
    return provider;
  }
}

interface S3CredentialIdentity {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
  expiration: Date;
}

type S3CredentialProvider = () => Promise<S3CredentialIdentity>;

export class S3FileSource extends FileBasedSource {
  readonly s3Reader: S3FileStreamReader;

  constructor(options: S3FileSourceOptions = {}) {
    const parsers = options.parsers === undefined ? [] : [...options.parsers];
    const formats = [...DEFAULT_FORMATS, ...parsers.map((parser) => parser.format)];
    const reader = new S3FileStreamReader(options);
    super({
      reader,
      parsers,
      specification: createS3FileBasedSpecification(formats),
    });
    this.s3Reader = reader;
  }

  close(): void {
    this.s3Reader.close();
  }
}

interface S3ListedObject {
  key?: string;
  lastModified?: string;
  etag?: string;
  sizeBytes?: number;
}

interface S3ListPage {
  objects: S3ListedObject[];
  nextContinuationToken?: string;
}

export function parseS3Configuration(configuration: JsonObject): S3FileConfiguration {
  const bucket = requiredString(configuration, 'bucket', 'S3 configuration');
  if (bucket.length < 3 || bucket.length > 63
    || !/^[a-z0-9][a-z0-9.-]*[a-z0-9]$/u.test(bucket)
    || bucket.includes('..') || /^\d{1,3}(?:\.\d{1,3}){3}$/u.test(bucket)) {
    throw new ConfigurationError('bucket must be a valid S3 bucket name');
  }
  const configuredRegionValue = optionalString(configuration.region);
  const configuredRegion = configuredRegionValue?.trim();
  if (configuredRegionValue !== undefined && configuredRegion === '') {
    throw new ConfigurationError('S3 region must be a non-empty string');
  }
  const environmentRegion = process.env.AWS_REGION?.trim() || process.env.AWS_DEFAULT_REGION?.trim();
  const sdkRegion = configuredRegion ?? environmentRegion;
  const region = sdkRegion ?? 'us-east-1';
  const prefix = optionalString(configuration.prefix) ?? '';
  const endpoint = optionalString(configuration.endpoint);
  if (endpoint !== undefined) validateS3Endpoint(endpoint, configuration);
  const forcePathStyle = booleanOption(
    configuration.force_path_style,
    endpoint !== undefined || bucket.includes('.'),
    'force_path_style',
  );
  const profileValue = optionalString(configuration.profile);
  const profile = profileValue?.trim();
  if (profileValue !== undefined && profile === '') {
    throw new ConfigurationError('profile must be a non-empty string');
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
    && authenticationType !== 'access_key' && authenticationType !== 'assume_role') {
    throw new ConfigurationError('authentication.type must be default, anonymous, access_key, or assume_role');
  }
  const accessKeyId = optionalString(rawAuthentication.access_key_id);
  const secretAccessKey = optionalString(rawAuthentication.secret_access_key);
  const sessionToken = optionalString(rawAuthentication.session_token);
  const roleArn = optionalString(rawAuthentication.role_arn);
  const externalId = optionalString(rawAuthentication.external_id);
  if (authenticationType === 'access_key') {
    if (accessKeyId === undefined || accessKeyId.trim().length === 0
      || secretAccessKey === undefined || secretAccessKey.trim().length === 0) {
      throw new ConfigurationError('access_key authentication requires access_key_id and secret_access_key');
    }
  } else if (accessKeyId !== undefined || secretAccessKey !== undefined || sessionToken !== undefined) {
    throw new ConfigurationError('S3 credentials require authentication.type access_key');
  }
  if (sessionToken !== undefined && authenticationType !== 'access_key') {
    throw new ConfigurationError('session_token requires authentication.type access_key');
  }
  if (sessionToken !== undefined && sessionToken.trim().length === 0) {
    throw new ConfigurationError('session_token must be a non-empty string');
  }
  if (authenticationType === 'assume_role') {
    if (roleArn === undefined || roleArn.trim().length === 0) {
      throw new ConfigurationError('assume_role authentication requires role_arn');
    }
  } else if (roleArn !== undefined || externalId !== undefined) {
    throw new ConfigurationError('role_arn and external_id require authentication.type assume_role');
  }
  if (externalId !== undefined && externalId.trim().length === 0) {
    throw new ConfigurationError('external_id must be a non-empty string');
  }
  if (profile !== undefined && authenticationType !== 'default') {
    throw new ConfigurationError('profile is available with authentication.type default');
  }

  return {
    bucket,
    prefix,
    region,
    ...(sdkRegion === undefined ? {} : { sdkRegion }),
    ...(endpoint === undefined ? {} : { endpoint }),
    forcePathStyle,
    authenticationType,
    ...(accessKeyId === undefined ? {} : { accessKeyId }),
    ...(secretAccessKey === undefined ? {} : { secretAccessKey }),
    ...(sessionToken === undefined ? {} : { sessionToken }),
    ...(roleArn === undefined ? {} : { roleArn }),
    ...(externalId === undefined ? {} : { externalId }),
    ...(profile === undefined ? {} : { profile }),
    ...(userAgent === undefined ? {} : { userAgent }),
  };
}

export function createS3ClientOptions(
  settings: S3FileConfiguration,
  roleCredentialProvider?: S3CredentialProvider,
): S3ClientConfig {
  if (settings.authenticationType === 'assume_role' && roleCredentialProvider === undefined) {
    throw new ConfigurationError('IAM role credentials must be resolved by an S3 reader');
  }
  return {
    ...(settings.sdkRegion === undefined ? {} : { region: settings.sdkRegion }),
    forcePathStyle: settings.forcePathStyle,
    ...(settings.endpoint === undefined ? {} : { endpoint: settings.endpoint }),
    ...(settings.profile === undefined ? {} : { profile: settings.profile }),
    ...(settings.userAgent === undefined ? {} : { customUserAgent: settings.userAgent }),
    ...(settings.authenticationType === 'access_key'
      ? {
          credentials: {
            accessKeyId: settings.accessKeyId!,
            secretAccessKey: settings.secretAccessKey!,
            ...(settings.sessionToken === undefined ? {} : { sessionToken: settings.sessionToken }),
          },
        }
      : {}),
    ...(settings.authenticationType === 'assume_role' && roleCredentialProvider !== undefined
      ? { credentials: roleCredentialProvider }
      : {}),
  };
}

function s3RequestUrl(settings: S3FileConfiguration, key?: string): URL {
  const endpoint = settings.endpoint === undefined
    ? new URL(`https://s3.${settings.region}.amazonaws.com`)
    : new URL(settings.endpoint);
  if (settings.forcePathStyle) {
    endpoint.pathname = `${endpoint.pathname.replace(/\/+$/u, '')}/${encodeURIComponent(settings.bucket)}`;
  } else {
    endpoint.hostname = `${settings.bucket}.${endpoint.hostname}`;
  }
  if (key !== undefined) {
    const encodedKey = key.split('/').map(encodeURIComponent).join('/');
    endpoint.pathname = `${endpoint.pathname.replace(/\/+$/u, '')}/${encodedKey}`;
  }
  return endpoint;
}

function s3ObjectUri(bucket: string, key: string): string {
  return `${S3_URI_PROTOCOL}//${bucket}/${key.split('/').map(encodeURIComponent).join('/')}`;
}

function parseS3ObjectUri(uri: string, expectedBucket: string): string {
  let parsed: URL;
  try {
    parsed = new URL(uri);
  } catch (error) {
    throw new ConfigurationError('S3 object URI is invalid', { cause: error });
  }
  if (parsed.protocol !== S3_URI_PROTOCOL || parsed.hostname !== expectedBucket
    || parsed.username.length > 0 || parsed.password.length > 0
    || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new ConfigurationError(`S3 object URI must identify an object in bucket ${expectedBucket}`);
  }
  try {
    return decodeURIComponent(parsed.pathname.slice(1));
  } catch (error) {
    throw new ConfigurationError('S3 object URI contains invalid path encoding', { cause: error });
  }
}

function s3RequestHeaders(settings: S3FileConfiguration): Headers {
  const headers = new Headers();
  if (settings.userAgent !== undefined) headers.set('user-agent', settings.userAgent);
  return headers;
}

function validateS3Endpoint(endpoint: string, configuration: JsonObject): void {
  let parsed: URL;
  try {
    parsed = new URL(endpoint);
  } catch (error) {
    throw new ConfigurationError('S3 endpoint must be an absolute HTTP or HTTPS URL', { cause: error });
  }
  assertSecureApiUrl(parsed, configuration, 'S3 endpoint');
  if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:')
    || parsed.username.length > 0 || parsed.password.length > 0
    || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new ConfigurationError('S3 endpoint must use HTTP or HTTPS without credentials, query, or fragment');
  }
}

function validateS3Glob(pattern: string): void {
  if (pattern.startsWith('/') || pattern.split('/').some((part) => part === '..') || pattern.includes('\0')) {
    throw new ConfigurationError(`S3 file glob must be relative to the configured prefix: ${pattern}`);
  }
}

function validateByteRange(startByte: number, endByte: number, sizeBytes: number): void {
  if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
    || startByte < 0 || endByte < startByte || endByte > sizeBytes) {
    throw new ConfigurationError('File byte range is outside the known file size');
  }
}

function assertS3ContentRange(
  value: string | null,
  startByte: number,
  endByte: number,
  sizeBytes: number,
  uri: string,
): void {
  const match = value?.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/iu);
  if (match?.[1] === undefined || match[2] === undefined) {
    throw new ConfigurationError(`S3 object ${uri} returned an invalid Content-Range header`);
  }
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = match[3] === '*' ? undefined : Number(match[3]);
  if (start !== startByte || end !== endByte - 1
    || total !== undefined && (!Number.isSafeInteger(total) || total !== sizeBytes)) {
    throw new ConfigurationError(`S3 object ${uri} returned an unexpected Content-Range header`);
  }
}

async function collectByteChunks(
  chunks: AsyncIterable<Uint8Array>,
  signal?: AbortSignal,
  expectedLength?: number,
): Promise<Uint8Array> {
  const parts: Uint8Array[] = [];
  let length = 0;
  for await (const chunk of chunks) {
    throwIfAborted(signal);
    if (length + chunk.byteLength > Number.MAX_SAFE_INTEGER) {
      throw new ConfigurationError('File byte range is too large to represent in memory');
    }
    parts.push(chunk);
    length += chunk.byteLength;
  }
  if (expectedLength !== undefined && length !== expectedLength) {
    throw new ConfigurationError(`File byte range returned ${length} bytes; expected ${expectedLength}`);
  }
  const result = new Uint8Array(length);
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function s3VersionChanged(file: FileBasedFile, version: string | null | undefined): boolean {
  return file.version !== undefined && version !== undefined && version !== null && file.version !== version;
}

function s3FileChanged(file: FileBasedFile): ConfigurationError {
  return new ConfigurationError(`S3 object ${file.uri} changed during the sync; retry with a fresh listing`);
}

function isS3PreconditionFailed(error: unknown): boolean {
  return isObject(error) && isObject(error.$metadata) && error.$metadata.httpStatusCode === 412;
}

async function cancelS3Body(body: unknown): Promise<void> {
  if (body instanceof Readable) {
    body.destroy();
    return;
  }
  if (isObject(body) && typeof body.cancel === 'function') {
    await (body.cancel as () => Promise<void>)().catch(() => undefined);
  }
}

function parseS3LastModified(value: string | undefined): { value: string; reliable: boolean } {
  if (value === undefined) return { value: new Date(0).toISOString(), reliable: false };
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) throw new ConfigurationError('S3 returned an invalid LastModified timestamp');
  return { value: new Date(timestamp).toISOString(), reliable: true };
}

function parseS3Size(value: unknown): number | undefined {
  if (typeof value === 'number') {
    return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
  }
  if (typeof value !== 'string' || !/^\d+$/u.test(value)) return undefined;
  const size = Number(value);
  return Number.isSafeInteger(size) ? size : undefined;
}

function decodeS3Key(key: string): string {
  try {
    return decodeURIComponent(key);
  } catch (error) {
    throw new ConfigurationError('S3 returned an object key with invalid URL encoding', { cause: error });
  }
}

function s3XmlError(xml: string): string {
  if (XMLValidator.validate(xml) !== true) return 'the service returned an invalid error response';
  const value: unknown = new XMLParser({ ignoreAttributes: true, parseTagValue: false, trimValues: true }).parse(xml);
  if (!isObject(value) || !isObject(value.Error)) return 'the service rejected the request';
  const code = optionalString(value.Error.Code);
  const message = optionalString(value.Error.Message);
  return [code, message].filter((part) => part !== undefined).join(': ') || 'the service rejected the request';
}

function stringArray(value: unknown, name: string): string[] {
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(`${name} must be an array of strings`);
  }
  return value as string[];
}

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

function booleanOption(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`${name} must be a boolean`);
  return value;
}

function arrayValue(value: unknown): unknown[] {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value as JsonObject;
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

async function cancelResponseBody(response: Response): Promise<void> {
  if (response.body !== null) await response.body.cancel().catch(() => undefined);
}

async function* emptyBytes(): AsyncGenerator<Uint8Array> {
  return;
}
