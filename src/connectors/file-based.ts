import { createHash } from 'node:crypto';
import { createWriteStream, type Stats } from 'node:fs';
import { glob, mkdtemp, open, realpath, rm, stat } from 'node:fs/promises';
import { basename, isAbsolute, join, posix, relative, resolve, sep } from 'node:path';
import { tmpdir } from 'node:os';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { pathToFileURL } from 'node:url';
import { createGunzip } from 'node:zlib';
import type { DataType as FeatherType, Field as FeatherField, Schema as FeatherSchema } from 'arrow-typescript';
import { featherBatches } from './feather-reader.js';
import jsonTokenParser from 'stream-json/web/parser.js';
import pick from 'stream-json/web/filters/pick.js';
import streamArray from 'stream-json/web/streamers/stream-array.js';
import type { AsyncBuffer } from 'hyparquet';
import { parseAllDocuments } from 'yaml';
import type * as yauzl from 'yauzl';
import { compileFileUploaderPolicy, stageFileResponse } from './file-uploader.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { airbyteStreamState as stateForStream } from '../protocol/state.js';
export { airbyteStreamState as stateForStream } from '../protocol/state.js';
import { jsonNumberFidelityTransform, parseJsonWithNumberFidelity } from '../core/json.js';
import { ConfigurationError } from '../core/errors.js';
import { rethrowDriverError } from '../runtime/drivers.js';
import { remoteHttpStatusError, remoteOperationError } from './remote-http-errors.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteRecordMessageFileReference,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConnectorSpecification,
  ConfiguredAirbyteCatalog,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import { CsvRowParser } from './csv-file.js';

export {
  snapshotFileReader, type ObjectSnapshot, type SnapshotFile, type SnapshotSource, type SnapshotStorage,
} from './snapshot-reader.js';

export const FILE_CURSOR_FIELD = '_ab_source_file_last_modified';
export const FILE_URL_FIELD = '_ab_source_file_url';
const MAX_FILE_HISTORY = 10_000;
const DEFAULT_FILE_CHECKPOINT_INTERVAL = 100;
const DEFAULT_SCHEMA_SAMPLE_FILES = 5;
const DEFAULT_SCHEMA_SAMPLE_RECORDS = 100;
const HTTPS_REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const MAX_FILE_TRANSFER_SIZE_BYTES = 1_500_000_000;

const FILE_TRANSFER_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  properties: {
    folder: { type: 'string' },
    file_name: { type: 'string' },
    source_uri: { type: 'string' },
    bytes: { type: 'integer' },
    id: { type: 'string' },
    updated_at: { type: 'string', format: 'date-time' },
    mime_type: { type: 'string' },
    [FILE_URL_FIELD]: { type: 'string' },
    [FILE_CURSOR_FIELD]: { type: 'string', format: 'date-time' },
  },
};

export interface FileBasedFile {
  uri: string;
  relativePath: string;
  name: string;
  modifiedAt: string;
  modifiedAtReliable?: boolean;
  sizeBytes?: number;
  version?: string;
  /** Set to false when version is derived from metadata that cannot identify a content change. */
  versionReliable?: boolean;
  path?: string;
}

export interface FileBasedStreamReader {
  supportsUrls?: boolean;
  listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncIterable<FileBasedFile> | Promise<AsyncIterable<FileBasedFile>>;
  openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): AsyncIterable<Uint8Array> | Promise<AsyncIterable<Uint8Array>>;
  /** Read [startByte, endByte). Return undefined when the provider does not support ranged reads. */
  readFileRange?(
    configuration: JsonObject,
    file: FileBasedFile,
    startByte: number,
    endByte: number,
    signal?: AbortSignal,
  ): Promise<Uint8Array | undefined>;
}

export interface FileBasedParserContext {
  configuration: JsonObject;
  streamConfig: JsonObject;
  file: FileBasedFile;
  reader: FileBasedStreamReader;
  signal?: AbortSignal;
}

export interface FileBasedParser {
  readonly format: string;
  readonly defaultGlobs?: readonly string[];
  readonly checkpointVersion?: string;
  validateOptions(options: JsonObject): void;
  parseRecords(context: FileBasedParserContext): AsyncIterable<JsonObject>;
  inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema>;
}

export interface FileBasedSourceOptions {
  reader?: FileBasedStreamReader;
  parsers?: Iterable<FileBasedParser>;
  specification?: ConnectorSpecification;
}

interface CompiledFileBasedStreamConfig extends JsonObject {
  name: string;
  format: string;
  namespace?: string;
}

export function createFileBasedSpecification(
  providerProperties: Record<string, JsonObject> = {},
  requiredProviderProperties: string[] = [],
  formats: string[] = ['csv', 'jsonl', 'json', 'excel', 'excel_binary', 'fwf', 'feather', 'yaml', 'parquet'],
  options: { supportsUrls?: boolean } = {},
): ConnectorSpecification {
  if (formats.length === 0 || new Set(formats).size !== formats.length
    || formats.some((format) => format.trim().length === 0)) {
    throw new ConfigurationError('File-based formats must be a non-empty list of unique names');
  }
  const properties: JsonObject = {
    delivery_method: {
      oneOf: [
        {
          type: 'object',
          properties: { delivery_type: { const: 'use_records_transfer' } },
          required: ['delivery_type'],
          additionalProperties: false,
        },
        {
          type: 'object',
          properties: {
            delivery_type: { const: 'use_file_transfer' },
            preserve_directory_structure: { type: 'boolean', default: true },
          },
          required: ['delivery_type'],
          additionalProperties: false,
        },
      ],
    },
    start_date: {
      type: 'string',
      format: 'date-time',
      description: 'Files with a known modification time before this UTC timestamp are excluded.',
    },
    checkpoint_interval_files: {
      type: 'integer',
      minimum: 1,
      default: DEFAULT_FILE_CHECKPOINT_INTERVAL,
      description: 'Number of completed files between checkpoints.',
    },
    max_files_for_schema_discovery: {
      type: 'integer',
      minimum: 1,
      default: DEFAULT_SCHEMA_SAMPLE_FILES,
    },
    max_records_for_schema_inference: {
      type: 'integer',
      minimum: 1,
      default: DEFAULT_SCHEMA_SAMPLE_RECORDS,
    },
    user_agent: {
      type: 'string',
      minLength: 1,
      description: 'User-Agent header used by remote file readers.',
    },
    streams: {
      type: 'array',
      minItems: 1,
      items: {
        type: 'object',
        required: ['name', 'format'],
        additionalProperties: false,
        not: { required: ['globs', 'urls'] },
        properties: {
          name: { type: 'string', minLength: 1 },
          namespace: { type: 'string' },
          globs: { type: 'array', minItems: 1, uniqueItems: true, items: { type: 'string', minLength: 1 } },
          ...(options.supportsUrls === false ? {} : {
            urls: { type: 'array', minItems: 1, uniqueItems: true, items: { type: 'string', format: 'uri' } },
          }),
          user_schema: {
            type: 'object',
            description: 'Optional field-to-type mapping used as the discovered stream schema.',
            additionalProperties: { oneOf: [
              { type: 'string', enum: ['string', 'number', 'integer', 'object', 'array', 'boolean', 'null'] },
              { type: 'object' },
            ] },
          },
          format: { type: 'string', enum: formats },
          reader_options: {
            type: 'object',
            default: {},
            properties: {
              delimiter: { type: 'string', minLength: 1, maxLength: 1 },
              encoding: { type: 'string' },
              has_header: { type: 'boolean' },
              column_names: { type: 'array', items: { type: 'string' }, uniqueItems: true },
              null_values: { type: 'array', items: { type: 'string' } },
              items_path: { type: 'string' },
              sheet_name: { type: ['string', 'integer'], minLength: 1, minimum: 0 },
              header: { type: ['integer', 'null'], minimum: 0, default: 0 },
              names: { type: 'array', minItems: 1, items: { type: 'string', minLength: 1 }, uniqueItems: true },
              skip_rows: { type: 'integer', minimum: 0, default: 0 },
              columns: { type: 'array', minItems: 1, items: { type: 'string', minLength: 1 }, uniqueItems: true },
              widths: { type: 'array', minItems: 1, items: { type: 'integer', minimum: 1 } },
              colspecs: {
                type: 'array',
                minItems: 1,
                items: {
                  type: 'array',
                  minItems: 2,
                  maxItems: 2,
                  items: { type: 'integer', minimum: 0 },
                },
              },
              infer_nrows: { type: 'integer', minimum: 1, default: 100 },
              compression: {
                type: 'string',
                enum: ['infer', 'none', 'gzip', 'zip'],
                default: 'infer',
                description: 'Infer gzip and ZIP compression from the file suffix, or select a mode explicitly.',
              },
              zip_member: {
                type: 'string',
                minLength: 1,
                description: 'Exact ZIP member path; defaults to the first regular file in archive order.',
              },
              max_uncompressed_size_bytes: {
                type: 'integer',
                minimum: 1,
                description: 'Maximum decompressed bytes per file; omitted means no size limit.',
              },
            },
            additionalProperties: true,
          },
        },
      },
    },
    ...providerProperties,
  };
  return {
    protocol_version: AIRBYTE_PROTOCOL_VERSION,
    connectionSpecification: {
      type: 'object',
      required: ['streams', ...requiredProviderProperties],
      additionalProperties: false,
      properties,
    },
  };
}

export class LocalFileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = false;
  readonly baseDirectory: string;

  constructor(baseDirectory = process.cwd()) {
    this.baseDirectory = resolve(baseDirectory);
  }

  async *listFiles(
    _configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    throwIfAborted(signal);
    if (streamConfig.urls !== undefined) {
      throw new ConfigurationError('Local file streams use globs instead of URLs');
    }
    const root = await realpath(this.baseDirectory);
    const patterns = stringArray(streamConfig.globs, 'stream globs', ['**/*']);
    if (patterns.length === 0) {
      throw new ConfigurationError('Local file streams must include at least one glob pattern');
    }
    const paths = new Set<string>();
    for (const pattern of patterns) {
      validateRelativeGlob(pattern);
      for await (const entry of glob(pattern, { cwd: root })) {
        throwIfAborted(signal);
        const path = resolve(root, entry);
        if (!isInside(root, path)) continue;
        try {
          const actualPath = await realpath(path);
          if (!isInside(root, actualPath)) continue;
          const details = await stat(actualPath);
          if (!details.isFile()) continue;
          paths.add(actualPath);
        } catch (error) {
          throwIfAborted(signal);
          if (isMissingPath(error)) continue;
          throw error;
        }
      }
    }

    const files: FileBasedFile[] = [];
    for (const path of paths) {
      throwIfAborted(signal);
      const details = await stat(path);
      const relativePath = relative(root, path).split(sep).join('/');
      files.push({
        uri: pathToFileURL(path).href,
        path,
        relativePath,
        name: basename(path),
        modifiedAt: new Date(details.mtimeMs).toISOString(),
        sizeBytes: details.size,
        version: `${details.ctimeMs}:${details.ino}`,
      });
    }
    files.sort(compareFiles);
    yield* files;
  }

  async openFile(
    _configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    throwIfAborted(signal);
    const path = await this.resolvePath(file);
    return readLocalFileSnapshot(path, file, signal);
  }

  async readFileRange(
    _configuration: JsonObject,
    file: FileBasedFile,
    startByte: number,
    endByte: number,
    signal?: AbortSignal,
  ): Promise<Uint8Array | undefined> {
    throwIfAborted(signal);
    if (file.sizeBytes === undefined) return undefined;
    validateFileByteRange(startByte, endByte, file.sizeBytes);
    if (startByte === endByte) return new Uint8Array();
    const path = await this.resolvePath(file);
    const stream = readLocalFileSnapshot(path, file, signal, { start: startByte, end: endByte - 1 });
    return collectByteChunks(stream, signal, endByte - startByte);
  }

  private async resolvePath(file: FileBasedFile): Promise<string> {
    if (file.path === undefined) {
      throw new ConfigurationError('Local file reader requires a file path inside its base directory');
    }
    const root = await realpath(this.baseDirectory);
    const path = await realpath(file.path);
    if (!isInside(root, path)) {
      throw new ConfigurationError('Local file reader requires a file path inside its base directory');
    }
    return path;
  }
}

async function* readLocalFileSnapshot(
  path: string,
  file: FileBasedFile,
  signal?: AbortSignal,
  range?: { start: number; end: number },
): AsyncGenerator<Uint8Array> {
  throwIfAborted(signal);
  const handle = await open(path, 'r');
  try {
    validateLocalFileVersion(await handle.stat(), file);
    if (range === undefined && file.sizeBytes === 0) return;
    const stream = handle.createReadStream({
      autoClose: false,
      ...(range ?? (file.sizeBytes === undefined ? {} : { end: file.sizeBytes - 1 })),
      ...(signal === undefined ? {} : { signal }),
    });
    for await (const chunk of stream) {
      throwIfAborted(signal);
      yield chunk;
    }
    validateLocalFileVersion(await handle.stat(), file);
  } finally {
    await handle.close();
  }
}

function validateLocalFileVersion(details: Stats, file: FileBasedFile): void {
  if (!details.isFile() || file.version !== undefined && file.version !== `${details.ctimeMs}:${details.ino}`
    || file.sizeBytes !== undefined && file.sizeBytes !== details.size
    || file.modifiedAtReliable !== false && Date.parse(file.modifiedAt) !== new Date(details.mtimeMs).getTime()) {
    throw new ConfigurationError(`Local file ${safeFileUri(file.uri)} changed during the sync; retry with a fresh listing`);
  }
}

export interface HttpsFileStreamReaderOptions {
  fetcher?: typeof fetch;
}

export class HttpsFileStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = true;
  private readonly fetcher: typeof fetch;

  constructor(options: HttpsFileStreamReaderOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    if (streamConfig.urls !== undefined && streamConfig.globs !== undefined) {
      throw new ConfigurationError('HTTPS file streams cannot combine URLs and globs');
    }
    const urls = stringArray(streamConfig.urls, 'stream urls');
    if (urls.length === 0) throw new ConfigurationError('HTTPS file streams must include at least one URL');
    for (const input of urls) {
      throwIfAborted(signal);
      const url = parseHttpsFileUrl(input);
      const metadata = await this.readMetadata(url, configuration, signal);
      const path = url.pathname.split('/').filter(Boolean);
      const name = path.at(-1) ?? url.hostname;
      const relativePath = `${url.hostname}/${path.join('/') || name}`;
      yield {
        uri: url.href,
        relativePath,
        name,
        modifiedAt: metadata.modifiedAt,
        modifiedAtReliable: metadata.modifiedAtReliable,
        ...(metadata.sizeBytes === undefined ? {} : { sizeBytes: metadata.sizeBytes }),
        ...(metadata.version === undefined ? {} : { version: metadata.version }),
        ...(metadata.version !== undefined && !isStrongHttpEtag(metadata.version) ? { versionReliable: false } : {}),
      };
    }
  }

  async openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    throwIfAborted(signal);
    const url = parseHttpsFileUrl(file.uri);
    let response: Response;
    try {
      response = await fetchHttpsResponse(this.fetcher, url, {
        method: 'GET',
        headers: httpsFileReadHeaders(configuration, file),
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (error) {
      throwIfAborted(signal);
      throw remoteOperationError(error, `Could not open HTTPS file ${safeFileUri(url.href)}: ${errorMessage(error)}`);
    }
    try {
      validateHttpsResponseUrl(response, url.href);
    } catch (error) {
      await cancelResponseBody(response);
      throw error;
    }
    await validateHttpsFileVersion(response, file);
    if (!response.ok) {
      await cancelResponseBody(response);
      throw remoteHttpStatusError(response.status, `HTTPS file ${safeFileUri(url.href)} returned HTTP ${response.status}`);
    }
    if (response.body === null) return emptyBytes();
    return response.body;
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
    validateFileByteRange(startByte, endByte, file.sizeBytes);
    if (startByte === endByte) return new Uint8Array();
    const url = parseHttpsFileUrl(file.uri);
    const headers = httpsFileReadHeaders(configuration, file);
    headers.set('range', `bytes=${startByte}-${endByte - 1}`);
    let response: Response;
    try {
      response = await fetchHttpsResponse(this.fetcher, url, {
        method: 'GET',
        headers,
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (error) {
      throwIfAborted(signal);
      throw remoteOperationError(
        error,
        `Could not read a byte range from HTTPS file ${safeFileUri(url.href)}: ${errorMessage(error)}`,
      );
    }
    try {
      validateHttpsResponseUrl(response, url.href);
    } catch (error) {
      await cancelResponseBody(response);
      throw error;
    }
    await validateHttpsFileVersion(response, file);
    if (response.status === 200) {
      await cancelResponseBody(response);
      return undefined;
    }
    if (response.status !== 206) {
      await cancelResponseBody(response);
      throw remoteHttpStatusError(
        response.status,
        `HTTPS file ${safeFileUri(url.href)} returned HTTP ${response.status} for a byte range`,
      );
    }
    const contentRange = parseByteContentRange(response.headers.get('content-range'));
    if (contentRange === undefined || contentRange.start !== startByte || contentRange.end !== endByte - 1
      || contentRange.total !== undefined && contentRange.total !== file.sizeBytes) {
      await cancelResponseBody(response);
      throw new ConfigurationError(`HTTPS file ${safeFileUri(url.href)} returned an invalid Content-Range header`);
    }
    return collectByteChunks(response.body ?? emptyBytes(), signal, endByte - startByte);
  }

  private async readMetadata(
    url: URL,
    configuration: JsonObject,
    signal?: AbortSignal,
  ): Promise<{ modifiedAt: string; modifiedAtReliable: boolean; sizeBytes?: number; version?: string }> {
    let response: Response;
    try {
      response = await fetchHttpsResponse(this.fetcher, url, {
        method: 'HEAD',
        headers: httpFileRequestHeaders(configuration),
        ...(signal === undefined ? {} : { signal }),
      });
      if (response.status === 405 || response.status === 501) {
        await cancelResponseBody(response);
        const headers = httpFileRequestHeaders(configuration);
        headers.set('range', 'bytes=0-0');
        response = await fetchHttpsResponse(this.fetcher, url, {
          method: 'GET',
          headers,
          ...(signal === undefined ? {} : { signal }),
        });
      }
    } catch (error) {
      throwIfAborted(signal);
      throw remoteOperationError(error, `Could not inspect HTTPS file ${safeFileUri(url.href)}: ${errorMessage(error)}`);
    }
    try {
      validateHttpsResponseUrl(response, url.href);
    } catch (error) {
      await cancelResponseBody(response);
      throw error;
    }
    if (!response.ok) {
      await cancelResponseBody(response);
      throw remoteHttpStatusError(
        response.status,
        `HTTPS file ${safeFileUri(url.href)} returned HTTP ${response.status} while reading metadata`,
      );
    }
    const lastModified = response.headers.get('last-modified');
    let modifiedAt = new Date(0).toISOString();
    let modifiedAtReliable = false;
    if (lastModified !== null) {
      const timestamp = Date.parse(lastModified);
      if (!Number.isFinite(timestamp)) {
        await cancelResponseBody(response);
        throw new ConfigurationError(`HTTPS file ${safeFileUri(url.href)} returned an invalid Last-Modified header`);
      }
      modifiedAt = new Date(timestamp).toISOString();
      modifiedAtReliable = true;
    }
    const sizeBytes = response.status === 206
      ? contentRangeSize(response.headers.get('content-range'))
      : contentLength(response.headers.get('content-length'));
    const version = response.headers.get('etag') ?? undefined;
    await cancelResponseBody(response);
    return {
      modifiedAt,
      modifiedAtReliable,
      ...(sizeBytes === undefined ? {} : { sizeBytes }),
      ...(version === undefined ? {} : { version }),
    };
  }
}

export class FileBasedSource implements AirbyteSource {
  readonly supportsFileTransfer = true;
  private readonly reader: FileBasedStreamReader;
  private readonly parsers: ReadonlyMap<string, FileBasedParser>;
  private readonly specification: ConnectorSpecification;

  constructor(options: FileBasedSourceOptions = {}) {
    this.reader = options.reader ?? new LocalFileStreamReader();
    const parserList = [
      new CsvFileParser(),
      new JsonlFileParser(),
      new JsonFileParser(),
      new AvroFileParser(),
      new ExcelFileParser('excel'),
      new ExcelFileParser('excel_binary'),
      new FixedWidthFileParser(),
      new FeatherFileParser(),
      new YamlFileParser(),
      new ParquetFileParser(),
      ...(options.parsers ?? []),
    ];
    this.parsers = new Map(parserList.map((parser) => [parser.format, parser]));
    if (this.parsers.size === 0) throw new TypeError('FileBasedSource requires at least one parser');
    if (this.parsers.size !== parserList.length) {
      throw new TypeError('FileBasedSource parser formats must be unique');
    }
    this.specification = options.specification ?? createFileBasedSpecification(
      {},
      [],
      parserList.map((parser) => parser.format),
      { supportsUrls: this.reader.supportsUrls ?? true },
    );
  }

  spec(): ConnectorSpecification {
    return structuredClone(this.specification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const fileTransferMode = deliveryType(configuration) === 'use_file_transfer';
      if (fileTransferMode) preserveDirectoryStructure(configuration);
      const streams = compileStreamConfigs(
        configuration,
        this.parsers,
        fileTransferMode,
        this.reader.supportsUrls ?? true,
      );
      for (const streamConfig of streams) {
        throwIfAborted(signal);
        const files = await collectFiles(this.reader, configuration, streamConfig, signal);
        const file = files[0];
        if (file === undefined) {
          return { status: 'FAILED', message: `No files matched stream ${streamConfig.name}` };
        }
        if (fileTransferMode) {
          const content = await this.reader.openFile(configuration, file, signal);
          const iterator = content[Symbol.asyncIterator]();
          try {
            await iterator.next();
          } finally {
            await iterator.return?.();
          }
          continue;
        }
        const parser = this.parsers.get(streamConfig.format)!;
        const streamReader = compressionReader(this.reader, streamConfig);
        for await (const _record of parser.parseRecords({
          configuration,
          streamConfig,
          file,
          reader: streamReader,
          ...(signal === undefined ? {} : { signal }),
        })) {
          break;
        }
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const fileTransferMode = deliveryType(configuration) === 'use_file_transfer';
    if (fileTransferMode) preserveDirectoryStructure(configuration);
    const streamConfigs = compileStreamConfigs(
      configuration,
      this.parsers,
      fileTransferMode,
      this.reader.supportsUrls ?? true,
    );
    const result: AirbyteStream[] = [];
    for (const streamConfig of streamConfigs) {
      const files = await collectFiles(this.reader, configuration, streamConfig, signal);
      if (files.length === 0) throw new ConfigurationError(`No files matched stream ${streamConfig.name}`);
      if (fileTransferMode) {
        result.push({
          name: streamConfig.name,
          json_schema: structuredClone(FILE_TRANSFER_SCHEMA),
          supported_sync_modes: ['full_refresh', 'incremental'],
          source_defined_cursor: true,
          default_cursor_field: [FILE_CURSOR_FIELD],
          is_resumable: true,
          is_file_based: true,
          ...(streamConfig.namespace === undefined ? {} : { namespace: streamConfig.namespace }),
        });
        continue;
      }
      const parser = this.parsers.get(streamConfig.format)!;
      const streamReader = compressionReader(this.reader, streamConfig);
      const jsonSchema = configuredUserSchema(streamConfig.user_schema, `stream ${streamConfig.name}.user_schema`)
        ?? await parser.inferSchema({
          configuration,
          streamConfig,
          files: files.slice(0, positiveInteger(
            configuration.max_files_for_schema_discovery,
            DEFAULT_SCHEMA_SAMPLE_FILES,
            'max_files_for_schema_discovery',
          )),
          reader: streamReader,
          ...(signal === undefined ? {} : { signal }),
        });
      addFileMetadataSchema(jsonSchema);
      const stream: AirbyteStream = {
        name: streamConfig.name,
        json_schema: jsonSchema,
        supported_sync_modes: ['full_refresh', 'incremental'],
        source_defined_cursor: true,
        default_cursor_field: [FILE_CURSOR_FIELD],
        is_resumable: true,
      };
      if (streamConfig.namespace !== undefined) stream.namespace = streamConfig.namespace;
      result.push(stream);
    }
    return { streams: result };
  }

  async *read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    _dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteMessage> {
    const fileTransferMode = deliveryType(configuration) === 'use_file_transfer';
    if (fileTransferMode) {
      yield* readFileTransfer(
        this.reader,
        this.parsers,
        configuration,
        catalog,
        state,
        signal,
        fileTransfer,
        this.reader.supportsUrls ?? true,
      );
      return;
    }
    const streamConfigs = compileStreamConfigs(
      configuration,
      this.parsers,
      false,
      this.reader.supportsUrls ?? true,
    );
    const streamsByDescriptor = new Map(streamConfigs.map((streamConfig) => [
      descriptorKey(streamConfig.name, streamConfig.namespace),
      streamConfig,
    ]));
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const streamConfig = streamsByDescriptor.get(descriptorKey(
        configured.stream.name,
        configured.stream.namespace,
      ));
      if (streamConfig === undefined) continue;
      const parser = this.parsers.get(streamConfig.format)!;
      const streamReader = compressionReader(this.reader, streamConfig);
      const files = await collectFiles(this.reader, configuration, streamConfig, signal);
      const checkpoint = new FileHistoryCheckpoint(
        streamConfig.name, streamConfig.namespace,
        stateForStream(state, streamConfig.name, streamConfig.namespace), files, fileCheckpointInterval(configuration),
        fileReaderFingerprint({
          mode: 'records', format: streamConfig.format, parser_version: parser.checkpointVersion ?? '1',
          reader_options: readerOptions(streamConfig), user_schema: streamConfig.user_schema ?? null,
        }),
      );
      const startDate = parseOptionalDatetime(configuration.start_date, 'start_date');

      for (const file of files) {
        throwIfAborted(signal);
        if (startDate !== undefined && file.modifiedAtReliable !== false
          && Date.parse(file.modifiedAt) < startDate) continue;
        if (!checkpoint.changed(file)) continue;

        for await (const parsedRecord of parser.parseRecords({
          configuration,
          streamConfig,
          file,
          reader: streamReader,
          ...(signal === undefined ? {} : { signal }),
        })) {
          throwIfAborted(signal);
          const record = addFileMetadata(parsedRecord, file);
          yield {
            type: 'RECORD',
            record: {
              stream: streamConfig.name,
              data: record,
              emitted_at: Date.now(),
              ...(streamConfig.namespace === undefined ? {} : { namespace: streamConfig.namespace }),
            },
          };
        }

        const message = checkpoint.complete(file);
        if (message !== undefined) yield message;
      }

      const final = checkpoint.finish();
      if (final !== undefined) yield final;
    }
  }
}

async function* readFileTransfer(
  reader: FileBasedStreamReader,
  parsers: ReadonlyMap<string, FileBasedParser>,
  configuration: JsonObject,
  catalog: ConfiguredAirbyteCatalog,
  state: AirbyteStateMessage[] | undefined,
  signal: AbortSignal | undefined,
  fileTransfer: AirbyteFileTransferConfig | undefined,
  supportsUrls: boolean,
): AsyncGenerator<AirbyteMessage> {
  const streamConfigs = compileStreamConfigs(configuration, parsers, true, supportsUrls);
  const streamsByDescriptor = new Map(streamConfigs.map((stream) => [
    descriptorKey(stream.name, stream.namespace),
    stream,
  ]));
  const startDate = parseOptionalDatetime(configuration.start_date, 'start_date');
  const preserveDirectories = preserveDirectoryStructure(configuration);
  const filePolicy = compileFileUploaderPolicy({ maxFileSizeBytes: MAX_FILE_TRANSFER_SIZE_BYTES });

  for (const configured of catalog.streams) {
    throwIfAborted(signal);
    const name = configured.stream.name;
    const namespace = configured.stream.namespace ?? undefined;
    const stream = streamsByDescriptor.get(descriptorKey(name, namespace));
    if (stream === undefined) continue;
    const files = await collectFiles(reader, configuration, stream, signal);
    if (configured.include_files !== false) {
      const paths = new Set<string>();
      for (const file of files) {
        const path = preserveDirectories ? toPosixFilePath(file.relativePath) : file.name;
        if (paths.has(path)) throw new ConfigurationError(`Files map to the same raw-file path: ${path}`);
        paths.add(path);
      }
    }

    const checkpoint = new FileHistoryCheckpoint(
      name, namespace, stateForStream(state, name, namespace), files, fileCheckpointInterval(configuration),
      fileReaderFingerprint({ mode: 'files', preserve_directories: preserveDirectories, include_files: configured.include_files !== false }),
    );
    for (const file of files) {
      throwIfAborted(signal);
      if (startDate !== undefined && file.modifiedAtReliable !== false
        && Date.parse(file.modifiedAt) < startDate) continue;
      const sourceRelativePath = preserveDirectories ? toPosixFilePath(file.relativePath) : file.name;
      const fingerprint = JSON.stringify({ kind: 'file_transfer', file: fileFingerprint(file), path: sourceRelativePath });
      if (!checkpoint.changed(file, fingerprint)) continue;

      const sourceUri = fileIdentityUri(file.uri);
      const contentType = fileContentType(file.name);
      let fileReference: AirbyteRecordMessageFileReference | undefined;
      if (configured.include_files !== false) {
        if (fileTransfer === undefined) {
          throw new ConfigurationError('Raw-file sync requires a file-transfer staging directory');
        }
        const content = await reader.openFile(configuration, file, signal);
        const body = Readable.toWeb(Readable.from(content)) as ReadableStream<Uint8Array>;
        const response = new Response(body, {
          headers: {
            'content-type': contentType,
            ...(file.sizeBytes === undefined ? {} : { 'content-length': String(file.sizeBytes) }),
          },
        });
        fileReference = await stageFileResponse(
          response,
          fileTransfer,
          requiredString(stream, 'name', 'stream'),
          sourceRelativePath,
          filePolicy,
        );
      }

      const folder = posix.dirname(sourceRelativePath);
      const data: JsonObject = {
        folder: folder === '.' ? '' : folder,
        file_name: posix.basename(sourceRelativePath),
        source_uri: sourceUri,
        bytes: file.sizeBytes ?? fileReference?.file_size_bytes ?? 0,
        id: sourceUri,
        updated_at: file.modifiedAt,
        mime_type: contentType,
        [FILE_URL_FIELD]: sourceUri,
        [FILE_CURSOR_FIELD]: file.modifiedAt,
      };
      yield {
        type: 'RECORD',
        record: {
          stream: name,
          data,
          emitted_at: Date.now(),
          ...(namespace === undefined ? {} : { namespace }),
          ...(fileReference === undefined ? {} : { file_reference: fileReference }),
        },
      };

      const message = checkpoint.complete(file, fingerprint);
      if (message !== undefined) yield message;
    }
    const final = checkpoint.finish();
    if (final !== undefined) yield final;
  }
}

function deliveryType(configuration: JsonObject): 'use_records_transfer' | 'use_file_transfer' {
  if (configuration.delivery_method === undefined) return 'use_records_transfer';
  const delivery = asJsonObject(configuration.delivery_method, 'delivery_method');
  const value = requiredString(delivery, 'delivery_type', 'delivery_method');
  if (value !== 'use_records_transfer' && value !== 'use_file_transfer') {
    throw new ConfigurationError('delivery_method.delivery_type must be use_records_transfer or use_file_transfer');
  }
  return value;
}

function preserveDirectoryStructure(configuration: JsonObject): boolean {
  if (configuration.delivery_method === undefined) return true;
  const delivery = asJsonObject(configuration.delivery_method, 'delivery_method');
  const value = delivery.preserve_directory_structure;
  if (value === undefined) return true;
  if (typeof value !== 'boolean') {
    throw new ConfigurationError('delivery_method.preserve_directory_structure must be a boolean');
  }
  return value;
}

function toPosixFilePath(value: string): string {
  return value.split(sep).join('/');
}

function fileContentType(filename: string): string {
  const extension = filename.toLowerCase().split('.').at(-1);
  switch (extension) {
    case 'avro': return 'application/avro';
    case 'csv': return 'text/csv';
    case 'json': return 'application/json';
    case 'jsonl':
    case 'ndjson': return 'application/x-ndjson';
    case 'parquet': return 'application/vnd.apache.parquet';
    case 'gz': return 'application/gzip';
    case 'zip': return 'application/zip';
    default: return 'application/octet-stream';
  }
}

type FileCompression = 'infer' | 'none' | 'gzip' | 'zip';

interface FileCompressionOptions {
  compression: FileCompression;
  zipMember?: string;
  maxUncompressedSizeBytes?: number;
}

function compressionOptions(streamConfig: JsonObject): FileCompressionOptions {
  const options = readerOptions(streamConfig);
  const compression = stringOption(options.compression, 'infer', 'reader_options.compression');
  if (compression !== 'infer' && compression !== 'none' && compression !== 'gzip' && compression !== 'zip') {
    throw new ConfigurationError('reader_options.compression must be infer, none, gzip, or zip');
  }
  const zipMember = options.zip_member === undefined
    ? undefined
    : stringOption(options.zip_member, '', 'reader_options.zip_member');
  if (zipMember !== undefined && zipMember.trim().length === 0) {
    throw new ConfigurationError('reader_options.zip_member must be a non-empty archive path');
  }
  if (zipMember !== undefined && compression !== 'infer' && compression !== 'zip') {
    throw new ConfigurationError('reader_options.zip_member requires ZIP compression');
  }
  const maximum = options.max_uncompressed_size_bytes === undefined
    ? undefined
    : positiveInteger(
      options.max_uncompressed_size_bytes,
      0,
      'reader_options.max_uncompressed_size_bytes',
    );
  return {
    compression,
    ...(zipMember === undefined ? {} : { zipMember }),
    ...(maximum === undefined ? {} : { maxUncompressedSizeBytes: maximum }),
  };
}

function compressionReader(
  reader: FileBasedStreamReader,
  streamConfig: JsonObject,
): FileBasedStreamReader {
  const options = compressionOptions(streamConfig);
  const wrapped: FileBasedStreamReader = {
    listFiles: (config, stream, signal) => reader.listFiles(config, stream, signal),
    openFile: (config, file, signal) => openCompressedFile(reader, config, file, options, signal),
  };
  if (reader.readFileRange !== undefined) {
    wrapped.readFileRange = (config, file, startByte, endByte, signal) => {
      if (fileCompression(file, options) !== 'none') return Promise.resolve(undefined);
      return reader.readFileRange!(config, file, startByte, endByte, signal);
    };
  }
  return wrapped;
}

function fileCompression(file: FileBasedFile, options: FileCompressionOptions): Exclude<FileCompression, 'infer'> {
  if (options.compression !== 'infer') return options.compression;
  const filename = file.name.toLowerCase();
  if (filename.endsWith('.gz')) return 'gzip';
  if (filename.endsWith('.zip')) return 'zip';
  return 'none';
}

function compressionGlobs(patterns: readonly string[], compression: FileCompression): string[] {
  const suffixes = compression === 'gzip'
    ? ['.gz', '.GZ']
    : compression === 'zip'
      ? ['.zip', '.ZIP']
      : compression === 'infer'
        ? ['.gz', '.GZ', '.zip', '.ZIP']
        : [];
  const compressedPatterns = patterns.flatMap((pattern) => suffixes.map((suffix) => `${pattern}${suffix}`));
  return compression === 'infer' || compression === 'none' ? [...patterns, ...compressedPatterns] : compressedPatterns;
}

async function* openCompressedFile(
  reader: FileBasedStreamReader,
  configuration: JsonObject,
  file: FileBasedFile,
  options: FileCompressionOptions,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array> {
  throwIfAborted(signal);
  const compression = fileCompression(file, options);
  if (compression === 'none') {
    yield* await reader.openFile(configuration, file, signal);
    return;
  }
  if (compression === 'gzip') {
    yield* gunzipFile(reader, configuration, file, options.maxUncompressedSizeBytes, signal);
    return;
  }
  yield* unzipFile(reader, configuration, file, options, signal);
}

async function* gunzipFile(
  reader: FileBasedStreamReader,
  configuration: JsonObject,
  file: FileBasedFile,
  maximumBytes?: number,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array> {
  const source = await reader.openFile(configuration, file, signal);
  const input = Readable.from(source);
  const gunzip = createGunzip();
  input.on('error', (error: Error) => gunzip.destroy(error));
  const output = input.pipe(gunzip);
  const abort = () => {
    const reason = signal?.reason;
    const error = reason instanceof Error ? reason : new Error('File decompression was aborted');
    input.destroy(error);
    gunzip.destroy(error);
  };
  signal?.addEventListener('abort', abort, { once: true });
  let uncompressedBytes = 0;
  try {
    for await (const chunk of output) {
      throwIfAborted(signal);
      uncompressedBytes = checkedUncompressedSize(uncompressedBytes, chunk.byteLength, maximumBytes, file);
      yield chunk;
    }
  } catch (error) {
    throwIfAborted(signal);
    if (error instanceof ConfigurationError) throw error;
    throw new SyntaxError(`Could not decompress gzip file ${safeFileUri(file.uri)}`, { cause: error });
  } finally {
    signal?.removeEventListener('abort', abort);
    input.destroy();
    gunzip.destroy();
  }
}

async function* unzipFile(
  reader: FileBasedStreamReader,
  configuration: JsonObject,
  file: FileBasedFile,
  options: FileCompressionOptions,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array> {
  const yauzl = await import('yauzl').catch((error) => rethrowDriverError(error, ['yauzl']));
  const temporaryDirectory = await mkdtemp(join(tmpdir(), 'airbyte-file-'));
  const archivePath = join(temporaryDirectory, 'archive.zip');
  try {
    throwIfAborted(signal);
    const source = await reader.openFile(configuration, file, signal);
    const input = Readable.from(source);
    const output = createWriteStream(archivePath, { flags: 'wx', mode: 0o600 });
    if (signal === undefined) await pipeline(input, output);
    else await pipeline(input, output, { signal });
    throwIfAborted(signal);

    const archive = await yauzl.openPromise(archivePath, {
      autoClose: false,
      validateEntrySizes: true,
    });
    try {
      const entry = await findZipMember(archive, options.zipMember, signal);
      if (options.maxUncompressedSizeBytes !== undefined
        && entry.uncompressedSize > options.maxUncompressedSizeBytes) {
        throw new ConfigurationError(
          `ZIP member ${entry.fileName} in ${safeFileUri(file.uri)} exceeds reader_options.max_uncompressed_size_bytes`,
        );
      }
      const member = await archive.openReadStreamPromise(entry);
      archive.close();
      let uncompressedBytes = 0;
      try {
        for await (const chunk of member) {
          throwIfAborted(signal);
          uncompressedBytes = checkedUncompressedSize(
            uncompressedBytes,
            chunk.byteLength,
            options.maxUncompressedSizeBytes,
            file,
          );
          yield chunk;
        }
      } finally {
        member.destroy();
      }
    } finally {
      archive.close();
    }
  } catch (error) {
    throwIfAborted(signal);
    if (error instanceof ConfigurationError || error instanceof SyntaxError) throw error;
    throw new SyntaxError(`Could not read ZIP file ${safeFileUri(file.uri)}`, { cause: error });
  } finally {
    await rm(temporaryDirectory, { recursive: true, force: true });
  }
}

function findZipMember(
  archive: yauzl.ZipFile,
  memberName: string | undefined,
  signal?: AbortSignal,
): Promise<yauzl.Entry> {
  return new Promise((resolveEntry, reject) => {
    let settled = false;
    const cleanup = () => {
      archive.off('entry', onEntry);
      archive.off('end', onEnd);
      archive.off('error', onError);
      signal?.removeEventListener('abort', onAbort);
    };
    const finish = (callback: () => void) => {
      if (settled) return;
      settled = true;
      cleanup();
      callback();
    };
    const onEntry = (entry: yauzl.Entry) => {
      const isDirectory = entry.fileName.endsWith('/') || (entry.externalFileAttributes & 0x10) !== 0;
      if (!isDirectory && (memberName === undefined || entry.fileName === memberName)) {
        finish(() => resolveEntry(entry));
      } else {
        archive.readEntry();
      }
    };
    const onEnd = () => finish(() => reject(new ConfigurationError(
      memberName === undefined
        ? 'ZIP archive does not contain a regular file'
        : `ZIP archive does not contain the configured member ${memberName}`,
    )));
    const onError = (error: Error) => finish(() => reject(error));
    const onAbort = () => finish(() => reject(signal?.reason ?? new Error('ZIP archive read was aborted')));
    archive.on('entry', onEntry);
    archive.once('end', onEnd);
    archive.once('error', onError);
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      throwIfAborted(signal);
      archive.readEntry();
    } catch (error) {
      finish(() => reject(error));
    }
  });
}

function checkedUncompressedSize(
  currentBytes: number,
  additionalBytes: number,
  maximumBytes: number | undefined,
  file: FileBasedFile,
): number {
  const nextBytes = currentBytes + additionalBytes;
  if (!Number.isSafeInteger(nextBytes)) {
    throw new ConfigurationError(`Decompressed file ${safeFileUri(file.uri)} exceeds the supported byte count`);
  }
  if (maximumBytes !== undefined && nextBytes > maximumBytes) {
    throw new ConfigurationError(`Decompressed file ${safeFileUri(file.uri)} exceeds reader_options.max_uncompressed_size_bytes`);
  }
  return nextBytes;
}

class CsvFileParser implements FileBasedParser {
  readonly format = 'csv';
  readonly defaultGlobs = ['**/*.csv', '**/*.CSV'];

  validateOptions(options: JsonObject): void {
    if (options.delimiter !== undefined
      && (typeof options.delimiter !== 'string' || [...options.delimiter].length !== 1
        || options.delimiter === '"' || options.delimiter === '\r' || options.delimiter === '\n')) {
      throw new ConfigurationError('CSV reader_options.delimiter must be one non-quote, non-newline character');
    }
    if (options.encoding !== undefined && typeof options.encoding !== 'string') {
      throw new ConfigurationError('CSV reader_options.encoding must be a string');
    }
    const quoteChar = stringOption(options.quote_char, '"', 'CSV reader_options.quote_char');
    if ([...quoteChar].length !== 1 || quoteChar === '\r' || quoteChar === '\n') {
      throw new ConfigurationError('CSV reader_options.quote_char must be one non-newline character');
    }
    if (options.escape_char !== undefined) {
      const escapeChar = stringOption(options.escape_char, '', 'CSV reader_options.escape_char');
      if ([...escapeChar].length !== 1 || escapeChar === '\r' || escapeChar === '\n') {
        throw new ConfigurationError('CSV reader_options.escape_char must be one non-newline character');
      }
    }
    if (options.double_quote !== undefined && typeof options.double_quote !== 'boolean') {
      throw new ConfigurationError('CSV reader_options.double_quote must be a boolean');
    }
    if (options.strings_can_be_null !== undefined && typeof options.strings_can_be_null !== 'boolean') {
      throw new ConfigurationError('CSV reader_options.strings_can_be_null must be a boolean');
    }
    if (options.ignore_errors_on_fields_mismatch !== undefined
      && typeof options.ignore_errors_on_fields_mismatch !== 'boolean') {
      throw new ConfigurationError('CSV reader_options.ignore_errors_on_fields_mismatch must be a boolean');
    }
    nonNegativeInteger(options.skip_rows_before_header, 0, 'CSV reader_options.skip_rows_before_header');
    nonNegativeInteger(options.skip_rows_after_header, 0, 'CSV reader_options.skip_rows_after_header');
    if (options.has_header !== undefined && typeof options.has_header !== 'boolean') {
      throw new ConfigurationError('CSV reader_options.has_header must be a boolean');
    }
    if (options.column_names !== undefined) {
      const columns = stringArray(options.column_names, 'CSV reader_options.column_names');
      if (new Set(columns).size !== columns.length) {
        throw new ConfigurationError('CSV reader_options.column_names must not contain duplicates');
      }
    }
    if (options.null_values !== undefined) stringArray(options.null_values, 'CSV reader_options.null_values');
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const columnsOption = options.column_names === undefined
      ? undefined
      : stringArray(options.column_names, 'CSV reader_options.column_names');
    const nullValues = new Set(options.null_values === undefined
      ? []
      : stringArray(options.null_values, 'CSV reader_options.null_values'));
    const trueValues = new Set(options.true_values === undefined
      ? []
      : stringArray(options.true_values, 'CSV reader_options.true_values'));
    const falseValues = new Set(options.false_values === undefined
      ? []
      : stringArray(options.false_values, 'CSV reader_options.false_values'));
    const hasHeader = options.has_header !== false;
    const skipRowsBeforeHeader = nonNegativeInteger(
      options.skip_rows_before_header,
      0,
      'CSV reader_options.skip_rows_before_header',
    );
    const skipRowsAfterHeader = nonNegativeInteger(
      options.skip_rows_after_header,
      0,
      'CSV reader_options.skip_rows_after_header',
    );
    let columns = hasHeader ? undefined : columnsOption;
    let headerResolved = !hasHeader;
    let skippedRowsBeforeHeader = 0;
    let skippedRowsAfterHeader = hasHeader ? 0 : skipRowsAfterHeader;
    const parser = new CsvRowParser(
      safeFileUri(context.file.uri),
      stringOption(options.delimiter, ',', 'CSV delimiter'),
      stringOption(options.quote_char, '"', 'CSV quote character'),
      options.escape_char === undefined ? undefined : stringOption(options.escape_char, '', 'CSV escape character'),
      options.double_quote !== false,
    );
    const decoder = createTextDecoder(stringOption(options.encoding, 'utf-8', 'CSV encoding'), safeFileUri(context.file.uri));

    const parseRows = (rows: string[][]): JsonObject[] => {
      const records: JsonObject[] = [];
      for (const row of rows) {
        if (skippedRowsBeforeHeader < skipRowsBeforeHeader) {
          skippedRowsBeforeHeader += 1;
          continue;
        }
        if (!headerResolved && hasHeader) {
          if (isBlankRow(row)) continue;
          columns = validateColumns(row, safeFileUri(context.file.uri));
          headerResolved = true;
          skippedRowsAfterHeader = skipRowsAfterHeader;
          continue;
        }
        if (skippedRowsAfterHeader > 0) {
          skippedRowsAfterHeader -= 1;
          continue;
        }
        const record = csvRowToRecord(
          row,
          columns,
          columnsOption,
          headerResolved,
          hasHeader,
          safeFileUri(context.file.uri),
          nullValues,
          trueValues,
          falseValues,
          options.strings_can_be_null !== false,
          options.ignore_errors_on_fields_mismatch === true,
        );
        if (record === undefined) continue;
        columns = record.columns;
        headerResolved = true;
        if (record.data !== undefined) records.push(record.data);
      }
      return records;
    };

    for await (const chunk of await context.reader.openFile(context.configuration, context.file, context.signal)) {
      throwIfAborted(context.signal);
      for (const record of parseRows(parser.push(decodeText(decoder, chunk, safeFileUri(context.file.uri))))) yield record;
    }
    for (const record of parseRows(parser.push(decodeText(decoder, new Uint8Array(), safeFileUri(context.file.uri), true)))) yield record;
    for (const record of parseRows(parser.finish())) yield record;
  }

  async inferSchema(context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] }): Promise<AirbyteJsonSchema> {
    const options = context.files[0] === undefined ? {} : readerOptions(context.streamConfig);
    this.validateOptions(options);
    const hasHeader = options.has_header !== false;
    const skipRowsBeforeHeader = nonNegativeInteger(
      options.skip_rows_before_header,
      0,
      'CSV reader_options.skip_rows_before_header',
    );
    const skipRowsAfterHeader = nonNegativeInteger(
      options.skip_rows_after_header,
      0,
      'CSV reader_options.skip_rows_after_header',
    );
    let columns: string[] | undefined = options.column_names === undefined
      ? undefined
      : stringArray(options.column_names, 'CSV reader_options.column_names');
    let skippedRowsBeforeHeader = 0;
    let skippedRowsAfterHeader = hasHeader ? 0 : skipRowsAfterHeader;
    if (hasHeader || columns === undefined) {
      const file = context.files[0];
      if (file !== undefined) {
        const parser = new CsvRowParser(
          safeFileUri(file.uri),
          stringOption(options.delimiter, ',', 'CSV delimiter'),
          stringOption(options.quote_char, '"', 'CSV quote character'),
          options.escape_char === undefined ? undefined : stringOption(options.escape_char, '', 'CSV escape character'),
          options.double_quote !== false,
        );
        const decoder = createTextDecoder(stringOption(options.encoding, 'utf-8', 'CSV encoding'), safeFileUri(file.uri));
        const resolveColumns = (rows: string[][]): boolean => {
          for (const row of rows) {
            if (skippedRowsBeforeHeader < skipRowsBeforeHeader) {
              skippedRowsBeforeHeader += 1;
              continue;
            }
            if (hasHeader) {
              if (isBlankRow(row)) continue;
              columns = validateColumns(row, safeFileUri(file.uri));
              skippedRowsAfterHeader = skipRowsAfterHeader;
              return true;
            }
            if (skippedRowsAfterHeader > 0) {
              skippedRowsAfterHeader -= 1;
              continue;
            }
            columns = generatedColumns(row.length);
            return true;
          }
          return false;
        };
        outer: for await (const chunk of await context.reader.openFile(context.configuration, file, context.signal)) {
          if (resolveColumns(parser.push(decodeText(decoder, chunk, safeFileUri(file.uri))))) break outer;
        }
        if (columns === undefined) {
          const rows = parser.push(decodeText(decoder, new Uint8Array(), safeFileUri(file.uri), true));
          resolveColumns(rows);
        }
      }
    }
    const properties: JsonObject = {};
    for (const column of columns ?? []) defineJsonProperty(properties, column, { type: ['string', 'null'] });
    return { type: 'object', properties, additionalProperties: false };
  }
}

class JsonlFileParser implements FileBasedParser {
  readonly format = 'jsonl';
  readonly defaultGlobs = ['**/*.jsonl', '**/*.JSONL', '**/*.ndjson', '**/*.NDJSON'];

  validateOptions(options: JsonObject): void {
    if (options.encoding !== undefined && typeof options.encoding !== 'string') {
      throw new ConfigurationError('JSONL reader_options.encoding must be a string');
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const encoding = stringOption(options.encoding, 'utf-8', 'JSONL encoding');
    const decoder = createTextDecoder(encoding, safeFileUri(context.file.uri));
    let remainder = '';
    let lineNumber = 0;

    const parseLines = (text: string, final = false): JsonObject[] => {
      remainder += text;
      const lines = remainder.split(/\r?\n/u);
      if (final) {
        remainder = '';
        if (lines.at(-1) === '') lines.pop();
      } else {
        remainder = lines.pop() ?? '';
      }
      const result: JsonObject[] = [];
      for (const line of lines) {
        lineNumber += 1;
        if (line.trim().length === 0) continue;
        let parsed: unknown;
        try {
          parsed = parseJsonWithNumberFidelity(line);
        } catch (error) {
          throw new SyntaxError(`Invalid JSON in ${safeFileUri(context.file.uri)} at line ${lineNumber}: ${errorMessage(error)}`);
        }
        if (!isJsonObject(parsed)) {
          throw new SyntaxError(`JSONL record in ${safeFileUri(context.file.uri)} at line ${lineNumber} must be an object`);
        }
        result.push(parsed);
      }
      return result;
    };

    for await (const chunk of await context.reader.openFile(context.configuration, context.file, context.signal)) {
      throwIfAborted(context.signal);
      for (const record of parseLines(decodeText(decoder, chunk, safeFileUri(context.file.uri)))) yield record;
    }
    for (const record of parseLines(decodeText(decoder, new Uint8Array(), safeFileUri(context.file.uri), true), true)) yield record;
  }

  async inferSchema(context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] }): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const records: JsonObject[] = [];
    for (const file of context.files) {
      for await (const record of this.parseRecords({
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      })) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

class JsonFileParser implements FileBasedParser {
  readonly format = 'json';
  readonly defaultGlobs = ['**/*.json', '**/*.JSON'];

  validateOptions(options: JsonObject): void {
    if (options.encoding !== undefined && typeof options.encoding !== 'string') {
      throw new ConfigurationError('JSON reader_options.encoding must be a string');
    }
    const encoding = stringOption(options.encoding, 'utf-8', 'JSON encoding');
    try {
      new TextDecoder(encoding, { fatal: true });
    } catch (error) {
      throw new ConfigurationError(`JSON encoding ${encoding} is not supported`, { cause: error });
    }
    if (options.items_path !== undefined) {
      if (typeof options.items_path !== 'string'
        || options.items_path !== '' && options.items_path.split('.').some((segment) => segment.length === 0)) {
        throw new ConfigurationError('JSON reader_options.items_path must be a dot-separated path');
      }
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const encoding = stringOption(options.encoding, 'utf-8', 'JSON encoding');
    const itemsPath = typeof options.items_path === 'string' ? options.items_path : '';
    const fileBytes = await context.reader.openFile(context.configuration, context.file, context.signal);
    const byteStream = Readable.toWeb(Readable.from(fileBytes)) as ReadableStream<Uint8Array>;
    const decoder = createTextDecoder(encoding, safeFileUri(context.file.uri));
    const decoded = byteStream.pipeThrough(new TransformStream<Uint8Array, string>({
      transform(chunk, controller) {
        controller.enqueue(decodeText(decoder, chunk, safeFileUri(context.file.uri)));
      },
      flush(controller) {
        controller.enqueue(decodeText(decoder, new Uint8Array(), safeFileUri(context.file.uri), true));
      },
    }));
    const selected = decoded
      .pipeThrough(jsonTokenParser.asWebStream({ maxDepth: 1024 }))
      .pipeThrough(pick.asWebStream({ filter: itemsPath, maxDepth: 1024 }));
    const selectedReader = selected.getReader();
    let readerReleased = false;
    const releaseReader = (): void => {
      if (readerReleased) return;
      selectedReader.releaseLock();
      readerReleased = true;
    };

    try {
      const firstToken = await selectedReader.read();
      if (firstToken.done) {
        releaseReader();
        throw new SyntaxError(`JSON reader_options.items_path ${itemsPath || '(root)'} did not resolve to an array`);
      }
      if (!isObject(firstToken.value) || firstToken.value.name !== 'startArray') {
        await selectedReader.cancel().catch(() => undefined);
        releaseReader();
        throw new SyntaxError(`JSON reader_options.items_path ${itemsPath || '(root)'} must resolve to an array`);
      }

      let initialTokenPending = true;
      const selectedArray = new ReadableStream<unknown>({
        async pull(controller) {
          if (initialTokenPending) {
            initialTokenPending = false;
            controller.enqueue(firstToken.value);
            return;
          }
          try {
            const next = await selectedReader.read();
            if (next.done) {
              controller.close();
              releaseReader();
            } else {
              controller.enqueue(next.value);
            }
          } catch (error) {
            controller.error(error);
            releaseReader();
          }
        },
        async cancel(reason) {
          await selectedReader.cancel(reason).catch(() => undefined);
          releaseReader();
        },
      });
      const checkedArray = selectedArray.pipeThrough(jsonNumberFidelityTransform());
      const values = checkedArray
        .pipeThrough(streamArray.asWebStream()) as ReadableStream<{ value: unknown }>;
      for await (const item of values) {
        throwIfAborted(context.signal);
        if (!isJsonObject(item.value)) {
          throw new SyntaxError(`JSON record in ${safeFileUri(context.file.uri)} at ${itemsPath || 'the root array'} must be an object`);
        }
        yield item.value;
      }
    } catch (error) {
      if (!readerReleased) {
        await selectedReader.cancel().catch(() => undefined);
        releaseReader();
      }
      throwIfAborted(context.signal);
      if (error instanceof SyntaxError) throw error;
      throw new SyntaxError(`Could not parse JSON records from ${safeFileUri(context.file.uri)}: ${errorMessage(error)}`, { cause: error });
    }
  }

  async inferSchema(context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] }): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const records: JsonObject[] = [];
    for (const file of context.files) {
      for await (const record of this.parseRecords({
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      })) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

class AvroFileParser implements FileBasedParser {
  readonly format = 'avro';
  readonly defaultGlobs = ['**/*.avro', '**/*.AVRO'];

  validateOptions(options: JsonObject): void {
    if (Object.keys(options).length > 0) {
      throw new ConfigurationError('Avro reader_options are not supported');
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    this.validateOptions(readerOptions(context.streamConfig));
    const [{ default: avro }, { checkedAvroChunks, compileAvroReader }] = await Promise.all([
      import('avsc'), import('./avro-reader.js'),
    ]).catch((error) => rethrowDriverError(error, ['avsc']));
    const stop = new AbortController();
    const signal = context.signal ? AbortSignal.any([context.signal, stop.signal]) : stop.signal;
    const chunks = await context.reader.openFile(context.configuration, context.file, signal);
    const compression = fileCompression(context.file, compressionOptions(context.streamConfig));
    const input = Readable.from(checkedAvroChunks(chunks, compression === 'none' ? context.file.sizeBytes : undefined));
    const decoder = new avro.streams.BlockDecoder({ parseHook: compileAvroReader });
    const reading = pipeline(input, decoder, { signal });
    // The iterator can be suspended at a yield when the input fails.
    void reading.catch(() => undefined);
    try {
      for await (const value of decoder) {
        throwIfAborted(context.signal);
        if (!isObject(value)) {
          throw new SyntaxError(`Avro record in ${safeFileUri(context.file.uri)} must be an object`);
        }
        yield toJsonObject(value, safeFileUri(context.file.uri));
      }
      await reading;
      throwIfAborted(context.signal);
    } catch (error) {
      throwIfAborted(context.signal);
      if (error instanceof SyntaxError || error instanceof ConfigurationError) throw error;
      throw new SyntaxError(`Could not parse Avro records from ${safeFileUri(context.file.uri)}`, { cause: error });
    } finally {
      stop.abort();
      await reading.catch(() => undefined);
    }
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const records: JsonObject[] = [];
    for (const file of context.files) {
      for await (const record of this.parseRecords({
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      })) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

class ExcelFileParser implements FileBasedParser {
  readonly format: string;
  readonly defaultGlobs: readonly string[];

  constructor(format: 'excel' | 'excel_binary') {
    this.format = format;
    this.defaultGlobs = format === 'excel_binary'
      ? ['**/*.xlsb', '**/*.XLSB']
      : ['**/*.xls', '**/*.XLS', '**/*.xlsx', '**/*.XLSX', '**/*.xlsm', '**/*.XLSM'];
  }

  validateOptions(options: JsonObject): void {
    if (options.sheet_name !== undefined
      && !(typeof options.sheet_name === 'string' && options.sheet_name.trim().length > 0
        || typeof options.sheet_name === 'number' && Number.isSafeInteger(options.sheet_name) && options.sheet_name >= 0)) {
      throw new ConfigurationError('Excel reader_options.sheet_name must be a non-empty sheet name or a non-negative sheet index');
    }
    if (options.header !== undefined && options.header !== null) {
      nonNegativeInteger(options.header, 0, 'Excel reader_options.header');
    }
    if (options.skip_rows !== undefined) {
      nonNegativeInteger(options.skip_rows, 0, 'Excel reader_options.skip_rows');
    }
    for (const [key, label] of [['names', 'Excel reader_options.names'], ['columns', 'Excel reader_options.columns']] as const) {
      if (options[key] === undefined) continue;
      const columns = stringArray(options[key], label);
      if (columns.length === 0 || columns.some((column) => column.trim().length === 0)) {
        throw new ConfigurationError(`${label} must contain non-empty column names`);
      }
      if (new Set(columns).size !== columns.length) {
        throw new ConfigurationError(`${label} must not contain duplicates`);
      }
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const rows = await readExcelSheet(context, options);
    yield* excelRowsToRecords(rows, options, safeFileUri(context.file.uri));
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const records: JsonObject[] = [];
    let columns: string[] = [];
    for (const file of context.files) {
      const fileContext: FileBasedParserContext = {
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      };
      const rows = await readExcelSheet(fileContext, options, maxRecords - records.length);
      const layout = excelRowLayout(rows, options, safeFileUri(file.uri));
      if (columns.length === 0) columns = layout.outputColumns;
      for (const record of excelRowsToRecords(rows, options, safeFileUri(file.uri), layout)) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    if (records.length > 0) return inferRecordsSchema(records);
    const properties: JsonObject = {};
    for (const column of columns) defineJsonProperty(properties, column, { type: ['string', 'null'] });
    return { type: 'object', properties, additionalProperties: false };
  }
}

async function readExcelSheet(
  context: FileBasedParserContext,
  options: JsonObject,
  maxRecords?: number,
): Promise<unknown[][]> {
  throwIfAborted(context.signal);
  const bytes = await readFileBytes(context);
  const sheetName = typeof options.sheet_name === 'string' || typeof options.sheet_name === 'number'
    ? options.sheet_name
    : 0;
  const header = options.header === undefined ? 0 : options.header;
  const skipRows = nonNegativeInteger(options.skip_rows, 0, 'Excel reader_options.skip_rows');
  const headerRows = typeof header === 'number' ? header + 1 : 0;
  const sampleRowCount = maxRecords === undefined ? undefined : maxRecords + skipRows + headerRows + 1;
  const sheetRows = sampleRowCount !== undefined && Number.isSafeInteger(sampleRowCount)
    ? Math.max(sampleRowCount, 1)
    : undefined;
  const { parse: parseWorkbook } = await import('node-xlsx').catch((error) => rethrowDriverError(error, ['node-xlsx']));
  throwIfAborted(context.signal);
  try {
    const worksheets = parseWorkbook<unknown[]>(
      Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
      {
        type: 'buffer',
        sheets: [sheetName],
        header: 1,
        raw: true,
        defval: null,
        cellDates: true,
        UTC: true,
        ...(sheetRows === undefined ? {} : { sheetRows }),
      },
    );
    const worksheet = worksheets[0];
    if (worksheet === undefined) {
      throw new ConfigurationError(
        `Excel workbook ${safeFileUri(context.file.uri)} does not contain the configured sheet ${String(sheetName)}`,
      );
    }
    return worksheet.data;
  } catch (error) {
    throwIfAborted(context.signal);
    if (error instanceof ConfigurationError) throw error;
    const format = context.streamConfig.format === 'excel_binary' ? 'Excel Binary Workbook' : 'Excel workbook';
    throw new SyntaxError(`Could not read ${format} ${safeFileUri(context.file.uri)}`, { cause: error });
  }
}

interface ExcelRowLayout {
  columns: string[];
  outputColumns: string[];
  columnIndexes: number[];
  dataStart: number;
}

function excelRowLayout(rows: unknown[][], options: JsonObject, file: string): ExcelRowLayout {
  const skipRows = nonNegativeInteger(options.skip_rows, 0, 'Excel reader_options.skip_rows');
  const header = options.header === undefined ? 0 : options.header;
  const configuredNames = options.names === undefined
    ? undefined
    : stringArray(options.names, 'Excel reader_options.names');
  let columns = configuredNames;
  let dataStart = skipRows;
  if (header !== null) {
    const headerIndex = skipRows + nonNegativeInteger(header, 0, 'Excel reader_options.header');
    if (!Number.isSafeInteger(headerIndex)) {
      throw new ConfigurationError('Excel reader_options.skip_rows and header exceed the supported row range');
    }
    const headerRow = rows[headerIndex];
    if (configuredNames === undefined && headerRow !== undefined) columns = excelHeaderColumns(headerRow);
    dataStart = headerIndex + 1;
  }
  if (columns === undefined) {
    const firstDataRow = rows.slice(dataStart).find((row) => !isBlankExcelRow(row));
    if (firstDataRow !== undefined) columns = generatedColumns(firstDataRow.length);
  }
  const allColumns = columns ?? [];
  const configuredColumns = options.columns === undefined
    ? undefined
    : stringArray(options.columns, 'Excel reader_options.columns');
  const outputColumns = configuredColumns ?? allColumns;
  const missingColumns = outputColumns.filter((column) => !allColumns.includes(column));
  if (missingColumns.length > 0) {
    throw new ConfigurationError(
      `Excel reader_options.columns references unknown columns in ${file}: ${missingColumns.join(', ')}`,
    );
  }
  return {
    columns: allColumns,
    outputColumns,
    columnIndexes: outputColumns.map((column) => allColumns.indexOf(column)),
    dataStart,
  };
}

function* excelRowsToRecords(
  rows: unknown[][],
  options: JsonObject,
  file: string,
  layout = excelRowLayout(rows, options, file),
): Generator<JsonObject> {
  if (layout.columns.length === 0) return;
  for (let rowIndex = layout.dataStart; rowIndex < rows.length; rowIndex += 1) {
    const row = rows[rowIndex]!;
    if (isBlankExcelRow(row)) continue;
    if (row.length > layout.columns.length) {
      throw new SyntaxError(
        `Excel row ${rowIndex + 1} in ${file} has more values than its ${layout.columns.length} columns`,
      );
    }
    const record: JsonObject = {};
    for (const [index, column] of layout.outputColumns.entries()) {
      const value = row[layout.columnIndexes[index]!];
      defineJsonProperty(record, column, excelValueToJson(value, `${file}.${column}`));
    }
    yield record;
  }
}

function excelHeaderColumns(row: unknown[]): string[] {
  const used = new Set<string>();
  return row.map((value, index) => {
    const base = value === null || value === undefined || String(value).trim().length === 0
      ? `column_${index + 1}`
      : String(value);
    let name = base;
    let suffix = 1;
    while (used.has(name)) {
      name = `${base}.${suffix}`;
      suffix += 1;
    }
    used.add(name);
    return name;
  });
}

function isBlankExcelRow(row: unknown[]): boolean {
  return row.every((value) => value === null || value === undefined || value === '');
}

function excelValueToJson(value: unknown, location: string, depth = 0): JsonValue {
  if (depth > 64) throw new SyntaxError(`Excel value at ${location} is nested too deeply`);
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') {
    return value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) return Number.isFinite(value.valueOf()) ? value.toISOString() : null;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('base64');
  if (ArrayBuffer.isView(value)) {
    return Array.from(value as unknown as ArrayLike<unknown>, (entry, index) =>
      excelValueToJson(entry, `${location}[${index}]`, depth + 1));
  }
  if (Array.isArray(value)) {
    return value.map((entry, index) => excelValueToJson(entry, `${location}[${index}]`, depth + 1));
  }
  if (isObject(value)) {
    const result: JsonObject = {};
    for (const [key, entry] of Object.entries(value)) {
      defineJsonProperty(result, key, excelValueToJson(entry, `${location}.${key}`, depth + 1));
    }
    return result;
  }
  throw new SyntaxError(`Excel value at ${location} cannot be represented as JSON`);
}

class FixedWidthFileParser implements FileBasedParser {
  readonly format = 'fwf';
  readonly defaultGlobs = ['**/*.fwf', '**/*.FWF', '**/*.txt', '**/*.TXT'];

  validateOptions(options: JsonObject): void {
    fixedWidthOptions(options);
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    yield* readFixedWidthRecords(context, options);
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const records: JsonObject[] = [];
    for (const file of context.files) {
      const fileContext: FileBasedParserContext = {
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      };
      for await (const record of readFixedWidthRecords(fileContext, options, maxRecords - records.length)) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

class FeatherFileParser implements FileBasedParser {
  readonly format = 'feather';
  readonly defaultGlobs = [
    ...['feather', 'arrow', 'arrows', 'arrowstream', 'ipc']
      .flatMap((suffix) => [`**/*.${suffix}`, `**/*.${suffix.toUpperCase()}`]),
    '**/*.Arrow', '**/*.ArrowStream',
  ];

  validateOptions(options: JsonObject): void {
    validateColumnSelection(options.columns, 'Feather reader_options.columns');
    if (options.timestamps !== undefined && options.timestamps !== 'milliseconds' && options.timestamps !== 'iso8601') {
      throw new ConfigurationError('Feather reader_options.timestamps must be milliseconds or iso8601');
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const iso = options.timestamps === 'iso8601';
    const location = safeFileUri(context.file.uri);
    let fields: FeatherColumn[] = [];
    for await (const part of readFeather(context, options)) {
      if ('fields' in part) {
        fields = featherColumns(part, options, location);
        continue;
      }
      const columns = fields.map(({ index, field }) => {
        const data = part.getChildAt(index);
        if (!data) throw new SyntaxError(`Feather column ${field.name} is missing in ${location}`);
        return { field, data };
      });
      for (let i = 0; i < part.numRows; i++) {
        throwIfAborted(context.signal);
        const record: JsonObject = {};
        for (const { field, data } of columns) {
          defineJsonProperty(record, field.name, featherValue(data.get(i), field.type, iso));
        }
        yield record;
      }
    }
    throwIfAborted(context.signal);
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const columns = new Map<string, Map<string, JsonObject>>();
    for (const file of context.files) {
      for await (const part of readFeather({ ...context, file }, options)) {
        if (!('fields' in part)) break;
        for (const { field } of featherColumns(part, options, safeFileUri(file.uri))) {
          const definition = featherTypeSchema(field, options.timestamps === 'iso8601');
          const variants = columns.get(field.name) ?? new Map<string, JsonObject>();
          variants.set(JSON.stringify(definition), definition);
          columns.set(field.name, variants);
        }
        break;
      }
    }
    const properties: JsonObject = {};
    for (const [name, variants] of columns) {
      const choices = [...variants.values()];
      defineJsonProperty(properties, name, choices.length === 1 ? choices[0]! : { anyOf: choices });
    }
    return { type: 'object', properties, additionalProperties: false };
  }
}

class YamlFileParser implements FileBasedParser {
  readonly format = 'yaml';
  readonly defaultGlobs = ['**/*.yaml', '**/*.yml', '**/*.YAML', '**/*.YML'];

  validateOptions(options: JsonObject): void {
    if (options.encoding !== undefined && typeof options.encoding !== 'string') {
      throw new ConfigurationError('YAML reader_options.encoding must be a string');
    }
    if (options.items_path !== undefined
      && (typeof options.items_path !== 'string'
        || options.items_path !== '' && options.items_path.split('.').some((segment) => segment.length === 0))) {
      throw new ConfigurationError('YAML reader_options.items_path must be a dot-separated path');
    }
    createTextDecoder(stringOption(options.encoding, 'utf-8', 'YAML encoding'), 'YAML input');
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    yield* readYamlRecords(context, options);
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const records: JsonObject[] = [];
    for (const file of context.files) {
      const fileContext: FileBasedParserContext = {
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      };
      for await (const record of readYamlRecords(fileContext, options)) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

async function* readYamlRecords(
  context: FileBasedParserContext,
  options: JsonObject,
): AsyncGenerator<JsonObject> {
  const encoding = stringOption(options.encoding, 'utf-8', 'YAML encoding');
  const decoder = createTextDecoder(encoding, safeFileUri(context.file.uri));
  let text = '';
  try {
    for await (const chunk of await context.reader.openFile(context.configuration, context.file, context.signal)) {
      throwIfAborted(context.signal);
      text += decodeText(decoder, chunk, safeFileUri(context.file.uri));
    }
    text += decodeText(decoder, new Uint8Array(), safeFileUri(context.file.uri), true);
  } catch (error) {
    throwIfAborted(context.signal);
    if (error instanceof SyntaxError || error instanceof ConfigurationError) throw error;
    throw new SyntaxError(`Could not read YAML records from ${safeFileUri(context.file.uri)}`, { cause: error });
  }

  let documents;
  try {
    documents = parseAllDocuments(text, { uniqueKeys: true, intAsBigInt: true });
  } catch (error) {
    throw new SyntaxError(`Could not parse YAML records from ${safeFileUri(context.file.uri)}`, { cause: error });
  }
  const itemsPath = typeof options.items_path === 'string' ? options.items_path : '';
  for (const [documentIndex, document] of documents.entries()) {
    throwIfAborted(context.signal);
    if (document.errors.length > 0) {
      throw new SyntaxError(
        `Invalid YAML in ${safeFileUri(context.file.uri)} at document ${documentIndex + 1}: ${document.errors[0]!.message}`,
      );
    }
    let value: unknown;
    try {
      value = document.toJS({ maxAliasCount: 100 });
    } catch (error) {
      throw new SyntaxError(`Could not convert YAML in ${safeFileUri(context.file.uri)} at document ${documentIndex + 1}`, {
        cause: error,
      });
    }
    if (value === null || value === undefined) continue;
    const selected = itemsPath.length === 0 ? value : valueAtPath(value, itemsPath);
    if (itemsPath.length > 0 && !Array.isArray(selected)) {
      throw new SyntaxError(
        `YAML reader_options.items_path ${itemsPath} in ${safeFileUri(context.file.uri)} must resolve to an array`,
      );
    }
    const records = Array.isArray(selected) ? selected : [selected];
    for (const record of records) {
      throwIfAborted(context.signal);
      if (!isObject(record)) {
        throw new SyntaxError(`YAML record in ${safeFileUri(context.file.uri)} at document ${documentIndex + 1} must be an object`);
      }
      yield yamlRecordToJsonObject(record, safeFileUri(context.file.uri));
    }
  }
}

function valueAtPath(value: unknown, path: string): unknown {
  let current = value;
  for (const segment of path.split('.')) {
    if (!isObject(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function yamlRecordToJsonObject(record: Record<string, unknown>, file: string): JsonObject {
  const result: JsonObject = {};
  const active = new WeakSet<object>();
  active.add(record);
  for (const [key, value] of Object.entries(record)) {
    defineJsonProperty(result, key, yamlValueToJson(value, `${file}.${key}`, active));
  }
  return result;
}

function yamlValueToJson(value: unknown, location: string, active: WeakSet<object>, depth = 0): JsonValue {
  if (depth > 64) throw new SyntaxError(`YAML value at ${location} is nested too deeply`);
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') {
    return value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) return Number.isFinite(value.valueOf()) ? value.toISOString() : null;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('base64');
  if (Array.isArray(value)) {
    if (active.has(value)) throw new SyntaxError(`YAML value at ${location} contains a cyclic alias`);
    active.add(value);
    const result = value.map((entry, index) => yamlValueToJson(entry, `${location}[${index}]`, active, depth + 1));
    active.delete(value);
    return result;
  }
  if (value instanceof Map) {
    if (active.has(value)) throw new SyntaxError(`YAML value at ${location} contains a cyclic alias`);
    active.add(value);
    const result: JsonObject = {};
    for (const [key, entry] of value) {
      defineJsonProperty(result, String(key), yamlValueToJson(entry, `${location}.${String(key)}`, active, depth + 1));
    }
    active.delete(value);
    return result;
  }
  if (value instanceof Set) {
    if (active.has(value)) throw new SyntaxError(`YAML value at ${location} contains a cyclic alias`);
    active.add(value);
    const result = [...value].map((entry, index) => yamlValueToJson(entry, `${location}[${index}]`, active, depth + 1));
    active.delete(value);
    return result;
  }
  if (isObject(value)) {
    if (active.has(value)) throw new SyntaxError(`YAML value at ${location} contains a cyclic alias`);
    active.add(value);
    const result: JsonObject = {};
    for (const [key, entry] of Object.entries(value)) {
      defineJsonProperty(result, key, yamlValueToJson(entry, `${location}.${key}`, active, depth + 1));
    }
    active.delete(value);
    return result;
  }
  throw new SyntaxError(`YAML value at ${location} cannot be represented as JSON`);
}

class ParquetFileParser implements FileBasedParser {
  readonly format = 'parquet';
  readonly defaultGlobs = ['**/*.parquet', '**/*.PARQUET'];

  validateOptions(options: JsonObject): void {
    if (options.columns !== undefined) {
      const columns = stringArray(options.columns, 'Parquet reader_options.columns');
      if (columns.length === 0 || columns.some((column) => column.trim().length === 0)) {
        throw new ConfigurationError('Parquet reader_options.columns must contain non-empty column names');
      }
      if (new Set(columns).size !== columns.length) {
        throw new ConfigurationError('Parquet reader_options.columns must not contain duplicates');
      }
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    yield* readParquetRecords(context, options);
  }

  async inferSchema(
    context: Omit<FileBasedParserContext, 'file'> & { files: FileBasedFile[] },
  ): Promise<AirbyteJsonSchema> {
    const maxRecords = positiveInteger(
      context.configuration.max_records_for_schema_inference,
      DEFAULT_SCHEMA_SAMPLE_RECORDS,
      'max_records_for_schema_inference',
    );
    const options = readerOptions(context.streamConfig);
    this.validateOptions(options);
    const records: JsonObject[] = [];
    for (const file of context.files) {
      const fileContext: FileBasedParserContext = {
        configuration: context.configuration,
        streamConfig: context.streamConfig,
        file,
        reader: context.reader,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      };
      for await (const record of readParquetRecords(fileContext, options, maxRecords - records.length)) {
        records.push(record);
        if (records.length >= maxRecords) return inferRecordsSchema(records);
      }
    }
    return inferRecordsSchema(records);
  }
}

async function* readParquetRecords(
  context: FileBasedParserContext,
  options: JsonObject,
  maxRecords?: number,
): AsyncGenerator<JsonObject> {
  throwIfAborted(context.signal);
  if (maxRecords !== undefined && maxRecords <= 0) return;
  const [{ parquetMetadataAsync, parquetReadObjects }, { compressors: parquetCompressors }] = await Promise.all([
    import('hyparquet'), import('hyparquet-compressors'),
  ]).catch((error) => rethrowDriverError(error, ['hyparquet', 'hyparquet-compressors']));
  try {
    const file = await createParquetAsyncBuffer(context);
    const metadata = await parquetMetadataAsync(file);
    const columns = options.columns === undefined
      ? undefined
      : stringArray(options.columns, 'Parquet reader_options.columns');
    let rowStart = 0;
    let emitted = 0;
    for (const rowGroup of metadata.row_groups) {
      throwIfAborted(context.signal);
      const rowCount = Number(rowGroup.num_rows);
      const rowEnd = rowStart + rowCount;
      if (!Number.isSafeInteger(rowCount) || rowCount < 0 || !Number.isSafeInteger(rowEnd)) {
        throw new ConfigurationError(`Parquet file ${safeFileUri(context.file.uri)} contains an unsupported row count`);
      }
      const remaining = maxRecords === undefined ? rowCount : maxRecords - emitted;
      const requestedEnd = Math.min(rowEnd, rowStart + remaining);
      if (requestedEnd > rowStart) {
        const rows = await parquetReadObjects({
          file,
          metadata,
          rowStart,
          rowEnd: requestedEnd,
          rowFormat: 'object',
          compressors: parquetCompressors,
          ...(columns === undefined ? {} : { columns }),
        });
        for (const row of rows) {
          throwIfAborted(context.signal);
          yield parquetRowToJsonObject(row, safeFileUri(context.file.uri));
          emitted += 1;
          if (maxRecords !== undefined && emitted >= maxRecords) return;
        }
      }
      rowStart = rowEnd;
    }
  } catch (error) {
    throwIfAborted(context.signal);
    if (error instanceof ConfigurationError || error instanceof SyntaxError) throw error;
    throw new SyntaxError(`Could not parse Parquet records from ${safeFileUri(context.file.uri)}`, { cause: error });
  }
}

async function createParquetAsyncBuffer(context: FileBasedParserContext): Promise<AsyncBuffer> {
  const fileSize = context.file.sizeBytes;
  if (fileSize === undefined || context.reader.readFileRange === undefined) {
    return toArrayBuffer(await readFileBytes(context));
  }

  let fullFileBytes: Promise<Uint8Array> | undefined;
  let rangeReadsSupported = true;
  const readWholeFile = (): Promise<Uint8Array> => {
    fullFileBytes ??= readFileBytes(context).then((bytes) => {
      if (bytes.byteLength !== fileSize) {
        throw new ConfigurationError(`Parquet file ${safeFileUri(context.file.uri)} changed size while it was being read`);
      }
      return bytes;
    });
    return fullFileBytes;
  };

  return {
    byteLength: fileSize,
    async slice(startByte, endByte = fileSize) {
      throwIfAborted(context.signal);
      validateFileByteRange(startByte, endByte, fileSize);
      if (rangeReadsSupported) {
        const bytes = await context.reader.readFileRange!(
          context.configuration,
          context.file,
          startByte,
          endByte,
          context.signal,
        );
        if (bytes !== undefined) {
          if (bytes.byteLength !== endByte - startByte) {
            throw new ConfigurationError(`Parquet file ${safeFileUri(context.file.uri)} returned an incomplete byte range`);
          }
          return toArrayBuffer(bytes);
        }
        rangeReadsSupported = false;
      }
      const bytes = await readWholeFile();
      return toArrayBuffer(bytes.subarray(startByte, endByte));
    },
  };
}

async function readFileBytes(context: FileBasedParserContext): Promise<Uint8Array> {
  return collectByteChunks(
    await context.reader.openFile(context.configuration, context.file, context.signal),
    context.signal,
  );
}

function readFeather(context: FileBasedParserContext, options: JsonObject) {
  const { file, streamConfig } = context;
  const size = fileCompression(file, compressionOptions(streamConfig)) === 'none' ? file.sizeBytes : undefined;
  return featherBatches(context, safeFileUri(file.uri), size, options.columns as string[] | undefined);
}

interface FeatherColumn {
  field: FeatherField;
  index: number;
}

function featherColumns(schema: FeatherSchema, options: JsonObject, file: string): FeatherColumn[] {
  const fields = schema.fields.map((field, index) => ({ field, index }));
  const byName = new Map(fields.map((entry) => [entry.field.name, entry]));
  if (fields.some(({ field }) => !field.name.trim()) || byName.size !== fields.length) {
    throw new ConfigurationError(`Feather file ${file} must contain non-empty, unique column names`);
  }
  if (options.columns === undefined) return fields;
  return stringArray(options.columns, 'Feather reader_options.columns').map((name) => {
    const column = byName.get(name);
    if (!column) throw new ConfigurationError(`Feather file ${file} does not contain column ${name}`);
    return column;
  });
}

function featherDecimal(value: bigint, scale: number): string {
  // Scale is a signed int32. Keep extreme scales exact without allocating a string of that length.
  if (Math.abs(scale) > 1024) return `${value}e${-scale}`;
  if (scale <= 0) return value === 0n ? '0' : value.toString() + '0'.repeat(-scale);
  const digits = (value < 0n ? -value : value).toString().padStart(scale + 1, '0');
  return (value < 0n ? '-' : '') + digits.slice(0, -scale) + '.' + digits.slice(-scale);
}

function featherTimestamp(value: bigint, unit: 's' | 'ms' | 'us' | 'ns'): string {
  const digits = { s: 0, ms: 3, us: 6, ns: 9 }[unit];
  const ticks = 10n ** BigInt(digits);
  // BigInt truncates toward zero. A negative fraction belongs to the previous second.
  const fraction = (value % ticks + ticks) % ticks;
  const time = new Date(Number((value - fraction) / ticks * 1000n)).toISOString();
  return time.slice(0, -5) + (digits ? '.' + fraction.toString().padStart(digits, '0') : '') + 'Z';
}

// Run-end-encoded vectors return the logical child value. Arrow 0.1 only
// exposes the older set of types, so narrow the newer encoding at runtime.
function runValues(type: FeatherType): FeatherField | undefined {
  if (typeof type !== 'object' || !('fields' in type)) return;
  const kind: string = type.kind;
  return kind === 'runEndEncoded' ? type.fields[1] : undefined;
}

function featherValue(value: unknown, type: FeatherType, iso: boolean): JsonValue {
  if (value == null) return null;
  if (type === 'date32') return Number(value) * 86_400_000;
  if (typeof type === 'object') {
    if (type.kind === 'timestamp') {
      if (iso) return featherTimestamp(value as bigint, type.unit);
      return Number(value) * ({ s: 1000, ms: 1, us: 0.001, ns: 0.000001 })[type.unit];
    }
    if (type.kind === 'decimal') return featherDecimal(value as bigint, type.scale);
    if (type.kind === 'struct') {
      return Object.fromEntries(type.fields.map((f) =>
        [f.name, featherValue((value as Record<string, unknown>)[f.name], f.type, iso)]));
    }
    if (type.kind === 'map' && typeof type.child.type === 'object' && type.child.type.kind === 'struct') {
      const [key, item] = type.child.type.fields;
      return Object.fromEntries((value as [unknown, unknown][]).map(([k, v]) =>
        [String(featherValue(k, key!.type, iso)), featherValue(v, item!.type, iso)]));
    }
    if ('child' in type && Array.isArray(value)) return value.map((v) => featherValue(v, type.child.type, iso));
    const run = runValues(type);
    if (run) return featherValue(value, run.type, iso);
  }
  return featherValueToJson(value, 'Arrow column');
}

function featherTypeSchema(field: FeatherField, iso: boolean): JsonObject {
  const { type, nullable } = field;
  const typed = (...kinds: string[]): JsonObject => ({
    type: nullable ? [...kinds, 'null'] : kinds.length > 1 ? kinds : kinds[0]!,
  });
  if (typeof type === 'string') {
    if (type === 'null') return { type: 'null' };
    if (type === 'bool') return typed('boolean');
    if (type === 'int64' || type === 'uint64' || type === 'date64') return typed('integer', 'string');
    if (type === 'date32' || /^u?int/u.test(type)) return typed('integer');
    if (type.startsWith('float')) return { type: ['number', 'null'] };
    return typed('string');
  }
  if (type.kind === 'decimal' || type.kind === 'fixedSizeBinary') return typed('string');
  if (type.kind === 'timestamp') return iso ? { ...typed('string'), format: 'date-time' } : typed('number');
  if (type.kind === 'time' || type.kind === 'duration') return typed('integer', 'string');
  if (type.kind === 'struct') {
    return { ...typed('object'), properties: Object.fromEntries(type.fields.map((f) =>
      [f.name, featherTypeSchema(f, iso)])), additionalProperties: false };
  }
  if (type.kind === 'map' && typeof type.child.type === 'object' && type.child.type.kind === 'struct') {
    return { ...typed('object'), additionalProperties: featherTypeSchema(type.child.type.fields[1]!, iso) };
  }
  if ('child' in type) {
    const limits = type.kind === 'fixedSizeList' ? { minItems: type.size, maxItems: type.size } : {};
    return { ...typed('array'), items: featherTypeSchema(type.child, iso), ...limits };
  }
  const run = runValues(type);
  if (run) return featherTypeSchema({ ...run, nullable: nullable || run.nullable }, iso);
  return {};
}

function featherValueToJson(value: unknown, location: string, depth = 0, active = new Set<object>()): JsonValue {
  if (depth > 64) throw new SyntaxError(`Feather value at ${location} is nested too deeply`);
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') {
    return value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) return Number.isFinite(value.valueOf()) ? value.toISOString() : null;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('base64');
  if (ArrayBuffer.isView(value)) {
    if (value instanceof DataView) {
      return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64');
    }
    return Array.from(value as unknown as ArrayLike<unknown>, (entry, index) =>
      featherValueToJson(entry, `${location}[${index}]`, depth + 1, active));
  }
  if (Array.isArray(value)) {
    if (active.has(value)) throw new SyntaxError(`Feather value at ${location} contains a cycle`);
    active.add(value);
    const result = value.map((entry, index) => featherValueToJson(entry, `${location}[${index}]`, depth + 1, active));
    active.delete(value);
    return result;
  }
  if (value instanceof Map) {
    if (active.has(value)) throw new SyntaxError(`Feather value at ${location} contains a cycle`);
    active.add(value);
    const result: JsonObject = {};
    for (const [key, entry] of value) {
      defineJsonProperty(result, String(key), featherValueToJson(entry, `${location}.${String(key)}`, depth + 1, active));
    }
    active.delete(value);
    return result;
  }
  if (isObject(value)) {
    if (active.has(value)) throw new SyntaxError(`Feather value at ${location} contains a cycle`);
    active.add(value);
    const toJSON = (value as { toJSON?: unknown }).toJSON;
    const source = typeof toJSON === 'function'
      ? (toJSON as () => unknown).call(value)
      : value;
    if (source !== value) {
      const result = featherValueToJson(source, location, depth + 1, active);
      active.delete(value);
      return result;
    }
    const result: JsonObject = {};
    for (const [key, entry] of Object.entries(value)) {
      defineJsonProperty(result, key, featherValueToJson(entry, `${location}.${key}`, depth + 1, active));
    }
    active.delete(value);
    return result;
  }
  throw new SyntaxError(`Feather value at ${location} cannot be represented as JSON`);
}

interface FixedWidthOptions {
  colspecs?: Array<[number, number]>;
  skipRows: number;
  header: number | null;
  names?: string[];
  inferNrows: number;
  encoding: string;
}

function fixedWidthOptions(options: JsonObject): FixedWidthOptions {
  if (options.widths !== undefined && options.colspecs !== undefined) {
    throw new ConfigurationError('Fixed-width reader_options must use widths or colspecs, not both');
  }
  let colspecs: Array<[number, number]> | undefined;
  if (options.widths !== undefined) {
    if (!Array.isArray(options.widths) || options.widths.length === 0) {
      throw new ConfigurationError('Fixed-width reader_options.widths must be a non-empty array');
    }
    let start = 0;
    colspecs = options.widths.map((width, index) => {
      const end = start + positiveInteger(width, 0, `Fixed-width reader_options.widths[${index}]`);
      if (!Number.isSafeInteger(end)) throw new ConfigurationError('Fixed-width column widths are too large');
      const range: [number, number] = [start, end];
      start = end;
      return range;
    });
  } else if (options.colspecs !== undefined) {
    if (!Array.isArray(options.colspecs) || options.colspecs.length === 0) {
      throw new ConfigurationError('Fixed-width reader_options.colspecs must be a non-empty array');
    }
    colspecs = options.colspecs.map((range, index) => {
      if (!Array.isArray(range) || range.length !== 2) {
        throw new ConfigurationError(`Fixed-width reader_options.colspecs[${index}] must contain start and end offsets`);
      }
      const start = nonNegativeInteger(range[0], -1, `Fixed-width reader_options.colspecs[${index}][0]`);
      const end = positiveInteger(range[1], 0, `Fixed-width reader_options.colspecs[${index}][1]`);
      if (start >= end) throw new ConfigurationError('Fixed-width column ranges must have an end after the start');
      return [start, end];
    });
    for (let index = 1; index < colspecs.length; index += 1) {
      if (colspecs[index]![0] < colspecs[index - 1]![1]) {
        throw new ConfigurationError('Fixed-width column ranges must be ordered and non-overlapping');
      }
    }
  }
  const names = options.names === undefined ? undefined : stringArray(options.names, 'Fixed-width reader_options.names');
  if (names !== undefined && (names.length === 0 || names.some((name) => name.trim().length === 0)
    || new Set(names).size !== names.length)) {
    throw new ConfigurationError('Fixed-width reader_options.names must be non-empty and unique');
  }
  const headerValue = options.header === undefined ? (names === undefined ? 0 : null) : options.header;
  const header = headerValue === null ? null : nonNegativeInteger(
    headerValue,
    0,
    'Fixed-width reader_options.header',
  );
  const encoding = stringOption(options.encoding, 'utf-8', 'Fixed-width reader_options.encoding');
  createTextDecoder(encoding, 'Fixed-width input');
  return {
    ...(colspecs === undefined ? {} : { colspecs }),
    skipRows: nonNegativeInteger(options.skip_rows, 0, 'Fixed-width reader_options.skip_rows'),
    header,
    ...(names === undefined ? {} : { names }),
    inferNrows: positiveInteger(options.infer_nrows, 100, 'Fixed-width reader_options.infer_nrows'),
    encoding,
  };
}

async function* readFixedWidthRecords(
  context: FileBasedParserContext,
  options: JsonObject,
  maxRecords?: number,
): AsyncGenerator<JsonObject> {
  throwIfAborted(context.signal);
  if (maxRecords !== undefined && maxRecords <= 0) return;
  const parsed = fixedWidthOptions(options);
  const lineIterator = readTextLines(context, parsed.encoding);
  try {
    for (let skipped = 0; skipped < parsed.skipRows; skipped += 1) {
      if ((await lineIterator.next()).done) return;
    }

    const prefix: string[] = [];
    let nonBlankCount = 0;
    const sampleTarget = parsed.colspecs === undefined
      ? Math.max(parsed.inferNrows, parsed.header === null ? 0 : parsed.header + 1)
      : parsed.header === null ? 0 : parsed.header + 1;
    while (nonBlankCount < sampleTarget) {
      const next = await lineIterator.next();
      if (next.done) break;
      prefix.push(next.value);
      if (next.value.trim().length > 0) nonBlankCount += 1;
    }

    const nonBlankPrefix = prefix.filter((line) => line.trim().length > 0);
    const colspecs = parsed.colspecs ?? inferFixedWidthColspecs(nonBlankPrefix, safeFileUri(context.file.uri));
    const headerLine = parsed.header === null ? undefined : nonBlankPrefix[parsed.header];
    if (parsed.header !== null && headerLine === undefined) {
      throw new ConfigurationError(`Fixed-width file ${safeFileUri(context.file.uri)} does not contain header row ${parsed.header}`);
    }
    const columns = parsed.names ?? (headerLine === undefined
      ? generatedColumns(colspecs.length)
      : fixedWidthColumnNames(headerLine, colspecs));
    validateFixedWidthColumnNames(columns, colspecs.length, safeFileUri(context.file.uri));

    let emitted = 0;
    const dataPrefix = parsed.header === null ? nonBlankPrefix : nonBlankPrefix.slice(parsed.header + 1);
    for (const line of dataPrefix) {
      throwIfAborted(context.signal);
      const record = fixedWidthRecord(line, colspecs, columns, safeFileUri(context.file.uri));
      if (record === undefined) continue;
      yield record;
      emitted += 1;
      if (maxRecords !== undefined && emitted >= maxRecords) return;
    }
    while (true) {
      throwIfAborted(context.signal);
      const next = await lineIterator.next();
      if (next.done) return;
      const record = fixedWidthRecord(next.value, colspecs, columns, safeFileUri(context.file.uri));
      if (record === undefined) continue;
      yield record;
      emitted += 1;
      if (maxRecords !== undefined && emitted >= maxRecords) return;
    }
  } finally {
    await lineIterator.return(undefined);
  }
}

function inferFixedWidthColspecs(lines: string[], file: string): Array<[number, number]> {
  let width = 0;
  for (const line of lines) width = Math.max(width, line.length);
  const occupied = new Uint8Array(width);
  for (const line of lines) {
    for (let index = 0; index < line.length; index += 1) {
      if (line[index] !== ' ' && line[index] !== '\t') occupied[index] = 1;
    }
  }
  const colspecs: Array<[number, number]> = [];
  let start: number | undefined;
  for (let index = 0; index <= occupied.length; index += 1) {
    if (index < occupied.length && occupied[index] === 1) {
      start ??= index;
    } else if (start !== undefined) {
      colspecs.push([start, index]);
      start = undefined;
    }
  }
  if (colspecs.length === 0) throw new ConfigurationError(`Fixed-width file ${file} has no detectable columns`);
  return colspecs;
}

function fixedWidthColumnNames(line: string, colspecs: Array<[number, number]>): string[] {
  return colspecs.map(([start, end]) => line.slice(start, end).trim());
}

function validateFixedWidthColumnNames(columns: string[], expected: number, file: string): void {
  if (columns.length !== expected || columns.some((column) => column.trim().length === 0)
    || new Set(columns).size !== columns.length) {
    throw new ConfigurationError(`Fixed-width file ${file} requires ${expected} non-empty, unique column names`);
  }
}

function fixedWidthRecord(
  line: string,
  colspecs: Array<[number, number]>,
  columns: string[],
  file: string,
): JsonObject | undefined {
  if (line.trim().length === 0) return undefined;
  const lastEnd = colspecs.at(-1)?.[1] ?? 0;
  if (line.slice(lastEnd).trim().length > 0) {
    throw new SyntaxError(`Fixed-width row in ${file} contains data beyond the configured columns`);
  }
  const record: JsonObject = {};
  for (const [index, [start, end]] of colspecs.entries()) {
    const value = line.slice(start, end).trim();
    defineJsonProperty(record, columns[index]!, value.length === 0 ? null : fixedWidthValue(value));
  }
  return record;
}

function fixedWidthValue(value: string): JsonValue {
  if (/^[+-]?\d+$/u.test(value)) {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value;
  }
  if (/^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/u.test(value)) {
    const number = Number(value);
    if (Number.isFinite(number)) return number;
  }
  return value;
}

async function* readTextLines(context: FileBasedParserContext, encoding: string): AsyncGenerator<string> {
  const decoder = createTextDecoder(encoding, safeFileUri(context.file.uri));
  let buffer = '';
  const stream = await context.reader.openFile(context.configuration, context.file, context.signal);
  for await (const chunk of stream) {
    throwIfAborted(context.signal);
    buffer += decodeText(decoder, chunk, safeFileUri(context.file.uri));
    let newline = buffer.indexOf('\n');
    while (newline >= 0) {
      const line = buffer.slice(0, newline).replace(/\r$/u, '');
      yield line;
      buffer = buffer.slice(newline + 1);
      newline = buffer.indexOf('\n');
    }
  }
  buffer += decodeText(decoder, new Uint8Array(), safeFileUri(context.file.uri), true);
  if (buffer.length > 0) yield buffer.replace(/\r$/u, '');
}

function validateColumnSelection(value: unknown, label: string): void {
  if (value === undefined) return;
  const columns = stringArray(value, label);
  if (columns.length === 0 || columns.some((column) => column.trim().length === 0)) {
    throw new ConfigurationError(`${label} must contain non-empty column names`);
  }
  if (new Set(columns).size !== columns.length) throw new ConfigurationError(`${label} must not contain duplicates`);
}

function parquetRowToJsonObject(row: Record<string, unknown>, file: string): JsonObject {
  const result: JsonObject = {};
  for (const [key, value] of Object.entries(row)) {
    defineJsonProperty(result, key, parquetValueToJson(value, `${file}.${key}`));
  }
  return result;
}

function parquetValueToJson(value: unknown, location: string, depth = 0): JsonValue {
  if (depth > 64) throw new SyntaxError(`Parquet value at ${location} is nested too deeply`);
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'bigint') {
    return value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) return Number.isFinite(value.valueOf()) ? value.toISOString() : null;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('base64');
  if (ArrayBuffer.isView(value)) {
    if (value instanceof DataView) {
      return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64');
    }
    return Array.from(value as unknown as ArrayLike<unknown>, (entry, index) =>
      parquetValueToJson(entry, `${location}[${index}]`, depth + 1));
  }
  if (Array.isArray(value)) {
    return value.map((entry, index) => parquetValueToJson(entry, `${location}[${index}]`, depth + 1));
  }
  if (value instanceof Map) {
    const result: JsonObject = {};
    for (const [key, entry] of value) {
      defineJsonProperty(result, String(key), parquetValueToJson(entry, `${location}.${String(key)}`, depth + 1));
    }
    return result;
  }
  if (isObject(value)) {
    const result: JsonObject = {};
    for (const [key, entry] of Object.entries(value)) {
      defineJsonProperty(result, key, parquetValueToJson(entry, `${location}.${key}`, depth + 1));
    }
    return result;
  }
  throw new SyntaxError(`Parquet value at ${location} cannot be represented as JSON`);
}

function compileStreamConfigs(
  configuration: JsonObject,
  parsers: ReadonlyMap<string, FileBasedParser>,
  fileTransferMode = false,
  supportsUrls = true,
): CompiledFileBasedStreamConfig[] {
  fileCheckpointInterval(configuration);
  if (!Array.isArray(configuration.streams) || configuration.streams.length === 0) {
    throw new ConfigurationError('FileBasedSource streams must be a non-empty array');
  }
  const result: CompiledFileBasedStreamConfig[] = configuration.streams.map((raw, index) => {
    const stream = asJsonObject(raw, `streams[${index}]`);
    const name = requiredString(stream, 'name', `streams[${index}]`);
    const format = requiredString(stream, 'format', `streams[${index}]`);
    const parser = parsers.get(format);
    if (!fileTransferMode && parser === undefined) {
      throw new ConfigurationError(`No file parser is registered for format ${format}`);
    }
    const namespace = stream.namespace;
    if (namespace !== undefined && typeof namespace !== 'string') {
      throw new ConfigurationError(`streams[${index}].namespace must be a string`);
    }
    const options = fileTransferMode ? {} : readerOptions(stream);
    const compression = fileTransferMode ? undefined : compressionOptions(stream);
    if (!fileTransferMode) configuredUserSchema(stream.user_schema, `streams[${index}].user_schema`);
    const defaultPatterns = fileTransferMode
      ? ['**/*']
      : parser?.defaultGlobs === undefined
        ? undefined
        : compressionGlobs(parser.defaultGlobs, compression!.compression);
    const urls = stream.urls === undefined ? undefined : stringArray(stream.urls, `streams[${index}].urls`);
    if (urls !== undefined && stream.globs !== undefined) {
      throw new ConfigurationError(`streams[${index}] cannot combine URLs and globs`);
    }
    if (urls !== undefined && !supportsUrls) {
      throw new ConfigurationError(`streams[${index}].urls is not supported by this file reader`);
    }
    const globs = stream.globs === undefined
      ? (urls !== undefined || defaultPatterns === undefined ? undefined : [...defaultPatterns])
      : stringArray(stream.globs, `streams[${index}].globs`);
    if (globs === undefined && urls === undefined) {
      throw new ConfigurationError(`streams[${index}] must include globs or urls for format ${format}`);
    }
    if (globs !== undefined && (globs.length === 0 || globs.some((pattern) => pattern.trim().length === 0))) {
      throw new ConfigurationError(`streams[${index}].globs must contain at least one non-empty pattern`);
    }
    if (urls !== undefined && (urls.length === 0 || urls.some((url) => url.trim().length === 0))) {
      throw new ConfigurationError(`streams[${index}].urls must contain at least one non-empty URL`);
    }
    parser?.validateOptions(options);
    return {
      ...stream,
      name,
      format,
      ...(globs === undefined ? {} : { globs }),
      ...(urls === undefined ? {} : { urls }),
      ...(namespace === undefined ? {} : { namespace }),
    };
  });
  const descriptors = result.map((stream) => descriptorKey(
    requiredString(stream, 'name', 'stream'),
    optionalString(stream.namespace),
  ));
  if (new Set(descriptors).size !== descriptors.length) {
    throw new ConfigurationError('FileBasedSource stream names and namespaces must be unique');
  }
  return result;
}

async function collectFiles(
  reader: FileBasedStreamReader,
  configuration: JsonObject,
  streamConfig: JsonObject,
  signal?: AbortSignal,
): Promise<FileBasedFile[]> {
  const iterable = await reader.listFiles(configuration, streamConfig, signal);
  const files: FileBasedFile[] = [];
  const seen = new Set<string>();
  for await (const file of iterable) {
    throwIfAborted(signal);
    if (!isObject(file) || typeof file.uri !== 'string' || file.uri.trim().length === 0 || typeof file.relativePath !== 'string'
      || file.relativePath.length === 0 || typeof file.name !== 'string' || file.name.length === 0) {
      throw new ConfigurationError('FileBasedStreamReader returned invalid file metadata');
    }
    if (typeof file.modifiedAt !== 'string' || !Number.isFinite(Date.parse(file.modifiedAt))) {
      throw new ConfigurationError(`File ${safeFileUri(file.uri)} modifiedAt must be a valid datetime`);
    }
    if (file.modifiedAtReliable !== undefined && typeof file.modifiedAtReliable !== 'boolean') {
      throw new ConfigurationError(`File ${safeFileUri(file.uri)} modifiedAtReliable must be a boolean`);
    }
    if (file.version !== undefined && typeof file.version !== 'string') {
      throw new ConfigurationError(`File ${safeFileUri(file.uri)} version must be a string`);
    }
    if (file.versionReliable !== undefined && typeof file.versionReliable !== 'boolean') {
      throw new ConfigurationError(`File ${safeFileUri(file.uri)} versionReliable must be a boolean`);
    }
    if (file.sizeBytes !== undefined && (!Number.isSafeInteger(file.sizeBytes) || file.sizeBytes < 0)) {
      throw new ConfigurationError(`File ${safeFileUri(file.uri)} sizeBytes must be a non-negative integer`);
    }
    if (seen.has(file.uri)) continue;
    seen.add(file.uri);
    files.push({ ...file, modifiedAt: new Date(file.modifiedAt).toISOString() });
  }
  return files.sort(compareFiles);
}

function readerOptions(streamConfig: JsonObject): JsonObject {
  return streamConfig.reader_options === undefined
    ? {}
    : asJsonObject(streamConfig.reader_options, `stream ${String(streamConfig.name)} reader_options`);
}

function configuredUserSchema(value: unknown, label: string): AirbyteJsonSchema | undefined {
  if (value === undefined) return undefined;
  const schemaDefinition = asJsonObject(value, label);
  const properties: JsonObject = {};
  const supportedTypes = new Set(['string', 'number', 'integer', 'object', 'array', 'boolean', 'null']);
  for (const [name, fieldSchema] of Object.entries(schemaDefinition)) {
    if (typeof fieldSchema === 'string') {
      if (!supportedTypes.has(fieldSchema)) {
        throw new ConfigurationError(`${label}.${name} has an unsupported JSON type: ${fieldSchema}`);
      }
      defineJsonProperty(properties, name, { type: fieldSchema });
    } else if (isJsonObject(fieldSchema)) {
      defineJsonProperty(properties, name, fieldSchema);
    } else {
      throw new ConfigurationError(`${label}.${name} must be a JSON type name or schema object`);
    }
  }
  return { type: 'object', properties, additionalProperties: true };
}

function compareFiles(left: FileBasedFile, right: FileBasedFile): number {
  return Date.parse(left.modifiedAt) - Date.parse(right.modifiedAt)
    || left.uri.localeCompare(right.uri);
}

function csvRowToRecord(
  row: string[],
  columns: string[] | undefined,
  configuredColumns: string[] | undefined,
  headerResolved: boolean,
  hasHeader: boolean,
  file: string,
  nullValues: Set<string>,
  trueValues: Set<string>,
  falseValues: Set<string>,
  stringsCanBeNull: boolean,
  ignoreFieldMismatch: boolean,
): { columns: string[]; data?: JsonObject } | undefined {
  if (!headerResolved && hasHeader) {
    return isBlankRow(row) ? undefined : { columns: validateColumns(row, file) };
  }
  const resolvedColumns = columns ?? configuredColumns ?? generatedColumns(row.length);
  if (row.length > resolvedColumns.length) {
    if (ignoreFieldMismatch) return undefined;
    throw new SyntaxError(`CSV row in ${file} has more values than its ${resolvedColumns.length} columns`);
  }
  const data: JsonObject = {};
  for (const [index, column] of resolvedColumns.entries()) {
    const value = row[index];
    const result = value === undefined
      || stringsCanBeNull && nullValues.has(value)
      ? null
      : trueValues.has(value)
        ? true
        : falseValues.has(value)
          ? false
          : value;
    defineJsonProperty(data, column, result);
  }
  return { columns: resolvedColumns, data };
}

function inferRecordsSchema(records: JsonObject[], depth = 0): AirbyteJsonSchema {
  const properties: JsonObject = {};
  const allKeys = [...new Set(records.flatMap((record) => Object.keys(record)))].sort();
  for (const key of allKeys) {
    const values = records.map((record) => Object.hasOwn(record, key) ? record[key] : null);
    defineJsonProperty(properties, key, inferValueSchema(values, depth));
  }
  return { type: 'object', properties, additionalProperties: true };
}

function inferValueSchema(values: unknown[], depth = 0): JsonObject {
  if (values.length === 0 || depth > 32) return {};
  const nonNull = values.filter((value) => value !== null && value !== undefined);
  const nullable = nonNull.length !== values.length;
  const types = new Set(nonNull.map(jsonType));
  if (types.has('integer') && types.has('number')) {
    types.delete('integer');
    types.add('number');
  }
  if (types.size === 0) return { type: 'null' };
  if (types.size === 1) {
    const type = [...types][0]!;
    if (type === 'object') {
      const objects = nonNull.filter(isJsonObject);
      const nested = inferRecordsSchema(objects, depth + 1);
      return nullable ? { ...nested, type: ['object', 'null'] } : nested;
    }
    if (type === 'array') {
      const arrays = nonNull.filter(Array.isArray) as unknown[][];
      const items = arrays.flat();
      const schema = { type: 'array', items: inferValueSchema(items, depth + 1) } as JsonObject;
      return nullable ? { ...schema, type: ['array', 'null'] } : schema;
    }
    const schema: JsonObject = { type };
    return nullable ? { ...schema, type: [type, 'null'] } : schema;
  }
  const variants: JsonObject[] = [];
  for (const type of types) {
    const matching = nonNull.filter((value) => jsonType(value) === type
      || type === 'number' && jsonType(value) === 'integer');
    variants.push(inferValueSchema(matching, depth));
  }
  if (nullable) variants.push({ type: 'null' });
  return { anyOf: variants };
}

function jsonType(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'string') return 'string';
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number';
  if (Array.isArray(value)) return 'array';
  if (isObject(value)) return 'object';
  return 'string';
}

function addFileMetadataSchema(schema: AirbyteJsonSchema): void {
  if (!isJsonObject(schema.properties)) schema.properties = {};
  defineJsonProperty(schema.properties, FILE_URL_FIELD, { type: 'string' });
  defineJsonProperty(schema.properties, FILE_CURSOR_FIELD, { type: 'string', format: 'date-time' });
}

function addFileMetadata(record: JsonObject, file: FileBasedFile): JsonObject {
  const result = structuredClone(record);
  defineJsonProperty(result, FILE_URL_FIELD, fileIdentityUri(file.uri));
  defineJsonProperty(result, FILE_CURSOR_FIELD, file.modifiedAt);
  return result;
}

export function fileFingerprint(file: FileBasedFile): string {
  const metadata = [file.version ?? null, file.modifiedAt, file.sizeBytes ?? null, file.name, file.relativePath];
  return `sha256:${createHash('sha256').update(JSON.stringify(metadata)).digest('hex')}`;
}

export function fileReaderFingerprint(settings: JsonObject): string {
  return createHash('sha256').update(JSON.stringify(canonicalFileSettings(settings))).digest('hex');
}

function canonicalFileSettings(value: JsonValue): JsonValue {
  if (Array.isArray(value)) return value.map(canonicalFileSettings);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonicalFileSettings(value[key]!)]));
  }
  return value;
}

export interface FileHistory {
  files: Map<string, { fingerprint: string; modifiedAt?: string }>;
  lastModifiedAt?: string;
  lastFileUri?: string;
}

export function fileCheckpointInterval(configuration: JsonObject): number {
  return positiveInteger(configuration.checkpoint_interval_files, DEFAULT_FILE_CHECKPOINT_INTERVAL, 'checkpoint_interval_files');
}

export class FileHistoryCheckpoint {
  private readonly history: FileHistory;
  private pending = 0;
  private emitted = false;

  constructor(
    private readonly name: string,
    private readonly namespace: string | undefined,
    state: JsonObject,
    files: readonly FileBasedFile[],
    private readonly interval: number,
    private readonly readerFingerprint?: string,
  ) {
    positiveInteger(interval, DEFAULT_FILE_CHECKPOINT_INTERVAL, 'checkpoint_interval_files');
    this.history = readFileHistory(state);
    if (readerFingerprint !== undefined) {
      const previous = state.reader_sha256;
      if (previous !== undefined && (typeof previous !== 'string' || !/^[a-f0-9]{64}$/u.test(previous))) {
        throw new ConfigurationError(`File checkpoint for ${name} is invalid. Reset the stream before syncing again.`);
      }
      if ((previous !== undefined && previous !== readerFingerprint)
        || (previous === undefined && this.history.files.size > 0)) {
        throw new ConfigurationError(`File reader settings changed or are unverified for ${name}. Reset the stream before syncing again.`);
      }
    }
    const listed = new Set(files.map((file) => fileIdentityUri(file.uri)));
    for (const uri of this.history.files.keys()) {
      if (!listed.has(uri)) this.history.files.delete(uri);
    }
  }

  changed(file: FileBasedFile, fingerprint = fileFingerprint(file)): boolean {
    if (file.modifiedAtReliable === false
      && (file.versionReliable === false || !file.version?.trim())) return true;
    return this.history.files.get(fileIdentityUri(file.uri))?.fingerprint !== fingerprint;
  }

  matchesFingerprint(file: FileBasedFile, fingerprint: string): boolean {
    return this.history.files.get(fileIdentityUri(file.uri))?.fingerprint === fingerprint;
  }

  complete(file: FileBasedFile, fingerprint = fileFingerprint(file)): AirbyteMessage | undefined {
    this.history.files.set(fileIdentityUri(file.uri), { fingerprint, modifiedAt: file.modifiedAt });
    updateFileHistoryWatermark(this.history, file);
    this.pending += 1;
    return this.pending >= this.interval ? this.emit() : undefined;
  }

  finish(): AirbyteMessage | undefined {
    return this.pending > 0 || !this.emitted ? this.emit() : undefined;
  }

  private emit(): AirbyteMessage {
    this.pending = 0;
    this.emitted = true;
    return streamStateMessage(
      this.name, this.namespace, this.history.files, this.history.lastModifiedAt, this.history.lastFileUri,
      this.readerFingerprint,
    );
  }
}

export function readFileHistory(state: JsonObject): FileHistory {
  const invalid = (): never => {
    throw new ConfigurationError('File checkpoint is invalid. Reset the stream before syncing again.');
  };
  if (state.files !== undefined && !isJsonObject(state.files)
    || state.files === undefined && state.reader_sha256 !== undefined
    || state.last_modified_at !== undefined && (typeof state.last_modified_at !== 'string'
      || !Number.isFinite(Date.parse(state.last_modified_at)))
    || state.last_file_uri !== undefined && (typeof state.last_file_uri !== 'string'
      || state.last_file_uri.trim().length === 0)) invalid();
  const history: FileHistory = { files: new Map() };
  const lastModifiedAt = optionalString(state.last_modified_at);
  const savedLastFileUri = optionalString(state.last_file_uri);
  const lastFileUri = savedLastFileUri === undefined ? undefined : storedFileIdentityUri(savedLastFileUri);
  if (lastModifiedAt !== undefined) history.lastModifiedAt = lastModifiedAt;
  if (lastFileUri !== undefined) history.lastFileUri = lastFileUri;
  if (isJsonObject(state.files)) {
    for (const [path, value] of Object.entries(state.files)) {
      if (path.trim().length === 0 || !isJsonObject(value) || typeof value.fingerprint !== 'string'
        || value.fingerprint.trim().length === 0
        || value.fingerprint.startsWith('sha256:') && !/^sha256:[a-f0-9]{64}$/u.test(value.fingerprint)
        || value.modified_at !== undefined && (typeof value.modified_at !== 'string'
          || !Number.isFinite(Date.parse(value.modified_at)))) return invalid();
      const uri = storedFileIdentityUri(path);
      if (history.files.has(uri)) invalid();
      const modifiedAt = optionalString(value.modified_at);
      history.files.set(uri, {
        fingerprint: value.fingerprint,
        ...(modifiedAt === undefined ? {} : { modifiedAt }),
      });
    }
  }
  return history;
}

/** @deprecated Use FileHistoryCheckpoint to track changes across the current listing. */
export function isAtOrBeforeWatermark(
  file: FileBasedFile,
  lastModifiedAt?: string,
  lastFileUri?: string,
): boolean {
  if (file.modifiedAtReliable === false || lastModifiedAt === undefined) return false;
  const comparison = Date.parse(file.modifiedAt) - Date.parse(lastModifiedAt);
  return comparison < 0 || comparison === 0
    && lastFileUri !== undefined
    && fileIdentityUri(file.uri).localeCompare(storedFileIdentityUri(lastFileUri)) <= 0;
}

export function updateFileHistoryWatermark(history: FileHistory, file: FileBasedFile): void {
  if (file.modifiedAtReliable === false) return;
  const uri = fileIdentityUri(file.uri);
  if (history.lastModifiedAt === undefined
    || Date.parse(file.modifiedAt) > Date.parse(history.lastModifiedAt)
    || Date.parse(file.modifiedAt) === Date.parse(history.lastModifiedAt)
      && (history.lastFileUri === undefined || uri.localeCompare(storedFileIdentityUri(history.lastFileUri)) > 0)) {
    history.lastModifiedAt = file.modifiedAt;
    history.lastFileUri = uri;
  }
}

/** @deprecated Use FileHistoryCheckpoint to retain fingerprints for listed files. */
export function pruneFileHistory(files: Map<string, { fingerprint: string; modifiedAt?: string }>): void {
  if (files.size <= MAX_FILE_HISTORY) return;
  const oldest = [...files.entries()].sort((left, right) => {
    const leftTime = left[1].modifiedAt === undefined ? Number.NEGATIVE_INFINITY : Date.parse(left[1].modifiedAt);
    const rightTime = right[1].modifiedAt === undefined ? Number.NEGATIVE_INFINITY : Date.parse(right[1].modifiedAt);
    return leftTime - rightTime || left[0].localeCompare(right[0]);
  });
  for (const [path] of oldest.slice(0, files.size - MAX_FILE_HISTORY)) files.delete(path);
}

export function streamStateMessage(
  name: string,
  namespace: string | undefined,
  files: Map<string, { fingerprint: string; modifiedAt?: string }>,
  lastModifiedAt?: string,
  lastFileUri?: string,
  readerFingerprint?: string,
): AirbyteMessage {
  const serializedFiles: JsonObject = {};
  for (const [path, file] of files) {
    defineJsonProperty(serializedFiles, storedFileIdentityUri(path), {
      fingerprint: file.fingerprint,
      ...(file.modifiedAt === undefined ? {} : { modified_at: file.modifiedAt }),
    });
  }
  const streamState: JsonObject = { files: serializedFiles };
  if (lastModifiedAt !== undefined) streamState.last_modified_at = lastModifiedAt;
  if (lastFileUri !== undefined) streamState.last_file_uri = storedFileIdentityUri(lastFileUri);
  if (readerFingerprint !== undefined) streamState.reader_sha256 = readerFingerprint;
  return {
    type: 'STATE',
    state: {
      type: 'STREAM',
      stream: {
        stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
        stream_state: streamState,
      },
    },
  };
}

function createTextDecoder(encoding: string, file: string): TextDecoder {
  try {
    return new TextDecoder(encoding, { fatal: true });
  } catch (error) {
    throw new ConfigurationError(`File ${file} encoding ${encoding} is not supported`, { cause: error });
  }
}

function decodeText(decoder: TextDecoder, chunk: Uint8Array, file: string, final = false): string {
  try {
    return decoder.decode(chunk, { stream: !final });
  } catch (error) {
    throw new SyntaxError(`File ${file} could not be decoded with the configured encoding`, { cause: error });
  }
}

function defineJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, { value, enumerable: true, configurable: true, writable: true });
}

function generatedColumns(count: number): string[] {
  return Array.from({ length: count }, (_, index) => `column_${index + 1}`);
}

function validateColumns(columns: string[], file: string): string[] {
  if (columns.length === 0 || columns.some((column) => column.trim().length === 0)) {
    throw new ConfigurationError(`CSV file ${file} has an empty column name`);
  }
  if (new Set(columns).size !== columns.length) {
    throw new ConfigurationError(`CSV file ${file} contains duplicate column names`);
  }
  return [...columns];
}

function isBlankRow(row: string[]): boolean {
  return row.every((field) => field.trim().length === 0);
}

function descriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function validateRelativeGlob(pattern: string): void {
  if (isAbsolute(pattern) || pattern.split(/[\\/]/u).some((part) => part === '..') || pattern.includes('\0')) {
    throw new ConfigurationError(`Local file glob must stay inside its base directory: ${pattern}`);
  }
}

function isInside(root: string, path: string): boolean {
  const relativePath = relative(resolve(root), resolve(path));
  return relativePath === '' || relativePath !== '..'
    && !relativePath.startsWith(`..${sep}`)
    && !isAbsolute(relativePath);
}

function stringArray(value: unknown, name: string, fallback?: string[]): string[] {
  if (value === undefined && fallback !== undefined) return [...fallback];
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

function positiveInteger(value: unknown, fallback: number, name: string): number {
  const result = value ?? fallback;
  if (typeof result !== 'number' || !Number.isSafeInteger(result) || result < 1) {
    throw new ConfigurationError(`${name} must be a positive integer`);
  }
  return result;
}

function nonNegativeInteger(value: unknown, fallback: number, name: string): number {
  const result = value ?? fallback;
  if (typeof result !== 'number' || !Number.isSafeInteger(result) || result < 0) {
    throw new ConfigurationError(`${name} must be a non-negative integer`);
  }
  return result;
}

function parseOptionalDatetime(value: unknown, name: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a datetime string`);
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) throw new ConfigurationError(`${name} must be a valid datetime string`);
  return parsed;
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value;
}

function toJsonObject(value: Record<string, unknown>, source: string): JsonObject {
  const result: JsonObject = {};
  for (const [key, child] of Object.entries(value)) {
    if (child === undefined) continue;
    defineJsonProperty(result, key, toJsonValue(child, source));
  }
  return result;
}

function toJsonValue(value: unknown, source: string): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new SyntaxError(`Avro value in ${source} is not a finite JSON number`);
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (Array.isArray(value)) return value.map((child) => child === undefined ? null : toJsonValue(child, source));
  if (isObject(value)) return toJsonObject(value, source);
  throw new SyntaxError(`Avro value in ${source} cannot be represented as JSON`);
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

function isMissingPath(error: unknown): boolean {
  return isObject(error) && error.code === 'ENOENT';
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function fileIdentityUri(value: string): string {
  if (!/^https?:/iu.test(value)) return value;
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new ConfigurationError('File reader returned an invalid HTTP file URL');
  }
  const safe = safeFileUri(value);
  if (!url.search && !url.hash && !url.username && !url.password) return safe;
  // Keep query values out of checkpoints while preserving distinct file identities.
  const digest = createHash('sha256').update(url.href).digest('hex');
  return `${safe}#sha256=${digest}`;
}

function storedFileIdentityUri(value: string): string {
  const match = /^(https?:\/\/[^?#]+)#sha256=([a-f0-9]{64})$/iu.exec(value);
  if (match !== null && safeFileUri(match[1]!) === match[1]) return value;
  return fileIdentityUri(value);
}

function safeFileUri(value: string): string {
  if (!/^https?:/iu.test(value)) return value;
  try {
    const url = new URL(value);
    url.username = '';
    url.password = '';
    url.search = '';
    url.hash = '';
    return url.toString();
  } catch {
    return 'HTTP file URL';
  }
}

function parseHttpsFileUrl(value: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch (error) {
    throw new ConfigurationError('HTTPS file URL is invalid', { cause: error });
  }
  if (url.protocol !== 'https:' || url.username.length > 0 || url.password.length > 0) {
    throw new ConfigurationError('HTTPS file URLs must use HTTPS and must not include embedded credentials');
  }
  return url;
}

function httpFileRequestHeaders(configuration: JsonObject): Headers {
  const headers = new Headers();
  const userAgent = optionalString(configuration.user_agent);
  if (userAgent !== undefined) {
    if (userAgent.trim().length === 0 || /[\r\n]/u.test(userAgent)) {
      throw new ConfigurationError('user_agent must be a non-empty single-line value');
    }
    try {
      headers.set('user-agent', userAgent);
    } catch (error) {
      throw new ConfigurationError(`user_agent is invalid: ${errorMessage(error)}`, { cause: error });
    }
  }
  return headers;
}

function httpsFileReadHeaders(configuration: JsonObject, file: FileBasedFile): Headers {
  const headers = httpFileRequestHeaders(configuration);
  if (file.version !== undefined && isStrongHttpEtag(file.version)) {
    headers.set('if-match', file.version);
  } else if (file.modifiedAtReliable !== false) {
    headers.set('if-unmodified-since', new Date(file.modifiedAt).toUTCString());
  }
  return headers;
}

function isStrongHttpEtag(value: string): boolean {
  return /^"[\x21\x23-\x7e\x80-\xff]*"$/u.test(value);
}

async function validateHttpsFileVersion(response: Response, file: FileBasedFile): Promise<void> {
  const version = response.headers.get('etag');
  const modified = response.headers.get('last-modified');
  const changed = response.status === 412 || response.ok && (
    file.version !== undefined && version !== null && file.version !== version
    || file.modifiedAtReliable !== false && modified !== null
      && Date.parse(modified) !== Date.parse(file.modifiedAt)
  );
  if (changed) {
    await cancelResponseBody(response);
    throw new ConfigurationError(`HTTPS file ${safeFileUri(file.uri)} changed during the sync; retry with a fresh listing`);
  }
}

function validateHttpsResponseUrl(response: Response, requestUrl: string): void {
  if (response.url.length > 0) {
    let responseUrl: URL;
    try {
      responseUrl = new URL(response.url);
    } catch (error) {
      throw new ConfigurationError(`HTTPS file ${safeFileUri(requestUrl)} returned an invalid response URL`, { cause: error });
    }
    if (responseUrl.protocol !== 'https:' || responseUrl.username.length > 0 || responseUrl.password.length > 0) {
      throw new ConfigurationError(`HTTPS file ${safeFileUri(requestUrl)} redirected to an invalid or non-HTTPS URL`);
    }
  }
}

async function fetchHttpsResponse(
  fetcher: typeof fetch,
  initialUrl: URL,
  init: RequestInit,
): Promise<Response> {
  let url = initialUrl;
  for (let redirects = 0; redirects <= 10; redirects += 1) {
    const response = await fetcher(url.href, { ...init, redirect: 'manual' });
    const location = response.headers.get('location');
    if (!HTTPS_REDIRECT_STATUSES.has(response.status) || location === null) return response;
    if (redirects === 10) {
      await cancelResponseBody(response);
      throw new ConfigurationError(`HTTPS file ${safeFileUri(initialUrl.href)} exceeded the redirect limit`);
    }
    let nextUrl: URL;
    try {
      nextUrl = new URL(location, url);
    } catch (error) {
      await cancelResponseBody(response);
      throw new ConfigurationError(`HTTPS file ${safeFileUri(initialUrl.href)} returned an invalid redirect URL`, { cause: error });
    }
    try {
      parseHttpsFileUrl(nextUrl.href);
    } catch (error) {
      await cancelResponseBody(response);
      throw new ConfigurationError(`HTTPS file ${safeFileUri(initialUrl.href)} redirected to an invalid or non-HTTPS URL`, { cause: error });
    }
    await cancelResponseBody(response);
    url = nextUrl;
  }
  throw new ConfigurationError(`HTTPS file ${safeFileUri(initialUrl.href)} exceeded the redirect limit`);
}

async function cancelResponseBody(response: Response): Promise<void> {
  if (response.body !== null) await response.body.cancel().catch(() => undefined);
}

function contentLength(value: string | null): number | undefined {
  if (value === null || !/^\d+$/u.test(value)) return undefined;
  const size = Number(value);
  return Number.isSafeInteger(size) ? size : undefined;
}

function contentRangeSize(value: string | null): number | undefined {
  return parseByteContentRange(value)?.total;
}

function parseByteContentRange(
  value: string | null,
): { start: number; end: number; total?: number } | undefined {
  const match = value?.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/iu);
  if (match?.[1] === undefined || match[2] === undefined || match[3] === undefined) return undefined;
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = match[3] === '*' ? undefined : contentLength(match[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start
    || match[3] !== '*' && total === undefined) return undefined;
  return { start, end, ...(total === undefined ? {} : { total }) };
}

function validateFileByteRange(startByte: number, endByte: number, sizeBytes: number): void {
  if (!Number.isSafeInteger(startByte) || !Number.isSafeInteger(endByte)
    || startByte < 0 || endByte < startByte || endByte > sizeBytes) {
    throw new ConfigurationError('File byte range is outside the known file size');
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
      throw new ConfigurationError('File data is too large to represent in memory');
    }
    parts.push(chunk);
    length += chunk.byteLength;
  }
  if (expectedLength !== undefined && length !== expectedLength) {
    throw new ConfigurationError(`File range returned ${length} bytes; expected ${expectedLength}`);
  }
  const result = new Uint8Array(length);
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return Uint8Array.from(bytes).buffer;
}

async function* emptyBytes(): AsyncGenerator<Uint8Array> {
  return;
}

