import { LocalAppendBatch } from '../core/local-append-batch.js';
import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import { access, mkdir, open, rename, rm, stat } from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { schemaPropertyNames } from '../protocol/schema-path.js';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { acquireLocalFileLock, localOutputLockPath } from '../core/local-file-lock.js';
import { canonicalLocalPath } from '../core/local-path.js';
import { syncLocalDirectory } from '../core/local-file-sync.js';
import { inspectLocalAppendTail } from '../core/local-append-tail.js';
import { FileCheckpointPrefix, fileOffsetState, fileSnapshotJson, openFileSnapshot, readFileSnapshot, verifyFileSnapshot, type FileSnapshot, type FileStamp } from './file-checkpoint.js';
import type { FileHandle } from 'node:fs/promises';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStateStream,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: { type: 'string', minLength: 1, description: 'Path to a CSV input file.' },
      stream_name: { type: 'string', default: 'records' },
      namespace: { type: 'string' },
      delimiter: { type: 'string', minLength: 1, maxLength: 1, default: ',' },
      encoding: { type: 'string', default: 'utf-8' },
      has_header: { type: 'boolean', default: true },
      column_names: { type: 'array', items: { type: 'string' }, uniqueItems: true },
      null_values: { type: 'array', items: { type: 'string' }, default: [] },
      checkpoint_interval: { type: 'integer', minimum: 1, default: 100 },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supported_destination_sync_modes: ['append', 'overwrite'],
  connectionSpecification: {
    type: 'object',
    required: ['path'],
    additionalProperties: false,
    properties: {
      path: { type: 'string', minLength: 1, description: 'Path to a CSV output file.' },
      delimiter: { type: 'string', minLength: 1, maxLength: 1, default: ',' },
    },
  },
};

interface CsvSourceOptions {
  path: string;
  streamName: string;
  namespace: string | undefined;
  delimiter: string;
  encoding: string;
  hasHeader: boolean;
  columnNames: string[] | undefined;
  nullValues: Set<string>;
  checkpointInterval: number;
}

export class CsvFileSource implements AirbyteSource {
  localFilePath(config: JsonObject): string {
    return requiredString(config, 'path');
  }

  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    const options = csvSourceOptions(config);
    try {
      const file = await stat(options.path);
      if (!file.isFile()) return { status: 'FAILED', message: `Input path is not a file: ${options.path}` };
      await access(options.path);
      await readCsvColumns(options, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: `Input CSV file could not be read: ${errorMessage(error)}` };
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    const status = await this.check(config, signal);
    if (status.status === 'FAILED') {
      throw new ConfigurationError(status.message ?? 'Input CSV file is unavailable');
    }

    const options = csvSourceOptions(config);
    const columns = await readCsvColumns(options, signal);
    const properties: JsonObject = {};
    for (const column of columns) {
      defineJsonProperty(properties, column, { type: ['string', 'null'] });
    }
    const stream: AirbyteStream = {
      name: options.streamName,
      json_schema: { type: 'object', properties, additionalProperties: false },
      supported_sync_modes: ['full_refresh', 'incremental'],
      source_defined_cursor: true,
      default_cursor_field: [],
      is_resumable: true,
    };
    if (options.namespace !== undefined) stream.namespace = options.namespace;
    return { streams: [stream] };
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const options = csvSourceOptions(config);
    const configuredStream = catalog.streams.find((entry) => descriptorMatches(
      entry.stream.name,
      entry.stream.namespace,
      options.streamName,
      options.namespace,
    ));
    if (!configuredStream) return;

    const checkpoint = configuredStream.sync_mode === 'incremental'
      || configuredStream.stream.is_resumable === true && state !== undefined
      ? fileOffsetState(state, options.streamName, options.namespace, 'next_row')
      : { offset: 0, snapshot: undefined };
    const startRow = checkpoint.offset;
    const reader = JSON.stringify(['csv', options.delimiter, options.encoding, options.hasHeader,
      options.columnNames ?? null, [...options.nullValues].sort()]);
    const { handle, snapshot, stamp } = await openFileSnapshot(options.path, checkpoint.snapshot, options.encoding, reader, signal);
    try {
      const prefix = new FileCheckpointPrefix(snapshot, options.encoding);
      let columns = options.hasHeader ? undefined : options.columnNames;
      const configuredColumns = schemaPropertyNames(configuredStream.stream.json_schema);
      const assertConfiguredColumns = (actual: string[]): void => {
        const available = new Set(actual);
        const missing = configuredColumns.filter((column) => !available.has(column));
        if (missing.length > 0) {
          throw new ConfigurationError(
            `CSV file ${options.path} is missing configured columns ${JSON.stringify(missing)}. Refresh the stream schema before syncing.`,
          );
        }
      };
      if (columns !== undefined) assertConfiguredColumns(columns);
      let headerResolved = !options.hasHeader;
      let dataRow = 0;
      let recordsSinceCheckpoint = 0;
      let lastCheckpointRow = startRow;
      let emittedState = false;

      for await (const row of readCsvRows(options.path, options.delimiter, options.encoding, signal,
        { handle, size: snapshot.size_bytes, stamp, prefix })) {
        throwIfAborted(signal);
        if (!headerResolved) {
          if (isBlankRow(row)) continue;
          columns = validateColumns(row, options.path);
          assertConfiguredColumns(columns);
          headerResolved = true;
          continue;
        }
        if (columns === undefined) {
          columns = generatedColumns(row.length);
          assertConfiguredColumns(columns);
        }

        dataRow += 1;
        if (dataRow <= startRow) continue;
        if (row.length > columns.length) {
          throw new SyntaxError(`CSV row ${dataRow} in ${options.path} has more values than its ${columns.length} columns`);
        }

        const data: JsonObject = {};
        for (const [index, column] of columns.entries()) {
          const value = row[index];
          defineJsonProperty(data, column, value === undefined || options.nullValues.has(value) ? null : value);
        }
        yield {
          type: 'RECORD',
          record: {
            stream: options.streamName,
            data,
            emitted_at: Date.now(),
            ...(options.namespace === undefined ? {} : { namespace: options.namespace }),
          },
        };
        recordsSinceCheckpoint += 1;

        if (recordsSinceCheckpoint >= options.checkpointInterval) {
          yield streamStateEnvelope(options.streamName, options.namespace, dataRow, prefix.checkpoint());
          recordsSinceCheckpoint = 0;
          lastCheckpointRow = dataRow;
          emittedState = true;
        }
      }

      await verifyFileSnapshot(handle, snapshot, stamp, signal);
      if (!headerResolved && snapshot.size_bytes > 0) assertConfiguredColumns([]);
      if (startRow > dataRow) {
        throw new ConfigurationError(`Input file changed since the last checkpoint: ${options.path}. Reset the stream with a fresh destination or reconcile existing output before replaying.`);
      }
      if (!emittedState || lastCheckpointRow !== dataRow) {
        yield streamStateEnvelope(options.streamName, options.namespace, Math.max(startRow, dataRow), snapshot);
      }
    } finally {
      await handle.close();
    }
  }
}

export class CsvFileDestination implements AirbyteDestination {
  localFilePath(config: JsonObject): string {
    return requiredString(config, 'path');
  }

  localFileLockPath(config: JsonObject): Promise<string> {
    return localOutputLockPath(requiredString(config, 'path'));
  }

  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    configuredDelimiter(config);
    const release = await acquireLocalFileLock(path, signal);
    try {
      throwIfAborted(signal);
      await mkdir(dirname(resolve(path)), { recursive: true });
      const handle = await open(path, 'a', 0o600);
      await handle.close();
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: `Output CSV file is not writable: ${errorMessage(error)}` };
    } finally {
      release();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    if (catalog.streams.length === 0) return;
    if (catalog.streams.length !== 1) {
      throw new ConfigurationError('CSV output supports one configured stream per file');
    }
    const release = await acquireLocalFileLock(path, signal);
    try {
      throwIfAborted(signal);
      await rm(path, { force: true });
      await syncLocalDirectory(dirname(path));
    } finally {
      release();
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const path = await canonicalLocalPath(requiredString(config, 'path'));
    const delimiter = configuredDelimiter(config);
    if (catalog.streams.length === 0) return;
    if (catalog.streams.length !== 1) {
      throw new ConfigurationError('CSV output supports one configured stream per file');
    }
    const configured = catalog.streams[0]!;
    if (configured.destination_sync_mode !== 'append' && configured.destination_sync_mode !== 'overwrite') {
      throw new ConfigurationError('CSV output supports append and overwrite sync modes');
    }
    const columns = schemaColumns(configured.stream.json_schema);
    const overwrite = configured.destination_sync_mode === 'overwrite';
    const temporaryPath = overwrite ? `${path}.${process.pid}.${randomUUID()}.overwrite` : undefined;
    const release = await acquireLocalFileLock(path, signal);
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    using batch = !overwrite && configured.sync_mode === 'incremental'
      ? new LocalAppendBatch() : undefined;
    let directorySynced = false;
    const syncOutput = async (): Promise<void> => {
      await batch?.flush(handle!);
      await handle!.sync();
      if (!directorySynced) {
        await syncLocalDirectory(dirname(path));
        directorySynced = true;
      }
    };
    using pendingStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    try {
      await mkdir(dirname(resolve(path)), { recursive: true });
      let fileSize = 0;
      let needsSeparator = false;
      if (!overwrite) {
        try {
          fileSize = (await stat(path)).size;
        } catch (error) {
          if (!isMissingFile(error)) throw error;
        }
      }
      if (!overwrite && fileSize > 0) {
        const existingHeader = await validateCsvAppend(path, delimiter, signal);
        if (!sameColumns(existingHeader, columns)) {
          throw new ConfigurationError('CSV output header does not match the configured stream columns');
        }
        needsSeparator = (await inspectLocalAppendTail(path, false, signal)).needsSeparator;
      }

      handle = await open(temporaryPath ?? path, overwrite ? 'wx' : 'a', 0o600);
      if (overwrite || fileSize === 0) {
        const text = `${encodeCsvRow(columns, delimiter)}\r\n`;
        if (batch) batch.push(text);
        else await handle.writeFile(text, 'utf8');
      }

      const streamKey = descriptorKey(configured.stream.name, configured.stream.namespace);
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const record = message.record;
          if (descriptorKey(record.stream, record.namespace) !== streamKey) continue;
          const data = projectAirbyteRecordData(record.data, configured.stream.json_schema);
          const row = columns.map((column) => encodeCsvCell(Object.hasOwn(data, column) ? data[column] : undefined, delimiter));
          const text = `${needsSeparator ? '\r\n' : ''}${row.join(delimiter)}\r\n`;
          if (batch) batch.push(text);
          else await handle.writeFile(text, 'utf8');
          needsSeparator = false;
        } else if (message.type === 'STATE') {
          if (overwrite) pendingStates.push(message.state);
          else {
            await syncOutput();
            yield message.state;
          }
        } else {
          await onMessage?.(message);
        }
      }
      throwIfAborted(signal);
      await syncOutput();
      if (overwrite) {
        await handle.close();
        handle = undefined;
        throwIfAborted(signal);
        await rename(temporaryPath!, path);
        await syncLocalDirectory(dirname(path));
        for (const state of pendingStates) yield state;
      }
    } finally {
      try {
        await handle?.close();
      } finally {
        try {
          if (temporaryPath !== undefined) await rm(temporaryPath, { force: true });
        } finally {
          release();
        }
      }
    }
  }
}

async function readCsvColumns(options: CsvSourceOptions, signal?: AbortSignal): Promise<string[]> {
  for await (const row of readCsvRows(options.path, options.delimiter, options.encoding, signal)) {
    if (options.hasHeader && isBlankRow(row)) continue;
    if (!options.hasHeader && options.columnNames !== undefined) {
      if (row.length > options.columnNames.length) {
        throw new ConfigurationError(
          `CSV row in ${options.path} has more values than its ${options.columnNames.length} configured columns`,
        );
      }
      return options.columnNames;
    }
    return options.hasHeader
      ? validateColumns(row, options.path)
      : options.columnNames ?? generatedColumns(row.length);
  }
  return options.columnNames ?? [];
}

async function validateCsvAppend(path: string, delimiter: string, signal?: AbortSignal): Promise<string[]> {
  let header: string[] | undefined;
  try {
    for await (const row of readCsvRows(path, delimiter, 'utf-8', signal)) {
      if (header === undefined) {
        if (!isBlankRow(row)) header = row;
      } else if (row.length > header.length) {
        throw new ConfigurationError('CSV output contains a row with more values than its header. Repair the file before appending.');
      }
    }
  } catch (error) {
    throwIfAborted(signal);
    if (error instanceof SyntaxError) {
      throw new ConfigurationError('CSV output contains an incomplete or invalid record. Repair the file before appending.', { cause: error });
    }
    throw error;
  }
  if (header === undefined) throw new ConfigurationError('CSV output file does not contain a header row');
  return header;
}

async function* readCsvRows(
  path: string,
  delimiter: string,
  encoding: string,
  signal?: AbortSignal,
  snapshot?: { handle: FileHandle; size: number; stamp: FileStamp; prefix: FileCheckpointPrefix },
): AsyncGenerator<string[]> {
  let decoder: TextDecoder;
  try {
    decoder = new TextDecoder(encoding, { fatal: true });
  } catch (error) {
    throw new ConfigurationError(`CSV encoding ${encoding} is not supported`, { cause: error });
  }

  const parser = new CsvRowParser(path, delimiter);
  const input = snapshot === undefined
    ? createReadStream(path, signal === undefined ? {} : { signal })
    : readFileSnapshot(snapshot.handle, snapshot.size, snapshot.stamp, undefined, signal);
  try {
    // Advance the fingerprint synchronously as each physical line reaches the
    // parser. A checkpoint can fall between two records in the same read buffer.
    for await (const buffer of input) {
      for (const chunk of snapshot ? snapshot.prefix.segments(buffer) : [buffer]) {
        throwIfAborted(signal);
        let text: string;
        try {
          text = decoder.decode(chunk, { stream: true });
        } catch (error) {
          throw new SyntaxError(`CSV file ${path} could not be decoded as ${encoding}`, { cause: error });
        }
        for (const row of parser.push(text)) yield row;
      }
    }
    let remainder: string;
    try {
      remainder = decoder.decode();
    } catch (error) {
      throw new SyntaxError(`CSV file ${path} could not be decoded as ${encoding}`, { cause: error });
    }
    for (const row of parser.push(remainder)) yield row;
    for (const row of parser.finish()) yield row;
  } catch (error) {
    throwIfAborted(signal);
    throw error;
  }
}

export class CsvRowParser {
  private rows: string[][] = [];
  private row: string[] = [];
  private field = '';
  private state: 'start' | 'unquoted' | 'quoted' | 'after_quote' = 'start';
  private skipLineFeed = false;
  private escaped = false;
  private escapedCarriageReturn = false;
  private pendingLead = '';
  private readonly controls: RegExp;

  constructor(
    private readonly path: string,
    private readonly delimiter: string,
    private readonly quoteChar = '"',
    private readonly escapeChar?: string,
    private readonly doubleQuote = true,
  ) {
    if ([...delimiter].length !== 1 || delimiter === quoteChar || delimiter === '\r' || delimiter === '\n') {
      throw new ConfigurationError('CSV delimiter must be one character other than the quote or a newline');
    }
    if ([...quoteChar].length !== 1 || quoteChar === '\r' || quoteChar === '\n') {
      throw new ConfigurationError('CSV quote character must be one non-newline character');
    }
    if (escapeChar !== undefined
      && ([...escapeChar].length !== 1 || escapeChar === '\r' || escapeChar === '\n')) {
      throw new ConfigurationError('CSV escape character must be one non-newline character');
    }
    // Escape every control as a code point so user-supplied delimiters are literal.
    const controls = [delimiter, quoteChar, escapeChar ?? '', '\r', '\n']
      .filter(Boolean).map((char) => '\\u{' + char.codePointAt(0)!.toString(16) + '}');
    this.controls = new RegExp('[' + controls.join('') + ']', 'gu');
  }

  push(text: string): string[][] {
    this.rows = [];
    if (this.pendingLead) {
      text = this.pendingLead + text;
      this.pendingLead = '';
    }
    const last = text.charCodeAt(text.length - 1);
    if (last >= 0xd800 && last <= 0xdbff) {
      this.pendingLead = text.slice(-1);
      text = text.slice(0, -1);
    }
    let start = 0;
    this.controls.lastIndex = 0;
    for (let match; (match = this.controls.exec(text));) {
      if (start < match.index) this.plain(text.slice(start, match.index));
      this.consume(match[0]);
      start = this.controls.lastIndex;
    }
    if (start < text.length) this.plain(text.slice(start));
    return this.rows;
  }

  private plain(text: string): void {
    this.skipLineFeed = this.escaped = this.escapedCarriageReturn = false;
    if (this.state === 'after_quote') {
      throw new SyntaxError(`CSV file ${this.path} contains text after a closing quote`);
    }
    if (this.state === 'start') this.state = 'unquoted';
    this.field += text;
  }

  finish(): string[][] {
    this.rows = [];
    if (this.pendingLead) {
      this.consume(this.pendingLead);
      this.pendingLead = '';
    }
    if (this.escaped) {
      throw new SyntaxError(`CSV file ${this.path} ends with an incomplete escape`);
    }
    if (this.state === 'quoted') {
      throw new SyntaxError(`CSV file ${this.path} contains an unclosed quoted field`);
    }
    if (this.row.length > 0 || this.field.length > 0 || this.state !== 'start') {
      this.row.push(this.field);
      this.rows.push(this.row);
      this.row = [];
      this.field = '';
      this.state = 'start';
    }
    return this.rows;
  }

  private consume(character: string): void {
    if (this.escapedCarriageReturn) {
      this.escapedCarriageReturn = false;
      if (character === '\n') {
        this.field += character;
        return;
      }
    }
    if (this.skipLineFeed) {
      this.skipLineFeed = false;
      if (character === '\n') return;
    }

    if (this.escaped) {
      this.field += character;
      this.escaped = false;
      this.escapedCarriageReturn = character === '\r' && this.state === 'unquoted';
      return;
    }

    if (this.state === 'quoted') {
      if (character === this.quoteChar) this.state = 'after_quote';
      else if (this.escapeChar !== undefined && character === this.escapeChar) this.escaped = true;
      else this.field += character;
      return;
    }

    if (this.state === 'after_quote') {
      if (this.doubleQuote && character === this.quoteChar) {
        this.field += this.quoteChar;
        this.state = 'quoted';
      } else if (character === this.delimiter) {
        this.finishField();
      } else if (character === '\r' || character === '\n') {
        this.finishRow();
        if (character === '\r') this.skipLineFeed = true;
      } else {
        throw new SyntaxError(`CSV file ${this.path} contains text after a closing quote`);
      }
      return;
    }

    if (character === this.delimiter) {
      this.finishField();
    } else if (character === '\r' || character === '\n') {
      this.finishRow();
      if (character === '\r') this.skipLineFeed = true;
    } else if (character === this.quoteChar) {
      if (this.state !== 'start') {
        throw new SyntaxError(`CSV file ${this.path} contains a quote inside an unquoted field`);
      }
      this.state = 'quoted';
    } else if (this.escapeChar !== undefined && character === this.escapeChar) {
      this.escaped = true;
      this.state = 'unquoted';
    } else {
      this.field += character;
      this.state = 'unquoted';
    }
  }

  private finishField(): void {
    this.row.push(this.field);
    this.field = '';
    this.state = 'start';
  }

  private finishRow(): void {
    this.row.push(this.field);
    this.rows.push(this.row);
    this.row = [];
    this.field = '';
    this.state = 'start';
  }
}

function csvSourceOptions(config: JsonObject): CsvSourceOptions {
  const path = requiredString(config, 'path');
  const streamName = optionalString(config, 'stream_name') ?? 'records';
  const namespace = optionalString(config, 'namespace');
  const delimiter = configuredDelimiter(config);
  const encoding = optionalString(config, 'encoding') ?? 'utf-8';
  const hasHeader = optionalBoolean(config, 'has_header', true);
  const columnNames = optionalStringArray(config, 'column_names');
  const nullValues = new Set(optionalStringArray(config, 'null_values') ?? []);
  const checkpointInterval = positiveInteger(config.checkpoint_interval, 100);
  if (!hasHeader && columnNames !== undefined) validateColumns(columnNames, 'column_names');
  return {
    path,
    streamName,
    namespace,
    delimiter,
    encoding,
    hasHeader,
    columnNames,
    nullValues,
    checkpointInterval,
  };
}

function configuredDelimiter(config: JsonObject): string {
  const delimiter = optionalString(config, 'delimiter') ?? ',';
  if ([...delimiter].length !== 1 || delimiter === '"' || delimiter === '\r' || delimiter === '\n') {
    throw new ConfigurationError('Configuration field "delimiter" must be one character other than a quote or newline');
  }
  return delimiter;
}

function validateColumns(columns: string[], source: string): string[] {
  if (columns.length === 0 || columns.some((column) => column.length === 0)) {
    throw new ConfigurationError(`${source} must contain non-empty column names`);
  }
  if (new Set(columns).size !== columns.length) {
    throw new ConfigurationError(`${source} contains duplicate column names`);
  }
  return columns;
}

function generatedColumns(count: number): string[] {
  return Array.from({ length: count }, (_, index) => `column_${index + 1}`);
}

function schemaColumns(schema: JsonObject): string[] {
  const columns = schemaPropertyNames(schema);
  if (columns.length === 0) {
    throw new ConfigurationError('CSV output requires stream columns in the configured schema');
  }
  return validateColumns(columns, 'CSV output schema');
}

function encodeCsvRow(columns: string[], delimiter: string): string {
  return columns.map((column) => encodeCsvCell(column, delimiter)).join(delimiter);
}

function encodeCsvCell(value: JsonValue | undefined, delimiter: string): string {
  let text: string;
  if (value === undefined || value === null) text = '';
  else if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') text = String(value);
  else text = JSON.stringify(value);
  if (text.includes(delimiter) || text.includes('"') || text.includes('\r') || text.includes('\n')) {
    return `"${text.replaceAll('"', '""')}"`;
  }
  return text;
}

function sameColumns(left: string[], right: string[]): boolean {
  return left.length === right.length && left.every((column, index) => column === right[index]);
}

function isBlankRow(row: string[]): boolean {
  return row.length === 1 && row[0] === '';
}

function defineJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  if (key !== '__proto__') {
    target[key] = value;
    return;
  }
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

function requiredString(config: JsonObject, key: string): string {
  const value = config[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(`Configuration field "${key}" must be a non-empty string`);
  }
  return value;
}

function optionalString(config: JsonObject, key: string): string | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`Configuration field "${key}" must be a string`);
  return value;
}

function optionalBoolean(config: JsonObject, key: string, fallback: boolean): boolean {
  const value = config[key];
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`Configuration field "${key}" must be a boolean`);
  return value;
}

function optionalStringArray(config: JsonObject, key: string): string[] | undefined {
  const value = config[key];
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(`Configuration field "${key}" must be an array of strings`);
  }
  return value;
}

function positiveInteger(value: JsonValue | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1) {
    throw new ConfigurationError('Configuration field "checkpoint_interval" must be a positive integer');
  }
  return value;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (!signal?.aborted) return;
  throw signal.reason instanceof Error ? signal.reason : new SyncError('Sync was cancelled');
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function descriptorMatches(
  actualName: string,
  actualNamespace: string | null | undefined,
  expectedName: string,
  expectedNamespace: string | undefined,
): boolean {
  return descriptorKey(actualName, actualNamespace) === descriptorKey(expectedName, expectedNamespace);
}

function streamStateEnvelope(name: string, namespace: string | undefined, nextRow: number, snapshot: FileSnapshot): AirbyteMessage {
  const stream: AirbyteStateStream = {
    stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
    stream_state: { next_row: nextRow, file_snapshot: fileSnapshotJson(snapshot) },
  };
  return { type: 'STATE', state: { type: 'STREAM', stream } };
}

function isMissingFile(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}
