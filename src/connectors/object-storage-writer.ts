import { randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { open, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { brotliCompressSync, createGzip, crc32, gzipSync } from 'node:zlib';
import avro from 'avsc';
import { fileWriter, parquetWriteRows } from 'hyparquet-writer';
import type { BasicType } from 'hyparquet-writer';
import type { CompressionCodec as ParquetCompressionCodec } from 'hyparquet';
import { lzo1xCompress } from 'lzo1x';
import { snappyCompress } from 'hysnappy';
import { SyncError } from '../core/errors.js';
import { rethrowDriverError } from '../runtime/drivers.js';
import { getJsonProperty } from '../core/json-value.js';
import type { ConfiguredAirbyteStream, JsonObject } from '../protocol/types.js';

export type ObjectStorageFormat = 'csv' | 'jsonl' | 'avro' | 'parquet';
export type ObjectStorageCompression =
  | 'gzip'
  | 'none'
  | 'deflate'
  | 'null'
  | 'bzip2'
  | 'xz'
  | 'zstandard'
  | 'snappy'
  | 'UNCOMPRESSED'
  | 'SNAPPY'
  | 'GZIP'
  | 'BROTLI'
  | 'LZO'
  | 'LZ4'
  | 'LZ4_RAW'
  | 'ZSTD';
export type ObjectStorageParquetCompression = Extract<
  ObjectStorageCompression,
  'UNCOMPRESSED' | 'SNAPPY' | 'GZIP' | 'BROTLI' | 'LZO' | 'LZ4' | 'LZ4_RAW' | 'ZSTD'
>;
type AvroSchema = Parameters<typeof avro.createFileEncoder>[1];
type AvroEncoder = InstanceType<typeof avro.streams.BlockEncoder>;
type ParquetRecord = Record<string, unknown>;

interface AvroValuePlan {
  schema: AvroSchema;
  encode(value: unknown): unknown;
}

interface AvroObjectFieldPlan {
  sourceName: string;
  outputName: string;
  plan: AvroValuePlan;
}

export interface ObjectStorageWriterSettings {
  format: ObjectStorageFormat;
  compression: ObjectStorageCompression;
  delimiter: string;
  maxFileSizeBytes: number;
  parquetRowGroupSize: number;
  avroRecordName?: string;
}

export interface ObjectStorageWriterSegment {
  path: string;
  partNumber: number;
}

const RECORD_COLUMNS = [
  '_airbyte_raw_id',
  '_airbyte_extracted_at',
  '_airbyte_generation_id',
  '_airbyte_meta',
  '_airbyte_data',
] as const;

const parquetColumns: { name: string; type: BasicType }[] = [
  { name: '_airbyte_raw_id', type: 'STRING' },
  { name: '_airbyte_extracted_at', type: 'TIMESTAMP' },
  { name: '_airbyte_generation_id', type: 'INT64' },
  { name: '_airbyte_meta', type: 'VARIANT' },
  { name: '_airbyte_data', type: 'VARIANT' },
];

export class ObjectStorageStreamWriter {
  private readonly settings: ObjectStorageWriterSettings;
  private readonly tempDirectory: string;
  private readonly outputSegments: ObjectStorageWriterSegment[] = [];
  private readonly avroDataPlan: AvroValuePlan | undefined;
  private currentPath: string | undefined;
  private currentRows = 0;
  private currentBytes = 0;
  private nextPartNumber = 0;
  private fileHandle: Awaited<ReturnType<typeof open>> | undefined;
  private avroEncoder: AvroEncoder | undefined;
  private avroTask: Promise<void> | undefined;
  private parquetQueue: AsyncBoundedQueue<ParquetRecord> | undefined;
  private parquetTask: Promise<void> | undefined;
  private disposed = false;

  constructor(
    settings: ObjectStorageWriterSettings,
    configured: ConfiguredAirbyteStream,
    tempDirectory: string,
  ) {
    this.settings = settings;
    this.tempDirectory = tempDirectory;
    this.avroDataPlan = settings.format === 'avro'
      ? createAvroObjectPlan(
          configured.stream.json_schema,
          'AirbyteData',
          new Set([settings.avroRecordName ?? 'AirbyteObjectStorageRecord', 'AirbyteMeta', 'AirbyteMetaChange']),
        )
      : undefined;
  }

  async append(envelope: AirbyteEnvelope, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this.currentPath === undefined) await this.startSegment();
    const output = this.avroDataPlan === undefined
      ? envelope
      : {
          ...envelope,
          _airbyte_data: this.avroDataPlan.encode(envelope._airbyte_data) as JsonObject,
        };
    const estimatedBytes = Buffer.byteLength(JSON.stringify(output), 'utf8');
    if (this.settings.format === 'jsonl') {
      await this.requireFileHandle().writeFile(JSON.stringify(output) + '\n', 'utf8');
    } else if (this.settings.format === 'csv') {
      const row = RECORD_COLUMNS.map((column) => encodeCsvCell(output[column], this.settings.delimiter));
      await this.requireFileHandle().writeFile(row.join(this.settings.delimiter) + '\r\n', 'utf8');
    } else if (this.settings.format === 'avro') {
      const encoder = this.requireAvroEncoder();
      await new Promise<void>((resolveWrite, rejectWrite) => {
        encoder.write(output, (error) => {
          if (error) rejectWrite(error);
          else resolveWrite();
        });
      });
    } else {
      await this.requireParquetQueue().push(parquetRecord(output));
    }
    this.currentRows += 1;
    this.currentBytes += estimatedBytes;
    if (this.currentBytes >= this.settings.maxFileSizeBytes) {
      await this.sealSegment(signal);
    }
  }

  async checkpoint(signal?: AbortSignal): Promise<void> {
    await this.sealSegment(signal);
  }

  async finish(signal?: AbortSignal): Promise<void> {
    await this.sealSegment(signal);
  }

  takeCompletedSegments(): ObjectStorageWriterSegment[] {
    return this.outputSegments.splice(0, this.outputSegments.length);
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    this.parquetQueue?.fail(new Error('Object-storage writer closed'));
    this.avroEncoder?.destroy();
    await this.avroTask?.catch(() => undefined);
    await this.fileHandle?.close().catch(() => undefined);
    await this.parquetTask?.catch(() => undefined);
  }

  private async startSegment(): Promise<void> {
    const path = join(this.tempDirectory, randomUUID() + '.' + rawFileExtension(this.settings.format));
    this.currentPath = path;
    if (this.settings.format === 'jsonl' || this.settings.format === 'csv') {
      this.fileHandle = await open(path, 'wx', 0o600);
      if (this.settings.format === 'csv') {
        const header = RECORD_COLUMNS.map((column) => encodeCsvCell(column, this.settings.delimiter));
        await this.fileHandle.writeFile(header.join(this.settings.delimiter) + '\r\n', 'utf8');
      }
      return;
    }
    if (this.settings.format === 'avro') {
      const codec = avroCodecName(this.settings.compression);
      const codecs = avroCompressionCodecs(codec);
      const encoder = new avro.streams.BlockEncoder(
        createAvroEnvelopeSchema(this.avroDataPlan!.schema, this.settings.avroRecordName ?? 'AirbyteObjectStorageRecord'),
        {
          codec,
          ...(codecs === undefined ? {} : { codecs }),
        },
      );
      this.avroEncoder = encoder;
      this.avroTask = pipeline(encoder, createWriteStream(path, { flags: 'wx', mode: 0o600 }));
      void this.avroTask.catch(() => undefined);
      return;
    }

    const queue = new AsyncBoundedQueue<ParquetRecord>(2048);
    this.parquetQueue = queue;
    const { codec, compressors } = await parquetCompressionOptions(this.settings.compression as ObjectStorageParquetCompression);
    this.parquetTask = Promise.resolve(parquetWriteRows({
      writer: fileWriter(path),
      rows: queue,
      columns: parquetColumns,
      codec,
      compressors,
      rowGroupSize: this.settings.parquetRowGroupSize,
      pageSize: 1024 * 1024,
    })).then(() => undefined).catch((error: unknown) => {
      queue.fail(error);
      throw error;
    });
    void this.parquetTask.catch(() => undefined);
  }

  private async sealSegment(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this.currentPath === undefined || this.currentRows === 0) return;
    const path = this.currentPath;

    if (this.fileHandle !== undefined) {
      await this.fileHandle.sync();
      await this.fileHandle.close();
      this.fileHandle = undefined;
    }
    if (this.avroEncoder !== undefined) {
      const encoder = this.avroEncoder;
      encoder.end();
      await this.avroTask;
      this.avroEncoder = undefined;
      this.avroTask = undefined;
    }
    if (this.parquetQueue !== undefined) {
      this.parquetQueue.close();
      await this.parquetTask;
      this.parquetQueue = undefined;
      this.parquetTask = undefined;
    }

    let outputPath = path;
    if (isGzipObjectStorageOutput(this.settings)) {
      outputPath = path + '.gz';
      await pipeline(
        createReadStream(path),
        createGzip(),
        createWriteStream(outputPath, { flags: 'wx', mode: 0o600 }),
        signal === undefined ? {} : { signal },
      );
      await rm(path, { force: true });
    }
    this.outputSegments.push({ path: outputPath, partNumber: this.nextPartNumber });
    this.nextPartNumber += 1;
    this.currentPath = undefined;
    this.currentRows = 0;
    this.currentBytes = 0;
    signal?.throwIfAborted();
  }

  private requireFileHandle(): Awaited<ReturnType<typeof open>> {
    if (this.fileHandle === undefined) throw new SyncError('Object-storage text writer is not open');
    return this.fileHandle;
  }

  private requireAvroEncoder(): AvroEncoder {
    if (this.avroEncoder === undefined) throw new SyncError('Object-storage Avro writer is not open');
    return this.avroEncoder;
  }

  private requireParquetQueue(): AsyncBoundedQueue<ParquetRecord> {
    if (this.parquetQueue === undefined) {
      throw new SyncError('Object-storage Parquet writer is not open');
    }
    return this.parquetQueue;
  }
}

export interface AirbyteEnvelope extends JsonObject {
  _airbyte_raw_id: string;
  _airbyte_extracted_at: number;
  _airbyte_generation_id: number;
  _airbyte_meta: JsonObject;
  _airbyte_data: JsonObject;
}

function parquetRecord(envelope: AirbyteEnvelope): ParquetRecord {
  return {
    ...envelope,
    _airbyte_extracted_at: new Date(envelope._airbyte_extracted_at),
    _airbyte_generation_id: BigInt(envelope._airbyte_generation_id),
  };
}

function createAvroEnvelopeSchema(dataSchema: AvroSchema, recordName: string): AvroSchema {
  const changeSchema = {
    type: 'record',
    name: 'AirbyteMetaChange',
    fields: [
      { name: 'field', type: 'string', default: '' },
      { name: 'change', type: 'string', default: '' },
      { name: 'reason', type: 'string', default: '' },
    ],
  };
  return {
    type: 'record',
    name: recordName,
    fields: [
      { name: '_airbyte_raw_id', type: 'string' },
      { name: '_airbyte_extracted_at', type: 'long' },
      { name: '_airbyte_generation_id', type: 'long' },
      {
        name: '_airbyte_meta',
        type: {
          type: 'record',
          name: 'AirbyteMeta',
          fields: [
            { name: 'changes', type: { type: 'array', items: changeSchema }, default: [] },
            { name: 'sync_id', type: ['null', 'long'], default: null },
          ],
        },
      },
      { name: '_airbyte_data', type: dataSchema },
    ],
  } as AvroSchema;
}

function createAvroObjectPlan(
  schema: JsonObject,
  nameHint: string,
  usedNames: Set<string>,
): AvroValuePlan {
  const properties = schemaObject(schema.properties);
  if (properties === undefined || Object.keys(properties).length === 0) {
    return {
      schema: { type: 'map', values: 'string' } as AvroSchema,
      encode(value: unknown): unknown {
        if (!isJsonObject(value)) return {};
        return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, JSON.stringify(item)]));
      },
    };
  }

  const name = uniqueAvroName(nameHint, usedNames);
  const usedFields = new Set<string>();
  const fields: AvroObjectFieldPlan[] = [];
  for (const [sourceName, fieldSchema] of Object.entries(properties)) {
    const outputName = uniqueAvroName(sourceName, usedFields);
    fields.push({
      sourceName,
      outputName,
      plan: createAvroValuePlan(
        asJsonObject(fieldSchema),
        name + '_' + outputName,
        usedNames,
      ),
    });
  }
  const recordSchema = {
    type: 'record',
    name,
    fields: fields.map((field) => ({
      name: field.outputName,
      type: nullableAvroSchema(field.plan.schema),
      default: null,
    })),
  };
  return {
    schema: recordSchema as AvroSchema,
    encode(value: unknown): unknown {
      const object = isJsonObject(value) ? value : {};
      const encoded: Record<string, unknown> = {};
      for (const field of fields) {
        const fieldValue = getJsonProperty(object, field.sourceName);
        Object.defineProperty(encoded, field.outputName, {
          value: fieldValue === undefined || fieldValue === null
          ? null
          : field.plan.encode(fieldValue),
          enumerable: true,
          configurable: true,
          writable: true,
        });
      }
      return encoded;
    },
  };
}

function createAvroValuePlan(
  schema: JsonObject,
  nameHint: string,
  usedNames: Set<string>,
): AvroValuePlan {
  const declaredTypes = schemaTypes(schema.type);
  const types = normalizeSchemaTypes(declaredTypes.length > 0
    ? declaredTypes
    : schema.properties === undefined ? ['string'] : ['object']);
  const branches: { jsonType: string; plan: AvroValuePlan }[] = [];

  for (const type of types) {
    if (type === 'null') continue;
    if (type === 'object') {
      branches.push({
        jsonType: type,
        plan: createAvroObjectPlan(schema, nameHint, usedNames),
      });
    } else if (type === 'array') {
      const itemPlan = createAvroValuePlan(
        asJsonObject(schema.items),
        nameHint + 'Item',
        usedNames,
      );
      branches.push({
        jsonType: type,
        plan: {
          schema: {
            type: 'array',
            items: nullableAvroSchema(itemPlan.schema),
          } as AvroSchema,
          encode(value: unknown): unknown {
            return Array.isArray(value)
              ? value.map((item) => item === null ? null : itemPlan.encode(item))
              : [];
          },
        },
      });
    } else {
      const avroType = type === 'integer'
        ? 'long'
        : type === 'number'
          ? 'double'
          : type === 'boolean'
            ? 'boolean'
            : 'string';
      branches.push({
        jsonType: type,
        plan: {
          schema: avroType as AvroSchema,
          encode(value: unknown): unknown {
            if (avroType === 'string') {
              return typeof value === 'string' ? value : JSON.stringify(value);
            }
            if (avroType === 'boolean') return Boolean(value);
            return typeof value === 'number' ? value : Number(value);
          },
        },
      });
    }
  }

  if (branches.length === 0) return { schema: 'null', encode: () => null };
  const uniqueBranches = dedupeAvroBranches(branches);
  const branchSchemas: unknown[] = uniqueBranches.flatMap((branch) => (
    Array.isArray(branch.plan.schema) ? branch.plan.schema : [branch.plan.schema]
  ));
  const schemaValue = branchSchemas.length === 1 ? branchSchemas[0]! : branchSchemas;
  return {
    schema: declaredTypes.includes('null')
      ? nullableAvroSchema(schemaValue as AvroSchema)
      : schemaValue as AvroSchema,
    encode(value: unknown): unknown {
      if (value === null || value === undefined) return null;
      const selected = selectAvroBranch(value, uniqueBranches);
      return selected.plan.encode(value);
    },
  };
}

function nullableAvroSchema(schema: AvroSchema): AvroSchema {
  const branches: unknown[] = Array.isArray(schema)
    ? schema.flatMap((branch) => Array.isArray(branch) ? branch : [branch])
    : [schema];
  if (branches.some((branch) => branch === 'null'
    || isJsonObject(branch) && branch.type === 'null')) return schema;
  return ['null', ...branches] as unknown as AvroSchema;
}

function dedupeAvroBranches(
  branches: { jsonType: string; plan: AvroValuePlan }[],
): { jsonType: string; plan: AvroValuePlan }[] {
  const result: { jsonType: string; plan: AvroValuePlan }[] = [];
  const seen = new Set<string>();
  for (const branch of branches) {
    const key = typeof branch.plan.schema === 'string'
      ? branch.plan.schema
      : JSON.stringify(branch.plan.schema);
    if (seen.has(key)) continue;
    seen.add(key);
    result.push(branch);
  }
  return result;
}

function selectAvroBranch(
  value: unknown,
  branches: { jsonType: string; plan: AvroValuePlan }[],
): { jsonType: string; plan: AvroValuePlan } {
  const matching = branches.find((branch) => {
    if (branch.jsonType === 'object') return isJsonObject(value);
    if (branch.jsonType === 'array') return Array.isArray(value);
    if (branch.jsonType === 'integer') return typeof value === 'number' && Number.isInteger(value);
    if (branch.jsonType === 'number') return typeof value === 'number';
    if (branch.jsonType === 'boolean') return typeof value === 'boolean';
    if (branch.jsonType === 'string') return typeof value === 'string';
    return false;
  });
  return matching ?? branches[0]!;
}

function normalizeSchemaTypes(types: string[]): string[] {
  const distinct = [...new Set(types)];
  if (distinct.includes('integer') && distinct.includes('number')) {
    return distinct.filter((type) => type !== 'integer');
  }
  return distinct;
}

function schemaTypes(value: unknown): string[] {
  if (typeof value === 'string') return [value];
  if (Array.isArray(value)) return value.filter((item): item is string => typeof item === 'string');
  return [];
}

function uniqueAvroName(value: string, usedNames: Set<string>): string {
  const base = value.replace(/[^A-Za-z0-9_]/gu, '_').replace(/^[^A-Za-z_]/u, '_');
  const validBase = base.length === 0 ? 'Field' : base;
  let name = validBase;
  let suffix = 2;
  while (usedNames.has(name)) {
    name = validBase + '_' + suffix;
    suffix += 1;
  }
  usedNames.add(name);
  return name;
}

class AsyncBoundedQueue<T> implements AsyncIterable<T>, AsyncIterator<T> {
  private readonly capacity: number;
  private readonly values: T[] = [];
  private readonly readers: {
    resolve: (value: IteratorResult<T>) => void;
    reject: (error: unknown) => void;
  }[] = [];
  private readonly writers: {
    resolve: () => void;
    reject: (error: unknown) => void;
  }[] = [];
  private closed = false;
  private failure?: unknown;

  constructor(capacity: number) {
    this.capacity = capacity;
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this;
  }

  async push(value: T): Promise<void> {
    if (this.failure !== undefined) throw this.failure;
    if (this.closed) throw new Error('Cannot write to a closed object storage queue');
    while (this.values.length >= this.capacity) {
      await new Promise<void>((resolveWrite, rejectWrite) => {
        this.writers.push({ resolve: resolveWrite, reject: rejectWrite });
      });
      if (this.failure !== undefined) throw this.failure;
      if (this.closed) throw new Error('Cannot write to a closed object storage queue');
    }
    const reader = this.readers.shift();
    if (reader !== undefined) reader.resolve({ done: false, value });
    else this.values.push(value);
  }

  async next(): Promise<IteratorResult<T>> {
    if (this.failure !== undefined) throw this.failure;
    if (this.values.length > 0) {
      const value = this.values.shift()!;
      this.writers.shift()?.resolve();
      return { done: false, value };
    }
    if (this.closed) return { done: true, value: undefined };
    return new Promise<IteratorResult<T>>((resolveRead, rejectRead) => {
      this.readers.push({ resolve: resolveRead, reject: rejectRead });
    });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const writer of this.writers.splice(0)) {
      writer.reject(new Error('object storage queue closed before write completed'));
    }
    if (this.values.length === 0) {
      for (const reader of this.readers.splice(0)) {
        reader.resolve({ done: true, value: undefined });
      }
    }
  }

  fail(error: unknown): void {
    if (this.failure !== undefined) return;
    this.failure = error;
    this.closed = true;
    this.values.length = 0;
    for (const reader of this.readers.splice(0)) reader.reject(error);
    for (const writer of this.writers.splice(0)) writer.reject(error);
  }
}

type AvroCodecCallback = (error: Error | null, output?: Buffer) => void;
type AvroCodec = (input: Buffer, callback: AvroCodecCallback) => void;

function avroCodecName(compression: ObjectStorageCompression): string {
  return compression === 'none' ? 'null' : compression;
}

function avroCompressionCodecs(codec: string): Record<string, AvroCodec> | undefined {
  if (codec === 'snappy') {
    return {
      snappy: (input, callback) => {
        try {
          const compressed = Buffer.from(snappyCompress(input));
          const checksum = Buffer.allocUnsafe(4);
          checksum.writeUInt32BE(crc32(input) >>> 0, 0);
          callback(null, Buffer.concat([compressed, checksum]));
        } catch (error) {
          callback(asError(error));
        }
      },
    };
  }
  if (codec !== 'bzip2' && codec !== 'xz' && codec !== 'zstandard') return undefined;

  return {
    [codec]: (input, callback) => {
      const compressed = codec === 'bzip2'
        ? import('compress-utils/bz2/compress').then((module) => module.compress(input))
        : codec === 'xz'
          ? import('compress-utils/xz/compress').then((module) => module.compress(input))
          : import('compress-utils/zstd/compress').then((module) => module.compress(input));
      void compressed.then(
        (output) => callback(null, Buffer.from(output)),
        (error: unknown) => callback(asError(error)),
      );
    },
  };
}

interface ParquetCompressionOptions {
  codec: ParquetCompressionCodec;
  compressors: Partial<Record<ParquetCompressionCodec, (input: Uint8Array) => Uint8Array>>;
}

async function parquetCompressionOptions(
  codec: ObjectStorageParquetCompression,
): Promise<ParquetCompressionOptions> {
  switch (codec) {
    case 'UNCOMPRESSED':
      return { codec, compressors: {} };
    case 'SNAPPY':
      return { codec, compressors: { SNAPPY: (input) => snappyCompress(input) } };
    case 'GZIP':
      return { codec, compressors: { GZIP: (input) => gzipSync(input) } };
    case 'BROTLI':
      return { codec, compressors: { BROTLI: (input) => brotliCompressSync(input) } };
    case 'LZO':
      return { codec, compressors: { LZO: (input) => lzo1xCompress(input) } };
    case 'ZSTD': {
      const zstd = await import('compress-utils/zstd/compress').catch((error) => rethrowDriverError(error, ['compress-utils']));
      await zstd.preload();
      return { codec, compressors: { ZSTD: (input) => zstd.compressSync(input) } };
    }
    case 'LZ4_RAW': {
      const lz4 = await import('compress-utils/lz4_raw/compress').catch((error) => rethrowDriverError(error, ['compress-utils']));
      await lz4.preload();
      return { codec, compressors: { LZ4_RAW: (input) => lz4.compressSync(input) } };
    }
    case 'LZ4': {
      const lz4 = await import('compress-utils/lz4_raw/compress').catch((error) => rethrowDriverError(error, ['compress-utils']));
      await lz4.preload();
      return {
        codec,
        compressors: {
          LZ4: (input) => {
            const compressed = lz4.compressSync(input);
            const framed = Buffer.allocUnsafe(8 + compressed.byteLength);
            framed.writeUInt32BE(input.byteLength, 0);
            framed.writeUInt32BE(compressed.byteLength, 4);
            framed.set(compressed, 8);
            return framed;
          },
        },
      };
    }
  }
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function rawFileExtension(format: ObjectStorageFormat): string {
  if (format === 'jsonl') return 'jsonl';
  if (format === 'csv') return 'csv';
  if (format === 'avro') return 'avro';
  return 'parquet';
}

export function isGzipObjectStorageOutput(
  settings: Pick<ObjectStorageWriterSettings, 'format' | 'compression'>,
): boolean {
  return (settings.format === 'csv' || settings.format === 'jsonl')
    && settings.compression === 'gzip';
}

function encodeCsvCell(value: unknown, delimiter: string): string {
  if (value === null || value === undefined) return '';
  const text = typeof value === 'string' ? value : JSON.stringify(value);
  const normalized = text ?? '';
  if (normalized.includes('"') || normalized.includes('\r') || normalized.includes('\n')
    || normalized.includes(delimiter)) {
    return '"' + normalized.replaceAll('"', '""') + '"';
  }
  return normalized;
}

function schemaObject(value: unknown): JsonObject | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as JsonObject
    : undefined;
}

function asJsonObject(value: unknown): JsonObject {
  return schemaObject(value) ?? {};
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
