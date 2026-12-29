import { buffer } from 'node:stream/consumers';
import type { IPCFile, IPCReadOptions, RecordBatch, Schema } from 'arrow-typescript';
import { ConfigurationError } from '../core/errors.js';
import { rethrowDriverError } from '../runtime/drivers.js';
import type { FileBasedParserContext } from './file-based.js';

type Projection = IPCReadOptions & { columns?: readonly string[] };
type FileReader = Pick<IPCFile, 'schema' | 'numRecordBatches'> & {
  readBatch(index: number): RecordBatch | Promise<RecordBatch>;
};

// Keep the optional driver lazy. Earlier Arrow releases expose only buffer-based
// file reads and do not expose a stream's schema independently of its batches.
interface ArrowReaders {
  openIPCFile(data: Uint8Array, options: Projection): IPCFile;
  tableFromIPC(data: Uint8Array, options: Projection): { schema: Schema; batches: readonly RecordBatch[] };
  openIPCFileAsync?(source: {
    size: number;
    readAt(offset: number, length: number): Promise<Uint8Array>;
  }, options: Projection & { signal?: AbortSignal }): Promise<FileReader>;
  openIPCStream?(source: AsyncIterable<Uint8Array>, options: Projection & {
    signal?: AbortSignal;
    requireEndMarker: boolean;
  }): Promise<{ schema: Schema; batches: AsyncGenerator<RecordBatch>; close(): Promise<void> }>;
}

const magic = Buffer.from('ARROW1');
const marker = Buffer.from([255, 255, 255, 255, 0, 0, 0, 0]);

// The input may be waiting on a provider that only checks its signal between
// reads. Release this consumer even while such a read is still pending.
async function cancellable<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return work;
  let abort!: () => void;
  try {
    return await new Promise<T>((resolve, reject) => {
      abort = () => reject(signal.reason);
      signal.addEventListener('abort', abort, { once: true });
      work.then(resolve, reject);
      if (signal.aborted) abort();
    });
  } finally {
    signal.removeEventListener('abort', abort);
  }
}

function legacyStream(arrow: ArrowReaders, data: Buffer, options: Projection) {
  const end = data.readInt32LE(0) === -1 ? marker : marker.subarray(4);
  if (!data.subarray(-end.length).equals(end)) throw new RangeError('Missing Arrow IPC end marker');
  // Decode the frames *before* the marker. A truncated Int64 body can itself
  // end in ff ff ff ff 00 00 00 00. The complete body must still be present.
  const frames = data.subarray(0, -end.length);
  const table = arrow.tableFromIPC(frames, options);
  // If two markers are adjacent, also distinguish valid payload from a second terminator.
  if (frames.subarray(-end.length).equals(end)) arrow.tableFromIPC(data, options);
  return table;
}

async function* fileBatches(input: FileReader, signal?: AbortSignal): AsyncGenerator<Schema | RecordBatch> {
  yield input.schema;
  for (let i = 0; i < input.numRecordBatches; i++) {
    signal?.throwIfAborted();
    yield await input.readBatch(i);
  }
}

async function* checkedBytes(ctx: FileBasedParserContext, size: number | undefined) {
  let received = 0;
  const input = await ctx.reader.openFile(ctx.configuration, ctx.file, ctx.signal);
  for await (const chunk of input) {
    ctx.signal?.throwIfAborted();
    if (!(chunk instanceof Uint8Array)) throw new TypeError('Expected Arrow IPC bytes');
    if (!chunk.byteLength) continue;
    received += chunk.byteLength;
    if (size !== undefined && received > size) throw new RangeError('File exceeds its listed size');
    yield chunk;
  }
  ctx.signal?.throwIfAborted();
  if (size !== undefined && received !== size) throw new RangeError('Incomplete file');
}

/** Yield the physical schema first. Discovery can then close the scan immediately. */
export async function* featherBatches(
  ctx: FileBasedParserContext, location: string, size: number | undefined, columns?: readonly string[],
): AsyncGenerator<Schema | RecordBatch> {
  const { signal, reader, configuration, file } = ctx;
  signal?.throwIfAborted();
  const arrow: ArrowReaders = await import('arrow-typescript')
    .catch((error) => rethrowDriverError(error, ['arrow-typescript']));
  const options = { ...(columns && { columns }), ...(signal && { signal }) };
  signal?.throwIfAborted();
  const source = checkedBytes(ctx, size);
  try {
    if (arrow.openIPCFileAsync && reader.readFileRange && size !== undefined && size >= magic.length) {
      const prefix = await cancellable(reader.readFileRange(configuration, file, 0, magic.length, signal), signal);
      if (prefix && prefix.length !== magic.length) throw new RangeError('Incomplete Arrow file prefix');
      if (prefix && magic.equals(prefix)) {
        const input = await arrow.openIPCFileAsync({
          size,
          async readAt(offset, length) {
            signal?.throwIfAborted();
            const data = await cancellable(reader.readFileRange!(configuration, file, offset, offset + length, signal), signal);
            if (data?.byteLength !== length) throw new RangeError('Incomplete Arrow file range');
            return data;
          },
        }, options);
        yield* fileBatches(input, signal);
        return;
      }
    }

    // Probe the magic on the same iterator that supplies the stream. The
    // provider may split the prefix or reuse its buffer on the following pull.
    const start = Buffer.alloc(magic.length);
    let filled = 0;
    let remaining: Uint8Array | undefined;
    while (filled < start.length) {
      const part = await cancellable(source.next(), signal);
      if (part.done) throw new RangeError('Truncated Arrow IPC prefix');
      const count = Math.min(part.value.length, start.length - filled);
      start.set(part.value.subarray(0, count), filled);
      filled += count;
      remaining = part.value.subarray(count);
    }
    async function* replay() {
      yield start;
      if (remaining?.length) yield remaining;
      remaining = undefined;
      yield* source;
    }

    if (magic.equals(start)) {
      yield* fileBatches(arrow.openIPCFile(await cancellable(buffer(replay()), signal), options), signal);
    } else if (arrow.openIPCStream) {
      const stream = await arrow.openIPCStream(replay(), { ...options, requireEndMarker: true });
      try {
        yield stream.schema;
        yield* stream.batches;
      } finally {
        await stream.close();
      }
    } else {
      // Legacy readIPCStream stops at the marker without validating trailing
      // bytes. The complete-buffer decoder checks the whole stored object.
      const table = legacyStream(arrow, await cancellable(buffer(replay()), signal), options);
      yield table.schema;
      yield* table.batches;
    }
    signal?.throwIfAborted();
  } catch (error) {
    signal?.throwIfAborted();
    if (error instanceof ConfigurationError) throw error;
    if (error instanceof RangeError && columns) {
      const missing = columns.find((name) => error.message === 'Unknown column: ' + name);
      if (missing) throw new ConfigurationError(`Feather file ${location} does not contain column ${missing}`);
    }
    throw new SyntaxError(`Could not parse Feather file ${location}`, { cause: error });
  } finally {
    const closed = source.return(undefined);
    if (signal?.aborted) void closed.catch(() => {});
    else await closed;
  }
}
