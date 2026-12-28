import avro from 'avsc';

type Long = number | bigint;

function validLong(value: unknown): value is Long {
  return typeof value === 'bigint' ? BigInt.asIntN(64, value) === value : Number.isSafeInteger(value);
}

// Ask avsc for the original varint. Its unpacked 8-byte representation loses
// overflow bits, which could turn a malformed ID into another valid ID.
const exactLong = avro.types.LongType.__with({
  fromBuffer(bytes: Buffer): Long {
    if (bytes.length > 10 || (bytes.length === 10 && bytes[9]! > 1)) {
      throw new RangeError('Avro long exceeds 64 bits');
    }
    let encoded = 0n;
    for (let i = bytes.length - 1; i >= 0; i--) encoded = (encoded << 7n) | BigInt(bytes[i]! & 127);
    const value = (encoded >> 1n) ^ -(encoded & 1n);
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value;
  },
  // avsc encodes field defaults while compiling a record reader.
  toBuffer(value: Long): Buffer {
    const n = BigInt(value);
    let encoded = (n << 1n) ^ (n >> 63n);
    const bytes = [];
    while (encoded > 127n) {
      bytes.push(Number(encoded & 127n) | 128);
      encoded >>= 7n;
    }
    bytes.push(Number(encoded));
    return Buffer.from(bytes);
  },
  fromJSON(value: unknown): Long {
    if (!validLong(value)) throw new RangeError('Expected an exact Avro long');
    return value;
  },
  toJSON: (value: Long) => value,
  isValid: validLong,
  compare: (a: Long, b: Long) => a < b ? -1 : a > b ? 1 : 0,
}, true);

function typeName(schema: avro.Schema): string | undefined {
  return typeof schema === 'string' ? schema : 'type' in schema ? schema.type : undefined;
}

export function compileAvroReader(schema: avro.Schema, registry: Record<string, avro.Type> = {}): avro.Type {
  return avro.Type.forSchema(schema, {
    registry,
    typeHook(branch, options) {
      if (typeName(branch) === 'long') return exactLong;
      // A custom long occupies a separate bucket in avsc. Keep the original
      // branch labels for ambiguous numeric unions such as ["int", "long"].
      if (Array.isArray(branch)) {
        const names = branch.map(typeName);
        if (names.includes('long') && names.some((type) => type === 'int' || type === 'float' || type === 'double')) {
          return new avro.types.WrappedUnionType(branch, options);
        }
      }
      return undefined;
    },
  });
}

// BlockDecoder treats a partial header or block at EOF as a clean end. Track
// framing independently so an incomplete file never advances its checkpoint.
// Only the length prefixes need buffering, even for compressed blocks.
export async function* checkedAvroChunks(
  chunks: AsyncIterable<Uint8Array>,
  expectedBytes?: number,
): AsyncGenerator<Uint8Array> {
  let received = 0;
  let skip = 4; // Magic bytes. BlockDecoder checks their contents and sync markers.
  let field: 'metadata' | 'entry' | 'count' | 'size' = 'metadata';
  let entries = 0;
  const prefix = Buffer.alloc(10);
  let used = 0;
  for await (const chunk of chunks) {
    received += chunk.byteLength;
    let offset = 0;
    while (offset < chunk.length) {
      if (skip > 0) {
        const length = Math.min(skip, chunk.length - offset);
        offset += length;
        skip -= length;
        continue;
      }
      if (used === prefix.length) throw new RangeError('Invalid Avro length');
      const byte = chunk[offset++]!;
      prefix[used++] = byte;
      if (byte & 128) continue;
      const value: unknown = exactLong.fromBuffer(prefix.subarray(0, used));
      used = 0;
      if (typeof value !== 'number' || (value < 0 && field !== 'metadata')) {
        throw new RangeError('Invalid Avro length');
      }
      switch (field) {
        case 'metadata':
          if (value === 0) {
            skip = 16;
            field = 'count';
          } else {
            // Positive counts have a key and a value per entry. A negative
            // count is followed by the byte size of the whole map block.
            entries = value < 0 ? 1 : 2 * value;
            field = 'entry';
          }
          break;
        case 'entry':
          skip = value;
          if (--entries === 0) field = 'metadata';
          break;
        case 'count':
          field = 'size';
          break;
        case 'size':
          skip = value + 16;
          field = 'count';
          break;
      }
    }
    yield chunk;
  }
  if (field !== 'count' || skip !== 0 || used !== 0) throw new RangeError('Truncated Avro container');
  // A missing whole block still leaves a valid container boundary.
  if (expectedBytes !== undefined && received !== expectedBytes) {
    throw new RangeError(`Expected ${expectedBytes} Avro bytes, received ${received}`);
  }
}
