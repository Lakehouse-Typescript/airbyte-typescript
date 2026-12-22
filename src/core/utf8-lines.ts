import { ConfigurationError } from './errors.js';

export async function* readUtf8Lines(
  chunks: AsyncIterable<Uint8Array>,
  path: string,
  signal?: AbortSignal,
  maxLineBytes?: number,
): AsyncGenerator<string> {
  if (maxLineBytes !== undefined && (!Number.isSafeInteger(maxLineBytes) || maxLineBytes < 1)) {
    throw new TypeError('maxLineBytes must be a positive safe integer');
  }
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  let fragments: Buffer[] = [];
  let fragmentBytes = 0;
  let lineNumber = 0;
  let skipLineFeed = false;
  const decodeLine = (last: Buffer): string => {
    lineNumber += 1;
    const lineBytes = fragmentBytes + last.byteLength;
    if (maxLineBytes !== undefined && lineBytes > maxLineBytes) {
      throw new ConfigurationError(`${path} line ${lineNumber} exceeds the ${maxLineBytes}-byte limit`);
    }
    const bytes = fragments.length === 0 ? last : Buffer.concat([...fragments, last]);
    fragments = [];
    fragmentBytes = 0;
    try {
      return decoder.decode(bytes);
    } catch (error) {
      throw new SyntaxError(`Invalid UTF-8 in ${path} at line ${lineNumber}`, { cause: error });
    }
  };

  for await (const chunk of chunks) {
    signal?.throwIfAborted();
    const bytes = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    if (bytes.length === 0) continue;
    let start = skipLineFeed && bytes[0] === 0x0a ? 1 : 0;
    skipLineFeed = false;
    for (let index = start; index < bytes.length; index += 1) {
      const byte = bytes[index];
      if (byte !== 0x0a && byte !== 0x0d) continue;
      yield decodeLine(bytes.subarray(start, index));
      if (byte === 0x0d) {
        if (index + 1 === bytes.length) skipLineFeed = true;
        else if (bytes[index + 1] === 0x0a) index += 1;
      }
      start = index + 1;
    }
    if (start < bytes.length) {
      const fragment = bytes.subarray(start);
      fragmentBytes += fragment.byteLength;
      if (maxLineBytes !== undefined && fragmentBytes > maxLineBytes) {
        throw new ConfigurationError(`${path} line ${lineNumber + 1} exceeds the ${maxLineBytes}-byte limit`);
      }
      fragments.push(fragment);
    }
  }
  signal?.throwIfAborted();
  if (fragments.length > 0) yield decodeLine(Buffer.alloc(0));
}

