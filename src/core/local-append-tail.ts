import { open } from 'node:fs/promises';
import { ConfigurationError } from './errors.js';
import { isMissingLocalPath } from './local-path.js';

export async function inspectLocalAppendTail(
  path: string,
  readLastLine: boolean,
  signal?: AbortSignal,
  maxLineBytes?: number,
): Promise<{ needsSeparator: boolean; lastLine?: string }> {
  if (maxLineBytes !== undefined && (!Number.isSafeInteger(maxLineBytes) || maxLineBytes < 1)) {
    throw new TypeError('maxLineBytes must be a positive safe integer');
  }
  signal?.throwIfAborted();
  const handle = await open(path, 'r').catch((error: unknown) => {
    if (isMissingLocalPath(error)) return undefined;
    throw error;
  });
  if (handle === undefined) return { needsSeparator: false };
  try {
    const info = await handle.stat();
    const { size } = info;
    if (!info.isFile() || !Number.isSafeInteger(size)) {
      throw new ConfigurationError(`Output must be a regular file with a supported size: ${path}`);
    }
    if (size === 0) return { needsSeparator: false };
    const last = Buffer.alloc(1);
    if ((await handle.read(last, 0, 1, size - 1)).bytesRead !== 1) {
      throw new ConfigurationError(`Output changed while checking its final record: ${path}`);
    }
    const needsSeparator = last[0] !== 0x0a && (readLastLine || last[0] !== 0x0d);
    if (!readLastLine && !needsSeparator) return { needsSeparator: false };
    if (!readLastLine) return { needsSeparator: true };

    const fragments: Buffer[] = [];
    let fragmentBytes = 0;
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const appendFragment = (fragment: Buffer): void => {
      if (fragment.length === 0) return;
      fragments.push(fragment);
      fragmentBytes += fragment.byteLength;
      if (maxLineBytes !== undefined && fragmentBytes > maxLineBytes) {
        throw new ConfigurationError(`${path} output line exceeds the ${maxLineBytes}-byte limit`);
      }
    };
    const finishLine = (): string => {
      try {
        const line = decoder.decode(Buffer.concat(fragments.reverse()));
        fragments.length = 0;
        fragmentBytes = 0;
        return line;
      } catch (error) {
        throw new ConfigurationError(`Output ends with an incomplete UTF-8 record: ${path}`, { cause: error });
      }
    };
    let position = size;
    while (position > 0) {
      signal?.throwIfAborted();
      const length = Math.min(64 * 1024, position);
      position -= length;
      const chunk = Buffer.allocUnsafe(length);
      let read = 0;
      while (read < length) {
        const result = await handle.read(chunk, read, length - read, position + read);
        if (result.bytesRead === 0) throw new ConfigurationError(`Output changed while checking its final record: ${path}`);
        read += result.bytesRead;
      }
      let end = chunk.length;
      for (let index = chunk.length - 1; index >= 0; index -= 1) {
        if (chunk[index] !== 0x0a && chunk[index] !== 0x0d) continue;
        if (index + 1 < end) appendFragment(chunk.subarray(index + 1, end));
        const line = finishLine();
        if (line.trim().length > 0) return { needsSeparator, lastLine: line };
        end = index;
      }
      if (end > 0) appendFragment(chunk.subarray(0, end));
    }
    const line = finishLine();
    return line.trim().length > 0 ? { needsSeparator, lastLine: line } : { needsSeparator };
  } finally {
    await handle.close();
  }
}
