import { readFile } from 'node:fs/promises';
import { Utf8DecodingError } from '../error-definitions.js';


export { Utf8DecodingError } from '../error-definitions.js';

export async function readUtf8File(path: string): Promise<string> {
  const bytes = await readFile(path);
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch (error) {
    throw new Utf8DecodingError(`Invalid UTF-8 in ${path}`, { cause: error });
  }
}
