import { lstat, readlink, realpath } from 'node:fs/promises';
import { basename, dirname, join, resolve } from 'node:path';

export async function canonicalLocalPath(path: string): Promise<string> {
  const absolute = resolve(path);
  try {
    return await realpath(absolute);
  } catch (error) {
    if (!isMissingLocalPath(error)) throw error;
  }
  try {
    if ((await lstat(absolute)).isSymbolicLink()) {
      return await canonicalLocalPath(resolve(dirname(absolute), await readlink(absolute)));
    }
  } catch (error) {
    if (!isMissingLocalPath(error)) throw error;
  }
  const parent = dirname(absolute);
  if (parent === absolute) return absolute;
  return join(await canonicalLocalPath(parent), basename(absolute));
}

export function isMissingLocalPath(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error
    && (error.code === 'ENOENT' || error.code === 'ENOTDIR');
}
