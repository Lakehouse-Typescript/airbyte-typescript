import { open } from 'node:fs/promises';
import { rethrowAfterCleanup } from './cleanup.js';

export async function syncLocalDirectory(path: string): Promise<void> {
  try {
    const directory = await open(path, 'r');
    try {
      await directory.sync();
      } catch (error) {
        return await rethrowAfterCleanup(error, () => directory.close());
    }
      await directory.close();
  } catch (error) {
    if (process.platform === 'win32' && typeof error === 'object' && error !== null && 'code' in error
      && (error.code === 'EPERM' || error.code === 'EISDIR' || error.code === 'EINVAL')) return;
    throw error;
  }
}
