import { rm } from 'node:fs/promises';
import { reportCleanupWarning } from './cleanup-warning.js';

export async function removeTemporaryDirectory(
  directory: string,
  onWarning?: (message: string) => void | Promise<void>,
): Promise<void> {
  try {
    await rm(directory, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 });
  } catch (error) {
    const code = typeof error === 'object' && error !== null && 'code' in error ? String(error.code) : 'unknown error';
    const message = `Could not remove temporary directory ${directory} (${code}). Remove it when access is restored.`;
    await reportCleanupWarning(message, onWarning);
  }
}
