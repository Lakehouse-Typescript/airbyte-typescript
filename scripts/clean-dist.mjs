import { lstat, rm } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

const output = fileURLToPath(new URL('../dist', import.meta.url));

try {
  const entry = await lstat(output);
  if (!entry.isDirectory() || entry.isSymbolicLink()) {
    throw new Error('Build output must be a directory and cannot be a symbolic link');
  }
  await rm(output, { recursive: true });
} catch (error) {
  if (error?.code !== 'ENOENT') throw error;
}
