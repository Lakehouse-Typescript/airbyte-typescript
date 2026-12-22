import { stat } from 'node:fs/promises';
import { resolve } from 'node:path';
import { ConfigurationError } from '../core/errors.js';
import { canonicalLocalPath, isMissingLocalPath } from '../core/local-path.js';

type LocalFileRole = 'source' | 'destination' | 'destination lock' | 'state' | 'state lock';

interface LocalFile {
  role: LocalFileRole;
  path: string | undefined;
}

export async function assertSeparateLocalFiles(files: LocalFile[]): Promise<void> {
  const paths = files.flatMap(({ role, path }) => path === undefined ? [] : [{ role, path: resolve(path) }]);
  if (paths.length < 2) return;
  const identities = await Promise.all(paths.map(async ({ path }) => {
    const canonical = await canonicalLocalPath(path);
    try {
      const info = await stat(path, { bigint: true });
      return { device: info.dev, inode: info.ino, canonical };
    } catch (error) {
      if (isMissingLocalPath(error)) return { canonical };
      throw error;
    }
  }));
  for (let index = 0; index < paths.length; index++) {
    for (let other = index + 1; other < paths.length; other++) {
      const first = paths[index]!;
      const second = paths[other]!;
      const a = identities[index];
      const b = identities[other];
      const sameFile = a?.canonical === b?.canonical
        || (a !== undefined && b !== undefined && 'inode' in a && 'inode' in b
          && a.inode !== 0n && a.device === b.device && a.inode === b.inode);
      if (sameFile) throw new ConfigurationError(`The ${first.role} and ${second.role} must use different local files`);
    }
  }
}

