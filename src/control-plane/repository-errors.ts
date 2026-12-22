import { isDeepStrictEqual } from 'node:util';
import type { ConnectionResource } from './types.js';
import { ConnectionUpdateConflictError } from '../error-definitions.js';


export { ConnectionUpdateConflictError } from '../error-definitions.js';

export { ConnectionUnavailableError } from '../error-definitions.js';

export { ConnectionDependencyUnavailableError } from '../error-definitions.js';

export { WorkspaceUnavailableError } from '../error-definitions.js';

export { ConnectionWorkspaceConflictError } from '../error-definitions.js';

export function assertConnectionSnapshot(
  current: ConnectionResource | undefined,
  expected: ConnectionResource | undefined,
): void {
  if (expected !== undefined && !isDeepStrictEqual(current, expected)) throw new ConnectionUpdateConflictError();
}

export { SourceWorkspaceMoveConflictError } from '../error-definitions.js';
