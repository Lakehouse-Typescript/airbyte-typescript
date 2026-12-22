import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { assertAirbyteMessage } from '../protocol/messages.js';
import type { AirbyteStateMessage, JsonObject } from '../protocol/types.js';
import type { StateStore } from '../engine/sync.js';
import { FileStateStore } from '../state/file-state-store.js';
import type { ControlPlaneRepository } from './sqlite-store.js';
import type { JobAttemptReference } from './job-claim.js';

export function decodeConnectionState(value: JsonObject): AirbyteStateMessage[] {
  if (!Array.isArray(value.states)) throw new Error('Stored connection state is invalid');
  return value.states.map((state) => {
    const message: unknown = { type: 'STATE', state };
    assertAirbyteMessage(message, 'Stored connection state');
    if (message.type !== 'STATE') throw new Error('Stored connection state is invalid');
    return message.state;
  });
}

export class ConnectionStateStore implements StateStore {
  constructor(
    private readonly repository: ControlPlaneRepository,
    private readonly connectionId: string,
    private readonly dataDirectory: string,
    private readonly attempt?: JobAttemptReference,
  ) {}

  async load(): Promise<AirbyteStateMessage[] | undefined> {
    const saved = await this.repository.getConnectionState(this.connectionId);
    if (saved !== undefined) return saved;
    const legacy = await new FileStateStore(this.legacyPath()).load();
    if (legacy === undefined) return undefined;
    return await this.repository.initializeConnectionState(this.connectionId, legacy, this.attempt);
  }

  async save(states: AirbyteStateMessage[]): Promise<void> {
    await this.repository.saveConnectionState(this.connectionId, states, this.attempt);
  }

  private legacyPath(): string {
    return join(this.dataDirectory, 'state', this.connectionId + '.json');
  }
}

export async function migrateLegacyConnectionStates(
  repository: ControlPlaneRepository,
  dataDirectory: string,
): Promise<void> {
  const directory = join(dataDirectory, 'state');
  let entries: string[];
  try {
    entries = await readdir(directory);
  } catch (error) {
    if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') return;
    throw error;
  }
  for (const entry of entries) {
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.json$/iu.test(entry)) continue;
    const connectionId = entry.slice(0, -5);
    if (!await repository.getConnection(connectionId)) continue;
    if (await repository.getConnectionState(connectionId) !== undefined) continue;
    const states = await new FileStateStore(join(directory, entry)).load();
    await repository.initializeConnectionState(connectionId, states ?? []);
  }
}
