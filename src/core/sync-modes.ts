import type { AirbyteDestinationSyncMode, AirbyteSyncMode } from '../protocol/types.js';

const destinationPreferences: Record<AirbyteSyncMode, readonly AirbyteDestinationSyncMode[]> = {
  full_refresh: ['overwrite', 'append', 'append_dedup', 'update', 'soft_delete'],
  incremental: ['append', 'append_dedup', 'update', 'soft_delete'],
};

export function isCompatibleDestinationSyncMode(source: AirbyteSyncMode, destination: AirbyteDestinationSyncMode): boolean {
  return destinationPreferences[source].includes(destination);
}

export function preferredDestinationSyncMode(
  sourceMode: AirbyteSyncMode,
  supportedModes: readonly AirbyteDestinationSyncMode[],
): AirbyteDestinationSyncMode | undefined {
  return destinationPreferences[sourceMode].find((mode) => supportedModes.includes(mode));
}
