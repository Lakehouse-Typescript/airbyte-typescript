import { ConfigurationError } from './errors.js';
import type { AirbyteStateMessage, StreamDescriptor } from '../protocol/types.js';

export const excludedSharedStateStreams = '__airbyte_typescript_excluded_shared_state_streams';

export function excludedSharedStreams(state: AirbyteStateMessage): string[] {
  const value = state[excludedSharedStateStreams];
  return Array.isArray(value) ? value.filter((key): key is string => typeof key === 'string') : [];
}

export function hasUnselectedState(states: AirbyteStateMessage[], selected: StreamDescriptor[]): boolean {
  const key = (stream: StreamDescriptor): string => JSON.stringify([stream.name, stream.namespace ?? null]);
  const selectedKeys = new Set(selected.map(key));
  return states.some((state) => excludedSharedStreams(state).some((stream) => !selectedKeys.has(stream))
    || state.type === 'STREAM' && state.stream != null && !selectedKeys.has(key(state.stream.stream_descriptor))
    || state.type === 'GLOBAL' && state.global?.stream_states.some((stream) => !selectedKeys.has(key(stream.stream_descriptor))) === true);
}

export function assertCanResetSelectedState(states: AirbyteStateMessage[], allStreams: boolean): void {
  if (allStreams) return;
  if (states.some((state) => state.type === 'GLOBAL' && state.global?.shared_state != null)) {
    throw new ConfigurationError(
      'Selected stream reset requires a checkpoint without shared GLOBAL state. Reset all streams to continue.',
    );
  }
  if (states.some((state) => (state.type === 'LEGACY' || state.type === undefined) && state.data != null)) {
    throw new ConfigurationError(
      'Selected stream reset requires per-stream state. Reset all connection state to continue.',
    );
  }
}
