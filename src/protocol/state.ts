import { ConfigurationError, ProtocolError } from '../core/errors.js';
import { assertAirbyteMessage } from './messages.js';
import type { AirbyteStateMessage, JsonObject } from './types.js';

export type AirbyteStateMessageType = 'STREAM' | 'GLOBAL' | 'LEGACY';

export function airbyteStateType(state: AirbyteStateMessage): AirbyteStateMessageType {
  return state.type ?? 'LEGACY';
}

export function airbyteStateScope(state: AirbyteStateMessage): string {
  const type = airbyteStateType(state);
  if (type === 'STREAM') {
    const descriptor = state.stream?.stream_descriptor;
    if (!descriptor) throw new ProtocolError('A STREAM state must include its stream descriptor');
    return `STREAM:${JSON.stringify([descriptor.name, descriptor.namespace ?? null])}`;
  }
  if (type === 'GLOBAL' && !state.global) {
    throw new ProtocolError('A GLOBAL state must include its global state');
  }
  return type;
}

export function normalizeAirbyteStateSnapshot(states: AirbyteStateMessage[]): AirbyteStateMessage[] {
  const latest = new Map<string, AirbyteStateMessage>();
  let type: AirbyteStateMessageType | undefined;
  for (const state of states) {
    assertAirbyteMessage({ type: 'STATE', state }, 'Saved state');
    const scope = airbyteStateScope(state);
    const currentType = airbyteStateType(state);
    if (type !== undefined && type !== currentType) {
      throw new ConfigurationError('Saved state cannot mix STREAM, GLOBAL, and LEGACY messages');
    }
    type = currentType;
    latest.set(scope, state);
  }
  return [...latest.values()];
}

export function airbyteStreamState(
  states: readonly AirbyteStateMessage[] | undefined,
  name: string,
  namespace?: string | null,
): JsonObject {
  const matches = (descriptor: { name: string; namespace?: string | null }): boolean =>
    descriptor.name === name && (descriptor.namespace ?? null) === (namespace ?? null);
  const messages = states ?? [];
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    const state = messages[index]!;
    if (state.type === 'STREAM' && state.stream && matches(state.stream.stream_descriptor)) {
      return isStateObject(state.stream.stream_state) ? state.stream.stream_state : {};
    }
    if (state.type === 'GLOBAL' && state.global) {
      const stream = state.global.stream_states.find((entry) => matches(entry.stream_descriptor));
      return isStateObject(stream?.stream_state) ? stream.stream_state : {};
    }
  }
  return {};
}

function isStateObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
