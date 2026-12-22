import type {
  AirbyteMessage,
  AirbyteStateMessage,
  AirbyteStateStream,
  JsonObject,
} from '../protocol/types.js';
import { normalizeAirbyteStateSnapshot } from '../protocol/state.js';

export class ConnectorStateManager {
  private readonly streamStates = new Map<string, AirbyteStateStream>();
  private sharedState: JsonObject | null | undefined;
  private legacyState: JsonObject | null | undefined;

  constructor(states: AirbyteStateMessage[] = []) {
    if (states.length === 0) return;

    const types = new Set(states.map((state) => state.type ?? 'LEGACY'));
    if (types.size !== 1) {
      throw new TypeError('State input cannot mix STREAM, GLOBAL, and LEGACY messages');
    }
    states = normalizeAirbyteStateSnapshot(states);

    const type = states[0]?.type ?? 'LEGACY';
    if (type === 'GLOBAL') {
      const global = states[0]?.global;
      if (!global) throw new TypeError('GLOBAL state must include its global state');
      this.sharedState = cloneNullable(global.shared_state);
      for (const stream of global.stream_states) this.storeStreamState(stream);
      return;
    }

    if (type === 'STREAM') {
      for (const state of states) {
        if (!state.stream) throw new TypeError('STREAM state must include its stream state');
        this.storeStreamState(state.stream);
      }
      return;
    }

    this.legacyState = cloneNullable(states[0]?.data);
  }

  getStreamState(name: string, namespace?: string | null): JsonObject {
    const state = this.streamStates.get(streamKey(name, namespace))?.stream_state;
    return state === undefined || state === null ? {} : structuredClone(state);
  }

  setStreamState(name: string, namespace: string | null | undefined, state: JsonObject | null): void {
    this.streamStates.set(streamKey(name, namespace), {
      stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
      stream_state: structuredClone(state),
    });
  }

  getSharedState(): JsonObject | null | undefined {
    return cloneNullable(this.sharedState);
  }

  setSharedState(state: JsonObject | null | undefined): void {
    this.sharedState = cloneNullable(state);
  }

  getLegacyState(): JsonObject | null | undefined {
    return cloneNullable(this.legacyState);
  }

  setLegacyState(state: JsonObject | null | undefined): void {
    this.legacyState = cloneNullable(state);
  }

  createStreamStateMessage(name: string, namespace?: string | null): AirbyteMessage {
    const stored = this.streamStates.get(streamKey(name, namespace));
    const stream: AirbyteStateStream = stored
      ? structuredClone(stored)
      : {
        stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
        stream_state: {},
      };
    return { type: 'STATE', state: { type: 'STREAM', stream } };
  }

  createGlobalStateMessage(): AirbyteMessage {
    const global = {
      ...(this.sharedState === undefined ? {} : { shared_state: cloneNullable(this.sharedState) }),
      stream_states: [...this.streamStates.values()].map((state) => structuredClone(state)),
    };
    return { type: 'STATE', state: { type: 'GLOBAL', global } };
  }

  createLegacyStateMessage(): AirbyteMessage {
    return {
      type: 'STATE',
      state: {
        type: 'LEGACY',
        ...(this.legacyState === undefined ? {} : { data: cloneNullable(this.legacyState) }),
      },
    };
  }

  private storeStreamState(state: AirbyteStateStream): void {
    const descriptor = state.stream_descriptor;
    this.streamStates.set(streamKey(descriptor.name, descriptor.namespace), structuredClone(state));
  }
}

function streamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function cloneNullable<T extends JsonObject | null | undefined>(value: T): T {
  return value === undefined ? value : structuredClone(value);
}
