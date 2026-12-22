import { parseJsonWithNumberFidelity } from '../core/json.js';
import { parseAirbyteStateMessages } from '../protocol/messages.js';
import type { AirbyteStateMessage } from '../protocol/types.js';

export function parseAirbyteStateFile(text: string, path: string): AirbyteStateMessage[] | undefined {
  const states: AirbyteStateMessage[] = [];
  for (const [index, line] of text.split(/\r?\n/u).entries()) {
    if (line.trim().length === 0) continue;
    try {
      const value = parseJsonWithNumberFidelity(line);
      for (const state of parseAirbyteStateMessages(value)) states.push(state);
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      throw new TypeError(`Invalid state file ${path} at line ${index + 1}: ${detail}`, { cause: error });
    }
  }
  return states.length > 0 ? states : undefined;
}
