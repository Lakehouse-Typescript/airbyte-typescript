import type { AirbyteMessage } from './types.js';

/** Preserve records and checkpoints when a destination buffers incoming messages. */
export function snapshotDestinationMessage(message: AirbyteMessage): AirbyteMessage {
  return message.type === 'RECORD' || message.type === 'STATE' ? structuredClone(message) : message;
}
