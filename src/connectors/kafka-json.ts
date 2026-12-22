import { ConfigurationError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import type { JsonObject } from '../protocol/types.js';

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function parseKafkaJsonRecord(value: Buffer): JsonObject {
  let text: string;
  try {
    text = utf8Decoder.decode(value);
  } catch (error) {
    throw new ConfigurationError('Kafka JSON message must contain valid UTF-8', { cause: error });
  }
  let parsed: unknown;
  try {
    parsed = parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) throw new ConfigurationError('Kafka JSON message: ' + error.message, { cause: error });
    throw new ConfigurationError('Kafka JSON message could not be decoded', { cause: error });
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new ConfigurationError('Kafka JSON messages must contain a JSON object');
  }
  return parsed as JsonObject;
}
