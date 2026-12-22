import { SyncError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import type { AirbyteFailureType } from '../protocol/types.js';

export async function readJsonResponse(response: Response, source: string, invalidJsonType?: AirbyteFailureType): Promise<unknown> {
  try {
    return parseJsonResponse(await readJsonText(response, source), source, invalidJsonType);
  } catch (error) {
    if (error instanceof SyncError) throw error;
    throw new SyncError(source + ' returned invalid JSON', { cause: error }, invalidJsonType);
  }
}

export async function readJsonText(response: Response, source: string): Promise<string> {
  return decodeJsonBytes(await response.arrayBuffer(), source);
}

export function decodeJsonBytes(bytes: ArrayBuffer | Uint8Array, source: string): string {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  } catch (error) {
    throw new SyncError(source + ' returned invalid UTF-8', { cause: error });
  }
}

export function parseJsonResponse(text: string, source: string, invalidJsonType?: AirbyteFailureType): unknown {
  try {
    return parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new SyncError(source + ' returned a JSON number that cannot be represented without losing precision', { cause: error });
    }
    throw new SyncError(source + ' returned invalid JSON', { cause: error }, invalidJsonType);
  }
}
