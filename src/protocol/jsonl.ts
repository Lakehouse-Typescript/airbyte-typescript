import type { Readable, Writable } from 'node:stream';
import { parseJsonWithNumberFidelity } from '../core/json.js';
import { readUtf8Lines } from '../core/utf8-lines.js';
import { assertAirbyteMessage, isAirbyteMessage, isAirbyteMessageType, logEnvelope } from './messages.js';
import type { AirbyteMessage } from './types.js';

const DEFAULT_MAX_AIRBYTE_LINE_BYTES = 128 * 1024 * 1024;

export interface ReadAirbyteMessagesOptions {
  unrecognizedLinesAsLogs?: boolean;
  /** Maximum UTF-8 bytes per line. Defaults to 128 MiB. Use null for unlimited lines. */
  maxLineBytes?: number | null;
}

export async function* readAirbyteMessages(
  input: Readable,
  options: ReadAirbyteMessagesOptions = {},
): AsyncGenerator<AirbyteMessage> {
  const maxLineBytes = options.maxLineBytes === undefined
    ? DEFAULT_MAX_AIRBYTE_LINE_BYTES
    : options.maxLineBytes;
  if (maxLineBytes !== null && (!Number.isSafeInteger(maxLineBytes) || maxLineBytes < 1)) {
    throw new TypeError('maxLineBytes must be a positive safe integer or null');
  }
  if (input.errored) {
    // A destroy error may still be scheduled for the next tick.
    input.once('error', () => undefined);
    throw input.errored;
  }
  if (input.readableEnded) return;
  if (input.destroyed) throw new Error('Airbyte input closed before it was read');
  let lineNumber = 0;
  let inputError: Error | undefined;
  const onInputError = (error: Error): void => {
    inputError = error;
  };
  const onInputClose = (): void => {
    if (!input.readableEnded && inputError === undefined) {
      inputError = new Error('Airbyte input closed before the stream ended');
    }
  };
  input.on('error', onInputError);
  input.on('close', onInputClose);

  try {
    for await (const line of readUtf8Lines(
      protocolChunks(input),
      'Airbyte JSONL',
      undefined,
      maxLineBytes ?? undefined,
    )) {
      lineNumber += 1;
      if (line.trim().length === 0) continue;

      let parsed: unknown;
      try {
        parsed = parseJsonWithNumberFidelity(line);
      } catch (error) {
        const looksLikeMessage = looksLikeAirbyteMessage(line);
        if (options.unrecognizedLinesAsLogs === true && !looksLikeMessage) {
          yield logEnvelope(line);
          continue;
        }
        const detail = error instanceof Error ? error.message : String(error);
        throw new SyntaxError(`Invalid Airbyte JSONL at line ${lineNumber}: ${detail}`);
      }

      if (!isAirbyteMessage(parsed)) {
        const messageType = typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
          ? (parsed as Record<string, unknown>).type : undefined;
        if (options.unrecognizedLinesAsLogs === true && !isAirbyteMessageType(messageType)) {
          yield logEnvelope(line);
          continue;
        }
        throw new TypeError(`Line ${lineNumber} is not a recognized AirbyteMessage envelope`);
      }
      yield parsed;
    }
    if (inputError !== undefined) throw inputError;
  } catch (error) {
    throw inputError ?? error;
  } finally {
    input.removeListener('error', onInputError);
    input.removeListener('close', onInputClose);
  }
}

async function* protocolChunks(input: Readable): AsyncGenerator<Uint8Array> {
  let trailingSurrogate = '';
  for await (const chunk of input.iterator({ destroyOnReturn: false })) {
    if (typeof chunk === 'string') {
      let text = trailingSurrogate + chunk;
      trailingSurrogate = '';
      const last = text.charCodeAt(text.length - 1);
      if (last >= 0xd800 && last <= 0xdbff) {
        trailingSurrogate = text.slice(-1);
        text = text.slice(0, -1);
      }
      if (/[\uD800-\uDFFF]/u.test(text)) throw new SyntaxError('Invalid UTF-16 in Airbyte input');
      if (text.length > 0) yield Buffer.from(text, 'utf8');
    } else {
      if (!(chunk instanceof Uint8Array)) throw new TypeError('Airbyte input must contain bytes or strings');
      if (trailingSurrogate.length > 0 && chunk.byteLength > 0) throw new SyntaxError('Invalid UTF-16 in Airbyte input');
      yield chunk;
    }
  }
  if (trailingSurrogate.length > 0) throw new SyntaxError('Invalid UTF-16 in Airbyte input');
}

function looksLikeAirbyteMessage(line: string): boolean {
  if (!/^\s*\{/u.test(line)) return false;
  let depth = 0;
  const tokens = /"(?:[^"\\]|\\.)*"|[{}\[\]]/gu;
  for (const token of line.matchAll(tokens)) {
    if (token[0] === '{' || token[0] === '[') { depth += 1; continue; }
    if (token[0] === '}' || token[0] === ']') { depth -= 1; continue; }
    if (depth !== 1) continue;
    try {
      if (JSON.parse(token[0]) !== 'type') continue;
      const value = /^\s*:\s*("(?:[^"\\]|\\.)*")/u.exec(line.slice(token.index! + token[0].length));
      if (value !== null && isAirbyteMessageType(JSON.parse(value[1]!) as unknown)) return true;
    } catch {
      // An invalid string cannot identify a protocol message.
    }
  }
  return false;
}

export async function writeAirbyteMessage(output: Writable, message: AirbyteMessage): Promise<void> {
  assertAirbyteMessage(message, 'Output');
  const line = `${JSON.stringify(message)}\n`;
  await new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      output.removeListener('error', onError);
      output.removeListener('close', onClose);
    };
    const onError = (error: Error): void => { cleanup(); reject(error); };
    const onClose = (): void => {
      cleanup();
      reject(output.errored ?? new Error('Airbyte output closed before the message was written'));
    };
    if (output.destroyed || output.writableEnded) {
      reject(output.errored ?? new Error('Airbyte output is closed'));
      return;
    }
    output.once('error', onError);
    output.once('close', onClose);
    try {
      output.write(line, (error?: Error | null) => {
        if (error) {
          reject(error);
          return;
        }
        cleanup();
        resolve();
      });
    } catch (error) {
      cleanup();
      reject(error);
    }
  });
}

export async function writeAirbyteMessages(
  output: Writable,
  messages: AsyncIterable<AirbyteMessage>,
): Promise<void> {
  for await (const message of messages) await writeAirbyteMessage(output, message);
}
