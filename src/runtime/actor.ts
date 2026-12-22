import type { Readable, Writable } from 'node:stream';
import { readUtf8File, Utf8DecodingError } from '../core/utf8-file.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { ConfigurationError, ProtocolError } from '../core/errors.js';
import { validateConfiguration } from '../core/config.js';
import {
  asJsonObject,
  assertAirbyteMessage,
  assertConfiguredAirbyteCatalog,
  assertDestinationCatalog,
  catalogEnvelope,
  checkEnvelope,
  destinationCatalogEnvelope,
  specEnvelope,
  stateEnvelope,
} from '../protocol/messages.js';
import { readAirbyteMessages, writeAirbyteMessage, writeAirbyteMessages } from '../protocol/jsonl.js';
import { parseAirbyteStateFile } from '../state/state-file.js';
import { normalizeAirbyteStateSnapshot } from '../protocol/state.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

export interface ActorIo {
  input: Readable;
  output: Writable;
  error: Writable;
}

export type ActorCommand = 'spec' | 'check' | 'discover' | 'read' | 'write';

interface Invocation {
  command: ActorCommand;
  options: Map<string, string>;
}

const supportedOptions = new Set(['config', 'catalog', 'state']);

function parseInvocation(args: string[]): Invocation {
  const [rawCommand, ...rest] = args;
  if (rawCommand !== 'spec' && rawCommand !== 'check' && rawCommand !== 'discover'
    && rawCommand !== 'read' && rawCommand !== 'write') {
    throw new TypeError('Expected one of: spec, check, discover, read, write');
  }

  const options = new Map<string, string>();
  for (let index = 0; index < rest.length; index += 1) {
    const token = rest[index];
    if (!token?.startsWith('--')) throw new TypeError(`Unexpected argument: ${token ?? ''}`);
    const key = token.slice(2);
    if (!supportedOptions.has(key)) throw new TypeError(`Unknown option: ${token}`);
    const value = rest[index + 1];
    if (!value || value.startsWith('--')) throw new TypeError(`Expected a value after ${token}`);
    options.set(key, value);
    index += 1;
  }
  return { command: rawCommand, options };
}

function requiredPath(invocation: Invocation, name: 'config' | 'catalog'): string {
  const path = invocation.options.get(name);
  if (!path) throw new TypeError(`--${name} is required for ${invocation.command}`);
  return path;
}

async function readJsonObject(path: string, label: string): Promise<JsonObject> {
  let value: unknown;
  try {
    value = parseJsonWithNumberFidelity(await readUtf8File(path));
  } catch (error) {
    if (error instanceof Utf8DecodingError) throw error;
    if (error instanceof JsonNumberPrecisionError) {
      throw new TypeError(`Invalid ${label} JSON from ${path}: ${error.message}`, { cause: error });
    }
    throw new TypeError(`Could not read ${label} JSON from ${path}`, { cause: error });
  }
  return asJsonObject(value, label);
}

function asConfiguredCatalog(value: JsonObject): ConfiguredAirbyteCatalog {
  assertConfiguredAirbyteCatalog(value, 'Catalog');
  return value as unknown as ConfiguredAirbyteCatalog;
}

async function readState(path: string | undefined): Promise<AirbyteStateMessage[] | undefined> {
  if (!path) return undefined;
  const text = await readUtf8File(path);
  const states = parseAirbyteStateFile(text, path);
  return states === undefined ? undefined : normalizeAirbyteStateSnapshot(states);
}

async function emitCheck(
  specification: ConnectorSpecification,
  configuration: JsonObject,
  check: (config: JsonObject, signal?: AbortSignal) => AirbyteConnectionStatus | Promise<AirbyteConnectionStatus>,
  output: Writable,
  signal?: AbortSignal,
): Promise<void> {
  let result: AirbyteConnectionStatus;
  try {
    signal?.throwIfAborted();
    validateConfiguration(specification, configuration);
    result = await check(configuration, signal);
    signal?.throwIfAborted();
  } catch (error) {
    if (!(error instanceof ConfigurationError)) throw error;
    result = { status: 'FAILED', message: error.message };
  }
  await writeAirbyteMessage(output, checkEnvelope(result));
}

async function sourceSpecification(source: AirbyteSource, signal?: AbortSignal): Promise<ConnectorSpecification> {
  signal?.throwIfAborted();
  const specification = await source.spec(signal);
  signal?.throwIfAborted();
  assertAirbyteMessage(specEnvelope(specification), 'Source specification');
  return specification;
}

async function destinationSpecification(
  destination: AirbyteDestination,
  signal?: AbortSignal,
): Promise<ConnectorSpecification> {
  signal?.throwIfAborted();
  const specification = await destination.spec(signal);
  signal?.throwIfAborted();
  assertAirbyteMessage(specEnvelope(specification), 'Destination specification');
  return specification;
}

function writeError(output: Writable, error: unknown): void {
  const message = error instanceof Error ? error.message : String(error);
  output.write(`${message}\n`);
}

export async function runSourceActor(
  source: AirbyteSource,
  args: string[],
  io: ActorIo = { input: process.stdin, output: process.stdout, error: process.stderr },
  signal?: AbortSignal,
): Promise<number> {
  try {
    signal?.throwIfAborted();
    const invocation = parseInvocation(args);
    switch (invocation.command) {
      case 'spec':
        await writeAirbyteMessage(io.output, specEnvelope(await sourceSpecification(source, signal)));
        break;
      case 'check': {
        const specification = await sourceSpecification(source, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        await emitCheck(specification, configuration, (config, requestSignal) => source.check(config, requestSignal), io.output, signal);
        break;
      }
      case 'discover': {
        const specification = await sourceSpecification(source, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        validateConfiguration(specification, configuration);
        const catalog: AirbyteCatalog = await source.discover(configuration, signal);
        await writeAirbyteMessage(io.output, catalogEnvelope(catalog));
        break;
      }
      case 'read': {
        const specification = await sourceSpecification(source, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        validateConfiguration(specification, configuration);
        const catalog = asConfiguredCatalog(await readJsonObject(requiredPath(invocation, 'catalog'), 'Catalog'));
        const state = await readState(invocation.options.get('state'));
        const messages = await source.read(configuration, catalog, state, signal);
        await writeAirbyteMessages(io.output, messages);
        break;
      }
      case 'write':
        throw new TypeError('The write command is available on destination actors');
      default:
        return assertNever(invocation.command);
    }
    signal?.throwIfAborted();
    return 0;
  } catch (error) {
    writeError(io.error, error);
    return 1;
  }
}

export async function runDestinationActor(
  destination: AirbyteDestination,
  args: string[],
  io: ActorIo = { input: process.stdin, output: process.stdout, error: process.stderr },
  signal?: AbortSignal,
): Promise<number> {
  try {
    signal?.throwIfAborted();
    const invocation = parseInvocation(args);
    switch (invocation.command) {
      case 'spec':
        await writeAirbyteMessage(io.output, specEnvelope(await destinationSpecification(destination, signal)));
        break;
      case 'check': {
        const specification = await destinationSpecification(destination, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        await emitCheck(specification, configuration, (config, requestSignal) => destination.check(config, requestSignal), io.output, signal);
        break;
      }
      case 'write': {
        const specification = await destinationSpecification(destination, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        validateConfiguration(specification, configuration);
        const catalog = asConfiguredCatalog(await readJsonObject(requiredPath(invocation, 'catalog'), 'Catalog'));
        const states = await destination.write(
          configuration,
          catalog,
          readAirbyteMessages(io.input),
          async (message: AirbyteMessage) => {
            assertAirbyteMessage(message, 'Destination message');
            if (message.type === 'STATE') return;
            if (message.type !== 'LOG' && message.type !== 'TRACE' && message.type !== 'CONTROL') {
              throw new ProtocolError(`Destination emitted ${message.type} through its message callback`);
            }
            await writeAirbyteMessage(io.output, message);
          },
          signal,
        );
        for await (const state of states) await writeAirbyteMessage(io.output, stateEnvelope(state));
        break;
      }
      case 'discover': {
        if (!destination.discover) {
          throw new TypeError('Destination discovery is not available on this connector');
        }
        const specification = await destinationSpecification(destination, signal);
        const configuration = await readJsonObject(requiredPath(invocation, 'config'), 'Configuration');
        validateConfiguration(specification, configuration);
        const catalog = await destination.discover(configuration, signal);
        assertDestinationCatalog(catalog, 'Destination discovery result');
        const message = destinationCatalogEnvelope(catalog);
        assertAirbyteMessage(message, 'Destination discovery result');
        await writeAirbyteMessage(io.output, message);
        break;
      }
      case 'read':
        throw new TypeError(`${invocation.command} is available on source actors`);
      default:
        return assertNever(invocation.command);
    }
    signal?.throwIfAborted();
    return 0;
  } catch (error) {
    writeError(io.error, error);
    return 1;
  }
}

function assertNever(value: never): never {
  throw new TypeError(`Unsupported actor command: ${String(value)}`);
}
