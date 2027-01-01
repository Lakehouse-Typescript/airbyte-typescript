#!/usr/bin/env node
import { createRequire } from 'node:module';
import { randomUUID } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { realpath, rename, rm, stat, writeFile } from 'node:fs/promises';
import { readUtf8File, Utf8DecodingError } from './core/utf8-file.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from './core/json.js';
import { pathToFileURL } from 'node:url';
import { basename, dirname, join, resolve } from 'node:path';
import { runLocalSync } from './engine/sync.js';
import { AirbyteConnectorRegistry } from './connectors/registry.js';
import { asJsonObject, assertConfiguredAirbyteCatalog } from './protocol/messages.js';
import type {
  AirbyteDestination,
  AirbyteSource,
  ConfiguredAirbyteCatalog,
  JsonObject,
} from './protocol/types.js';
import { runDestinationActor, runSourceActor } from './runtime/actor.js';
import { driverInstallCommand } from './runtime/drivers.js';
import { connectorDrivers, isBuiltinConnector, listBuiltinConnectors, loadAirbyteConnector } from './runtime/load-connector.js';
import {
  dockerConnectorCommand,
  ProcessAirbyteDestination,
  ProcessAirbyteSource,
} from './runtime/process-actor.js';
import type { ProcessConnectorCommand } from './runtime/process-actor.js';
import { FileStateStore } from './state/file-state-store.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'airbyte-ts' || invokedName === 'airbyte-typescript'
  ? invokedName
  : 'airbyte';

interface Flags {
  [name: string]: string;
}

const commandFlags = {
  sync: [
    'source', 'source-executable', 'source-image', 'source-args', 'source-config',
    'destination', 'destination-executable', 'destination-image', 'destination-args', 'destination-config',
    'docker-runtime', 'docker-user', 'docker-args', 'catalog', 'state', 'socket-count', 'connector-registry-url',
  ],
  serve: ['host', 'port', 'data-dir', 'database', 'database-url', 'socket-count', 'connector-registry-url', 'no-auth'],
  'import-control-plane': ['from-sqlite', 'database-url'],
} as const;

function parseFlags(args: string[], allowed: readonly string[]): Flags {
  const flags = Object.create(null) as Flags;
  for (let index = 0; index < args.length; index += 1) {
    const token = args[index];
    if (!token?.startsWith('--')) throw new TypeError(`Expected an option, received ${token ?? ''}`);
    const name = token.slice(2);
    if (!allowed.includes(name)) throw new TypeError(`Unknown option --${name}`);
    if (Object.hasOwn(flags, name)) throw new TypeError(`--${name} can only be specified once`);
    if (name === 'no-auth') {
      flags[name] = 'true';
      continue;
    }
    const value = args[index + 1];
    if (!value || value.startsWith('--')) throw new TypeError(`Expected a value after ${token}`);
    flags[name] = value;
    index += 1;
  }
  return flags;
}

function requiredFlag(flags: Flags, name: string): string {
  const value = flags[name];
  if (!value) throw new TypeError(`--${name} is required`);
  return value;
}

async function readObject(path: string, label: string): Promise<JsonObject> {
  try {
    return asJsonObject(parseJsonWithNumberFidelity(await readUtf8File(path)), label);
  } catch (error) {
    if (error instanceof Utf8DecodingError) throw error;
    if (error instanceof JsonNumberPrecisionError) {
      throw new TypeError(`Invalid ${label} JSON from ${path}: ${error.message}`, { cause: error });
    }
    if (error instanceof TypeError && error.message.startsWith(`${label} must be`)) throw error;
    throw new TypeError(`Could not read ${label} JSON from ${path}`, { cause: error });
  }
}

async function withProcessSignalAbort<T>(operation: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const controller = new AbortController();
  const listeners = new Map<NodeJS.Signals, () => void>();
  for (const signalName of ['SIGINT', 'SIGTERM'] as const) {
    const listener = (): void => controller.abort(new Error(`Operation interrupted by ${signalName}`));
    listeners.set(signalName, listener);
    process.on(signalName, listener);
  }

  try {
    return await operation(controller.signal);
  } finally {
    for (const [signalName, listener] of listeners) process.off(signalName, listener);
  }
}

async function persistConfiguration(path: string, configuration: JsonObject): Promise<void> {
  const targetPath = await realpath(path);
  const permissions = (await stat(targetPath)).mode & 0o777;
  const temporaryPath = join(
    dirname(targetPath),
    `.${basename(targetPath)}.${randomUUID()}.tmp`,
  );
  try {
    await writeFile(temporaryPath, `${JSON.stringify(configuration, null, 2)}\n`, {
      encoding: 'utf8',
      flag: 'wx',
      mode: permissions,
    });
    await rename(temporaryPath, targetPath);
  } finally {
    await rm(temporaryPath, { force: true });
  }
}

async function readConfiguredCatalog(path: string): Promise<ConfiguredAirbyteCatalog> {
  const value = await readObject(path, 'Catalog');
  assertConfiguredAirbyteCatalog(value, 'Catalog');
  return value;
}

function processCommand(flags: Flags, role: 'source' | 'destination'): ProcessConnectorCommand | undefined {
  const command = flags[`${role}-executable`];
  const image = flags[`${role}-image`];
  if (command && image) throw new TypeError(`Use either --${role}-executable or --${role}-image`);
  if (image) {
    const dockerArgs = stringArrayFlag(flags, 'docker-args');
    return dockerConnectorCommand(image, {
      ...(flags['docker-runtime'] ? { runtime: flags['docker-runtime'] } : {}),
      ...(flags['docker-user'] ? { user: flags['docker-user'] } : {}),
      ...(dockerArgs === undefined ? {} : { args: dockerArgs }),
    });
  }
  if (!command) return undefined;
  const args = stringArrayFlag(flags, `${role}-args`) ?? [];
  return { command, args };
}

function stringArrayFlag(flags: Flags, name: string): string[] | undefined {
  const serialized = flags[name];
  if (!serialized) return undefined;
  const value: unknown = JSON.parse(serialized);
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new TypeError(`--${name} must be a JSON array of strings`);
  }
  return value;
}

async function sourceConnector(
  flags: Flags,
  registry: AirbyteConnectorRegistry,
): Promise<AirbyteSource> {
  const processCommandDefinition = processCommand(flags, 'source');
  if (processCommandDefinition) return new ProcessAirbyteSource(processCommandDefinition);
  return loadAirbyteConnector(requiredFlag(flags, 'source'), 'source', registry);
}

async function destinationConnector(
  flags: Flags,
  registry: AirbyteConnectorRegistry,
): Promise<AirbyteDestination> {
  const processCommandDefinition = processCommand(flags, 'destination');
  if (processCommandDefinition) return new ProcessAirbyteDestination(processCommandDefinition);
  return loadAirbyteConnector(requiredFlag(flags, 'destination'), 'destination', registry);
}

async function sync(flags: Flags): Promise<void> {
  const socketCount = socketCountFlag(flags);
  const sourceName = flags.source;
  const destinationName = flags.destination;
  if (!sourceName && !flags['source-executable'] && !flags['source-image']) {
    throw new TypeError('--source, --source-executable, or --source-image is required');
  }
  if (!destinationName && !flags['destination-executable'] && !flags['destination-image']) {
    throw new TypeError('--destination, --destination-executable, or --destination-image is required');
  }
  if (sourceName && (flags['source-executable'] || flags['source-image'])) {
    throw new TypeError('Choose one source connector selector');
  }
  if (destinationName && (flags['destination-executable'] || flags['destination-image'])) {
    throw new TypeError('Choose one destination connector selector');
  }
  for (const role of ['source', 'destination'] as const) {
    if (flags[`${role}-executable`] && flags[`${role}-image`]) {
      throw new TypeError(`Use either --${role}-executable or --${role}-image`);
    }
    if (flags[`${role}-args`] && !flags[`${role}-executable`]) {
      throw new TypeError(`--${role}-args requires --${role}-executable`);
    }
  }
  if (!flags['source-image'] && !flags['destination-image']) {
    for (const option of ['docker-runtime', 'docker-user', 'docker-args'] as const) {
      if (flags[option]) throw new TypeError(`--${option} requires a connector image`);
    }
  }
  const sourceConfigPath = requiredFlag(flags, 'source-config');
  const destinationConfigPath = requiredFlag(flags, 'destination-config');
  const sourceConfig = await readObject(sourceConfigPath, 'Source configuration');
  const destinationConfig = await readObject(destinationConfigPath, 'Destination configuration');

  const connectorRegistry = new AirbyteConnectorRegistry({
    ...(flags['connector-registry-url'] === undefined ? {} : { url: flags['connector-registry-url'] }),
  });
  const source = await sourceConnector(flags, connectorRegistry);
  const destination = await destinationConnector(flags, connectorRegistry);
  const catalog = flags.catalog ? await readConfiguredCatalog(flags.catalog) : undefined;
  const stateStore = flags.state ? new FileStateStore(flags.state) : undefined;
  const result = await withProcessSignalAbort((signal) => runLocalSync({
    source,
    destination,
    sourceConfig,
    destinationConfig,
    signal,
    ...(catalog === undefined ? {} : { catalog }),
    ...(stateStore === undefined ? {} : { stateStore }),
    ...(socketCount === undefined ? {} : { socketCount }),
    onControlMessage: async ({ actor, configuration }) => {
      const path = actor === 'source' ? sourceConfigPath : destinationConfigPath;
      try {
        await persistConfiguration(path, configuration);
      } catch (error) {
        const actorName = actor === 'source' ? 'source' : 'destination';
        throw new Error(
          `Could not persist ${actorName} configuration update: `
          + (error instanceof Error ? error.message : String(error)),
          { cause: error },
        );
      }
    },
  }));
  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
}

async function serve(flags: Flags): Promise<void> {
  const socketCount = socketCountFlag(flags);
  const dataDirectory = resolve(flags['data-dir'] ?? '.airbyte');
  const databaseUrl = flags['database-url'];
  const databasePath = flags.database !== undefined
    ? resolve(flags.database)
    : databaseUrl === undefined && process.env.AIRBYTE_DATABASE_URL === undefined
      ? resolve(join(dataDirectory, 'airbyte.db'))
      : undefined;
  const host = flags.host ?? '127.0.0.1';
  const port = integerFlag(flags, 'port', 8000);
  if (port < 0 || port > 65535) throw new TypeError('--port must be an integer from 0 to 65535');

  const { startControlPlane } = await import('./control-plane/start.js');
  const handle = await startControlPlane({
    host,
    port,
    ...(databasePath === undefined ? {} : { databasePath }),
    ...(databaseUrl === undefined ? {} : { databaseUrl }),
    dataDirectory,
    ...(flags['connector-registry-url'] === undefined
      ? {}
      : { connectorRegistryUrl: flags['connector-registry-url'] }),
    ...(flags['no-auth'] === 'true' ? { apiAuthentication: false } : {}),
    ...(socketCount === undefined ? {} : { socketCount }),
  });
  process.stdout.write('Airbyte API listening at ' + handle.url + '\n');
  process.stdout.write('Administration workbench available at ' + new URL('/', handle.url).href + '\n');
  await new Promise<void>((resolveWait, rejectWait) => {
    let closing = false;
    const stop = () => {
      if (closing) return;
      closing = true;
      process.off('SIGINT', stop);
      process.off('SIGTERM', stop);
      void handle.close().then(resolveWait, rejectWait);
    };
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
  });
}

async function importControlPlane(flags: Flags): Promise<void> {
  const sqlitePath = requiredFlag(flags, 'from-sqlite');
  const databaseUrl = requiredFlag(flags, 'database-url');
  const [{ Pool }, { importSqliteControlPlaneToPostgres }] = await Promise.all([
    import('pg'),
    import('./control-plane/postgres-import.js'),
  ]);
  const pool = new Pool({ connectionString: databaseUrl });
  try {
    const result = await importSqliteControlPlaneToPostgres(sqlitePath, pool);
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  } finally {
    await pool.end();
  }
}

function integerFlag(flags: Flags, name: string, fallback: number): number {
  const value = flags[name];
  if (value === undefined) return fallback;
  const parsed = Number(value);
  if (!Number.isInteger(parsed)) throw new TypeError('--' + name + ' must be an integer');
  return parsed;
}

function socketCountFlag(flags: Flags): number | undefined {
  if (flags['socket-count'] === undefined) return undefined;
  const count = integerFlag(flags, 'socket-count', 1);
  if (count < 1 || count > 1024) {
    throw new TypeError('--socket-count must be an integer from 1 to 1024');
  }
  return count;
}

async function actor(args: string[]): Promise<number> {
  const protocolArgs: string[] = [];
  let connectorRegistryUrl: string | undefined;
  for (let index = 0; index < args.length; index += 1) {
    const token = args[index];
    if (token !== '--connector-registry-url') {
      protocolArgs.push(token ?? '');
      continue;
    }
    if (connectorRegistryUrl !== undefined) {
      throw new TypeError('--connector-registry-url can only be specified once');
    }
    const value = args[index + 1];
    if (!value || value.startsWith('--')) {
      throw new TypeError('Expected a value after --connector-registry-url');
    }
    connectorRegistryUrl = value;
    index += 1;
  }

  const [role, connectorName, command, ...commandArgs] = protocolArgs;
  if (role !== 'source' && role !== 'destination') {
    throw new TypeError(`Usage: ${cliName} actor <source|destination> <connector> <protocol-command> [options] [--connector-registry-url <url-or-file>]`);
  }
  if (!connectorName || !command) {
    throw new TypeError(`Usage: ${cliName} actor <source|destination> <connector> <protocol-command> [options] [--connector-registry-url <url-or-file>]`);
  }
  const registry = new AirbyteConnectorRegistry({
    ...(connectorRegistryUrl === undefined ? {} : { url: connectorRegistryUrl }),
  });
  if (role === 'source') {
    const source = await loadAirbyteConnector(connectorName, 'source', registry);
    return withProcessSignalAbort((signal) => runSourceActor(source, [command, ...commandArgs], undefined, signal));
  }
  const destination = await loadAirbyteConnector(connectorName, 'destination', registry);
  return withProcessSignalAbort((signal) => runDestinationActor(
    destination,
    [command, ...commandArgs],
    undefined,
    signal,
  ));
}

const commandUsage: Readonly<Record<string, string>> = {
  'sync': '(--source <connector> | --source-executable <program> | --source-image <image>) --source-config <file> (--destination <connector> | --destination-executable <program> | --destination-image <image>) --destination-config <file> [--catalog <file>] [--state <file>] [--socket-count <1-1024>] [--connector-registry-url <url-or-file>]',
  'serve': '[--host 127.0.0.1] [--port 8000] [--data-dir .airbyte] [--database .airbyte/airbyte.db | --database-url <url>] [--socket-count <1-1024>] [--connector-registry-url <url-or-file>] [--no-auth]',
  'import-control-plane': '--from-sqlite <path> --database-url <postgres-url>',
  'drivers': '<source|destination> <connector> | all',
  'actor': '<source|destination> <connector> <protocol-command> [options] [--connector-registry-url <url-or-file>]',
};

function printHelp(command?: string): void {
  if (command) {
    if (!Object.hasOwn(commandUsage, command)) {
      throw new TypeError(`Unknown command: ${command}. Run ${cliName} --help for usage.`);
    }
    console.log(`Usage: ${cliName} ${command} ${commandUsage[command]}`);
    if (command === 'serve' || command === 'import-control-plane') return;
  } else {
    console.log('Airbyte TypeScript\n\nUsage:');
    for (const [name, usage] of Object.entries(commandUsage)) {
      console.log(`  ${cliName} ${name} ${usage}`);
    }
  }
  console.log();
  process.stdout.write(`Built-in sources: ${listBuiltinConnectors('source').join(', ')}\n`);
  process.stdout.write(`Built-in destinations: ${listBuiltinConnectors('destination').join(', ')}\n`);
  process.stdout.write(`Public OSS connectors resolve from the Airbyte registry by name.\n`);
  process.stdout.write(`Connector modules export a source/destination object, class, or createSource/createDestination factory.\n`);
  process.stdout.write(`Process connectors accept JSON argument arrays; Docker images mount protocol files at /airbyte.\n`);
  console.log('\nOptions:\n  -h, --help  Show this help\n  --version   Print the installed version');
  if (!command) console.log(`\nExample:\n  ${cliName} drivers all`);
}

export async function runCli(args = process.argv.slice(2)): Promise<number> {
  if (args.length === 1 && args[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return 0;
  }
  const [command, ...rest] = args;
  if (command === 'help' || command === '--help' || command === '-h' || command === undefined) {
    printHelp(command === 'help' ? rest[0] : undefined);
    return 0;
  }
  if (rest[0] === '--help' || rest[0] === '-h') {
    printHelp(command);
    return 0;
  }
  if (command === 'drivers') {
    if (rest.length === 1 && rest[0] === 'all') {
      const { peerDependencies } = createRequire(import.meta.url)('../package.json');
      console.log(driverInstallCommand(Object.keys(peerDependencies)));
      return 0;
    }
    const [role, name] = rest;
    if (rest.length !== 2 || (role !== 'source' && role !== 'destination') || !name || !isBuiltinConnector(name, role)) {
      throw new TypeError('Choose a built-in connector with ' + cliName + ' drivers <source|destination> <connector>');
    }
    console.log(driverInstallCommand(connectorDrivers(name, role)));
    return 0;
  }
  if (command === 'actor') return actor(rest);
  if (command === 'serve') {
    await serve(parseFlags(rest, commandFlags.serve));
    return 0;
  }
  if (command === 'import-control-plane') {
    await importControlPlane(parseFlags(rest, commandFlags['import-control-plane']));
    return 0;
  }
  if (command === 'sync') {
    await sync(parseFlags(rest, commandFlags.sync));
    return 0;
  }
  throw new TypeError(`Unknown command: ${command}. Run ${cliName} --help for usage.`);
}

async function main(): Promise<void> {
  try {
    process.exitCode = await runCli();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    process.stderr.write(`${message}\n`);
    process.exitCode = 1;
  }
}

function invokedDirectly(): boolean {
  if (!process.argv[1]) return false;
  try {
    return pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url;
  } catch {
    return false;
  }
}

if (invokedDirectly()) void main();
