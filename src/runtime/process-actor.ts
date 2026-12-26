import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { isAbsolute, join, relative, resolve, sep } from 'node:path';
import { once } from 'node:events';
import type { Writable } from 'node:stream';
import { StringDecoder } from 'node:string_decoder';
import type { ConnectorIPCOptions } from '../connectors/registry.js';
import { ProtocolError, SyncError } from '../core/errors.js';
import { removeTemporaryDirectory } from '../core/temporary-directory.js';
import { readAirbyteMessages, writeAirbyteMessage } from '../protocol/jsonl.js';
import { assertConfiguredAirbyteCatalog, assertDestinationCatalog } from '../protocol/messages.js';
import { airbyteStateScope } from '../protocol/state.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  DestinationCatalog,
  JsonObject,
} from '../protocol/types.js';

export interface ProcessConnectorCommand {
  command: string;
  args?: string[];
  cpuLimit?: number;
  maxMessageBytes?: number | null;
  mapPathToHost?: (
    path: string,
    directory: string | undefined,
    fileTransfer?: AirbyteFileTransferConfig,
  ) => string;
  mapPathToRuntime?: (
    path: string,
    directory: string | undefined,
    fileTransfer?: AirbyteFileTransferConfig,
  ) => string;
  buildArgs?: (
    directory: string | undefined,
    method: string,
    protocolArgs: string[],
    environment?: NodeJS.ProcessEnv,
    context?: { dataChannel?: AirbyteDataChannelConfig; fileTransfer?: AirbyteFileTransferConfig },
  ) => string[];
  cwd?: string;
  env?: NodeJS.ProcessEnv;
  onStderr?: (text: string) => void;
  /** Observe an independent snapshot of each process message. */
  onMessage?: (message: AirbyteMessage) => void | Promise<void>;
}

export interface DockerConnectorOptions {
  runtime?: string;
  mountPath?: string;
  args?: string[];
  user?: string;
  cpuLimit?: number;
  maxMessageBytes?: number | null;
}

const processGroupIds = new WeakMap<ChildProcessWithoutNullStreams, number>();
const processStopTimers = new WeakMap<ChildProcessWithoutNullStreams, NodeJS.Timeout>();

export function dockerConnectorCommand(
  image: string,
  options: DockerConnectorOptions = {},
): ProcessConnectorCommand {
  const runtime = options.runtime ?? 'docker';
  const mountPath = options.mountPath ?? '/airbyte';
  const cpuLimit = options.cpuLimit ?? dockerCpuLimit(options.args ?? []);
  if (!image) throw new TypeError('Docker connector image must be provided');
  if (!mountPath.startsWith('/')) throw new TypeError('Docker connector mountPath must be absolute');
  if (!Number.isFinite(cpuLimit) || cpuLimit <= 0) {
    throw new TypeError('Docker connector cpuLimit must be a positive finite number');
  }

  return {
    command: runtime,
    cpuLimit,
    ...(options.maxMessageBytes === undefined ? {} : { maxMessageBytes: options.maxMessageBytes }),
    mapPathToHost(path, directory, fileTransfer) {
      return fileTransfer === undefined
        ? mapMountedPathToHost(path, directory, mountPath)
        : mapMountedPathToHost(path, fileTransfer.stagingDirectory, stagingMountPath(mountPath));
    },
    mapPathToRuntime(path, directory, fileTransfer) {
      return fileTransfer === undefined
        ? mapMountedPath(path, directory, mountPath)
        : mapMountedPath(path, fileTransfer.stagingDirectory, stagingMountPath(mountPath));
    },
    buildArgs(directory, method, protocolArgs, environment, context) {
      const args = ['run', '--rm', '-i', ...(options.args ?? [])];
      if (options.user) args.push('--user', options.user);
      if (directory) args.push('--volume', `${resolve(directory)}:${mountPath}:rw`);
      if (context?.fileTransfer) {
        args.push('--volume', `${resolve(context.fileTransfer.stagingDirectory)}:${stagingMountPath(mountPath)}:rw`);
      }
      if (context?.dataChannel) {
        args.push('--volume', `${resolve(context.dataChannel.directory)}:${dataChannelMountPath(mountPath)}:rw`);
      }
      for (const [name, value] of Object.entries(environment ?? {})) {
        if (value === undefined) continue;
        const mappedValue = name === 'DATA_CHANNEL_SOCKET_PATHS' && directory
          && context?.dataChannel !== undefined
          ? value.split(',').map((path) => mapMountedPath(
            path,
            context.dataChannel!.directory,
            dataChannelMountPath(mountPath),
          )).join(',')
          : name === 'AIRBYTE_STAGING_DIRECTORY' && directory
            && context?.fileTransfer !== undefined
            ? mapMountedPath(
              value,
              context.fileTransfer.stagingDirectory,
              stagingMountPath(mountPath),
            )
            : value;
        args.push('--env', `${name}=${mappedValue}`);
      }
      args.push(image, method, ...protocolArgs.map((argument) => mapMountedPath(
        argument,
        directory,
        mountPath,
      )));
      return args;
    },
  };
}

function dockerCpuLimit(args: string[]): number {
  const limits: number[] = [];
  const cpus = dockerOptionValue(args, '--cpus');
  if (cpus !== undefined) {
    const limit = Number(cpus);
    if (Number.isFinite(limit) && limit > 0) limits.push(limit);
  }

  const cpuset = dockerOptionValue(args, '--cpuset-cpus');
  if (cpuset !== undefined) {
    const limit = cpuSetCount(cpuset);
    if (limit !== undefined) limits.push(limit);
  }

  const quota = Number(dockerOptionValue(args, '--cpu-quota'));
  if (Number.isFinite(quota) && quota > 0) {
    const periodValue = Number(dockerOptionValue(args, '--cpu-period'));
    const period = Number.isFinite(periodValue) && periodValue > 0 ? periodValue : 100_000;
    limits.push(quota / period);
  }

  return limits.length > 0 ? Math.min(...limits) : availableParallelism();
}

function dockerOptionValue(args: string[], option: string): string | undefined {
  for (let index = args.length - 1; index >= 0; index -= 1) {
    const argument = args[index];
    if (argument === option) return args[index + 1];
    if (argument?.startsWith(`${option}=`)) return argument.slice(option.length + 1);
  }
  return undefined;
}

function cpuSetCount(value: string): number | undefined {
  const ranges: Array<[number, number]> = [];
  for (const entry of value.split(',')) {
    const match = /^(\d+)(?:-(\d+))?$/u.exec(entry);
    if (!match) return undefined;
    const first = Number(match[1]);
    const last = Number(match[2] ?? match[1]);
    if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || last < first) return undefined;
    ranges.push([first, last]);
  }
  if (ranges.length === 0) return undefined;
  ranges.sort(([left], [right]) => left - right);
  let count = 0;
  let start = ranges[0]?.[0];
  let end = ranges[0]?.[1];
  for (const [nextStart, nextEnd] of ranges.slice(1)) {
    if (start === undefined || end === undefined) return undefined;
    if (nextStart <= end + 1) end = Math.max(end, nextEnd);
    else {
      count += end - start + 1;
      start = nextStart;
      end = nextEnd;
    }
  }
  if (start === undefined || end === undefined) return undefined;
  count += end - start + 1;
  return Number.isSafeInteger(count) && count > 0 ? count : undefined;
}

function processCpuLimit(process: ProcessConnectorCommand): number {
  const cpuLimit = process.cpuLimit ?? availableParallelism();
  if (!Number.isFinite(cpuLimit) || cpuLimit <= 0) {
    throw new TypeError('Process connector cpuLimit must be a positive finite number');
  }
  return cpuLimit;
}

function mapMountedPath(argument: string, directory: string | undefined, mountPath: string): string {
  if (!directory) return argument;
  const absoluteArgument = resolve(argument);
  const relativePath = relative(resolve(directory), absoluteArgument);
  if (relativePath === '') return mountPath;
  if (relativePath === '..'
    || relativePath.startsWith(`..${sep}`)
    || isAbsolute(relativePath)) return argument;
  const containerPath = relativePath.split(sep).join('/');
  const normalizedMountPath = mountPath.replace(/\/+$/u, '');
  return `${normalizedMountPath}/${containerPath}`;
}

function mapMountedPathToHost(argument: string, directory: string | undefined, mountPath: string): string {
  if (!directory) return argument;
  if (!isAbsolute(argument) || argument.includes('\0')) {
    throw new ProtocolError('Connector file reference must be an absolute path inside its mounted directory');
  }
  const relativePath = relative(resolve(mountPath), resolve(argument));
  if (relativePath.length === 0
    || relativePath === '..'
    || relativePath.startsWith(`..${sep}`)
    || isAbsolute(relativePath)) {
    throw new ProtocolError('Connector file reference must stay inside its mounted directory');
  }
  return resolve(directory, relativePath);
}

function stagingMountPath(mountPath: string): string {
  return `${mountPath.replace(/\/+$/u, '')}/staging/files`;
}

function dataChannelMountPath(mountPath: string): string {
  return `${mountPath.replace(/\/+$/u, '')}/data`;
}

export class ProcessAirbyteSource implements AirbyteSource {
  readonly supportsFileTransfer: boolean;
  readonly cpuLimit: number;

  constructor(
    readonly process: ProcessConnectorCommand,
    readonly catalogSpecification?: ConnectorSpecification,
    readonly connectorIPCOptions?: ConnectorIPCOptions,
    supportsFileTransfer?: boolean,
  ) {
    this.supportsFileTransfer = supportsFileTransfer ?? false;
    this.cpuLimit = processCpuLimit(process);
  }

  async spec(signal?: AbortSignal): Promise<ConnectorSpecification> {
    if (this.catalogSpecification !== undefined) {
      signal?.throwIfAborted();
      return this.catalogSpecification;
    }
    const messages = await this.collect('spec', [], undefined, signal);
    const message = messages.find((entry) => entry.type === 'SPEC');
    if (message?.type !== 'SPEC') throw new ProtocolError('Source process did not emit a SPEC message');
    return message.spec;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-'));
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const messages = await this.collect('check', ['--config', configPath], directory, signal);
      const message = messages.find((entry) => entry.type === 'CONNECTION_STATUS');
      if (message?.type !== 'CONNECTION_STATUS') {
        throw new ProtocolError('Source process did not emit a CONNECTION_STATUS message');
      }
      return message.connectionStatus;
    } finally {
      await removeTemporaryDirectory(directory);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-'));
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const messages = await this.collect('discover', ['--config', configPath], directory, signal);
      const message = messages.find((entry) => entry.type === 'CATALOG');
      if (message?.type !== 'CATALOG') throw new ProtocolError('Source process did not emit a CATALOG message');
      return message.catalog;
    } finally {
      await removeTemporaryDirectory(directory);
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteMessage> {
    assertConfiguredAirbyteCatalog(catalog, 'Source catalog');
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-source-'));
    const actorSignal = combineAbortSignals(signal, dataChannel?.signal);
    let child: ChildProcessWithoutNullStreams | undefined;
    let closed: Promise<ProcessExit> | undefined;
    let completed = false;
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const catalogPath = await writeJson(directory, 'catalog.json', catalog);
      const args = ['--config', configPath, '--catalog', catalogPath];
      if (state?.length) args.push('--state', await writeJson(directory, 'state.json', state));
      child = this.start('read', args, directory, actorSignal, dataChannel, fileTransfer);
      closed = waitForExit(child);
      for await (const message of readAirbyteMessages(child.stdout, {
        unrecognizedLinesAsLogs: true,
        ...(this.process.maxMessageBytes === undefined ? {} : { maxLineBytes: this.process.maxMessageBytes }),
      })) {
        const normalizedMessage = mapFileReferencePath(
          message,
          (path) => this.process.mapPathToHost?.(path, directory, fileTransfer) ?? path,
        );
        await this.process.onMessage?.(structuredClone(normalizedMessage));
        yield normalizedMessage;
      }
      await assertExitedSuccessfully(await closed, 'read', actorSignal);
      completed = true;
    } finally {
      if (!completed) stopReadingProcess(child);
      if (!completed && closed) await closed;
      await removeTemporaryDirectory(directory);
    }
  }

  private async collect(
    method: string,
    args: string[],
    directory?: string,
    signal?: AbortSignal,
  ): Promise<AirbyteMessage[]> {
    return collectProcessMessages(this.process, method, args, directory, signal);
  }

  private start(
    method: string,
    args: string[],
    directory?: string,
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): ChildProcessWithoutNullStreams {
    return startProcess(
      this.process,
      method,
      args,
      'ignore',
      directory,
      signal,
      dataChannel,
      fileTransfer,
    );
  }
}

export class ProcessAirbyteDestination implements AirbyteDestination {
  readonly supportsFileTransfer: boolean;
  readonly cpuLimit: number;

  constructor(
    readonly process: ProcessConnectorCommand,
    readonly catalogSpecification?: ConnectorSpecification,
    readonly connectorIPCOptions?: ConnectorIPCOptions,
    supportsFileTransfer?: boolean,
  ) {
    this.supportsFileTransfer = supportsFileTransfer ?? false;
    this.cpuLimit = processCpuLimit(process);
  }

  async spec(signal?: AbortSignal): Promise<ConnectorSpecification> {
    if (this.catalogSpecification !== undefined) {
      signal?.throwIfAborted();
      return this.catalogSpecification;
    }
    const messages = await this.collect('spec', [], undefined, signal);
    const message = messages.find((entry) => entry.type === 'SPEC');
    if (message?.type !== 'SPEC') throw new ProtocolError('Destination process did not emit a SPEC message');
    return message.spec;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-'));
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const messages = await this.collect('check', ['--config', configPath], directory, signal);
      const message = messages.find((entry) => entry.type === 'CONNECTION_STATUS');
      if (message?.type !== 'CONNECTION_STATUS') {
        throw new ProtocolError('Destination process did not emit a CONNECTION_STATUS message');
      }
      return message.connectionStatus;
    } finally {
      await removeTemporaryDirectory(directory);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<DestinationCatalog> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-destination-'));
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const messages = await this.collect('discover', ['--config', configPath], directory, signal);
      const message = messages.find((entry) => entry.type === 'DESTINATION_CATALOG');
      if (message?.type !== 'DESTINATION_CATALOG') {
        throw new ProtocolError('Destination process did not emit a DESTINATION_CATALOG message');
      }
      assertDestinationCatalog(message.destination_catalog, 'Destination process catalog');
      return message.destination_catalog;
    } finally {
      await removeTemporaryDirectory(directory);
    }
  }

  async write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): Promise<AsyncIterable<AirbyteStateMessage>> {
    assertConfiguredAirbyteCatalog(catalog, 'Destination catalog');
    return dataChannel === undefined
      ? this.writeFromProcess(config, catalog, messages, onMessage, signal, fileTransfer)
      : this.writeFromSocketProcess(config, catalog, messages, onMessage, signal, dataChannel);
  }

  private async *writeFromSocketProcess(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage: ((message: AirbyteMessage) => void | Promise<void>) | undefined,
    signal: AbortSignal | undefined,
    dataChannel: AirbyteDataChannelConfig,
  ): AsyncGenerator<AirbyteStateMessage> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-destination-'));
    let child: ChildProcessWithoutNullStreams | undefined;
    let closed: Promise<ProcessExit> | undefined;
    let sourcePump: Promise<void> | undefined;
    let completed = false;
    const sourceIterator = messages[Symbol.asyncIterator]();
    const pumpController = new AbortController();
    const parentSignal = combineAbortSignals(signal, dataChannel.signal);
    const pumpSignal = parentSignal === undefined
      ? pumpController.signal : AbortSignal.any([parentSignal, pumpController.signal]);
    let sourceExhausted = false;
    let exitGraceTimer: NodeJS.Timeout | undefined;
    const sourceStateCounts = new Map<string, number>();
    const destinationStateCounts = new Map<string, number>();
    const sourceStateWaiters = new Map<string, Map<number, {
      resolve: () => void;
      reject: (error: unknown) => void;
    }>>();
    let sourceError: unknown;
    let sourcePumpFinished = false;
    const observeSourceState = (state: AirbyteStateMessage): void => {
      const scope = airbyteStateScope(state);
      const sequence = sourceStateCounts.get(scope) ?? 0;
      sourceStateCounts.set(scope, sequence + 1);
      const scopedWaiters = sourceStateWaiters.get(scope);
      const waiter = scopedWaiters?.get(sequence);
      waiter?.resolve();
      scopedWaiters?.delete(sequence);
      if (scopedWaiters?.size === 0) sourceStateWaiters.delete(scope);
    };
    const waitForSourceState = (state: AirbyteStateMessage): Promise<void> => {
      const scope = airbyteStateScope(state);
      const sequence = destinationStateCounts.get(scope) ?? 0;
      destinationStateCounts.set(scope, sequence + 1);
      if ((sourceStateCounts.get(scope) ?? 0) > sequence) return Promise.resolve();
      if (sourcePumpFinished) {
        return Promise.reject(sourceError ?? new ProtocolError(
          'Destination acknowledged a state that the source did not emit on the control channel',
        ));
      }
      return new Promise<void>((resolve, reject) => {
        const scopedWaiters = sourceStateWaiters.get(scope) ?? new Map();
        scopedWaiters.set(sequence, { resolve, reject });
        sourceStateWaiters.set(scope, scopedWaiters);
      });
    };
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const catalogPath = await writeJson(directory, 'catalog.json', catalog);
      child = startProcess(
        this.process,
        'write',
        ['--config', configPath, '--catalog', catalogPath],
        'ignore',
        directory,
        parentSignal,
        dataChannel,
      );
      closed = waitForExit(child);
      child.once('exit', (code, exitSignal) => {
        if (sourcePumpFinished) return;
        if (code !== 0) {
          pumpController.abort(new ProtocolError(`Destination exited early with ${exitSignal ?? `code ${code}`}`));
          return;
        }
        exitGraceTimer = setTimeout(() => {
          pumpController.abort(new ProtocolError('Source did not finish after the destination closed the socket'));
          dataChannel.abort?.();
        }, 15_000);
      });
      void closed.then((exit) => {
        if (exit.startError !== undefined) pumpController.abort(exit.startError);
      });
      sourcePump = (async () => {
        while (true) {
          const next = await nextWithAbort(sourceIterator, pumpSignal);
          if (next.done) {
            sourceExhausted = true;
            return;
          }
          if (next.value.type === 'RECORD') {
            throw new ProtocolError('Source emitted a RECORD message on STDIO while using the SOCKET data channel');
          }
          if (next.value.type === 'STATE') observeSourceState(next.value.state);
        }
      })()
        .catch((error: unknown) => {
          sourceError = error;
          stopProcess(child);
        })
        .finally(() => {
          sourcePumpFinished = true;
          for (const scopedWaiters of sourceStateWaiters.values()) {
            for (const waiter of scopedWaiters.values()) {
              waiter.reject(sourceError ?? new ProtocolError(
                'Destination acknowledged a state that the source did not emit on the control channel',
              ));
            }
          }
          sourceStateWaiters.clear();
        });

      for await (const message of readAirbyteMessages(child.stdout, {
        unrecognizedLinesAsLogs: true,
        ...(this.process.maxMessageBytes === undefined ? {} : { maxLineBytes: this.process.maxMessageBytes }),
      })) {
        await this.process.onMessage?.(structuredClone(message));
        if (message.type === 'STATE') {
          await waitForSourceState(message.state);
          yield message.state;
        }
        else await onMessage?.(message);
      }

      const exit = await closed;
      if (sourceError !== undefined) throw sourceError;
      await assertExitedSuccessfully(exit, 'write', parentSignal);
      await waitForSourcePump(sourcePump, dataChannel);
      if (sourceError !== undefined) throw sourceError;
      completed = true;
    } finally {
      if (exitGraceTimer !== undefined) clearTimeout(exitGraceTimer);
      if (!completed) {
        pumpController.abort(new ProtocolError('Destination stopped before the source finished'));
        dataChannel.abort?.();
        stopReadingProcess(child);
      }
      await sourcePump?.catch(() => undefined);
      if (!sourceExhausted) releaseIterator(sourceIterator);
      if (!completed && closed) await closed;
      await removeTemporaryDirectory(directory, onMessage === undefined ? undefined : (message) => (
        onMessage({ type: 'LOG', log: { level: 'WARN', message } })
      ));
    }
  }

  private async *writeFromProcess(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteStateMessage> {
    const directory = await mkdtemp(join(tmpdir(), 'airbyte-ts-destination-'));
    let child: ChildProcessWithoutNullStreams | undefined;
    let closed: Promise<ProcessExit> | undefined;
    let writer: Promise<void> | undefined;
    let completed = false;
    let inputComplete = false;
    const inputController = new AbortController();
    const inputSignal = signal === undefined ? inputController.signal : AbortSignal.any([signal, inputController.signal]);
    try {
      const configPath = await writeJson(directory, 'config.json', config);
      const catalogPath = await writeJson(directory, 'catalog.json', catalog);
      child = startProcess(
        this.process,
        'write',
        ['--config', configPath, '--catalog', catalogPath],
        'pipe',
        directory,
        signal,
        undefined,
        fileTransfer,
      );
      closed = waitForExit(child);
      void closed.then(async (exit) => {
        if (inputComplete) return;
        try {
          await assertExitedSuccessfully(exit, 'write', signal);
          inputController.abort(new ProtocolError('Destination exited before consuming the complete source stream'));
        } catch (error) {
          inputController.abort(error);
        }
      });
      writer = pumpMessages(
        mapFileReferencePaths(
          messages,
          (path) => this.process.mapPathToRuntime?.(path, directory, fileTransfer) ?? path,
        ),
        child.stdin,
        inputSignal,
        () => { inputComplete = true; },
      );
      void writer.catch(() => stopProcess(child));

      for await (const message of readAirbyteMessages(child.stdout, {
        unrecognizedLinesAsLogs: true,
        ...(this.process.maxMessageBytes === undefined ? {} : { maxLineBytes: this.process.maxMessageBytes }),
      })) {
        await this.process.onMessage?.(structuredClone(message));
        if (message.type === 'STATE') yield message.state;
        else await onMessage?.(message);
      }

      try {
        await writer;
      } catch (error) {
        const exit = await closed;
        const brokenPipe = typeof error === 'object' && error !== null && 'code' in error && error.code === 'EPIPE';
        if (exit.startError !== undefined || (brokenPipe && exit.code !== null && exit.code !== 0)) {
          await assertExitedSuccessfully(exit, 'write', signal);
        }
        throw error;
      }
      await assertExitedSuccessfully(await closed, 'write', signal);
      completed = true;
    } finally {
      if (!completed) {
        inputController.abort(new ProtocolError('Destination stopped before the source finished'));
        stopReadingProcess(child);
      }
      await writer?.catch(() => undefined);
      if (!completed && closed) await closed;
      await removeTemporaryDirectory(directory, onMessage === undefined ? undefined : (message) => (
        onMessage({ type: 'LOG', log: { level: 'WARN', message } })
      ));
    }
  }

  private async collect(
    method: string,
    args: string[],
    directory?: string,
    signal?: AbortSignal,
  ): Promise<AirbyteMessage[]> {
    return collectProcessMessages(this.process, method, args, directory, signal);
  }
}

async function collectProcessMessages(
  definition: ProcessConnectorCommand,
  method: string,
  args: string[],
  directory?: string,
  signal?: AbortSignal,
): Promise<AirbyteMessage[]> {
  const child = startProcess(definition, method, args, 'ignore', directory, signal);
  const closed = waitForExit(child);
  const messages: AirbyteMessage[] = [];
  const collectedResultTypes = new Set<AirbyteMessage['type']>();
  let completed = false;
  try {
    for await (const message of readAirbyteMessages(child.stdout, {
      unrecognizedLinesAsLogs: true,
      ...(definition.maxMessageBytes === undefined ? {} : { maxLineBytes: definition.maxMessageBytes }),
    })) {
      await definition.onMessage?.(structuredClone(message));
      if (message.type === 'TRACE' && message.trace.type === 'ERROR') {
        const detail = message.trace.error?.message;
        throw new SyncError(
          `Connector ${method} command emitted an error trace${detail ? `: ${detail}` : ''}`,
          undefined,
          message.trace.error?.failure_type,
        );
      }
      if (isCollectResultMessage(method, message) && !collectedResultTypes.has(message.type)) {
        messages.push(message);
        collectedResultTypes.add(message.type);
      }
    }
    await assertExitedSuccessfully(await closed, method, signal);
    completed = true;
    return messages;
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    throw error;
  } finally {
    if (!completed) stopReadingProcess(child);
    await closed;
  }
}

function isCollectResultMessage(method: string, message: AirbyteMessage): boolean {
  if (method === 'spec') return message.type === 'SPEC';
  if (method === 'check') return message.type === 'CONNECTION_STATUS';
  if (method === 'discover') return message.type === 'CATALOG' || message.type === 'DESTINATION_CATALOG';
  return false;
}

function startProcess(
  definition: ProcessConnectorCommand,
  method: string,
  args: string[],
  stdin: 'ignore' | 'pipe',
  directory?: string,
  signal?: AbortSignal,
  dataChannel?: AirbyteDataChannelConfig,
  fileTransfer?: AirbyteFileTransferConfig,
): ChildProcessWithoutNullStreams {
  throwIfAborted(signal);
  const environment = {
    ...definition.env,
    ...(dataChannel === undefined ? {} : {
      DATA_CHANNEL_MEDIUM: dataChannel.medium,
      DATA_CHANNEL_FORMAT: dataChannel.format,
      DATA_CHANNEL_SOCKET_PATHS: dataChannel.socketPaths.join(','),
    }),
    ...(fileTransfer === undefined ? {} : {
      AIRBYTE_STAGING_DIRECTORY: fileTransfer.stagingDirectory,
    }),
  };
  const commandArgs = definition.buildArgs
    ? definition.buildArgs(directory, method, args, environment, {
      ...(dataChannel === undefined ? {} : { dataChannel }),
      ...(fileTransfer === undefined ? {} : { fileTransfer }),
    })
    : [...(definition.args ?? []), method, ...args];
  const child = spawn(definition.command, commandArgs, {
    cwd: definition.cwd,
    detached: process.platform !== 'win32',
    env: { ...process.env, ...environment },
    stdio: [stdin, 'pipe', 'pipe'],
  });
  if (!child.stdout || !child.stderr || (stdin === 'pipe' && !child.stdin)) {
    throw new Error('Connector process streams could not be created');
  }
  const processChild = child as unknown as ChildProcessWithoutNullStreams;
  if (process.platform !== 'win32' && processChild.pid !== undefined) {
    processGroupIds.set(processChild, processChild.pid);
  }
  if (signal) {
    const stopOnAbort = () => stopProcess(processChild);
    signal.addEventListener('abort', stopOnAbort, { once: true });
    processChild.once('close', () => signal.removeEventListener('abort', stopOnAbort));
    if (signal.aborted) stopOnAbort();
  }
  if (definition.onStderr !== undefined) {
    observeProcessStderr(processChild, definition.onStderr);
  } else {
    processChild.stderr.pipe(process.stderr);
  }
  return processChild;
}

interface ProcessExit {
  code: number | null;
  signal: NodeJS.Signals | null;
  stderr: string;
  startError?: Error;
}

function observeProcessStderr(child: ChildProcessWithoutNullStreams, observe: (text: string) => void): void {
  const decoder = new StringDecoder('utf8');
  child.stderr.on('data', (chunk: Buffer) => {
    const text = decoder.write(chunk);
    if (text.length > 0) observe(text);
  });
  child.stderr.once('end', () => {
    const text = decoder.end();
    if (text.length > 0) observe(text);
  });
}

function waitForExit(child: ChildProcessWithoutNullStreams): Promise<ProcessExit> {
  let stderr = '';
  let stderrTruncated = false;
  let startError: Error | undefined;
  observeProcessStderr(child, (text) => {
    if (stderrTruncated) return;
    const remaining = 16_384 - stderr.length;
    if (text.length <= remaining) {
      stderr += text;
      return;
    }
    let end = remaining;
    const last = text.charCodeAt(end - 1);
    if (last >= 0xd800 && last <= 0xdbff) end -= 1;
    stderr += text.slice(0, end);
    stderrTruncated = true;
  });
  return new Promise((resolve) => {
    child.once('error', (error) => { startError = error; });
    child.once('close', (code, signal) => resolve({
      code,
      signal,
      stderr,
      ...(startError === undefined ? {} : { startError }),
    }));
  });
}

async function assertExitedSuccessfully(
  exit: ProcessExit,
  method: string,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  if (exit.startError) throw new Error(`Could not start connector ${method} command`, { cause: exit.startError });
  if (exit.code === 0) return;
  const reason = exit.code === null ? `signal ${exit.signal ?? 'unknown'}` : `exit code ${exit.code}`;
  const detail = exit.stderr.trim();
  throw new Error(`Connector ${method} command ended with ${reason}${detail ? `: ${detail}` : ''}`);
}

async function pumpMessages(
  messages: AsyncIterable<AirbyteMessage>,
  stdin: Writable,
  signal: AbortSignal,
  onInputComplete: () => void,
): Promise<void> {
  const iterator = messages[Symbol.asyncIterator]();
  let complete = false;
  try {
    while (true) {
      const next = await nextWithAbort(iterator, signal);
      if (next.done) break;
      await writeAirbyteMessage(stdin, next.value);
    }
    complete = true;
    onInputComplete();
    const finished = once(stdin, 'finish');
    stdin.end();
    await finished;
  } catch (error) {
    stdin.destroy();
    throw error;
  } finally {
    if (!complete) releaseIterator(iterator);
  }
}

function nextWithAbort<T>(iterator: AsyncIterator<T>, signal: AbortSignal): Promise<IteratorResult<T>> {
  if (signal.aborted) return Promise.reject(abortReason(signal));
  return new Promise((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => { cleanup(); reject(abortReason(signal)); };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      Promise.resolve(iterator.next()).then(
        (result) => { cleanup(); resolve(result); },
        (error: unknown) => { cleanup(); reject(error); },
      );
    } catch (error) {
      cleanup();
      reject(error);
    }
  });
}

function releaseIterator<T>(iterator: AsyncIterator<T>): void {
  try {
    void Promise.resolve(iterator.return?.()).catch(() => undefined);
  } catch {
    // The original failure takes precedence over iterator cleanup.
  }
}

async function waitForSourcePump(
  sourcePump: Promise<void>,
  dataChannel: AirbyteDataChannelConfig,
): Promise<void> {
  let timeout: NodeJS.Timeout | undefined;
  try {
    const sourceFinished = await Promise.race([
      sourcePump.then(() => true),
      new Promise<boolean>((resolve) => {
        timeout = setTimeout(() => resolve(false), 15_000);
      }),
    ]);
    if (!sourceFinished) {
      dataChannel.abort?.();
      throw new ProtocolError('Source did not finish after the destination closed the socket');
    }
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
}

async function writeJson(directory: string, filename: string, value: unknown): Promise<string> {
  const path = join(directory, filename);
  await writeFile(path, `${JSON.stringify(value)}\n`, { encoding: 'utf8', mode: 0o600 });
  return path;
}

function stopReadingProcess(child: ChildProcessWithoutNullStreams | undefined): void {
  stopProcess(child);
  // The JSONL reader leaves its input open. Unread stdout can prevent 'close' even after the child exits.
  child?.stdout.destroy();
}

function stopProcess(child: ChildProcessWithoutNullStreams | undefined): void {
  if (!child || processStopTimers.has(child)) return;
  const processGroupId = processGroupIds.get(child);
  const terminate = processGroupId === undefined
    ? (signal: NodeJS.Signals): boolean => child.kill(signal)
    : (signal: NodeJS.Signals): boolean => signalProcessGroup(processGroupId, child, signal);
  if (!terminate('SIGTERM')) return;

  const timeout = setTimeout(() => {
    processStopTimers.delete(child);
    terminate('SIGKILL');
  }, 1_000);
  processStopTimers.set(child, timeout);
  timeout.unref();
  child.once('close', () => {
    if (processGroupId !== undefined && processGroupExists(processGroupId)) return;
    clearTimeout(timeout);
    processStopTimers.delete(child);
  });
}

function processGroupExists(processGroupId: number): boolean {
  try {
    process.kill(-processGroupId, 0);
    return true;
  } catch (error) {
    return !(typeof error === 'object' && error !== null && 'code' in error && error.code === 'ESRCH');
  }
}

function signalProcessGroup(
  processGroupId: number,
  child: ChildProcessWithoutNullStreams,
  signal: NodeJS.Signals,
): boolean {
  try {
    process.kill(-processGroupId, signal);
    return true;
  } catch {
    return child.kill(signal);
  }
}

function combineAbortSignals(
  first: AbortSignal | undefined,
  second: AbortSignal | undefined,
): AbortSignal | undefined {
  if (first === undefined) return second;
  if (second === undefined || first === second) return first;
  return AbortSignal.any([first, second]);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (!signal?.aborted) return;
  throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Connector operation was cancelled');
}

async function* mapFileReferencePaths(
  messages: AsyncIterable<AirbyteMessage>,
  mapPath: (path: string) => string,
): AsyncGenerator<AirbyteMessage> {
  for await (const message of messages) yield mapFileReferencePath(message, mapPath);
}

function mapFileReferencePath(
  message: AirbyteMessage,
  mapPath: (path: string) => string,
): AirbyteMessage {
  if (message.type !== 'RECORD' || typeof message.record.file_reference?.staging_file_url !== 'string') {
    return message;
  }
  const stagingFileUrl = message.record.file_reference.staging_file_url;
  const mappedPath = mapPath(stagingFileUrl);
  if (mappedPath === stagingFileUrl) return message;
  return {
    ...message,
    record: {
      ...message.record,
      file_reference: {
        ...message.record.file_reference,
        staging_file_url: mappedPath,
      },
    },
  };
}

