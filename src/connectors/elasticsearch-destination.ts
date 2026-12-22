import {
  createStage, deleteOwnedIndex, ElasticsearchRecoveryError, publishAtomicAliases, publishConcreteIndices,
  stagingIndexName, updateAliases, validateConcreteTarget, validateOverwriteTarget, warn,
} from './elasticsearch-publication.js';
import { abortReason, asObject, errorMessage, throwIfAborted } from './elasticsearch-utils.js';
import { invalidateDedupIndex, prepareDedupIndex, verifyDedupIndex } from './elasticsearch-dedup.js';
import { cdcAction } from './elasticsearch-cdc.js';
import { deleteMatchingDocuments } from './elasticsearch-delete.js';
import {
  cleanPreviousGenerations, configureGeneration, ensureGenerationMapping, GENERATION_FIELD,
} from './elasticsearch-generation.js';
import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createHash, randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { Agent as HttpAgent, request as requestHttp } from 'node:http';
import type { IncomingMessage, RequestOptions } from 'node:http';
import { Agent as HttpsAgent, request as requestHttps } from 'node:https';
import { connect as connectTls } from 'node:tls';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import { openSshDatabaseTunnel, sshDatabaseTunnelSpecification } from './ssh-database-tunnel.js';

export interface ElasticsearchSettings {
  endpoint: URL;
  pathPrefix: string;
  upsert: boolean;
  overwriteStrategy: 'atomic_alias' | 'concrete_index';
  mappingStrategy: 'preserve_existing' | 'infer_from_records';
  caCertificate?: string;
  authorization?: string;
  requestTimeoutMs: number;
}

interface ElasticsearchBulkRecord {
  operation: 'index' | 'update' | 'delete';
  index: string;
  id: string;
  document: JsonObject;
  bytes: number;
  exactIndex: boolean;
  staged: boolean;
}

export interface ElasticsearchDestinationStream {
  configured: ConfiguredAirbyteStream;
  index: string;
  writeIndex: string;
  stagingToken?: string;
  targetVersion?: string;
  dedupKeys?: string[][];
  dedupIndexUuid?: string;
  generationId?: number;
  minimumGenerationId?: number;
  appendPrepared?: boolean;
  key: string;
  pending: ElasticsearchBulkRecord[];
  pendingIds: Map<string, number>;
  pendingBytes: number;
}

interface ElasticsearchHttpResponse {
  status: number;
  body: string;
}

export type ElasticsearchTarget =
  | { kind: 'missing' }
  | { kind: 'index'; aliases: Record<string, unknown> }
  | { kind: 'alias'; indices: Array<{ name: string; options: Record<string, unknown> }> };

class ElasticsearchResponseLimitError extends SyncError {}

export class ElasticsearchJsonResponseError extends SyncError {
  constructor(message: string, readonly scrollId: string | undefined, options?: ErrorOptions) {
    super(message, options);
  }
}

export class ElasticsearchJsonPrecisionError extends ElasticsearchJsonResponseError {
  constructor(scrollId: string | undefined, options?: ErrorOptions) {
    super('Elasticsearch returned a JSON number that cannot be represented without losing precision', scrollId, options);
  }
}

const MAX_BULK_BYTES = 32 * 1024 * 1024;
const MAX_BULK_RECORDS = 1000;
const MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
const MAX_BULK_RETRIES = 5;
const REQUEST_TIMEOUT_MS = 30_000;

export const elasticsearchConnectionProperties: JsonObject = {
  endpoint: {
    type: 'string',
    format: 'uri',
    minLength: 1,
    title: 'Server Endpoint',
    description: 'Full URL of the Elasticsearch server.',
  },
  allow_insecure_http: {
    type: 'boolean',
    default: false,
    title: 'Allow HTTP endpoint',
    description: 'Allow API requests to use HTTP for trusted private or local endpoints.',
  },
  pathPrefix: {
    type: 'string',
    default: '',
    title: 'Server path prefix',
    description: 'Path prefix used by the Elasticsearch server.',
  },
  ca_certificate: {
    type: 'string',
    title: 'CA certificate',
    description: 'Optional CA certificate used to validate the Elasticsearch TLS certificate.',
    airbyte_secret: true,
    multiline: true,
  },
  authenticationMethod: {
    type: 'object',
    title: 'Authentication Method',
    description: 'Authentication used to connect to Elasticsearch.',
    default: { method: 'none' },
    oneOf: [
      {
        type: 'object',
        title: 'None',
        required: ['method'],
        additionalProperties: false,
        properties: { method: { type: 'string', const: 'none' } },
      },
      {
        type: 'object',
        title: 'API Key/Secret',
        required: ['method', 'apiKeyId', 'apiKeySecret'],
        additionalProperties: false,
        properties: {
          method: { type: 'string', const: 'secret' },
          apiKeyId: { type: 'string', minLength: 1, title: 'API Key ID' },
          apiKeySecret: {
            type: 'string',
            minLength: 1,
            title: 'API Key Secret',
            airbyte_secret: true,
          },
        },
      },
      {
        type: 'object',
        title: 'Username/Password',
        required: ['method', 'username', 'password'],
        additionalProperties: false,
        properties: {
          method: { type: 'string', const: 'basic' },
          username: { type: 'string', minLength: 1, title: 'Username' },
          password: { type: 'string', minLength: 1, title: 'Password', airbyte_secret: true },
        },
      },
    ],
  },
  tunnel_method: sshDatabaseTunnelSpecification,
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  supportsNamespaces: true,
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/elasticsearch',
  connectionSpecification: {
    type: 'object',
    title: 'Elasticsearch Connection Configuration',
    required: ['endpoint'],
    additionalProperties: false,
    properties: {
      ...elasticsearchConnectionProperties,
      upsert: {
        type: 'boolean',
        default: true,
        title: 'Upsert Records',
        description: 'Use primary keys as document IDs for overwrite and append-dedup streams.',
      },
      overwrite_strategy: {
        type: 'string',
        enum: ['atomic_alias', 'concrete_index'],
        default: 'atomic_alias',
        title: 'Overwrite Strategy',
        description: 'Publish through an atomic alias swap or retain a concrete index name with a recovery copy.',
      },
      mapping_strategy: {
        type: 'string',
        enum: ['preserve_existing', 'infer_from_records'],
        default: 'preserve_existing',
        title: 'Overwrite Mapping Strategy',
        description: 'Reuse compatible index settings and mappings or infer a fresh mapping from records.',
      },
    },
  },
};

export class ElasticsearchConnection {
  private constructor(
    private readonly settings: ElasticsearchSettings,
    private readonly agent: HttpAgent | HttpsAgent,
    private readonly tunnel?: Awaited<ReturnType<typeof openSshDatabaseTunnel>>,
  ) {}

  static async open(
    config: JsonObject,
    settings: ElasticsearchSettings,
    signal?: AbortSignal,
  ): Promise<ElasticsearchConnection> {
    const endpointPort = settings.endpoint.port.length > 0
      ? Number(settings.endpoint.port)
      : settings.endpoint.protocol === 'https:' ? 443 : 80;
    const tunnel = await openSshDatabaseTunnel(config, {
      host: endpointHostname(settings.endpoint),
      port: endpointPort,
      timeoutMs: settings.requestTimeoutMs,
    }, signal);

    try {
      if (settings.endpoint.protocol === 'https:') {
        const agent = new HttpsAgent({
          keepAlive: true,
          ...(settings.caCertificate === undefined ? {} : { ca: Buffer.from(settings.caCertificate) }),
        });
        if (tunnel !== undefined) {
          agent.createConnection = (() => connectTls({
            socket: tunnel.createStream(),
            host: endpointHostname(settings.endpoint),
            port: endpointPort,
            ...(isIP(endpointHostname(settings.endpoint)) === 0
              ? { servername: endpointHostname(settings.endpoint) }
              : {}),
            ...(settings.caCertificate === undefined ? {} : { ca: Buffer.from(settings.caCertificate) }),
            rejectUnauthorized: true,
          })) as typeof agent.createConnection;
        }
        return new ElasticsearchConnection(settings, agent, tunnel);
      }

      const agent = new HttpAgent({ keepAlive: true });
      if (tunnel !== undefined) {
        agent.createConnection = (() => tunnel.createStream()) as typeof agent.createConnection;
      }
      return new ElasticsearchConnection(settings, agent, tunnel);
    } catch (error) {
      tunnel?.close();
      throw error;
    }
  }

  async request(
    method: string,
    path: string,
    body?: string,
    signal?: AbortSignal,
    contentType = 'application/x-ndjson',
  ): Promise<ElasticsearchHttpResponse> {
    throwIfAborted(signal);
    const endpointPort = this.settings.endpoint.port.length > 0 ? Number(this.settings.endpoint.port) : undefined;
    const requestOptions: RequestOptions = {
      protocol: this.settings.endpoint.protocol,
      hostname: endpointHostname(this.settings.endpoint),
      ...(endpointPort === undefined ? {} : { port: endpointPort }),
      method,
      path: this.requestPath(path),
      agent: this.agent,
      timeout: this.settings.requestTimeoutMs,
      headers: {
        Accept: 'application/json',
        ...(this.settings.authorization === undefined ? {} : { Authorization: this.settings.authorization }),
        ...(body === undefined ? {} : {
          'Content-Type': contentType,
          'Content-Length': String(Buffer.byteLength(body)),
        }),
      },
      ...(signal === undefined ? {} : { signal }),
    };

    return await new Promise<ElasticsearchHttpResponse>((resolve, reject) => {
      const onResponse = (response: IncomingMessage): void => {
        const chunks: Buffer[] = [];
        let bytes = 0;
        response.on('data', (chunk: Buffer | string) => {
          const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          bytes += buffer.length;
          if (bytes > MAX_RESPONSE_BYTES) {
            reject(new ElasticsearchResponseLimitError('Elasticsearch response exceeded the 64 MiB limit'));
            response.destroy();
            return;
          }
          chunks.push(buffer);
        });
        response.on('error', reject);
        response.on('end', () => {
          const status = response.statusCode ?? 0;
          const bytes = Buffer.concat(chunks);
          let body: string;
          if (status >= 200 && status < 300) {
            try {
              body = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
            } catch (error) {
              let scrollId: unknown;
              try { scrollId = asObject(JSON.parse(bytes.toString('utf8')))?._scroll_id; } catch { scrollId = undefined; }
              reject(new ElasticsearchJsonResponseError('Elasticsearch returned invalid UTF-8',
                typeof scrollId === 'string' && scrollId.length > 0 ? scrollId : undefined, { cause: error }));
              return;
            }
          } else body = bytes.toString('utf8');
          resolve({
            status,
            body,
          });
        });
      };
      const req = this.settings.endpoint.protocol === 'https:'
        ? requestHttps(requestOptions, onResponse)
        : requestHttp(requestOptions, onResponse);
      req.on('error', reject);
      req.on('timeout', () => req.destroy(new SyncError('Elasticsearch request timed out')));
      if (body !== undefined) req.write(body);
      req.end();
    });
  }

  async requestJson(
    method: string,
    path: string,
    body?: string,
    signal?: AbortSignal,
    allowedStatuses?: number[],
    contentType?: string,
    options?: { numberFidelity?: boolean },
  ): Promise<unknown> {
    const response = await this.request(method, path, body, signal, contentType);
    const payload = parseJsonBody(response.body, options?.numberFidelity === true && response.status >= 200 && response.status < 300);
    const allowed = allowedStatuses ?? [];
    if ((response.status < 200 || response.status >= 300) && !allowed.includes(response.status)) {
      throw createHttpError(method, path, response, payload);
    }
    if (payload === undefined) {
      throw new SyncError('Elasticsearch returned an invalid JSON response');
    }
    return payload;
  }

  async indexExists(index: string, signal?: AbortSignal): Promise<boolean> {
    const path = encodeURIComponent(index);
    const response = await this.request('HEAD', path, undefined, signal);
    if (response.status === 200) return true;
    if (response.status === 404) return false;
    throw createHttpError('HEAD', path, response);
  }

  async ensureIndex(index: string, signal?: AbortSignal): Promise<void> {
    if (await this.indexExists(index, signal)) return;
    const path = encodeURIComponent(index);
    const response = await this.request('PUT', path, undefined, signal);
    if (response.status >= 200 && response.status < 300) return;
    const payload = parseJsonBody(response.body);
    if (response.status === 400 && errorType(payload) === 'resource_already_exists_exception') return;
    throw createHttpError('PUT', path, response, payload);
  }

  async deleteIndexIfExists(index: string, signal?: AbortSignal): Promise<void> {
    if (!await this.indexExists(index, signal)) return;
    const path = encodeURIComponent(index);
    const response = await this.request('DELETE', path, undefined, signal);
    if (response.status >= 200 && response.status < 300 || response.status === 404) return;
    throw createHttpError('DELETE', path, response);
  }

  async target(index: string, signal?: AbortSignal): Promise<ElasticsearchTarget> {
    const path = encodeURIComponent(index) + '/_alias?expand_wildcards=all';
    const response = await this.request('GET', path, undefined, signal);
    const payload = parseJsonBody(response.body);
    if (response.status === 404 && errorType(payload) === 'index_not_found_exception') return { kind: 'missing' };
    if (response.status < 200 || response.status >= 300) throw createHttpError('GET', path, response, payload);
    const entries = Object.entries(asObject(payload) ?? {});
    if (entries.length === 0) throw new SyncError('Elasticsearch returned invalid index metadata for ' + index);
    const indices = entries.map(([name, value]) => {
      const aliases = asObject(asObject(value)?.aliases);
      if (aliases === undefined) throw new SyncError('Elasticsearch returned invalid aliases for ' + name);
      return { name, aliases };
    });
    const concrete = indices.find((entry) => entry.name === index);
    if (concrete !== undefined && indices.length === 1) return { kind: 'index', aliases: concrete.aliases };
    return {
      kind: 'alias',
      indices: indices.map(({ name, aliases }) => {
        const options = asObject(aliases[index]);
        if (options === undefined) {
          throw new ConfigurationError('Elasticsearch target ' + index + ' is a data stream or unsupported target');
        }
        return { name, options };
      }),
    };
  }

  async ownsIndex(index: string, target: string, token?: string, signal?: AbortSignal): Promise<boolean> {
    const path = encodeURIComponent(index) + '/_mapping';
    const response = await this.request('GET', path, undefined, signal);
    if (response.status === 404) return false;
    const payload = parseJsonBody(response.body);
    if (response.status < 200 || response.status >= 300) throw createHttpError('GET', path, response, payload);
    const mapping = asObject(asObject(asObject(payload)?.[index])?.mappings);
    const marker = asObject(asObject(mapping?._meta)?.airbyte_typescript);
    return marker?.target === target && typeof marker.token === 'string' && (token === undefined || marker.token === token);
  }

  async indexMapping(index: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    const payload = await this.requestJson('GET', encodeURIComponent(index) + '/_mapping', undefined, signal);
    const mapping = asObject(asObject(asObject(payload)?.[index])?.mappings);
    if (mapping === undefined) throw new SyncError('Elasticsearch returned an invalid mapping for ' + index);
    return mapping;
  }

  async setIndexMetadata(index: string, metadata: Record<string, unknown>, signal?: AbortSignal): Promise<void> {
    await this.requestJson('PUT', encodeURIComponent(index) + '/_mapping', JSON.stringify({ _meta: metadata }),
      signal, undefined, 'application/json');
  }

  async indexSettings(index: string, signal?: AbortSignal): Promise<{
    uuid: string; writeBlocked: boolean; lifecycleManaged: boolean; hidden: boolean; restricted: boolean; autoExpand?: string; replicas?: string;
  }> {
    const settings = await this.rawIndexSettings(index, signal);
    const uuid = settings['index.uuid'];
    const replicas = settings['index.number_of_replicas'];
    if (typeof uuid !== 'string' || (replicas !== undefined && (typeof replicas !== 'string' || !/^\d+$/u.test(replicas)))) {
      throw new SyncError('Elasticsearch returned invalid settings for ' + index);
    }
    const block = settings['index.blocks.write'];
    const hidden = settings['index.hidden'];
    const autoExpand = settings['index.auto_expand_replicas'];
    const restricted = ['index.blocks.read', 'index.blocks.read_only', 'index.blocks.read_only_allow_delete', 'index.blocks.metadata']
      .some((key) => settings[key] === true || settings[key] === 'true');
    return { uuid, writeBlocked: block === 'true' || block === true,
      lifecycleManaged: settings['index.lifecycle.name'] !== undefined,
      hidden: hidden === 'true' || hidden === true,
      restricted,
      ...(typeof autoExpand === 'string' ? { autoExpand } : {}),
      ...(replicas === undefined ? {} : { replicas }) };
  }

  async rawIndexSettings(index: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    const payload = await this.requestJson('GET', encodeURIComponent(index) + '/_settings?flat_settings=true', undefined, signal);
    const settings = asObject(asObject(asObject(payload)?.[index])?.settings);
    if (settings === undefined) throw new SyncError('Elasticsearch returned invalid settings for ' + index);
    return settings;
  }

  async indexDefinition(index: string, signal?: AbortSignal): Promise<{
    mapping: Record<string, unknown>; settings: Record<string, unknown>;
  }> {
    const mapping = await this.indexMapping(index, signal);
    const settings = await this.rawIndexSettings(index, signal);
    return { mapping, settings };
  }

  async blockWrites(index: string, signal?: AbortSignal): Promise<void> {
    const result = asObject(await this.requestJson('PUT', encodeURIComponent(index) + '/_block/write', undefined, signal));
    if (result?.acknowledged !== true || result.shards_acknowledged !== true) {
      throw new SyncError('Elasticsearch did not confirm the write block for ' + index);
    }
  }

  async unblockWrites(index: string, signal?: AbortSignal): Promise<void> {
    await this.requestJson('PUT', encodeURIComponent(index) + '/_settings',
      JSON.stringify({ 'index.blocks.write': false }), signal, undefined, 'application/json');
  }

  async waitForIndex(index: string, status: 'yellow' | 'green', signal?: AbortSignal): Promise<void> {
    const path = '_cluster/health/' + encodeURIComponent(index) + '?wait_for_status=' + status + '&timeout=20s';
    const result = asObject(await this.requestJson('GET', path, undefined, signal));
    if (result?.timed_out !== false || (result.status !== 'green' && (status === 'green' || result.status !== 'yellow'))) {
      throw new SyncError('Elasticsearch index ' + index + ' did not reach ' + status + ' health');
    }
  }

  async cloneBlockedIndex(source: string, destination: string, replicas?: string, signal?: AbortSignal): Promise<void> {
    const body = replicas === undefined ? undefined : JSON.stringify({ settings: { 'index.number_of_replicas': Number(replicas) } });
    const result = asObject(await this.requestJson('POST', encodeURIComponent(source) + '/_clone/'
      + encodeURIComponent(destination) + '?wait_for_active_shards=1', body, signal, undefined, 'application/json'));
    if (result?.acknowledged !== true) throw new SyncError('Elasticsearch did not confirm the clone of ' + source);
    await this.waitForIndex(destination, 'yellow', signal);
  }

  close(): void {
    this.agent.destroy();
    this.tunnel?.close();
  }

  private requestPath(path: string): string {
    const endpointPath = this.settings.endpoint.pathname.replace(/\/+$/u, '');
    const prefix = this.settings.pathPrefix.replace(/^\/+|\/+$/gu, '');
    const resourcePath = path.replace(/^\/+/u, '');
    const segments = [endpointPath, prefix, resourcePath].filter((segment) => segment.length > 0);
    return '/' + segments.join('/');
  }
}

export class ElasticsearchDestination implements AirbyteDestination {
  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: ElasticsearchConnection | undefined;
    try {
      const settings = parseElasticsearchConfiguration(config);
      connection = await ElasticsearchConnection.open(config, settings, signal);
      await connection.requestJson('GET', '/', undefined, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Elasticsearch destination connection could not be established: ' + errorMessage(error),
      };
    } finally {
      connection?.close();
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const settings = parseElasticsearchConfiguration(config);
    const streams = buildDestinationStreams(catalog);
    const connection = await ElasticsearchConnection.open(config, settings, signal);
    try {
      for (const stream of streams) {
        throwIfAborted(signal);
        const target = await connection.target(stream.index, signal);
        validateConcreteTarget(stream.index, target);
        if (target.kind === 'index') {
          await connection.deleteIndexIfExists(stream.index, signal);
        } else if (target.kind === 'alias') {
          await updateAliases(connection, target.indices.map(({ name }) => ({
            remove: { index: name, alias: stream.index, must_exist: true },
          })), signal);
          for (const { name } of target.indices) {
            try {
              await deleteOwnedIndex(connection, name, stream.index);
            } catch {
              await warn(onMessage, 'Check Elasticsearch index cleanup for ' + name);
            }
          }
        }
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Elasticsearch destination clear could not complete', { cause: error });
    } finally {
      connection.close();
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const settings = parseElasticsearchConfiguration(config);
    const streams = buildDestinationStreams(catalog);
    validateDestinationModes(streams, settings);
    const byStream = new Map(streams.map((stream) => [stream.key, stream]));
    const connection = await ElasticsearchConnection.open(config, settings, signal);
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    const hasOverwrite = streams.some((stream) => stream.stagingToken !== undefined);
    const deferCheckpoints = hasOverwrite || streams.some((stream) => (stream.minimumGenerationId ?? 0) > 0);
    const attemptedStages: ElasticsearchDestinationStream[] = [];
    const preparedStages = new Set<string>();
    let pendingBytes = 0;
    let pendingRecords = 0;

    const flushStream = async (stream: ElasticsearchDestinationStream): Promise<void> => {
      if (stream.pending.length === 0) return;
      await verifyDedupIndex(connection, stream, signal);
      const pending = stream.pending.splice(0, stream.pending.length);
      stream.pendingIds.clear();
      pendingBytes -= stream.pendingBytes;
      pendingRecords -= pending.length;
      stream.pendingBytes = 0;
      await sendBulkBatch(connection, pending, signal);
    };

    const flushAll = async (): Promise<void> => {
      for (const stream of streams) {
        throwIfAborted(signal);
        await flushStream(stream);
      }
    };

    try {
      await validateDistinctTargets(connection, streams, signal);
      for (const stream of streams) {
        throwIfAborted(signal);
        if (stream.stagingToken === undefined) {
          if (stream.configured.destination_sync_mode === 'append_dedup') {
            const prepared = await prepareDedupIndex(connection, stream, signal);
            stream.writeIndex = prepared.index;
            stream.dedupIndexUuid = prepared.uuid;
            await ensureGenerationMapping(connection, stream, signal);
          }
          else await connection.ensureIndex(stream.index, signal);
        } else {
          const target = await connection.target(stream.index, signal);
          validateOverwriteTarget(stream.index, target, settings.overwriteStrategy);
        }
      }
      for (const stream of streams) {
        if (stream.stagingToken === undefined) continue;
        throwIfAborted(signal);
        attemptedStages.push(stream);
        await createStage(connection, stream, settings, signal);
        preparedStages.add(stream.writeIndex);
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const stream = byStream.get(streamDescriptorKey(message.record.stream, message.record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(
              'Elasticsearch destination received an unconfigured stream: ' + message.record.stream,
            );
          }
          if (stream.configured.destination_sync_mode === 'append' && stream.appendPrepared !== true) {
            await invalidateDedupIndex(connection, stream.index, signal);
            stream.appendPrepared = true;
          }
          if (stream.dedupKeys !== undefined && Object.hasOwn(message.record.data, GENERATION_FIELD)) {
            throw new ConfigurationError('Elasticsearch append_dedup reserves ' + GENERATION_FIELD);
          }
          const document = projectAirbyteRecordData(message.record.data, stream.configured.stream.json_schema);
          const operation = cdcAction(stream, message.record.data, document);
          if (operation === 'truncate') {
            await flushStream(stream);
            await verifyDedupIndex(connection, stream, signal);
            await deleteMatchingDocuments(connection, stream.writeIndex, { match_all: {} }, signal);
            continue;
          }
          if (stream.generationId !== undefined) document[GENERATION_FIELD] = stream.generationId;
          const id = recordId(document, stream, settings.upsert);
          const entry: ElasticsearchBulkRecord = {
            operation, index: stream.writeIndex, id, document, bytes: 0,
            exactIndex: stream.stagingToken !== undefined || stream.configured.destination_sync_mode === 'append_dedup',
            staged: stream.stagingToken !== undefined,
          };
          const bytes = Buffer.byteLength(formatBulkRecord(entry));
          if (bytes > MAX_BULK_BYTES) {
            throw new SyncError('Elasticsearch record exceeds the 32 MiB bulk request limit');
          }
          const position = stream.pendingIds.get(id);
          const previous = position === undefined ? undefined : stream.pending[position];
          if (previous !== undefined && (previous.operation !== 'index' || operation !== 'index')) {
            await flushStream(stream);
          } else if (previous !== undefined && position !== undefined && pendingBytes + bytes - previous.bytes <= MAX_BULK_BYTES) {
            entry.bytes = bytes;
            stream.pending[position] = entry;
            stream.pendingBytes += bytes - previous.bytes;
            pendingBytes += bytes - previous.bytes;
            continue;
          } else if (previous !== undefined) {
            await flushAll();
          }
          if (pendingBytes + bytes > MAX_BULK_BYTES || pendingRecords >= MAX_BULK_RECORDS) await flushAll();
          entry.bytes = bytes;
          stream.pendingIds.set(id, stream.pending.length);
          stream.pending.push(entry);
          stream.pendingBytes += bytes;
          pendingBytes += bytes;
          pendingRecords += 1;
        } else if (message.type === 'STATE') {
          await flushAll();
          for (const stream of streams) await verifyDedupIndex(connection, stream, signal);
          if (deferCheckpoints) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }

      await flushAll();
      for (const stream of streams) {
        await verifyDedupIndex(connection, stream, signal);
        if (stream.stagingToken === undefined) await cleanPreviousGenerations(connection, stream, signal);
      }
      if (hasOverwrite) {
        const overwrites = streams.filter((stream) => stream.stagingToken !== undefined);
        if (settings.overwriteStrategy === 'atomic_alias') {
          await publishAtomicAliases(connection, overwrites, onMessage, signal);
        } else {
          await publishConcreteIndices(connection, overwrites, onMessage, signal);
        }
      }
      throwIfAborted(signal);
      for (const state of deferredStates) yield state;
    } catch (error) {
      if (error instanceof ElasticsearchRecoveryError) throw error;
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Elasticsearch destination write could not complete', { cause: error });
    } finally {
      try {
        for (const stream of attemptedStages) {
          try {
            await deleteOwnedIndex(connection, stream.writeIndex, stream.index, stream.stagingToken,
              !preparedStages.has(stream.writeIndex));
          } catch {
            await warn(onMessage, 'Check Elasticsearch staging index cleanup for ' + stream.writeIndex);
          }
        }
      } finally {
        connection.close();
      }
    }
  }
}

export function parseElasticsearchConfiguration(config: JsonObject): ElasticsearchSettings {
  const endpointValue = requiredString(config, 'endpoint');
  let endpoint: URL;
  try {
    endpoint = new URL(endpointValue);
  } catch (error) {
    throw new ConfigurationError('Configuration field endpoint must be a valid URL', { cause: error });
  }
  assertSecureApiUrl(endpoint, config, 'endpoint');
  if (endpoint.protocol !== 'http:' && endpoint.protocol !== 'https:') {
    throw new ConfigurationError('Configuration field endpoint must use HTTP or HTTPS');
  }
  if (endpoint.username.length > 0 || endpoint.password.length > 0) {
    throw new ConfigurationError('Provide Elasticsearch credentials with authenticationMethod');
  }
  if (endpoint.search.length > 0 || endpoint.hash.length > 0) {
    throw new ConfigurationError('Configuration field endpoint cannot include a query string or fragment');
  }

  const prefixValue = optionalString(config.pathPrefix, 'pathPrefix') ?? '';
  if (/[?#\s]/u.test(prefixValue)) {
    throw new ConfigurationError('Configuration field pathPrefix cannot include a query string, fragment, or whitespace');
  }
  const configuredAuth = optionalObject(config.authenticationMethod, 'authenticationMethod');
  if (configuredAuth !== undefined && configuredAuth.method === undefined) {
    throw new ConfigurationError('Configuration field authenticationMethod.method is required');
  }
  const authValue = configuredAuth ?? { method: 'none' };
  const authMethod = authValue.method;
  let authorization: string | undefined;
  if (authMethod === 'none') {
    authorization = undefined;
  } else if (authMethod === 'basic') {
    const username = requiredString(authValue, 'username');
    const password = requiredString(authValue, 'password');
    authorization = 'Basic ' + Buffer.from(username + ':' + password, 'utf8').toString('base64');
  } else if (authMethod === 'secret') {
    const id = requiredString(authValue, 'apiKeyId');
    const secret = requiredString(authValue, 'apiKeySecret');
    authorization = 'ApiKey ' + Buffer.from(id + ':' + secret, 'utf8').toString('base64');
  } else {
    throw new ConfigurationError('Configuration field authenticationMethod.method must be none, basic, or secret');
  }

  const caCertificate = optionalString(config.ca_certificate, 'ca_certificate');
  const overwriteStrategy = config.overwrite_strategy === undefined ? 'atomic_alias' : config.overwrite_strategy;
  if (overwriteStrategy !== 'atomic_alias' && overwriteStrategy !== 'concrete_index') {
    throw new ConfigurationError('Configuration field overwrite_strategy must be atomic_alias or concrete_index');
  }
  const mappingStrategy = config.mapping_strategy === undefined ? 'preserve_existing' : config.mapping_strategy;
  if (mappingStrategy !== 'preserve_existing' && mappingStrategy !== 'infer_from_records') {
    throw new ConfigurationError('Configuration field mapping_strategy must be preserve_existing or infer_from_records');
  }
  if (typeof config.upsert === 'boolean' || config.upsert === undefined) {
    return {
      endpoint,
      pathPrefix: prefixValue,
      upsert: config.upsert ?? true,
      overwriteStrategy,
      mappingStrategy,
      ...(caCertificate === undefined ? {} : { caCertificate }),
      ...(authorization === undefined ? {} : { authorization }),
      requestTimeoutMs: REQUEST_TIMEOUT_MS,
    };
  }
  throw new ConfigurationError('Configuration field upsert must be a boolean');
}

function requiresStaging(configured: ConfiguredAirbyteStream): boolean {
  return configured.destination_sync_mode === 'overwrite'
    || configured.destination_sync_mode === 'append_dedup' && configured.sync_mode === 'full_refresh';
}

function primaryKeyPaths(configured: ConfiguredAirbyteStream): string[][] | undefined {
  return configured.primary_key?.length ? configured.primary_key : configured.stream.source_defined_primary_key;
}

function validateDestinationModes(streams: ElasticsearchDestinationStream[], settings: ElasticsearchSettings): void {
  for (const stream of streams) {
    const { configured } = stream;
    configureGeneration(stream);
    const mode = configured.destination_sync_mode;
    if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
      throw new ConfigurationError('Elasticsearch destination supports append, overwrite, and append_dedup sync modes');
    }
    if (mode !== 'append_dedup') continue;
    if (!settings.upsert) throw new ConfigurationError('Elasticsearch append_dedup requires upsert to be enabled');
    const paths = primaryKeyPaths(configured);
    if (paths === undefined || paths.length === 0 || paths.some((path) => !Array.isArray(path) || path.length === 0
      || path[0] === GENERATION_FIELD || path.some((part) => typeof part !== 'string' || part.length === 0))
      || new Set(paths.map((path) => JSON.stringify(path))).size !== paths.length) {
      throw new ConfigurationError('Elasticsearch append_dedup requires distinct primary key paths for ' + configured.stream.name);
    }
    stream.dedupKeys = paths.map((path) => [...path]);
  }
}

async function validateDistinctTargets(
  connection: ElasticsearchConnection,
  streams: ElasticsearchDestinationStream[],
  signal?: AbortSignal,
): Promise<void> {
  const owners = new Map(streams.map((stream) => [stream.index, stream.index]));
  for (const stream of streams) {
    throwIfAborted(signal);
    const target = await connection.target(stream.index, signal);
    const indices = target.kind === 'alias' ? target.indices.map((entry) => entry.name) : [stream.index];
    for (const index of indices) {
      const owner = owners.get(index);
      if (owner !== undefined && owner !== stream.index) {
        throw new ConfigurationError('Multiple Elasticsearch streams share destination index ' + index);
      }
      owners.set(index, stream.index);
    }
  }
}

function createDestinationStream(configured: ConfiguredAirbyteStream): ElasticsearchDestinationStream {
  const targetName = configured.destination_object_name ?? configured.stream.name;
  if (targetName.trim().length === 0) {
    throw new ConfigurationError('Elasticsearch destination index names must be non-empty');
  }
  const namespace = configured.stream.namespace?.trim();
  const index = normalizeIndexName(namespace ? namespace + '_' + targetName : targetName);
  const stagingToken = requiresStaging(configured) ? randomUUID() : undefined;
  const writeIndex = stagingToken === undefined ? index : stagingIndexName(index, stagingToken);
  return {
    configured,
    index,
    writeIndex,
    ...(stagingToken === undefined ? {} : { stagingToken }),
    key: streamDescriptorKey(configured.stream.name, configured.stream.namespace),
    pending: [],
    pendingIds: new Map(),
    pendingBytes: 0,
  };
}

function buildDestinationStreams(catalog: ConfiguredAirbyteCatalog): ElasticsearchDestinationStream[] {
  const streams = catalog.streams.map(createDestinationStream);
  const indices = new Set<string>();
  const writeIndices = new Set<string>();
  for (const stream of streams) {
    if (indices.has(stream.index)) {
      throw new ConfigurationError('Multiple configured streams map to Elasticsearch index ' + stream.index);
    }
    indices.add(stream.index);
    if (stream.writeIndex !== stream.index && indices.has(stream.writeIndex)) {
      throw new ConfigurationError('Elasticsearch staging index overlaps configured index ' + stream.writeIndex);
    }
    if (writeIndices.has(stream.writeIndex)) {
      throw new ConfigurationError('Multiple configured streams use Elasticsearch index ' + stream.writeIndex);
    }
    writeIndices.add(stream.writeIndex);
  }
  for (const stream of streams) {
    if (stream.writeIndex !== stream.index && indices.has(stream.writeIndex)) {
      throw new ConfigurationError('Elasticsearch staging index overlaps configured index ' + stream.writeIndex);
    }
  }
  return streams;
}

function normalizeIndexName(value: string): string {
  let name = value.trim().normalize('NFKD').toLowerCase()
    .replace(/[^a-z0-9._-]+/gu, '_')
    .replace(/_+/gu, '_');
  if (name.length === 0 || name === '.' || name === '..') {
    throw new ConfigurationError('Elasticsearch destination stream name does not produce a valid index name');
  }
  if (/^[-_+]/u.test(name)) name = 'airbyte' + name;
  if (Buffer.byteLength(name, 'utf8') > 255) {
    throw new ConfigurationError('Elasticsearch destination index names must be 255 bytes or fewer');
  }
  return name;
}

function recordId(
  document: JsonObject,
  stream: ElasticsearchDestinationStream,
  upsert: boolean,
): string {
  const { configured } = stream;
  const deduplicate = configured.destination_sync_mode === 'append_dedup';
  if (upsert && configured.destination_sync_mode !== 'append') {
    const primaryKeys = stream.dedupKeys ?? primaryKeyPaths(configured);
    if (primaryKeys !== undefined && primaryKeys.length > 0) {
      const values = primaryKeys.map((path) => path.length === 0 ? undefined : valueAtPath(document, path));
      if (values.every((value) => typeof value === 'string' || typeof value === 'boolean'
        || typeof value === 'number' && Number.isFinite(value))) {
        const value = values[0];
        if (!deduplicate && values.length === 1 && value !== undefined) {
          const id = String(value);
          if (id.length > 0 && Buffer.byteLength(id, 'utf8') <= 512
            && (typeof value !== 'string' || !ambiguousStringId(value))) return id;
        }
        return 'airbyte:' + createHash('sha256').update(JSON.stringify(values)).digest('hex');
      }
    }
  }
  if (deduplicate) {
    throw new SyncError('Elasticsearch append_dedup record is missing a scalar primary key for ' + configured.stream.name);
  }
  return randomUUID();
}

function ambiguousStringId(value: string): boolean {
  const number = Number(value);
  return value.startsWith('airbyte:') || value === 'true' || value === 'false'
    || Number.isFinite(number) && String(number) === value || Buffer.from(value, 'utf8').toString('utf8') !== value;
}

function valueAtPath(document: JsonObject, path: string[]): JsonValue | undefined {
  let current: JsonValue = document;
  for (const segment of path) {
    if (current === null || Array.isArray(current) || typeof current !== 'object' || !Object.hasOwn(current, segment)) {
      return undefined;
    }
    const next: JsonValue | undefined = current[segment];
    if (next === undefined) return undefined;
    current = next;
  }
  return current;
}

function streamDescriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function formatBulkRecord(record: ElasticsearchBulkRecord): string {
  const action = JSON.stringify({ [record.operation]: { _index: record.index, _id: record.id } }) + '\n';
  if (record.operation === 'delete') return action;
  if (record.operation === 'update') {
    const script = { lang: 'painless', source: 'ctx._source.putAll(params.changes)', params: { changes: record.document } };
    return action + JSON.stringify({ script }) + '\n';
  }
  return action + JSON.stringify(record.document) + '\n';
}

async function sendBulkBatch(
  connection: ElasticsearchConnection,
  records: ElasticsearchBulkRecord[],
  signal?: AbortSignal,
): Promise<void> {
  let remaining = records;
  for (let attempt = 0; attempt <= MAX_BULK_RETRIES; attempt += 1) {
    throwIfAborted(signal);
    const body = remaining.map(formatBulkRecord).join('');
    let response: ElasticsearchHttpResponse;
    try {
      response = await connection.request('POST', '_bulk?refresh=true', body, signal);
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ElasticsearchResponseLimitError) throw error;
      if (attempt === MAX_BULK_RETRIES) {
        throw new SyncError(
          'Elasticsearch bulk request failed after ' + (MAX_BULK_RETRIES + 1) + ' attempts',
          { cause: error },
        );
      }
      await abortableDelay(Math.min(1000 * 2 ** attempt, 10_000), signal);
      continue;
    }
    const payload = parseJsonBody(response.body);
    if (response.status === 429 || response.status >= 500) {
      if (attempt === MAX_BULK_RETRIES) {
        throw createHttpError('POST', '_bulk', response, payload);
      }
      await abortableDelay(Math.min(1000 * 2 ** attempt, 10_000), signal);
      continue;
    }
    if (response.status < 200 || response.status >= 300) {
      throw createHttpError('POST', '_bulk', response, payload);
    }
    if (payload === undefined) {
      throw new SyncError('Elasticsearch returned an invalid bulk response');
    }

    const responseObject = asObject(payload);
    const results = responseObject?.items;
    if (!Array.isArray(results) || results.length !== remaining.length) {
      throw new SyncError('Elasticsearch returned an invalid bulk response');
    }

    const retry: ElasticsearchBulkRecord[] = [];
    const failures: string[] = [];
    results.forEach((result, index) => {
      const record = remaining[index];
      if (record === undefined) {
        failures.push('Elasticsearch returned a bulk result without a matching request record');
        return;
      }
      const resultObject = asObject(result);
      const operation = resultObject?.[record.operation];
      const operationObject = asObject(operation);
      const status = typeof operationObject?.status === 'number' ? operationObject.status : 0;
      const missingDelete = record.operation === 'delete' && status === 404
        && operationObject?.result === 'not_found' && operationObject.error == null;
      if ((status >= 200 && status < 300) || missingDelete) {
        if (record.exactIndex && operationObject?._index !== record.index) {
          failures.push('Elasticsearch did not write the record to its '
            + (record.staged ? 'staging index ' : 'expected index ') + record.index);
        }
        return;
      }
      const failure = operationObject === undefined ? undefined : asObject(operationObject.error);
      const reason = typeof failure?.reason === 'string' ? failure.reason : 'unknown Elasticsearch bulk error';
      if (record.operation === 'update' && status === 404 && failure?.type === 'document_missing_exception') {
        failures.push('CDC update for ' + record.index + ' has no destination baseline. Run a new full refresh.');
        return;
      }
      if (status === 429 || status >= 500) {
        retry.push(record);
      } else {
        failures.push('index ' + record.index + ' (HTTP ' + status + '): ' + reason);
      }
    });
    if (failures.length > 0) {
      throw new SyncError('Elasticsearch bulk write failed: ' + failures.slice(0, 5).join('; '));
    }
    if (retry.length === 0) return;
    if (attempt === MAX_BULK_RETRIES) {
      throw new SyncError('Elasticsearch bulk write continued to receive retryable errors after ' + (MAX_BULK_RETRIES + 1) + ' attempts');
    }
    remaining = retry;
    await abortableDelay(Math.min(1000 * 2 ** attempt, 10_000), signal);
  }
}

function parseJsonBody(body: string, numberFidelity = false): unknown | undefined {
  if (body.trim().length === 0) return {};
  try {
    return numberFidelity ? parseJsonWithNumberFidelity(body) : JSON.parse(body) as unknown;
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      const scrollId = asObject(JSON.parse(body))?._scroll_id;
      throw new ElasticsearchJsonPrecisionError(typeof scrollId === 'string' && scrollId.length > 0 ? scrollId : undefined,
        { cause: error });
    }
    return undefined;
  }
}

function createHttpError(
  method: string,
  path: string,
  response: ElasticsearchHttpResponse,
  payload?: unknown,
): SyncError {
  const detail = responseReason(payload, response.body);
  return new SyncError(
    'Elasticsearch ' + method + ' ' + path + ' returned HTTP ' + response.status
      + (detail.length === 0 ? '' : ': ' + detail),
  );
}

function responseReason(payload: unknown, body: string): string {
  const object = asObject(payload);
  const error = asObject(object?.error);
  if (typeof error?.reason === 'string') return error.reason;
  if (typeof error?.type === 'string') return error.type;
  const detail = body.trim();
  return detail.length > 400 ? detail.slice(0, 400) + '…' : detail;
}

function errorType(payload: unknown): string | undefined {
  const object = asObject(payload);
  const error = asObject(object?.error);
  return typeof error?.type === 'string' ? error.type : undefined;
}

function optionalObject(value: JsonValue | undefined, field: string): JsonObject | undefined {
  if (value === undefined) return undefined;
  if (value === null || Array.isArray(value) || typeof value !== 'object') {
    throw new ConfigurationError('Configuration field ' + field + ' must be an object');
  }
  return value;
}

function requiredString(config: JsonObject, field: string): string {
  const value = config[field];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError('Configuration field ' + field + ' must be a non-empty string');
  }
  return value;
}

function optionalString(value: JsonValue | undefined, field: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') {
    throw new ConfigurationError('Configuration field ' + field + ' must be a string');
  }
  return value;
}

function endpointHostname(endpoint: URL): string {
  const hostname = endpoint.hostname;
  return hostname.startsWith('[') && hostname.endsWith(']')
    ? hostname.slice(1, -1)
    : hostname;
}

function abortableDelay(ms: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  return new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      reject(abortReason(signal));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
