import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import type { ConnectorSpecification } from '../protocol/types.js';
import { ConnectorRegistryError } from '../error-definitions.js';


export const defaultAirbyteConnectorRegistryUrl =
  'https://connectors.airbyte.com/files/registries/v0/oss_registry.json';

const DEFAULT_MAX_REGISTRY_RESPONSE_BYTES = 128 * 1024 * 1024;

export type AirbyteCatalogRole = 'source' | 'destination';

export interface ConnectorIPCOptions {
  dataChannel?: {
    version?: string;
    supportedSerialization?: string[];
    supportedTransport?: string[];
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

export interface AirbyteConnectorCatalogEntry<Role extends AirbyteCatalogRole = AirbyteCatalogRole> {
  definitionId: string;
  role: Role;
  connectorName: string;
  connectorType: string;
  sourceType?: string;
  name: string;
  dockerRepository: string;
  dockerImageTag: string;
  documentationUrl?: string;
  iconUrl?: string;
  supportLevel?: string;
  releaseStage?: string;
  supportsFileTransfer?: boolean;
  connectorIPCOptions?: ConnectorIPCOptions;
  tags: string[];
  specification: ConnectorSpecification;
}

export type AirbyteConnectorCatalogSummary<Role extends AirbyteCatalogRole = AirbyteCatalogRole> =
  Omit<AirbyteConnectorCatalogEntry<Role>, 'specification'>;

export interface AirbyteConnectorRegistryOptions {
  url?: string;
  cacheTtlMs?: number;
  requestTimeoutMs?: number;
  maxResponseBytes?: number | null;
  fetcher?: typeof fetch;
}

export { ConnectorRegistryError } from '../error-definitions.js';

interface RegistryCache {
  entries: AirbyteConnectorCatalogEntry[];
  expiresAt: number;
}

export class AirbyteConnectorRegistry {
  private cache: RegistryCache | undefined;
  private pendingLoad: Promise<AirbyteConnectorCatalogEntry[]> | undefined;
  private readonly url: string;
  private readonly cacheTtlMs: number;
  private readonly requestTimeoutMs: number;
  private readonly maxResponseBytes: number | undefined;
  private readonly fetcher: typeof fetch;

  constructor(options: AirbyteConnectorRegistryOptions = {}) {
    const configuredUrl = options.url ?? process.env.AIRBYTE_LOCAL_REGISTRY;
    this.url = configuredUrl?.trim() || defaultAirbyteConnectorRegistryUrl;
    this.cacheTtlMs = options.cacheTtlMs ?? 30 * 60 * 1000;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 30_000;
    this.maxResponseBytes = options.maxResponseBytes === undefined
      ? DEFAULT_MAX_REGISTRY_RESPONSE_BYTES
      : registryResponseByteLimit(options.maxResponseBytes);
    this.fetcher = options.fetcher ?? fetch;
    if (!Number.isFinite(this.cacheTtlMs) || this.cacheTtlMs < 1) {
      throw new TypeError('Connector registry cacheTtlMs must be a positive number');
    }
    if (!Number.isFinite(this.requestTimeoutMs) || this.requestTimeoutMs < 1) {
      throw new TypeError('Connector registry requestTimeoutMs must be a positive number');
    }
  }

  list<Role extends AirbyteCatalogRole>(role: Role, search?: string): Promise<AirbyteConnectorCatalogSummary<Role>[]>;
  list(role?: AirbyteCatalogRole, search?: string): Promise<AirbyteConnectorCatalogSummary[]>;
  async list(
    role?: AirbyteCatalogRole,
    search?: string,
  ): Promise<AirbyteConnectorCatalogSummary[]> {
    const entries = await this.loadEntries();
    const needle = search?.trim().toLowerCase();
    return entries
      .filter((entry) => role === undefined || entry.role === role)
      .filter((entry) => needle === undefined || needle.length === 0 || searchableText(entry).includes(needle))
      .map(({ specification: _specification, ...summary }) => summary);
  }

  getByDefinitionId<Role extends AirbyteCatalogRole>(
    definitionId: string, role: Role,
  ): Promise<AirbyteConnectorCatalogEntry<Role> | undefined>;
  getByDefinitionId(
    definitionId: string, role?: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined>;
  async getByDefinitionId(
    definitionId: string,
    role?: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined> {
    const entries = await this.loadEntries();
    return entries.find((entry) => entry.definitionId === definitionId
      && (role === undefined || entry.role === role));
  }

  getByName<Role extends AirbyteCatalogRole>(
    name: string, role: Role,
  ): Promise<AirbyteConnectorCatalogEntry<Role> | undefined>;
  async getByName(
    name: string,
    role: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined> {
    const entries = await this.loadEntries();
    const normalized = name.trim().toLowerCase();
    return entries.find((entry) => entry.role === role && [
      entry.connectorName.toLowerCase(),
      entry.connectorType.toLowerCase(),
      entry.name.toLowerCase(),
    ].includes(normalized));
  }

  getByDockerRepository<Role extends AirbyteCatalogRole>(
    dockerRepository: string, role: Role,
  ): Promise<AirbyteConnectorCatalogEntry<Role> | undefined>;
  async getByDockerRepository(
    dockerRepository: string,
    role: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined> {
    const entries = await this.loadEntries();
    const normalized = dockerRepository.trim().toLowerCase();
    return entries.find((entry) => entry.role === role
      && entry.dockerRepository.toLowerCase() === normalized);
  }

  invalidate(): void {
    this.cache = undefined;
  }

  private async loadEntries(): Promise<AirbyteConnectorCatalogEntry[]> {
    if (isRegistryDisabled(this.url)) return [];
    if (this.cache && this.cache.expiresAt > Date.now()) return this.cache.entries;
    if (this.pendingLoad) return this.pendingLoad;

    const pending = this.readRegistry();
    this.pendingLoad = pending;
    try {
      const entries = await pending;
      this.cache = { entries, expiresAt: Date.now() + this.cacheTtlMs };
      return entries;
    } catch (error) {
      if (this.cache) {
        this.cache.expiresAt = Date.now() + Math.min(this.cacheTtlMs, 30_000);
        return this.cache.entries;
      }
      if (error instanceof ConnectorRegistryError) throw error;
      throw new ConnectorRegistryError(`Could not load the Airbyte connector registry from ${safeRegistryLocation(this.url)}`, {
        cause: error,
      });
    } finally {
      if (this.pendingLoad === pending) this.pendingLoad = undefined;
    }
  }

  private async readRegistry(): Promise<AirbyteConnectorCatalogEntry[]> {
    let contents: string;
    if (/^https?:\/\//iu.test(this.url)) {
      const response = await this.fetcher(this.url, {
        headers: { 'user-agent': 'airbyte-typescript' },
        redirect: registryUrlCarriesCredentials(this.url) ? 'error' : 'follow',
        signal: AbortSignal.timeout(this.requestTimeoutMs),
      });
      if (!response.ok) {
        throw new ConnectorRegistryError(
          `Connector registry returned HTTP ${response.status} from ${safeRegistryLocation(this.url)}`,
        );
      }
      contents = await readRegistryResponse(response, this.maxResponseBytes);
    } else if (this.url.startsWith('file:')) {
      contents = await readFile(new URL(this.url), 'utf8');
    } else {
      contents = await readFile(resolve(this.url), 'utf8');
    }

    let value: unknown;
    try {
      value = JSON.parse(contents) as unknown;
    } catch (error) {
      throw new ConnectorRegistryError(`Connector registry at ${safeRegistryLocation(this.url)} is not valid JSON`, { cause: error });
    }
    return parseRegistry(value, safeRegistryLocation(this.url));
  }
}

function registryResponseByteLimit(value: number | null): number | undefined {
  if (value === null) return undefined;
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new TypeError('Connector registry maxResponseBytes must be a positive safe integer or null');
  }
  return value;
}

async function readRegistryResponse(response: Response, maxBytes: number | undefined): Promise<string> {
  if (maxBytes === undefined) return response.text();
  if (response.body === null) return '';

  const contentEncoding = response.headers.get('content-encoding')?.trim().toLowerCase();
  if (contentEncoding === undefined || contentEncoding === '' || contentEncoding === 'identity') {
    const declaredLength = response.headers.get('content-length');
    if (declaredLength !== null && /^\d+$/u.test(declaredLength.trim())) {
      const parsedLength = Number(declaredLength);
      if (Number.isSafeInteger(parsedLength) && parsedLength > maxBytes) {
        await response.body.cancel().catch(() => undefined);
        throw new ConnectorRegistryError(`Connector registry response exceeds ${maxBytes} bytes`);
      }
    }
  }

  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;
  try {
    while (true) {
      const item = await reader.read();
      if (item.done) break;
      if (item.value.byteLength > maxBytes - totalBytes) {
        const error = new ConnectorRegistryError(`Connector registry response exceeds ${maxBytes} bytes`);
        await reader.cancel(error).catch(() => undefined);
        throw error;
      }
      totalBytes += item.value.byteLength;
      chunks.push(item.value);
    }
  } finally {
    reader.releaseLock();
  }

  const bytes = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(bytes);
}

export function connectorTypeName(entry: AirbyteConnectorCatalogEntry): string {
  const prefix = entry.role === 'source' ? 'source-' : 'destination-';
  return entry.connectorName.startsWith(prefix)
    ? entry.connectorName.slice(prefix.length)
    : entry.connectorName;
}

function parseRegistry(value: unknown, source: string): AirbyteConnectorCatalogEntry[] {
  if (!isObject(value) || !Array.isArray(value.sources) || !Array.isArray(value.destinations)) {
    throw new ConnectorRegistryError(`Connector registry at ${source} must contain sources and destinations arrays`);
  }

  const entries: AirbyteConnectorCatalogEntry[] = [];
  appendEntries(entries, value.sources, 'source', 'sourceDefinitionId', source);
  appendEntries(entries, value.destinations, 'destination', 'destinationDefinitionId', source);
  entries.sort((left, right) => left.name.localeCompare(right.name) || left.connectorName.localeCompare(right.connectorName));
  return entries;
}

function appendEntries(
  entries: AirbyteConnectorCatalogEntry[],
  rawEntries: unknown[],
  role: AirbyteCatalogRole,
  definitionIdField: 'sourceDefinitionId' | 'destinationDefinitionId',
  source: string,
): void {
  const initialLength = entries.length;
  for (const raw of rawEntries) {
    if (!isObject(raw) || raw.tombstone === true) continue;
    const name = optionalString(raw.name);
    const dockerRepository = optionalString(raw.dockerRepository);
    const dockerImageTag = optionalString(raw.dockerImageTag);
    const definitionId = optionalString(raw[definitionIdField]);
    const rawSpecification = raw.spec;
    if (!name || !dockerRepository || !dockerImageTag || !definitionId || !isObject(rawSpecification)) continue;
    if (!isObject(rawSpecification.connectionSpecification)) continue;

    const connectorName = dockerRepository.slice(dockerRepository.lastIndexOf('/') + 1);
    const expectedPrefix = role === 'source' ? 'source-' : 'destination-';
    if (!connectorName.startsWith(expectedPrefix)) continue;
    const sourceType = optionalString(raw.sourceType);
    const documentationUrl = optionalString(raw.documentationUrl);
    const iconUrl = optionalString(raw.iconUrl);
    const supportLevel = optionalString(raw.supportLevel);
    const releaseStage = optionalString(raw.releaseStage);
    const supportsFileTransfer = typeof raw.supportsFileTransfer === 'boolean'
      ? raw.supportsFileTransfer
      : undefined;
    const connectorIPCOptions = parseConnectorIPCOptions(raw.connectorIPCOptions);
    entries.push({
      definitionId,
      role,
      connectorName,
      connectorType: connectorTypeFromName(connectorName, role),
      ...(sourceType === undefined ? {} : { sourceType }),
      name,
      dockerRepository,
      dockerImageTag,
      ...(documentationUrl === undefined ? {} : { documentationUrl }),
      ...(iconUrl === undefined ? {} : { iconUrl }),
      ...(supportLevel === undefined ? {} : { supportLevel }),
      ...(releaseStage === undefined ? {} : { releaseStage }),
      ...(supportsFileTransfer === undefined ? {} : { supportsFileTransfer }),
      ...(connectorIPCOptions === undefined ? {} : { connectorIPCOptions }),
      tags: stringArray(raw.tags),
      specification: rawSpecification as unknown as ConnectorSpecification,
    });
  }
  if (rawEntries.length > 0 && entries.length === initialLength) {
    throw new ConnectorRegistryError(`Connector registry at ${source} has no usable ${role} entries`);
  }
}

function parseConnectorIPCOptions(value: unknown): ConnectorIPCOptions | undefined {
  if (!isObject(value)) return undefined;
  const dataChannelValue = value.dataChannel;
  if (!isObject(dataChannelValue)) return { ...value };
  return {
    ...value,
    dataChannel: {
      ...dataChannelValue,
      ...(Array.isArray(dataChannelValue.supportedSerialization)
        ? { supportedSerialization: stringArray(dataChannelValue.supportedSerialization) }
        : {}),
      ...(Array.isArray(dataChannelValue.supportedTransport)
        ? { supportedTransport: stringArray(dataChannelValue.supportedTransport) }
        : {}),
    },
  };
}

function connectorTypeFromName(name: string, role: AirbyteCatalogRole): string {
  const prefix = role === 'source' ? 'source-' : 'destination-';
  return name.startsWith(prefix) ? name.slice(prefix.length) : name;
}

function searchableText(entry: AirbyteConnectorCatalogSummary): string {
  return [
    entry.definitionId,
    entry.connectorName,
    entry.connectorType,
    entry.sourceType,
    entry.name,
    entry.dockerRepository,
    entry.documentationUrl,
    entry.tags.join(' '),
  ].filter(Boolean).join(' ').toLowerCase();
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === 'string') : [];
}

function optionalString(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isRegistryDisabled(url: string): boolean {
  const offlineMode = process.env.AIRBYTE_OFFLINE_MODE?.trim().toLowerCase();
  const remoteUrl = /^https?:\/\//iu.test(url);
  if (remoteUrl
    && offlineMode !== undefined
    && offlineMode !== ''
    && !['0', 'false', 'f'].includes(offlineMode)) return true;
  return ['0', 'false', 'f'].includes(url.trim().toLowerCase());
}

function safeRegistryLocation(value: string): string {
  try {
    const url = new URL(value);
    if (url.protocol === 'http:' || url.protocol === 'https:') {
      url.username = '';
      url.password = '';
      url.search = '';
      url.hash = '';
      return url.toString();
    }
  } catch {
    if (/^https?:/iu.test(value)) return 'HTTP connector registry URL';
  }
  return value;
}

function registryUrlCarriesCredentials(value: string): boolean {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return /^https?:/iu.test(value);
  }
  if (url.username.length > 0 || url.password.length > 0) return true;
  const credentialParameter = /(?:access[_-]?(?:key|token)|api[_-]?(?:key|token)|auth(?:entication)?[_-]?(?:key|token)?|client[_-]?secret|credential|password|refresh[_-]?token|secret|session[_-]?token|signature|token|^key$)/iu;
  return [...url.searchParams.keys()].some((name) => credentialParameter.test(name));
}
