import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { stateEnvelope } from '../protocol/messages.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  ElasticsearchConnection,
  ElasticsearchJsonResponseError,
  elasticsearchConnectionProperties,
  parseElasticsearchConfiguration,
} from './elasticsearch-destination.js';

const DEFAULT_SEARCH_PAGE_SIZE = 1000;
const SCROLL_KEEP_ALIVE = '1m';
const MAPPING_BATCH_SIZE = 15;
const userIndexExclusionPattern = /(^\.)|(metrics-endpoint\.metadata_current_default)/u;

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: false,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/elasticsearch',
  connectionSpecification: {
    type: 'object',
    title: 'Elasticsearch Connection Configuration',
    required: ['endpoint'],
    additionalProperties: false,
    properties: {
      ...elasticsearchConnectionProperties,
      read_page_size: {
        type: 'integer', minimum: 1, maximum: 10_000, default: DEFAULT_SEARCH_PAGE_SIZE,
        title: 'Read page size', description: 'Maximum number of documents requested per search page.',
      },
    },
  },
};

interface ElasticsearchScrollPage {
  scrollId?: string;
  documents: JsonObject[];
}

interface ElasticsearchCatalogIndex {
  name: string;
  aliases: Set<string>;
}

export class ElasticsearchSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let connection: ElasticsearchConnection | undefined;
    try {
      const settings = parseElasticsearchConfiguration(config);
      readPageSize(config);
      connection = await ElasticsearchConnection.open(config, settings, signal);
      await connection.requestJson('GET', '/', undefined, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Elasticsearch source connection could not be established',
      };
    } finally {
      connection?.close();
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseElasticsearchConfiguration(config);
    readPageSize(config);
    const connection = await ElasticsearchConnection.open(config, settings, signal);
    try {
      const indices = await listUserIndices(connection, signal);
      const mappings = await getIndexMappings(connection, indices.map((index) => index.name), signal);
      const streams: AirbyteStream[] = [];
      const seen = new Set<string>();
      for (const index of indices) {
        const mapping = mappings.get(index.name);
        const metadata = asObject(asObject(mapping)?._meta);
        const managed = asObject(metadata?.airbyte_typescript);
        const recovery = asObject(metadata?.airbyte_typescript_recovery);
        if (typeof recovery?.target === 'string' && typeof recovery.token === 'string') continue;
        let name = index.name;
        if (typeof managed?.target === 'string' && typeof managed.token === 'string' && managed.target !== name) {
          if (!index.aliases.has(managed.target)) continue;
          name = managed.target;
        }
        if (seen.has(name)) continue;
        seen.add(name);
        streams.push(elasticsearchStream(name, mapping));
      }
      return {
        streams: streams.sort((a, b) => a.name.localeCompare(b.name)),
      };
    } finally {
      connection.close();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseElasticsearchConfiguration(config);
    const pageSize = readPageSize(config);
    const connection = await ElasticsearchConnection.open(config, settings, signal);
    try {
      for (const configured of catalog.streams) {
        throwIfAborted(signal);
        if (configured.sync_mode !== 'full_refresh') {
          throw new ConfigurationError('Elasticsearch source supports full_refresh sync mode');
        }

        const index = configured.stream.name;
        let recordCount = 0;
        for await (const document of readIndex(connection, index, pageSize, signal)) {
          throwIfAborted(signal);
          yield {
            type: 'RECORD',
            record: {
              stream: configured.stream.name,
              data: document,
              emitted_at: Date.now(),
              ...(configured.stream.namespace == null ? {} : { namespace: configured.stream.namespace }),
            },
          };
          recordCount += 1;
        }

        yield stateEnvelope({
          type: 'STREAM',
          stream: {
            stream_descriptor: {
              name: configured.stream.name,
              ...(configured.stream.namespace == null ? {} : { namespace: configured.stream.namespace }),
            },
            stream_state: {},
          },
          sourceStats: { recordCount },
        });
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Elasticsearch source read could not complete', { cause: error });
    } finally {
      connection.close();
    }
  }
}

async function listUserIndices(
  connection: ElasticsearchConnection,
  signal?: AbortSignal,
): Promise<ElasticsearchCatalogIndex[]> {
  const response = await connection.requestJson(
    'GET',
    '*?features=aliases',
    undefined,
    signal,
  );
  const responseObject = asObject(response);
  if (responseObject === undefined) {
    throw new SyncError('Elasticsearch returned an invalid index catalog');
  }

  return Object.entries(responseObject)
    .filter(([index]) => !userIndexExclusionPattern.test(index))
    .map(([name, value]) => ({ name, aliases: new Set(Object.keys(asObject(asObject(value)?.aliases) ?? {})) }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

async function getIndexMappings(
  connection: ElasticsearchConnection,
  indices: string[],
  signal?: AbortSignal,
): Promise<Map<string, unknown>> {
  const mappings = new Map<string, unknown>();
  for (let offset = 0; offset < indices.length; offset += MAPPING_BATCH_SIZE) {
    throwIfAborted(signal);
    const batch = indices.slice(offset, offset + MAPPING_BATCH_SIZE);
    const path = batch.map(encodeURIComponent).join(',') + '/_mapping';
    const response = await connection.requestJson('GET', path, undefined, signal);
    const responseObject = asObject(response);
    if (responseObject === undefined) {
      throw new SyncError('Elasticsearch returned an invalid index mapping response');
    }
    for (const index of batch) {
      const indexMapping = asObject(responseObject[index]);
      if (indexMapping === undefined) {
        throw new SyncError('Elasticsearch returned no mapping for index ' + index);
      }
      mappings.set(index, indexMapping.mappings ?? {});
    }
  }
  return mappings;
}

function elasticsearchStream(index: string, mapping: unknown): AirbyteStream {
  if (mapping === undefined) {
    throw new SyncError('Elasticsearch returned no mapping for index ' + index);
  }
  const mappingObject = asObject(mapping);
  if (mappingObject === undefined) {
    throw new SyncError('Elasticsearch returned an invalid mapping for index ' + index);
  }
  const rootProperties = mappingProperties(mappingObject);
  const properties: JsonObject = {};
  for (const [field, fieldMapping] of Object.entries(rootProperties)) {
    setJsonProperty(properties, field, mapElasticsearchField(fieldMapping, index + '.' + field));
  }
  return {
    name: index,
    json_schema: {
      type: 'object',
      properties,
    },
    supported_sync_modes: ['full_refresh'],
  };
}

function mappingProperties(mapping: Record<string, unknown>): Record<string, unknown> {
  const directProperties = asObject(mapping.properties);
  if (directProperties !== undefined) return directProperties;

  const legacyTypes = Object.values(mapping).filter((value) => asObject(value)?.properties !== undefined);
  if (legacyTypes.length === 1) {
    return asObject(asObject(legacyTypes[0])?.properties) ?? {};
  }
  return {};
}

const elasticsearchFieldTypes: Record<string, string[]> = {
  binary: ['string', 'array'],
  boolean: ['boolean', 'string', 'array'],
  keyword: ['string', 'number', 'boolean', 'array'],
  constant_keyword: ['string', 'number', 'boolean', 'array'],
  wildcard: ['string', 'number', 'boolean', 'array'],
  long: ['integer', 'number', 'string', 'array'],
  unsigned_long: ['integer', 'number', 'string', 'array'],
  integer: ['integer', 'number', 'string', 'array'],
  short: ['integer', 'number', 'string', 'array'],
  byte: ['integer', 'number', 'string', 'array'],
  double: ['number', 'string', 'array'],
  float: ['number', 'string', 'array'],
  half_float: ['number', 'string', 'array'],
  scaled_float: ['number', 'string', 'array'],
  date: ['string', 'number', 'array'],
  date_nanos: ['string', 'number', 'array'],
  object: ['object', 'array'],
  flattened: ['object', 'array'],
  nested: ['object', 'string'],
  join: ['object', 'string'],
  integer_range: ['object', 'array'],
  float_range: ['object', 'array'],
  long_range: ['object', 'array'],
  double_range: ['object', 'array'],
  date_range: ['object', 'array'],
  ip_range: ['object', 'array'],
  ip: ['string', 'array'],
  version: ['string', 'array'],
  murmur3: ['string', 'number', 'boolean', 'array'],
  aggregate_metric_double: ['object', 'array'],
  histogram: ['object', 'array'],
  text: ['string', 'number', 'boolean', 'array'],
  match_only_text: ['string', 'number', 'boolean', 'array'],
  pattern_text: ['string', 'number', 'boolean', 'array'],
  'annotated-text': ['string', 'array'],
  semantic_text: ['string', 'object', 'array'],
  semantic: ['string', 'object', 'array'],
  completion: ['string', 'object', 'array'],
  alias: ['string', 'number', 'boolean', 'object', 'array'],
  search_as_you_type: ['string', 'number', 'boolean', 'array'],
  token_count: ['integer', 'array'],
  dense_vector: ['array', 'string'],
  sparse_vector: ['object', 'array'],
  rank_feature: ['number', 'array'],
  rank_features: ['object', 'array'],
  rank_vectors: ['array'],
  percolator: ['object', 'array'],
  exponential_histogram: ['object', 'array'],
  tdigest: ['object', 'array'],
  geo_point: ['object', 'array', 'string'],
  geo_shape: ['object', 'array', 'string'],
  shape: ['object', 'array', 'string'],
  point: ['object', 'array', 'string'],
};

function mapElasticsearchField(value: unknown, path: string): JsonObject {
  const mapping = asObject(value);
  if (mapping === undefined) {
    throw new ConfigurationError('Elasticsearch mapping for ' + path + ' must be an object');
  }
  const properties = asObject(mapping.properties);
  if (properties !== undefined) {
    const mappedProperties: JsonObject = {};
    for (const [field, fieldMapping] of Object.entries(properties)) {
      setJsonProperty(mappedProperties, field, mapElasticsearchField(fieldMapping, path + '.' + field));
    }
    return { type: ['object', 'array', 'null'], properties: mappedProperties };
  }

  const type = mapping.type;
  if (typeof type !== 'string') return {};
  const schemaTypes = Object.hasOwn(elasticsearchFieldTypes, type) ? elasticsearchFieldTypes[type] : undefined;
  return schemaTypes === undefined ? {} : { type: [...schemaTypes, 'null'] };
}

async function* readIndex(
  connection: ElasticsearchConnection,
  index: string,
  pageSize: number,
  signal?: AbortSignal,
): AsyncGenerator<JsonObject> {
  let scrollId: string | undefined;
  try {
    let page = await connection.requestJson(
      'POST',
      encodeURIComponent(index) + '/_search?scroll=' + SCROLL_KEEP_ALIVE + '&allow_partial_search_results=false',
      JSON.stringify({
        size: pageSize,
        sort: ['_doc'],
        query: { match_all: {} },
      }),
      signal,
      undefined,
      'application/json',
      { numberFidelity: true },
    );

    for (;;) {
      throwIfAborted(signal);
      const returnedScrollId = asObject(page)?._scroll_id;
      if (typeof returnedScrollId === 'string' && returnedScrollId.length > 0) scrollId = returnedScrollId;
      const result = parseScrollPage(page, index);
      if (result.scrollId !== undefined) scrollId = result.scrollId;
      if (result.documents.length === 0) return;
      if (result.scrollId === undefined || result.scrollId.length === 0) {
        throw new SyncError('Elasticsearch did not return a scroll ID for index ' + index);
      }
      for (const document of result.documents) yield document;
      page = await connection.requestJson(
        'POST',
        '_search/scroll',
        JSON.stringify({ scroll: SCROLL_KEEP_ALIVE, scroll_id: scrollId }),
        signal,
        undefined,
        'application/json',
        { numberFidelity: true },
      );
    }
  } catch (error) {
    if (error instanceof ElasticsearchJsonResponseError && error.scrollId !== undefined) scrollId = error.scrollId;
    throw error;
  } finally {
    if (scrollId !== undefined) {
      await connection.request(
        'DELETE',
        '_search/scroll',
        JSON.stringify({ scroll_id: [scrollId] }),
        undefined,
        'application/json',
      ).catch(() => undefined);
    }
  }
}

function readPageSize(config: JsonObject): number {
  const value = config.read_page_size === undefined ? DEFAULT_SEARCH_PAGE_SIZE : config.read_page_size;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > 10_000) {
    throw new ConfigurationError('Configuration field read_page_size must be an integer from 1 to 10000');
  }
  return value;
}

function parseScrollPage(value: unknown, index: string): ElasticsearchScrollPage {
  const response = asObject(value);
  const shards = asObject(response?._shards);
  if (response?.timed_out === true || response?.terminated_early === true
    || typeof shards?.failed !== 'number' || shards.failed !== 0) {
    throw new SyncError('Elasticsearch returned an incomplete search response for index ' + index);
  }
  const hitsObject = asObject(response?.hits);
  const hits = hitsObject?.hits;
  if (!Array.isArray(hits)) {
    throw new SyncError('Elasticsearch returned an invalid search response for index ' + index);
  }
  const scrollId = typeof response?._scroll_id === 'string' && response._scroll_id.length > 0
    ? response._scroll_id : undefined;
  const documents: JsonObject[] = [];
  for (const hit of hits) {
    const document = asObject(asObject(hit)?._source);
    if (document === undefined) {
      throw new SyncError('Elasticsearch returned a hit without an object _source for index ' + index);
    }
    documents.push(document as JsonObject);
  }
  return { ...(scrollId === undefined ? {} : { scrollId }), documents };
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('Operation aborted');
}
