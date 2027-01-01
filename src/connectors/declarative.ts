import { readFileSync } from 'node:fs';
import { access, readFile, realpath as realpathPath } from 'node:fs/promises';
import { Readable } from 'node:stream';
import type { ReadableStream as NodeWebReadableStream } from 'node:stream/web';
import {
  constants as cryptoConstants,
  createHash,
  createHmac,
  createPrivateKey,
  randomUUID,
  sign as signJwtData,
} from 'node:crypto';
import { createGunzip, gunzipSync } from 'node:zlib';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';
import { pathToFileURL } from 'node:url';
import anyAscii from 'any-ascii';
import { Ajv, type ValidateFunction } from 'ajv';
import { unzipSync } from 'fflate';
import parser from 'stream-json/web/parser.js';
import pick from 'stream-json/web/filters/pick.js';
import streamValues from 'stream-json/web/streamers/stream-values.js';
import { XMLParser, XMLValidator } from 'fast-xml-parser';
import { parse as parseYaml } from 'yaml';
import { ConfigurationError } from '../core/errors.js';
import { readErrorResponseBody } from './error-response.js';
import { JsonNumberPrecisionError, jsonNumberFidelityTransform, parseJsonWithNumberFidelity } from '../core/json.js';
import { readJsonText } from './json-response.js';
import { compareIsoDatetimes, hasInvalidIsoCalendarDate, isoDatetimeMilliseconds } from '../core/iso-datetime.js';
import { validateConfiguration } from '../core/config.js';
import { NotionBlocksRetriever } from './declarative-notion.js';
import type {
  HttpAuthenticator,
  HttpApiBudgetController,
  HttpCustomRetrieverContext,
  HttpPageSizeReductionOptions,
  HttpPaginationResetOptions,
  HttpRequestWindowSplittingOptions,
  HttpPaginationStrategy,
  HttpPartitionProviderContext,
  HttpRequestContext,
  HttpRequestParameterValue,
  HttpQueryProperties,
  HttpResponseAction,
  HttpResponseErrorHandler,
  HttpResponseErrorResolution,
  HttpSendOptions,
  HttpStateMigration,
  HttpStreamingParseResult,
  HttpStreamSlice,
  OAuth2TokenUpdate,
} from './http.js';
import {
  HttpApiSource,
  HttpClient,
  HttpRequestError,
  HttpStream,
  OAuth2Authenticator,
  OffsetIncrementPagination,
  PageIncrementPagination,
  StateDelegatingHttpStream,
  defaultHttpFailureType,
  defaultHttpResponseAction,
} from './http.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteFailureType,
  AirbyteMessage,
  AirbyteRecordMessageFileReference,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteSyncMode,
  AirbyteJsonSchema,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { evaluateJinjaExpression, jinjaTruthy, renderJinjaMapping, renderJinjaValue } from './jinja.js';
import { upstreamStateMigrationClasses } from './declarative-upstream-migrations.js';
import {
  compileFileUploaderPolicy,
  readFileResponse,
  stageFileResponse,
} from './file-uploader.js';

type ManifestObject = Record<string, unknown>;

interface DynamicComponentValue {
  componentsValues: JsonObject;
  streamSlice: JsonObject;
}

interface DynamicStreamCheckConfig {
  dynamicStreamName: string;
  streamCount?: number;
}
const jsonItemsResponseTag = Symbol('jsonItemsResponse');

interface JsonItemsResponse {
  [jsonItemsResponseTag]: true;
  body: unknown;
  items: unknown[];
}

export interface DeclarativeCustomAuthenticator extends HttpAuthenticator {
  requestParams?(configuration: JsonObject): Record<string, string | number | boolean>
    | Promise<Record<string, string | number | boolean>>;
  readonly requestBodyTarget?: 'body_data' | 'body_json' | undefined;
  requestBodyData?(configuration: JsonObject): Record<string, string> | Promise<Record<string, string>>;
  requestBodyJson?(configuration: JsonObject): { fieldPath: string[]; value: string } | undefined
    | Promise<{ fieldPath: string[]; value: string } | undefined>;
}

export interface DeclarativeCustomAuthenticatorContext {
  parameters: JsonObject;
  configuration: JsonObject;
  client: HttpClient;
  streamName: string;
  baseDirectory: string;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

export type DeclarativeCustomAuthenticatorConstructor = new (
  context: DeclarativeCustomAuthenticatorContext,
) => DeclarativeCustomAuthenticator;

export interface DeclarativeCustomTransformationContext {
  configuration: JsonObject;
  streamName: string;
  streamState: unknown;
  streamPartition: JsonObject;
  streamSlice: JsonObject;
}

export interface DeclarativeCustomTransformationInitContext {
  parameters: JsonObject;
  configuration: JsonObject;
  streamName: string;
  baseDirectory: string;
}

export interface DeclarativeCustomTransformation {
  transform(record: JsonObject, context: DeclarativeCustomTransformationContext): JsonObject | void;
}

export type DeclarativeCustomTransformationConstructor = new (
  context: DeclarativeCustomTransformationInitContext,
) => DeclarativeCustomTransformation;

export interface DeclarativeCustomRecordComponentContext {
  configuration: JsonObject;
  streamName: string;
  streamState: unknown;
  streamPartition: JsonObject;
  streamSlice: JsonObject;
  nextPageToken?: JsonObject;
  pageNumber: number;
  signal?: AbortSignal;
}

export interface DeclarativeCustomRecordComponentInitContext {
  parameters: JsonObject;
  configuration: JsonObject;
  streamName: string;
  baseDirectory: string;
  client?: HttpClient;
}

export type DeclarativeRecordIterable<T> = Iterable<T> | AsyncIterable<T>;

export interface DeclarativeCustomRecordExtractor {
  extractRecords(
    body: unknown,
    response: Response | undefined,
    context: DeclarativeCustomRecordComponentContext,
  ): DeclarativeRecordIterable<unknown> | Promise<DeclarativeRecordIterable<unknown>>;
}

export type DeclarativeCustomRecordExtractorConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomRecordExtractor;

export interface DeclarativeCustomRecordFilter {
  filterRecords(
    records: JsonObject[],
    context: DeclarativeCustomRecordComponentContext,
  ): DeclarativeRecordIterable<JsonObject> | Promise<DeclarativeRecordIterable<JsonObject>>;
}

export type DeclarativeCustomRecordFilterConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomRecordFilter;

export interface DeclarativeCustomSchemaLoader {
  getJsonSchema(): AirbyteJsonSchema;
}

export type DeclarativeCustomSchemaLoaderConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomSchemaLoader;

export interface DeclarativeCustomConfigTransformation {
  transform(config: JsonObject): void;
}

export type DeclarativeCustomConfigTransformationConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomConfigTransformation;

export interface DeclarativeCustomValidationStrategy {
  validate(value: unknown): void;
}

export type DeclarativeCustomValidationStrategyConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomValidationStrategy;

export interface DeclarativeCustomStateMigration extends HttpStateMigration {}

export type DeclarativeCustomStateMigrationConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomStateMigration;

export interface DeclarativeCustomSchemaNormalization {
  transform(
    record: JsonObject,
    schema: AirbyteJsonSchema,
  ): JsonObject | void | Promise<JsonObject | void>;
}

export type DeclarativeCustomSchemaNormalizationConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomSchemaNormalization;

export interface DeclarativeCustomPaginationContext {
  configuration: JsonObject;
  streamName: string;
  streamState: unknown;
  currentState: unknown;
  streamPartition: JsonObject;
  streamSlice: JsonObject;
  nextPageToken?: JsonObject;
  pageNumber: number;
  pageRecordCount: number;
  pageSize?: number;
  pageSizeOverride?: number;
  lastRecord?: JsonObject;
}

export interface DeclarativeCustomPaginationStrategy {
  getInitialToken?(): JsonObject | undefined;
  getPageSize?(): number | undefined;
  nextPageToken(
    body: unknown,
    response: Response,
    context: DeclarativeCustomPaginationContext,
    records: JsonObject[],
  ): JsonObject | undefined | Promise<JsonObject | undefined>;
}

export type DeclarativeCustomPaginationStrategyConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomPaginationStrategy;

export interface DeclarativeCustomDecoderInitContext {
  parameters: JsonObject;
  configuration: JsonObject;
  streamName: string;
  baseDirectory: string;
}

export interface DeclarativeCustomDecoder {
  isStreamResponse?(): boolean;
  decode(response: Response): DeclarativeRecordIterable<unknown> | Promise<DeclarativeRecordIterable<unknown>>;
}

export type DeclarativeCustomDecoderConstructor = new (
  context: DeclarativeCustomDecoderInitContext,
) => DeclarativeCustomDecoder;

export interface DeclarativeCustomRetrieverContext {
  configuration: JsonObject;
  streamName: string;
  streamSlice: JsonObject;
  recordsSchema: AirbyteJsonSchema;
  streamState?: JsonObject;
  syncMode?: AirbyteSyncMode;
  cursorField?: string[];
  signal?: AbortSignal;
}

export interface DeclarativeCustomRetrieverCheckContext {
  configuration: JsonObject;
  streamName: string;
  signal?: AbortSignal;
}

export interface DeclarativeCustomRetrieverInitContext {
  parameters: JsonObject;
  configuration: JsonObject;
  streamName: string;
  baseDirectory: string;
  client?: HttpClient;
}

export interface DeclarativeCustomRetriever {
  readRecords(
    context: DeclarativeCustomRetrieverContext,
  ): DeclarativeRecordIterable<unknown> | Promise<DeclarativeRecordIterable<unknown>>;
  check?(context: DeclarativeCustomRetrieverCheckContext): void | Promise<void>;
}

export type DeclarativeCustomRetrieverConstructor = new (
  context: DeclarativeCustomRetrieverInitContext,
) => DeclarativeCustomRetriever;

const notionBlocksRetrieverClassName = 'source_declarative_manifest.components.BlocksRetriever';

export interface DeclarativeCustomPartitionRouterInitContext extends DeclarativeCustomRecordComponentInitContext {
  client: HttpClient;
}

export interface DeclarativeCustomPartitionRouterStreamContext extends HttpPartitionProviderContext {
  configuration: JsonObject;
  parameters: JsonObject;
  streamName: string;
  parentStreamConfigs?: readonly DeclarativeCustomPartitionRouterParentConfig[];
  readParentStreamRecords?(index: number): AsyncIterable<DeclarativeCustomPartitionRouterParentRecord>;
}

export interface DeclarativeCustomPartitionRouterParentConfig {
  parentKey: string[];
  partitionField: string;
}

export interface DeclarativeCustomPartitionRouterParentRecord {
  record: JsonObject;
  streamPartition: JsonObject;
}

export interface DeclarativeCustomPartitionRouterRequestContext extends HttpRequestContext {
  configuration: JsonObject;
  streamName: string;
}

export interface DeclarativeCustomPartitionRouter {
  streamSlices(
    context: DeclarativeCustomPartitionRouterStreamContext,
  ): DeclarativeRecordIterable<HttpStreamSlice> | Promise<DeclarativeRecordIterable<HttpStreamSlice>>;
  requestParams?(context: DeclarativeCustomPartitionRouterRequestContext): Record<string, HttpRequestParameterValue>
    | Promise<Record<string, HttpRequestParameterValue>>;
  requestHeaders?(context: DeclarativeCustomPartitionRouterRequestContext): HeadersInit
    | Promise<HeadersInit>;
  requestBodyData?(context: DeclarativeCustomPartitionRouterRequestContext): Record<string, HttpRequestParameterValue>
    | Promise<Record<string, HttpRequestParameterValue>>;
  requestBodyJson?(context: DeclarativeCustomPartitionRouterRequestContext): JsonObject
    | Promise<JsonObject>;
}

export type DeclarativeCustomPartitionRouterConstructor = new (
  context: DeclarativeCustomPartitionRouterInitContext,
) => DeclarativeCustomPartitionRouter;

export interface DeclarativeCustomBackoffStrategyContext {
  configuration: JsonObject;
  streamName: string;
  response?: Response;
  error?: unknown;
  attemptCount: number;
}

export interface DeclarativeCustomBackoffStrategy {
  backoffTime(
    context: DeclarativeCustomBackoffStrategyContext,
  ): number | null | undefined | Promise<number | null | undefined>;
}

export type DeclarativeCustomBackoffStrategyConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomBackoffStrategy;

export interface DeclarativeCustomRequesterContext extends HttpRequestContext {
  configuration: JsonObject;
  streamName: string;
  streamSlice: JsonObject;
}

export interface DeclarativeCustomRequesterInitContext extends DeclarativeCustomRecordComponentInitContext {
  url?: string;
  urlBase?: string;
  path?: string;
  method?: string;
}

export interface DeclarativeCustomRequester {
  getUrl(context: DeclarativeCustomRequesterContext): string | URL | Promise<string | URL>;
  getMethod?(context: DeclarativeCustomRequesterContext): string | Promise<string>;
  getRequestParams?(context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue>
    | Promise<Record<string, HttpRequestParameterValue>>;
  getRequestHeaders?(context: DeclarativeCustomRequesterContext): HeadersInit | Promise<HeadersInit>;
  getRequestBodyData?(context: DeclarativeCustomRequesterContext): Record<string, HttpRequestParameterValue> | string
    | undefined | Promise<Record<string, HttpRequestParameterValue> | string | undefined>;
  getRequestBodyJson?(context: DeclarativeCustomRequesterContext): JsonObject | undefined
    | Promise<JsonObject | undefined>;
}

export type DeclarativeCustomRequesterConstructor = new (
  context: DeclarativeCustomRequesterInitContext,
) => DeclarativeCustomRequester;

export interface DeclarativeCustomErrorHandlerContext {
  configuration: JsonObject;
  streamName: string;
  response?: Response;
  error?: unknown;
  attemptCount: number;
}

export interface DeclarativeCustomErrorResolution {
  action: HttpResponseAction;
  message?: string;
  failureType?: AirbyteFailureType;
}

export interface DeclarativeCustomErrorHandler {
  maxRetries?: number;
  /** Maximum retry time in seconds. */
  maxTime?: number;
  interpretResponse(
    context: DeclarativeCustomErrorHandlerContext,
  ): DeclarativeCustomErrorResolution | Promise<DeclarativeCustomErrorResolution>;
  backoffTime?(
    context: DeclarativeCustomErrorHandlerContext,
  ): number | null | undefined | Promise<number | null | undefined>;
}

export type DeclarativeCustomErrorHandlerConstructor = new (
  context: DeclarativeCustomRecordComponentInitContext,
) => DeclarativeCustomErrorHandler;

interface ManifestAuthenticator extends DeclarativeCustomAuthenticator {
}

interface ManifestJsonBodyInjection {
  fieldPath: string[];
  value: string;
}

interface ManifestAuthenticatorCompileContext {
  client: HttpClient;
  root: ManifestObject;
  streamName: string;
  configuration: JsonObject;
  baseDirectory: string;
  customAuthenticatorClasses: ReadonlyMap<string, DeclarativeCustomAuthenticatorConstructor>;
  customBackoffStrategyClasses: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>;
  customRequesterClasses: ReadonlyMap<string, DeclarativeCustomRequesterConstructor>;
  customErrorHandlerClasses: ReadonlyMap<string, DeclarativeCustomErrorHandlerConstructor>;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
  requester?: ManifestObject;
}

export type DeclarativeOAuthTokenUpdateCallback = (update: OAuth2TokenUpdate) => void | Promise<void>;

export class DeclarativeManifestSource implements AirbyteSource {
  readonly supportsFileTransfer: boolean;
  private readonly root: ManifestObject;
  private readonly baseDirectory: string;
  private readonly specification: ConnectorSpecification;
  private readonly configNormalizationRules: ManifestObject | undefined;
  private readonly streamDefinitions: ManifestObject[];
  private readonly dynamicStreamDefinitions: ManifestObject[];
  private readonly checkDefinition: ManifestObject;
  private readonly checkStreamNames: string[];
  private readonly dynamicStreamDefinitionNames: ReadonlySet<string>;
  private readonly dynamicStreamCheckConfigs: DynamicStreamCheckConfig[];
  private readonly streamGroups: ReadonlyMap<string, string>;
  private readonly customAuthenticatorClasses: ReadonlyMap<string, DeclarativeCustomAuthenticatorConstructor>;
  private readonly customTransformationClasses: ReadonlyMap<string, DeclarativeCustomTransformationConstructor>;
  private readonly customRecordExtractorClasses: ReadonlyMap<string, DeclarativeCustomRecordExtractorConstructor>;
  private readonly customRecordFilterClasses: ReadonlyMap<string, DeclarativeCustomRecordFilterConstructor>;
  private readonly customSchemaLoaderClasses: ReadonlyMap<string, DeclarativeCustomSchemaLoaderConstructor>;
  private readonly customConfigTransformationClasses: ReadonlyMap<string, DeclarativeCustomConfigTransformationConstructor>;
  private readonly customValidationStrategyClasses: ReadonlyMap<string, DeclarativeCustomValidationStrategyConstructor>;
  private readonly customStateMigrationClasses: ReadonlyMap<string, DeclarativeCustomStateMigrationConstructor>;
  private readonly customSchemaNormalizationClasses: ReadonlyMap<string, DeclarativeCustomSchemaNormalizationConstructor>;
  private readonly customPaginationStrategyClasses: ReadonlyMap<string, DeclarativeCustomPaginationStrategyConstructor>;
  private readonly customDecoderClasses: ReadonlyMap<string, DeclarativeCustomDecoderConstructor>;
  private readonly customRetrieverClasses: ReadonlyMap<string, DeclarativeCustomRetrieverConstructor>;
  private readonly customPartitionRouterClasses: ReadonlyMap<string, DeclarativeCustomPartitionRouterConstructor>;
  private readonly customBackoffStrategyClasses: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>;
  private readonly customRequesterClasses: ReadonlyMap<string, DeclarativeCustomRequesterConstructor>;
  private readonly customErrorHandlerClasses: ReadonlyMap<string, DeclarativeCustomErrorHandlerConstructor>;
  private readonly onOAuthTokenUpdated: DeclarativeOAuthTokenUpdateCallback | undefined;
  private readonly apiBudgets = new WeakMap<JsonObject, HttpApiBudgetController>();
  private readonly dynamicStreamNameByStream = new WeakMap<HttpStream, string>();
  private readonly authenticators = new WeakMap<JsonObject, Map<string, ManifestAuthenticator | undefined>>();
  private readonly client: HttpClient;
  private truncatedListRetrieverCount = 0;
  private dynamicRetrieverCount = 0;
  private dynamicSchemaRetrieverCount = 0;

  constructor(manifest: string | unknown, options: {
    baseDirectory?: string;
    customAuthenticatorClasses?: ReadonlyMap<string, DeclarativeCustomAuthenticatorConstructor>;
    customTransformationClasses?: ReadonlyMap<string, DeclarativeCustomTransformationConstructor>;
    customRecordExtractorClasses?: ReadonlyMap<string, DeclarativeCustomRecordExtractorConstructor>;
    customRecordFilterClasses?: ReadonlyMap<string, DeclarativeCustomRecordFilterConstructor>;
    customSchemaLoaderClasses?: ReadonlyMap<string, DeclarativeCustomSchemaLoaderConstructor>;
    customConfigTransformationClasses?: ReadonlyMap<string, DeclarativeCustomConfigTransformationConstructor>;
    customValidationStrategyClasses?: ReadonlyMap<string, DeclarativeCustomValidationStrategyConstructor>;
    customStateMigrationClasses?: ReadonlyMap<string, DeclarativeCustomStateMigrationConstructor>;
    customSchemaNormalizationClasses?: ReadonlyMap<string, DeclarativeCustomSchemaNormalizationConstructor>;
    customPaginationStrategyClasses?: ReadonlyMap<string, DeclarativeCustomPaginationStrategyConstructor>;
    customDecoderClasses?: ReadonlyMap<string, DeclarativeCustomDecoderConstructor>;
    customRetrieverClasses?: ReadonlyMap<string, DeclarativeCustomRetrieverConstructor>;
    customPartitionRouterClasses?: ReadonlyMap<string, DeclarativeCustomPartitionRouterConstructor>;
    customBackoffStrategyClasses?: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>;
    customRequesterClasses?: ReadonlyMap<string, DeclarativeCustomRequesterConstructor>;
    customErrorHandlerClasses?: ReadonlyMap<string, DeclarativeCustomErrorHandlerConstructor>;
    onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
    client?: HttpClient;
  } = {}) {
    this.baseDirectory = resolve(options.baseDirectory ?? process.cwd());
    this.customAuthenticatorClasses = options.customAuthenticatorClasses ?? new Map();
    this.customTransformationClasses = options.customTransformationClasses ?? new Map();
    this.customRecordExtractorClasses = options.customRecordExtractorClasses ?? new Map();
    this.customRecordFilterClasses = options.customRecordFilterClasses ?? new Map();
    this.customSchemaLoaderClasses = options.customSchemaLoaderClasses ?? new Map();
    this.customConfigTransformationClasses = options.customConfigTransformationClasses ?? new Map();
    this.customValidationStrategyClasses = options.customValidationStrategyClasses ?? new Map();
    this.customStateMigrationClasses = new Map([
      ...upstreamStateMigrationClasses,
      ...(options.customStateMigrationClasses ?? []),
    ]);
    this.customSchemaNormalizationClasses = options.customSchemaNormalizationClasses ?? new Map();
    this.customPaginationStrategyClasses = options.customPaginationStrategyClasses ?? new Map();
    this.customDecoderClasses = options.customDecoderClasses ?? new Map();
    this.customRetrieverClasses = new Map([
      [notionBlocksRetrieverClassName, NotionBlocksRetriever],
      ...(options.customRetrieverClasses ?? []),
    ]);
    this.customPartitionRouterClasses = options.customPartitionRouterClasses ?? new Map();
    this.customBackoffStrategyClasses = options.customBackoffStrategyClasses ?? new Map();
    this.customRequesterClasses = options.customRequesterClasses ?? new Map();
    this.customErrorHandlerClasses = options.customErrorHandlerClasses ?? new Map();
    this.onOAuthTokenUpdated = options.onOAuthTokenUpdated;
    this.client = options.client ?? new HttpClient();
    const parsed = typeof manifest === 'string' ? parseManifest(manifest) : manifest;
    this.root = { type: 'DeclarativeSource', ...asObject(parsed, 'Manifest') };
    if (this.root.type !== 'DeclarativeSource') {
      throw new ConfigurationError('Manifest type must be DeclarativeSource');
    }
    this.streamGroups = compileManifestStreamGroups(this.root);
    this.supportsFileTransfer = manifestContainsComponentType(this.root, 'FileUploader');
    this.specification = compileSpecification(this.root);
    const specDefinition = asObject(resolveReferences(this.root.spec ?? {}, this.root, [], true), 'Manifest spec');
    const configNormalizationRules = specDefinition.config_normalization_rules;
    this.configNormalizationRules = configNormalizationRules === undefined || configNormalizationRules === null
      ? undefined
      : asObject(
        propagateManifestComponentDefaults(
          configNormalizationRules,
          'DeclarativeSource.config_normalization_rules',
          {},
          false,
        ),
        'config_normalization_rules',
      );
    const check = asObject(resolveReferences(this.root.check ?? {}, this.root), 'DeclarativeSource.check');
    if (check.type !== undefined && check.type !== 'CheckStream' && check.type !== 'CheckDynamicStream') {
      throw new ConfigurationError(`Unsupported declarative check type ${String(check.type)}`);
    }
    this.checkDefinition = check;
    const rawStreams = this.root.streams;
    const rawDynamicStreams = this.root.dynamic_streams;
    if (rawStreams !== undefined && !Array.isArray(rawStreams)) {
      throw new ConfigurationError('DeclarativeSource streams must be an array');
    }
    if (rawDynamicStreams !== undefined && !Array.isArray(rawDynamicStreams)) {
      throw new ConfigurationError('DeclarativeSource dynamic_streams must be an array');
    }
    this.streamDefinitions = (Array.isArray(rawStreams) ? rawStreams : [])
      .map((stream) => {
        const definition = asObject(resolveReferences(stream, this.root), 'Stream');
        if (definition.type === undefined) definition.type = 'DeclarativeStream';
        return definition.type === 'ConditionalStreams'
          ? asObject(
            propagateManifestComponentDefaults(
              definition,
              'DeclarativeSource.streams',
              {},
              false,
            ),
            'ConditionalStreams',
          )
          : definition;
      });
    this.dynamicStreamDefinitions = (Array.isArray(rawDynamicStreams) ? rawDynamicStreams : [])
      .map((stream) => asObject(resolveReferences(stream, this.root), 'Dynamic stream'));
    this.dynamicStreamDefinitionNames = new Set(this.dynamicStreamDefinitions.map((definition, index) => (
      optionalString(definition.name, `Dynamic stream ${index} name`) || `dynamic_stream_${index}`
    )));
    if (this.streamDefinitions.length === 0 && this.dynamicStreamDefinitions.length === 0) {
      throw new ConfigurationError('DeclarativeSource must define streams or dynamic_streams');
    }
    this.checkStreamNames = stringArray(check.stream_names, 'check.stream_names', []);
    this.dynamicStreamCheckConfigs = compileDynamicStreamCheckConfigs(check.dynamic_streams_check_configs);
    if (check.config_overrides !== undefined
      && manifestContainsOAuthRefreshTokenUpdater(this.root, this.root)) {
      throw new ConfigurationError('check.config_overrides cannot be used with OAuth refresh_token_updater');
    }
  }

  spec(): ConnectorSpecification {
    return structuredClone(this.specification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    if (this.checkDefinition.type === 'CheckDynamicStream') {
      const streamCount = this.checkDefinition.stream_count as number;
      if (typeof streamCount !== 'number' || !Number.isSafeInteger(streamCount) || streamCount < 1) {
        throw new ConfigurationError('CheckDynamicStream stream_count must be a positive integer');
      }
      const useAvailability = this.checkDefinition.use_check_availability;
      if (useAvailability !== undefined && typeof useAvailability !== 'boolean') {
        throw new ConfigurationError('CheckDynamicStream use_check_availability must be a boolean');
      }
    }
    const configForCheck = this.configForCheck(this.normalizeConfig(config));
    const streams = await this.buildStreams(configForCheck, signal);
    if (this.checkDefinition.type === 'CheckDynamicStream') {
      if (streams.length === 0) {
        return { status: 'FAILED', message: 'The source does not define any streams' };
      }
      const streamCount = this.checkDefinition.stream_count as number;
      if (this.checkDefinition.use_check_availability === false) {
        return { status: 'SUCCEEDED' };
      }
      for (const stream of streams.slice(0, streamCount)) {
        const status = await new HttpApiSource({
          specification: this.specification,
          streams: [stream],
          client: this.client,
        }).check(configForCheck, signal);
        if (status.status === 'FAILED') return status;
      }
      return { status: 'SUCCEEDED' };
    }
    const candidateNames = this.checkStreamNames.length === 0
      ? streams.slice(0, 1).map((stream) => stream.name)
      : this.checkStreamNames;
    if (candidateNames.length > 0) {
      for (const name of candidateNames) {
        const matchingStreams = streams.filter((candidate) => candidate.name === name);
        if (matchingStreams.length === 0) {
          return { status: 'FAILED', message: `Check configuration stream ${name} is not available` };
        }
        for (const stream of matchingStreams) {
          const status = await this.delegate([stream]).check(configForCheck, signal);
          if (status.status === 'FAILED') return status;
        }
      }
    } else if (this.dynamicStreamCheckConfigs.length === 0) {
      return { status: 'FAILED', message: 'Check configuration does not name an available stream' };
    }

    for (const checkConfig of this.dynamicStreamCheckConfigs) {
      if (!this.dynamicStreamDefinitionNames.has(checkConfig.dynamicStreamName)) {
        return {
          status: 'FAILED',
          message: `Check configuration dynamic stream ${checkConfig.dynamicStreamName} is not defined`,
        };
      }
      const dynamicStreams = streams.filter((stream) => (
        this.dynamicStreamNameByStream.get(stream) === checkConfig.dynamicStreamName
      ));
      const selectedStreams = checkConfig.streamCount === undefined
        ? dynamicStreams
        : dynamicStreams.slice(0, checkConfig.streamCount);
      for (const stream of selectedStreams) {
        const status = await this.delegate([stream]).check(configForCheck, signal);
        if (status.status === 'FAILED') return status;
      }
    }
    return { status: 'SUCCEEDED' };
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    const normalizedConfig = this.normalizeConfig(config);
    const streams = await this.buildStreams(normalizedConfig, signal);
    return this.delegate(streams).discover(normalizedConfig, signal);
  }

  async read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): Promise<AsyncIterable<AirbyteMessage>> {
    const normalizedConfig = this.normalizeConfig(config);
    const concurrencyLevel = compileDeclarativeConcurrencyLevel(
      resolveReferences(this.root.concurrency_level, this.root),
      normalizedConfig,
    );
    const streams = await this.buildStreams(normalizedConfig, signal);
    return this.delegate(streams, concurrencyLevel).read(
      normalizedConfig,
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
  }

  private delegate(streams: HttpStream[], concurrencyLevel = 1): HttpApiSource {
    return new HttpApiSource({
      specification: this.specification,
      streams,
      client: this.client,
      concurrencyLevel,
      streamGroups: this.streamGroups,
    });
  }

  private async buildStreams(config: JsonObject, signal?: AbortSignal): Promise<HttpStream[]> {
    this.configureApiBudget(config);
    const cache = new Map<string, HttpStream>();
    const building = new Set<string>();
    const configuredDefinitions = this.streamDefinitions.flatMap((definition) => {
      if (definition.type !== 'ConditionalStreams') return [definition];
      const condition = requiredString(definition, 'condition', 'ConditionalStreams');
      if (!Array.isArray(definition.streams)) {
        throw new ConfigurationError('ConditionalStreams streams must be an array');
      }
      if (!evaluateCondition(condition, { config })) return [];
      return definition.streams.map((stream) => asObject(stream, 'ConditionalStreams stream'));
    }).map((definition) => structuredClone(definition));
    const dynamicSchemaOverrides = new Map<string, JsonObject>();
    const preparedDefinitions: ManifestObject[] = [];
    for (const definition of configuredDefinitions) {
      preparedDefinitions.push(await this.prepareStreamSchemaDefinition(
        definition,
        config,
        signal,
        dynamicSchemaOverrides,
      ));
    }
    const streams = preparedDefinitions.map((definition) => (
      this.buildStream(definition, config, cache, building, dynamicSchemaOverrides)
    ));
    const dynamicStreams = await this.buildDynamicStreams(
      config,
      cache,
      building,
      signal,
      preparedDefinitions,
      dynamicSchemaOverrides,
    );
    return [...streams, ...dynamicStreams];
  }

  private async prepareStreamSchemaDefinition(
    definition: ManifestObject,
    config: JsonObject,
    signal: AbortSignal | undefined,
    dynamicSchemaOverrides: Map<string, JsonObject>,
    cacheCurrentSchema = true,
  ): Promise<ManifestObject> {
    const prepared = structuredClone(definition) as ManifestObject;
    const visitedParents = new Set<string>();

    const visitRouter = async (rawRouter: unknown): Promise<void> => {
      if (Array.isArray(rawRouter)) {
        for (const router of rawRouter) await visitRouter(router);
        return;
      }
      const router = resolveManifestReference(rawRouter, this.root);
      if (!isObject(router)) return;
      if (router.type === 'SubstreamPartitionRouter' && Array.isArray(router.parent_stream_configs)) {
        for (const rawParentConfig of router.parent_stream_configs) {
          const parentConfig = resolveManifestReference(rawParentConfig, this.root);
          if (isObject(parentConfig)) await prepareParent(parentConfig.stream);
        }
        return;
      }
      if (router.type === 'UnionPartitionRouter' && Array.isArray(router.partition_routers)) {
        for (const branch of router.partition_routers) await visitRouter(branch);
        return;
      }
      if (router.type === 'GroupingPartitionRouter') {
        await visitRouter(router.underlying_partition_router);
      }
    };

    const processStreamDefinition = async (
      rawDefinition: unknown,
      inlineSchema: boolean,
    ): Promise<ManifestObject | undefined> => {
      const stream = resolveManifestReference(rawDefinition, this.root);
      if (!isObject(stream)) return undefined;
      if (stream.type === 'StateDelegatingStream') {
        const preparedDelegatingStream = structuredClone(stream) as ManifestObject;
        const rawParameters = asJsonObject(
          preparedDelegatingStream.$parameters ?? preparedDelegatingStream.parameters ?? {},
          'StateDelegatingStream parameters',
        );
        const parameters = asJsonObject(
          renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
          'StateDelegatingStream parameters',
        );
        const prepareBranch = async (field: 'full_refresh_stream' | 'incremental_stream') => {
          const branch = asObject(
            propagateManifestComponentDefaults(
              resolveReferences(preparedDelegatingStream[field], this.root),
              `StateDelegatingStream.${field}`,
              parameters,
              true,
            ),
            `StateDelegatingStream ${field}`,
          );
          if (branch.type === undefined) branch.type = 'DeclarativeStream';
          assertType(branch, 'DeclarativeStream', `StateDelegatingStream ${field}`);
          return (await processStreamDefinition(branch, true)) ?? branch;
        };
        const fullRefresh = await prepareBranch('full_refresh_stream');
        const incremental = await prepareBranch('incremental_stream');
        if (inlineSchema) {
          preparedDelegatingStream.full_refresh_stream = fullRefresh;
          preparedDelegatingStream.incremental_stream = incremental;
        }
        return preparedDelegatingStream;
      }
      if (stream.type !== 'DeclarativeStream') return stream;
      const preparedStream = structuredClone(stream) as ManifestObject;
      const streamName = declarativeStreamName(preparedStream, config);
      preparedStream.name = streamName;
      const namespace = optionalString(preparedStream.namespace, `${streamName} namespace`);
      const streamKey = JSON.stringify([streamName, namespace ?? null]);
      if (!inlineSchema && visitedParents.has(streamKey)) return;
      visitedParents.add(streamKey);

      const retriever = resolveManifestReference(preparedStream.retriever, this.root);
      if (isObject(retriever)) {
        await visitRouter(retriever.partition_router);
      }

      const rawLoader = preparedStream.schema_loader;
      if (rawLoader === undefined || rawLoader === null) return preparedStream;
      const resolvedLoader = resolveReferences(rawLoader, this.root);
      const loaders = Array.isArray(resolvedLoader) ? resolvedLoader : [resolvedLoader];
      let changed = false;
      for (const [index, rawSchemaLoader] of loaders.entries()) {
        const loader = asObject(rawSchemaLoader, `${streamName} schema_loader[${index}]`);
        if (loader.type !== 'DynamicSchemaLoader') continue;
        const overrideKey = dynamicSchemaOverrideKey(streamName, namespace, index);
        let schema = inlineSchema && !cacheCurrentSchema
          ? undefined
          : dynamicSchemaOverrides.get(overrideKey);
        if (schema === undefined) {
          schema = await this.resolveDynamicSchemaLoader(loader, config, signal, streamName, dynamicSchemaOverrides);
        }
        if (inlineSchema) {
          loaders[index] = { type: 'InlineSchemaLoader', schema };
          changed = true;
          if (cacheCurrentSchema) dynamicSchemaOverrides.set(overrideKey, schema);
        } else {
          dynamicSchemaOverrides.set(overrideKey, schema);
        }
      }
      if (inlineSchema && changed) {
        preparedStream.schema_loader = Array.isArray(resolvedLoader) ? loaders : loaders[0];
      }
      return preparedStream;
    };

    const prepareParent = async (parentDefinition: unknown): Promise<void> => {
      await processStreamDefinition(parentDefinition, false);
    };

    return (await processStreamDefinition(prepared, true)) ?? prepared;
  }

  private async resolveDynamicSchemaLoader(
    loader: ManifestObject,
    config: JsonObject,
    signal: AbortSignal | undefined,
    streamName: string,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): Promise<JsonObject> {
    assertType(loader, 'DynamicSchemaLoader', `${streamName} schema_loader`);
    const rawParameters = asJsonObject(
      loader.$parameters ?? loader.parameters ?? {},
      `${streamName} DynamicSchemaLoader parameters`,
    );
    const parameters = asJsonObject(
      renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
      `${streamName} DynamicSchemaLoader parameters`,
    );
    const rawRetriever = inheritManifestParameters(
      resolveReferences(loader.retriever, this.root),
      parameters,
    );
    const retriever = asObject(rawRetriever, `${streamName} DynamicSchemaLoader retriever`);
    const retrieverType = optionalString(retriever.type, `${streamName} DynamicSchemaLoader retriever.type`)
      ?? 'SimpleRetriever';
    let retrievedRecord: JsonObject | undefined;

    if (retrieverType === 'CustomRetriever'
      && this.customRetrieverClasses.get(String(retriever.class_name)) !== NotionBlocksRetriever) {
      const className = requiredString(retriever, 'class_name', `${streamName} CustomRetriever`);
      const CustomRetriever = this.customRetrieverClasses.get(className);
      if (CustomRetriever === undefined) {
        throw new ConfigurationError(`Custom retriever class ${className} is not loaded`);
      }
      const retrieverParameters = asJsonObject(
        renderValue(retriever.$parameters ?? retriever.parameters ?? {}, { config }),
        `${streamName} CustomRetriever parameters`,
      );
      const customRetriever = new CustomRetriever({
        parameters: retrieverParameters,
        configuration: config,
        streamName,
        baseDirectory: this.baseDirectory,
        client: this.client,
      });
      if (typeof customRetriever.readRecords !== 'function') {
        throw new ConfigurationError(`Custom retriever class ${className} must implement readRecords`);
      }
      for await (const record of iterateDeclarativeIterable<unknown>(
        customRetriever.readRecords({
          configuration: config,
          streamName,
          streamSlice: {},
          recordsSchema: { type: 'object', additionalProperties: true },
          ...(signal === undefined ? {} : { signal }),
        }),
        `${streamName} DynamicSchemaLoader CustomRetriever result`,
      )) {
        retrievedRecord = asJsonObject(record, `${streamName} DynamicSchemaLoader record`);
        break;
      }
    } else {
      if (retrieverType !== 'SimpleRetriever' && retrieverType !== 'AsyncRetriever'
        && !(retrieverType === 'CustomRetriever'
          && this.customRetrieverClasses.get(String(retriever.class_name)) === NotionBlocksRetriever)) {
        throw new ConfigurationError(
          `${streamName} DynamicSchemaLoader retriever type ${retrieverType} is not supported`,
        );
      }
      const nestedName = `${streamName}__dynamic_schema_${this.dynamicSchemaRetrieverCount++}`;
      const nestedStream = this.buildStream({
        type: 'DeclarativeStream',
        name: nestedName,
        json_schema: { type: 'object', additionalProperties: true },
        retriever,
      }, config, new Map(), new Set(), dynamicSchemaOverrides);
      for await (const result of nestedStream.readRecords(this.client, config, {}, undefined, signal)) {
        if (result.record === undefined) continue;
        retrievedRecord = result.record;
        break;
      }
    }

    return buildDynamicJsonSchema(
      loader,
      retrievedRecord,
      config,
      streamName,
      this.root,
      this.customRecordFilterClasses,
      this.customTransformationClasses,
      this.baseDirectory,
    );
  }

  private configForCheck(config: JsonObject): JsonObject {
    const overridesValue = this.checkDefinition.config_overrides;
    if (overridesValue === undefined) return config;
    const overrides = asJsonObject(overridesValue, 'check.config_overrides');
    for (const key of Object.keys(overrides)) {
      if (key.startsWith('__airbyte')) {
        throw new ConfigurationError(`check.config_overrides cannot set reserved key ${key}`);
      }
      if (!schemaDeclaresProperty(
        this.specification.connectionSpecification,
        key,
        this.specification.connectionSpecification,
      )) {
        throw new ConfigurationError(`check.config_overrides key ${key} is not declared in the connector specification`);
      }
    }
    const result = { ...config, ...structuredClone(overrides) };
    validateConfiguration(this.specification, result);
    return result;
  }

  private normalizeConfig(config: JsonObject): JsonObject {
    const normalized = structuredClone(config);
    const rules = this.configNormalizationRules;
    if (rules === undefined) return normalized;
    assertType(rules, 'ConfigNormalizationRules', 'config_normalization_rules');

    const rawMigrations = rules.config_migrations ?? [];
    if (!Array.isArray(rawMigrations)) {
      throw new ConfigurationError('config_normalization_rules.config_migrations must be an array');
    }
    for (const [index, rawMigration] of rawMigrations.entries()) {
      const migration = asObject(rawMigration, `config_migrations[${index}]`);
      assertType(migration, 'ConfigMigration', `config_migrations[${index}]`);
      if (!Array.isArray(migration.transformations)) {
        throw new ConfigurationError(`config_migrations[${index}] transformations must be an array`);
      }
      applyConfigTransformations(
        migration.transformations,
        normalized,
        this.customConfigTransformationClasses,
        this.baseDirectory,
        `config_migrations[${index}]`,
      );
    }
    applyConfigTransformations(
      rules.transformations,
      normalized,
      this.customConfigTransformationClasses,
      this.baseDirectory,
      'config_normalization_rules.transformations',
    );
    applyConfigValidations(
      rules.validations,
      normalized,
      this.customValidationStrategyClasses,
      this.baseDirectory,
    );
    return normalized;
  }

  private async buildDynamicStreams(
    config: JsonObject,
    cache: Map<string, HttpStream>,
    building: Set<string>,
    signal?: AbortSignal,
    staticStreamDefinitions: ManifestObject[] = this.streamDefinitions,
    dynamicSchemaOverrides: Map<string, JsonObject> = new Map(),
  ): Promise<HttpStream[]> {
    const result: HttpStream[] = [];
    const seenNames = new Set(staticStreamDefinitions.flatMap((definition) => (
      typeof definition.name === 'string'
        ? [JSON.stringify([definition.name, typeof definition.namespace === 'string' ? definition.namespace : null])]
        : []
    )));

    for (const [definitionIndex, dynamicDefinition] of this.dynamicStreamDefinitions.entries()) {
      assertType(dynamicDefinition, 'DynamicDeclarativeStream', `Dynamic stream ${definitionIndex}`);
      const dynamicName = optionalString(dynamicDefinition.name, `Dynamic stream ${definitionIndex} name`)
        || `dynamic_stream_${definitionIndex}`;
      const rawParentParameters = asJsonObject(
        dynamicDefinition.$parameters ?? dynamicDefinition.parameters ?? {},
        `${dynamicName} parameters`,
      );
      const parentParameters = asJsonObject(
        renderValue(rawParentParameters, { config, ...rawParentParameters, parameters: rawParentParameters }),
        `${dynamicName} parameters`,
      );
      const useParentParameters = dynamicDefinition.use_parent_parameters === undefined
        ? true
        : dynamicDefinition.use_parent_parameters;
      if (typeof useParentParameters !== 'boolean') {
        throw new ConfigurationError(`${dynamicName} use_parent_parameters must be a boolean`);
      }
      const resolver = asObject(
        propagateManifestComponentDefaults(
          resolveReferences(dynamicDefinition.components_resolver, this.root),
          'DynamicDeclarativeStream.components_resolver',
          parentParameters,
          useParentParameters,
        ),
        `${dynamicName} components_resolver`,
      );
      const resolverType = optionalString(resolver.type, `${dynamicName} components_resolver.type`);
      if (resolverType !== 'ConfigComponentsResolver'
        && resolverType !== 'ParametrizedComponentsResolver'
        && resolverType !== 'HttpComponentsResolver') {
        throw new ConfigurationError(`${dynamicName} components_resolver type ${String(resolverType)} is not supported`);
      }
      const template = asObject(
        resolveReferences(dynamicDefinition.stream_template, this.root),
        `${dynamicName} stream_template`,
      );
      const mappings = resolver.components_mapping;
      if (!Array.isArray(mappings)) {
        throw new ConfigurationError(`${dynamicName} components_mapping must be an array`);
      }
      const componentValues = await this.resolveDynamicComponentValues(
        resolver,
        resolverType,
        config,
        signal,
        dynamicName,
        dynamicSchemaOverrides,
      );
      for (const componentValue of componentValues) {
        signal?.throwIfAborted();
        const resolvedTemplate = structuredClone(template) as ManifestObject;
        for (const rawMapping of mappings) {
          this.applyDynamicComponentMapping(
            resolvedTemplate,
            rawMapping,
            componentValue,
            template,
            config,
            dynamicName,
            resolverType,
          );
        }
        const preparedTemplate = asObject(
          propagateManifestComponentDefaults(
            resolvedTemplate,
            'DynamicDeclarativeStream.stream_template',
            parentParameters,
            useParentParameters,
          ),
          `${dynamicName} resolved stream_template`,
        );
        const streamType = preparedTemplate.type ?? 'DeclarativeStream';
        let stream: HttpStream;
        if (streamType === 'StateDelegatingStream') {
          const streamName = requiredStreamName(preparedTemplate.name, `${dynamicName} resolved stream.name`);
          const namespace = optionalString(preparedTemplate.namespace, `${dynamicName} resolved stream namespace`);
          const fullRefreshDefinition = asObject(
            preparedTemplate.full_refresh_stream,
            `${dynamicName} StateDelegatingStream full_refresh_stream`,
          );
          const incrementalDefinition = asObject(
            preparedTemplate.incremental_stream,
            `${dynamicName} StateDelegatingStream incremental_stream`,
          );
          if (fullRefreshDefinition.type === undefined) fullRefreshDefinition.type = 'DeclarativeStream';
          if (incrementalDefinition.type === undefined) incrementalDefinition.type = 'DeclarativeStream';
          assertType(fullRefreshDefinition, 'DeclarativeStream', `${dynamicName} full_refresh_stream`);
          assertType(incrementalDefinition, 'DeclarativeStream', `${dynamicName} incremental_stream`);
          const preparedFullRefreshDefinition = await this.prepareStreamSchemaDefinition(
            fullRefreshDefinition,
            config,
            signal,
            dynamicSchemaOverrides,
            false,
          );
          const preparedIncrementalDefinition = await this.prepareStreamSchemaDefinition(
            incrementalDefinition,
            config,
            signal,
            dynamicSchemaOverrides,
            false,
          );
          if (requiredStreamName(fullRefreshDefinition.name, `${dynamicName} full_refresh_stream.name`) !== streamName
            || requiredStreamName(incrementalDefinition.name, `${dynamicName} incremental_stream.name`) !== streamName) {
            throw new ConfigurationError(`${dynamicName} StateDelegatingStream branch names must match ${streamName}`);
          }
          const fullRefreshStream = this.buildStream(
            preparedFullRefreshDefinition,
            config,
            new Map(),
            new Set(),
            dynamicSchemaOverrides,
          );
          const incrementalStream = this.buildStream(
            preparedIncrementalDefinition,
            config,
            new Map(),
            new Set(),
            dynamicSchemaOverrides,
          );
          const retentionPredicate = this.stateDelegatingRetentionPredicate(
            preparedTemplate,
            fullRefreshDefinition,
            incrementalDefinition,
            parentParameters,
            config,
            dynamicName,
          );
          stream = new StateDelegatingHttpStream(fullRefreshStream, incrementalStream, retentionPredicate);
          if ((stream.namespace ?? null) !== (namespace ?? null)) {
            throw new ConfigurationError(`${dynamicName} StateDelegatingStream branch namespaces must match`);
          }
        } else {
          preparedTemplate.type = streamType;
          assertType(preparedTemplate, 'DeclarativeStream', `${dynamicName} resolved stream`);
          const preparedStreamTemplate = await this.prepareStreamSchemaDefinition(
            preparedTemplate,
            config,
            signal,
            dynamicSchemaOverrides,
          );
          stream = this.buildStream(preparedStreamTemplate, config, cache, building, dynamicSchemaOverrides);
        }
        const streamName = requiredStreamName(preparedTemplate.name, `${dynamicName} resolved stream.name`);
        const namespace = optionalString(preparedTemplate.namespace, `${dynamicName} resolved stream namespace`);
        const streamKey = JSON.stringify([streamName, namespace ?? null]);
        if (seenNames.has(streamKey)) {
          throw new ConfigurationError(`${dynamicName} generated a duplicate stream name ${streamName}`);
        }
        seenNames.add(streamKey);
        if (typeof dynamicDefinition.name === 'string' && dynamicDefinition.name.length > 0) {
          preparedTemplate.dynamic_stream_name = dynamicDefinition.name;
        }
        this.dynamicStreamNameByStream.set(stream, dynamicName);
        result.push(stream);
      }
    }
    return result;
  }

  private stateDelegatingRetentionPredicate(
    definition: ManifestObject,
    fullRefreshDefinition: ManifestObject,
    incrementalDefinition: ManifestObject,
    parameters: JsonObject,
    config: JsonObject,
    streamName: string,
  ): (state: JsonObject) => boolean {
    const rawRetention = definition.api_retention_period;
    if (rawRetention === undefined || rawRetention === null || rawRetention === '') {
      return (state) => Object.keys(state).length === 0;
    }
    const retention = requiredRenderedString(
      rawRetention,
      { ...parameters, parameters, config },
      `${streamName} api_retention_period`,
    );
    const duration = parseIsoDuration(retention, `${streamName} api_retention_period`);
    const cursors = [
      compileCursor(fullRefreshDefinition.incremental_sync, config, `${streamName} full_refresh_stream`),
      compileCursor(incrementalDefinition.incremental_sync, config, `${streamName} incremental_stream`),
    ];
    for (const cursor of cursors) {
      if (cursor !== undefined && cursor.type !== 'DatetimeBasedCursor') {
        throw new ConfigurationError(`${streamName} api_retention_period requires datetime-based cursors`);
      }
    }
    const datetimeCursors = cursors.filter((cursor): cursor is CursorDefinition => (
      cursor !== undefined && cursor.type === 'DatetimeBasedCursor' && cursor.cursorField !== undefined
    ));
    if (datetimeCursors.length === 0) {
      throw new ConfigurationError(`${streamName} api_retention_period requires a datetime cursor_field`);
    }
    return (state) => {
      if (Object.keys(state).length === 0) return true;
      const cutoff = addIsoDuration(Date.now(), duration, -1);
      const stateCursors = [
        state,
        ...(isObject(state.state) ? [state.state] : []),
        ...(Array.isArray(state.states)
          ? state.states.flatMap((entry) => isObject(entry) && isObject(entry.cursor) ? [entry.cursor] : [])
          : []),
      ];
      for (const cursor of datetimeCursors) {
        const cursorField = cursor.cursorField;
        if (cursorField === undefined) continue;
        const values = stateCursors
          .map((cursorState) => readPath(cursorState, cursorField))
          .filter((value) => value !== undefined && value !== null);
        if (values.length === 0) continue;
        let parsedCursor = false;
        for (const value of values) {
          try {
            const timestamp = parseDatetimeValue(value, cursor, `${streamName} saved cursor`);
            parsedCursor = true;
            if (timestamp < cutoff) return true;
          } catch {
            continue;
          }
        }
        if (parsedCursor) return false;
      }
      return true;
    };
  }

  private async resolveDynamicComponentValues(
    resolver: ManifestObject,
    resolverType: string,
    config: JsonObject,
    signal: AbortSignal | undefined,
    dynamicName: string,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): Promise<DynamicComponentValue[]> {
    if (resolverType === 'ParametrizedComponentsResolver') {
      const streamParameters = asObject(resolver.stream_parameters, `${dynamicName} stream_parameters`);
      assertType(streamParameters, 'StreamParametersDefinition', `${dynamicName} stream_parameters`);
      if (!Array.isArray(streamParameters.list_of_parameters_for_stream)) {
        throw new ConfigurationError(`${dynamicName} list_of_parameters_for_stream must be an array`);
      }
      return streamParameters.list_of_parameters_for_stream.map((value, index) => ({
        componentsValues: asJsonObject(value, `${dynamicName} stream parameters[${index}]`),
        streamSlice: {},
      }));
    }

    if (resolverType === 'ConfigComponentsResolver') {
      const rawStreamConfigs = resolver.stream_config;
      const streamConfigs = Array.isArray(rawStreamConfigs) ? rawStreamConfigs : [rawStreamConfigs];
      if (streamConfigs.length === 0) throw new ConfigurationError(`${dynamicName} stream_config must not be empty`);
      let combinations: JsonObject[] = [{}];
      for (const [streamConfigIndex, rawStreamConfig] of streamConfigs.entries()) {
        const streamConfig = asObject(rawStreamConfig, `${dynamicName} stream_config[${streamConfigIndex}]`);
        assertType(streamConfig, 'StreamConfig', `${dynamicName} stream_config[${streamConfigIndex}]`);
        const resolverParameters = asJsonObject(
          resolver.$parameters ?? resolver.parameters ?? {},
          `${dynamicName} resolver parameters`,
        );
        const rawStreamParameters = asJsonObject(
          streamConfig.$parameters ?? streamConfig.parameters ?? {},
          `${dynamicName} StreamConfig parameters`,
        );
        const parameters = asJsonObject(
          renderValue(rawStreamParameters, {
            config,
            ...resolverParameters,
            parameters: resolverParameters,
            ...rawStreamParameters,
          }),
          `${dynamicName} StreamConfig parameters`,
        );
        const configPath = stringArray(
          renderValue(streamConfig.configs_pointer, { ...parameters, parameters, config }),
          `${dynamicName} StreamConfig configs_pointer`,
        );
        const configured = readPath(config, configPath);
        const values = configured === undefined
          ? []
          : Array.isArray(configured) ? [...configured] : [configured];
        const defaults = streamConfig.default_values === undefined || streamConfig.default_values === null
          ? []
          : Array.isArray(streamConfig.default_values)
            ? streamConfig.default_values
            : (() => { throw new ConfigurationError(`${dynamicName} StreamConfig default_values must be an array`); })();
        const candidates = [...values, ...defaults];
        combinations = combinations.flatMap((combination) => candidates.map((value, valueIndex) => (
          mergeDynamicConfigValues(combination, value, streamConfigIndex, valueIndex)
        )));
      }
      return combinations.map((componentsValues) => ({ componentsValues, streamSlice: {} }));
    }

    return this.readDynamicHttpComponents(resolver, config, signal, dynamicName, dynamicSchemaOverrides);
  }

  private async readDynamicHttpComponents(
    resolver: ManifestObject,
    config: JsonObject,
    signal: AbortSignal | undefined,
    dynamicName: string,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): Promise<DynamicComponentValue[]> {
    const rawRetriever = resolveReferences(resolver.retriever, this.root);
    const retriever = asObject(
      propagateManifestComponentDefaults(
        rawRetriever,
        'HttpComponentsResolver.retriever',
        asJsonObject(resolver.$parameters ?? resolver.parameters ?? {}, `${dynamicName} resolver parameters`),
        false,
      ),
      `${dynamicName} resolver retriever`,
    );
    const retrieverType = optionalString(retriever.type, `${dynamicName} resolver retriever.type`) ?? 'SimpleRetriever';
    if (retrieverType === 'CustomRetriever') {
      const className = requiredString(retriever, 'class_name', `${dynamicName} CustomRetriever`);
      const CustomRetriever = this.customRetrieverClasses.get(className);
      if (CustomRetriever === undefined) {
        throw new ConfigurationError(`Custom retriever class ${className} is not loaded`);
      }
      const rawParameters = asJsonObject(
        retriever.$parameters ?? retriever.parameters ?? {},
        `${dynamicName} CustomRetriever parameters`,
      );
      const parameters = asJsonObject(
        renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
        `${dynamicName} CustomRetriever parameters`,
      );
      const customRetriever = new CustomRetriever({
        parameters,
        configuration: config,
        streamName: dynamicName,
        baseDirectory: this.baseDirectory,
        client: this.client,
      });
      if (typeof customRetriever.readRecords !== 'function') {
        throw new ConfigurationError(`Custom retriever class ${className} must implement readRecords`);
      }
      const values: DynamicComponentValue[] = [];
      for await (const record of iterateDeclarativeIterable<unknown>(
        customRetriever.readRecords({
          configuration: config,
          streamName: dynamicName,
          streamSlice: {},
          recordsSchema: { type: 'object', additionalProperties: true },
          ...(signal === undefined ? {} : { signal }),
        }),
        `${dynamicName} CustomRetriever result`,
      )) {
        values.push({
          componentsValues: asJsonObject(record, `${dynamicName} CustomRetriever record`),
          streamSlice: {},
        });
      }
      return values;
    }
    if (retrieverType !== 'SimpleRetriever' && retrieverType !== 'AsyncRetriever') {
      throw new ConfigurationError(`${dynamicName} resolver retriever type ${retrieverType} is not supported`);
    }
    if (isObject(retriever.requester) && retriever.requester.use_cache === undefined) {
      retriever.requester.use_cache = true;
    }
    const nestedName = `__dynamic_components_${this.dynamicRetrieverCount++}`;
    const nestedDefinition: ManifestObject = {
      type: 'DeclarativeStream',
      name: nestedName,
      json_schema: { type: 'object', additionalProperties: true },
      retriever,
    };
    const nestedStream = this.buildStream(nestedDefinition, config, new Map(), new Set(), dynamicSchemaOverrides);
    const values: DynamicComponentValue[] = [];
    for await (const result of nestedStream.readRecords(this.client, config, {}, undefined, signal)) {
      if (result.record === undefined) continue;
      values.push({
        componentsValues: result.record,
        streamSlice: structuredClone(result.streamSlice ?? result.streamPartition ?? {}),
      });
    }
    return values;
  }

  private applyDynamicComponentMapping(
    template: ManifestObject,
    rawMapping: unknown,
    componentValue: DynamicComponentValue,
    streamTemplate: ManifestObject,
    config: JsonObject,
    dynamicName: string,
    resolverType: string,
  ): void {
    const mapping = asObject(rawMapping, `${dynamicName} ComponentMappingDefinition`);
    assertType(mapping, 'ComponentMappingDefinition', `${dynamicName} ComponentMappingDefinition`);
    if (mapping.condition !== undefined && mapping.condition !== null && resolverType !== 'ConfigComponentsResolver') {
      throw new ConfigurationError(`${dynamicName} ComponentMappingDefinition condition requires ConfigComponentsResolver`);
    }
    const rawParameters = asJsonObject(
      mapping.$parameters ?? mapping.parameters ?? {},
      `${dynamicName} component mapping parameters`,
    );
    const parameters = asJsonObject(
      renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
      `${dynamicName} ComponentMappingDefinition parameters`,
    );
    const scope = {
      ...parameters,
      parameters,
      config,
      components_values: componentValue.componentsValues,
      components_value: componentValue.componentsValues,
      stream_slice: componentValue.streamSlice,
      stream_template_config: streamTemplate,
    };
    if (mapping.condition !== undefined && mapping.condition !== null
      && !evaluateCondition(mapping.condition, scope)) return;
    const path = stringArray(
      renderValue(mapping.field_path, scope),
      `${dynamicName} ComponentMappingDefinition field_path`,
    );
    if (path.length === 0) throw new ConfigurationError(`${dynamicName} ComponentMappingDefinition field_path must not be empty`);
    const renderedValue = renderValue(mapping.value, scope);
    const streamNamePath = path.length === 1 && path[0] === 'name'
      || template.type === 'StateDelegatingStream' && path.length === 2
        && (path[0] === 'full_refresh_stream' || path[0] === 'incremental_stream') && path[1] === 'name';
    const value = dynamicComponentMappingValue(
      renderedValue,
      optionalString(mapping.value_type, `${dynamicName} ComponentMappingDefinition value_type`),
      dynamicName,
      resolverType !== 'HttpComponentsResolver' && !streamNamePath,
    );
    const createOrUpdate = mapping.create_or_update ?? false;
    if (typeof createOrUpdate !== 'boolean') {
      throw new ConfigurationError(`${dynamicName} ComponentMappingDefinition create_or_update must be a boolean`);
    }
    setDynamicManifestPath(template, path, value, createOrUpdate);
  }

  private buildStream(
    definition: ManifestObject,
    config: JsonObject,
    cache: Map<string, HttpStream>,
    building: Set<string>,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): HttpStream {
    if (definition.type === 'StateDelegatingStream') {
      const stream = this.compileStateDelegatingStream(definition, config, dynamicSchemaOverrides);
      const key = declarativeStreamDefinitionKey(stream.name, stream.namespace, definition);
      const cached = cache.get(key);
      if (cached !== undefined) return cached;
      cache.set(key, stream);
      return stream;
    }
    const rawParameters = asJsonObject(
      definition.$parameters ?? definition.parameters ?? {},
      'DeclarativeStream parameters',
    );
    const parameters = rawParameters;
    const preparedDefinition = asObject(
      propagateManifestComponentDefaults(definition, 'DeclarativeSource.streams', parameters, true),
      'DeclarativeStream',
    );
    const name = declarativeStreamName(preparedDefinition, config);
    preparedDefinition.name = name;
    const namespace = optionalString(preparedDefinition.namespace, 'namespace');
    const key = declarativeStreamDefinitionKey(name, namespace, preparedDefinition);
    const cached = cache.get(key);
    if (cached !== undefined) return cached;
    if (building.has(key)) throw new ConfigurationError(`Circular parent stream dependency for ${name}`);
    building.add(key);
    try {
      const stream = this.compileStream(preparedDefinition, config, cache, building, dynamicSchemaOverrides);
      cache.set(key, stream);
      return stream;
    } finally {
      building.delete(key);
    }
  }

  private compileStateDelegatingStream(
    definition: ManifestObject,
    config: JsonObject,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): StateDelegatingHttpStream {
    const rawParameters = asJsonObject(
      definition.$parameters ?? definition.parameters ?? {},
      'StateDelegatingStream parameters',
    );
    const parameters = asJsonObject(
      renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
      'StateDelegatingStream parameters',
    );
    const fullRefreshDefinition = asObject(
      propagateManifestComponentDefaults(
        resolveReferences(definition.full_refresh_stream, this.root),
        'StateDelegatingStream.full_refresh_stream',
        parameters,
        true,
      ),
      'StateDelegatingStream full_refresh_stream',
    );
    const incrementalDefinition = asObject(
      propagateManifestComponentDefaults(
        resolveReferences(definition.incremental_stream, this.root),
        'StateDelegatingStream.incremental_stream',
        parameters,
        true,
      ),
      'StateDelegatingStream incremental_stream',
    );
    if (fullRefreshDefinition.type === undefined) fullRefreshDefinition.type = 'DeclarativeStream';
    if (incrementalDefinition.type === undefined) incrementalDefinition.type = 'DeclarativeStream';
    assertType(fullRefreshDefinition, 'DeclarativeStream', 'StateDelegatingStream full_refresh_stream');
    assertType(incrementalDefinition, 'DeclarativeStream', 'StateDelegatingStream incremental_stream');

    const streamName = optionalString(definition.name, 'StateDelegatingStream name')
      ?? optionalString(parameters.name, 'StateDelegatingStream parameter name')
      ?? requiredStreamName(incrementalDefinition.name, 'StateDelegatingStream incremental_stream.name');
    if (requiredStreamName(fullRefreshDefinition.name, 'StateDelegatingStream full_refresh_stream.name') !== streamName
      || requiredStreamName(incrementalDefinition.name, 'StateDelegatingStream incremental_stream.name') !== streamName) {
      throw new ConfigurationError(`StateDelegatingStream branch names must match ${streamName}`);
    }
    const namespace = optionalString(definition.namespace, `${streamName} namespace`);
    for (const branch of [fullRefreshDefinition, incrementalDefinition]) {
      if (namespace !== undefined
        && (optionalString(branch.namespace, `${streamName} branch namespace`) ?? null) !== namespace) {
        throw new ConfigurationError(`StateDelegatingStream branch namespaces must match ${streamName}`);
      }
    }

    const fullRefreshStream = this.buildStream(
      fullRefreshDefinition,
      config,
      new Map(),
      new Set(),
      dynamicSchemaOverrides,
    );
    const incrementalStream = this.buildStream(
      incrementalDefinition,
      config,
      new Map(),
      new Set(),
      dynamicSchemaOverrides,
    );
    const retentionPredicate = this.stateDelegatingRetentionPredicate(
      definition,
      fullRefreshDefinition,
      incrementalDefinition,
      parameters,
      config,
      streamName,
    );
    return new StateDelegatingHttpStream(fullRefreshStream, incrementalStream, retentionPredicate);
  }

  private compileStream(
    definition: ManifestObject,
    config: JsonObject,
    cache: Map<string, HttpStream>,
    building: Set<string>,
    dynamicSchemaOverrides: Map<string, JsonObject>,
  ): HttpStream {
    const name = requiredStreamName(definition.name, 'DeclarativeStream.name');
    assertType(definition, 'DeclarativeStream', `Stream ${name}`);
    const namespace = optionalString(definition.namespace, 'namespace');
    const declaredRetriever = asObject(resolveReferences(definition.retriever, this.root), `${name} retriever`);
    const isNotionBlocksRetriever = declaredRetriever.type === 'CustomRetriever'
      && typeof declaredRetriever.class_name === 'string'
      && this.customRetrieverClasses.get(declaredRetriever.class_name) === NotionBlocksRetriever;
    const retriever = isNotionBlocksRetriever ? { ...declaredRetriever, type: 'SimpleRetriever' } : declaredRetriever;
    const retrieverType = optionalString(retriever.type, `${name} retriever type`) ?? 'SimpleRetriever';
    if (retrieverType !== 'SimpleRetriever'
      && retrieverType !== 'AsyncRetriever'
      && retrieverType !== 'CustomRetriever') {
      throw new ConfigurationError(`${name} retriever type ${retrieverType} is not supported`);
    }
    const asyncRetriever = retrieverType === 'AsyncRetriever' ? retriever : undefined;
    const customRetrieverDefinition = retrieverType === 'CustomRetriever' ? retriever : undefined;
    if (asyncRetriever === undefined && customRetrieverDefinition === undefined) {
      assertType(retriever, 'SimpleRetriever', `${name} retriever`);
    }
    if (customRetrieverDefinition !== undefined) {
      assertType(customRetrieverDefinition, 'CustomRetriever', `${name} retriever`);
      const unsupportedFields = [
        'requester',
        'paginator',
        'decoder',
        'page_size_reduction',
        'pagination_reset',
        'request_window_splitting',
      ].filter((field) => customRetrieverDefinition[field] !== undefined);
      if (unsupportedFields.length > 0) {
        throw new ConfigurationError(
          `${name} CustomRetriever handles retrieval directly and cannot define ${unsupportedFields.join(', ')}`,
        );
      }
    }
    const customRetrieverClassName = customRetrieverDefinition === undefined
      ? undefined
      : requiredString(customRetrieverDefinition, 'class_name', `${name} CustomRetriever`);
    const CustomRetriever = customRetrieverClassName === undefined
      ? undefined
      : this.customRetrieverClasses.get(customRetrieverClassName);
    if (customRetrieverClassName !== undefined && CustomRetriever === undefined) {
      throw new ConfigurationError(`Custom retriever class ${customRetrieverClassName} is not loaded`);
    }
    const customRetrieverParameters = customRetrieverDefinition === undefined
      ? undefined
      : asJsonObject(
        renderValue(
          customRetrieverDefinition.$parameters ?? customRetrieverDefinition.parameters ?? {},
          { config },
        ),
        `${name} CustomRetriever parameters`,
      );
    const createCustomRetriever = CustomRetriever === undefined || customRetrieverParameters === undefined
      ? undefined
      : (configuration: JsonObject) => new CustomRetriever({
        parameters: structuredClone(customRetrieverParameters),
        configuration,
        streamName: name,
        baseDirectory: this.baseDirectory,
        client: this.client,
      });
    const streamCustomRetriever = createCustomRetriever?.(config);
    const rawRequester = customRetrieverDefinition === undefined
      ? asObject(
        resolveReferences(asyncRetriever?.download_requester ?? retriever.requester, this.root),
        `${name} requester`,
      )
      : { type: 'HttpRequester', url: 'https://custom-retriever.invalid/' };
    assertRequesterType(rawRequester, `${name} requester`);
    const plainTextRequestBody = isPlainTextRequesterBody(rawRequester);
    const requesterWithDownloadLimit = asyncRetriever !== undefined
      && rawRequester.max_response_size_bytes === undefined
      ? { ...rawRequester, max_response_size_bytes: null }
      : rawRequester;
    const requester = normalizeHttpRequesterBody(requesterWithDownloadLimit, `${name} requester`);
    const requesterTransportOptions = compileHttpRequesterTransportOptions(
      requester,
      config,
      `${name} requester`,
    );
    const customRequester = compileCustomRequester(
      requester,
      config,
      name,
      this.customRequesterClasses,
      this.baseDirectory,
      this.client,
    );
    const getCustomRequesterRequest = compileCustomRequesterRequestLoader(customRequester, config, name);
    if (requester.request_body_json !== undefined && requester.request_body_data !== undefined) {
      throw new ConfigurationError(`${name} requester cannot define both request_body_json and request_body_data`);
    }
    if (typeof customRequester?.getRequestBodyData === 'function' && requester.request_body_json !== undefined
      || typeof customRequester?.getRequestBodyJson === 'function' && requester.request_body_data !== undefined) {
      throw new ConfigurationError(`${name} CustomRequester body format must match the configured requester body format`);
    }
    const useRequestCache = requester.use_cache;
    if (useRequestCache !== undefined && typeof useRequestCache !== 'boolean') {
      throw new ConfigurationError(`${name} requester use_cache must be a boolean`);
    }
    const rawRequestParameters = requester.request_parameters;
    const requestParameterEntries = isObject(rawRequestParameters) ? Object.entries(rawRequestParameters) : [];
    const nestedQueryProperties = requestParameterEntries.filter(([, value]) => (
      isObject(value) && value.type === 'QueryProperties'
    ));
    const legacyPropertyEndpoint = requester.fetch_properties_from_endpoint;
    let queryPropertiesDefinition: ManifestObject | undefined;
    let queryPropertiesParameterName: string | undefined;
    if (nestedQueryProperties.length > 0) {
      if (legacyPropertyEndpoint !== undefined && legacyPropertyEndpoint !== null) {
        throw new ConfigurationError(
          `PropertiesFromEndpoint should only be specified once on stream ${name}`,
        );
      }
      if (nestedQueryProperties.length > 1) {
        throw new ConfigurationError(
          `Stream ${name} request_parameters supports one QueryProperties field, found ${nestedQueryProperties.length}`,
        );
      }
      const [parameterName, definition] = nestedQueryProperties[0]!;
      queryPropertiesParameterName = parameterName;
      queryPropertiesDefinition = definition as ManifestObject;
    } else if (legacyPropertyEndpoint !== undefined && legacyPropertyEndpoint !== null) {
      queryPropertiesDefinition = {
        type: 'QueryProperties',
        property_list: legacyPropertyEndpoint,
      };
    } else if (requester.query_properties !== undefined && requester.query_properties !== null) {
      queryPropertiesDefinition = asObject(requester.query_properties, `${name} query_properties`);
    }
    const requestParameterTemplate = nestedQueryProperties.length === 0
      ? rawRequestParameters
      : Object.fromEntries(requestParameterEntries.filter(([, value]) => (
        !(isObject(value) && value.type === 'QueryProperties')
      )));
    const queryProperties = queryPropertiesDefinition === undefined
      ? undefined
      : this.compileQueryProperties(
        queryPropertiesDefinition,
        name,
        config,
        cache,
        building,
        dynamicSchemaOverrides,
        queryPropertiesParameterName,
      );
    const selector = asObject(retriever.record_selector, `${name} record_selector`);
    assertType(selector, 'RecordSelector', `${name} record_selector`);
    const inheritedStreamParameters = asJsonObject(
      definition.$parameters ?? definition.parameters ?? {}, `${name} parameters`,
    );
    const compileTruncatedListRetriever: CompileTruncatedListRetriever = (
      rawRetriever,
      expanderName,
      expanderParameters,
    ) => {
      const nestedRetriever = asObject(
        resolveReferences(rawRetriever, this.root),
        `${expanderName} truncated_list_retriever`,
      );
      const retrieverType = optionalString(nestedRetriever.type, `${expanderName} truncated_list_retriever.type`)
        ?? 'SimpleRetriever';
      const inheritedParameters = {
        ...inheritedStreamParameters,
        ...expanderParameters,
      };
      if (retrieverType === 'CustomRetriever') {
        const className = requiredString(nestedRetriever, 'class_name', `${expanderName} CustomRetriever`);
        const CustomRetriever = this.customRetrieverClasses.get(className);
        if (CustomRetriever === undefined) {
          throw new ConfigurationError(`Custom retriever class ${className} is not loaded`);
        }
        const ownParameters = asJsonObject(
          renderValue(nestedRetriever.$parameters ?? nestedRetriever.parameters ?? {}, { config }),
          `${expanderName} CustomRetriever parameters`,
        );
        const customRetriever = new CustomRetriever({
          parameters: { ...inheritedParameters, ...ownParameters },
          configuration: config,
          streamName: expanderName,
          baseDirectory: this.baseDirectory,
        client: this.client,
        });
        if (typeof customRetriever.readRecords !== 'function') {
          throw new ConfigurationError(`Custom retriever class ${className} must implement readRecords`);
        }
        return (parentRecord, context) => iterateDeclarativeIterable<unknown>(
          customRetriever.readRecords({
            configuration: config,
            streamName: expanderName,
            streamSlice: { parent_record: structuredClone(parentRecord) },
            recordsSchema: { type: 'object', additionalProperties: true },
            ...(context.signal === undefined ? {} : { signal: context.signal }),
          }),
          `${expanderName} CustomRetriever result`,
        );
      }
      if (retrieverType !== 'SimpleRetriever') {
        throw new ConfigurationError(`${expanderName} truncated_list_retriever must be SimpleRetriever or CustomRetriever`);
      }
      if (nestedRetriever.partition_router !== undefined && nestedRetriever.partition_router !== null) {
        throw new ConfigurationError(`${expanderName} truncated_list_retriever does not support partition_router`);
      }
      if (nestedRetriever.pagination_reset !== undefined && nestedRetriever.pagination_reset !== null) {
        throw new ConfigurationError(`${expanderName} truncated_list_retriever does not support pagination_reset`);
      }
      const nestedName = `__record_expander_truncated_list_${this.truncatedListRetrieverCount++}`;
      const nestedDefinition = {
        type: 'DeclarativeStream',
        name: nestedName,
        json_schema: { type: 'object', additionalProperties: true },
        retriever: inheritManifestParameters(nestedRetriever, inheritedParameters),
      } as ManifestObject;
      const nestedStream = this.buildStream(
        nestedDefinition,
        config,
        new Map(),
        new Set(),
        dynamicSchemaOverrides,
      );
      const client = this.client;
      return (parentRecord, context) => (async function* () {
        const records = nestedStream.readRecords(
          client,
          config,
          {},
          undefined,
          context.signal,
          'full_refresh',
          undefined,
          undefined,
          undefined,
          { parent_record: structuredClone(parentRecord) },
        );
        for await (const result of records) {
          if (result.record !== undefined) yield result.record;
        }
      }());
    };
    const recordExtractor = compileRecordExtractor(
      selector.extractor,
      config,
      name,
      this.customRecordExtractorClasses,
      this.baseDirectory,
      compileTruncatedListRetriever,
    );
    const recordFilter = compileRecordFilter(
      selector.record_filter,
      name,
      this.root,
      config,
      this.customRecordFilterClasses,
      this.baseDirectory,
      this.client,
    );
    const fileUploader = (() => {
      if (definition.file_uploader === undefined || definition.file_uploader === null) return undefined;
      const uploader = asObject(
        propagateManifestComponentDefaults(
          resolveReferences(definition.file_uploader, this.root),
          'DeclarativeStream.file_uploader',
          inheritedStreamParameters,
          false,
        ),
        `${name} file_uploader`,
      );
      assertType(uploader, 'FileUploader', `${name} file_uploader`);
      const uploaderParameters = asJsonObject(
        renderValue(uploader.$parameters ?? uploader.parameters ?? {}, { config }),
        `${name} FileUploader parameters`,
      );
      const rawRequester = asObject(resolveReferences(uploader.requester, this.root), `${name} FileUploader requester`);
      const requester = rawRequester.max_response_size_bytes === undefined
        ? { ...rawRequester, max_response_size_bytes: null }
        : rawRequester;
      assertRequesterType(requester, `${name} FileUploader requester`);
      const fileAuthenticator = this.getAuthenticator(
        name,
        namespace,
        resolveReferences(requester.authenticator, this.root),
        config,
        requester,
      );
      const compiledRequester = compileAsyncRequester(
        requester,
        config,
        name,
        'FileUploader',
        this.root,
        fileAuthenticator,
        this.customBackoffStrategyClasses,
        this.customErrorHandlerClasses,
        this.customRequesterClasses,
        this.baseDirectory,
        true,
      );
      const downloadTargetExtractor = compileRecordExtractor(
        resolveReferences(uploader.download_target_extractor, this.root),
        config,
        `${name} FileUploader download target`,
        this.customRecordExtractorClasses,
        this.baseDirectory,
      );
      const fileExtractor = uploader.file_extractor === undefined || uploader.file_extractor === null
        ? undefined
        : compileRecordExtractor(
          resolveReferences(uploader.file_extractor, this.root),
          config,
          `${name} FileUploader file extractor`,
          this.customRecordExtractorClasses,
          this.baseDirectory,
        );
      const filenameTemplate = optionalString(uploader.filename_extractor, `${name} filename_extractor`);
      const maxFileSizeValue = renderValue(
        uploader.max_file_size_bytes ?? 1_500_000_000,
        { ...uploaderParameters, config },
      );
      const maxFileSizeBytes = typeof maxFileSizeValue === 'number'
        ? maxFileSizeValue
        : typeof maxFileSizeValue === 'string' && /^\d+$/u.test(maxFileSizeValue.trim())
          ? Number(maxFileSizeValue)
          : Number.NaN;
      const policy = compileFileUploaderPolicy({
        ...(uploader.allowed_extensions === undefined
          ? {}
          : { allowedExtensions: stringArray(
            renderValue(uploader.allowed_extensions, { ...uploaderParameters, config }),
            `${name} FileUploader allowed_extensions`,
          ) }),
        ...(uploader.allowed_content_types === undefined
          ? {}
          : { allowedContentTypes: stringArray(
            renderValue(uploader.allowed_content_types, { ...uploaderParameters, config }),
            `${name} FileUploader allowed_content_types`,
          ) }),
        maxFileSizeBytes,
      });

      return async (
        record: JsonObject,
        fileTransfer: AirbyteFileTransferConfig,
        signal?: AbortSignal,
      ): Promise<AirbyteRecordMessageFileReference> => {
        const context: HttpRequestContext = {
          config,
          streamState: {},
          currentState: {},
          streamPartition: {},
          streamExtraFields: {},
          syncMode: 'full_refresh',
          pageNumber: 0,
          ...(signal === undefined ? {} : { signal }),
        };
        const targetValues = await downloadTargetExtractor.extract(record, undefined, context);
        const target = targetValues.values[0];
        if (typeof target !== 'string' || target.length === 0) {
          throw new ConfigurationError(`${name} FileUploader download_target_extractor must return a URL string`);
        }
        context.downloadTarget = target;
        context.streamExtraFields = { download_target: target };
        const response = await compiledRequester.sendResponse(this.client, context, []);
        try {
          let extractedContent: Uint8Array | undefined;
          if (fileExtractor !== undefined) {
            const responseBytes = await readFileResponse(response, policy.maxFileSizeBytes);
            const contentType = response.headers.get('content-type') ?? '';
            let responseBody: unknown = responseBytes.toString('utf8');
            if (/\bjson\b/iu.test(contentType)) {
              try {
                responseBody = parseJsonWithNumberFidelity(responseBytes.toString('utf8'));
              } catch (error) {
                if (error instanceof JsonNumberPrecisionError) {
                  throw new ConfigurationError(`${name} FileUploader response: ${error.message}`, { cause: error });
                }
                throw new ConfigurationError(`${name} FileUploader response could not be decoded as JSON`, { cause: error });
              }
            }
            const extractorBody = new Uint8Array(responseBytes.byteLength);
            extractorBody.set(responseBytes);
            const extractorResponse = new Response(extractorBody.buffer, {
              status: response.status,
              headers: response.headers,
            });
            const fileValues = await fileExtractor.extract(responseBody, extractorResponse, context);
            const fileValue = fileValues.values[0];
            if (fileValue instanceof Uint8Array) extractedContent = fileValue;
            else if (typeof fileValue === 'string') extractedContent = Buffer.from(fileValue, 'utf8');
            else if (fileValue instanceof ArrayBuffer) extractedContent = new Uint8Array(fileValue);
            else throw new ConfigurationError(`${name} FileUploader file_extractor must return one string or byte array`);
          }
          const renderedFilename = filenameTemplate === undefined
            ? randomUUID()
            : renderValue(filenameTemplate, { ...uploaderParameters, config, record });
          const filenameValue = typeof renderedFilename === 'string'
            ? renderedFilename
            : typeof renderedFilename === 'number' || typeof renderedFilename === 'boolean'
              ? String(renderedFilename)
              : undefined;
          if (typeof filenameValue !== 'string' || filenameValue.length === 0) {
            throw new ConfigurationError(`${name} FileUploader filename_extractor must produce a relative path`);
          }
          return await stageFileResponse(response, fileTransfer, name, filenameValue, policy, extractedContent);
        } catch (error) {
          try {
            await response.body?.cancel();
          } catch {
            // The response stream may already be consumed or cancelled.
          }
          throw error;
        }
      };
    })();
    const transformBeforeFiltering = selector.transform_before_filtering ?? false;
    if (typeof transformBeforeFiltering !== 'boolean') {
      throw new ConfigurationError(`${name} transform_before_filtering must be a boolean`);
    }
    const cursor = compileCursor(definition.incremental_sync, config, name);
    const cursorOptions = cursorRequestOptions(cursor);
    const syncTokenCursor = cursor?.type === 'SyncTokenCursor' ? cursor : undefined;
    if (customRetrieverDefinition !== undefined && syncTokenCursor !== undefined) {
      throw new ConfigurationError(`${name} CustomRetriever cannot use SyncTokenCursor`);
    }
    if (syncTokenCursor !== undefined && queryProperties?.mergeKey !== undefined) {
      throw new ConfigurationError(`${name} SyncTokenCursor cannot be combined with property_chunking`);
    }
    const recordCursorField = cursor === undefined || syncTokenCursor !== undefined
      ? undefined
      : cursor.cursorField;
    const pagination = compilePagination(
      asyncRetriever?.download_paginator ?? retriever.paginator,
      recordExtractor.usesUnion,
      config,
      name,
      this.customPaginationStrategyClasses,
      this.baseDirectory,
    );
    const pageSizeReduction = compilePageSizeReduction(
      retriever.page_size_reduction,
      asyncRetriever,
      pagination,
      queryProperties !== undefined,
      requester.error_handler,
      config,
      name,
      this.root,
    );
    const paginationReset = compilePaginationReset(
      retriever.pagination_reset,
      asyncRetriever,
      cursor,
      recordFilter !== undefined,
      requester.error_handler,
      config,
      name,
      this.root,
    );
    const requestWindowSplitting = compileRequestWindowSplitting(
      retriever.request_window_splitting,
      asyncRetriever,
      cursor,
      queryProperties !== undefined,
      requester.error_handler,
      config,
      name,
      this.root,
    );
    if (pagination?.usesBodyData === true && pagination.usesBodyJson) {
      throw new ConfigurationError(`${name} pagination cannot inject into both form and JSON request bodies`);
    }
    if (pagination?.usesBodyData === true
      && (requester.request_body_json !== undefined || typeof customRequester?.getRequestBodyJson === 'function')) {
      throw new ConfigurationError(`${name} pagination form-body options cannot be combined with request_body_json`);
    }
    if (pagination?.usesBodyJson === true
      && (requester.request_body_data !== undefined || typeof customRequester?.getRequestBodyData === 'function')) {
      throw new ConfigurationError(`${name} pagination JSON-body options cannot be combined with request_body_data`);
    }
    const partitionRouterDefinition = asyncRetriever?.partition_router ?? retriever.partition_router;
    const parentStreamKeys = collectParentStreamKeys(partitionRouterDefinition, this.root, config);
    const partitioning = compilePartitionRouters(
      partitionRouterDefinition,
      config,
      name,
      cursor !== undefined,
      this.root,
      (parentDefinition) => {
        const parent = this.buildStream(parentDefinition, config, cache, building, dynamicSchemaOverrides);
        parent.enableDefaultRequestCache();
        return parent;
      },
      this.customPartitionRouterClasses,
      this.client,
      this.baseDirectory,
    );
    const cursorPartitioning = cursor?.type === 'DatetimeBasedCursor'
      ? compileDatetimePartitioning(partitioning, cursor, config, name)
      : partitioning;
    const transformations = compileRecordTransformations(
      definition.transformations,
      name,
      config,
      this.customTransformationClasses,
      this.baseDirectory,
    );
    const requesterAuthenticator = resolveReferences(requester.authenticator, this.root);
    const authenticator = this.getAuthenticator(name, namespace, requesterAuthenticator, config, requester);
    const customRouterUsesBodyData = partitioning?.customRouters?.some((router) => (
      router.component.requestBodyData !== undefined
    )) ?? false;
    const customRouterUsesBodyJson = partitioning?.customRouters?.some((router) => (
      router.component.requestBodyJson !== undefined
    )) ?? false;
    const partitionUsesBodyData = partitioning?.requestOptions.some((option) => option.injectInto === 'body_data') === true;
    const partitionUsesBodyJson = partitioning?.requestOptions.some((option) => option.injectInto === 'body_json') === true;
    const customRequesterUsesBodyData = typeof customRequester?.getRequestBodyData === 'function';
    const customRequesterUsesBodyJson = typeof customRequester?.getRequestBodyJson === 'function';
    if (customRouterUsesBodyData && customRouterUsesBodyJson) {
      throw new ConfigurationError(`${name} custom partition routers cannot combine form and JSON request bodies`);
    }
    if (customRouterUsesBodyData && (requester.request_body_json !== undefined || customRequesterUsesBodyJson)
      || customRouterUsesBodyJson && (requester.request_body_data !== undefined || customRequesterUsesBodyData)) {
      throw new ConfigurationError(`${name} custom partition router request bodies must use the configured body format`);
    }
    if ((customRouterUsesBodyData || customRequesterUsesBodyData || partitionUsesBodyData) && (
      authenticator?.requestBodyTarget === 'body_json'
      || pagination?.usesBodyJson === true
      || cursorOptions.some(({ option }) => option.injectInto === 'body_json')
    ) || (customRouterUsesBodyJson || customRequesterUsesBodyJson || partitionUsesBodyJson) && (
      authenticator?.requestBodyTarget === 'body_data'
      || pagination?.usesBodyData === true
      || cursorOptions.some(({ option }) => option.injectInto === 'body_data')
    )) {
      throw new ConfigurationError(`${name} custom requester and partition router request bodies must use the configured body format`);
    }
    if (partitionUsesBodyData && (requester.request_body_json !== undefined || customRequesterUsesBodyJson || customRouterUsesBodyJson)
      || partitionUsesBodyJson && (requester.request_body_data !== undefined || customRequesterUsesBodyData || customRouterUsesBodyData)) {
      throw new ConfigurationError(`${name} partition request options must use the configured body format`);
    }
    if (authenticator?.requestBodyTarget === 'body_data'
      && (requester.request_body_json !== undefined || customRequesterUsesBodyJson)) {
      throw new ConfigurationError(`${name} body_data authentication cannot be combined with request_body_json`);
    }
    if (authenticator?.requestBodyTarget === 'body_json'
      && (requester.request_body_data !== undefined || customRequesterUsesBodyData)) {
      throw new ConfigurationError(`${name} body_json authentication cannot be combined with request_body_data`);
    }
    if (authenticator?.requestBodyTarget === 'body_data'
      && cursorOptions.some(({ option }) => option.injectInto === 'body_json')) {
      throw new ConfigurationError(`${name} body_data authentication cannot be combined with body_json cursor options`);
    }
    if (authenticator?.requestBodyTarget === 'body_json'
      && cursorOptions.some(({ option }) => option.injectInto === 'body_data')) {
      throw new ConfigurationError(`${name} body_json authentication cannot be combined with body_data cursor options`);
    }
    const errorHandler = compileHttpErrorHandler(
      requester.error_handler,
      config,
      name,
      this.root,
      this.customBackoffStrategyClasses,
      this.customErrorHandlerClasses,
      this.baseDirectory,
    );
    const schema = compileStreamSchema(
      definition,
      this.root,
      config,
      this.baseDirectory,
      name,
      namespace,
      this.customSchemaLoaderClasses,
      dynamicSchemaOverrides,
    );
    const schemaNormalizer = compileSchemaNormalization(
      selector.schema_normalization,
      name,
      config,
      this.customSchemaNormalizationClasses,
      this.baseDirectory,
    );
    const primaryKey = compilePrimaryKey(definition.primary_key);
    const decoderValue = asyncRetriever === undefined
      ? retriever.decoder ?? requester.decoder
      : asyncRetriever.download_decoder ?? asyncRetriever.decoder;
    const decoderLabel = asyncRetriever === undefined ? 'decoder' : 'download_decoder';
    const responseDecoder = compileHttpDecoder(
      resolveReferences(decoderValue, this.root),
      config,
      name,
      decoderLabel,
      this.customDecoderClasses,
      this.baseDirectory,
    );
    const downloadExtractor = asyncRetriever?.download_extractor === undefined
      ? undefined
      : compileRecordExtractor(
        resolveReferences(asyncRetriever.download_extractor, this.root),
        config,
        name,
        this.customRecordExtractorClasses,
        this.baseDirectory,
        compileTruncatedListRetriever,
      );
    const hasStreamedDownloadResponse = recordExtractor.streamResponse !== undefined
      || downloadExtractor?.streamResponse !== undefined
      || responseDecoder?.streamResponse !== undefined;
    const needsBufferedDownload = pagination?.streamingSafe === false
      || syncTokenCursor !== undefined
      || recordExtractor.requiresBuffering
      || recordFilter?.requiresBuffering === true
      || downloadExtractor?.requiresBuffering === true;
    const streamedDownloadResponse = needsBufferedDownload
      ? undefined
      : recordExtractor.streamResponse
        ?? downloadExtractor?.streamResponse
        ?? responseDecoder?.streamResponse;
    const decodeResponse = recordExtractor.decodeResponse
      ?? downloadExtractor?.decodeResponse
      ?? responseDecoder?.decodeResponse;
    if (hasStreamedDownloadResponse
      && needsBufferedDownload
      && decodeResponse === undefined) {
      throw new ConfigurationError(`${name} ${decoderLabel} requires buffered decoding for this record selection configuration`);
    }
    const selectRecords = async (body: unknown, response: Response | undefined, context: HttpRequestContext): Promise<{
      records: JsonObject[];
      paginationRecordCount: number;
      paginationBody?: unknown;
    }> => {
      if (isJsonItemsResponse(body)) {
        const needsWholeResponse = recordExtractor.requiresBuffering
          || recordFilter?.requiresBuffering === true
          || downloadExtractor?.requiresBuffering === true;
        if (!needsWholeResponse) {
          const records: JsonObject[] = [];
          let paginationRecordCount = 0;
          for (const item of body.items) {
            const selected = await selectRecords(item, response, context);
            for (const record of selected.records) records.push(record);
            paginationRecordCount += selected.paginationRecordCount;
          }
          return { records, paginationRecordCount, paginationBody: body.body };
        }
      }
      const responseBody = isJsonItemsResponse(body) ? body.body : body;
      const downloadExtracted = downloadExtractor === undefined
        ? undefined
        : await downloadExtractor.extract(responseBody, response, context);
      const recordInput = downloadExtracted === undefined ? responseBody : downloadExtracted.values;
      const extracted = await recordExtractor.extract(recordInput, response, context);
      let records = extracted.values.map((record, index) => {
        if (!isObject(record)) throw new ConfigurationError(`${name} response record ${index} must be an object`);
        return record as JsonObject;
      });
      const applyTransformations = (): void => {
        for (const transform of transformations) records = records.map((record) => transform(record, context));
      };
      const applyFilter = async (): Promise<void> => {
        if (recordFilter !== undefined) records = await recordFilter.apply(records, context);
      };
      if (transformBeforeFiltering) {
        applyTransformations();
        await applyFilter();
      } else {
        await applyFilter();
        applyTransformations();
      }
      if (schemaNormalizer !== undefined) {
        const normalized: JsonObject[] = [];
        const normalizationSchema = context.configuredSchema ?? schema;
        for (const record of records) normalized.push(await schemaNormalizer(record, normalizationSchema));
        records = normalized;
      }
      if (cursor?.type === 'IncrementingCountCursor' && context.syncMode === 'incremental') {
        const field = context.cursorField ?? cursor.cursorField;
        if (field === undefined) {
          throw new ConfigurationError(`${name} IncrementingCountCursor requires cursor_field`);
        }
        const current = readPath(context.streamState, field);
        const startValue = cursor.startValue === undefined
          ? undefined
          : renderValue(cursor.startValue, { config });
        const minimum = current === undefined || current === null ? startValue : current;
        if (minimum !== undefined && minimum !== null) {
          const includeMinimum = current === undefined || current === null;
          records = records.filter((record) => {
            const value = readPath(record, field);
            if (value === undefined || value === null) {
              throw new ConfigurationError(`${name} record is missing incrementing cursor field ${field.join('.')}`);
            }
            return includeMinimum
              ? compareIncrementingCountValues(value as string | number, minimum as string | number) >= 0
              : compareIncrementingCountValues(value as string | number, minimum as string | number) > 0;
          });
        }
      }
      if (cursor?.type === 'DatetimeBasedCursor' && context.cursorRange !== undefined
        && (cursor.isClientSideIncremental === true || cursor.isDataFeed === true)) {
        const field = context.cursorField ?? cursor.cursorField;
        if (field === undefined) {
          throw new ConfigurationError(`${name} DatetimeBasedCursor requires cursor_field`);
        }
        records = records.filter((record) => {
          const value = readPath(record, field);
          if (value === undefined || value === null) {
            throw new ConfigurationError(`${name} record is missing datetime cursor field ${field.join('.')}`);
          }
          const timestamp = parseDatetimeValue(value, cursor, `${name} record ${field.join('.')}`);
          if (cursor.isDataFeed === true && timestamp < context.cursorRange!.start) {
            context.stopPagination = true;
            return false;
          }
          return timestamp >= context.cursorRange!.start && (context.cursorRange!.exclusiveEnd === true
            ? timestamp < context.cursorRange!.end
            : timestamp <= context.cursorRange!.end);
        });
      }
      return {
        records,
        paginationRecordCount: extracted.pageRecordCount,
        ...(isJsonItemsResponse(body) ? { paginationBody: body.body } : {}),
      };
    };
    const processCustomRecord = customRetrieverDefinition === undefined
      ? undefined
      : async (record: JsonObject, context: HttpRequestContext): Promise<JsonObject[]> => {
        let records = [record];
        const applyTransformations = (): void => {
          for (const transform of transformations) records = records.map((entry) => transform(entry, context));
        };
        const applyFilter = async (): Promise<void> => {
          if (recordFilter !== undefined) records = await recordFilter.apply(records, context);
        };
        if (transformBeforeFiltering) {
          applyTransformations();
          await applyFilter();
        } else {
          await applyFilter();
          applyTransformations();
        }
        if (schemaNormalizer !== undefined) {
          const normalizationSchema = context.configuredSchema ?? schema;
          const normalized: JsonObject[] = [];
          for (const entry of records) normalized.push(await schemaNormalizer(entry, normalizationSchema));
          records = normalized;
        }
        if (cursor?.type === 'IncrementingCountCursor' && context.syncMode === 'incremental') {
          const field = context.cursorField ?? cursor.cursorField;
          if (field === undefined) {
            throw new ConfigurationError(`${name} IncrementingCountCursor requires cursor_field`);
          }
          const current = readPath(context.streamState, field);
          const startValue = cursor.startValue === undefined
            ? undefined
            : renderValue(cursor.startValue, { config });
          const minimum = current === undefined || current === null ? startValue : current;
          if (minimum !== undefined && minimum !== null) {
            const includeMinimum = current === undefined || current === null;
            records = records.filter((entry) => {
              const value = readPath(entry, field);
              if (value === undefined || value === null) {
                throw new ConfigurationError(`${name} record is missing incrementing cursor field ${field.join('.')}`);
              }
              return includeMinimum
                ? compareIncrementingCountValues(value as string | number, minimum as string | number) >= 0
                : compareIncrementingCountValues(value as string | number, minimum as string | number) > 0;
            });
          }
        }
        if (cursor?.type === 'DatetimeBasedCursor' && context.cursorRange !== undefined
          && (cursor.isClientSideIncremental === true || cursor.isDataFeed === true)) {
          const field = context.cursorField ?? cursor.cursorField;
          if (field === undefined) {
            throw new ConfigurationError(`${name} DatetimeBasedCursor requires cursor_field`);
          }
          records = records.filter((entry) => {
            const value = readPath(entry, field);
            if (value === undefined || value === null) {
              throw new ConfigurationError(`${name} record is missing datetime cursor field ${field.join('.')}`);
            }
            const timestamp = parseDatetimeValue(value, cursor, `${name} record ${field.join('.')}`);
            if (cursor.isDataFeed === true && timestamp < context.cursorRange!.start) {
              context.stopPagination = true;
              return false;
            }
            return timestamp >= context.cursorRange!.start && (context.cursorRange!.exclusiveEnd === true
              ? timestamp < context.cursorRange!.end
              : timestamp <= context.cursorRange!.end);
          });
        }
        return records;
      };
    const asyncPartitionProvider = asyncRetriever === undefined
      ? undefined
      : this.compileAsyncPartitionProvider(asyncRetriever, cursorPartitioning, config, name, namespace);
    const urlBase = requester.url_base;
    const requestUrl = requester.url;
    const requesterParameters = requester.$parameters ?? requester.parameters;
    const parameterPath = isObject(requesterParameters) ? requesterParameters.path : undefined;
    const path = requester.path ?? parameterPath;
    if (customRequester === undefined && typeof requestUrl !== 'string' && typeof urlBase !== 'string') {
      throw new ConfigurationError(`HTTP requester for ${name} must define url or url_base`);
    }
    const stateMigrations = compileStateMigrations(
      resolveReferences(definition.state_migrations, this.root),
      name,
      config,
      this.customStateMigrationClasses,
      this.baseDirectory,
      cursor,
      retriever.partition_router,
    );
    const customReadRecords = createCustomRetriever === undefined
      ? undefined
      : async function* (context: HttpCustomRetrieverContext): AsyncGenerator<JsonObject> {
        const customRetriever = streamCustomRetriever;
        if (customRetriever === undefined) {
          throw new ConfigurationError(`${name} CustomRetriever could not be initialized`);
        }
        if (typeof customRetriever.readRecords !== 'function') {
          throw new ConfigurationError(`Custom retriever class ${customRetrieverClassName} must implement readRecords`);
        }
        const records = await customRetriever.readRecords({
          configuration: context.config,
          streamName: context.streamName,
          streamSlice: context.streamSlice,
          recordsSchema: context.recordsSchema,
          streamState: context.streamState,
          syncMode: context.syncMode,
          ...(context.cursorField === undefined ? {} : { cursorField: context.cursorField }),
          ...(context.signal === undefined ? {} : { signal: context.signal }),
        });
        for await (const record of iterateDeclarativeIterable<unknown>(records, `${name} CustomRetriever result`)) {
          yield asJsonObject(record, `${name} CustomRetriever record`);
        }
      };
    const customCheck = createCustomRetriever === undefined
      ? undefined
      : async (configuration: JsonObject, signal?: AbortSignal): Promise<void> => {
        const customRetriever = createCustomRetriever(configuration);
        if (typeof customRetriever.check === 'function') {
          await customRetriever.check({
            configuration,
            streamName: name,
            ...(signal === undefined ? {} : { signal }),
          });
          return;
        }
        const records = await customRetriever.readRecords({
          configuration,
          streamName: name,
          streamSlice: {},
          recordsSchema: schema,
          streamState: {},
          syncMode: 'full_refresh',
          ...(signal === undefined ? {} : { signal }),
        });
        for await (const record of iterateDeclarativeIterable<unknown>(records, `${name} CustomRetriever check`)) {
          asJsonObject(record, `${name} CustomRetriever check record`);
          break;
        }
      };

    return new HttpStream({
      name,
      ...(authenticator === undefined ? {} : { requestAuthenticator: authenticator }),
      ...(isNotionBlocksRetriever ? { recursivePartition: {
        recordIdField: 'id', hasChildrenField: 'has_children', partitionField: 'block_id', maxDepth: 30,
        parentSequenceNumber: true,
      } } : {}),
      ...(namespace === undefined ? {} : { namespace }),
      ...(parentStreamKeys.length === 0 ? {} : { parentStreamKeys }),
      jsonSchema: schema,
      ...(fileUploader === undefined ? {} : { isFileBased: true, fileUploader }),
      ...(stateMigrations.length === 0 ? {} : { stateMigrations }),
      ...(customReadRecords === undefined ? {} : {
        customReadRecords,
        ...(processCustomRecord === undefined ? {} : { processCustomRecord }),
        ...(customCheck === undefined ? {} : { customCheck }),
      }),
      ...(useRequestCache === undefined ? {} : { useCache: useRequestCache }),
      cacheScope: JSON.stringify([name, namespace ?? null, config]),
      ...requesterTransportOptions,
      ...(primaryKey === undefined ? {} : { primaryKey }),
      ...(recordCursorField === undefined ? {} : { cursorField: recordCursorField }),
      ...(syncTokenCursor?.cursorField === undefined ? {} : { catalogCursorField: syncTokenCursor.cursorField }),
      ...(syncTokenCursor === undefined ? {} : {
        supportsIncremental: true,
        sourceDefinedCursor: true,
        stateType: 'sync_token',
        getUpdatedStateAfterPass: (currentState, body, response, context) => (
          updateSyncTokenState(syncTokenCursor, name, currentState, body, response, context)
        ),
      }),
      ...(cursor?.type === 'IncrementingCountCursor' ? {
        cursorFieldMustBeTopLevel: true,
        checkpointOnSliceComplete: true,
      } : {}),
      ...(cursor?.allowCatalogDefinedCursorField === true ? { sourceDefinedCursor: false } : {}),
      ...(cursor?.type === 'IncrementingCountCursor'
        ? { compareCursorValues: compareIncrementingCountValues }
        : {}),
      ...(cursor?.type === 'DatetimeBasedCursor'
        ? { compareCursorValues: (left: string | number, right: string | number) => compareDatetimeValues(left, right, cursor, name) }
        : {}),
      ...(pagination?.strategy === undefined ? {} : { pagination: pagination.strategy }),
      ...(pageSizeReduction === undefined ? {} : { pageSizeReduction }),
      ...(paginationReset === undefined ? {} : { paginationReset }),
      ...(requestWindowSplitting === undefined ? {} : { requestWindowSplitting }),
      errorHandler,
      ...(decodeResponse === undefined ? {} : { decodeResponse }),
      ...(streamedDownloadResponse === undefined ? {} : {
        streamResponse: (response: Response, context: HttpRequestContext): HttpStreamingParseResult => {
          let paginationRecordCount = 0;
          const records = (async function* () {
            for await (const item of streamedDownloadResponse(response)) {
              const parsed = await selectRecords(item, response, context);
              paginationRecordCount += parsed.paginationRecordCount;
              yield* parsed.records;
            }
          }());
          return { records, paginationRecordCount: () => paginationRecordCount };
        },
        retainStreamedRecordsForPagination: false,
      }),
      url: async (context) => {
        const scope = requestScope(config, context, requester.$parameters ?? requester.parameters);
        let requestBase: URL;
        const customRequest = await getCustomRequesterRequest(context);
        if (customRequest !== undefined) {
          requestBase = declarativeHttpUrl(
            customRequest.url instanceof URL ? customRequest.url.href : customRequest.url,
            undefined,
            `${name} CustomRequester url`,
          );
        } else if (typeof requestUrl === 'string') {
          requestBase = declarativeHttpUrl(requiredRenderedString(requestUrl, scope, `${name} url`), undefined, `${name} url`);
        } else {
          const renderedBase = requiredRenderedString(urlBase, scope, `${name} url_base`);
          const renderedPath = renderRequesterPath(path, scope, `${name} path`);
          requestBase = declarativeRequesterUrl(renderedBase, renderedPath, name);
        }
        return typeof context.nextPageToken?.url === 'string'
          ? declarativeHttpUrl(context.nextPageToken.url, requestBase, `${name} next-page URL`)
          : requestBase;
      },
      requestMethod: async (context) => (
        (await getCustomRequesterRequest(context))?.method
          ?? optionalString(requester.http_method, 'http_method')
          ?? 'GET'
      ),
      requestHeaders: async (context) => {
        const scope = requestScope(config, context, requester.$parameters ?? requester.parameters);
        const rawHeaders = renderValue(requester.request_headers ?? {}, scope);
        const customRequest = await getCustomRequesterRequest(context);
        const headers = new Headers(customRequest?.headers);
        const customHeaderNames = new Set([...headers.keys()]);
        for (const router of partitioning?.customRouters ?? []) {
          const routerHeaders = await router.component.requestHeaders?.({
            ...context,
            configuration: config,
            streamName: name,
          });
          if (routerHeaders !== undefined) {
            new Headers(routerHeaders).forEach((value, key) => {
              if (customHeaderNames.has(key)) {
                throw new ConfigurationError(`${name} custom requester or partition router request headers conflict at ${key}`);
              }
              customHeaderNames.add(key);
              headers.set(key, value);
            });
          }
        }
        for (const [key, value] of Object.entries(stringRecord(rawHeaders, `${name} request_headers`))) {
          if (customHeaderNames.has(key.toLowerCase())) {
            throw new ConfigurationError(`${name} custom requester or partition router request headers conflict with request_headers at ${key}`);
          }
          headers.set(key, value);
        }
        if ((requester.request_body_data !== undefined
          || customRequest?.bodyData !== undefined
          || customRouterUsesBodyData
          || authenticator?.requestBodyTarget === 'body_data'
          || pagination?.usesBodyData === true
          || cursorOptions.some(({ option }) => option.injectInto === 'body_data'))
          && !headers.has('content-type')) {
          headers.set('content-type', 'application/x-www-form-urlencoded');
        }
        if (pagination !== undefined) {
          for (const [key, value] of Object.entries(pagination.headers(context))) {
            if (customHeaderNames.has(key.toLowerCase())) {
              throw new ConfigurationError(`${name} CustomRequester or CustomPartitionRouter headers conflict with pagination at ${key}`);
            }
            headers.set(key, String(value));
          }
        }
        if (cursor !== undefined && (cursor.type === 'DatetimeBasedCursor' || context.syncMode === 'incremental')) {
          for (const { option, boundary } of cursorOptions) {
            if (option.injectInto !== 'header' || option.fieldName === undefined) continue;
            const value = cursorRequestValue(cursor, context, scope, boundary);
            if (value !== undefined) {
              if (customHeaderNames.has(option.fieldName.toLowerCase())) {
                throw new ConfigurationError(`${name} custom requester or partition router headers conflict with cursor option ${option.fieldName}`);
              }
              headers.set(option.fieldName, String(value));
            }
          }
        }
        for (const option of partitioning?.requestOptions ?? []) {
          if (option.injectInto !== 'header') continue;
          const value = partitionValue(context, option.partitionField, name);
          if (value === undefined) continue;
          if (customHeaderNames.has(option.fieldName.toLowerCase())) {
            throw new ConfigurationError(`${name} custom requester or partition router headers conflict with partition option ${option.fieldName}`);
          }
          headers.set(option.fieldName, primitiveString(value, `${name} partition value`));
        }
        const pageSizeHeader = pageSizeReduction !== undefined
          && pagination?.pageSizeOption?.injectInto === 'header'
          ? pagination.pageSizeOption.fieldName
          : undefined;
        const expectedPageSizeHeader = pageSizeHeader === undefined || pagination?.pageSize === undefined
          ? undefined
          : String(context.pageSizeOverride ?? pagination.pageSize);
        if (pageSizeHeader !== undefined && expectedPageSizeHeader !== undefined
          && headers.get(pageSizeHeader) !== expectedPageSizeHeader) {
          throw new ConfigurationError(`${name} page_size_option conflicts with another request header`);
        }
        const headersBeforeAuthentication = new Headers(headers);
        await authenticator?.apply(headers, config);
        for (const key of customHeaderNames) {
          if (headersBeforeAuthentication.get(key) !== headers.get(key)) {
            throw new ConfigurationError(`${name} custom requester or partition router headers conflict with authentication at ${key}`);
          }
        }
        if (pageSizeHeader !== undefined && expectedPageSizeHeader !== undefined
          && headers.get(pageSizeHeader) !== expectedPageSizeHeader) {
          throw new ConfigurationError(`${name} page_size_option conflicts with an authentication header`);
        }
        return headers;
      },
      requestParams: async (context) => {
        const scope = requestScope(config, context, requester.$parameters ?? requester.parameters);
        const rendered = renderValue(requestParameterTemplate ?? {}, scope);
        const customRequest = await getCustomRequesterRequest(context);
        const customParams: Record<string, HttpRequestParameterValue> = requestParameterRecord(
          customRequest?.params ?? {},
          `${name} CustomRequester request parameters`,
        );
        for (const router of partitioning?.customRouters ?? []) {
          const routerParams = await router.component.requestParams?.({
            ...context,
            configuration: config,
            streamName: name,
          });
          if (routerParams !== undefined) {
            const options = requestParameterRecord(routerParams, `${name} CustomPartitionRouter request parameters`);
            for (const [key, value] of Object.entries(options)) {
              if (Object.hasOwn(customParams, key)) {
                throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict at ${key}`);
              }
              customParams[key] = value;
            }
          }
        }
        const customParameterNames = new Set(Object.keys(customParams));
        const result = requestParameterRecord(rendered, `${name} request_parameters`);
        for (const [key, value] of Object.entries(customParams)) {
          if (Object.hasOwn(result, key)) {
            throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict with request_parameters at ${key}`);
          }
          result[key] = value;
        }
        if (queryPropertiesParameterName !== undefined) {
          if (customParameterNames.has(queryPropertiesParameterName)) {
            throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict with QueryProperties at ${queryPropertiesParameterName}`);
          }
          const properties = context.streamExtraFields?.query_properties;
          if (!Array.isArray(properties) || !properties.every((property) => typeof property === 'string')) {
            throw new ConfigurationError(`${name} request_parameters requires stream_slice.extra_fields.query_properties`);
          }
          result[queryPropertiesParameterName] = properties.join(',');
        }
        const authParams = await authenticator?.requestParams?.(config) ?? {};
        for (const key of Object.keys(authParams)) {
          if (customParameterNames.has(key)) {
            throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict with authentication at ${key}`);
          }
        }
        Object.assign(result, authParams);
        if (cursor !== undefined && (cursor.type === 'DatetimeBasedCursor' || context.syncMode === 'incremental')) {
          for (const { option, boundary } of cursorOptions) {
            if (option.injectInto !== 'request_parameter' || option.fieldName === undefined) continue;
            const value = cursorRequestValue(cursor, context, scope, boundary);
            if (value !== undefined) {
              if (customParameterNames.has(option.fieldName)) {
                throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict with cursor option ${option.fieldName}`);
              }
              result[option.fieldName] = value;
            }
          }
        }
        for (const option of partitioning?.requestOptions ?? []) {
          if (option.injectInto !== 'request_parameter') continue;
          const value = partitionValue(context, option.partitionField, name);
          if (value === undefined) continue;
          if (customParameterNames.has(option.fieldName)) {
            throw new ConfigurationError(`${name} custom requester or partition router request parameters conflict with partition option ${option.fieldName}`);
          }
          result[option.fieldName] = value;
        }
        if (pageSizeReduction !== undefined
          && pagination?.pageSizeOption?.injectInto === 'request_parameter'
          && pagination.pageSizeOption.fieldName !== undefined
          && Object.hasOwn(result, pagination.pageSizeOption.fieldName)) {
          throw new ConfigurationError(`${name} page_size_option conflicts with another request parameter`);
        }
        return result;
      },
      ...(queryProperties === undefined ? {} : { queryProperties }),
      ...(requester.request_body_json === undefined
        && requester.request_body_data === undefined
        && !customRequesterUsesBodyData
        && !customRequesterUsesBodyJson
        && !customRouterUsesBodyData
        && !customRouterUsesBodyJson
        && !partitionUsesBodyData
        && !partitionUsesBodyJson
        && authenticator?.requestBodyTarget !== 'body_json'
        && authenticator?.requestBodyTarget !== 'body_data'
        && pagination?.usesBodyData !== true
        && pagination?.usesBodyJson !== true
        && !cursorOptions.some(({ option }) => option.injectInto === 'body_json' || option.injectInto === 'body_data') ? {} : {
        requestBody: async (context) => {
          const scope = requestScope(config, context, requester.$parameters ?? requester.parameters);
          const customRequest = await getCustomRequesterRequest(context);
          const customBodyData = customRequest?.bodyData;
          const customBodyJson = customRequest?.bodyJson;
          const bodyDataOptions = cursorOptions.filter(({ option }) => option.injectInto === 'body_data');
          const bodyJsonOptions = cursorOptions.filter(({ option }) => option.injectInto === 'body_json');
          const paginationBodyData = pagination?.bodyData(context) ?? {};
          const paginationBodyJson = pagination?.bodyJson(context) ?? [];
          const injectCursor = cursor !== undefined
            && (cursor.type === 'DatetimeBasedCursor' || context.syncMode === 'incremental');
          if (customBodyData !== undefined && requester.request_body_data !== undefined) {
            throw new ConfigurationError(`${name} CustomRequester form body conflicts with request_body_data`);
          }
          if (customBodyJson !== undefined && requester.request_body_json !== undefined) {
            throw new ConfigurationError(`${name} CustomRequester JSON body conflicts with request_body_json`);
          }
          if (customBodyData === undefined
            && customBodyJson === undefined
            && requester.request_body_data === undefined
            && requester.request_body_json === undefined
            && !customRouterUsesBodyData
            && !customRouterUsesBodyJson
            && !partitionUsesBodyData
            && !partitionUsesBodyJson
            && bodyDataOptions.length === 0
            && bodyJsonOptions.length === 0
            && pagination?.usesBodyData !== true
            && pagination?.usesBodyJson !== true
            && authenticator?.requestBodyTarget !== 'body_data'
            && authenticator?.requestBodyTarget !== 'body_json') return undefined;
          if (requester.request_body_data !== undefined
            || customBodyData !== undefined
            || customRouterUsesBodyData
            || partitionUsesBodyData
            || bodyDataOptions.length > 0
            || pagination?.usesBodyData === true
            || authenticator?.requestBodyTarget === 'body_data') {
            if (requester.request_body_json !== undefined) {
              throw new ConfigurationError(`${name} cannot define both request_body_json and request_body_data`);
            }
            const rendered = customBodyData ?? renderRequesterBodyData(
              plainTextRequestBody,
              requester.request_body_data ?? {},
              scope,
              name,
            );
            if (plainTextRequestBody) {
              if (customRouterUsesBodyData
                || bodyDataOptions.length > 0
                || pagination?.usesBodyData === true
                || authenticator?.requestBodyTarget === 'body_data') {
                throw new ConfigurationError(`${name} RequestBodyPlainText cannot be combined with form body options`);
              }
              return rendered as string;
            }
            if (typeof rendered === 'string'
              && !customRouterUsesBodyData
              && (!injectCursor || bodyDataOptions.length === 0)
              && pagination?.usesBodyData !== true
              && authenticator?.requestBodyTarget !== 'body_data') return rendered;
            const body = encodeFormBody(rendered, `${name} request_body_data`);
            for (const option of partitioning?.requestOptions ?? []) {
              if (option.injectInto !== 'body_data') continue;
              const value = partitionValue(context, option.partitionField, name);
              if (value !== undefined) body.set(option.fieldName, String(value));
            }
            for (const router of partitioning?.customRouters ?? []) {
              const routerBodyData = await router.component.requestBodyData?.({
                ...context,
                configuration: config,
                streamName: name,
              });
              for (const [key, value] of Object.entries(requestParameterRecord(
                routerBodyData ?? {},
                `${name} CustomPartitionRouter request body data`,
              ))) {
                if (body.has(key)) {
                  throw new ConfigurationError(`${name} CustomPartitionRouter request body data conflicts at ${key}`);
                }
                if (Array.isArray(value)) {
                  for (const item of value) body.append(key, String(item));
                } else {
                  body.set(key, String(value));
                }
              }
            }
            if (injectCursor && cursor !== undefined) {
              for (const { option, boundary } of bodyDataOptions) {
                if (option.fieldName === undefined) continue;
                const value = cursorRequestValue(cursor, context, scope, boundary);
                if (value !== undefined) body.set(option.fieldName, String(value));
              }
            }
            for (const [key, value] of Object.entries(paginationBodyData)) body.set(key, String(value));
            const authenticatorBodyData = await authenticator?.requestBodyData?.(config) ?? {};
            if (pageSizeReduction !== undefined
              && pagination?.pageSizeOption?.injectInto === 'body_data'
              && pagination.pageSizeOption.fieldName !== undefined
              && Object.hasOwn(authenticatorBodyData, pagination.pageSizeOption.fieldName)) {
              throw new ConfigurationError(`${name} page_size_option conflicts with an authentication body field`);
            }
            for (const [key, value] of Object.entries(authenticatorBodyData)) {
              body.set(key, value);
            }
            return body;
          }
          const rendered = customBodyJson ?? renderJinjaMapping(requester.request_body_json ?? {}, scope);
          let body = asJsonObject(rendered, `${name} request_body_json`);
          for (const option of partitioning?.requestOptions ?? []) {
            if (option.injectInto !== 'body_json') continue;
            const value = partitionValue(context, option.partitionField, name);
            if (value !== undefined) body = writeRecordPath(body, option.fieldPath ?? [option.fieldName], value);
          }
          for (const router of partitioning?.customRouters ?? []) {
            const routerBodyJson = await router.component.requestBodyJson?.({
              ...context,
              configuration: config,
              streamName: name,
            });
            if (routerBodyJson === undefined) continue;
            mergeCustomRouterJsonBody(
              body,
              asJsonObject(routerBodyJson, `${name} CustomPartitionRouter request body JSON`),
              name,
            );
          }
          if (injectCursor && cursor !== undefined) {
            for (const { option, boundary } of bodyJsonOptions) {
              const value = cursorRequestValue(cursor, context, scope, boundary);
              if (value === undefined) continue;
              const fieldPath = option.fieldPath
                ?? (option.fieldName === undefined ? [] : [option.fieldName]);
              body = writeRecordPath(body, fieldPath, value);
            }
          }
          for (const { fieldPath, value } of paginationBodyJson) {
            body = writeRecordPath(body, fieldPath, value);
          }
          const authInjection = await authenticator?.requestBodyJson?.(config);
          if (authInjection !== undefined) {
            if (pageSizeReduction !== undefined
              && pagination?.pageSizeOption?.injectInto === 'body_json') {
              const pageSizeFieldPath = pagination.pageSizeOption.fieldPath
                ?? (pagination.pageSizeOption.fieldName === undefined ? [] : [pagination.pageSizeOption.fieldName]);
              if (pageSizeFieldPath.join('\u0000') === authInjection.fieldPath.join('\u0000')) {
                throw new ConfigurationError(`${name} page_size_option conflicts with an authentication body field`);
              }
            }
            body = writeJwtJsonPath(body, authInjection.fieldPath, authInjection.value);
          }
          return body;
        },
      }),
      parseResponse: (body, response, context) => selectRecords(body, response, context),
      ...(pagination === undefined ? {} : { nextPageToken: pagination.nextPageToken }),
      ...(cursorPartitioning?.partitions === undefined ? {} : { partitions: cursorPartitioning.partitions }),
      ...(cursor?.type === 'DatetimeBasedCursor' ? {
        checkpointOnSliceComplete: true,
        statePartitioned: partitioning !== undefined && cursor.globalSubstreamCursor !== true,
        requestPartitioned: partitioning !== undefined,
        ...(partitioning !== undefined && cursor.globalSubstreamCursor === true
          ? { globalSubstreamCursor: true }
          : {}),
      } : {}),
      ...(asyncPartitionProvider !== undefined
        ? { partitionProvider: asyncPartitionProvider }
        : cursorPartitioning?.partitionProvider === undefined ? {} : { partitionProvider: cursorPartitioning.partitionProvider }),
    });
  }

  private compileQueryProperties(
    definition: ManifestObject,
    streamName: string,
    config: JsonObject,
    cache: Map<string, HttpStream>,
    building: Set<string>,
    dynamicSchemaOverrides: Map<string, JsonObject>,
    parameterName?: string,
  ): HttpQueryProperties {
    assertType(definition, 'QueryProperties', `${streamName} query_properties`);
    const propertyList = resolveReferences(definition.property_list, this.root);
    let staticProperties: string[] | undefined;
    let propertyStream: HttpStream | undefined;
    let propertyFieldPath: string[] = [];
    let propertyParameters: JsonObject = {};
    if (Array.isArray(propertyList)) {
      if (!propertyList.every((field) => typeof field === 'string')) {
        throw new ConfigurationError(`${streamName} query_properties.property_list must contain strings`);
      }
      staticProperties = [...propertyList] as string[];
    } else if (isObject(propertyList)) {
      assertType(propertyList, 'PropertiesFromEndpoint', `${streamName} property_list`);
      propertyFieldPath = stringArray(
        propertyList.property_field_path,
        `${streamName} property_field_path`,
      );
      propertyParameters = asJsonObject(
        propertyList.$parameters ?? propertyList.parameters ?? {},
        `${streamName} PropertiesFromEndpoint $parameters`,
      );
      const endpointRetriever = asObject(
        resolveReferences(propertyList.retriever, this.root),
        `${streamName} property endpoint retriever`,
      );
      const endpointStreamName = `__airbyte_query_properties_${streamName}${parameterName === undefined ? '' : `_${parameterName}`}`;
      propertyStream = this.compileStream({
        type: 'DeclarativeStream',
        name: endpointStreamName,
        json_schema: { type: 'object', additionalProperties: true },
        retriever: endpointRetriever,
      }, config, cache, building, dynamicSchemaOverrides);
    } else {
      throw new ConfigurationError(
        `${streamName} query_properties.property_list must be an array or PropertiesFromEndpoint`,
      );
    }

    const alwaysIncluded = definition.always_include_properties === undefined
      ? []
      : stringArray(definition.always_include_properties, `${streamName} always_include_properties`);
    const selector = definition.property_selector === undefined || definition.property_selector === null
      ? undefined
      : asObject(definition.property_selector, `${streamName} property_selector`);
    const selectorTransformations = selector === undefined
      ? []
      : (() => {
        assertType(selector, 'JsonSchemaPropertySelector', `${streamName} property_selector`);
        return compileRecordTransformations(
          selector.transformations,
          `${streamName} property_selector`,
          config,
          this.customTransformationClasses,
          this.baseDirectory,
        );
      })();
    const chunking = definition.property_chunking === undefined || definition.property_chunking === null
      ? undefined
      : asObject(definition.property_chunking, `${streamName} property_chunking`);
    let propertyLimitType: 'characters' | 'property_count' | undefined;
    let propertyLimit: number | undefined;
    let mergeKey: string[] | undefined;
    if (chunking !== undefined) {
      assertType(chunking, 'PropertyChunking', `${streamName} property_chunking`);
      const rawLimitType = optionalString(chunking.property_limit_type, `${streamName} property_limit_type`);
      if (rawLimitType !== 'characters' && rawLimitType !== 'property_count') {
        throw new ConfigurationError(`${streamName} property_limit_type must be characters or property_count`);
      }
      propertyLimitType = rawLimitType;
      if (chunking.property_limit !== undefined && chunking.property_limit !== null) {
        propertyLimit = nonNegativeInteger(chunking.property_limit, 0, `${streamName} property_limit`);
      }
      const mergeStrategy = chunking.record_merge_strategy === undefined || chunking.record_merge_strategy === null
        ? undefined
        : asObject(chunking.record_merge_strategy, `${streamName} record_merge_strategy`);
      if (mergeStrategy === undefined) {
        mergeKey = ['id'];
      } else {
        assertType(mergeStrategy, 'GroupByKeyMergeStrategy', `${streamName} record_merge_strategy`);
        const mergeParameters = asObject(
          mergeStrategy.$parameters ?? mergeStrategy.parameters ?? {},
          `${streamName} record_merge_strategy $parameters`,
        );
        const resolvedKey = renderValue(mergeStrategy.key, { ...mergeParameters, config });
        mergeKey = typeof resolvedKey === 'string'
          ? [resolvedKey]
          : stringArray(resolvedKey, `${streamName} record_merge_strategy key`);
      }
    }

    let cachedProperties: string[] | undefined;
    return {
      ...(mergeKey === undefined ? {} : { mergeKey }),
      getPropertyChunks: async (context) => {
        let properties: string[];
        if (staticProperties !== undefined) {
          properties = [...staticProperties];
        } else {
          if (propertyStream === undefined) {
            throw new ConfigurationError(`${streamName} query property endpoint is not configured`);
          }
          if (cachedProperties === undefined) {
            const found: string[] = [];
            const path = propertyFieldPath.map((segment) => primitiveString(
              renderValue(segment, { ...propertyParameters, config: context.config }),
              `${streamName} property_field_path segment`,
            ));
            const endpointRecords = propertyStream.readRecords(
              context.client,
              context.config,
              {},
              context.authenticator,
              context.signal,
              'full_refresh',
              undefined,
              undefined,
              undefined,
              undefined,
              undefined,
              0,
              1,
              undefined,
              context.requestConcurrencyLimiter,
            );
            for await (const result of endpointRecords) {
              if (result.record === undefined) continue;
              const value = readPath(result.record, path);
              if (value === undefined || value === null) {
                throw new ConfigurationError(
                  `${streamName} property endpoint record is missing ${path.join('.')}`,
                );
              }
              found.push(primitiveString(value, `${streamName} property endpoint value`));
            }
            cachedProperties = found;
          }
          properties = [...cachedProperties];
        }

        let configuredProperties: Set<string> | undefined;
        if (selector !== undefined && context.configuredStream !== undefined) {
          const rawProperties = context.configuredStream.stream.json_schema.properties;
          let schemaProperties: JsonObject = isObject(rawProperties) ? structuredClone(rawProperties) : {};
          const selectorContext: HttpRequestContext = {
            config: context.config,
            streamState: {},
            currentState: {},
            pageNumber: 0,
            syncMode: 'full_refresh',
            ...(context.signal === undefined ? {} : { signal: context.signal }),
          };
          for (const transform of selectorTransformations) {
            schemaProperties = transform(schemaProperties, selectorContext);
          }
          configuredProperties = new Set(Object.keys(schemaProperties));
        }

        if (chunking === undefined) {
          if (configuredProperties !== undefined) {
            properties = properties.filter((field) => configuredProperties!.has(field));
          }
          return [[...alwaysIncluded, ...properties]];
        }
        if (propertyLimit === undefined || propertyLimit === 0) {
          return [[...properties, ...alwaysIncluded]];
        }

        const chunks: string[][] = [];
        let currentChunk = [...alwaysIncluded];
        let currentSize = 0;
        for (const field of properties) {
          if (configuredProperties !== undefined && !configuredProperties.has(field)) continue;
          const fieldSize = propertyLimitType === 'characters' ? field.length + 3 : 1;
          if (currentSize + fieldSize > propertyLimit) {
            chunks.push(currentChunk);
            currentChunk = [...alwaysIncluded];
            currentSize = 0;
          }
          currentChunk.push(field);
          currentSize += fieldSize;
        }
        chunks.push(currentChunk);
        return chunks;
      },
    };
  }

  private compileAsyncPartitionProvider(
    retriever: ManifestObject,
    partitioning: CompiledPartitionRouters | undefined,
    config: JsonObject,
    streamName: string,
    namespace: string | undefined,
  ): (context: HttpPartitionProviderContext) => AsyncIterable<HttpStreamSlice> {
    assertType(retriever, 'AsyncRetriever', `${streamName} retriever`);
    const compileRequester = (key: string): CompiledAsyncRequester | undefined => {
      const value = retriever[key];
      if (value === undefined || value === null) return undefined;
      const requester = asObject(resolveReferences(value, this.root), `${streamName} ${key}`);
      assertRequesterType(requester, `${streamName} ${key}`);
      return compileAsyncRequester(
        requester,
        config,
        streamName,
        key,
        this.root,
        this.getAuthenticator(
          streamName,
          namespace,
          resolveReferences(requester.authenticator, this.root),
          config,
          requester,
        ),
        this.customBackoffStrategyClasses,
        this.customErrorHandlerClasses,
        this.customRequesterClasses,
        this.baseDirectory,
      );
    };
    const creationRequester = compileRequester('creation_requester');
    const pollingRequester = compileRequester('polling_requester');
    const downloadTargetRequester = compileRequester('download_target_requester');
    const abortRequester = compileRequester('abort_requester');
    const deleteRequester = compileRequester('delete_requester');
    if (creationRequester === undefined || pollingRequester === undefined) {
      throw new ConfigurationError(`${streamName} AsyncRetriever requires creation_requester and polling_requester`);
    }
    const statusExtractor = compileRecordExtractor(
      resolveReferences(retriever.status_extractor, this.root),
      config,
      `${streamName} status`,
      this.customRecordExtractorClasses,
      this.baseDirectory,
    );
    const targetExtractor = retriever.download_target_extractor === undefined
      ? undefined
      : compileRecordExtractor(
        resolveReferences(retriever.download_target_extractor, this.root),
        config,
        `${streamName} download target`,
        this.customRecordExtractorClasses,
        this.baseDirectory,
      );
    const statusMap = compileAsyncStatusMap(retriever.status_mapping, streamName);
    const timeoutValue = renderConfiguredValue(retriever.polling_job_timeout ?? 60, config);
    const timeoutMinutes = typeof timeoutValue === 'string' && /^\d+$/u.test(timeoutValue.trim())
      ? Number(timeoutValue)
      : timeoutValue;
    const timeoutMs = positiveInteger(timeoutMinutes, `${streamName} polling_job_timeout`) * 60_000;
    const retryWaitValue = renderConfiguredValue(retriever.failed_retry_wait_time_in_seconds, config);
    const failedRetryWaitSeconds = retryWaitValue === undefined
      ? 0
      : positiveInteger(
        typeof retryWaitValue === 'string' && /^\d+$/u.test(retryWaitValue.trim())
          ? Number(retryWaitValue)
          : retryWaitValue,
        `${streamName} failed_retry_wait_time_in_seconds`,
      );
    const requestOptions = partitioning?.requestOptions ?? [];
    const baseSlices = (context: HttpPartitionProviderContext): AsyncIterable<HttpStreamSlice> => {
      if (partitioning?.partitionProvider !== undefined) return partitioning.partitionProvider(context);
      return (async function* () {
        for (const partition of partitioning?.partitions ?? [{}]) {
          yield { partition: structuredClone(partition) };
        }
      }());
    };

    return (providerContext) => (async function* () {
      for await (const baseSlice of baseSlices(providerContext)) {
        if (baseSlice.partition === undefined) {
          yield baseSlice;
          continue;
        }
        const baseRequestContext: HttpRequestContext = {
          config,
          streamState: {},
          currentState: {},
          streamPartition: structuredClone(baseSlice.partition),
          ...(baseSlice.extraFields === undefined ? {} : { streamExtraFields: structuredClone(baseSlice.extraFields) }),
          ...(baseSlice.cursorSlice === undefined ? {} : { cursorSlice: structuredClone(baseSlice.cursorSlice) }),
          ...(baseSlice.cursorRange === undefined ? {} : { cursorRange: { ...baseSlice.cursorRange } }),
          syncMode: providerContext.syncMode,
          pageNumber: 0,
          ...(providerContext.signal === undefined ? {} : { signal: providerContext.signal }),
          ...(providerContext.requestConcurrencyLimiter === undefined
            ? {}
            : { requestConcurrencyLimiter: providerContext.requestConcurrencyLimiter }),
        };
        let jobAttempt = 0;
        let creationResponse: unknown;
        let pollingResponse: unknown;
        let jobStatus: AsyncJobStatus = 'running';
        let cleanupJob: ((abort: boolean, downloadTarget?: unknown) => Promise<void>) | undefined;
        let handedOff = false;
        try {
          while (jobStatus !== 'completed' && jobStatus !== 'skipped') {
            jobAttempt += 1;
            if (jobAttempt > 3) {
              throw new ConfigurationError(`${streamName} async job failed after 3 attempts`);
            }
            pollingResponse = undefined;
            cleanupJob = undefined;
            try {
              creationResponse = await creationRequester.send(providerContext.client, baseRequestContext, requestOptions);
            } catch (error) {
              if (providerContext.signal?.aborted || jobAttempt === 3) throw error;
              continue;
            }
            jobStatus = 'running';
            const created = creationResponse;
            let cleanupPromise: Promise<void> | undefined;
            cleanupJob = (abort, downloadTarget) => {
              if (cleanupPromise !== undefined) return cleanupPromise;
              cleanupPromise = (async () => {
                const cleanupContext: HttpRequestContext = {
                  ...baseRequestContext,
                  creationResponse: created,
                  pollingResponse,
                  ...(downloadTarget === undefined ? {} : { downloadTarget }),
                };
                try {
                  if (abort) await abortRequester?.send(providerContext.client, {
                    ...cleanupContext,
                    signal: AbortSignal.timeout(30_000),
                  }, requestOptions);
                } finally {
                  await deleteRequester?.send(providerContext.client, {
                    ...cleanupContext,
                    signal: AbortSignal.timeout(30_000),
                  }, requestOptions);
                }
              })();
              return cleanupPromise;
            };
            const jobStartedAt = Date.now();
            while (jobStatus === 'running') {
              if (Date.now() - jobStartedAt >= timeoutMs) {
                jobStatus = 'timeout';
                break;
              }
              await waitForAsyncJob(providerContext.signal);
              if (Date.now() - jobStartedAt >= timeoutMs) {
                jobStatus = 'timeout';
                break;
              }
              pollingResponse = await pollingRequester.send(providerContext.client, {
                ...baseRequestContext,
                creationResponse,
                pollingResponse,
              }, requestOptions);
              const statusResult = await statusExtractor.extract(
                pollingResponse,
                undefined,
                { ...baseRequestContext, creationResponse, pollingResponse },
              );
              jobStatus = asyncJobStatus(statusResult.values, statusMap, streamName);
            }
            if (jobStatus === 'failed' || jobStatus === 'timeout') {
              await cleanupJob(jobStatus === 'timeout').catch(() => undefined);
              cleanupJob = undefined;
              if (jobStatus === 'failed' && failedRetryWaitSeconds > 0) {
                await waitForAsyncJob(providerContext.signal, failedRetryWaitSeconds * 1_000);
              }
            }
          }

          const cleanup = cleanupJob!;
          if (jobStatus === 'skipped') {
            await cleanup(false);
            await baseSlice.afterSlice?.();
            handedOff = true;
            if (baseSlice.dependencyState !== undefined) {
              yield { dependencyState: structuredClone(baseSlice.dependencyState) };
            }
            continue;
          }

          const targetResponse = downloadTargetRequester === undefined
            ? pollingResponse
            : await downloadTargetRequester.send(providerContext.client, {
              ...baseRequestContext,
              creationResponse,
              pollingResponse,
            }, requestOptions);
          const targetResult = targetExtractor === undefined
            ? undefined
            : await targetExtractor.extract(
              targetResponse,
              undefined,
              { ...baseRequestContext, creationResponse, pollingResponse },
            );
          const targets = targetResult?.values ?? [targetResponse];
          if (targets.length === 0) {
            await cleanup(false);
            await baseSlice.afterSlice?.();
            handedOff = true;
            if (baseSlice.dependencyState !== undefined) {
              yield { dependencyState: structuredClone(baseSlice.dependencyState) };
            }
            continue;
          }

          let abandoned = false;
          for (const [index, downloadTarget] of targets.entries()) {
            const isFinalTarget = index === targets.length - 1;
            handedOff = true;
            yield {
              partition: structuredClone(baseSlice.partition),
              ...(baseSlice.extraFields === undefined ? {} : { extraFields: structuredClone(baseSlice.extraFields) }),
              ...(baseSlice.cursorSlice === undefined ? {} : { cursorSlice: structuredClone(baseSlice.cursorSlice) }),
              ...(baseSlice.cursorRange === undefined ? {} : { cursorRange: { ...baseSlice.cursorRange } }),
              ...(baseSlice.dependencyState === undefined || index > 0
                ? {}
                : { dependencyState: structuredClone(baseSlice.dependencyState) }),
              creationResponse,
              pollingResponse,
              downloadTarget,
              onAbandon: async () => {
                if (abandoned) return;
                abandoned = true;
                try {
                  await cleanup(false, downloadTarget);
                } finally {
                  await baseSlice.onAbandon?.();
                }
              },
              ...(deleteRequester !== undefined || baseSlice.afterCheck !== undefined
                ? { afterCheck: async () => {
                  await baseSlice.afterCheck?.();
                  await cleanup(false, downloadTarget);
                } }
                : {}),
              ...(isFinalTarget && (deleteRequester !== undefined || baseSlice.afterSlice !== undefined)
                ? { afterSlice: async () => {
                  await cleanup(false, downloadTarget);
                  await baseSlice.afterSlice?.();
                } }
                : {}),
            };
          }
        } finally {
          if (!handedOff) {
            await cleanupJob?.(jobStatus === 'running' || jobStatus === 'timeout').catch(() => undefined);
            try {
              await baseSlice.onAbandon?.();
            } catch {
              // Preserve the original job failure or cancellation.
            }
          }
        }
      }
    }());
  }

  private configureApiBudget(configuration: JsonObject): void {
    const definition = this.root.api_budget;
    if (definition === undefined || definition === null) return;
    let budget = this.apiBudgets.get(configuration);
    if (budget === undefined) {
      budget = compileHttpApiBudget(resolveReferences(definition, this.root), configuration);
      this.apiBudgets.set(configuration, budget);
    }
    this.client.setApiBudget(configuration, budget);
  }

  private getAuthenticator(
    name: string,
    namespace: string | undefined,
    raw: unknown,
    configuration: JsonObject,
    requester?: ManifestObject,
  ): ManifestAuthenticator | undefined {
    if (raw === undefined || raw === null) return undefined;
    const selection = resolveSelectiveAuthenticator(raw, configuration, this.root, name);
    const shareRateLimitedAuthenticator = isObject(selection.definition)
      && selection.definition.type === 'RateLimitedMultipleTokenAuthenticator';
    const requesterContext = requester === undefined || shareRateLimitedAuthenticator ? null : {
      url_base: requester.url_base,
      parameters: requester.$parameters ?? requester.parameters,
    };
    const cacheKey = JSON.stringify([
      shareRateLimitedAuthenticator ? null : name,
      shareRateLimitedAuthenticator ? null : namespace ?? null,
      raw,
      requesterContext,
      selection.selectedKeys,
    ]);
    let authenticators = this.authenticators.get(configuration);
    if (authenticators === undefined) {
      authenticators = new Map();
      this.authenticators.set(configuration, authenticators);
    }
    if (authenticators.has(cacheKey)) return authenticators.get(cacheKey);
    const authenticator = compileAuthenticator(selection.definition, {
      client: this.client,
      root: this.root,
      streamName: name,
      configuration,
      baseDirectory: this.baseDirectory,
      customAuthenticatorClasses: this.customAuthenticatorClasses,
      customBackoffStrategyClasses: this.customBackoffStrategyClasses,
      customRequesterClasses: this.customRequesterClasses,
      customErrorHandlerClasses: this.customErrorHandlerClasses,
      ...(this.onOAuthTokenUpdated === undefined ? {} : { onOAuthTokenUpdated: this.onOAuthTokenUpdated }),
      ...(requester === undefined ? {} : { requester }),
    });
    authenticators.set(cacheKey, authenticator);
    return authenticator;
  }
}

type AsyncJobStatus = 'running' | 'completed' | 'failed' | 'timeout' | 'skipped';

interface AsyncJobStatusMap {
  running: string[];
  completed: string[];
  failed: string[];
  timeout: string[];
  skipped: string[];
}

interface CompiledAsyncRequester {
  sendResponse(
    client: HttpClient,
    context: HttpRequestContext,
    requestOptions: PartitionRequestOption[],
  ): Promise<Response>;
  send(
    client: HttpClient,
    context: HttpRequestContext,
    requestOptions: PartitionRequestOption[],
  ): Promise<unknown>;
}

interface CompiledCustomRequesterRequest {
  url: string | URL;
  method?: string;
  params?: Record<string, HttpRequestParameterValue>;
  headers?: HeadersInit;
  bodyData?: Record<string, HttpRequestParameterValue> | string;
  bodyJson?: JsonObject;
}

function compileCustomRequester(
  requester: ManifestObject,
  configuration: JsonObject,
  streamName: string,
  classes: ReadonlyMap<string, DeclarativeCustomRequesterConstructor>,
  baseDirectory: string,
  client?: HttpClient,
): DeclarativeCustomRequester | undefined {
  const type = optionalString(requester.type, `${streamName} requester type`)
    ?? (typeof requester.class_name === 'string' ? 'CustomRequester' : 'HttpRequester');
  if (type !== 'CustomRequester') return undefined;
  const className = requiredString(requester, 'class_name', `${streamName} requester`);
  const CustomRequester = classes.get(className);
  if (CustomRequester === undefined) {
    throw new ConfigurationError(`Custom requester class ${className} is not loaded`);
  }
  const parameters = asJsonObject(
    renderValue(requester.$parameters ?? requester.parameters ?? {}, { config: configuration }),
    `${streamName} CustomRequester parameters`,
  );
  const requesterScope = { config: configuration, ...parameters, parameters };
  const customRequester = new CustomRequester({
    parameters,
    configuration,
    streamName,
    baseDirectory,
    ...(requester.url === undefined
      ? {}
      : { url: requiredRenderedString(requester.url, requesterScope, `${streamName} CustomRequester url`) }),
    ...(requester.url_base === undefined
      ? {}
      : { urlBase: requiredRenderedString(requester.url_base, requesterScope, `${streamName} CustomRequester url_base`) }),
    ...(requester.path === undefined
      ? {}
      : { path: requiredRenderedString(requester.path, requesterScope, `${streamName} CustomRequester path`) }),
    ...(requester.http_method === undefined
      ? {}
      : { method: requiredRenderedString(requester.http_method, requesterScope, `${streamName} CustomRequester http_method`) }),
    ...(client === undefined ? {} : { client }),
  });
  if (typeof customRequester.getUrl !== 'function') {
    throw new ConfigurationError(`Custom requester class ${className} must implement getUrl`);
  }
  if (typeof customRequester.getRequestBodyData === 'function'
    && typeof customRequester.getRequestBodyJson === 'function') {
    throw new ConfigurationError(`${streamName} CustomRequester cannot define both getRequestBodyData and getRequestBodyJson`);
  }
  return customRequester;
}

function compileCustomRequesterRequestLoader(
  customRequester: DeclarativeCustomRequester | undefined,
  configuration: JsonObject,
  streamName: string,
): (context: HttpRequestContext) => Promise<CompiledCustomRequesterRequest | undefined> {
  const requests = new WeakMap<HttpRequestContext, Promise<CompiledCustomRequesterRequest>>();
  return (context) => {
    if (customRequester === undefined) return Promise.resolve(undefined);
    let request = requests.get(context);
    if (request === undefined) {
      const customContext: DeclarativeCustomRequesterContext = {
        ...context,
        configuration,
        streamName,
        streamSlice: streamSliceScope(context),
      };
      request = (async (): Promise<CompiledCustomRequesterRequest> => {
        const url = await customRequester.getUrl(customContext);
        if (typeof url !== 'string' && !(url instanceof URL)) {
          throw new ConfigurationError(`${streamName} CustomRequester getUrl must return a URL or string`);
        }
        const method = await customRequester.getMethod?.(customContext);
        if (method !== undefined && (typeof method !== 'string' || method.trim().length === 0)) {
          throw new ConfigurationError(`${streamName} CustomRequester getMethod must return a non-empty string`);
        }
        const params = await customRequester.getRequestParams?.(customContext);
        const headers = await customRequester.getRequestHeaders?.(customContext);
        const bodyData = await customRequester.getRequestBodyData?.(customContext);
        const bodyJson = await customRequester.getRequestBodyJson?.(customContext);
        if (bodyData !== undefined && bodyJson !== undefined) {
          throw new ConfigurationError(`${streamName} CustomRequester cannot return both form and JSON request bodies`);
        }
        if (params !== undefined) requestParameterRecord(params, `${streamName} CustomRequester request parameters`);
        if (headers !== undefined) new Headers(headers);
        if (bodyData !== undefined && typeof bodyData !== 'string') {
          requestParameterRecord(bodyData, `${streamName} CustomRequester request body data`);
        }
        if (bodyJson !== undefined) asJsonObject(bodyJson, `${streamName} CustomRequester request body JSON`);
        return {
          url,
          ...(method === undefined ? {} : { method }),
          ...(params === undefined ? {} : { params }),
          ...(headers === undefined ? {} : { headers }),
          ...(bodyData === undefined ? {} : { bodyData }),
          ...(bodyJson === undefined ? {} : { bodyJson }),
        };
      })();
      requests.set(context, request);
    }
    return request;
  };
}

interface CompiledHttpDecoder {
  decodeResponse?: (response: Response) => Promise<unknown>;
  streamResponse?: (response: Response) => AsyncIterable<unknown>;
}

function compileAsyncRequester(
  requester: ManifestObject,
  config: JsonObject,
  streamName: string,
  label: string,
  root: ManifestObject,
  authenticator: ManifestAuthenticator | undefined,
  customBackoffStrategyClasses: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>,
  customErrorHandlerClasses: ReadonlyMap<string, DeclarativeCustomErrorHandlerConstructor>,
  customRequesterClasses: ReadonlyMap<string, DeclarativeCustomRequesterConstructor>,
  baseDirectory: string,
  forceNoCache = false,
): CompiledAsyncRequester {
  assertRequesterType(requester, `${streamName} ${label}`);
  const plainTextRequestBody = isPlainTextRequesterBody(requester);
  requester = normalizeHttpRequesterBody(requester, `${streamName} ${label}`);
  const requesterTransportOptions = compileHttpRequesterTransportOptions(
    requester,
    config,
    `${streamName} ${label}`,
  );
  const useCache = requester.use_cache ?? false;
  if (typeof useCache !== 'boolean') {
    throw new ConfigurationError(`${streamName} ${label} use_cache must be a boolean`);
  }
  const errorHandler = compileHttpErrorHandler(
    requester.error_handler,
    config,
    streamName,
    root,
    customBackoffStrategyClasses,
    customErrorHandlerClasses,
    baseDirectory,
  );
  const customRequester = compileCustomRequester(
    requester,
    config,
    `${streamName} ${label}`,
    customRequesterClasses,
    baseDirectory,
  );
  const getCustomRequest = compileCustomRequesterRequestLoader(customRequester, config, `${streamName} ${label}`);
  const rawUrl = requester.url;
  const rawUrlBase = requester.url_base;
  const rawPath = requester.path;
  if (requester.request_body_json !== undefined && requester.request_body_data !== undefined) {
    throw new ConfigurationError(`${streamName} ${label} cannot define both request_body_json and request_body_data`);
  }
  if (authenticator?.requestBodyTarget === 'body_data'
    && (requester.request_body_json !== undefined || typeof customRequester?.getRequestBodyJson === 'function')) {
    throw new ConfigurationError(`${streamName} ${label} body_data authentication cannot be combined with request_body_json`);
  }
  if (authenticator?.requestBodyTarget === 'body_json'
    && (requester.request_body_data !== undefined || typeof customRequester?.getRequestBodyData === 'function')) {
    throw new ConfigurationError(`${streamName} ${label} body_json authentication cannot be combined with request_body_data`);
  }
  if (customRequester === undefined && typeof rawUrl !== 'string' && typeof rawUrlBase !== 'string') {
    throw new ConfigurationError(`${streamName} ${label} must define url or url_base`);
  }
  const sendResponse = async (
    client: HttpClient,
    context: HttpRequestContext,
    requestOptions: PartitionRequestOption[],
  ): Promise<Response> => {
      const scope = requestScope(config, context, requester.$parameters ?? requester.parameters);
      const customRequest = await getCustomRequest(context);
      let url: URL;
      if (customRequest !== undefined) {
        url = declarativeHttpUrl(
          customRequest.url instanceof URL ? customRequest.url.href : customRequest.url,
          undefined,
          `${streamName} ${label} CustomRequester url`,
        );
      } else if (typeof rawUrl === 'string') {
        url = declarativeHttpUrl(requiredRenderedString(rawUrl, scope, `${streamName} ${label} url`), undefined, `${streamName} ${label} url`);
      } else {
        const base = requiredRenderedString(rawUrlBase, scope, `${streamName} ${label} url_base`);
        const path = renderRequesterPath(rawPath, scope, `${streamName} ${label} path`);
        url = declarativeRequesterUrl(base, path, `${streamName} ${label}`);
      }

      const params = requestParameterRecord(
        renderValue(requester.request_parameters ?? {}, scope),
        `${streamName} ${label} request_parameters`,
      );
      const customParameterNames = new Set(Object.keys(customRequest?.params ?? {}));
      for (const [key, value] of Object.entries(customRequest?.params ?? {})) {
        if (Object.hasOwn(params, key)) {
          throw new ConfigurationError(`${streamName} ${label} CustomRequester request parameters conflict at ${key}`);
        }
        params[key] = value;
      }
      const authParams = await authenticator?.requestParams?.(config) ?? {};
      for (const key of Object.keys(authParams)) {
        if (customParameterNames.has(key)) {
          throw new ConfigurationError(`${streamName} ${label} CustomRequester request parameters conflict with authentication at ${key}`);
        }
      }
      Object.assign(params, authParams);
      const headers = new Headers(customRequest?.headers);
      const customHeaderNames = new Set([...headers.keys()]);
      for (const [key, value] of Object.entries(stringRecord(
        renderValue(requester.request_headers ?? {}, scope),
        `${streamName} ${label} request_headers`,
      ))) {
        if (headers.has(key)) {
          throw new ConfigurationError(`${streamName} ${label} CustomRequester request headers conflict at ${key}`);
        }
        headers.set(key, value);
      }
      for (const option of requestOptions) {
        const value = partitionValue(context, option.partitionField, streamName);
        if (value === undefined) continue;
        if (option.injectInto === 'header') {
          if (customHeaderNames.has(option.fieldName.toLowerCase())) {
            throw new ConfigurationError(`${streamName} ${label} CustomRequester request headers conflict with partition option ${option.fieldName}`);
          }
          headers.set(option.fieldName, String(value));
        } else if (option.injectInto === 'request_parameter') {
          if (customParameterNames.has(option.fieldName)) {
            throw new ConfigurationError(`${streamName} ${label} CustomRequester request parameters conflict with partition option ${option.fieldName}`);
          }
          params[option.fieldName] = value;
        }
      }
      for (const [key, value] of Object.entries(params)) {
        url.searchParams.delete(key);
        if (Array.isArray(value)) {
          for (const item of value) url.searchParams.append(key, String(item));
        } else {
          url.searchParams.set(key, String(value));
        }
      }

      if (customRequest?.bodyData !== undefined && requester.request_body_data !== undefined) {
        throw new ConfigurationError(`${streamName} ${label} CustomRequester form body conflicts with request_body_data`);
      }
      if (customRequest?.bodyJson !== undefined && requester.request_body_json !== undefined) {
        throw new ConfigurationError(`${streamName} ${label} CustomRequester JSON body conflicts with request_body_json`);
      }
      const customBodyData = customRequest?.bodyData;
      const customBodyJson = customRequest?.bodyJson;
      const requestBodyData = customBodyData ?? requester.request_body_data;
      const requestBodyJson = customBodyJson ?? requester.request_body_json;
      let body: string | JsonObject | undefined;
      const useFormBody = requestBodyData !== undefined
        || authenticator?.requestBodyTarget === 'body_data'
        || requestOptions.some((option) => option.injectInto === 'body_data');
      const useJsonBody = requestBodyJson !== undefined
        || authenticator?.requestBodyTarget === 'body_json'
        || requestOptions.some((option) => option.injectInto === 'body_json');
      if (useFormBody && useJsonBody) {
        throw new ConfigurationError(`${streamName} ${label} form and JSON body options cannot be combined`);
      }
      if (useFormBody) {
        const renderedBodyData = customBodyData !== undefined
          ? customBodyData
          : renderRequesterBodyData(
            plainTextRequestBody,
            requestBodyData ?? {},
            scope,
            `${streamName} ${label}`,
          );
        const authenticatorBodyData = await authenticator?.requestBodyData?.(config) ?? {};
        if (plainTextRequestBody) {
          if (authenticator?.requestBodyTarget === 'body_data'
            || Object.keys(authenticatorBodyData).length > 0
            || requestOptions.some((option) => option.injectInto === 'body_data')) {
            throw new ConfigurationError(`${streamName} ${label} RequestBodyPlainText cannot be combined with form body options`);
          }
          body = renderedBodyData as string;
        } else if (typeof renderedBodyData === 'string' && Object.keys(authenticatorBodyData).length === 0) {
          body = renderedBodyData;
        } else {
          const form = encodeFormBody(renderedBodyData, `${streamName} ${label} request_body_data`);
          for (const option of requestOptions) {
            if (option.injectInto !== 'body_data') continue;
            const value = partitionValue(context, option.partitionField, streamName);
            if (value !== undefined) form.set(option.fieldName, String(value));
          }
          for (const [key, value] of Object.entries(authenticatorBodyData)) form.set(key, value);
          body = form.toString();
          if (!headers.has('content-type')) headers.set('content-type', 'application/x-www-form-urlencoded');
        }
      } else if (useJsonBody) {
        let jsonBody = asJsonObject(
          customBodyJson !== undefined
            ? customBodyJson
            : renderJinjaMapping(requestBodyJson ?? {}, scope),
          `${streamName} ${label} request_body_json`,
        );
        for (const option of requestOptions) {
          if (option.injectInto !== 'body_json') continue;
          const value = partitionValue(context, option.partitionField, streamName);
          if (value !== undefined) jsonBody = writeRecordPath(jsonBody, option.fieldPath ?? [option.fieldName], value);
        }
        const authInjection = await authenticator?.requestBodyJson?.(config);
        if (authInjection !== undefined) {
          jsonBody = writeJwtJsonPath(jsonBody, authInjection.fieldPath, authInjection.value);
        }
        body = jsonBody;
        if (!headers.has('content-type')) headers.set('content-type', 'application/json');
      }
      const method = customRequest?.method
        ?? optionalString(requester.http_method, `${streamName} ${label} http_method`)
        ?? 'GET';
      const result = await client.sendWithResult(url, {
        method,
        headers,
        ...(body === undefined ? {} : { body: typeof body === 'string' ? body : JSON.stringify(body) }),
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      }, {
        retryable: method.toUpperCase() === 'GET' || method.toUpperCase() === 'HEAD',
        useCache: forceNoCache ? false : useCache,
        cacheScope: JSON.stringify([streamName, label, config]),
        errorHandler,
        context,
        ...(context.requestConcurrencyLimiter === undefined
          ? {}
          : { concurrencyLimiter: context.requestConcurrencyLimiter }),
        ...requesterTransportOptions,
        ...(authenticator === undefined ? {} : {
          prepareAttempt: async (input, init) => {
            const attemptInit = { ...init, headers: new Headers(init.headers) };
            const headersBeforeAuthentication = new Headers(attemptInit.headers);
            const prepared = await authenticator.prepareAttempt?.(input, attemptInit, config, context);
            if (prepared === undefined) await authenticator.apply(attemptInit.headers as Headers, config);
            const finalInit = prepared ?? attemptInit;
            const finalHeaders = new Headers(finalInit.headers);
            for (const key of customHeaderNames) {
              if (headersBeforeAuthentication.get(key) !== finalHeaders.get(key)) {
                throw new ConfigurationError(`${streamName} ${label} CustomRequester request headers conflict with authentication at ${key}`);
              }
            }
            return prepared ?? attemptInit;
          },
          ...(authenticator.observeResponse === undefined ? {} : {
            observeResponse: (input, init, response) => (
              authenticator.observeResponse!(input, init, response, context)
            ),
          }),
          ...(authenticator.retryWithoutBackoff === undefined ? {} : {
            retryWithoutBackoff: (input, init, response) => (
              authenticator.retryWithoutBackoff!(input, init, response, context)
            ),
          }),
        }),
      });
      if (result.ignored) {
        throw new ConfigurationError(`${streamName} ${label} response was ignored by its error handler`);
      }
      return result.response;
  };
  return {
    sendResponse,
    async send(client, context, requestOptions) {
      return parseAsyncJsonResponse(
        await sendResponse(client, context, requestOptions),
        `${streamName} ${label}`,
      );
    },
  };
}

function compileAsyncStatusMap(value: unknown, streamName: string): AsyncJobStatusMap {
  const mapping = asObject(value, `${streamName} status_mapping`);
  const result: AsyncJobStatusMap = {
    running: stringArray(mapping.running, `${streamName} status_mapping.running`),
    completed: stringArray(mapping.completed, `${streamName} status_mapping.completed`),
    failed: stringArray(mapping.failed, `${streamName} status_mapping.failed`),
    timeout: stringArray(mapping.timeout, `${streamName} status_mapping.timeout`),
    skipped: stringArray(mapping.skipped ?? [], `${streamName} status_mapping.skipped`),
  };
  const seen = new Map<string, AsyncJobStatus>();
  for (const status of ['running', 'completed', 'failed', 'timeout', 'skipped'] as const) {
    for (const value of result[status]) {
      const normalized = value.trim().toLowerCase();
      if (normalized.length === 0) throw new ConfigurationError(`${streamName} status_mapping values must not be empty`);
      const previous = seen.get(normalized);
      if (previous !== undefined) {
        throw new ConfigurationError(`${streamName} status ${value} is mapped to both ${previous} and ${status}`);
      }
      seen.set(normalized, status);
    }
  }
  return result;
}

function asyncJobStatus(values: unknown[], mapping: AsyncJobStatusMap, streamName: string): AsyncJobStatus {
  const statusValue = values.find((value) => value !== undefined && value !== null);
  if (statusValue === undefined) throw new ConfigurationError(`${streamName} status_extractor returned no status`);
  const normalized = primitiveString(statusValue, `${streamName} async job status`).trim().toLowerCase();
  for (const status of ['running', 'completed', 'failed', 'timeout', 'skipped'] as const) {
    if (mapping[status].some((candidate) => candidate.trim().toLowerCase() === normalized)) return status;
  }
  throw new ConfigurationError(`${streamName} returned unmapped async job status ${normalized}`);
}

function compileHttpDecoder(
  value: unknown,
  config: JsonObject,
  streamName: string,
  decoderLabel: string,
  customClasses: ReadonlyMap<string, DeclarativeCustomDecoderConstructor>,
  baseDirectory: string,
): CompiledHttpDecoder | undefined {
  if (value === undefined || value === null) return undefined;
  const decoder = asObject(value, `${streamName} ${decoderLabel}`);
  const type = optionalString(decoder.type, `${streamName} ${decoderLabel} type`);
  if (type === 'JsonDecoder') {
    return { decodeResponse: async (response) => parseAsyncJsonResponse(response, `${streamName} ${decoderLabel}`) };
  }
  if (type === 'XmlDecoder') {
    const xmlParser = new XMLParser({
      attributeNamePrefix: '@',
      ignoreAttributes: false,
      textNodeName: '#text',
      parseTagValue: false,
      parseAttributeValue: false,
      trimValues: true,
      removeNSPrefix: false,
    });
    return {
      decodeResponse: async (response) => {
        const xml = await response.text();
        if (xml.trim().length === 0) return {};
        try {
          if (XMLValidator.validate(xml) !== true) return {};
          const decoded: unknown = xmlParser.parse(xml);
          return isObject(decoded) ? decoded : {};
        } catch {
          return {};
        }
      },
    };
  }
  if (type === 'CustomDecoder') {
    const className = requiredString(decoder, 'class_name', `${streamName} ${decoderLabel} CustomDecoder`);
    const CustomDecoder = customClasses.get(className);
    if (CustomDecoder === undefined) {
      throw new ConfigurationError(`Custom decoder class ${className} is not loaded`);
    }
    const parameters = asJsonObject(
      renderValue(decoder.$parameters ?? decoder.parameters ?? {}, { config }),
      `${streamName} ${decoderLabel} CustomDecoder parameters`,
    );
    const customDecoder = new CustomDecoder({ parameters, configuration: config, streamName, baseDirectory });
    if (typeof customDecoder.decode !== 'function') {
      throw new ConfigurationError(`Custom decoder class ${className} must implement decode`);
    }
    const streamResponse = customDecoder.isStreamResponse?.() ?? false;
    if (typeof streamResponse !== 'boolean') {
      throw new ConfigurationError(`${streamName} ${decoderLabel} CustomDecoder isStreamResponse must return a boolean`);
    }
    return streamResponse
      ? { streamResponse: (response) => iterateDeclarativeIterable(customDecoder.decode(response), `${streamName} ${decoderLabel} CustomDecoder result`) }
      : { decodeResponse: async (response) => collectDeclarativeIterable(await customDecoder.decode(response), `${streamName} ${decoderLabel} CustomDecoder result`) };
  }
  if (type === 'JsonItemsDecoder') {
    const itemsPath = requiredRenderedString(decoder.items_path, { config }, `${streamName} JsonItemsDecoder items_path`);
    const encodingValue = renderConfiguredValue(decoder.encoding ?? 'utf-8', config);
    const encoding = typeof encodingValue === 'string' ? encodingValue : String(encodingValue);
    try {
      new TextDecoder(encoding);
    } catch (error) {
      throw new ConfigurationError(`${streamName} JsonItemsDecoder encoding ${encoding} is not supported`, { cause: error });
    }
    return {
      decodeResponse: async (response) => {
        const body = await parseJsonItemsResponse(response, encoding, streamName);
        return {
          [jsonItemsResponseTag]: true,
          body,
          items: extractJsonItems(body, itemsPath, streamName),
        } satisfies JsonItemsResponse;
      },
      streamResponse: (response) => streamJsonItems(response, itemsPath, encoding, streamName),
    };
  }
  if (type === 'JsonlDecoder') {
    return { decodeResponse: async (response) => {
      const text = await readJsonText(response, `${streamName} JSONL response`);
      const records: unknown[] = [];
      for (const [index, line] of text.split(/\r?\n/u).entries()) {
        if (line.trim().length === 0) continue;
        try {
          records.push(parseJsonWithNumberFidelity(line));
        } catch (error) {
          if (error instanceof JsonNumberPrecisionError) {
            throw new ConfigurationError(`${streamName} JSONL response line ${index + 1}: ${error.message}`, { cause: error });
          }
          throw new ConfigurationError(`${streamName} JSONL response line ${index + 1} was not valid JSON`, { cause: error });
        }
      }
      return records;
    } };
  }
  if (type === 'IterableDecoder') {
    return {
      decodeResponse: async (response) => {
        let text: string;
        try {
          text = new TextDecoder('utf-8', { fatal: true }).decode(await response.arrayBuffer());
        } catch (error) {
          throw new ConfigurationError(`${streamName} IterableDecoder response was not valid UTF-8`, { cause: error });
        }
        return parseIterableLines(text);
      },
      streamResponse: (response) => streamIterableLines(response, streamName),
    };
  }
  if (type === 'GzipDecoder') {
    const innerDecoder = compileHttpDecoder(
      decoder.decoder,
      config,
      streamName,
      `${decoderLabel} GzipDecoder`,
      customClasses,
      baseDirectory,
    );
    if (innerDecoder === undefined) throw new ConfigurationError(`${streamName} GzipDecoder requires a decoder`);
    if (innerDecoder.streamResponse === undefined && innerDecoder.decodeResponse === undefined) {
      throw new ConfigurationError(`${streamName} GzipDecoder needs a supported inner decoder`);
    }
    return {
      ...(innerDecoder.streamResponse === undefined ? {} : {
        streamResponse: (response: Response) => innerDecoder.streamResponse!(decompressGzipStream(response, streamName)),
      }),
      ...(innerDecoder.decodeResponse === undefined ? {} : {
        decodeResponse: async (response: Response) => {
          let decompressed: Buffer;
          try {
            decompressed = gunzipSync(Buffer.from(await response.arrayBuffer()));
          } catch (error) {
            throw new ConfigurationError(`${streamName} gzip response could not be decompressed`, { cause: error });
          }
          return innerDecoder.decodeResponse!(new Response(new Uint8Array(decompressed)));
        },
      }),
    };
  }
  if (type === 'ZipfileDecoder') {
    const parserDefinition = asObject(decoder.decoder, `${streamName} ZipfileDecoder decoder`);
    const parserType = optionalString(parserDefinition.type, `${streamName} ZipfileDecoder decoder type`);
    if (!['CsvDecoder', 'GzipDecoder', 'JsonDecoder', 'JsonItemsDecoder', 'JsonlDecoder'].includes(String(parserType))) {
      throw new ConfigurationError(`${streamName} ZipfileDecoder decoder type ${String(parserType)} is not supported`);
    }
    const fileDecoder = compileHttpDecoder(
      parserDefinition,
      config,
      streamName,
      `${decoderLabel} ZipfileDecoder decoder`,
      customClasses,
      baseDirectory,
    );
    const decodeFileResponse = fileDecoder?.decodeResponse;
    if (decodeFileResponse === undefined) {
      throw new ConfigurationError(`${streamName} ZipfileDecoder requires a buffered file decoder`);
    }
    const renderedLimit = renderValue(decoder.max_uncompressed_size_bytes ?? 1_073_741_824, { config });
    const maxUncompressedSize = positiveInteger(
      typeof renderedLimit === 'string' && renderedLimit.trim().length > 0
        ? Number(renderedLimit.trim())
        : renderedLimit,
      `${streamName} ZipfileDecoder max_uncompressed_size_bytes`,
    );
    return {
      decodeResponse: async (response) => {
        let files: Record<string, Uint8Array>;
        let sizeLimitExceeded = false;
        let unsafeEntryName = false;
        let totalUncompressedSize = 0;
        try {
          const archive = new Uint8Array(await response.arrayBuffer());
          files = unzipSync(archive, {
            filter: (file) => {
              if (file.name.endsWith('/')) return false;
              if (file.name === '__proto__') {
                unsafeEntryName = true;
                return false;
              }
              if (!Number.isSafeInteger(file.originalSize)
                || file.originalSize < 0
                || file.originalSize > maxUncompressedSize - totalUncompressedSize) {
                sizeLimitExceeded = true;
                return false;
              }
              totalUncompressedSize += file.originalSize;
              return true;
            },
          });
        } catch (error) {
          throw new ConfigurationError(`${streamName} ZipfileDecoder response could not be unpacked`, { cause: error });
        }
        if (unsafeEntryName) {
          throw new ConfigurationError(`${streamName} ZipfileDecoder contains an unsupported entry name`);
        }
        if (sizeLimitExceeded) {
          throw new ConfigurationError(
            `${streamName} ZipfileDecoder exceeds max_uncompressed_size_bytes (${maxUncompressedSize})`,
          );
        }

        const records: unknown[] = [];
        const decodedBodies: unknown[] = [];
        let containsJsonItemsResponse = false;
        for (const [fileName, contents] of Object.entries(files)) {
          try {
            const decoded = await decodeFileResponse(new Response(contents.slice().buffer as ArrayBuffer));
            if (isJsonItemsResponse(decoded)) {
              containsJsonItemsResponse = true;
              decodedBodies.push(decoded.body);
              for (const item of decoded.items) records.push(item);
            } else if (Array.isArray(decoded)) {
              for (const item of decoded) records.push(item);
            } else if (decoded !== undefined && decoded !== null) {
              records.push(decoded);
            }
          } catch (error) {
            throw new ConfigurationError(
              `${streamName} ZipfileDecoder could not decode ${fileName}`,
              { cause: error },
            );
          }
        }
        if (containsJsonItemsResponse) {
          return {
            [jsonItemsResponseTag]: true,
            body: decodedBodies,
            items: records,
          } satisfies JsonItemsResponse;
        }
        return records;
      },
    };
  }
  if (type !== 'CsvDecoder') {
    throw new ConfigurationError(`${streamName} ${decoderLabel} type ${String(type)} is not supported`);
  }
  const renderedDelimiter = renderConfiguredValue(decoder.delimiter ?? ',', config);
  const delimiter = typeof renderedDelimiter === 'string' ? renderedDelimiter : String(renderedDelimiter);
  if ([...delimiter].length !== 1) {
    throw new ConfigurationError(`${streamName} CsvDecoder delimiter must be one character`);
  }
  const encodingValue = renderConfiguredValue(decoder.encoding ?? 'utf-8', config);
  const encoding = typeof encodingValue === 'string' ? encodingValue : String(encodingValue);
  const renderedNullValues = renderConfiguredValue(decoder.set_values_to_none ?? [], config);
  const nullValues = new Set(stringArray(renderedNullValues, `${streamName} CsvDecoder set_values_to_none`));
  return { decodeResponse: async (response) => {
    let text: string;
    try {
      text = new TextDecoder(encoding).decode(await response.arrayBuffer());
    } catch (error) {
      throw new ConfigurationError(`${streamName} CSV response could not be decoded as ${encoding}`, { cause: error });
    }
    const rows = parseCsv(text.replace(/^\uFEFF/u, ''), delimiter, streamName);
    if (rows.length === 0) return [];
    const headers = rows[0]!;
    return rows.slice(1).map((row, rowIndex) => {
      const record: JsonObject = {};
      for (const [columnIndex, header] of headers.entries()) {
        const value = row[columnIndex];
        Object.defineProperty(record, header, {
          value: value === undefined || nullValues.has(value) ? null : value,
          enumerable: true,
          configurable: true,
          writable: true,
        });
      }
      if (row.length > headers.length) {
        throw new ConfigurationError(`${streamName} CSV row ${rowIndex + 2} has more values than its header`);
      }
      return record;
    });
  } };
}

async function parseJsonItemsResponse(response: Response, encoding: string, streamName: string): Promise<unknown> {
  let text: string;
  try {
    text = new TextDecoder(encoding, { fatal: true }).decode(await response.arrayBuffer());
  } catch (error) {
    throw new ConfigurationError(`${streamName} JsonItemsDecoder could not decode response bytes`, { cause: error });
  }
  if (text.length === 0) return null;
  try {
    return parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new ConfigurationError(`${streamName} JsonItemsDecoder: ${error.message}`, { cause: error });
    }
    throw new ConfigurationError(`${streamName} download response was not valid JSON`, { cause: error });
  }
}

function isJsonItemsResponse(value: unknown): value is JsonItemsResponse {
  return isObject(value)
    && Object.hasOwn(value, jsonItemsResponseTag)
    && Reflect.get(value, jsonItemsResponseTag) === true;
}

function extractJsonItems(body: unknown, itemsPath: string, streamName: string): unknown[] {
  let value = body;
  for (const segment of itemsPath.split('.')) {
    if (Array.isArray(value)) {
      const index = arrayIndex(segment);
      if (index === undefined || !Object.hasOwn(value, index)) {
        throw new ConfigurationError(`${streamName} JsonItemsDecoder items_path ${itemsPath} did not resolve`);
      }
      value = value[index];
    } else if (isObject(value) && Object.hasOwn(value, segment)) {
      value = value[segment];
    } else {
      throw new ConfigurationError(`${streamName} JsonItemsDecoder items_path ${itemsPath} did not resolve`);
    }
  }
  if (!Array.isArray(value)) {
    throw new ConfigurationError(`${streamName} JsonItemsDecoder items_path ${itemsPath} must resolve to an array`);
  }
  return ownArrayValues(value);
}

async function* streamJsonItems(
  response: Response,
  itemsPath: string,
  encoding: string,
  streamName: string,
): AsyncGenerator<unknown> {
  if (response.body === null) throw new ConfigurationError(`${streamName} JsonItemsDecoder response has no body`);
  const itemPath = new RegExp(`^${escapeRegExp(itemsPath)}\\.\\d+$`, 'u');
  let decoded: ReadableStream<string>;
  try {
    decoded = response.body.pipeThrough(new TextDecoderStream(encoding, { fatal: true }));
  } catch (error) {
    throw new ConfigurationError(`${streamName} JsonItemsDecoder could not decode response bytes`, { cause: error });
  }
  try {
    const values = decoded
      .pipeThrough(parser.asWebStream({ maxDepth: 1024 }))
      .pipeThrough(pick.asWebStream({ filter: itemPath, maxDepth: 1024 }))
      .pipeThrough(jsonNumberFidelityTransform())
      .pipeThrough(streamValues.asWebStream()) as ReadableStream<{ value: unknown }>;
    for await (const item of values) yield item.value;
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new ConfigurationError(`${streamName} JsonItemsDecoder: ${error.message}`, { cause: error });
    }
    if (error instanceof ConfigurationError
      || error instanceof Error && (error.name === 'AbortError' || error.name === 'TimeoutError')) {
      throw error;
    }
    throw new ConfigurationError(`${streamName} JsonItemsDecoder could not stream items from ${itemsPath}`, { cause: error });
  }
}

function parseIterableLines(text: string): JsonObject[] {
  if (text.length === 0) return [];
  const lines: string[] = text.split(/\r\n|\r|\n/u);
  if (/[\r\n]$/u.test(text)) lines.pop();
  return lines.map((record) => ({ record }));
}

async function* streamIterableLines(response: Response, streamName: string): AsyncGenerator<unknown> {
  if (response.body === null) return;
  let decoded: ReadableStream<string>;
  try {
    decoded = response.body.pipeThrough(new TextDecoderStream('utf-8', { fatal: true }));
  } catch (error) {
    throw new ConfigurationError(`${streamName} IterableDecoder could not decode response bytes`, { cause: error });
  }

  let pending = '';
  let skipLeadingLineFeed = false;
  try {
    for await (const chunk of decoded) {
      let start = 0;
      let index = 0;
      if (skipLeadingLineFeed && chunk.startsWith('\n')) start = 1;
      skipLeadingLineFeed = false;
      for (index = start; index < chunk.length; index += 1) {
        const character = chunk[index];
        if (character === '\n') {
          yield { record: pending + chunk.slice(start, index) };
          pending = '';
          start = index + 1;
        } else if (character === '\r') {
          yield { record: pending + chunk.slice(start, index) };
          pending = '';
          if (chunk[index + 1] === '\n') index += 1;
          else if (index === chunk.length - 1) skipLeadingLineFeed = true;
          start = index + 1;
        }
      }
      pending += chunk.slice(start);
    }
    if (pending.length > 0) yield { record: pending };
  } catch (error) {
    if (error instanceof Error && (error.name === 'AbortError' || error.name === 'TimeoutError')) throw error;
    throw new ConfigurationError(`${streamName} IterableDecoder response could not be decoded`, { cause: error });
  }
}

function decompressGzipStream(response: Response, streamName: string): Response {
  if (response.body === null) throw new ConfigurationError(`${streamName} gzip response has no body`);
  try {
    const source = Readable.fromWeb(response.body as unknown as NodeWebReadableStream);
    const decompressed = source.pipe(createGunzip());
    return new Response(Readable.toWeb(decompressed) as ReadableStream<Uint8Array>);
  } catch (error) {
    throw new ConfigurationError(`${streamName} gzip response could not be decompressed`, { cause: error });
  }
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
}

const responseToFileDefaultNaValues = new Set([
  '#N/A',
  '#N/A N/A',
  '#NA',
  '-1.#IND',
  '-1.#QNAN',
  '-NaN',
  '-nan',
  '1.#IND',
  '1.#QNAN',
  '<NA>',
  'N/A',
  'NA',
  'NULL',
  'NaN',
  'None',
  'n/a',
  'nan',
  'null',
]);

async function* streamResponseToFileCsv(
  response: Response,
  preserveNaValues: boolean,
  streamName: string,
): AsyncGenerator<JsonObject> {
  if (response.body === null) return;
  const contentType = response.headers.get('content-type') ?? '';
  const charset = /(?:^|;)\s*charset\s*=\s*(?:"([^"]+)"|'([^']+)'|([^;\s]+))/iu.exec(contentType);
  const encoding = charset?.[1] ?? charset?.[2] ?? charset?.[3] ?? 'utf-8';
  let decoder: TextDecoder;
  try {
    decoder = new TextDecoder(encoding);
  } catch (error) {
    throw new ConfigurationError(streamName + ' ResponseToFileExtractor encoding ' + encoding + ' is not supported', { cause: error });
  }

  const reader = response.body.getReader();
  let row: string[] = [];
  let field = '';
  let quoted = false;
  let quotePending = false;
  let skipLineFeed = false;
  let rowHadQuotes = false;
  let firstCharacter = true;
  let completed = false;
  let headers: string[] | undefined;
  const parseText = async function* (text: string): AsyncGenerator<string[]> {
    for (let index = 0; index < text.length; index += 1) {
      const character = text[index]!;
      if (firstCharacter) {
        firstCharacter = false;
        if (character === '\uFEFF') continue;
      }
      if (skipLineFeed) {
        skipLineFeed = false;
        if (character === '\n') continue;
      }
      if (quoted && quotePending) {
        quotePending = false;
        if (character === '\"') {
          field += '\"';
          continue;
        }
        quoted = false;
        index -= 1;
        continue;
      }
      if (quoted) {
        if (character === '\"') quotePending = true;
        else field += character;
        continue;
      }
      if (character === '\"' && field.length === 0) {
        quoted = true;
        rowHadQuotes = true;
      } else if (character === ',') {
        row.push(field);
        field = '';
      } else if (character === '\n' || character === '\r') {
        const blankLine = row.length === 0 && field.length === 0 && !rowHadQuotes;
        if (!blankLine) row.push(field);
        const completedRow = blankLine ? [] : row;
        row = [];
        field = '';
        rowHadQuotes = false;
        if (character === '\r') skipLineFeed = true;
        if (!blankLine) yield completedRow;
      } else {
        field += character;
      }
    }
  };

  const headerNames = (values: string[]): string[] => {
    const seen = new Set<string>();
    return values.map((value, index) => {
      const base = value.length === 0 ? 'Unnamed: ' + index : value;
      let candidate = base;
      let suffix = 1;
      while (seen.has(candidate)) candidate = base + '.' + suffix++;
      seen.add(candidate);
      return candidate;
    });
  };
  const makeRecord = (values: string[]): JsonObject => {
    const record: JsonObject = {};
    for (const [index, name] of (headers ?? []).entries()) {
      const value = values[index] ?? '';
      setJsonObjectField(record, name, value.length === 0 || !preserveNaValues && responseToFileDefaultNaValues.has(value)
        ? null
        : value);
    }
    if (values.length > (headers?.length ?? 0)) {
      throw new ConfigurationError(streamName + ' ResponseToFileExtractor CSV row has more values than its header');
    }
    return record;
  };

  const emitRow = async function* (values: string[]): AsyncGenerator<JsonObject> {
    if (headers === undefined) {
      headers = headerNames(values);
      return;
    }
    yield makeRecord(values);
  };

  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      const text = decoder.decode(next.value, { stream: true });
      for await (const values of parseText(text)) yield* emitRow(values);
    }
    const finalText = decoder.decode();
    for await (const values of parseText(finalText)) yield* emitRow(values);
    if (quotePending) {
      quotePending = false;
      quoted = false;
    }
    if (quoted) {
      throw new ConfigurationError(streamName + ' ResponseToFileExtractor CSV contains an unclosed quoted field');
    }
    if (field.length > 0 || row.length > 0 || rowHadQuotes) {
      row.push(field);
      yield* emitRow(row);
    }
    completed = true;
  } catch (error) {
    await reader.cancel(error).catch(() => undefined);
    throw error;
  } finally {
    if (!completed) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function parseCsv(text: string, delimiter: string, streamName: string): string[][] {
  if (text.length === 0) return [];
  const rows: string[][] = [];
  let row: string[] = [];
  let field = '';
  let quoted = false;
  for (let index = 0; index < text.length; index += 1) {
    const character = text[index]!;
    if (quoted) {
      if (character === '"' && text[index + 1] === '"') {
        field += '"';
        index += 1;
      } else if (character === '"') {
        quoted = false;
      } else {
        field += character;
      }
      continue;
    }
    if (character === '"' && field.length === 0) {
      quoted = true;
    } else if (character === delimiter) {
      row.push(field);
      field = '';
    } else if (character === '\n' || character === '\r') {
      row.push(field);
      rows.push(row);
      row = [];
      field = '';
      if (character === '\r' && text[index + 1] === '\n') index += 1;
    } else {
      field += character;
    }
  }
  if (quoted) throw new ConfigurationError(`${streamName} CSV response contains an unclosed quoted field`);
  if (field.length > 0 || row.length > 0) {
    row.push(field);
    rows.push(row);
  }
  return rows;
}

async function parseAsyncJsonResponse(response: Response, name: string): Promise<unknown> {
  const text = await readJsonText(response, `${name} response`);
  if (text.length === 0) return null;
  try {
    return parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new ConfigurationError(`${name}: ${error.message}`, { cause: error });
    }
    throw new ConfigurationError(`${name} response was not valid JSON`, { cause: error });
  }
}

async function waitForAsyncJob(signal?: AbortSignal, milliseconds = 5_000): Promise<void> {
  if (signal?.aborted) throw signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
  if (milliseconds <= 0) return;
  await new Promise<void>((resolvePromise, rejectPromise) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const onAbort = (): void => {
      if (timer !== undefined) clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      rejectPromise(signal?.reason ?? new DOMException('The operation was aborted', 'AbortError'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) {
      onAbort();
      return;
    }
    timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolvePromise();
    }, milliseconds);
  });
}

export async function loadDeclarativeSource(
  path: string,
  options: { onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback; client?: HttpClient } = {},
): Promise<DeclarativeManifestSource> {
  const manifestPath = resolve(path);
  const manifest = await readFile(manifestPath, 'utf8');
  return loadDeclarativeSourceFromManifest(manifest, { baseDirectory: dirname(manifestPath), ...options });
}

export async function loadDeclarativeSourceFromManifest(
  manifest: unknown,
  options: { baseDirectory?: string; onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback; client?: HttpClient } = {},
): Promise<DeclarativeManifestSource> {
  const baseDirectory = resolve(options.baseDirectory ?? process.cwd());
  const parsedManifest = typeof manifest === 'string'
    ? parseManifest(manifest)
    : asObject(manifest, 'Manifest');
  const resolvedComponents = manifestConnectorComponents(parsedManifest);
  const preparedComponents = resolvedComponents.map((value) => propagateManifestComponentDefaults(
    value,
    'DeclarativeSource.streams',
    {},
    false,
  ));
  const customAuthenticatorClasses = await loadCustomAuthenticatorClasses(resolvedComponents, baseDirectory);
  const customTransformationClasses = await loadCustomTransformationClasses(preparedComponents, baseDirectory);
  const customRecordExtractorClasses = await loadCustomManifestClasses<DeclarativeCustomRecordExtractorConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomRecordExtractor',
    'Custom record extractor',
  );
  const customRecordFilterClasses = await loadCustomManifestClasses<DeclarativeCustomRecordFilterConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomRecordFilter',
    'Custom record filter',
  );
  const customSchemaLoaderClasses = await loadCustomManifestClasses<DeclarativeCustomSchemaLoaderConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomSchemaLoader',
    'Custom schema loader',
  );
  const customConfigTransformationClasses = await loadCustomManifestClasses<DeclarativeCustomConfigTransformationConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomConfigTransformation',
    'Custom config transformation',
  );
  const customValidationStrategyClasses = await loadCustomManifestClasses<DeclarativeCustomValidationStrategyConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomValidationStrategy',
    'Custom validation strategy',
  );
  const customStateMigrationClasses = await loadCustomManifestClasses<DeclarativeCustomStateMigrationConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomStateMigration',
    'Custom state migration',
  );
  const customSchemaNormalizationClasses = await loadCustomManifestClasses<DeclarativeCustomSchemaNormalizationConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomSchemaNormalization',
    'Custom schema normalization',
  );
  const customPaginationStrategyClasses = await loadCustomManifestClasses<DeclarativeCustomPaginationStrategyConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomPaginationStrategy',
    'Custom pagination strategy',
  );
  const customDecoderClasses = await loadCustomManifestClasses<DeclarativeCustomDecoderConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomDecoder',
    'Custom decoder',
  );
  const customRetrieverClasses = await loadCustomManifestClasses<DeclarativeCustomRetrieverConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomRetriever',
    'Custom retriever',
  );
  const customPartitionRouterClasses = await loadCustomManifestClasses<DeclarativeCustomPartitionRouterConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomPartitionRouter',
    'Custom partition router',
  );
  const customBackoffStrategyClasses = await loadCustomManifestClasses<DeclarativeCustomBackoffStrategyConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomBackoffStrategy',
    'Custom backoff strategy',
  );
  const customRequesterClasses = await loadCustomManifestClasses<DeclarativeCustomRequesterConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomRequester',
    'Custom requester',
  );
  const customErrorHandlerClasses = await loadCustomManifestClasses<DeclarativeCustomErrorHandlerConstructor>(
    preparedComponents,
    baseDirectory,
    'CustomErrorHandler',
    'Custom error handler',
  );
  return new DeclarativeManifestSource(parsedManifest, {
    baseDirectory,
    customAuthenticatorClasses,
    customTransformationClasses,
    customRecordExtractorClasses,
    customRecordFilterClasses,
    customSchemaLoaderClasses,
    customConfigTransformationClasses,
    customValidationStrategyClasses,
    customStateMigrationClasses,
    customSchemaNormalizationClasses,
    customPaginationStrategyClasses,
    customDecoderClasses,
    customRetrieverClasses,
    customPartitionRouterClasses,
    customBackoffStrategyClasses,
    customRequesterClasses,
    customErrorHandlerClasses,
    ...(options.onOAuthTokenUpdated === undefined ? {} : { onOAuthTokenUpdated: options.onOAuthTokenUpdated }),
    ...(options.client === undefined ? {} : { client: options.client }),
  });
}

async function loadCustomAuthenticatorClasses(
  resolvedStreams: unknown[],
  baseDirectory: string,
): Promise<ReadonlyMap<string, DeclarativeCustomAuthenticatorConstructor>> {
  const classNames = new Set<string>();
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry);
      return;
    }
    if (!isObject(value)) return;
    if (value.type === 'CustomAuthenticator' && typeof value.class_name === 'string') {
      classNames.add(value.class_name);
    }
    for (const entry of Object.values(value)) visit(entry);
  };
  visit(resolvedStreams);

  const classes = new Map<string, DeclarativeCustomAuthenticatorConstructor>();
  for (const className of classNames) {
    classes.set(className, await loadLocalCustomAuthenticatorClass(className, baseDirectory));
  }
  return classes;
}

async function loadCustomTransformationClasses(
  resolvedStreams: unknown[],
  baseDirectory: string,
): Promise<ReadonlyMap<string, DeclarativeCustomTransformationConstructor>> {
  const classNames = new Set<string>();
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry);
      return;
    }
    if (!isObject(value)) return;
    if (value.type === 'CustomTransformation' && typeof value.class_name === 'string') {
      classNames.add(value.class_name);
    }
    for (const entry of Object.values(value)) visit(entry);
  };
  visit(resolvedStreams);

  const classes = new Map<string, DeclarativeCustomTransformationConstructor>();
  for (const className of classNames) {
    classes.set(className, await loadLocalCustomTransformationClass(className, baseDirectory));
  }
  return classes;
}

async function loadCustomManifestClasses<T>(
  components: unknown[],
  baseDirectory: string,
  componentType: string,
  componentName: string,
): Promise<ReadonlyMap<string, T>> {
  const classNames = new Set<string>();
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry);
      return;
    }
    if (!isObject(value)) return;
    if (value.type === componentType && typeof value.class_name === 'string') {
      classNames.add(value.class_name);
    }
    for (const entry of Object.values(value)) visit(entry);
  };
  visit(components);

  const classes = new Map<string, T>();
  for (const className of classNames) {
    classes.set(className, await loadLocalCustomClass(className, baseDirectory, componentName) as T);
  }
  return classes;
}

function manifestConnectorComponents(root: ManifestObject): unknown[] {
  const definitions = [
    ...(Array.isArray(root.streams) ? root.streams : []),
    ...(Array.isArray(root.dynamic_streams) ? root.dynamic_streams : []),
  ];
  const spec = asObject(resolveReferences(root.spec ?? {}, root), 'Manifest spec');
  if (spec.config_normalization_rules !== undefined) definitions.push(spec.config_normalization_rules);
  return resolveReferences(definitions, root) as unknown[];
}

async function loadLocalCustomAuthenticatorClass(
  className: string,
  baseDirectory: string,
): Promise<DeclarativeCustomAuthenticatorConstructor> {
  const loaded = await loadLocalCustomClass(className, baseDirectory, 'Custom authenticator');
  return loaded as DeclarativeCustomAuthenticatorConstructor;
}

async function loadLocalCustomTransformationClass(
  className: string,
  baseDirectory: string,
): Promise<DeclarativeCustomTransformationConstructor> {
  const loaded = await loadLocalCustomClass(className, baseDirectory, 'Custom transformation');
  return loaded as DeclarativeCustomTransformationConstructor;
}

async function loadLocalCustomClass(
  className: string,
  baseDirectory: string,
  componentName: string,
): Promise<unknown> {
  const segments = className.split('.');
  const classExport = segments.at(-1);
  const packageName = segments[0];
  const moduleSegments = segments.slice(1, -1);
  if (segments.length < 2 || !packageName?.startsWith('source_')
    || classExport === undefined || !/^[A-Za-z_$][A-Za-z0-9_$]*$/u.test(classExport)
    || moduleSegments.some((segment) => !/^[A-Za-z0-9_-]+$/u.test(segment))) {
    throw new ConfigurationError(`${componentName} class_name ${className} must use source_<name>.module.Class format`);
  }

  const moduleBases = [
    resolve(baseDirectory, ...moduleSegments),
    resolve(baseDirectory, packageName, ...moduleSegments),
  ];
  const candidates = moduleBases.flatMap((moduleBase) => [
    `${moduleBase}.js`,
    `${moduleBase}.mjs`,
    `${moduleBase}.cjs`,
    resolve(moduleBase, 'index.js'),
    resolve(moduleBase, 'index.mjs'),
    resolve(moduleBase, 'index.cjs'),
  ]);
  let resolvedModulePath: string | undefined;
  for (const candidate of candidates) {
    try {
      await access(candidate);
      resolvedModulePath = await realpathPath(candidate);
      break;
    } catch {
      continue;
    }
  }
  if (resolvedModulePath === undefined) {
    if (componentName === 'Custom state migration') {
      const builtin = upstreamStateMigrationClasses.get(className);
      if (builtin !== undefined) return builtin;
    }
    if (componentName === 'Custom retriever' && className === notionBlocksRetrieverClassName) {
      return NotionBlocksRetriever;
    }
    return unavailableCustomClass(componentName, className);
  }

  const resolvedBaseDirectory = await realpathPath(baseDirectory);
  const modulePathFromBase = relative(resolvedBaseDirectory, resolvedModulePath);
  if (modulePathFromBase === '..' || modulePathFromBase.startsWith(`..${sep}`) || isAbsolute(modulePathFromBase)) {
    throw new ConfigurationError(`${componentName} module for ${className} must be inside the connector directory`);
  }
  const imported: unknown = await import(pathToFileURL(resolvedModulePath).href);
  if (!isObject(imported) || typeof imported[classExport] !== 'function') {
    throw new ConfigurationError(`${componentName} module for ${className} must export ${classExport}`);
  }
  return imported[classExport];
}

function unavailableCustomClass(componentName: string, className: string): unknown {
  const methods: Record<string, string[]> = {
    'Custom authenticator': ['apply'],
    'Custom transformation': ['transform'],
    'Custom record extractor': ['extractRecords'],
    'Custom record filter': ['filterRecords'],
    'Custom schema loader': ['getJsonSchema'],
    'Custom config transformation': ['transform'],
    'Custom validation strategy': ['validate'],
    'Custom state migration': ['shouldMigrate', 'migrate'],
    'Custom schema normalization': ['transform'],
    'Custom pagination strategy': ['nextPageToken'],
    'Custom decoder': ['decode'],
    'Custom retriever': ['readRecords'],
    'Custom partition router': ['streamSlices'],
    'Custom backoff strategy': ['backoffTime'],
    'Custom requester': ['getUrl'],
    'Custom error handler': ['interpretResponse'],
  };
  const requiredMethods = methods[componentName];
  const message = `Could not load local module for ${componentName.toLowerCase()} ${className}`;
  if (requiredMethods === undefined) throw new ConfigurationError(message);
  class UnavailableCustomComponent {}
  for (const method of requiredMethods) {
    Object.defineProperty(UnavailableCustomComponent.prototype, method, {
      value() { throw new ConfigurationError(message); },
    });
  }
  return UnavailableCustomComponent;
}

export function parseManifest(text: string): ManifestObject {
  try {
    return asObject(parseYaml(text) as unknown, 'Manifest');
  } catch (error) {
    if (error instanceof ConfigurationError) throw error;
    throw new ConfigurationError('Manifest is not valid YAML', { cause: error });
  }
}

function compileDeclarativeConcurrencyLevel(value: unknown, config: JsonObject): number {
  if (value === undefined || value === null) return 2;
  const definition = asObject(value, 'concurrency_level');
  if (definition.type !== undefined && definition.type !== 'ConcurrencyLevel') {
    throw new ConfigurationError(`concurrency_level type ${String(definition.type)} is not supported`);
  }
  const rawParameters = asJsonObject(
    definition.$parameters ?? definition.parameters ?? {},
    'ConcurrencyLevel parameters',
  );
  const parameters = asJsonObject(
    renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
    'ConcurrencyLevel parameters',
  );
  const rawDefault = definition.default_concurrency;
  if (typeof rawDefault === 'string'
    && /\bconfig\b/u.test(rawDefault)
    && (definition.max_concurrency === undefined || definition.max_concurrency === null)) {
    throw new ConfigurationError(
      'ConcurrencyLevel max_concurrency is required when default_concurrency reads from config',
    );
  }
  const defaultConcurrency = renderValue(rawDefault, { ...parameters, parameters, config });
  if (typeof defaultConcurrency !== 'number' || !Number.isSafeInteger(defaultConcurrency) || defaultConcurrency < 1) {
    throw new ConfigurationError('ConcurrencyLevel default_concurrency must resolve to a positive integer');
  }
  const maxConcurrency = definition.max_concurrency === undefined || definition.max_concurrency === null
    ? undefined
    : positiveInteger(definition.max_concurrency, 'ConcurrencyLevel max_concurrency');
  return maxConcurrency === undefined ? defaultConcurrency : Math.min(defaultConcurrency, maxConcurrency);
}

function compileSpecification(root: ManifestObject): ConnectorSpecification {
  const spec = asObject(resolveReferences(root.spec ?? {}, root, [], true), 'Manifest spec');
  const connectionSpecification = spec.connection_specification ?? spec.connectionSpecification;
  if (connectionSpecification === undefined) {
    return {
      protocol_version: AIRBYTE_PROTOCOL_VERSION,
      connectionSpecification: { type: 'object', properties: {}, additionalProperties: true },
    };
  }
  const result = structuredClone(asObject(connectionSpecification, 'connection_specification')) as JsonObject;
  return {
    protocol_version: AIRBYTE_PROTOCOL_VERSION,
    ...(typeof spec.documentation_url === 'string' ? { documentationUrl: spec.documentation_url } : {}),
    ...(typeof spec.changelog_url === 'string' ? { changelogUrl: spec.changelog_url } : {}),
    ...(isObject(spec.advanced_auth)
      ? { advanced_auth: spec.advanced_auth as NonNullable<ConnectorSpecification['advanced_auth']> }
      : {}),
    ...(isObject(spec.authSpecification)
      ? { authSpecification: spec.authSpecification as NonNullable<ConnectorSpecification['authSpecification']> }
      : {}),
    connectionSpecification: result,
  };
}

function compileStateMigrations(
  value: unknown,
  streamName: string,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomStateMigrationConstructor>,
  baseDirectory: string,
  cursor: CursorDefinition | undefined,
  partitionRouter: unknown,
): HttpStateMigration[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new ConfigurationError(`${streamName} state_migrations must be an array`);
  return value.map((rawMigration, index) => {
    const migration = asObject(rawMigration, `${streamName} state_migrations[${index}]`);
    const type = optionalString(migration.type, `${streamName} state_migrations[${index}] type`)
      ?? (typeof migration.class_name === 'string' ? 'CustomStateMigration' : undefined);
    if (type === 'LegacyToPerPartitionStateMigration') {
      return compileLegacyToPerPartitionStateMigration(streamName, config, cursor, partitionRouter);
    }
    if (type !== 'CustomStateMigration') {
      throw new ConfigurationError(`${streamName} state_migrations[${index}] type ${String(type)} is not supported`);
    }
    const className = requiredString(migration, 'class_name', `${streamName} CustomStateMigration`);
    const CustomStateMigration = customClasses.get(className);
    if (CustomStateMigration === undefined) {
      throw new ConfigurationError(`Custom state migration class ${className} is not loaded`);
    }
    const parameters = customComponentParameters(migration, config, `${streamName} CustomStateMigration parameters`);
    const customMigration = new CustomStateMigration({ parameters, configuration: config, streamName, baseDirectory });
    if (typeof customMigration.shouldMigrate !== 'function' || typeof customMigration.migrate !== 'function') {
      throw new ConfigurationError(`Custom state migration class ${className} must implement shouldMigrate and migrate`);
    }
    return {
      shouldMigrate(streamState) {
        const shouldMigrate: unknown = customMigration.shouldMigrate(structuredClone(streamState));
        if (isPromiseLike(shouldMigrate)) {
          void Promise.resolve(shouldMigrate).catch(() => undefined);
          throw new ConfigurationError(`Custom state migration class ${className} shouldMigrate must be synchronous`);
        }
        if (typeof shouldMigrate !== 'boolean') {
          throw new ConfigurationError(`Custom state migration class ${className} shouldMigrate must return a boolean`);
        }
        return shouldMigrate;
      },
      migrate(streamState) {
        const migrated: unknown = customMigration.migrate(structuredClone(streamState));
        if (isPromiseLike(migrated)) {
          void Promise.resolve(migrated).catch(() => undefined);
          throw new ConfigurationError(`Custom state migration class ${className} migrate must be synchronous`);
        }
        if (!isObject(migrated)) {
          throw new ConfigurationError(`Custom state migration class ${className} migrate must return an object`);
        }
        return structuredClone(asJsonObject(migrated, `${streamName} CustomStateMigration result`));
      },
    };
  });
}

function compileLegacyToPerPartitionStateMigration(
  streamName: string,
  config: JsonObject,
  cursor: CursorDefinition | undefined,
  partitionRouter: unknown,
): HttpStateMigration {
  if (cursor?.type !== 'DatetimeBasedCursor' || cursor.cursorField?.length !== 1) {
    throw new ConfigurationError(`${streamName} LegacyToPerPartitionStateMigration requires a top-level datetime cursor_field`);
  }
  const cursorField = cursor.cursorField[0]!;
  const routerDefinitions = Array.isArray(partitionRouter) ? partitionRouter : [partitionRouter];
  let partitionField: string | undefined;
  let canMigrate = true;
  for (const rawRouter of routerDefinitions) {
    if (!isObject(rawRouter)) continue;
    if (rawRouter.type === 'UnionPartitionRouter') {
      partitionField = requiredRenderedString(
        rawRouter.partition_field,
        { config },
        `${streamName} LegacyToPerPartitionStateMigration partition_field`,
      );
      break;
    }
    if (rawRouter.type === 'SubstreamPartitionRouter' || rawRouter.type === 'CustomPartitionRouter') {
      if (!Array.isArray(rawRouter.parent_stream_configs) || rawRouter.parent_stream_configs.length === 0) {
        throw new ConfigurationError(`${streamName} LegacyToPerPartitionStateMigration requires parent_stream_configs`);
      }
      const firstParent = asObject(
        rawRouter.parent_stream_configs[0],
        `${streamName} LegacyToPerPartitionStateMigration parent_stream_configs[0]`,
      );
      partitionField = requiredRenderedString(
        firstParent.partition_field,
        { config },
        `${streamName} LegacyToPerPartitionStateMigration partition_field`,
      );
      canMigrate = rawRouter.parent_stream_configs.length === 1;
      break;
    }
  }
  if (partitionField === undefined) {
    throw new ConfigurationError(`${streamName} LegacyToPerPartitionStateMigration requires a partition router`);
  }

  return {
    shouldMigrate(streamState) {
      if (!canMigrate || Object.hasOwn(streamState, 'states')) return false;
      const entries = Object.entries(streamState);
      if (entries.length === 0) return false;
      return entries.every(([, value]) => isObject(value)
        && Object.keys(value).length === 1
        && Object.hasOwn(value, cursorField));
    },
    migrate(streamState) {
      return {
        states: Object.entries(streamState).map(([partitionValue, cursorState]) => ({
          partition: { [partitionField!]: partitionValue },
          cursor: structuredClone(asJsonObject(cursorState, `${streamName} legacy partition state`)),
        })),
      };
    },
  };
}

function applyConfigTransformations(
  value: unknown,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomConfigTransformationConstructor>,
  baseDirectory: string,
  name: string,
): void {
  if (value === undefined || value === null) return;
  if (!Array.isArray(value)) throw new ConfigurationError(`${name} must be an array`);

  for (const [index, rawTransformation] of value.entries()) {
    const transformation = asObject(rawTransformation, `${name}[${index}]`);
    const type = requiredString(transformation, 'type', `${name}[${index}]`);
    const condition = transformation.condition;
    if (condition !== undefined && typeof condition !== 'string' && typeof condition !== 'boolean') {
      throw new ConfigurationError(`${name}[${index}] condition must be a string or boolean`);
    }
    const rawParameters = transformation.$parameters ?? transformation.parameters ?? {};
    const sourceParameters = asJsonObject(rawParameters, `${name}[${index}] parameters`);
    const parameters = asJsonObject(
      renderValue(sourceParameters, { config, ...sourceParameters, parameters: sourceParameters }),
      `${name}[${index}] parameters`,
    );
    const scope = { ...parameters, config, parameters };

    if (type === 'ConfigAddFields') {
      if (!Array.isArray(transformation.fields)) {
        throw new ConfigurationError(`${name}[${index}] ConfigAddFields fields must be an array`);
      }
      for (const [fieldIndex, rawField] of transformation.fields.entries()) {
        const field = asObject(rawField, `${name}[${index}] fields[${fieldIndex}]`);
        assertType(field, 'AddedFieldDefinition', `${name}[${index}] fields[${fieldIndex}]`);
        const fieldParameters = asJsonObject(
          renderValue(field.$parameters ?? field.parameters ?? parameters, scope),
          `${name}[${index}] fields[${fieldIndex}] parameters`,
        );
        const fieldScope = { ...fieldParameters, config, parameters: fieldParameters };
        const path = stringArray(
          renderValue(field.path, fieldScope),
          `${name}[${index}] fields[${fieldIndex}] path`,
        );
        if (path.length === 0 || path.some((segment) => segment.length === 0)) {
          throw new ConfigurationError(`${name}[${index}] ConfigAddFields paths must contain non-empty segments`);
        }
        if (typeof field.value !== 'string') {
          throw new ConfigurationError(`${name}[${index}] fields[${fieldIndex}] value must be a string`);
        }
        const valueType = optionalString(field.value_type, `${name}[${index}] fields[${fieldIndex}] value_type`);
        if (valueType !== undefined && !['string', 'number', 'integer', 'boolean'].includes(valueType)) {
          throw new ConfigurationError(`${name}[${index}] fields[${fieldIndex}] value_type is not supported`);
        }
        const addedValue = renderValue(field.value, fieldScope);
        if (!shouldApplyTransformation(condition, {
          config,
          value: addedValue ?? null,
          property: addedValue ?? null,
          path,
        })) continue;
        const updated = writeRecordPath(
          config,
          path,
          addedFieldValue(addedValue, valueType as AddedRecordField['valueType'], path),
        );
        replaceJsonObject(config, updated);
      }
      continue;
    }

    if (type === 'ConfigRemoveFields') {
      if (!Array.isArray(transformation.field_pointers)) {
        throw new ConfigurationError(`${name}[${index}] ConfigRemoveFields field_pointers must be an array`);
      }
      const paths = transformation.field_pointers.map((pointer, pointerIndex) => (
        stringArray(renderValue(pointer, scope), `${name}[${index}] field_pointers[${pointerIndex}]`)
      ));
      for (const path of paths) {
        if (path.length === 0) throw new ConfigurationError(`${name}[${index}] field pointers must not be empty`);
        removeConfigPath(config, path, 0, (property) => shouldApplyTransformation(condition, {
          config,
          property,
          value: property,
          path,
        }));
      }
      continue;
    }

    if (type === 'ConfigRemapField') {
      const path = stringArray(
        renderValue(transformation.field_path, scope),
        `${name}[${index}] field_path`,
      );
      if (path.length === 0) throw new ConfigurationError(`${name}[${index}] field_path must not be empty`);
      const mapping = asJsonObject(
        renderValue(transformation.map, scope),
        `${name}[${index}] map`,
      );
      remapConfigPath(config, path, 0, mapping, `${name}[${index}] map`);
      continue;
    }

    if (type === 'CustomConfigTransformation') {
      const className = requiredString(transformation, 'class_name', `${name}[${index}] CustomConfigTransformation`);
      const CustomTransformation = customClasses.get(className);
      if (CustomTransformation === undefined) {
        throw new ConfigurationError(`Custom config transformation class ${className} is not loaded`);
      }
      const customTransformation = new CustomTransformation({
        parameters,
        configuration: config,
        streamName: 'configuration',
        baseDirectory,
      });
      if (typeof customTransformation.transform !== 'function') {
        throw new ConfigurationError(`Custom config transformation class ${className} must implement transform`);
      }
      const result: unknown = customTransformation.transform(config);
      if (isPromiseLike(result)) {
        void Promise.resolve(result).catch(() => undefined);
        throw new ConfigurationError(`Custom config transformation class ${className} transform must be synchronous`);
      }
      continue;
    }

    throw new ConfigurationError(`${name}[${index}] type ${type} is not supported`);
  }
}

function applyConfigValidations(
  value: unknown,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomValidationStrategyConstructor>,
  baseDirectory: string,
): void {
  if (value === undefined || value === null) return;
  if (!Array.isArray(value)) throw new ConfigurationError('config_normalization_rules.validations must be an array');

  for (const [index, rawValidator] of value.entries()) {
    const validator = asObject(rawValidator, `config_normalization_rules.validations[${index}]`);
    const type = requiredString(validator, 'type', 'config validator');
    const rawParameters = asJsonObject(
      validator.$parameters ?? validator.parameters ?? {},
      `config validator ${type} parameters`,
    );
    const parameters = asJsonObject(
      renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
      `config validator ${type} parameters`,
    );
    const scope = { ...parameters, config, parameters };

    if (type === 'DpathValidator') {
      const path = stringArray(
        renderValue(validator.field_path, scope),
        `config_normalization_rules.validations[${index}] field_path`,
      );
      const strategy = asObject(validator.validation_strategy, `DpathValidator[${index}] validation_strategy`);
      const name = `DpathValidator field ${path.join('.') || '<root>'}`;
      for (const extractedValue of valuesAtConfigPath(config, path, 0)) {
        validateConfigValue(extractedValue, strategy, config, customClasses, baseDirectory, name);
      }
      continue;
    }

    if (type === 'PredicateValidator') {
      const testedValue = renderValue(validator.value, scope);
      const strategy = asObject(validator.validation_strategy, `PredicateValidator[${index}] validation_strategy`);
      validateConfigValue(
        testedValue,
        strategy,
        config,
        customClasses,
        baseDirectory,
        `PredicateValidator[${index}]`,
      );
      continue;
    }

    throw new ConfigurationError(`config validator type ${type} is not supported`);
  }
}

function validateConfigValue(
  value: unknown,
  strategy: ManifestObject,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomValidationStrategyConstructor>,
  baseDirectory: string,
  name: string,
): void {
  const type = requiredString(strategy, 'type', `${name} validation_strategy`);
  const rawParameters = asJsonObject(
    strategy.$parameters ?? strategy.parameters ?? {},
    `${name} ${type} parameters`,
  );
  const parameters = asJsonObject(
    renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
    `${name} ${type} parameters`,
  );
  const scope = { ...parameters, config, parameters, value, property: value };

  if (type === 'ValidateRegex') {
    const patternValue = renderValue(strategy.pattern, scope);
    if (typeof patternValue !== 'string') throw new ConfigurationError(`${name} ValidateRegex pattern must be a string`);
    if (typeof value !== 'string') {
      throw new ConfigurationError(`${name} must be a string matching the configured pattern`);
    }
    let pattern: RegExp;
    try {
      pattern = new RegExp(`^(?:${patternValue})$`, 'u');
    } catch (error) {
      throw new ConfigurationError(`${name} ValidateRegex pattern is not a valid regular expression`, { cause: error });
    }
    if (pattern.exec(value)?.[0] !== value) {
      const customMessage = strategy.error_message === undefined
        ? undefined
        : requiredRenderedString(strategy.error_message, scope, `${name} ValidateRegex error_message`);
      throw new ConfigurationError(customMessage ?? `${name} does not match the configured pattern`);
    }
    return;
  }

  if (type === 'ValidateAdheresToSchema') {
    const baseSchemaValue = renderValue(strategy.base_schema, scope);
    let parsedSchema: unknown = baseSchemaValue;
    if (typeof baseSchemaValue === 'string') {
      try {
        parsedSchema = parseYaml(baseSchemaValue);
      } catch (error) {
        throw new ConfigurationError(`${name} ValidateAdheresToSchema base_schema is invalid`, { cause: error });
      }
    }
    const schema = asJsonObject(parsedSchema, `${name} ValidateAdheresToSchema base_schema`);
    const ajv = new Ajv({ allErrors: true, ownProperties: true, strict: false });
    let validate: ValidateFunction;
    try {
      validate = ajv.compile(schema);
    } catch (error) {
      throw new ConfigurationError(`${name} ValidateAdheresToSchema base_schema is invalid`, { cause: error });
    }
    if (!validate(value)) {
      throw new ConfigurationError(`${name} does not adhere to its schema: ${ajv.errorsText(validate.errors)}`);
    }
    return;
  }

  if (type === 'CustomValidationStrategy') {
    const className = requiredString(strategy, 'class_name', `${name} CustomValidationStrategy`);
    const CustomStrategy = customClasses.get(className);
    if (CustomStrategy === undefined) {
      throw new ConfigurationError(`Custom validation strategy class ${className} is not loaded`);
    }
    const customStrategy = new CustomStrategy({
      parameters,
      configuration: config,
      streamName: 'configuration',
      baseDirectory,
    });
    if (typeof customStrategy.validate !== 'function') {
      throw new ConfigurationError(`Custom validation strategy class ${className} must implement validate`);
    }
    try {
      const result: unknown = customStrategy.validate(value);
      if (isPromiseLike(result)) {
        void Promise.resolve(result).catch(() => undefined);
        throw new ConfigurationError(`Custom validation strategy class ${className} validate must be synchronous`);
      }
    } catch (error) {
      if (error instanceof ConfigurationError) throw error;
      throw new ConfigurationError(`${name} validation failed`, { cause: error });
    }
    return;
  }

  throw new ConfigurationError(`${name} validation strategy type ${type} is not supported`);
}

function valuesAtConfigPath(value: unknown, path: string[], index: number): unknown[] {
  if (index >= path.length) return [value];
  const segment = path[index]!;
  if (segment === '*') {
    const children = Array.isArray(value) ? ownArrayValues(value) : isObject(value) ? Object.values(value) : [];
    return children.flatMap((child) => valuesAtConfigPath(child, path, index + 1));
  }
  if (Array.isArray(value)) {
    const itemIndex = arrayIndex(segment);
    return itemIndex === undefined || itemIndex >= value.length || !Object.hasOwn(value, itemIndex)
      ? []
      : valuesAtConfigPath(value[itemIndex], path, index + 1);
  }
  if (!isObject(value) || !Object.hasOwn(value, segment)) return [];
  return valuesAtConfigPath(value[segment], path, index + 1);
}

function removeConfigPath(
  value: JsonObject | JsonValue[],
  path: string[],
  index: number,
  predicate: (property: unknown) => boolean,
): void {
  const segment = path[index]!;
  const isLast = index === path.length - 1;
  if (Array.isArray(value)) {
    const indexes = segment === '*'
      ? value.map((_, itemIndex) => itemIndex)
      : [arrayIndex(segment)].filter((itemIndex): itemIndex is number => itemIndex !== undefined);
    for (const itemIndex of indexes) {
      if (itemIndex >= value.length || !Object.hasOwn(value, itemIndex)) continue;
      if (isLast) {
        if (predicate(value[itemIndex])) value[itemIndex] = null;
      } else if (isContainer(value[itemIndex])) {
        removeConfigPath(value[itemIndex], path, index + 1, predicate);
      }
    }
    return;
  }

  const keys = segment === '*'
    ? Object.keys(value)
    : Object.hasOwn(value, segment) ? [segment] : [];
  for (const key of keys) {
    if (isLast) {
      if (predicate(value[key])) delete value[key];
    } else if (isContainer(value[key])) {
      removeConfigPath(value[key] as JsonObject | JsonValue[], path, index + 1, predicate);
    }
  }
}

function remapConfigPath(
  value: JsonObject | JsonValue[],
  path: string[],
  index: number,
  mapping: JsonObject,
  name: string,
): void {
  const segment = path[index]!;
  const isLast = index === path.length - 1;
  if (Array.isArray(value)) {
    const indexes = segment === '*'
      ? value.map((_, itemIndex) => itemIndex)
      : [arrayIndex(segment)].filter((itemIndex): itemIndex is number => itemIndex !== undefined);
    for (const itemIndex of indexes) {
      if (itemIndex >= value.length || !Object.hasOwn(value, itemIndex)) continue;
      const itemValue = value[itemIndex];
      if (itemValue === undefined) continue;
      if (isLast) {
        value[itemIndex] = remappedConfigValue(itemValue, mapping, name);
      } else if (isContainer(itemValue)) {
        remapConfigPath(itemValue, path, index + 1, mapping, name);
      }
    }
    return;
  }

  const keys = segment === '*'
    ? Object.keys(value)
    : Object.hasOwn(value, segment) ? [segment] : [];
  for (const key of keys) {
    const currentValue = value[key];
    if (currentValue === undefined) continue;
    if (isLast) value[key] = remappedConfigValue(currentValue, mapping, name);
    else if (isContainer(currentValue)) {
      remapConfigPath(currentValue, path, index + 1, mapping, name);
    }
  }
}

function remappedConfigValue(value: JsonValue, mapping: JsonObject, name: string): JsonValue {
  if (value === null || typeof value === 'object') return value;
  const key = String(value);
  return Object.hasOwn(mapping, key) ? asJsonValue(mapping[key], `${name}[${key}]`) : value;
}

function replaceJsonObject(target: JsonObject, replacement: JsonObject): void {
  for (const key of Object.keys(target)) delete target[key];
  for (const [key, value] of Object.entries(replacement)) {
    Object.defineProperty(target, key, {
      value: structuredClone(value),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
}

function compileStreamSchema(
  definition: ManifestObject,
  root: ManifestObject,
  config: JsonObject,
  baseDirectory: string,
  streamName: string,
  namespace: string | undefined,
  customClasses: ReadonlyMap<string, DeclarativeCustomSchemaLoaderConstructor>,
  dynamicSchemaOverrides: ReadonlyMap<string, JsonObject>,
): JsonObject {
  const rawLoader = definition.schema_loader;
  if (rawLoader === undefined || rawLoader === null) {
    const value = definition.json_schema ?? { type: 'object', additionalProperties: true };
    return structuredClone(asJsonObject(resolveReferences(value, root), 'stream schema'));
  }

  const resolvedLoader = resolveReferences(rawLoader, root);
  const loaders = Array.isArray(resolvedLoader) ? resolvedLoader : [resolvedLoader];
  if (loaders.length === 0) {
    const value = definition.json_schema ?? { type: 'object', additionalProperties: true };
    return structuredClone(asJsonObject(resolveReferences(value, root), 'stream schema'));
  }

  const schemas = loaders.map((loaderValue, index) => compileSchemaLoader(
    asObject(loaderValue, `${streamName} schema_loader[${index}]`),
    config,
    baseDirectory,
    streamName,
    customClasses,
    dynamicSchemaOverrides.get(dynamicSchemaOverrideKey(streamName, namespace, index)),
  ));
  return mergeStreamSchemas(schemas);
}

function compileSchemaLoader(
  loader: ManifestObject,
  config: JsonObject,
  baseDirectory: string,
  streamName: string,
  customClasses: ReadonlyMap<string, DeclarativeCustomSchemaLoaderConstructor>,
  dynamicSchema: JsonObject | undefined,
): JsonObject {
  if (loader.type === 'InlineSchemaLoader') {
    return structuredClone(asJsonObject(loader.schema, 'stream schema'));
  }
  if (loader.type === 'DynamicSchemaLoader') {
    if (dynamicSchema === undefined) {
      throw new ConfigurationError(`Dynamic schema for stream ${streamName} was not prepared`);
    }
    return structuredClone(dynamicSchema);
  }
  if (loader.type === 'CustomSchemaLoader') {
    const className = requiredString(loader, 'class_name', `${streamName} CustomSchemaLoader`);
    const CustomSchemaLoader = customClasses.get(className);
    if (CustomSchemaLoader === undefined) {
      throw new ConfigurationError(`Custom schema loader class ${className} is not loaded`);
    }
    const parameters = asJsonObject(
      renderValue(loader.$parameters ?? loader.parameters ?? {}, { config }),
      `${streamName} CustomSchemaLoader parameters`,
    );
    const customLoader = new CustomSchemaLoader({ parameters, configuration: config, streamName, baseDirectory });
    if (typeof customLoader.getJsonSchema !== 'function') {
      throw new ConfigurationError(`Custom schema loader class ${className} must implement getJsonSchema`);
    }
    const schema = customLoader.getJsonSchema() as unknown;
    if (isPromiseLike(schema)) {
      void Promise.resolve(schema).catch(() => undefined);
      throw new ConfigurationError(`Custom schema loader class ${className} getJsonSchema must be synchronous`);
    }
    return structuredClone(asJsonObject(schema, `${streamName} CustomSchemaLoader result`));
  }
  if (loader.type !== 'JsonFileSchemaLoader') {
    throw new ConfigurationError(`Unsupported schema loader ${String(loader.type)}`);
  }

  const pathTemplate = loader.file_path === undefined ? `${streamName}.json` : loader.file_path;
  const filePath = requiredRenderedString(pathTemplate, {
    config,
    name: streamName,
    parameters: { name: streamName },
  }, 'schema_loader.file_path');
  const schemaPath = resolve(baseDirectory, filePath);
  const relativePath = relative(baseDirectory, schemaPath);
  if (isAbsolute(filePath) || relativePath === '..' || relativePath.startsWith(`..${sep}`) || isAbsolute(relativePath)) {
    throw new ConfigurationError('schema_loader.file_path must stay within the connector directory');
  }
  let schemaText: string;
  try {
    schemaText = readFileSync(schemaPath, 'utf8');
  } catch (error) {
    throw new ConfigurationError(`Unable to read schema file ${filePath}`, { cause: error });
  }
  let schema: unknown;
  try {
    schema = JSON.parse(schemaText) as unknown;
  } catch (error) {
    throw new ConfigurationError(`Schema file ${filePath} must contain valid JSON`, { cause: error });
  }
  return structuredClone(asJsonObject(schema, 'stream schema'));
}

function dynamicSchemaOverrideKey(streamName: string, namespace: string | undefined, index: number): string {
  return JSON.stringify([streamName, namespace ?? null, index]);
}

async function buildDynamicJsonSchema(
  loader: ManifestObject,
  retrievedRecord: JsonObject | undefined,
  config: JsonObject,
  streamName: string,
  root: ManifestObject,
  customRecordFilterClasses: ReadonlyMap<string, DeclarativeCustomRecordFilterConstructor>,
  customTransformationClasses: ReadonlyMap<string, DeclarativeCustomTransformationConstructor>,
  baseDirectory: string,
): Promise<JsonObject> {
  const typeIdentifier = asObject(
    resolveReferences(loader.schema_type_identifier, root),
    `${streamName} schema_type_identifier`,
  );
  const rawParameters = asJsonObject(
    typeIdentifier.$parameters ?? typeIdentifier.parameters ?? {},
    `${streamName} SchemaTypeIdentifier parameters`,
  );
  const parameters = asJsonObject(
    renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
    `${streamName} SchemaTypeIdentifier parameters`,
  );
  const pointerScope = { ...parameters, parameters, config };
  if (typeIdentifier.key_pointer === undefined || typeIdentifier.key_pointer === null) {
    throw new ConfigurationError(`${streamName} SchemaTypeIdentifier key_pointer is required`);
  }
  const keyPointer = stringArray(
    renderValue(typeIdentifier.key_pointer, pointerScope),
    `${streamName} SchemaTypeIdentifier key_pointer`,
  );
  const schemaPointer = typeIdentifier.schema_pointer === undefined || typeIdentifier.schema_pointer === null
    ? []
    : stringArray(
      renderValue(typeIdentifier.schema_pointer, pointerScope),
      `${streamName} SchemaTypeIdentifier schema_pointer`,
    );
  const typePointer = typeIdentifier.type_pointer === undefined || typeIdentifier.type_pointer === null
    ? undefined
    : stringArray(
      renderValue(typeIdentifier.type_pointer, pointerScope),
      `${streamName} SchemaTypeIdentifier type_pointer`,
    );
  const rawDefinitions = retrievedRecord === undefined
    ? []
    : schemaPointer.length === 0 ? retrievedRecord : readPath(retrievedRecord, schemaPointer);
  if (rawDefinitions !== undefined && rawDefinitions !== null && !Array.isArray(rawDefinitions)) {
    throw new ConfigurationError(`${streamName} DynamicSchemaLoader schema_pointer must resolve to an array`);
  }
  const typeMappingsValue = resolveReferences(typeIdentifier.types_mapping, root);
  if (typeMappingsValue !== undefined && typeMappingsValue !== null && !Array.isArray(typeMappingsValue)) {
    throw new ConfigurationError(`${streamName} SchemaTypeIdentifier types_mapping must be an array`);
  }
  const typeMappings = (typeMappingsValue ?? []) as unknown[];
  const properties: JsonObject = {};
  for (const [index, rawDefinition] of (Array.isArray(rawDefinitions) ? rawDefinitions : []).entries()) {
    const propertyDefinition = asJsonObject(rawDefinition, `${streamName} dynamic schema property[${index}]`);
    const key = readPath(propertyDefinition, keyPointer);
    if (typeof key !== 'string') {
      throw new ConfigurationError(`${streamName} DynamicSchemaLoader property key must be a string`);
    }
    const rawType = typePointer === undefined
      ? 'string'
      : readPath(propertyDefinition, typePointer) === undefined
        ? 'string'
        : readPath(propertyDefinition, typePointer);
    const mappedType = mapDynamicSchemaType(rawType, propertyDefinition, typeMappings, config, streamName);
    setJsonObjectField(properties, key, dynamicSchemaFieldType(mappedType, streamName));
  }

  const context: HttpRequestContext = {
    config,
    streamState: {},
    streamPartition: {},
    syncMode: 'full_refresh',
    pageNumber: 0,
  };
  const filter = compileRecordFilter(
    loader.schema_filter,
    streamName,
    root,
    config,
    customRecordFilterClasses,
    baseDirectory,
  );
  let filteredProperties = properties;
  if (filter !== undefined) {
    const propertyRecords = Object.entries(properties).map(([name, schema]) => ({ [name]: schema }));
    filteredProperties = {};
    for (const propertyRecord of await filter.apply(propertyRecords, context)) {
      for (const [name, schema] of Object.entries(propertyRecord)) {
        setJsonObjectField(filteredProperties, name, schema);
      }
    }
  }

  const transformations = compileRecordTransformations(
    propagateManifestComponentDefaults(
      resolveReferences(loader.schema_transformations, root),
      'DynamicSchemaLoader.schema_transformations',
      rawParameters,
      false,
    ),
    streamName,
    config,
    customTransformationClasses,
    baseDirectory,
  );
  for (const transformation of transformations) {
    filteredProperties = transformation(filteredProperties, context);
  }
  const additionalPropertiesValue = renderValue(
    loader.additional_properties ?? true,
    { config, ...parameters, parameters },
  );
  if (typeof additionalPropertiesValue !== 'boolean') {
    throw new ConfigurationError(`${streamName} DynamicSchemaLoader additional_properties must resolve to a boolean`);
  }
  return {
    $schema: 'https://json-schema.org/draft-07/schema#',
    type: 'object',
    additionalProperties: additionalPropertiesValue,
    properties: filteredProperties,
  };
}

function mapDynamicSchemaType(
  fieldType: unknown,
  rawSchema: JsonObject,
  typeMappings: unknown[],
  config: JsonObject,
  streamName: string,
): unknown {
  for (const [index, rawMapping] of typeMappings.entries()) {
    const mapping = asObject(rawMapping, `${streamName} types_mapping[${index}]`);
    if (!Object.hasOwn(mapping, 'current_type') || !Object.hasOwn(mapping, 'target_type')) {
      throw new ConfigurationError(`${streamName} types_mapping[${index}] requires current_type and target_type`);
    }
    if (JSON.stringify(fieldType) !== JSON.stringify(mapping.current_type)) continue;
    if (mapping.condition !== undefined && mapping.condition !== null && typeof mapping.condition !== 'string') {
      throw new ConfigurationError(`${streamName} types_mapping[${index}] condition must be a string`);
    }
    const condition = mapping.condition ?? true;
    if (evaluateCondition(condition, { config, raw_schema: rawSchema })) return mapping.target_type;
  }
  return fieldType;
}

function dynamicSchemaFieldType(fieldType: unknown, streamName: string): JsonObject {
  if (typeof fieldType === 'string') return airbyteDynamicDataType(fieldType, streamName);
  if (Array.isArray(fieldType)) {
    if (fieldType.length !== 2 || !fieldType.every((item) => typeof item === 'string')) {
      throw new ConfigurationError(`${streamName} DynamicSchemaLoader type arrays must contain two strings`);
    }
    return {
      oneOf: [
        airbyteDynamicDataType(fieldType[0] as string, streamName),
        airbyteDynamicDataType(fieldType[1] as string, streamName),
      ],
    };
  }
  if (isObject(fieldType) && (fieldType.type === 'ComplexFieldType' || typeof fieldType.field_type === 'string')) {
    const complexType = requiredString(fieldType, 'field_type', `${streamName} ComplexFieldType`);
    const schema = airbyteDynamicDataType(complexType, streamName);
    if (fieldType.items !== undefined && fieldType.items !== null) {
      if (complexType !== 'array') {
        throw new ConfigurationError(`${streamName} ComplexFieldType items can only be used with an array`);
      }
      schema.items = dynamicSchemaFieldType(fieldType.items, streamName);
    }
    return schema;
  }
  throw new ConfigurationError(`${streamName} DynamicSchemaLoader received an invalid data type`);
}

function airbyteDynamicDataType(fieldType: string, streamName: string): JsonObject {
  switch (fieldType) {
    case 'string': return { type: ['null', 'string'] };
    case 'boolean': return { type: ['null', 'boolean'] };
    case 'date': return { type: ['null', 'string'], format: 'date' };
    case 'timestamp_without_timezone':
      return { type: ['null', 'string'], format: 'date-time', airbyte_type: 'timestamp_without_timezone' };
    case 'timestamp_with_timezone': return { type: ['null', 'string'], format: 'date-time' };
    case 'time_without_timezone':
      return { type: ['null', 'string'], format: 'time', airbyte_type: 'time_without_timezone' };
    case 'time_with_timezone': return { type: ['null', 'string'], format: 'time' };
    case 'integer': return { type: ['null', 'integer'] };
    case 'number': return { type: ['null', 'number'] };
    case 'array': return { type: ['null', 'array'] };
    case 'object': return { type: ['null', 'object'] };
    default: throw new ConfigurationError(`${streamName} DynamicSchemaLoader received invalid Airbyte data type ${fieldType}`);
  }
}

function mergeStreamSchemas(schemas: JsonObject[]): JsonObject {
  const merged = structuredClone(schemas[0]!) as JsonObject;
  for (const schema of schemas.slice(1)) {
    const properties = isObject(merged.properties) ? merged.properties : {};
    if (isObject(schema.properties)) {
      for (const [field, fieldSchema] of Object.entries(schema.properties)) {
        if (!Object.hasOwn(properties, field)) setJsonObjectField(properties, field, structuredClone(fieldSchema));
      }
      if (!Object.hasOwn(merged, 'properties') || isObject(merged.properties)) merged.properties = properties;
    }

    if (Array.isArray(schema.required)) {
      const required = Array.isArray(merged.required) ? [...merged.required] : [];
      for (const field of schema.required) {
        if (!required.some((existing) => Object.is(existing, field))) required.push(structuredClone(field));
      }
      merged.required = required;
    }

    for (const [key, value] of Object.entries(schema)) {
      if (key === 'properties' || key === 'required' || Object.hasOwn(merged, key)) continue;
      setJsonObjectField(merged, key, structuredClone(value));
    }
  }
  return merged;
}

function compilePrimaryKey(value: unknown): string[][] | undefined {
  if (value === undefined || value === null || typeof value === 'string' && value.length === 0) return undefined;
  if (typeof value === 'string') return [[value]];
  if (!Array.isArray(value)) throw new ConfigurationError('primary_key must be a string or an array');
  if (value.length === 0) return undefined;
  if (value.every((field) => typeof field === 'string')) return [value as string[]];
  if (value.every((path) => Array.isArray(path) && path.every((field) => typeof field === 'string'))) {
    return value as string[][];
  }
  throw new ConfigurationError('primary_key must contain field names or field paths');
}

interface CursorDefinition {
  type: 'DatetimeBasedCursor' | 'IncrementingCountCursor' | 'SyncTokenCursor';
  cursorField?: string[];
  datetimeFormat?: string;
  cursorDatetimeFormats?: string[];
  endDatetime?: unknown;
  step?: string;
  cursorGranularity?: string;
  lookbackWindow?: string;
  isClientSideIncremental?: boolean;
  isDataFeed?: boolean;
  isCompareStrictly?: boolean;
  clamping?: {
    target: 'DAY' | 'WEEK' | 'MONTH';
    weekday?: 'MONDAY' | 'TUESDAY' | 'WEDNESDAY' | 'THURSDAY' | 'FRIDAY' | 'SATURDAY' | 'SUNDAY';
  };
  globalSubstreamCursor?: boolean;
  partitionFieldStart?: string;
  partitionFieldEnd?: string;
  tokenPath?: string[];
  initialToken?: string;
  completionCondition?: unknown;
  startDatetime?: unknown;
  startValue?: unknown;
  startOption?: {
    fieldName?: string;
    fieldPath?: string[];
    injectInto: 'request_parameter' | 'header' | 'body_json' | 'body_data';
  };
  endOption?: {
    fieldName?: string;
    fieldPath?: string[];
    injectInto: 'request_parameter' | 'header' | 'body_json' | 'body_data';
  };
  allowCatalogDefinedCursorField?: boolean;
}

function compileCursor(
  value: unknown,
  config: JsonObject,
  streamName: string,
): CursorDefinition | undefined {
  if (value === undefined || value === null) return undefined;
  const cursor = asObject(value, 'incremental_sync');
  const parameters = asJsonObject(cursor.$parameters ?? cursor.parameters ?? {}, `${streamName} cursor parameters`);
  const scope = manifestParameterScope(parameters, { config });
  if (cursor.type !== 'DatetimeBasedCursor'
    && cursor.type !== 'IncrementingCountCursor'
    && cursor.type !== 'SyncTokenCursor') {
    throw new ConfigurationError(`Unsupported incremental cursor type ${String(cursor.type)}`);
  }
  if (cursor.type === 'SyncTokenCursor') {
    const tokenPath = typeof cursor.token_path === 'string'
      ? [requiredRenderedString(cursor.token_path, scope, `${streamName} token_path`)]
      : stringArray(renderValue(cursor.token_path, scope), `${streamName} token_path`);
    if (tokenPath.length === 0) throw new ConfigurationError(`${streamName} token_path must not be empty`);
    const cursorField = cursor.cursor_field === undefined
      ? undefined
      : typeof cursor.cursor_field === 'string'
        ? [requiredRenderedString(cursor.cursor_field, scope, `${streamName} cursor_field`)]
        : stringArray(renderValue(cursor.cursor_field, scope), `${streamName} cursor_field`);
    if (cursorField?.length === 0) throw new ConfigurationError(`${streamName} cursor_field must not be empty`);
    const initialValue = cursor.initial_token === undefined
      ? undefined
      : renderValue(cursor.initial_token, scope);
    const initialToken = initialValue === undefined || initialValue === null || initialValue === ''
      ? undefined
      : syncTokenValue(initialValue, `${streamName} initial_token`);
    if (cursor.completion_condition !== undefined
      && typeof cursor.completion_condition !== 'string'
      && typeof cursor.completion_condition !== 'boolean') {
      throw new ConfigurationError(`${streamName} completion_condition must be a string or boolean`);
    }
    const startOption = cursor.token_option === undefined
      ? undefined
      : compileCursorRequestOption(cursor.token_option, `${streamName} token_option`, config);
    return {
      type: 'SyncTokenCursor',
      ...(cursorField === undefined ? {} : { cursorField }),
      tokenPath,
      ...(initialToken === undefined ? {} : { initialToken }),
      ...(cursor.completion_condition === undefined ? {} : { completionCondition: cursor.completion_condition }),
      ...(startOption === undefined ? {} : { startOption }),
    };
  }
  const cursorField = cursor.type === 'IncrementingCountCursor'
    ? [requiredRenderedString(cursor.cursor_field, scope, `${streamName} cursor_field`)]
    : typeof cursor.cursor_field === 'string'
      ? [requiredRenderedString(cursor.cursor_field, scope, `${streamName} cursor_field`)]
      : stringArray(renderValue(cursor.cursor_field, scope), 'cursor_field');
  if (cursorField.length === 0) throw new ConfigurationError('cursor_field must not be empty');
  if (cursor.allow_catalog_defined_cursor_field !== undefined
    && typeof cursor.allow_catalog_defined_cursor_field !== 'boolean') {
    throw new ConfigurationError(`${streamName} allow_catalog_defined_cursor_field must be a boolean`);
  }
  const allowCatalogDefinedCursorField = cursor.allow_catalog_defined_cursor_field === true;
  let startDatetime: unknown;
  let startValue: unknown;
  let endDatetime: unknown;
  let datetimeFormat: string | undefined;
  let cursorDatetimeFormats: string[] | undefined;
  let step: string | undefined;
  let cursorGranularity: string | undefined;
  let lookbackWindow: string | undefined;
  let isClientSideIncremental: boolean | undefined;
  let isDataFeed: boolean | undefined;
  let isCompareStrictly: boolean | undefined;
  let clamping: CursorDefinition['clamping'];
  let globalSubstreamCursor: boolean | undefined;
  let partitionFieldStart: string | undefined;
  let partitionFieldEnd: string | undefined;
  if (cursor.type === 'DatetimeBasedCursor') {
    startDatetime = cursor.start_datetime;
    if (startDatetime === undefined || startDatetime === null || startDatetime === '') {
      throw new ConfigurationError(`${streamName} DatetimeBasedCursor requires start_datetime`);
    }
    endDatetime = cursor.end_datetime;
    datetimeFormat = optionalString(cursor.datetime_format, `${streamName} datetime_format`)
      ?? '%Y-%m-%dT%H:%M:%S.%fZ';
    if (datetimeFormat.trim().length === 0) {
      throw new ConfigurationError(`${streamName} datetime_format must not be empty`);
    }
    if (cursor.cursor_datetime_formats !== undefined) {
      cursorDatetimeFormats = typeof cursor.cursor_datetime_formats === 'string'
        ? [requiredRenderedString(cursor.cursor_datetime_formats, scope, `${streamName} cursor_datetime_formats`)]
        : stringArray(renderValue(cursor.cursor_datetime_formats, scope), `${streamName} cursor_datetime_formats`);
    }
    step = optionalRenderedString(cursor.step, config, `${streamName} step`);
    cursorGranularity = optionalRenderedString(cursor.cursor_granularity, config, `${streamName} cursor_granularity`);
    lookbackWindow = optionalRenderedString(cursor.lookback_window, config, `${streamName} lookback_window`);
    if (step !== undefined && cursorGranularity === undefined) {
      throw new ConfigurationError(`${streamName} DatetimeBasedCursor step requires cursor_granularity`);
    }
    if (step !== undefined) assertPositiveIsoDuration(step, `${streamName} step`);
    if (cursorGranularity !== undefined) assertPositiveIsoDuration(cursorGranularity, `${streamName} cursor_granularity`);
    if (lookbackWindow !== undefined) assertNonNegativeIsoDuration(lookbackWindow, `${streamName} lookback_window`);
    isClientSideIncremental = cursorBoolean(cursor, 'is_client_side_incremental', streamName);
    isDataFeed = cursorBoolean(cursor, 'is_data_feed', streamName);
    isCompareStrictly = cursorBoolean(cursor, 'is_compare_strictly', streamName);
    globalSubstreamCursor = cursorBoolean(cursor, 'global_substream_cursor', streamName);
    if (cursor.clamping !== undefined) {
      const clampingConfig = asObject(cursor.clamping, `${streamName} clamping`);
      const target = requiredRenderedString(clampingConfig.target, { config }, `${streamName} clamping.target`);
      if (target !== 'DAY' && target !== 'WEEK' && target !== 'MONTH') {
        throw new ConfigurationError(`${streamName} clamping.target must be DAY, WEEK, or MONTH`);
      }
      const targetDetails = clampingConfig.target_details === undefined
        ? {}
        : asObject(renderValue(clampingConfig.target_details, { config }), `${streamName} clamping.target_details`);
      if (target === 'WEEK') {
        const weekday = requiredRenderedString(targetDetails.weekday, { config }, `${streamName} clamping.target_details.weekday`);
        const weekdays = ['MONDAY', 'TUESDAY', 'WEDNESDAY', 'THURSDAY', 'FRIDAY', 'SATURDAY', 'SUNDAY'] as const;
        if (!weekdays.includes(weekday as typeof weekdays[number])) {
          throw new ConfigurationError(`${streamName} clamping WEEK weekday must be MONDAY through SUNDAY`);
        }
        clamping = { target, weekday: weekday as Exclude<NonNullable<CursorDefinition['clamping']>['weekday'], undefined> };
      } else {
        clamping = { target };
      }
    }
    partitionFieldStart = optionalRenderedString(cursor.partition_field_start, config, `${streamName} partition_field_start`)
      ?? 'start_time';
    partitionFieldEnd = optionalRenderedString(cursor.partition_field_end, config, `${streamName} partition_field_end`)
      ?? 'end_time';
    if (partitionFieldStart === partitionFieldEnd) {
      throw new ConfigurationError(`${streamName} partition_field_start and partition_field_end must be different`);
    }
  } else {
    if (cursor.start_value !== undefined) {
      startValue = renderValue(cursor.start_value, scope);
      if (typeof startValue !== 'string'
        && (typeof startValue !== 'number' || !Number.isSafeInteger(startValue))) {
        throw new ConfigurationError(`${streamName} IncrementingCountCursor start_value must resolve to a string or integer`);
      }
      if (typeof startValue === 'string' && !/^[+-]?\d+$/u.test(startValue)) {
        throw new ConfigurationError(`${streamName} IncrementingCountCursor start_value must resolve to an integer string`);
      }
    }
  }
  let startOption: CursorDefinition['startOption'];
  let endOption: CursorDefinition['endOption'];
  const startOptionValue = cursor.type === 'DatetimeBasedCursor'
    ? cursor.start_time_option
    : cursor.start_value_option;
  if (startOptionValue !== undefined) {
    const optionName = cursor.type === 'DatetimeBasedCursor' ? 'start_time_option' : 'start_value_option';
    startOption = compileCursorRequestOption(startOptionValue, `${streamName} ${optionName}`, config);
  }
  if (cursor.type === 'DatetimeBasedCursor' && cursor.end_time_option !== undefined) {
    endOption = compileCursorRequestOption(cursor.end_time_option, `${streamName} end_time_option`, config);
  }
  return {
    type: cursor.type,
    cursorField,
    ...(startDatetime === undefined ? {} : { startDatetime }),
    ...(endDatetime === undefined ? {} : { endDatetime }),
    ...(datetimeFormat === undefined ? {} : { datetimeFormat }),
    ...(cursorDatetimeFormats === undefined ? {} : { cursorDatetimeFormats }),
    ...(step === undefined ? {} : { step }),
    ...(cursorGranularity === undefined ? {} : { cursorGranularity }),
    ...(lookbackWindow === undefined ? {} : { lookbackWindow }),
    ...(isClientSideIncremental === undefined ? {} : { isClientSideIncremental }),
    ...(isDataFeed === undefined ? {} : { isDataFeed }),
    ...(isCompareStrictly === undefined ? {} : { isCompareStrictly }),
    ...(clamping === undefined ? {} : { clamping }),
    ...(globalSubstreamCursor === undefined ? {} : { globalSubstreamCursor }),
    ...(partitionFieldStart === undefined ? {} : { partitionFieldStart }),
    ...(partitionFieldEnd === undefined ? {} : { partitionFieldEnd }),
    ...(startValue === undefined ? {} : { startValue }),
    ...(startOption === undefined ? {} : { startOption }),
    ...(endOption === undefined ? {} : { endOption }),
    allowCatalogDefinedCursorField,
  };
}

function compileCursorRequestOption(
  value: unknown,
  optionName: string,
  config: JsonObject,
): NonNullable<CursorDefinition['startOption']> {
  const definition = asObject(value, optionName);
  const parameters = asJsonObject(definition.$parameters ?? definition.parameters ?? {}, `${optionName} parameters`);
  const scope = manifestParameterScope(parameters, { config });
  const option = compileRequestOption(value, optionName);
  const fieldName = option.fieldName === undefined
    ? undefined
    : requiredRenderedString(option.fieldName, scope, `${optionName}.field_name`);
  const fieldPath = option.fieldPath === undefined
    ? undefined
    : stringArray(renderValue(option.fieldPath, scope), `${optionName}.field_path`);
  const injectInto = option.injectInto;
  if (injectInto !== 'request_parameter' && injectInto !== 'header'
    && injectInto !== 'body_json' && injectInto !== 'body_data') {
    throw new ConfigurationError(`${optionName}.inject_into must be request_parameter, header, body_json, or body_data`);
  }
  if (injectInto !== 'body_json' && fieldName === undefined) {
    throw new ConfigurationError(`${optionName} requires field_name for ${injectInto} injection`);
  }
  if (injectInto === 'body_json' && fieldName === undefined && fieldPath === undefined) {
    throw new ConfigurationError(`${optionName} requires field_name or field_path for body_json injection`);
  }
  if (fieldPath?.length === 0) throw new ConfigurationError(`${optionName}.field_path must not be empty`);
  return {
    ...(fieldName === undefined ? {} : { fieldName }),
    ...(fieldPath === undefined ? {} : { fieldPath }),
    injectInto,
  };
}

function compileDatetimePartitioning(
  partitioning: CompiledPartitionRouters | undefined,
  cursor: CursorDefinition,
  config: JsonObject,
  streamName: string,
): CompiledPartitionRouters {
  if (cursor.type !== 'DatetimeBasedCursor') {
    throw new ConfigurationError(`${streamName} requires DatetimeBasedCursor for datetime partitioning`);
  }
  const baseSlices = (context: HttpPartitionProviderContext): AsyncIterable<HttpStreamSlice> => {
    if (partitioning?.partitionProvider !== undefined) return partitioning.partitionProvider(context);
    return (async function* () {
      for (const partition of partitioning?.partitions ?? [{}]) {
        yield { partition: structuredClone(partition) };
      }
    }());
  };
  return {
    requestOptions: partitioning?.requestOptions ?? [],
    partitionProvider: (providerContext) => (async function* () {
      const syncNow = Date.now();
      for await (const baseSlice of baseSlices(providerContext)) {
        if (baseSlice.partition === undefined) {
          yield baseSlice;
          continue;
        }
        const state = providerContext.stateForPartition?.(baseSlice.partition) ?? {};
        const windows = buildDatetimeWindows(
          cursor,
          config,
          state,
          syncNow,
          streamName,
          providerContext.globalCursorLookbackWindowMs,
        );
        if (windows.length === 0) {
          await baseSlice.afterSlice?.();
          if (baseSlice.dependencyState !== undefined) {
            yield { dependencyState: structuredClone(baseSlice.dependencyState) };
          }
          continue;
        }
        for (const [index, window] of windows.entries()) {
          const isFirst = index === 0;
          const isFinal = index === windows.length - 1;
          const startField = cursor.partitionFieldStart ?? 'start_time';
          const endField = cursor.partitionFieldEnd ?? 'end_time';
          if (Object.hasOwn(baseSlice.partition, startField) || Object.hasOwn(baseSlice.partition, endField)) {
            throw new ConfigurationError(`${streamName} datetime slice fields must be distinct from partition fields`);
          }
          const cursorSlice: JsonObject = {
            ...(baseSlice.cursorSlice ?? {}),
            [startField]: formatDatetime(window.start, cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT),
            [endField]: formatDatetime(window.end, cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT),
          };
          const { afterCheck, afterSlice, dependencyState, ...baseSliceFields } = baseSlice;
          yield {
            ...baseSliceFields,
            cursorSlice,
            cursorRange: {
              start: window.start,
              end: window.end,
              ...(window.exclusiveEnd === true ? { exclusiveEnd: true } : {}),
            },
            ...(isFirst && afterCheck !== undefined ? { afterCheck } : {}),
            ...(isFinal && afterSlice !== undefined ? { afterSlice } : {}),
            ...(isFinal && dependencyState !== undefined ? { dependencyState } : {}),
          };
        }
      }
    }()),
  };
}

interface DatetimeWindow {
  start: number;
  end: number;
  exclusiveEnd?: boolean;
}

interface IsoDuration {
  years: number;
  months: number;
  days: number;
  hours: number;
  minutes: number;
  seconds: number;
  milliseconds: number;
}

const DEFAULT_DATETIME_FORMAT = '%Y-%m-%dT%H:%M:%S.%f%z';
type DatetimeWeekday = Exclude<NonNullable<CursorDefinition['clamping']>['weekday'], undefined>;
const WEEKDAY_INDEX: Record<DatetimeWeekday, number> = {
  MONDAY: 0,
  TUESDAY: 1,
  WEDNESDAY: 2,
  THURSDAY: 3,
  FRIDAY: 4,
  SATURDAY: 5,
  SUNDAY: 6,
};

function buildDatetimeWindows(
  cursor: CursorDefinition,
  config: JsonObject,
  state: JsonObject,
  now: number,
  streamName: string,
  runtimeLookbackWindowMs?: number,
): DatetimeWindow[] {
  if (cursor.type !== 'DatetimeBasedCursor' || cursor.cursorField === undefined) {
    throw new ConfigurationError(`${streamName} DatetimeBasedCursor requires cursor_field`);
  }
  const configuredStart = renderDatetimeInput(cursor.startDatetime, config, now, cursor, `${streamName} start_datetime`);
  const configuredEnd = cursor.endDatetime === undefined
    ? now
    : renderDatetimeInput(cursor.endDatetime, config, now, cursor, `${streamName} end_datetime`);
  let start = configuredStart;
  const stateValue = readPath(state, cursor.cursorField);
  if (stateValue !== undefined && stateValue !== null) {
    let stateStart = parseDatetimeValue(stateValue, cursor, `${streamName} saved cursor`);
    if (cursor.lookbackWindow !== undefined) {
      stateStart = addIsoDuration(stateStart, parseIsoDuration(cursor.lookbackWindow, `${streamName} lookback_window`), -1);
    }
    if (runtimeLookbackWindowMs !== undefined && runtimeLookbackWindowMs > 0) {
      stateStart = Math.min(stateStart, parseDatetimeValue(stateValue, cursor, `${streamName} saved cursor`) - runtimeLookbackWindowMs);
    }
    start = Math.max(configuredStart, stateStart);
  }
  const end = Math.min(configuredEnd, now);
  if (end < start || cursor.isCompareStrictly === true && end === start) return [];

  if (cursor.clamping !== undefined) {
    return buildClampedDatetimeWindows(cursor, start, end, streamName);
  }

  if (cursor.step === undefined || cursor.cursorGranularity === undefined) return [{ start, end }];
  const step = parseIsoDuration(cursor.step, `${streamName} step`);
  const granularity = parseIsoDuration(cursor.cursorGranularity, `${streamName} cursor_granularity`);
  const windows: DatetimeWindow[] = [];
  let windowStart = start;
  while (windowStart <= end) {
    const nextStart = addIsoDuration(windowStart, step, 1);
    if (nextStart <= windowStart) throw new ConfigurationError(`${streamName} step must advance time`);
    const windowEnd = Math.min(end, addIsoDuration(nextStart, granularity, -1));
    if (windowEnd < windowStart) {
      throw new ConfigurationError(`${streamName} cursor_granularity must not exceed step`);
    }
    windows.push({ start: windowStart, end: windowEnd });
    if (windows.length > 100_000) throw new ConfigurationError(`${streamName} datetime cursor created too many windows`);
    windowStart = nextStart;
  }
  return windows;
}

function buildClampedDatetimeWindows(
  cursor: CursorDefinition,
  start: number,
  end: number,
  streamName: string,
): DatetimeWindow[] {
  const clamping = cursor.clamping;
  if (clamping === undefined) return [{ start, end }];
  const hasGranularity = cursor.cursorGranularity !== undefined;
  const granularity = hasGranularity
    ? parseIsoDuration(cursor.cursorGranularity!, `${streamName} cursor_granularity`)
    : clamping.target === 'DAY'
      ? { years: 0, months: 0, days: 0, hours: 0, minutes: 0, seconds: 1, milliseconds: 0 }
      : { years: 0, months: 0, days: 1, hours: 0, minutes: 0, seconds: 0, milliseconds: 0 };
  const latestCompleteBoundary = addIsoDuration(
    clampDatetimeBoundary(end, clamping, false),
    granularity,
    -1,
  );
  const firstBoundary = clampDatetimeBoundary(start, clamping, true);
  if (latestCompleteBoundary < firstBoundary
    || latestCompleteBoundary === firstBoundary && (cursor.isCompareStrictly === true || !hasGranularity)) {
    return [];
  }

  const step = cursor.step === undefined ? undefined : parseIsoDuration(cursor.step, `${streamName} step`);
  if (step !== undefined && hasGranularity
    && addIsoDuration(firstBoundary, granularity, 1) > addIsoDuration(firstBoundary, step, 1)) {
    throw new ConfigurationError(`${streamName} cursor_granularity must not exceed step`);
  }
  const finalUpper = hasGranularity ? latestCompleteBoundary : clampDatetimeBoundary(latestCompleteBoundary, clamping, true);
  const windows: DatetimeWindow[] = [];
  let currentLowerBoundary = firstBoundary;
  while (currentLowerBoundary <= latestCompleteBoundary) {
    const steppedUpper = step === undefined
      ? latestCompleteBoundary
      : addIsoDuration(currentLowerBoundary, step, 1);
    if (step !== undefined && steppedUpper <= currentLowerBoundary) {
      throw new ConfigurationError(`${streamName} step must advance time`);
    }
    // An inclusive final boundary may need its own window.
    const nextBoundary = clampDatetimeBoundary(steppedUpper, clamping, true);
    const hasReachedEnd = step === undefined || nextBoundary > latestCompleteBoundary
      || (!hasGranularity && nextBoundary === latestCompleteBoundary);
    const clampedUpper = hasReachedEnd ? finalUpper : nextBoundary;
    const clampedLower = clampDatetimeBoundary(currentLowerBoundary, clamping, true);
    if (clampedLower > clampedUpper
      || clampedLower === clampedUpper && (cursor.isCompareStrictly === true || !hasGranularity)) {
      break;
    }
    const windowEnd = hasGranularity && !hasReachedEnd
      ? addIsoDuration(clampedUpper, granularity, -1)
      : clampedUpper;
    if (windowEnd < clampedLower) break;
    windows.push({
      start: clampedLower,
      end: windowEnd,
      ...(!hasGranularity ? { exclusiveEnd: true } : {}),
    });
    if (hasReachedEnd || step === undefined) break;
    currentLowerBoundary = clampedUpper;
    if (windows.length > 100_000) throw new ConfigurationError(`${streamName} datetime cursor created too many windows`);
  }
  return windows;
}

function clampDatetimeBoundary(
  value: number,
  clamping: NonNullable<CursorDefinition['clamping']>,
  ceiling: boolean,
): number {
  const date = new Date(value);
  const midnight = utcTimestamp(
    date.getUTCFullYear(),
    date.getUTCMonth() + 1,
    date.getUTCDate(),
    0,
    0,
    0,
    0,
  );
  if (clamping.target === 'DAY') {
    return ceiling && midnight !== value ? midnight + 86_400_000 : midnight;
  }
  if (clamping.target === 'MONTH') {
    const monthStart = utcTimestamp(date.getUTCFullYear(), date.getUTCMonth() + 1, 1, 0, 0, 0, 0);
    if (ceiling && (date.getUTCDate() !== 1 || value !== midnight)) {
      return utcTimestamp(date.getUTCFullYear(), date.getUTCMonth() + 2, 1, 0, 0, 0, 0);
    }
    return monthStart;
  }
  const targetWeekday = clamping.weekday;
  if (targetWeekday === undefined) throw new ConfigurationError('WEEK clamping requires target_details.weekday');
  const weekday = (date.getUTCDay() + 6) % 7;
  const target = WEEKDAY_INDEX[targetWeekday];
  const daysToCeiling = weekday > target ? 7 - (weekday - target) : Math.abs(weekday - target);
  if (ceiling && daysToCeiling === 0 && value !== midnight) return midnight + 7 * 86_400_000;
  const delta = ceiling || daysToCeiling === 0 ? daysToCeiling : daysToCeiling - 7;
  return midnight + delta * 86_400_000;
}

function renderDatetimeInput(
  value: unknown,
  config: JsonObject,
  now: number,
  cursor: CursorDefinition,
  name: string,
): number {
  const definition = isObject(value) ? value : undefined;
  const datetime = definition?.datetime ?? value;
  const format = optionalString(definition?.datetime_format, `${name} datetime_format`)
    ?? cursor.datetimeFormat
    ?? DEFAULT_DATETIME_FORMAT;
  const inputCursor: CursorDefinition = { ...cursor, datetimeFormat: format, cursorDatetimeFormats: [format] };
  let rendered: unknown;
  let resolvedTimestamp: number | undefined;
  if (typeof datetime !== 'string') {
    rendered = renderValue(datetime, { config });
  } else {
    const template = /^\s*\{\{\s*(.*?)\s*\}\}\s*$/su.exec(datetime);
    let expression = (template?.[1] ?? datetime).trim();
    let outputFormat: string | undefined;
    const strftime = /^(.+?)\.strftime\(\s*(['"])(.*?)\2\s*\)$/u.exec(expression);
    if (strftime !== null) {
      expression = strftime[1]!.trim();
      outputFormat = strftime[3];
    }
    let timestamp: number | undefined;
    if (expression === 'now_utc()') {
      timestamp = now;
    } else if (expression === 'today_utc()') {
      const today = new Date(now);
      timestamp = Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate());
    } else {
      const relative = /^(day|week|month|year|hour|minute|second)_delta\(\s*(-?\d+(?:\.\d+)?)\s*\)$/u.exec(expression);
      if (relative !== null) {
        const amount = Number(relative[2]);
        if (!Number.isFinite(amount)) throw new ConfigurationError(`${name} relative datetime offset must be finite`);
        const unit = relative[1];
        if (unit === 'month' || unit === 'year') {
          if (!Number.isSafeInteger(amount)) throw new ConfigurationError(`${name} month and year offsets must be whole numbers`);
          const duration: IsoDuration = {
            years: unit === 'year' ? Math.abs(amount) : 0,
            months: unit === 'month' ? Math.abs(amount) : 0,
            days: 0,
            hours: 0,
            minutes: 0,
            seconds: 0,
            milliseconds: 0,
          };
          timestamp = addIsoDuration(now, duration, amount < 0 ? -1 : 1);
        } else {
          const scale = unit === 'week' ? 7 * 86_400_000
            : unit === 'day' ? 86_400_000
              : unit === 'hour' ? 3_600_000
                : unit === 'minute' ? 60_000 : 1_000;
          timestamp = now + amount * scale;
        }
      } else {
        rendered = renderValue(datetime, { config });
      }
    }
    if (timestamp !== undefined) {
      if (outputFormat === undefined) resolvedTimestamp = timestamp;
      else rendered = formatDatetime(timestamp, outputFormat);
    }
  }

  let timestamp = resolvedTimestamp ?? parseDatetimeValue(rendered, inputCursor, name);
  if (definition?.min_datetime !== undefined) {
    const minimum = parseDatetimeValue(renderValue(definition.min_datetime, { config }), inputCursor, `${name} min_datetime`);
    timestamp = Math.max(timestamp, minimum);
  }
  if (definition?.max_datetime !== undefined) {
    const maximum = parseDatetimeValue(renderValue(definition.max_datetime, { config }), inputCursor, `${name} max_datetime`);
    timestamp = Math.min(timestamp, maximum);
  }
  return timestamp;
}

function cursorBoolean(cursor: ManifestObject, key: string, streamName: string): boolean | undefined {
  const value = cursor[key];
  if (value === undefined) return undefined;
  if (typeof value !== 'boolean') throw new ConfigurationError(`${streamName} ${key} must be a boolean`);
  return value;
}

function optionalRenderedString(value: unknown, config: JsonObject, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  return requiredRenderedString(value, { config }, name);
}

function assertPositiveIsoDuration(value: string, name: string): void {
  if (isZeroIsoDuration(parseIsoDuration(value, name))) {
    throw new ConfigurationError(`${name} must be greater than zero`);
  }
}

function assertNonNegativeIsoDuration(value: string, name: string): void {
  parseIsoDuration(value, name);
}

function isZeroIsoDuration(value: IsoDuration): boolean {
  return value.years === 0 && value.months === 0 && value.days === 0
    && value.hours === 0 && value.minutes === 0 && value.seconds === 0 && value.milliseconds === 0;
}

function parseIsoDuration(value: string, name: string): IsoDuration {
  const week = /^P(\d+(?:\.\d+)?)W$/u.exec(value);
  if (week !== null) {
    const days = Number(week[1]) * 7;
    if (!Number.isSafeInteger(days)) throw new ConfigurationError(`${name} must be a valid ISO 8601 duration`);
    return { years: 0, months: 0, days, hours: 0, minutes: 0, seconds: 0, milliseconds: 0 };
  }
  const match = /^P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/u.exec(value);
  if (match === null || match.slice(1).every((part) => part === undefined)) {
    throw new ConfigurationError(`${name} must be a valid ISO 8601 duration`);
  }
  const seconds = Number(match[6] ?? 0);
  const result: IsoDuration = {
    years: Number(match[1] ?? 0),
    months: Number(match[2] ?? 0),
    days: Number(match[3] ?? 0),
    hours: Number(match[4] ?? 0),
    minutes: Number(match[5] ?? 0),
    seconds: Math.floor(seconds),
    milliseconds: Math.round((seconds % 1) * 1_000_000) / 1_000,
  };
  if (Object.entries(result).some(([key, part]) => !Number.isFinite(part) || part < 0
    || key !== 'milliseconds' && !Number.isSafeInteger(part))) {
    throw new ConfigurationError(`${name} must be a non-negative ISO 8601 duration`);
  }
  return result;
}

function addIsoDuration(timestamp: number, duration: IsoDuration, direction: 1 | -1): number {
  const date = new Date(timestamp);
  const originalDay = date.getUTCDate();
  date.setUTCDate(1);
  date.setUTCFullYear(date.getUTCFullYear() + direction * duration.years);
  date.setUTCMonth(date.getUTCMonth() + direction * duration.months);
  const daysInMonth = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
  date.setUTCDate(Math.min(originalDay, daysInMonth));
  const datePart = direction * (duration.days * 86_400_000);
  const timePart = direction * (
    duration.hours * 3_600_000 + duration.minutes * 60_000
    + duration.seconds * 1_000 + duration.milliseconds
  );
  return date.getTime() + datePart + timePart;
}

function expandDatetimeFormat(format: string): string {
  return format.replace(/%%|%[FTDRnxcX]/gu, (match) => {
    if (match === '%%') return match;
    const directive = match[1]!;
    const expanded: Record<string, string> = {
      F: '%Y-%m-%d',
      T: '%H:%M:%S',
      D: '%m/%d/%y',
      R: '%H:%M',
      n: '\n',
      x: '%m/%d/%Y',
      X: '%H:%M:%S',
      c: '%a %b %d %H:%M:%S %Y',
    };
    return expanded[directive] ?? match;
  });
}

function formatDatetime(timestamp: number, format: string): string {
  const wholeMilliseconds = Math.floor(timestamp);
  const submillisecondMicroseconds = Math.round((timestamp - wholeMilliseconds) * 1_000);
  const date = new Date(wholeMilliseconds);
  if (!Number.isFinite(date.getTime())) throw new ConfigurationError('Datetime cursor produced an invalid boundary');
  const expanded = expandDatetimeFormat(format);
  const weekdays = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
  const months = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  const hour12 = (date.getUTCHours() + 11) % 12 + 1;
  const dayOfYear = Math.floor((Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate())
    - Date.UTC(date.getUTCFullYear(), 0, 1)) / 86_400_000) + 1;
  const sundayWeek = Math.floor((dayOfYear - 1 + 7 - new Date(Date.UTC(date.getUTCFullYear(), 0, 1)).getUTCDay()) / 7);
  const mondayWeek = Math.floor((dayOfYear - 1 + 7 - (new Date(Date.UTC(date.getUTCFullYear(), 0, 1)).getUTCDay() + 6) % 7) / 7);
  let result = '';
  for (let index = 0; index < expanded.length; index += 1) {
    if (expanded[index] !== '%') {
      result += expanded[index];
      continue;
    }
    const remainder = expanded.slice(index);
    if (remainder.startsWith('%s_as_float')) {
      const absolute = Math.abs(timestamp);
      let seconds = Math.floor(absolute / 1_000);
      let micros = Math.round((absolute - seconds * 1_000) * 1_000);
      if (micros === 1_000_000) { seconds += 1; micros = 0; }
      const sign = timestamp < 0 && (seconds !== 0 || micros !== 0) ? '-' : '';
      result += `${sign}${seconds}.${String(micros).padStart(6, '0')}`;
      index += '%s_as_float'.length - 1;
      continue;
    }
    if (remainder.startsWith('%_ms')) {
      result += String(date.getUTCMilliseconds()).padStart(3, '0');
      index += '%_ms'.length - 1;
      continue;
    }
    if (remainder.startsWith('%ms')) {
      result += String(Math.trunc(timestamp));
      index += '%ms'.length - 1;
      continue;
    }
    if (remainder.startsWith('%:z')) {
      result += '+00:00';
      index += 2;
      continue;
    }
    const directive = expanded[index + 1];
    if (directive === undefined) {
      result += '%';
      continue;
    }
    index += 1;
    const year = date.getUTCFullYear();
    switch (directive) {
      case 'Y': result += String(year).padStart(4, '0'); break;
      case 'y': result += String(year % 100).padStart(2, '0'); break;
      case 'm': result += String(date.getUTCMonth() + 1).padStart(2, '0'); break;
      case 'd': result += String(date.getUTCDate()).padStart(2, '0'); break;
      case 'H': result += String(date.getUTCHours()).padStart(2, '0'); break;
      case 'I': result += String(hour12).padStart(2, '0'); break;
      case 'M': result += String(date.getUTCMinutes()).padStart(2, '0'); break;
      case 'S': result += String(date.getUTCSeconds()).padStart(2, '0'); break;
      case 'f': result += String(date.getUTCMilliseconds() * 1_000 + submillisecondMicroseconds).padStart(6, '0'); break;
      case 'z': result += '+0000'; break;
      case 'Z': result += 'UTC'; break;
      case 's': result += String(Math.floor(timestamp / 1_000)); break;
      case 'w': result += String(date.getUTCDay()); break;
      case 'j': result += String(dayOfYear).padStart(3, '0'); break;
      case 'U': result += String(sundayWeek).padStart(2, '0'); break;
      case 'W': result += String(mondayWeek).padStart(2, '0'); break;
      case 'a': result += weekdays[date.getUTCDay()]!.slice(0, 3); break;
      case 'A': result += weekdays[date.getUTCDay()]; break;
      case 'b': result += months[date.getUTCMonth()]!.slice(0, 3); break;
      case 'B': result += months[date.getUTCMonth()]; break;
      case 'p': result += date.getUTCHours() < 12 ? 'AM' : 'PM'; break;
      case '%': result += '%'; break;
      default: result += `%${directive}`; break;
    }
  }
  return result;
}

function parseDatetimeValue(value: unknown, cursor: CursorDefinition, name: string): number {
  if (typeof value === 'number' && Number.isFinite(value)) {
    const formats = [...(cursor.cursorDatetimeFormats ?? []), cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT];
    if (formats.some((format) => format.includes('%s_as_float') || format.includes('%s'))) return value * 1_000;
    return value;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`${name} must be a valid datetime string`);
  }
  const formats = [...(cursor.cursorDatetimeFormats ?? []), cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT];
  let matchedInvalidFormat = false;
  for (const format of formats) {
    const parsed = parseDatetimeWithFormat(value, format);
    if (parsed === null) matchedInvalidFormat = true;
    else if (parsed !== undefined) return parsed;
  }
  if (matchedInvalidFormat || hasInvalidIsoCalendarDate(value.trim())) {
    throw new ConfigurationError(`${name} does not match a supported datetime format`);
  }
  const isoTimestamp = isoDatetimeMilliseconds(value);
  if (isoTimestamp !== undefined) return isoTimestamp;
  const timestamp = Date.parse(value);
  if (Number.isFinite(timestamp)) return timestamp;
  throw new ConfigurationError(`${name} does not match a supported datetime format`);
}

function compareDatetimeValues(
  left: string | number,
  right: string | number,
  cursor: CursorDefinition,
  streamName: string,
): number {
  const difference = parseDatetimeValue(left, cursor, `${streamName} cursor value`)
    - parseDatetimeValue(right, cursor, `${streamName} cursor value`);
  const formats = [...(cursor.cursorDatetimeFormats ?? []), cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT];
  if (typeof left === 'string' && typeof right === 'string' && formats.every((format) => format.startsWith('%Y-%m-%d'))) {
    return compareIsoDatetimes(left, right) ?? difference;
  }
  return difference;
}

function parseDatetimeWithFormat(value: string, format: string): number | null | undefined {
  const expanded = expandDatetimeFormat(format);
  const fields: string[] = [];
  let pattern = '^';
  for (let index = 0; index < expanded.length; index += 1) {
    const character = expanded[index]!;
    if (character === '%') {
      const remainder = expanded.slice(index);
      const extendedTokens: Array<[string, string, string]> = [
        ['%s_as_float', 's_float', '[+-]?\\d+(?:\\.\\d+)?'],
        ['%_ms', '_ms', '\\d{1,3}'],
        ['%ms', 'epoch_ms', '[+-]?\\d+'],
      ];
      const extended = extendedTokens.find(([token]) => remainder.startsWith(token));
      if (extended !== undefined) {
        const [token, field, capture] = extended;
        pattern += `(${capture})`;
        fields.push(field);
        index += token.length - 1;
        continue;
      }
      const next = expanded[index + 1];
      if (next === undefined) return undefined;
      if (next === '%') {
        pattern += '%';
        index += 1;
        continue;
      }
      if (next === ':' && expanded[index + 2] === 'z') {
        pattern += '(Z|[+-]\\d{2}:\\d{2})';
        fields.push('z');
        index += 2;
        continue;
      }
      const capturePatterns: Record<string, string> = {
        Y: '\\d{4}', y: '\\d{2}', m: '\\d{1,2}', d: '\\d{1,2}',
        H: '\\d{1,2}', I: '\\d{1,2}', M: '\\d{1,2}', S: '\\d{1,2}',
        f: '\\d{1,6}', z: '|Z|[+-]\\d{2}:?\\d{2}', Z: '|[A-Za-z_]+',
        s: '[+-]?\\d+(?:\\.\\d+)?', j: '\\d{1,3}', p: 'AM|PM',
        b: '[A-Za-z]{3}', B: '[A-Za-z]+', a: '[A-Za-z]{3}', A: '[A-Za-z]+',
        w: '[0-6]', U: '\\d{1,2}', W: '\\d{1,2}',
      };
      const capture = capturePatterns[next];
      if (capture === undefined) return undefined;
      pattern += `(${capture})`;
      fields.push(next);
      index += 1;
      continue;
    }
    if (/\s/u.test(character)) {
      pattern += '\\s+';
    } else {
      pattern += character.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
    }
  }
  pattern += '$';
  const match = new RegExp(pattern, 'iu').exec(value.trim());
  if (match === null) return undefined;
  const parts = Object.create(null) as Record<string, string>;
  fields.forEach((field, index) => { parts[field] = match[index + 1]!; });
  if (parts.epoch_ms !== undefined) {
    const epoch = Number(parts.epoch_ms);
    return Number.isFinite(epoch) ? epoch : null;
  }
  if (parts.s_float !== undefined) {
    const epoch = Number(parts.s_float) * 1_000;
    return Number.isFinite(epoch) ? epoch : null;
  }
  if (parts.s !== undefined) {
    const epoch = Number(parts.s) * 1_000;
    return Number.isFinite(epoch) ? epoch : null;
  }

  let year = parts.Y === undefined ? 1900 : Number(parts.Y);
  if (parts.y !== undefined) {
    const shortYear = Number(parts.y);
    year = shortYear <= 68 ? 2000 + shortYear : 1900 + shortYear;
  }
  let month = parts.m === undefined ? 1 : Number(parts.m);
  if (parts.b !== undefined || parts.B !== undefined) {
    const monthName = (parts.b ?? parts.B)!.toLowerCase();
    const index = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december']
      .findIndex((candidate) => candidate.startsWith(monthName));
    if (index < 0) return null;
    month = index + 1;
  }
  let day = parts.d === undefined ? 1 : Number(parts.d);
  if (parts.j !== undefined) {
    const dayOfYear = Number(parts.j);
    if (dayOfYear < 1 || dayOfYear > (isLeapYear(year) ? 366 : 365)) return null;
    const first = utcTimestamp(year, 1, 1, 0, 0, 0, 0);
    const derived = new Date(first + (dayOfYear - 1) * 86_400_000);
    month = derived.getUTCMonth() + 1;
    day = derived.getUTCDate();
  }
  if (parts.U !== undefined || parts.W !== undefined) {
    const week = Number(parts.U ?? parts.W);
    if (week > 53) return null;
    const weekdayName = parts.a ?? parts.A;
    const weekday = parts.w !== undefined ? Number(parts.w) : weekdayName === undefined ? undefined
      : ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday']
        .findIndex((name) => name.startsWith(weekdayName.toLowerCase()));
    if (weekday !== undefined) {
      if (weekday < 0) return null;
      const jan1Weekday = new Date(utcTimestamp(year, 1, 1, 0, 0, 0, 0)).getUTCDay();
      const weekDayIndex = parts.W === undefined ? weekday : (weekday + 6) % 7;
      const jan1WeekdayIndex = parts.W === undefined ? jan1Weekday : (jan1Weekday + 6) % 7;
      const ordinal = week === 0 ? 1 + weekDayIndex - jan1WeekdayIndex
        : 1 + (7 - jan1WeekdayIndex) % 7 + (week - 1) * 7 + weekDayIndex;
      const first = utcTimestamp(year, 1, 1, 0, 0, 0, 0);
      const derived = new Date(first + (ordinal - 1) * 86_400_000);
      year = derived.getUTCFullYear();
      month = derived.getUTCMonth() + 1;
      day = derived.getUTCDate();
    }
  }
  const hourInput = parts.H ?? parts.I;
  let hour = hourInput === undefined ? 0 : Number(hourInput);
  if (parts.I !== undefined) {
    if (hour < 1 || hour > 12) return null;
    hour %= 12;
    if (parts.p?.toUpperCase() === 'PM') hour += 12;
  }
  const minute = parts.M === undefined ? 0 : Number(parts.M);
  const second = parts.S === undefined ? 0 : Number(parts.S);
  const microseconds = parts.f === undefined
    ? Number(parts._ms ?? 0) * 1_000
    : Number(parts.f.padEnd(6, '0'));
  const millisecond = Math.floor(microseconds / 1_000);
  const submillisecondMicroseconds = microseconds % 1_000;
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)
    || hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59) return null;
  let timestamp = utcTimestamp(year, month, day, hour, minute, second, millisecond) + submillisecondMicroseconds / 1_000;
  const timezone = parts.z;
  if (timezone !== undefined && timezone !== '' && timezone.toUpperCase() !== 'Z') {
    const sign = timezone.startsWith('-') ? -1 : 1;
    const digits = timezone.slice(1).replace(':', '');
    const offsetHours = Number(digits.slice(0, 2));
    const offsetMinutes = Number(digits.slice(2, 4));
    if (offsetHours > 23 || offsetMinutes > 59) return null;
    timestamp -= sign * (offsetHours * 60 + offsetMinutes) * 60_000;
  }
  if (parts.Z !== undefined && parts.Z !== '' && !['UTC', 'GMT', 'Z'].includes(parts.Z.toUpperCase())) return undefined;
  return timestamp;
}

function utcTimestamp(year: number, month: number, day: number, hour: number, minute: number, second: number, millisecond: number): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, millisecond);
  return date.getTime();
}

function isLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function daysInMonth(year: number, month: number): number {
  return month === 2 ? isLeapYear(year) ? 29 : 28 : [4, 6, 9, 11].includes(month) ? 30 : 31;
}

interface CursorRequestOptionBinding {
  option: NonNullable<CursorDefinition['startOption']>;
  boundary: 'start' | 'end';
}

function cursorRequestOptions(cursor: CursorDefinition | undefined): CursorRequestOptionBinding[] {
  if (cursor === undefined) return [];
  const result: CursorRequestOptionBinding[] = [];
  if (cursor.startOption !== undefined) result.push({ option: cursor.startOption, boundary: 'start' });
  if (cursor.type === 'DatetimeBasedCursor' && cursor.endOption !== undefined) {
    result.push({ option: cursor.endOption, boundary: 'end' });
  }
  return result;
}

function cursorRequestValue(
  cursor: CursorDefinition,
  context: HttpRequestContext,
  scope: Record<string, unknown>,
  boundary: 'start' | 'end' = 'start',
): string | number | undefined {
  if (cursor.type === 'SyncTokenCursor') {
    const state = context.currentState ?? context.streamState;
    if (context.streamPartition === undefined && state.state_type !== 'sync_token') {
      return cursor.initialToken;
    }
    const current = readPath(state, ['token']);
    if (typeof current === 'string' && current.length > 0) return current;
    if (typeof current === 'number' && Number.isSafeInteger(current)) return String(current);
    return cursor.initialToken;
  }
  if (cursor.type === 'DatetimeBasedCursor') {
    const range = context.cursorRange?.[boundary];
    if (range !== undefined) return formatDatetime(range, cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT);
    const sliceField = boundary === 'start' ? cursor.partitionFieldStart : cursor.partitionFieldEnd;
    const slicedValue = sliceField === undefined ? undefined : context.cursorSlice?.[sliceField];
    if (typeof slicedValue === 'string' || typeof slicedValue === 'number') return String(slicedValue);
    if (boundary === 'end' && cursor.endDatetime !== undefined) {
      const renderedEnd = renderValue(cursor.endDatetime, scope);
      return primitiveString(renderedEnd, 'end_datetime');
    }
    if (boundary === 'start' && cursor.startDatetime !== undefined) {
      const renderedStart = renderValue(cursor.startDatetime, scope);
      return primitiveString(renderedStart, 'start_datetime');
    }
    return undefined;
  }
  const cursorField = context.cursorField ?? cursor.cursorField;
  if (cursorField === undefined) throw new ConfigurationError('Cursor field is required for record-based incremental sync');
  const current = readPath(context.streamState, cursorField);
  if (current !== undefined && current !== null) {
    if (typeof current === 'number' || typeof current === 'string') return current;
    return primitiveString(current, 'cursor value');
  }
  const startValue = cursor.startValue;
  if (startValue === undefined) return undefined;
  const rendered = renderValue(startValue, scope);
  if (cursor.type === 'IncrementingCountCursor' && typeof rendered === 'number') return rendered;
  return primitiveString(rendered, 'start_value');
}

function updateSyncTokenState(
  cursor: CursorDefinition,
  streamName: string,
  currentState: JsonObject,
  body: unknown,
  response: Response,
  context: HttpRequestContext,
): JsonObject | undefined {
  if (cursor.type !== 'SyncTokenCursor' || cursor.tokenPath === undefined) {
    throw new ConfigurationError(`${streamName} requires SyncTokenCursor token_path`);
  }
  const tokenValue = readPath(body, cursor.tokenPath);
  const hasToken = tokenValue !== undefined && tokenValue !== null && tokenValue !== '';
  const completed = cursor.completionCondition === undefined
    ? hasToken
    : shouldApplyTransformation(cursor.completionCondition, {
      ...requestScope(context.config, context),
      headers: headersObject(response.headers),
      response: body,
    });
  if (!completed || !hasToken) return undefined;

  const token = syncTokenValue(tokenValue, `${streamName} response token`);
  const currentToken = currentState.token;
  if (currentToken === token && typeof currentState.committed_at === 'string'
    && (context.streamPartition !== undefined && currentState.state_type === undefined
      || context.streamPartition === undefined && currentState.state_type === 'sync_token')) return currentState;
  const nextState = {
    token,
    committed_at: new Date().toISOString(),
  };
  return context.streamPartition === undefined
    ? { state_type: 'sync_token', ...nextState }
    : nextState;
}

function syncTokenValue(value: unknown, name: string): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return String(value);
  throw new ConfigurationError(`${name} must resolve to a string or safe integer`);
}

function compareIncrementingCountValues(left: string | number, right: string | number): number {
  const leftInteger = integerCursorValue(left);
  const rightInteger = integerCursorValue(right);
  return leftInteger < rightInteger ? -1 : leftInteger > rightInteger ? 1 : 0;
}

function integerCursorValue(value: string | number): bigint {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) {
      throw new ConfigurationError('IncrementingCountCursor values must be safe integers');
    }
    return BigInt(value);
  }
  if (!/^[+-]?\d+$/u.test(value)) {
    throw new ConfigurationError('IncrementingCountCursor values must be integer strings');
  }
  try {
    return BigInt(value);
  } catch (error) {
    throw new ConfigurationError('IncrementingCountCursor value is not a valid integer', { cause: error });
  }
}

interface CompiledPagination {
  strategy: HttpPaginationStrategy;
  type: string;
  pageSize?: number;
  pageSizeOption?: CompiledPaginationRequestOption;
  pageTokenOption?: CompiledPaginationRequestOption;
  stopCondition?: unknown;
  streamingSafe: boolean;
  usesBodyData: boolean;
  usesBodyJson: boolean;
  params(context: HttpRequestContext): Record<string, string | number | boolean>;
  headers(context: HttpRequestContext): Record<string, string | number | boolean>;
  bodyData(context: HttpRequestContext): Record<string, string | number | boolean>;
  bodyJson(context: HttpRequestContext): Array<{ fieldPath: string[]; value: JsonValue }>;
  nextPageToken(
    body: unknown,
    response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): JsonObject | undefined | Promise<JsonObject | undefined>;
}

interface PartitionRequestOption {
  partitionField: string;
  fieldName: string;
  fieldPath?: string[];
  injectInto: 'request_parameter' | 'header' | 'body_json' | 'body_data';
}

interface CompiledPartitionRouters {
  partitions?: JsonObject[];
  partitionProvider?(context: HttpPartitionProviderContext): AsyncIterable<HttpStreamSlice>;
  requestOptions: PartitionRequestOption[];
  customRouters?: CompiledCustomPartitionRouter[];
}

interface CompiledCustomPartitionRouter {
  component: DeclarativeCustomPartitionRouter;
  parameters: JsonObject;
  parentConfigs?: ParentPartitionConfig[];
}

interface ExtractedRecordValues {
  values: unknown[];
  pageRecordCount: number;
}

interface CompiledRecordExtractor {
  usesUnion: boolean;
  requiresBuffering: boolean;
  decodeResponse?(response: Response): Promise<unknown>;
  streamResponse?(response: Response): AsyncIterable<unknown>;
  extract(body: unknown, response: Response | undefined, context: HttpRequestContext): Promise<ExtractedRecordValues>;
}

interface CompiledRecordExpander {
  requiresBuffering: boolean;
  expand(record: unknown, context: HttpRequestContext): Promise<unknown[]>;
}

type TruncatedListRetrieverReader = (
  parentRecord: JsonObject,
  context: HttpRequestContext,
) => AsyncIterable<unknown> | Promise<AsyncIterable<unknown>>;

type CompileTruncatedListRetriever = (
  value: unknown,
  expanderName: string,
  inheritedParameters: JsonObject,
) => TruncatedListRetrieverReader;

interface CompiledRecordFilter {
  requiresBuffering: boolean;
  apply(records: JsonObject[], context: HttpRequestContext): Promise<JsonObject[]>;
}

interface ParentPartitionConfig {
  stream: HttpStream;
  parentKey: string[];
  partitionField: string;
  extraFields: string[][];
  requestOption?: PartitionRequestOption;
  incrementalDependency: boolean;
}

async function customPartitionCombinations(
  routers: CompiledCustomPartitionRouter[],
  context: HttpPartitionProviderContext,
  streamName: string,
): Promise<HttpStreamSlice[][]> {
  let combinations: HttpStreamSlice[][] = [[]];
  for (const [routerIndex, router] of routers.entries()) {
    const parentStreamConfigs = router.parentConfigs?.map((parent) => ({
      parentKey: [...parent.parentKey],
      partitionField: parent.partitionField,
    }));
    const produced = await router.component.streamSlices({
      ...context,
      configuration: context.config,
      parameters: structuredClone(router.parameters),
      streamName,
      ...(parentStreamConfigs === undefined ? {} : {
        parentStreamConfigs,
        readParentStreamRecords: (index) => {
          const parent = router.parentConfigs?.[index];
          if (parent === undefined) {
            throw new ConfigurationError(`${streamName} custom partition router parent stream index ${index} is not configured`);
          }
          return readCustomPartitionRouterParentRecords(parent, context);
        },
      }),
    });
    const slices: HttpStreamSlice[] = [];
    let sliceIndex = 0;
    for await (const rawSlice of iterateDeclarativeIterable<HttpStreamSlice>(
      produced,
      `${streamName} CustomPartitionRouter[${routerIndex}] streamSlices`,
    )) {
      slices.push(normalizeCustomPartitionSlice(rawSlice, `${streamName} CustomPartitionRouter[${routerIndex}][${sliceIndex}]`));
      sliceIndex += 1;
    }
    combinations = combinations.flatMap((existing) => slices.map((slice) => [
      mergePartitionSlices([...existing, slice], streamName),
    ]));
    if (combinations.length === 0) break;
  }
  return combinations;
}

function readCustomPartitionRouterParentRecords(
  parent: ParentPartitionConfig,
  context: HttpPartitionProviderContext,
): AsyncIterable<DeclarativeCustomPartitionRouterParentRecord> {
  return (async function* () {
    const initialState = context.stateForStream?.(parent.stream.name, parent.stream.namespace) ?? {};
    const records = parent.stream.readRecords(
      context.client,
      context.config,
      initialState,
      context.authenticator,
      context.signal,
      'full_refresh',
      context.stateForStream,
      undefined,
      undefined,
      undefined,
      undefined,
      0,
      1,
      undefined,
      context.requestConcurrencyLimiter,
    );
    for await (const result of records) {
      if (result.record === undefined) continue;
      yield {
        record: result.record,
        streamPartition: result.streamPartition ?? {},
      };
    }
  }());
}

function normalizeCustomPartitionSlice(value: unknown, label: string): HttpStreamSlice {
  const slice = asObject(value, label);
  const result: HttpStreamSlice = { ...slice } as HttpStreamSlice;
  if (slice.partition !== undefined) result.partition = asJsonObject(slice.partition, `${label} partition`);
  if (slice.extraFields !== undefined) result.extraFields = asJsonObject(slice.extraFields, `${label} extraFields`);
  if (slice.cursorSlice !== undefined) result.cursorSlice = asJsonObject(slice.cursorSlice, `${label} cursorSlice`);
  if (slice.dependencyState !== undefined) result.dependencyState = asJsonObject(slice.dependencyState, `${label} dependencyState`);
  return result;
}

function mergeCustomRouterJsonBody(target: JsonObject, source: JsonObject, streamName: string, path: string[] = []): void {
  for (const [key, value] of Object.entries(source)) {
    const fieldPath = [...path, key];
    if (Object.hasOwn(target, key)) {
      const current = target[key]!;
      if (isJsonObjectValue(current) && isJsonObjectValue(value)) {
        mergeCustomRouterJsonBody(current, value, streamName, fieldPath);
        continue;
      }
      if (!customRouterJsonValuesEqual(current, value)) {
        throw new ConfigurationError(`${streamName} CustomPartitionRouter request body JSON conflicts at ${fieldPath.join('.')}`);
      }
      continue;
    }
    Object.defineProperty(target, key, {
      value: structuredClone(value),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
}

function customRouterJsonValuesEqual(left: JsonValue, right: JsonValue): boolean {
  if (left === right) return true;
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => (
      customRouterJsonValuesEqual(value, right[index]!)
    ));
  }
  if (isJsonObjectValue(left) && isJsonObjectValue(right)) {
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    return leftKeys.length === rightKeys.length
      && leftKeys.every((key) => Object.hasOwn(right, key)
        && customRouterJsonValuesEqual(left[key]!, right[key]!));
  }
  return false;
}

function mergePartitionSlices(slices: HttpStreamSlice[], streamName: string): HttpStreamSlice {
  const result: HttpStreamSlice = {};
  const partition: JsonObject = {};
  const extraFields: JsonObject = {};
  const cursorSlice: JsonObject = {};
  const dependencyState: JsonObject = {};
  const afterCheck: Array<() => void | Promise<void>> = [];
  const afterSlice: Array<() => void | Promise<void>> = [];
  let hasPartition = false;
  let hasExtraFields = false;
  let hasCursorSlice = false;
  let hasDependencyState = false;

  for (const slice of slices) {
    Object.assign(result, slice);
    if (slice.partition !== undefined) {
      hasPartition = true;
      for (const [field, value] of Object.entries(slice.partition)) {
        if (Object.hasOwn(partition, field)) {
          if (field === 'parent_slice' && isObject(partition[field]) && isObject(value)) {
            if (Object.keys(value).length === 0) continue;
            if (Object.keys(partition[field]).length === 0) {
              setJsonObjectField(partition, field, structuredClone(value) as JsonValue);
              continue;
            }
            if (customRouterJsonValuesEqual(partition[field] as JsonValue, value as JsonValue)) continue;
          }
          throw new ConfigurationError(`${streamName} partition routers use the duplicate field ${field}`);
        }
        setJsonObjectField(partition, field, structuredClone(value) as JsonValue);
      }
    }
    if (slice.extraFields !== undefined) {
      hasExtraFields = true;
      for (const [field, value] of Object.entries(slice.extraFields)) {
        setJsonObjectField(extraFields, field, structuredClone(value) as JsonValue);
      }
    }
    if (slice.cursorSlice !== undefined) {
      hasCursorSlice = true;
      for (const [field, value] of Object.entries(slice.cursorSlice)) {
        setJsonObjectField(cursorSlice, field, structuredClone(value) as JsonValue);
      }
    }
    if (slice.dependencyState !== undefined) {
      hasDependencyState = true;
      for (const [field, value] of Object.entries(slice.dependencyState)) {
        setJsonObjectField(dependencyState, field, structuredClone(value) as JsonValue);
      }
    }
    if (slice.afterCheck !== undefined) afterCheck.push(slice.afterCheck);
    if (slice.afterSlice !== undefined) afterSlice.push(slice.afterSlice);
  }

  if (hasPartition) result.partition = partition;
  if (hasExtraFields) result.extraFields = extraFields;
  if (hasCursorSlice) result.cursorSlice = cursorSlice;
  if (hasDependencyState) result.dependencyState = dependencyState;
  if (afterCheck.length > 0) {
    result.afterCheck = async () => {
      for (const action of afterCheck) await action();
    };
  }
  if (afterSlice.length > 0) {
    result.afterSlice = async () => {
      for (const action of afterSlice) await action();
    };
  }
  return result;
}

function compileParentPartitionConfigs(
  value: unknown,
  config: JsonObject,
  streamName: string,
  childHasCursor: boolean,
  root: ManifestObject,
  buildParentStream: (definition: ManifestObject) => HttpStream,
): ParentPartitionConfig[] {
  if (!Array.isArray(value) || value.length === 0) {
    throw new ConfigurationError(`${streamName} SubstreamPartitionRouter needs at least one parent_stream_config`);
  }
  return value.map((rawParent, parentIndex) => {
    const parentConfig = asObject(rawParent, `${streamName} parent_stream_configs[${parentIndex}]`);
    assertType(parentConfig, 'ParentStreamConfig', `${streamName} parent_stream_configs[${parentIndex}]`);
    const parentDefinition = asObject(resolveReferences(parentConfig.stream, root), `${streamName} parent stream`);
    const parentStream = buildParentStream(parentDefinition);
    const parentKey = requiredRenderedString(parentConfig.parent_key, { config }, `${streamName} parent_key`);
    const partitionField = requiredRenderedString(parentConfig.partition_field, { config }, `${streamName} partition_field`);
    const incrementalDependency = parentConfig.incremental_dependency === true;
    if (incrementalDependency && !childHasCursor) {
      throw new ConfigurationError(`${streamName} incremental_dependency requires an incremental child stream`);
    }
    if (incrementalDependency && !parentStream.supportsIncremental) {
      throw new ConfigurationError(`${streamName} incremental_dependency requires an incremental parent stream`);
    }
    const rawExtraFields = parentConfig.extra_fields;
    const extraFields = rawExtraFields === undefined || rawExtraFields === null
      ? []
      : Array.isArray(rawExtraFields)
        ? rawExtraFields.map((path, fieldIndex) => stringArray(
          renderValue(path, { config }),
          `${streamName} extra_fields[${fieldIndex}]`,
        ))
        : (() => { throw new ConfigurationError(`${streamName} parent extra_fields must be an array`); })();
    const rawRequestOption = parentConfig.request_option;
    const option = rawRequestOption === undefined || rawRequestOption === null
      ? undefined
      : compileCursorRequestOption(rawRequestOption, `${streamName} parent request_option`, config);
    if (option !== undefined && option.injectInto !== 'body_json' && option.fieldName === undefined) {
      throw new ConfigurationError(`${streamName} parent request_option requires field_name`);
    }
    const requestOption = option === undefined ? undefined : {
      partitionField,
      fieldName: option.fieldName ?? option.fieldPath!.join('.'),
      ...(option.fieldPath === undefined ? {} : { fieldPath: option.fieldPath }),
      injectInto: option.injectInto,
    };
    return {
      stream: parentStream,
      parentKey: manifestPath(parentKey),
      partitionField,
      extraFields,
      ...(requestOption === undefined ? {} : { requestOption }),
      incrementalDependency,
    };
  });
}

function compilePartitionRouters(
  value: unknown,
  config: JsonObject,
  streamName: string,
  childHasCursor: boolean,
  root: ManifestObject,
  buildParentStream: (definition: ManifestObject) => HttpStream,
  customPartitionRouterClasses: ReadonlyMap<string, DeclarativeCustomPartitionRouterConstructor>,
  client: HttpClient,
  baseDirectory: string,
): CompiledPartitionRouters | undefined {
  if (value === undefined || value === null) return undefined;
  const definitions = Array.isArray(value) ? value : [value];
  if (definitions.length === 0) return undefined;
  const substreams = definitions.filter((definition) => isObject(definition) && definition.type === 'SubstreamPartitionRouter');
  if (substreams.length > 1) {
    const other = definitions.filter((definition) => !substreams.includes(definition));
    const groups = [...substreams.map((router) => [router]), ...(other.length === 0 ? [] : [other])];
    const branches = groups.map((group) => compilePartitionRouters(
      group, config, streamName, childHasCursor, root, buildParentStream, customPartitionRouterClasses, client, baseDirectory,
    )!);
    const incrementalRouters = substreams.map((router) => isObject(router) && Array.isArray(router.parent_stream_configs)
      ? router.parent_stream_configs.filter((parent) => isObject(parent) && parent.incremental_dependency === true)
      : []);
    const hasIncrementalParents = incrementalRouters.some((parents) => parents.length > 0);
    const compileBranch = (router: ManifestObject) => compilePartitionRouters(
      [router], config, streamName, childHasCursor, root, buildParentStream, customPartitionRouterClasses, client, baseDirectory,
    )!;
    const incrementalBranches = hasIncrementalParents ? incrementalRouters.map((parents, index) => parents.length === 0
      ? undefined
      : compileBranch({ ...asObject(substreams[index], streamName), parent_stream_configs: parents })) : [];
    const readBranches = hasIncrementalParents ? branches.map((branch, index) => {
      if (index >= substreams.length || incrementalRouters[index]!.length === 0) return branch;
      const router = asObject(substreams[index], streamName);
      const parents = router.parent_stream_configs as unknown[];
      return compileBranch({ ...router, parent_stream_configs: parents.map((parent) => ({
        ...asObject(parent, `${streamName} parent_stream_config`), incremental_dependency: false,
      })) });
    }) : branches;
    return {
      requestOptions: branches.flatMap((branch) => branch.requestOptions),
      customRouters: branches.flatMap((branch) => branch.customRouters ?? []),
      partitionProvider: async function* (context) {
        const changedPartitions = incrementalBranches.map(() => new Set<string>());
        const coveredPartitions = incrementalBranches.map(() => new Set<string>());
        const initialDependencyState = isObject(context.initialState.parent_state)
          ? structuredClone(context.initialState.parent_state) as JsonObject : {};
        const finalDependencyState = structuredClone(initialDependencyState);
        const changedStateKeys = new Map<string, JsonValue>();
        let hasDependencyState = false;
        if (hasIncrementalParents && context.syncMode !== 'incremental') {
          throw new ConfigurationError(`${streamName} incremental_dependency requires an incremental child sync`);
        }
        // Read changes first, then use full parent snapshots to cover combinations with older records.
        for (const [index, branch] of incrementalBranches.entries()) {
          if (branch === undefined) continue;
          let branchState: JsonObject | undefined;
          for await (const slice of branch.partitionProvider!(context)) {
            if (slice.partition !== undefined) changedPartitions[index]!.add(JSON.stringify(slice.partition));
            if (slice.dependencyState !== undefined) branchState = slice.dependencyState;
          }
          if (branchState === undefined) continue;
          hasDependencyState = true;
          for (const [key, value] of Object.entries(branchState)) {
            const initial = Object.hasOwn(initialDependencyState, key) ? initialDependencyState[key] : undefined;
            if (initial !== undefined && customRouterJsonValuesEqual(initial, value)) continue;
            const previous = changedStateKeys.get(key);
            if (previous !== undefined && !customRouterJsonValuesEqual(previous, value)) {
              throw new ConfigurationError(`${streamName} incremental parents use conflicting state for ${key}`);
            }
            changedStateKeys.set(key, structuredClone(value));
            setJsonObjectField(finalDependencyState, key, structuredClone(value));
          }
        }
        if (hasIncrementalParents && changedPartitions.every((partitions) => partitions.size === 0)) {
          if (hasDependencyState) yield { dependencyState: finalDependencyState };
          return;
        }
        const iterators = readBranches.map((branch) => (branch.partitionProvider?.(context) ?? (async function* () {
          for (const partition of branch.partitions ?? []) yield { partition };
        }()))[Symbol.asyncIterator]());
        const caches: HttpStreamSlice[][] = branches.map(() => []);
        const finished = branches.map(() => false);
        const lastChangedBranch = changedPartitions.reduce((last, partitions, index) => partitions.size > 0 ? index : last, -1);
        let matchingLastSlices: HttpStreamSlice[] | undefined;
        const visit = async function* (index: number, slices: HttpStreamSlice[], affected: boolean): AsyncGenerator<HttpStreamSlice> {
          if (hasIncrementalParents && !affected && index > lastChangedBranch) return;
          if (index === branches.length) {
            if (hasIncrementalParents) {
              let affected = false;
              for (const [branchIndex, slice] of slices.entries()) {
                if (slice.partition === undefined) continue;
                const key = JSON.stringify(slice.partition);
                if (!changedPartitions[branchIndex]?.has(key)) continue;
                coveredPartitions[branchIndex]!.add(key);
                affected = true;
              }
              if (!affected) return;
            }
            yield mergePartitionSlices(slices, streamName);
            return;
          }
          const cache = caches[index]!;
          if (hasIncrementalParents && !affected && index === lastChangedBranch) {
            if (matchingLastSlices === undefined) {
              while (!finished[index]) {
                const next = await iterators[index]!.next();
                if (next.done) finished[index] = true;
                else cache.push(next.value);
              }
              matchingLastSlices = cache.filter((slice) => slice.partition !== undefined
                && changedPartitions[index]!.has(JSON.stringify(slice.partition)));
            }
            for (const slice of matchingLastSlices) yield* visit(index + 1, [...slices, slice], true);
            return;
          }
          for (let position = 0; ; position++) {
            if (position === cache.length && !finished[index]) {
              const next = await iterators[index]!.next();
              if (next.done) finished[index] = true;
              else cache.push(next.value);
            }
            const slice = cache[position];
            if (slice === undefined) break;
            const changed = slice.partition !== undefined && changedPartitions[index]?.has(JSON.stringify(slice.partition)) === true;
            yield* visit(index + 1, [...slices, slice], affected || changed);
          }
        };
        try {
          yield* visit(0, [], false);
        } finally {
          for (const iterator of iterators) await iterator.return?.();
        }
        // A parent cursor can only advance once every affected child combination has finished.
        const allChangesCovered = changedPartitions.every((partitions, index) =>
          [...partitions].every((key) => coveredPartitions[index]!.has(key)));
        if (hasDependencyState && allChangesCovered) yield { dependencyState: finalDependencyState };
      },
    };
  }
  if (definitions.some((definition) => isObject(definition) && definition.type === 'UnionPartitionRouter')) {
    const unionIndex = definitions.findIndex((definition) => isObject(definition) && definition.type === 'UnionPartitionRouter');
    const outerRouters = definitions.filter((_definition, index) => index !== unionIndex);
    if (outerRouters.some((definition) => !isObject(definition) || definition.type !== 'ListPartitionRouter')) {
      throw new ConfigurationError(`${streamName} UnionPartitionRouter can be combined with ListPartitionRouter components`);
    }
    const union = asObject(definitions[unionIndex], `${streamName} UnionPartitionRouter`);
    const partitionField = requiredRenderedString(union.partition_field, { config }, `${streamName} union partition_field`);
    if (!Array.isArray(union.partition_routers) || union.partition_routers.length < 2) {
      throw new ConfigurationError(`${streamName} UnionPartitionRouter needs at least two partition_routers`);
    }
    const branches = union.partition_routers.map((branch) => compilePartitionRouters(
      branch,
      config,
      streamName,
      childHasCursor,
      root,
      buildParentStream,
      customPartitionRouterClasses,
      client,
      baseDirectory,
    ));
    if (branches.some((branch) => branch === undefined)) {
      throw new ConfigurationError(`${streamName} UnionPartitionRouter child routers must be configured`);
    }
    if (branches.some((branch) => branch!.requestOptions.length > 0
      || branch!.customRouters?.some(({ component }) => (
        component.requestParams !== undefined
        || component.requestHeaders !== undefined
        || component.requestBodyData !== undefined
        || component.requestBodyJson !== undefined
      )))) {
      throw new ConfigurationError(`${streamName} UnionPartitionRouter child routers use stream_partition values directly`);
    }
    const outerPartitions: JsonObject[] = [{}];
    const outerRequestOptions: PartitionRequestOption[] = [];
    for (const router of outerRouters) {
      const listRouter = compileListPartitionRouters(router, config, streamName)!;
      for (const partition of listRouter.partitions!) {
        const field = Object.keys(partition)[0];
        if (field === partitionField || field !== undefined && outerPartitions.some((existing) => Object.hasOwn(existing, field))) {
          throw new ConfigurationError(`${streamName} partition routers must use distinct cursor_field values`);
        }
      }
      const product = outerPartitions.flatMap((partition) => listRouter.partitions!.map((routerPartition) => ({
        ...partition,
        ...routerPartition,
      })));
      outerPartitions.splice(0, outerPartitions.length, ...product);
      outerRequestOptions.push(...listRouter.requestOptions);
    }
    return compileUnionPartitionRouter(
      branches as CompiledPartitionRouters[],
      partitionField,
      outerPartitions,
      outerRequestOptions,
      streamName,
    );
  }

  if (definitions.some((definition) => isObject(definition) && definition.type === 'GroupingPartitionRouter')) {
    const groupingIndexes = definitions.flatMap((definition, index) =>
      isObject(definition) && definition.type === 'GroupingPartitionRouter' ? [index] : []);
    if (groupingIndexes.length !== 1) {
      throw new ConfigurationError(`${streamName} supports one GroupingPartitionRouter per retriever`);
    }
    const groupingIndex = groupingIndexes[0]!;
    const outerRouters = definitions.filter((_definition, index) => index !== groupingIndex);
    if (outerRouters.some((definition) => !isObject(definition) || definition.type !== 'ListPartitionRouter')) {
      throw new ConfigurationError(`${streamName} GroupingPartitionRouter can be combined with ListPartitionRouter components`);
    }
    const grouping = asObject(definitions[groupingIndex], `${streamName} GroupingPartitionRouter`);
    assertType(grouping, 'GroupingPartitionRouter', `${streamName} GroupingPartitionRouter`);
    const groupSize = positiveInteger(grouping.group_size, `${streamName} group_size`);
    const deduplicate = grouping.deduplicate === undefined ? true : grouping.deduplicate;
    if (typeof deduplicate !== 'boolean') {
      throw new ConfigurationError(`${streamName} GroupingPartitionRouter deduplicate must be a boolean`);
    }
    const underlying = compilePartitionRouters(
      grouping.underlying_partition_router,
      config,
      streamName,
      childHasCursor,
      root,
      buildParentStream,
      customPartitionRouterClasses,
      client,
      baseDirectory,
    );
    if (underlying === undefined) {
      throw new ConfigurationError(`${streamName} GroupingPartitionRouter needs an underlying_partition_router`);
    }
    if (underlying.requestOptions.length > 0) {
      throw new ConfigurationError(`${streamName} GroupingPartitionRouter underlying routers use stream_partition values directly`);
    }

    let outerPartitions: JsonObject[] = [{}];
    const outerRequestOptions: PartitionRequestOption[] = [];
    for (const router of outerRouters) {
      const listRouter = compileListPartitionRouters(router, config, streamName)!;
      const fields = new Set(listRouter.partitions!.flatMap((partition) => Object.keys(partition)));
      for (const field of fields) {
        if (outerPartitions.some((existing) => Object.hasOwn(existing, field))) {
          throw new ConfigurationError(`${streamName} partition routers must use distinct cursor_field values`);
        }
      }
      outerPartitions = outerPartitions.flatMap((partition) => listRouter.partitions!.map((routerPartition) => ({
        ...partition,
        ...routerPartition,
      })));
      outerRequestOptions.push(...listRouter.requestOptions);
    }
    return compileGroupingPartitionRouter(
      underlying,
      groupSize,
      deduplicate,
      outerPartitions,
      outerRequestOptions,
      streamName,
    );
  }

  let partitions: JsonObject[] = [{}];
  const requestOptions: PartitionRequestOption[] = [];
  const listCursorFields = new Set<string>();
  let parentConfigs: ParentPartitionConfig[] | undefined;
  const customRouters: CompiledCustomPartitionRouter[] = [];
  for (const [index, rawDefinition] of definitions.entries()) {
    const definition = asObject(rawDefinition, `${streamName} partition_router[${index}]`);
    const definitionType = typeof definition.type === 'string'
      ? definition.type
      : typeof definition.class_name === 'string'
        ? 'CustomPartitionRouter'
        : undefined;
    if (definitionType === 'ListPartitionRouter') {
      const cursorField = requiredRenderedString(definition.cursor_field, { config }, `${streamName} partition cursor_field`);
      if (listCursorFields.has(cursorField)) {
        throw new ConfigurationError(`${streamName} partition routers must use distinct cursor_field values`);
      }
      listCursorFields.add(cursorField);
      const listRouter = compileListPartitionRouters(definition, config, streamName)!;
      partitions = partitions.flatMap((partition) => listRouter.partitions!.map((routerPartition) => ({
        ...partition,
        ...routerPartition,
      })));
      requestOptions.push(...listRouter.requestOptions);
      continue;
    }
    if (definitionType === 'CustomPartitionRouter') {
      const className = requiredString(definition, 'class_name', `${streamName} CustomPartitionRouter`);
      const CustomRouter = customPartitionRouterClasses.get(className);
      if (CustomRouter === undefined) {
        throw new ConfigurationError(`Custom partition router class ${className} is not loaded`);
      }
      const parameters = customComponentParameters(
        definition,
        config,
        `${streamName} CustomPartitionRouter parameters`,
      );
      const customRouter = new CustomRouter({
        parameters,
        configuration: config,
        client,
        streamName,
        baseDirectory,
      });
      if (typeof customRouter.streamSlices !== 'function') {
        throw new ConfigurationError(`Custom partition router class ${className} must implement streamSlices`);
      }
      if (customRouter.requestBodyData !== undefined && customRouter.requestBodyJson !== undefined) {
        throw new ConfigurationError(`Custom partition router class ${className} cannot implement both requestBodyData and requestBodyJson`);
      }
      const parentConfigs = definition.parent_stream_configs === undefined || definition.parent_stream_configs === null
        ? undefined
        : compileParentPartitionConfigs(
          definition.parent_stream_configs,
          config,
          streamName,
          childHasCursor,
          root,
          buildParentStream,
        );
      for (const parent of parentConfigs ?? []) {
        if (parent.incrementalDependency) {
          throw new ConfigurationError(`${streamName} custom partition router parent_stream_configs do not support incremental_dependency`);
        }
        if (parent.requestOption !== undefined) requestOptions.push(parent.requestOption);
      }
      customRouters.push({
        component: customRouter,
        parameters,
        ...(parentConfigs === undefined ? {} : { parentConfigs }),
      });
      continue;
    }
    if (definitionType !== 'SubstreamPartitionRouter') {
      throw new ConfigurationError(`${streamName} partition_router type ${String(definitionType)} is not supported`);
    }
    if (parentConfigs !== undefined) {
      throw new ConfigurationError(`${streamName} supports one SubstreamPartitionRouter per retriever`);
    }
    const rawParentConfigs = definition.parent_stream_configs;
    if (!Array.isArray(rawParentConfigs) || rawParentConfigs.length === 0) {
      throw new ConfigurationError(`${streamName} SubstreamPartitionRouter needs at least one parent_stream_config`);
    }
    parentConfigs = compileParentPartitionConfigs(
      rawParentConfigs,
      config,
      streamName,
      childHasCursor,
      root,
      buildParentStream,
    );
    for (const parent of parentConfigs) {
      if (parent.requestOption !== undefined) requestOptions.push(parent.requestOption);
    }
  }

  if (parentConfigs !== undefined && parentConfigs.some((parent) => listCursorFields.has(parent.partitionField))) {
    throw new ConfigurationError(`${streamName} partition routers must use distinct partition fields`);
  }
  if (parentConfigs === undefined && customRouters.length === 0) return { partitions, requestOptions };
  if (parentConfigs === undefined) {
    return {
      requestOptions,
      customRouters,
      partitionProvider: async function* (context) {
        const combinations = await customPartitionCombinations(customRouters, context, streamName);
        for (const combination of combinations) {
          for (const staticPartition of partitions) {
            yield mergePartitionSlices([
              ...combination,
              { partition: structuredClone(staticPartition) },
            ], streamName);
          }
        }
      },
    };
  }
  return {
    requestOptions,
    ...(customRouters.length === 0 ? {} : { customRouters }),
    partitionProvider: async function* (context) {
      const customCombinations = await customPartitionCombinations(customRouters, context, streamName);
      if (parentConfigs!.some((parent) => parent.incrementalDependency) && context.syncMode !== 'incremental') {
        throw new ConfigurationError(`${streamName} incremental_dependency requires an incremental child sync`);
      }
      const dependencyStates = isObject(context.initialState.parent_state)
        ? structuredClone(context.initialState.parent_state) as JsonObject
        : {};
      for (const parent of parentConfigs!) {
        const parentName = parentStateKey(parent.stream);
        const parentState = isObject(context.initialState.parent_state) ? context.initialState.parent_state : undefined;
        const nestedState = parentState === undefined
          ? undefined
          : (Object.hasOwn(parentState, parent.stream.name) ? parentState[parent.stream.name] : undefined)
            ?? (Object.hasOwn(parentState, parentName) ? parentState[parentName] : undefined);
        const initialParentState = isObject(nestedState)
          ? structuredClone(nestedState) as JsonObject
          : context.stateForStream?.(parent.stream.name, parent.stream.namespace) ?? {};
        if (parent.incrementalDependency && !Object.hasOwn(dependencyStates, parentName)) {
          setJsonObjectField(dependencyStates, parentName, structuredClone(initialParentState) as JsonValue);
        }
        const parentMode = parent.incrementalDependency ? 'incremental' : 'full_refresh';
        const parentRecords = parent.stream.readRecords(
          context.client,
          context.config,
          initialParentState,
          context.authenticator,
          context.signal,
          parentMode,
          context.stateForStream,
          undefined,
          undefined,
          undefined,
          undefined,
          0,
          1,
          undefined,
          context.requestConcurrencyLimiter,
        );
        for await (const parentResult of parentRecords) {
          if (parentResult.record === undefined) {
            if (parent.incrementalDependency) {
              setJsonObjectField(dependencyStates, parentName, structuredClone(parentResult.streamState) as JsonValue);
              yield { dependencyState: structuredClone(dependencyStates) };
            }
            continue;
          }
          if (parent.incrementalDependency) {
            setJsonObjectField(dependencyStates, parentName, structuredClone(parentResult.streamState) as JsonValue);
          }
          const parentValue = readPath(parentResult.record, parent.parentKey);
          if (parentValue === undefined || parentValue === null) {
            if (parent.incrementalDependency) {
              yield { dependencyState: structuredClone(dependencyStates) };
            }
            continue;
          }
          if (typeof parentValue !== 'string' && typeof parentValue !== 'number' && typeof parentValue !== 'boolean') {
            throw new ConfigurationError(`${streamName} parent_key must resolve to a scalar value`);
          }
          const extraFields = parent.extraFields.length === 0
            ? undefined
            : Object.fromEntries(parent.extraFields.map((path) => [
              path.join('.'),
              readPath(parentResult.record!, path) ?? null,
            ])) as JsonObject;
          const partition: JsonObject = {
            [parent.partitionField]: parentValue,
            parent_slice: parentResult.streamPartition ?? {},
          };
          if (partitions.length === 0) {
            if (parent.incrementalDependency) yield { dependencyState: structuredClone(dependencyStates) };
            continue;
          }
          const sliceCount = customCombinations.length * partitions.length;
          if (sliceCount === 0) {
            if (parent.incrementalDependency) yield { dependencyState: structuredClone(dependencyStates) };
            continue;
          }
          let sliceIndex = 0;
          for (const combination of customCombinations) {
            for (const staticPartition of partitions) {
              const combined = mergePartitionSlices([
                ...combination,
                {
                  partition,
                  ...(extraFields === undefined ? {} : { extraFields }),
                },
                { partition: structuredClone(staticPartition) },
              ], streamName);
              yield {
                ...combined,
                ...(parent.incrementalDependency && sliceIndex === sliceCount - 1
                  ? { dependencyState: structuredClone(dependencyStates) }
                  : {}),
              };
              sliceIndex += 1;
            }
          }
        }
      }
    },
  };
}

function compileUnionPartitionRouter(
  branches: CompiledPartitionRouters[],
  partitionField: string,
  outerPartitions: JsonObject[],
  requestOptions: PartitionRequestOption[],
  streamName: string,
): CompiledPartitionRouters {
  return {
    requestOptions,
    partitionProvider: async function* (context) {
      const seen = new Set<string>();
      const initialDependencyState = isObject(context.initialState.parent_state)
        ? structuredClone(context.initialState.parent_state) as JsonObject
        : {};
      let dependencyState: JsonObject | undefined;
      for (const branch of branches) {
        const branchUpdatedKeys = new Set<string>();
        const branchSlices: AsyncIterable<HttpStreamSlice> = branch.partitionProvider === undefined
          ? (async function* () {
            for (const partition of branch.partitions ?? []) yield { partition };
          }())
          : branch.partitionProvider(context);
        for await (const slice of branchSlices) {
          if (slice.dependencyState !== undefined) {
            const nextDependencyState = structuredClone(dependencyState ?? initialDependencyState);
            for (const [key, parentState] of Object.entries(slice.dependencyState)) {
              if (!branchUpdatedKeys.has(key)
                && JSON.stringify(parentState) === JSON.stringify(
                  Object.hasOwn(initialDependencyState, key) ? initialDependencyState[key] : undefined,
                )) continue;
              branchUpdatedKeys.add(key);
              setJsonObjectField(nextDependencyState, key, structuredClone(parentState) as JsonValue);
            }
            dependencyState = nextDependencyState;
          }
          if (slice.partition === undefined) {
            if (dependencyState !== undefined) yield { dependencyState: structuredClone(dependencyState) };
            continue;
          }
          const value = Object.hasOwn(slice.partition, partitionField) ? slice.partition[partitionField] : undefined;
          if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
            throw new ConfigurationError(`${streamName} union child partition must include scalar ${partitionField}`);
          }
          const key = `${typeof value}:${JSON.stringify(value)}`;
          if (seen.has(key)) {
            if (slice.dependencyState !== undefined && dependencyState !== undefined) {
              yield { dependencyState: structuredClone(dependencyState) };
            }
            continue;
          }
          seen.add(key);
          const movedFields = Object.fromEntries(Object.entries(slice.partition)
            .filter(([field]) => field !== partitionField)) as JsonObject;
          const extraFields = { ...(slice.extraFields ?? {}), ...movedFields };
          if (outerPartitions.length === 0) {
            if (dependencyState !== undefined) yield { dependencyState: structuredClone(dependencyState) };
            continue;
          }
          for (const [outerIndex, outerPartition] of outerPartitions.entries()) {
            yield {
              partition: { [partitionField]: value, ...structuredClone(outerPartition) },
              ...(Object.keys(extraFields).length === 0 ? {} : { extraFields }),
              ...(dependencyState === undefined || outerIndex < outerPartitions.length - 1
                ? {}
                : { dependencyState: structuredClone(dependencyState) }),
            };
          }
        }
      }
    },
  };
}

function compileGroupingPartitionRouter(
  underlying: CompiledPartitionRouters,
  groupSize: number,
  deduplicate: boolean,
  outerPartitions: JsonObject[],
  requestOptions: PartitionRequestOption[],
  streamName: string,
): CompiledPartitionRouters {
  return {
    requestOptions,
    ...(underlying.customRouters === undefined ? {} : { customRouters: underlying.customRouters }),
    partitionProvider: async function* (context) {
      const slices: AsyncIterable<HttpStreamSlice> = underlying.partitionProvider === undefined
        ? (async function* () {
          for (const partition of underlying.partitions ?? []) yield { partition };
        }())
        : underlying.partitionProvider(context);
      let batch: HttpStreamSlice[] = [];
      let partitionField: string | undefined;
      let partitionShape: string | undefined;
      let dependencyState: JsonObject | undefined;
      const seen = new Set<string>();

      const emitBatch = async function* (
        groupedBatch: HttpStreamSlice[],
        groupedDependencyState: JsonObject | undefined,
      ): AsyncGenerator<HttpStreamSlice> {
        const firstPartition = groupedBatch[0]?.partition;
        if (firstPartition === undefined) return;
        const groupedPartition = Object.fromEntries(Object.keys(firstPartition).map((field) => [
          field,
          groupedBatch.map((slice) => slice.partition?.[field] ?? null),
        ])) as JsonObject;
        const extraFieldNames = new Set(groupedBatch.flatMap((slice) => Object.keys(slice.extraFields ?? {})));
        const extraFields = Object.fromEntries(Array.from(extraFieldNames, (field) => [
          field,
          groupedBatch.map((slice) => slice.extraFields !== undefined && Object.hasOwn(slice.extraFields, field)
            ? slice.extraFields[field]!
            : null),
        ])) as JsonObject;

        if (outerPartitions.length === 0) {
          if (groupedDependencyState !== undefined) {
            yield { dependencyState: structuredClone(groupedDependencyState) };
          }
          return;
        }
        for (const [outerIndex, outerPartition] of outerPartitions.entries()) {
          for (const field of Object.keys(outerPartition)) {
            if (Object.hasOwn(groupedPartition, field)) {
              throw new ConfigurationError(`${streamName} grouped and outer partition fields must be distinct`);
            }
          }
          yield {
            partition: { ...groupedPartition, ...structuredClone(outerPartition) },
            ...(Object.keys(extraFields).length === 0 ? {} : { extraFields }),
            ...(groupedDependencyState === undefined || outerIndex < outerPartitions.length - 1
              ? {}
              : { dependencyState: structuredClone(groupedDependencyState) }),
          };
        }
      };

      for await (const slice of slices) {
        if (slice.dependencyState !== undefined) {
          dependencyState = structuredClone(slice.dependencyState);
        }
        if (slice.partition === undefined) {
          if (batch.length === 0 && dependencyState !== undefined) {
            yield { dependencyState: structuredClone(dependencyState) };
            dependencyState = undefined;
          }
          continue;
        }

        const fields = Object.keys(slice.partition).sort();
        const routingFields = fields.filter((field) => field !== 'parent_slice');
        if (routingFields.length !== 1) {
          throw new ConfigurationError(`${streamName} GroupingPartitionRouter requires one partition field apart from parent_slice`);
        }
        const currentField = routingFields[0]!;
        const currentShape = JSON.stringify(fields);
        if ((partitionField !== undefined && partitionField !== currentField)
          || (partitionShape !== undefined && partitionShape !== currentShape)) {
          throw new ConfigurationError(`${streamName} GroupingPartitionRouter underlying partition fields must be consistent`);
        }
        partitionField = currentField;
        partitionShape = currentShape;
        const value = slice.partition[currentField]!;
        const identity = `${typeof value}:${JSON.stringify(value)}`;
        if (deduplicate && seen.has(identity)) continue;
        seen.add(identity);
        batch.push(slice);

        if (batch.length === groupSize) {
          yield* emitBatch(batch, dependencyState);
          batch = [];
          partitionField = undefined;
          partitionShape = undefined;
          dependencyState = undefined;
          seen.clear();
        }
      }

      if (batch.length > 0) {
        yield* emitBatch(batch, dependencyState);
      } else if (dependencyState !== undefined) {
        yield { dependencyState: structuredClone(dependencyState) };
      }
    },
  };
}

function parentStateKey(stream: HttpStream): string {
  return stream.namespace === undefined || stream.namespace === null
    ? stream.name
    : `${stream.namespace}.${stream.name}`;
}

function manifestPath(value: string): string[] {
  const path = value.includes('/') ? value.split('/') : value.split('.');
  return path.filter((segment) => segment.length > 0);
}

function compileListPartitionRouters(
  value: unknown,
  config: JsonObject,
  streamName: string,
): CompiledPartitionRouters | undefined {
  if (value === undefined || value === null) return undefined;
  const definitions = Array.isArray(value) ? value : [value];
  if (definitions.length === 0) throw new ConfigurationError(`${streamName} partition_router must not be empty`);

  let partitions: JsonObject[] = [{}];
  const requestOptions: PartitionRequestOption[] = [];
  const cursorFields = new Set<string>();
  for (const [index, rawDefinition] of definitions.entries()) {
    const definition = asObject(rawDefinition, `${streamName} partition_router[${index}]`);
    assertType(definition, 'ListPartitionRouter', `${streamName} partition_router[${index}]`);
    const cursorField = requiredRenderedString(definition.cursor_field, { config }, `${streamName} partition cursor_field`);
    if (cursorFields.has(cursorField)) {
      throw new ConfigurationError(`${streamName} partition routers must use distinct cursor_field values`);
    }
    cursorFields.add(cursorField);
    const renderedValues = renderValue(definition.values, { config });
    const values = renderedValues === undefined || renderedValues === null ? [] : typeof renderedValues === 'string'
      ? [renderedValues]
      : stringArray(renderedValues, `${streamName} partition values`);
    const option = definition.request_option === undefined
      ? undefined
      : compileRequestOption(definition.request_option, `${streamName} partition request_option`);
    if (option !== undefined) {
      if (option.fieldName === undefined
        || option.injectInto !== 'request_parameter' && option.injectInto !== 'header') {
        throw new ConfigurationError(`${streamName} partition request_option supports request_parameter and header injection`);
      }
      requestOptions.push({
        partitionField: cursorField,
        fieldName: option.fieldName,
        injectInto: option.injectInto,
      });
    }

    const routerPartitions = values.map((partitionValue): JsonObject => {
      const partition: JsonObject = {};
      Object.defineProperty(partition, cursorField, {
        value: partitionValue,
        enumerable: true,
        configurable: true,
        writable: true,
      });
      return partition;
    });
    partitions = partitions.flatMap((partition) => routerPartitions.map((routerPartition) => ({
      ...partition,
      ...routerPartition,
    })));
  }
  return { partitions, requestOptions };
}

function partitionValue(
  context: HttpRequestContext,
  field: string,
  streamName: string,
): string | number | boolean | undefined {
  const value = context.streamPartition?.[field];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
    throw new ConfigurationError(`${streamName} partition value ${field} must be scalar`);
  }
  return value;
}

type CompiledRecordTransformation = (record: JsonObject, context: HttpRequestContext) => JsonObject;
function compileRecordExtractor(
  value: unknown,
  config: JsonObject,
  streamName: string,
  customClasses: ReadonlyMap<string, DeclarativeCustomRecordExtractorConstructor>,
  baseDirectory: string,
  compileTruncatedListRetriever?: CompileTruncatedListRetriever,
): CompiledRecordExtractor {
  const extractor = asObject(value, `${streamName} extractor`);
  if (extractor.type === 'ResponseToFileExtractor') {
    const preserveNaValues = extractor.preserve_na_values ?? false;
    if (typeof preserveNaValues !== 'boolean') {
      throw new ConfigurationError(streamName + ' ResponseToFileExtractor preserve_na_values must be a boolean');
    }
    const streamResponse = (response: Response): AsyncIterable<unknown> => (
      streamResponseToFileCsv(response, preserveNaValues, streamName)
    );
    return {
      usesUnion: false,
      requiresBuffering: false,
      streamResponse,
      decodeResponse: async (response) => {
        const records: JsonObject[] = [];
        for await (const record of streamResponse(response)) {
          if (!isObject(record)) {
            throw new ConfigurationError(streamName + ' ResponseToFileExtractor returned a non-object row');
          }
          records.push(record as JsonObject);
        }
        return records;
      },
      extract: async (body) => {
        const values = Array.isArray(body) ? body : isObject(body) ? [body] : [];
        return { values, pageRecordCount: values.length };
      },
    };
  }
  if (extractor.type === 'DpathExtractor') {
    const parameters = asJsonObject(extractor.$parameters ?? extractor.parameters ?? {}, `${streamName} extractor parameters`);
    const recordExpander = extractor.record_expander === undefined || extractor.record_expander === null
      ? undefined
      : compileRecordExpander(
        extractor.record_expander,
        config,
        streamName,
        compileTruncatedListRetriever,
      );
    return {
      usesUnion: false,
      requiresBuffering: recordExpander?.requiresBuffering ?? false,
      extract: async (body, _response, context) => {
        const fieldPath = stringArray(
          renderValue(extractor.field_path ?? [], requestScope(config, context, parameters)),
          `${streamName} extractor field_path`, [],
        );
        const extractedValues = extractValuesAtPath(body, fieldPath);
        const values: unknown[] = [];
        for (const record of extractedValues) {
          if (recordExpander === undefined) values.push(record);
          else values.push(...await recordExpander.expand(record, context));
        }
        return { values, pageRecordCount: values.length };
      },
    };
  }
  if (extractor.type === 'CustomRecordExtractor') {
    const className = requiredString(extractor, 'class_name', `${streamName} CustomRecordExtractor`);
    const CustomExtractor = customClasses.get(className);
    if (CustomExtractor === undefined) {
      throw new ConfigurationError(`Custom record extractor class ${className} is not loaded`);
    }
    const parameters = customComponentParameters(
      extractor,
      config,
      `${streamName} CustomRecordExtractor parameters`,
    );
    const customExtractor = new CustomExtractor({ parameters, configuration: config, streamName, baseDirectory });
    if (typeof customExtractor.extractRecords !== 'function') {
      throw new ConfigurationError(`Custom record extractor class ${className} must implement extractRecords`);
    }
    return {
      usesUnion: false,
      requiresBuffering: true,
      extract: async (body, response, context) => {
        const extracted = await customExtractor.extractRecords(
          body,
          response,
          customRecordComponentContext(context, streamName),
        );
        const values = await collectDeclarativeIterable<unknown>(
          extracted,
          `${streamName} CustomRecordExtractor result`,
        );
        return { values, pageRecordCount: values.length };
      },
    };
  }
  if (extractor.type !== 'CombinedExtractor') {
    throw new ConfigurationError(`${streamName} extractor type ${String(extractor.type)} is not supported`);
  }
  if (!Array.isArray(extractor.extractors) || extractor.extractors.length === 0) {
    throw new ConfigurationError(`${streamName} CombinedExtractor needs at least one extractor`);
  }
  const mode = optionalString(extractor.mode, `${streamName} CombinedExtractor mode`) ?? 'union';
  if (mode !== 'union' && mode !== 'first_match') {
    throw new ConfigurationError(`${streamName} CombinedExtractor mode must be union or first_match`);
  }
  const skipEmptyRecords = extractor.skip_empty_records === undefined ? false : extractor.skip_empty_records;
  if (typeof skipEmptyRecords !== 'boolean') {
    throw new ConfigurationError(`${streamName} CombinedExtractor skip_empty_records must be a boolean`);
  }
  const extractors = extractor.extractors.map((child) => compileRecordExtractor(
    child,
    config,
    streamName,
    customClasses,
    baseDirectory,
    compileTruncatedListRetriever,
  ));
  const streamingExtractors = extractors.filter((child) => child.streamResponse !== undefined);
  if (streamingExtractors.length > 1) {
    throw new ConfigurationError(streamName + ' CombinedExtractor supports one streaming response extractor');
  }
  const responseDecoderExtractor = extractors.find((child) => child.decodeResponse !== undefined);
  return {
    usesUnion: mode === 'union' || extractors.some((child) => child.usesUnion),
    requiresBuffering: extractors.some((child) => child.requiresBuffering),
    ...(streamingExtractors[0]?.streamResponse === undefined
      ? {}
      : { streamResponse: streamingExtractors[0].streamResponse }),
    ...(responseDecoderExtractor?.decodeResponse === undefined
      ? {}
      : { decodeResponse: responseDecoderExtractor.decodeResponse }),
    extract: async (body, response, context) => {
      if (mode === 'union') {
        const results: ExtractedRecordValues[] = [];
        for (const child of extractors) results.push(await child.extract(body, response, context));
        const values = results.flatMap((result) => skipEmptyRecords
          ? result.values.filter((record) => !isEmptyExtractedRecord(record))
          : result.values);
        return {
          values,
          pageRecordCount: results.reduce((count, result) => count + result.pageRecordCount, 0),
        };
      }

      let skippedPageRecordCount = 0;
      for (const child of extractors) {
        const result = await child.extract(body, response, context);
        const values = skipEmptyRecords
          ? result.values.filter((record) => !isEmptyExtractedRecord(record))
          : result.values;
        if (values.length > 0) return { values, pageRecordCount: result.pageRecordCount };
        if (skippedPageRecordCount === 0 && result.pageRecordCount > 0) {
          skippedPageRecordCount = result.pageRecordCount;
        }
      }
      return {
        values: [],
        pageRecordCount: skippedPageRecordCount,
      };
    },
  };
}

function customRecordComponentContext(
  context: HttpRequestContext,
  streamName: string,
): DeclarativeCustomRecordComponentContext {
  return {
    configuration: context.config,
    streamName,
    streamState: structuredClone(context.streamState),
    streamPartition: structuredClone(context.streamPartition ?? {}),
    streamSlice: streamSliceScope(context),
    ...(context.nextPageToken === undefined ? {} : { nextPageToken: structuredClone(context.nextPageToken) }),
    pageNumber: context.pageNumber,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  };
}

async function collectDeclarativeIterable<T>(value: unknown, name: string): Promise<T[]> {
  const resolved: unknown = await value;
  if (Array.isArray(resolved)) return [...resolved] as T[];
  if (resolved === null || typeof resolved !== 'object') {
    throw new ConfigurationError(`${name} must return an iterable`);
  }
  const asyncIterator = Reflect.get(resolved, Symbol.asyncIterator);
  if (typeof asyncIterator === 'function') {
    const values: T[] = [];
    for await (const entry of resolved as AsyncIterable<T>) values.push(entry);
    return values;
  }
  const iterator = Reflect.get(resolved, Symbol.iterator);
  if (typeof iterator === 'function') {
    return [...resolved as Iterable<T>];
  }
  throw new ConfigurationError(`${name} must return an iterable`);
}

function iterateDeclarativeIterable<T>(value: unknown, name: string): AsyncIterable<T> {
  return (async function* () {
    const resolved: unknown = await value;
    if (Array.isArray(resolved)) {
      yield* resolved as T[];
      return;
    }
    if (resolved === null || (typeof resolved !== 'object' && typeof resolved !== 'function')) {
      throw new ConfigurationError(`${name} must return an iterable`);
    }
    const asyncIterator = Reflect.get(resolved, Symbol.asyncIterator);
    if (typeof asyncIterator === 'function') {
      for await (const entry of resolved as AsyncIterable<T>) yield entry;
      return;
    }
    const iterator = Reflect.get(resolved, Symbol.iterator);
    if (typeof iterator === 'function') {
      yield* resolved as Iterable<T>;
      return;
    }
    throw new ConfigurationError(`${name} must return an iterable`);
  }());
}

function isEmptyExtractedRecord(value: unknown): boolean {
  if (value === null || value === undefined || value === '') return true;
  if (Array.isArray(value)) return value.length === 0;
  return isObject(value) && Object.keys(value).length === 0;
}

function compileRecordExpander(
  value: unknown,
  config: JsonObject,
  streamName: string,
  compileTruncatedListRetriever?: CompileTruncatedListRetriever,
): CompiledRecordExpander {
  const expander = asObject(value, `${streamName} RecordExpander`);
  assertType(expander, 'RecordExpander', `${streamName} RecordExpander`);
  const parametersValue = expander.$parameters ?? expander.parameters;
  const parameters = parametersValue === undefined || parametersValue === null
    ? {}
    : asJsonObject(parametersValue, `${streamName} RecordExpander parameters`);
  const scope = { ...parameters, config };
  const expandPath = stringArray(
    renderValue(expander.expand_records_from_field, scope),
    `${streamName} RecordExpander expand_records_from_field`,
  );
  const truncationIndicatorPath = expander.truncation_indicator_path === undefined
    || expander.truncation_indicator_path === null
    ? []
    : stringArray(
      renderValue(expander.truncation_indicator_path, scope),
      `${streamName} RecordExpander truncation_indicator_path`,
    );
  const hasTruncatedListRetriever = expander.truncated_list_retriever !== undefined
    && expander.truncated_list_retriever !== null;
  if (hasTruncatedListRetriever && truncationIndicatorPath.length === 0) {
    throw new ConfigurationError(`${streamName} RecordExpander requires truncation_indicator_path with truncated_list_retriever`);
  }
  const containsGlob = (path: string[]): boolean => path.some((segment) => (
    segment.includes('*') || segment.includes('?') || segment.includes('[')
  ));
  if (hasTruncatedListRetriever && containsGlob(truncationIndicatorPath)) {
    throw new ConfigurationError(`${streamName} RecordExpander truncation_indicator_path cannot contain glob characters`);
  }
  if (hasTruncatedListRetriever && containsGlob(expandPath)) {
    throw new ConfigurationError(`${streamName} RecordExpander expand_records_from_field cannot contain glob characters with truncated_list_retriever`);
  }
  if (hasTruncatedListRetriever && compileTruncatedListRetriever === undefined) {
    throw new ConfigurationError(`${streamName} RecordExpander cannot compile truncated_list_retriever in this context`);
  }
  const truncatedListRetriever = hasTruncatedListRetriever
    ? compileTruncatedListRetriever!(expander.truncated_list_retriever, `${streamName} RecordExpander`, parameters)
    : undefined;
  const remainOriginalRecord = expander.remain_original_record ?? false;
  if (typeof remainOriginalRecord !== 'boolean') {
    throw new ConfigurationError(`${streamName} RecordExpander remain_original_record must be a boolean`);
  }
  const mergeParent = expander.merge_parent ?? false;
  if (typeof mergeParent !== 'boolean') {
    throw new ConfigurationError(`${streamName} RecordExpander merge_parent must be a boolean`);
  }
  if (mergeParent && expandPath.includes('*')) {
    throw new ConfigurationError(`${streamName} RecordExpander merge_parent does not support wildcard paths`);
  }
  const onNoRecords = optionalString(expander.on_no_records, `${streamName} RecordExpander on_no_records`) ?? 'skip';
  if (onNoRecords !== 'skip' && onNoRecords !== 'emit_parent') {
    throw new ConfigurationError(`${streamName} RecordExpander on_no_records must be skip or emit_parent`);
  }

  const parentFieldsValue = expander.parent_fields;
  if (parentFieldsValue !== undefined && parentFieldsValue !== null && !Array.isArray(parentFieldsValue)) {
    throw new ConfigurationError(`${streamName} RecordExpander parent_fields must be an array`);
  }
  const parentFields: Array<{ parentPath: string[]; recordPath: string[] }> = (
    Array.isArray(parentFieldsValue) ? parentFieldsValue : []
  ).map((rawField, index) => {
    const field = asObject(rawField, `${streamName} RecordExpander parent_fields[${index}]`);
    assertType(field, 'ParentFieldPath', `${streamName} RecordExpander parent_fields[${index}]`);
    const fieldParametersValue = field.$parameters ?? field.parameters;
    const fieldParameters = fieldParametersValue === undefined || fieldParametersValue === null
      ? parameters
      : { ...parameters, ...asObject(fieldParametersValue, `${streamName} ParentFieldPath parameters`) };
    const fieldScope = { ...fieldParameters, config };
    const parentPath = stringArray(
      renderValue(field.parent_path, fieldScope),
      `${streamName} ParentFieldPath parent_path`,
    );
    const recordPath = stringArray(
      renderValue(field.record_path, fieldScope),
      `${streamName} ParentFieldPath record_path`,
    );
    if (parentPath.length === 0 || recordPath.length === 0) {
      throw new ConfigurationError(`${streamName} ParentFieldPath paths must not be empty`);
    }
    const containsGlob = (path: string[]): boolean => path.some((segment) => (
      segment.includes('*') || segment.includes('?') || segment.includes('[')
    ));
    if (containsGlob(parentPath) || containsGlob(recordPath)) {
      throw new ConfigurationError(`${streamName} ParentFieldPath paths cannot contain glob characters`);
    }
    return { parentPath, recordPath };
  });

  let warnedTruncatedWithoutRetriever = false;
  let warnedIncompleteFetch = false;
  const emitWarning = (message: string): void => console.warn(`[${streamName}] ${message}`);

  return {
    requiresBuffering: truncatedListRetriever !== undefined,
    expand: async (record, context) => {
      if (!isObject(record)) return [record];
      if (expandPath.length === 0) return [record];
      const parentRecord = record as JsonObject;
      const truncated = truncationIndicatorPath.length > 0
        && airbyteTruthy(readPath(parentRecord, truncationIndicatorPath));
      const mergeBase = mergeParent ? withoutExpandedPath(parentRecord, expandPath) : undefined;
      const carriesParentContext = remainOriginalRecord || mergeParent || parentFields.length > 0;
      const applyParentContext = (item: unknown): unknown => {
        let expanded: unknown = isObject(item)
          ? structuredClone(item) as JsonObject
          : carriesParentContext
            ? { value: structuredClone(item) as JsonValue }
            : item;
        if (mergeBase !== undefined) {
          expanded = { ...structuredClone(mergeBase), ...(expanded as JsonObject) };
        }
        if (!isObject(expanded)) return expanded;
        let output = expanded as JsonObject;
        for (const { parentPath, recordPath } of parentFields) {
          const parentValue = readPath(parentRecord, parentPath);
          setExpandedRecordPath(
            output,
            recordPath,
            parentValue === undefined ? null : structuredClone(parentValue) as JsonValue,
            streamName,
          );
        }
        if (remainOriginalRecord) {
          output = writeRecordPath(output, ['original_record'], structuredClone(parentRecord) as JsonValue);
        }
        return output;
      };

      const totalCountValue = truncationIndicatorPath.length === 0
        ? undefined
        : readPath(parentRecord, [...truncationIndicatorPath.slice(0, -1), 'total_count']);
      const totalCount = typeof totalCountValue === 'number'
        && Number.isSafeInteger(totalCountValue)
        && totalCountValue >= 0
        ? totalCountValue
        : undefined;

      if (truncated && truncatedListRetriever !== undefined) {
        const fetchedItems: unknown[] = [];
        for await (const item of await truncatedListRetriever(parentRecord, context)) fetchedItems.push(item);
        if (totalCount !== undefined && fetchedItems.length < totalCount && !warnedIncompleteFetch) {
          warnedIncompleteFetch = true;
          emitWarning(
            `RecordExpander fetched ${fetchedItems.length} item(s) from the truncated-list endpoint; the parent record reports ${totalCount} total item(s). Embedded items are used when the fetch returns no records.`,
          );
        }
        if (fetchedItems.length > 0) return fetchedItems.map(applyParentContext);
      }

      const lists = extractPathMatches(parentRecord, expandPath).filter(Array.isArray);
      const expandedItems = lists.flatMap((items) => items);
      if (truncated && truncatedListRetriever === undefined && !warnedTruncatedWithoutRetriever) {
        warnedTruncatedWithoutRetriever = true;
        emitWarning(
          `RecordExpander found ${expandedItems.length} embedded item(s) at ${expandPath.join('.')} while the truncation indicator is true${totalCount === undefined ? '' : `; the parent record reports ${totalCount} total item(s)`}.`,
        );
      }
      if (expandedItems.length === 0) return onNoRecords === 'emit_parent' ? [parentRecord] : [];
      return expandedItems.map(applyParentContext);
    },
  };
}

function airbyteTruthy(value: unknown): boolean {
  if (value === undefined || value === null || value === false || value === 0 || value === '') return false;
  if (Array.isArray(value)) return value.length > 0;
  if (isObject(value)) return Object.keys(value).length > 0;
  return true;
}

function extractPathMatches(body: unknown, path: string[]): unknown[] {
  let values: unknown[] = [body];
  for (const segment of path) {
    values = values.flatMap((value) => {
      if (segment === '*') return Array.isArray(value) ? ownArrayValues(value) : [];
      if (Array.isArray(value)) {
        const index = arrayIndex(segment);
        return index !== undefined && index < value.length && Object.hasOwn(value, index) ? [value[index]] : [];
      }
      return isObject(value) && Object.hasOwn(value, segment) ? [value[segment]] : [];
    });
  }
  return values;
}

function withoutExpandedPath(record: JsonObject, path: string[]): JsonObject {
  const result = structuredClone(record);
  removePath(result, path);
  return result;
}

function setExpandedRecordPath(
  record: JsonObject,
  path: string[],
  value: JsonValue,
  streamName: string,
): void {
  let current: JsonObject | JsonValue[] = record;
  for (const [index, segment] of path.entries()) {
    const isLast = index === path.length - 1;
    if (Array.isArray(current)) {
      const itemIndex = arrayIndex(segment);
      if (itemIndex === undefined || itemIndex > 100_000) {
        throw new ConfigurationError(`${streamName} ParentFieldPath array path must use an index from 0 to 100000`);
      }
      const existed = Object.hasOwn(current, itemIndex);
      while (current.length <= itemIndex) current.push(null);
      if (isLast) {
        current[itemIndex] = structuredClone(value);
        return;
      }
      if (existed && !isContainer(current[itemIndex])) {
        throw new ConfigurationError(`${streamName} ParentFieldPath record_path crosses a non-object value`);
      }
      if (!existed) current[itemIndex] = pathContainer(path[index + 1]!);
      current = current[itemIndex] as JsonObject | JsonValue[];
      continue;
    }

    if (isLast) {
      Object.defineProperty(current, segment, {
        value: structuredClone(value),
        enumerable: true,
        configurable: true,
        writable: true,
      });
      return;
    }
    const existed = Object.hasOwn(current, segment);
    if (existed && !isContainer(current[segment])) {
      throw new ConfigurationError(`${streamName} ParentFieldPath record_path crosses a non-object value`);
    }
    if (!existed) {
      Object.defineProperty(current, segment, {
        value: pathContainer(path[index + 1]!),
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
    current = current[segment] as JsonObject | JsonValue[];
  }
}

function compileRecordFilter(
  value: unknown,
  streamName: string,
  root: ManifestObject,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomRecordFilterConstructor>,
  baseDirectory: string,
  client?: HttpClient,
): CompiledRecordFilter | undefined {
  if (value === undefined || value === null) return undefined;
  const filter = asObject(resolveReferences(value, root), `${streamName} record_filter`);
  if (filter.type === 'CustomRecordFilter') {
    const className = requiredString(filter, 'class_name', `${streamName} CustomRecordFilter`);
    const CustomFilter = customClasses.get(className);
    if (CustomFilter === undefined) {
      throw new ConfigurationError(`Custom record filter class ${className} is not loaded`);
    }
    const parameters = asJsonObject(
      renderValue(filter.$parameters ?? filter.parameters ?? {}, { config }),
      `${streamName} CustomRecordFilter parameters`,
    );
    const customFilter = new CustomFilter({
      parameters,
      configuration: config,
      streamName,
      baseDirectory,
      ...(client === undefined ? {} : { client }),
    });
    if (typeof customFilter.filterRecords !== 'function') {
      throw new ConfigurationError(`Custom record filter class ${className} must implement filterRecords`);
    }
    return {
      requiresBuffering: true,
      apply: async (records, context) => {
        const filtered = await customFilter.filterRecords(
          structuredClone(records),
          customRecordComponentContext(context, streamName),
        );
        const values = await collectDeclarativeIterable<unknown>(
          filtered,
          `${streamName} CustomRecordFilter result`,
        );
        return values.map((record, index) => asJsonObject(record, `${streamName} filtered record ${index}`));
      },
    };
  }
  assertType(filter, 'RecordFilter', `${streamName} record_filter`);
  const condition = optionalString(filter.condition, `${streamName} record_filter condition`) ?? '';
  const parameters = asJsonObject(filter.$parameters ?? filter.parameters ?? {}, `${streamName} record_filter parameters`);
  return {
    requiresBuffering: false,
    apply: async (records, context) => {
      if (condition.trim().length === 0) return records;
      return records.filter((record) => {
        return evaluateCondition(condition, manifestParameterScope(parameters, {
          config: context.config,
          record,
          next_page_token: context.nextPageToken,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
          stream_state: context.streamState,
          page_number: context.pageNumber,
        }));
      });
    },
  };
}

function compileSchemaNormalization(
  value: unknown,
  streamName: string,
  config: JsonObject,
  customClasses: ReadonlyMap<string, DeclarativeCustomSchemaNormalizationConstructor>,
  baseDirectory: string,
): ((record: JsonObject, schema: AirbyteJsonSchema) => Promise<JsonObject>) | undefined {
  if (value === undefined || value === null || value === 'None') return undefined;
  if (value === 'Default') {
    return async (record, schema) => normalizeAirbyteRecord(record, schema);
  }
  const normalization = asObject(value, `${streamName} schema_normalization`);
  assertType(normalization, 'CustomSchemaNormalization', `${streamName} schema_normalization`);
  const className = requiredString(normalization, 'class_name', `${streamName} CustomSchemaNormalization`);
  const CustomNormalizer = customClasses.get(className);
  if (CustomNormalizer === undefined) {
    throw new ConfigurationError(`Custom schema normalization class ${className} is not loaded`);
  }
  const parameters = asJsonObject(
    renderValue(normalization.$parameters ?? normalization.parameters ?? {}, { config }),
    `${streamName} CustomSchemaNormalization parameters`,
  );
  const customNormalizer = new CustomNormalizer({ parameters, configuration: config, streamName, baseDirectory });
  if (typeof customNormalizer.transform !== 'function') {
    throw new ConfigurationError(`Custom schema normalization class ${className} must implement transform`);
  }
  return async (record, schema) => {
    const mutableRecord = structuredClone(record);
    const normalized = await customNormalizer.transform(mutableRecord, structuredClone(schema));
    return normalized === undefined
      ? mutableRecord
      : asJsonObject(normalized, `${streamName} CustomSchemaNormalization result`);
  };
}

function normalizeAirbyteRecord(record: JsonObject, schema: AirbyteJsonSchema): JsonObject {
  return normalizeAirbyteSchemaValue(structuredClone(record), schema) as JsonObject;
}

function normalizeAirbyteSchemaValue(value: unknown, schemaValue: unknown): unknown {
  if (!isObject(schemaValue)) return value;
  const normalized = normalizeAirbyteSchemaType(value, schemaValue);
  const properties = schemaValue.properties;
  if (isObject(normalized) && isObject(properties)) {
    for (const [field, fieldSchema] of Object.entries(properties)) {
      if (Object.hasOwn(normalized, field)) {
        normalized[field] = normalizeAirbyteSchemaValue(normalized[field], fieldSchema) as JsonValue;
      }
    }
  }
  if (Array.isArray(normalized) && isObject(schemaValue.items)) {
    for (let index = 0; index < normalized.length; index += 1) {
      normalized[index] = normalizeAirbyteSchemaValue(normalized[index], schemaValue.items) as JsonValue;
    }
  }
  return normalized;
}

function normalizeAirbyteSchemaType(value: unknown, schema: ManifestObject): unknown {
  const rawType = schema.type;
  const types = typeof rawType === 'string'
    ? [rawType]
    : Array.isArray(rawType) && rawType.every((type) => typeof type === 'string')
      ? rawType as string[]
      : [];
  if (value === null && types.includes('null')) return null;
  const concreteTypes = types.filter((type) => type !== 'null');
  const targetType = Array.isArray(rawType)
    ? concreteTypes.length === 1 ? concreteTypes[0] : undefined
    : typeof rawType === 'string' ? rawType : undefined;
  if (targetType === undefined) return value;
  if (targetType === 'string') return airbyteSchemaString(value);
  if (targetType === 'number') {
    if (typeof value === 'number') return value;
    if (typeof value === 'boolean') return value ? 1 : 0;
    if (typeof value !== 'string' || value.trim().length === 0) return value;
    const number = Number(value);
    return Number.isFinite(number) ? number : value;
  }
  if (targetType === 'integer') {
    if (typeof value === 'number') {
      if (!Number.isFinite(value)) return value;
      const integer = Math.trunc(value);
      return Number.isSafeInteger(integer) ? integer : value;
    }
    if (typeof value === 'boolean') return value ? 1 : 0;
    if (typeof value !== 'string' || !/^[+-]?\d+$/u.test(value.trim())) return value;
    const integer = Number(value.trim());
    return Number.isSafeInteger(integer) ? integer : value;
  }
  if (targetType === 'boolean') {
    if (typeof value === 'string') {
      const normalized = value.trim().toLowerCase();
      if (['y', 'yes', 't', 'true', 'on', '1'].includes(normalized)) return true;
      if (['n', 'no', 'f', 'false', 'off', '0'].includes(normalized)) return false;
      return value;
    }
    if (value === null) return false;
    if (Array.isArray(value)) return value.length > 0;
    if (isObject(value)) return Object.keys(value).length > 0;
    return Boolean(value);
  }
  if (targetType === 'array'
    && (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean' || value === null)) {
    const itemSchema = isObject(schema.items) ? schema.items : {};
    const itemType = itemSchema.type;
    const itemTypes = typeof itemType === 'string'
      ? [itemType]
      : Array.isArray(itemType) && itemType.every((type) => typeof type === 'string')
        ? itemType as string[]
        : [];
    const simpleTypes = new Set(['string', 'number', 'integer', 'boolean', 'null']);
    if (itemTypes.every((type) => simpleTypes.has(type))) return [value];
  }
  return value;
}

function airbyteSchemaString(value: unknown): string {
  if (value === null) return 'None';
  if (typeof value === 'boolean') return value ? 'True' : 'False';
  if (typeof value === 'string' || typeof value === 'number') return String(value);
  return JSON.stringify(value);
}

interface AddedRecordField {
  path: string[];
  value: string;
  valueType?: 'string' | 'number' | 'integer' | 'boolean';
}

function compileRecordTransformations(
  value: unknown,
  streamName: string,
  config: JsonObject,
  customTransformationClasses: ReadonlyMap<string, DeclarativeCustomTransformationConstructor>,
  baseDirectory: string,
): CompiledRecordTransformation[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new ConfigurationError(`${streamName} transformations must be an array`);
  return value.map((rawTransformation, index) => {
    const transformation = asObject(rawTransformation, `${streamName} transformations[${index}]`);
    const type = requiredString(transformation, 'type', `${streamName} transformation`);
    const condition = transformation.condition;
    if (condition !== undefined && typeof condition !== 'string' && typeof condition !== 'boolean') {
      throw new ConfigurationError(`${streamName} ${type} transformation condition must be a string or boolean`);
    }

    if (type === 'AddFields') {
      if (!Array.isArray(transformation.fields)) {
        throw new ConfigurationError(`${streamName} AddFields fields must be an array`);
      }
      const fields = transformation.fields.map((rawField, fieldIndex): AddedRecordField => {
        const field = asObject(rawField, `${streamName} AddFields fields[${fieldIndex}]`);
        assertType(field, 'AddedFieldDefinition', `${streamName} AddFields fields[${fieldIndex}]`);
        const path = stringArray(field.path, `${streamName} AddedFieldDefinition path`);
        if (path.length === 0) throw new ConfigurationError(`${streamName} AddedFieldDefinition path must not be empty`);
        if (path.some((segment) => segment.length === 0)) {
          throw new ConfigurationError(`${streamName} AddedFieldDefinition path segments must not be empty`);
        }
        if (typeof field.value !== 'string') {
          throw new ConfigurationError(`${streamName} AddedFieldDefinition value must be a string`);
        }
        const valueType = optionalString(field.value_type, `${streamName} AddedFieldDefinition value_type`);
        if (valueType !== undefined && !['string', 'number', 'integer', 'boolean'].includes(valueType)) {
          throw new ConfigurationError(`${streamName} AddedFieldDefinition value_type must be string, number, integer, or boolean`);
        }
        return {
          path,
          value: field.value,
          ...(valueType === undefined ? {} : { valueType: valueType as NonNullable<AddedRecordField['valueType']> }),
        };
      });
      return (record, context) => {
        let result = structuredClone(record);
        for (const field of fields) {
          const value = renderValue(field.value, {
            config: context.config,
            record: result,
            stream_state: context.streamState,
            stream_partition: context.streamPartition ?? {},
            stream_slice: streamSliceScope(context),
          });
          if (!shouldApplyTransformation(condition, {
            config: context.config,
            record: result,
            stream_state: context.streamState,
            stream_partition: context.streamPartition ?? {},
            stream_slice: streamSliceScope(context),
            value: value ?? null,
            property: value ?? null,
            path: field.path,
          })) continue;
          result = writeRecordPath(result, field.path, addedFieldValue(value, field.valueType, field.path));
        }
        return result;
      };
    }

    if (type === 'RemoveFields') {
      if (!Array.isArray(transformation.field_pointers)) {
        throw new ConfigurationError(`${streamName} RemoveFields field_pointers must be an array`);
      }
      const paths = transformation.field_pointers.map((pointer, pointerIndex) => {
        const path = stringArray(pointer, `${streamName} RemoveFields field_pointers[${pointerIndex}]`);
        if (path.length === 0) throw new ConfigurationError(`${streamName} RemoveFields field pointers must not be empty`);
        return path;
      });
      return (record, context) => {
        const result = structuredClone(record);
        for (const path of paths) {
          removePath(result, path, (property) => shouldApplyTransformation(condition, {
            config: context.config,
            record: result,
            stream_state: context.streamState,
            stream_partition: context.streamPartition ?? {},
            stream_slice: streamSliceScope(context),
            property,
            value: property,
            path,
          }));
        }
        return result;
      };
    }

    if (type === 'KeysToLower') {
      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;
        const result: JsonObject = {};
        for (const [key, fieldValue] of Object.entries(record)) {
          setJsonObjectField(result, key.toLowerCase(), fieldValue);
        }
        return result;
      };
    }

    if (type === 'KeysToSnakeCase') {
      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;
        return transformObjectKeysToSnakeCase(record);
      };
    }

    if (type === 'FlattenFields') {
      const flattenLists = transformation.flatten_lists ?? true;
      if (typeof flattenLists !== 'boolean') {
        throw new ConfigurationError(`${streamName} FlattenFields flatten_lists must be a boolean`);
      }
      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;
        return flattenRecordFields(record, flattenLists);
      };
    }

    if (type === 'DpathFlattenFields') {
      if (!Array.isArray(transformation.field_path)) {
        throw new ConfigurationError(`${streamName} DpathFlattenFields field_path must be an array`);
      }
      const rawParameters = transformation.$parameters ?? transformation.parameters;
      const parameters = rawParameters === undefined || rawParameters === null
        ? {}
        : asObject(rawParameters, `${streamName} DpathFlattenFields $parameters`);
      const scope = { ...parameters, config };
      const fieldPath = stringArray(
        renderValue(transformation.field_path, scope),
        `${streamName} DpathFlattenFields field_path`,
        [],
      );
      const deleteOriginValue = transformation.delete_origin_value ?? false;
      const replaceRecord = transformation.replace_record ?? false;
      if (typeof deleteOriginValue !== 'boolean') {
        throw new ConfigurationError(`${streamName} DpathFlattenFields delete_origin_value must be a boolean`);
      }
      if (typeof replaceRecord !== 'boolean') {
        throw new ConfigurationError(`${streamName} DpathFlattenFields replace_record must be a boolean`);
      }

      let prefix = '';
      let suffix = '';
      if (transformation.key_transformation !== undefined && transformation.key_transformation !== null) {
        const keyTransformation = asObject(
          transformation.key_transformation,
          `${streamName} DpathFlattenFields key_transformation`,
        );
        assertType(keyTransformation, 'KeyTransformation', `${streamName} DpathFlattenFields key_transformation`);
        const rawPrefix = keyTransformation.prefix;
        const rawSuffix = keyTransformation.suffix;
        const renderedPrefix = rawPrefix === undefined ? '' : renderValue(rawPrefix, scope);
        const renderedSuffix = rawSuffix === undefined ? '' : renderValue(rawSuffix, scope);
        if (typeof renderedPrefix !== 'string' || typeof renderedSuffix !== 'string') {
          throw new ConfigurationError(`${streamName} DpathFlattenFields key prefix and suffix must resolve to strings`);
        }
        prefix = renderedPrefix;
        suffix = renderedSuffix;
      }

      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;

        const extracted = firstDpathValue(record, fieldPath);
        if (!isJsonObjectValue(extracted)) return record;

        const flattened: JsonObject = {};
        for (const [key, fieldValue] of Object.entries(extracted)) {
          setJsonObjectField(flattened, `${prefix}${key}${suffix}`, fieldValue);
        }
        if (replaceRecord && Object.keys(flattened).length > 0) return flattened;
        if (Object.keys(flattened).some((key) => Object.hasOwn(record, key))) return record;

        const result = structuredClone(record);
        if (deleteOriginValue) removeDpathPath(result, fieldPath);
        for (const [key, fieldValue] of Object.entries(flattened)) {
          setJsonObjectField(result, key, fieldValue);
        }
        return result;
      };
    }

    if (type === 'KeysReplace') {
      if (typeof transformation.old !== 'string' || typeof transformation.new !== 'string') {
        throw new ConfigurationError(`${streamName} KeysReplace old and new must be strings`);
      }
      const rawParameters = transformation.$parameters ?? transformation.parameters;
      const parameters = rawParameters === undefined || rawParameters === null
        ? {}
        : asObject(rawParameters, `${streamName} KeysReplace $parameters`);
      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;

        const scope = {
          ...parameters,
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        };
        const oldKey = primitiveString(
          renderValue(transformation.old, scope),
          `${streamName} KeysReplace old`,
        );
        const newKey = primitiveString(
          renderValue(transformation.new, scope),
          `${streamName} KeysReplace new`,
        );
        return replaceObjectKeys(record, oldKey, newKey);
      };
    }

    if (type === 'CustomTransformation') {
      const className = requiredString(transformation, 'class_name', `${streamName} CustomTransformation`);
      const CustomTransformationClass = customTransformationClasses.get(className);
      if (CustomTransformationClass === undefined) {
        throw new ConfigurationError(`Custom transformation class ${className} is not loaded`);
      }
      const parameters = customComponentParameters(
        transformation,
        config,
        `${streamName} CustomTransformation parameters`,
      );
      const customTransformation = new CustomTransformationClass({
        parameters,
        configuration: config,
        streamName,
        baseDirectory,
      });
      if (typeof customTransformation.transform !== 'function') {
        throw new ConfigurationError(`Custom transformation class ${className} must implement transform`);
      }
      return (record, context) => {
        if (!shouldApplyTransformation(condition, {
          config: context.config,
          record,
          stream_state: context.streamState,
          stream_partition: context.streamPartition ?? {},
          stream_slice: streamSliceScope(context),
        })) return record;
        const mutableRecord = structuredClone(record);
        const transformed = customTransformation.transform(mutableRecord, {
          configuration: context.config,
          streamName,
          streamState: context.streamState,
          streamPartition: context.streamPartition ?? {},
          streamSlice: streamSliceScope(context),
        });
        return transformed === undefined
          ? mutableRecord
          : asJsonObject(transformed, `${streamName} CustomTransformation result`);
      };
    }

    throw new ConfigurationError(`Unsupported declarative record transformation ${type}`);
  });
}

function transformObjectKeysToSnakeCase(value: JsonObject): JsonObject {
  const result: JsonObject = {};
  for (const [key, fieldValue] of Object.entries(value)) {
    const transformedValue = fieldValue !== null && typeof fieldValue === 'object' && !Array.isArray(fieldValue)
      ? transformObjectKeysToSnakeCase(fieldValue)
      : fieldValue;
    setJsonObjectField(result, snakeCaseKey(key), transformedValue);
  }
  return result;
}

function replaceObjectKeys(record: JsonObject, oldKey: string, newKey: string): JsonObject {
  const result: JsonObject = {};
  for (const [key, fieldValue] of Object.entries(record)) {
    const transformedValue = isJsonObjectValue(fieldValue)
      ? replaceObjectKeys(fieldValue, oldKey, newKey)
      : fieldValue;
    setJsonObjectField(result, replaceKeyText(key, oldKey, newKey), transformedValue);
  }
  return result;
}

function replaceKeyText(value: string, oldValue: string, newValue: string): string {
  if (oldValue.length === 0) return `${newValue}${Array.from(value).join(newValue)}${newValue}`;
  return value.split(oldValue).join(newValue);
}

function snakeCaseKey(key: string): string {
  const tokens: string[] = [];
  const pattern = /[A-Z]+[a-z]*|[a-z]+|\d+|([^a-zA-Z\d]+)/gu;
  for (const match of anyAscii(key).matchAll(pattern)) {
    tokens.push(match[1] === undefined ? match[0] : '');
  }
  if (tokens.length >= 3) {
    tokens.splice(1, tokens.length - 2, ...tokens.slice(1, -1).filter(Boolean));
  }
  if (tokens.length > 0 && /^\d+$/u.test(tokens[0]!)) tokens.unshift('');
  return tokens.map((token) => token.toLowerCase()).join('_');
}

function flattenRecordFields(record: JsonObject, flattenLists: boolean): JsonObject {
  const result: JsonObject = {};
  const stack: Array<{ value: JsonValue; parentKey: string }> = [{ value: record, parentKey: '_' }];
  let forceWithParentName = false;

  while (stack.length > 0) {
    const { value, parentKey } = stack.pop()!;
    if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
      for (const [key, fieldValue] of Object.entries(value)) {
        const newKey = Object.hasOwn(result, key) || forceWithParentName ? `${parentKey}.${key}` : key;
        stack.push({ value: fieldValue, parentKey: newKey });
      }
      continue;
    }
    if (Array.isArray(value) && flattenLists) {
      for (const [index, item] of value.entries()) {
        forceWithParentName = true;
        stack.push({ value: item, parentKey: `${parentKey}.${index}` });
      }
      continue;
    }
    setJsonObjectField(result, parentKey, value);
  }

  return result;
}

function setJsonObjectField(record: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(record, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

interface HttpBudgetMatcher {
  method?: string;
  urlBase?: string;
  urlPathPattern?: RegExp;
  params: Record<string, string>;
  headers: Record<string, string>;
  weight?: number;
}

interface HttpBudgetPolicy {
  matchers: HttpBudgetMatcher[];
  acquire(weight: number, signal?: AbortSignal): Promise<void>;
  update(availableCalls: number | undefined, resetAt: number | undefined): void;
}

function compileHttpApiBudget(value: unknown, config: JsonObject): HttpApiBudgetController {
  const budget = asObject(value, 'api_budget');
  assertType(budget, 'HTTPAPIBudget', 'api_budget');
  if (!Array.isArray(budget.policies)) throw new ConfigurationError('api_budget policies must be an array');
  const rawParameters = budget.$parameters ?? budget.parameters;
  const parameters = rawParameters === undefined || rawParameters === null
    ? {}
    : asObject(rawParameters, 'api_budget $parameters');
  const scope = { ...parameters, config };
  const policies = budget.policies.map((rawPolicy, index): HttpBudgetPolicy => {
    const policy = asObject(rawPolicy, `api_budget policies[${index}]`);
    const type = requiredString(policy, 'type', `api_budget policies[${index}]`);
    const rawPolicyParameters = policy.$parameters ?? policy.parameters;
    const policyParameters = rawPolicyParameters === undefined || rawPolicyParameters === null
      ? {}
      : asObject(rawPolicyParameters, `api_budget policies[${index}] $parameters`);
    const policyScope = { ...scope, ...policyParameters, config };
    if (!Array.isArray(policy.matchers)) {
      throw new ConfigurationError(`api_budget policies[${index}] matchers must be an array`);
    }
    const matchers = policy.matchers.map((rawMatcher, matcherIndex) => (
      compileHttpBudgetMatcher(rawMatcher, policyScope, `api_budget policies[${index}] matchers[${matcherIndex}]`)
    ));

    if (type === 'UnlimitedCallRatePolicy') {
      return {
        matchers,
        acquire: async () => undefined,
        update: () => undefined,
      };
    }
    if (type === 'FixedWindowCallRatePolicy') {
      const callLimit = positiveRenderedInteger(policy.call_limit, policyScope, `api_budget policies[${index}] call_limit`);
      const period = requiredRenderedString(policy.period, policyScope, `api_budget policies[${index}] period`);
      const duration = parseIsoDuration(period, `api_budget policies[${index}] period`);
      if (isZeroIsoDuration(duration)) throw new ConfigurationError(`api_budget policies[${index}] period must be greater than zero`);
      let nextResetAt = addIsoDuration(Date.now(), duration, 1);
      const fixedDurationMs = duration.years === 0 && duration.months === 0
        ? duration.days * 86_400_000
          + duration.hours * 3_600_000
          + duration.minutes * 60_000
          + duration.seconds * 1_000
          + duration.milliseconds
        : undefined;
      let callsUsed = 0;
      const advanceWindow = (): void => {
        const now = Date.now();
        if (fixedDurationMs !== undefined && now >= nextResetAt) {
          const elapsedWindows = Math.floor((now - nextResetAt) / fixedDurationMs) + 1;
          nextResetAt += elapsedWindows * fixedDurationMs;
          callsUsed = 0;
          return;
        }
        while (now >= nextResetAt) {
          nextResetAt = addIsoDuration(nextResetAt, duration, 1);
          callsUsed = 0;
        }
      };
      return {
        matchers,
        async acquire(weight, signal) {
          if (weight > callLimit) throw new ConfigurationError(`api_budget request weight ${weight} exceeds call_limit ${callLimit}`);
          for (;;) {
            advanceWindow();
            if (callsUsed + weight <= callLimit) {
              callsUsed += weight;
              return;
            }
            await waitForAsyncJob(signal, Math.max(1, nextResetAt - Date.now()));
          }
        },
        update(availableCalls, resetAt) {
          advanceWindow();
          const currentAvailable = callLimit - callsUsed;
          if (availableCalls !== undefined && currentAvailable > availableCalls) {
            callsUsed = callLimit - Math.min(availableCalls, callLimit);
          }
          if (resetAt !== undefined && resetAt !== nextResetAt) nextResetAt = resetAt;
        },
      };
    }
    if (type === 'MovingWindowCallRatePolicy') {
      if (!Array.isArray(policy.rates) || policy.rates.length === 0) {
        throw new ConfigurationError(`api_budget policies[${index}] rates must be a non-empty array`);
      }
      const rates = policy.rates.map((rawRate, rateIndex) => {
        const rate = asObject(rawRate, `api_budget policies[${index}] rates[${rateIndex}]`);
        const limit = positiveRenderedInteger(rate.limit, policyScope, `api_budget policies[${index}] rates[${rateIndex}] limit`);
        const interval = requiredRenderedString(rate.interval, policyScope, `api_budget policies[${index}] rates[${rateIndex}] interval`);
        const duration = parseIsoDuration(interval, `api_budget policies[${index}] rates[${rateIndex}] interval`);
        if (duration.years !== 0 || duration.months !== 0) {
          throw new ConfigurationError(`api_budget policies[${index}] moving-window intervals must use fixed-length units`);
        }
        const intervalMs = duration.days * 86_400_000
          + duration.hours * 3_600_000
          + duration.minutes * 60_000
          + duration.seconds * 1_000
          + duration.milliseconds;
        if (!Number.isFinite(intervalMs) || intervalMs <= 0) {
          throw new ConfigurationError(`api_budget policies[${index}] rates[${rateIndex}] interval must be greater than zero`);
        }
        return { limit, intervalMs };
      });
      rates.sort((left, right) => left.intervalMs - right.intervalMs);
      const events: Array<{ timestamp: number; weight: number }> = [];
      const cleanEvents = (now: number): void => {
        const maxInterval = rates.at(-1)!.intervalMs;
        while (events.length > 0 && events[0]!.timestamp + maxInterval < now) events.shift();
      };
      const countInWindow = (rate: typeof rates[number], now: number): number => (
        events.reduce((total, event) => total + (event.timestamp > now - rate.intervalMs ? event.weight : 0), 0)
      );
      return {
        matchers,
        async acquire(weight, signal) {
          const smallestLimit = Math.min(...rates.map((rate) => rate.limit));
          if (weight > smallestLimit) {
            throw new ConfigurationError(`api_budget request weight ${weight} exceeds the smallest moving-window limit ${smallestLimit}`);
          }
          for (;;) {
            const now = Date.now();
            cleanEvents(now);
            const blockedRates = rates.filter((rate) => countInWindow(rate, now) + weight > rate.limit);
            if (blockedRates.length === 0) {
              events.push({ timestamp: now, weight });
              return;
            }
            let waitUntil = now + 1;
            const orderedEvents = [...events].sort((left, right) => left.timestamp - right.timestamp);
            for (const rate of blockedRates) {
              let neededToExpire = countInWindow(rate, now) + weight - rate.limit;
              for (const event of orderedEvents) {
                if (event.timestamp <= now - rate.intervalMs) continue;
                neededToExpire -= event.weight;
                if (neededToExpire <= 0) {
                  waitUntil = Math.max(waitUntil, event.timestamp + rate.intervalMs + 1);
                  break;
                }
              }
            }
            await waitForAsyncJob(signal, Math.max(1, waitUntil - now));
          }
        },
        update(availableCalls, resetAt) {
          if (availableCalls !== 0 || resetAt !== undefined) return;
          const now = Date.now();
          cleanEvents(now);
          const available = Math.min(...rates.map((rate) => rate.limit - countInWindow(rate, now)));
          if (available > 0) events.push({ timestamp: now, weight: available });
        },
      };
    }
    throw new ConfigurationError(`api_budget policy type ${type} is not supported`);
  });

  const resetHeader = requiredRenderedString(
    budget.ratelimit_reset_header ?? 'ratelimit-reset',
    scope,
    'api_budget ratelimit_reset_header',
  );
  const remainingHeader = requiredRenderedString(
    budget.ratelimit_remaining_header ?? 'ratelimit-remaining',
    scope,
    'api_budget ratelimit_remaining_header',
  );
  const statusCodes = budget.status_codes_for_ratelimit_hit === undefined || budget.status_codes_for_ratelimit_hit === null
    ? [429]
    : integerArray(budget.status_codes_for_ratelimit_hit, 'api_budget status_codes_for_ratelimit_hit');

  const matchingPolicy = (input: string | URL, init: RequestInit): { policy: HttpBudgetPolicy; weight: number } | undefined => {
    for (const policy of policies) {
      if (policy.matchers.length === 0) return { policy, weight: 1 };
      for (const matcher of policy.matchers) {
        if (httpBudgetMatcherMatches(matcher, input, init)) return { policy, weight: matcher.weight ?? 1 };
      }
    }
    return undefined;
  };

  return {
    async acquireCall(input, init, signal) {
      const selected = matchingPolicy(input, init);
      await selected?.policy.acquire(selected.weight, signal);
    },
    updateFromResponse(input, init, response) {
      const selected = matchingPolicy(input, init);
      if (selected === undefined) return;
      const remainingValue = response.headers.get(remainingHeader);
      let availableCalls: number | undefined;
      if (remainingValue !== null && remainingValue.length > 0) {
        availableCalls = Number(remainingValue);
        if (!Number.isSafeInteger(availableCalls) || availableCalls < 0) {
          throw new ConfigurationError(`api_budget response header ${remainingHeader} must contain a non-negative integer`);
        }
      } else if (statusCodes.includes(response.status)) {
        availableCalls = 0;
      }
      const resetValue = response.headers.get(resetHeader);
      let resetAt: number | undefined;
      if (resetValue !== null && resetValue.length > 0) {
        const seconds = Number(resetValue);
        if (!Number.isSafeInteger(seconds) || seconds < 0) {
          throw new ConfigurationError(`api_budget response header ${resetHeader} must contain an epoch timestamp in seconds`);
        }
        resetAt = seconds * 1_000;
      }
      selected.policy.update(availableCalls, resetAt);
    },
  };
}

function positiveRenderedInteger(value: unknown, scope: Record<string, unknown>, name: string): number {
  const rendered = renderValue(value, scope);
  const number = typeof rendered === 'number' ? rendered
    : typeof rendered === 'string' && rendered.trim().length > 0 ? Number(rendered)
      : Number.NaN;
  if (!Number.isSafeInteger(number) || number <= 0) throw new ConfigurationError(`${name} must resolve to a positive integer`);
  return number;
}

function compileHttpBudgetMatcher(
  value: unknown,
  scope: Record<string, unknown>,
  name: string,
): HttpBudgetMatcher {
  const matcher = asObject(value, name);
  const rawParameters = matcher.$parameters ?? matcher.parameters;
  const parameters = rawParameters === undefined || rawParameters === null
    ? {}
    : asObject(rawParameters, `${name} $parameters`);
  const matcherScope = { ...scope, ...parameters, config: scope.config };
  const methodValue = matcher.method === undefined || matcher.method === null
    ? undefined
    : requiredRenderedString(matcher.method, matcherScope, `${name} method`).toUpperCase();
  const urlBaseValue = matcher.url_base === undefined || matcher.url_base === null
    ? undefined
    : requiredRenderedString(matcher.url_base, matcherScope, `${name} url_base`);
  let urlBase: string | undefined;
  if (urlBaseValue !== undefined) {
    try {
      urlBase = new URL(urlBaseValue).origin.replace(/\/$/u, '');
    } catch {
      throw new ConfigurationError(`${name} url_base must resolve to a valid URL`);
    }
  }
  const pathValue = matcher.url_path_pattern === undefined || matcher.url_path_pattern === null
    ? undefined
    : requiredRenderedString(matcher.url_path_pattern, matcherScope, `${name} url_path_pattern`);
  let urlPathPattern: RegExp | undefined;
  if (pathValue !== undefined) {
    try {
      urlPathPattern = new RegExp(pathValue, 'u');
    } catch {
      throw new ConfigurationError(`${name} url_path_pattern must be a valid regular expression`);
    }
  }
  const params = compileHttpBudgetMatcherValues(matcher.params, matcherScope, `${name} params`);
  const headers = compileHttpBudgetMatcherValues(matcher.headers, matcherScope, `${name} headers`, true);
  const weight = matcher.weight === undefined || matcher.weight === null
    ? undefined
    : positiveRenderedInteger(matcher.weight, matcherScope, `${name} weight`);
  return {
    ...(methodValue === undefined ? {} : { method: methodValue }),
    ...(urlBase === undefined ? {} : { urlBase }),
    ...(urlPathPattern === undefined ? {} : { urlPathPattern }),
    params,
    headers,
    ...(weight === undefined ? {} : { weight }),
  };
}

function compileHttpBudgetMatcherValues(
  value: unknown,
  scope: Record<string, unknown>,
  name: string,
  lowercaseKeys = false,
): Record<string, string> {
  if (value === undefined || value === null) return {};
  const rendered = asObject(renderValue(value, scope), name);
  return Object.fromEntries(Object.entries(rendered).map(([key, entry]) => [
    lowercaseKeys ? key.toLowerCase() : key,
    primitiveString(entry, `${name}.${key}`),
  ]));
}

function httpBudgetMatcherMatches(matcher: HttpBudgetMatcher, input: string | URL, init: RequestInit): boolean {
  const url = input instanceof URL ? input : new URL(input);
  if (matcher.method !== undefined && (init.method ?? 'GET').toUpperCase() !== matcher.method) return false;
  if (matcher.urlBase !== undefined && url.origin.replace(/\/$/u, '') !== matcher.urlBase) return false;
  const path = url.pathname.replace(/\/+$/u, '');
  if (matcher.urlPathPattern !== undefined && !matcher.urlPathPattern.test(path)) return false;
  if (Object.keys(matcher.params).length > 0) {
    const params = Object.fromEntries(url.searchParams.entries());
    if (Object.entries(matcher.params).some(([key, expected]) => params[key] !== expected)) return false;
  }
  if (Object.keys(matcher.headers).length > 0) {
    const headers = new Headers(init.headers);
    if (Object.entries(matcher.headers).some(([key, expected]) => headers.get(key) !== expected)) return false;
  }
  return true;
}

function isJsonObjectValue(value: JsonValue | undefined): value is JsonObject {
  return value !== undefined && value !== null && typeof value === 'object' && !Array.isArray(value);
}

function firstDpathValue(record: JsonObject, path: string[]): JsonValue | undefined {
  return dpathValues(record, path)[0];
}

function dpathValues(value: JsonValue, path: string[], index = 0): JsonValue[] {
  if (index === path.length) return [value];
  const segment = path[index]!;
  if (segment === '*') {
    const values = Array.isArray(value)
      ? ownArrayValues(value)
      : value !== null && typeof value === 'object'
        ? Object.values(value)
        : [];
    return values.flatMap((child) => dpathValues(child, path, index + 1));
  }
  if (Array.isArray(value)) {
    const itemIndex = arrayIndex(segment);
    if (itemIndex === undefined || itemIndex >= value.length || !Object.hasOwn(value, itemIndex)) return [];
    return dpathValues(value[itemIndex]!, path, index + 1);
  }
  if (!isJsonObjectValue(value) || !Object.hasOwn(value, segment)) return [];
  return dpathValues(value[segment]!, path, index + 1);
}

function removeDpathPath(record: JsonObject, path: string[]): void {
  if (!path.includes('*')) {
    removePath(record, path);
    return;
  }
  removeDpathPathAt(record, path, 0);
}

function removeDpathPathAt(current: JsonObject | JsonValue[], path: string[], index: number): void {
  const segment = path[index]!;
  const isLast = index === path.length - 1;
  if (Array.isArray(current)) {
    const indices = segment === '*'
      ? current.map((_value, arrayIndexValue) => arrayIndexValue)
      : [arrayIndex(segment)].filter((arrayIndexValue): arrayIndexValue is number => arrayIndexValue !== undefined);
    for (const arrayIndexValue of indices) {
      if (arrayIndexValue >= current.length || !Object.hasOwn(current, arrayIndexValue)) continue;
      if (isLast) {
        current[arrayIndexValue] = null;
      } else {
        const value = current[arrayIndexValue];
        if (value !== null && typeof value === 'object') {
          removeDpathPathAt(value as JsonObject | JsonValue[], path, index + 1);
        }
      }
    }
    return;
  }

  const keys = segment === '*'
    ? Object.keys(current)
    : Object.hasOwn(current, segment) ? [segment] : [];
  for (const key of keys) {
    if (isLast) {
      delete current[key];
    } else {
      const value = current[key];
      if (value !== null && typeof value === 'object') {
        removeDpathPathAt(value as JsonObject | JsonValue[], path, index + 1);
      }
    }
  }
}

function addedFieldValue(
  value: unknown,
  valueType: AddedRecordField['valueType'],
  path: string[],
): JsonValue {
  const name = `Added field ${path.join('.')}`;
  if (valueType === undefined) return asJsonValue(value === undefined ? null : value, name);
  if (valueType === 'string') {
    if (value === null || value === undefined) return 'None';
    if (typeof value === 'object') throw new ConfigurationError(`${name} must resolve to a scalar string value`);
    return String(value);
  }
  if (valueType === 'boolean') {
    if (typeof value === 'boolean') return value;
    if (typeof value === 'string' && /^(true|false)$/iu.test(value.trim())) return value.trim().toLowerCase() === 'true';
    throw new ConfigurationError(`${name} must resolve to true or false`);
  }
  const number = typeof value === 'number' ? value : typeof value === 'string' && value.trim().length > 0
    ? Number(value)
    : Number.NaN;
  if (!Number.isFinite(number)) throw new ConfigurationError(`${name} must resolve to a finite number`);
  if (valueType === 'integer' && !Number.isSafeInteger(number)) {
    throw new ConfigurationError(`${name} must resolve to a safe integer`);
  }
  return number;
}

function asJsonValue(value: unknown, name: string): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (Array.isArray(value)) return value.map((entry, index) => asJsonValue(entry, `${name}[${index}]`));
  if (isObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, asJsonValue(entry, `${name}.${key}`)]));
  }
  throw new ConfigurationError(`${name} must resolve to a JSON value`);
}

function removePath(record: JsonObject, path: string[], predicate?: (value: unknown) => boolean): void {
  let current: JsonObject | JsonValue[] = record;
  for (const [index, segment] of path.entries()) {
    const isLast = index === path.length - 1;
    if (Array.isArray(current)) {
      const itemIndex = arrayIndex(segment);
      if (itemIndex === undefined || itemIndex >= current.length || !Object.hasOwn(current, itemIndex)) return;
      if (isLast) {
        const value = current[itemIndex];
        if (predicate === undefined || predicate(value)) current[itemIndex] = null;
        return;
      }
      const nestedValue: unknown = current[itemIndex];
      if (!isContainer(nestedValue)) return;
      current = nestedValue;
      continue;
    }

    if (isLast) {
      if (!Object.hasOwn(current, segment)) return;
      const value = current[segment];
      if (predicate === undefined || predicate(value)) delete current[segment];
      return;
    }
    if (!Object.hasOwn(current, segment)) return;
    const value = current[segment];
    if (!isContainer(value)) return;
    current = value;
  }
}

function writeRecordPath(record: JsonObject, path: string[], value: JsonValue): JsonObject {
  const result = structuredClone(record);
  let current: JsonObject | JsonValue[] = result;
  for (const [index, segment] of path.entries()) {
    const isLast = index === path.length - 1;
    if (Array.isArray(current)) {
      const itemIndex = arrayIndex(segment);
      if (itemIndex === undefined) {
        throw new ConfigurationError(`Added field array path segment ${segment} must be a non-negative index`);
      }
      if (itemIndex > 100_000) {
        throw new ConfigurationError('Added field array path index must not exceed 100000');
      }
      while (current.length <= itemIndex) current.push(null);
      if (isLast) {
        current[itemIndex] = value;
        return result;
      }
      let child: JsonValue | undefined = Object.hasOwn(current, itemIndex) ? current[itemIndex] : undefined;
      if (!isContainer(child)) {
        child = pathContainer(path[index + 1]!);
        current[itemIndex] = child;
      }
      current = child;
      continue;
    }

    if (isLast) {
      Object.defineProperty(current, segment, {
        value,
        enumerable: true,
        configurable: true,
        writable: true,
      });
      return result;
    }
    let child: JsonValue | undefined = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (!isContainer(child)) {
      child = pathContainer(path[index + 1]!);
      Object.defineProperty(current, segment, {
        value: child,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
    current = child;
  }
  return result;
}

function writeJwtJsonPath(record: JsonObject, path: string[], value: string): JsonObject {
  if (path.length === 0) throw new ConfigurationError('JwtAuthenticator request_option.field_path must not be empty');
  const result = structuredClone(record);
  let current = result;
  for (const [index, segment] of path.entries()) {
    const isLast = index === path.length - 1;
    if (isLast) {
      Object.defineProperty(current, segment, {
        value,
        enumerable: true,
        configurable: true,
        writable: true,
      });
      return result;
    }
    const existing = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (!isObject(existing) || Array.isArray(existing)) {
      Object.defineProperty(current, segment, {
        value: {},
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
    current = current[segment] as JsonObject;
  }
  return result;
}

function pathContainer(nextSegment: string): JsonObject | JsonValue[] {
  return arrayIndex(nextSegment) === undefined ? {} : [];
}

function arrayIndex(segment: string): number | undefined {
  if (!/^(0|[1-9]\d*)$/u.test(segment)) return undefined;
  const value = Number(segment);
  return Number.isSafeInteger(value) ? value : undefined;
}

function ownArrayValues<T>(value: readonly T[]): T[] {
  const entries: T[] = [];
  for (let index = 0; index < value.length; index += 1) {
    if (Object.hasOwn(value, index)) entries.push(value[index]!);
  }
  return entries;
}

function isContainer(value: unknown): value is JsonObject | JsonValue[] {
  return Array.isArray(value) || isObject(value);
}

function shouldApplyTransformation(
  condition: unknown,
  scope: Record<string, unknown>,
): boolean {
  if (condition === undefined || condition === '') return true;
  if (typeof condition === 'boolean') return condition;
  if (typeof condition !== 'string') throw new ConfigurationError('Transformation condition must be a string or boolean');
  return evaluateCondition(condition, scope);
}

interface CompiledPaginationRequestOption {
  type: 'RequestOption' | 'RequestPath';
  fieldName?: string;
  fieldPath?: string[];
  injectInto?: 'request_parameter' | 'header' | 'body_data' | 'body_json';
}

function compilePaginationRequestOption(
  value: unknown,
  name: string,
  config: JsonObject,
  allowRequestPath = false,
): CompiledPaginationRequestOption {
  const option = asObject(value, name);
  const type = optionalString(option.type, `${name}.type`) ?? 'RequestOption';
  if (type !== 'RequestOption' && !(allowRequestPath && type === 'RequestPath')) {
    throw new ConfigurationError(`${name} must use RequestOption${allowRequestPath ? ' or RequestPath' : ''}`);
  }
  if (type === 'RequestPath') return { type };
  const fieldName = option.field_name === undefined
    ? undefined
    : requiredRenderedString(option.field_name, { config }, `${name}.field_name`);
  const fieldPath = option.field_path === undefined
    ? undefined
    : stringArray(renderValue(option.field_path, { config }), `${name}.field_path`);
  if ((fieldName === undefined) === (fieldPath === undefined)) {
    throw new ConfigurationError(`${name} requires exactly one of field_name or field_path`);
  }
  if (fieldPath?.length === 0) throw new ConfigurationError(`${name}.field_path must not be empty`);
  const injectInto = requiredString(option, 'inject_into', name);
  if (!['request_parameter', 'header', 'body_data', 'body_json'].includes(injectInto)) {
    throw new ConfigurationError(`${name}.inject_into must be request_parameter, header, body_data, or body_json`);
  }
  if (fieldPath !== undefined && injectInto !== 'body_json') {
    throw new ConfigurationError(`${name}.field_path is only supported for body_json injection`);
  }
  return {
    type,
    ...(fieldName === undefined ? {} : { fieldName }),
    ...(fieldPath === undefined ? {} : { fieldPath }),
    injectInto: injectInto as NonNullable<CompiledPaginationRequestOption['injectInto']>,
  };
}

function compilePagination(
  value: unknown,
  hasUnionExtractor: boolean,
  config: JsonObject,
  streamName: string,
  customClasses: ReadonlyMap<string, DeclarativeCustomPaginationStrategyConstructor>,
  baseDirectory: string,
): CompiledPagination | undefined {
  if (value === undefined || value === null) return undefined;
  const paginator = asObject(value, `${streamName} paginator`);
  if (paginator.type === 'NoPagination') return undefined;
  assertType(paginator, 'DefaultPaginator', `${streamName} paginator`);
  const strategy = asObject(paginator.pagination_strategy, `${streamName} pagination_strategy`);
  const type = requiredString(strategy, 'type', `${streamName} pagination_strategy`);
  let customStrategy: DeclarativeCustomPaginationStrategy | undefined;
  let customInitialPageToken: JsonObject | undefined;
  if (type === 'CustomPaginationStrategy') {
    const className = requiredString(strategy, 'class_name', `${streamName} CustomPaginationStrategy`);
    const CustomStrategy = customClasses.get(className);
    if (CustomStrategy === undefined) {
      throw new ConfigurationError(`Custom pagination strategy class ${className} is not loaded`);
    }
    const parameters = asJsonObject(
      renderValue(strategy.$parameters ?? strategy.parameters ?? {}, { config }),
      `${streamName} CustomPaginationStrategy parameters`,
    );
    customStrategy = new CustomStrategy({ parameters, configuration: config, streamName, baseDirectory });
    if (typeof customStrategy.nextPageToken !== 'function') {
      throw new ConfigurationError(`Custom pagination strategy class ${className} must implement nextPageToken`);
    }
    const initialToken = customStrategy.getInitialToken?.();
    if (initialToken !== undefined) {
      customInitialPageToken = asJsonObject(initialToken, `${streamName} CustomPaginationStrategy initial token`);
      if (Object.keys(customInitialPageToken).length === 0) customInitialPageToken = undefined;
    }
  }
  if (type === 'OffsetIncrement' && hasUnionExtractor) {
    throw new ConfigurationError(`${streamName} CombinedExtractor union mode cannot use OffsetIncrement pagination`);
  }
  const customPageSize = customStrategy?.getPageSize?.();
  const pageSizeValue = strategy.page_size ?? paginator.page_size ?? customPageSize;
  const pageSize = pageSizeValue === undefined
    ? undefined
    : positiveRenderedInteger(pageSizeValue, { config }, `${streamName} pagination page_size`);
  const pageSizeOption = paginator.page_size_option === undefined
    ? undefined
    : compilePaginationRequestOption(paginator.page_size_option, `${streamName} page_size_option`, config);
  const pageTokenOption = paginator.page_token_option === undefined
    ? undefined
    : compilePaginationRequestOption(paginator.page_token_option, `${streamName} page_token_option`, config, true);
  if ((type === 'PageIncrement' || type === 'OffsetIncrement') && pageSize === undefined) {
    throw new ConfigurationError(`${type} pagination requires page_size`);
  }
  const startPage = nonNegativeInteger(strategy.start_from_page, 0, 'start_from_page');
  const includeZeroOffset = strategy.inject_on_first_request === true;
  const cursorValue = strategy.cursor_value;
  const stopCondition = strategy.stop_condition;
  if (type === 'CursorPagination' && cursorValue === undefined) {
    throw new ConfigurationError('CursorPagination requires cursor_value');
  }
  if (type === 'PageIncrement') new PageIncrementPagination({ pageSize: pageSize!, startPage });
  else if (type === 'OffsetIncrement') new OffsetIncrementPagination({ pageSize: pageSize!, includeZeroOffset });
  else if (type !== 'CursorPagination' && type !== 'CustomPaginationStrategy') {
    throw new ConfigurationError(`Unsupported pagination strategy ${type}`);
  }

  const requestTokenValue = (context: HttpRequestContext): JsonValue | undefined => {
    if (type !== 'CustomPaginationStrategy') {
      return paginationValue(type, context, pageSize ?? 0, startPage, includeZeroOffset);
    }
    const fieldName = pageTokenOption?.fieldName;
    if (fieldName === undefined) {
      return pageTokenOption?.fieldPath === undefined ? undefined : context.nextPageToken;
    }
    const value = context.nextPageToken !== undefined && Object.hasOwn(context.nextPageToken, fieldName)
      ? context.nextPageToken[fieldName]
      : undefined;
    if (value === undefined || value === null) return undefined;
    return value;
  };
  const requestTokenScalar = (context: HttpRequestContext): string | number | boolean | undefined => {
    const value = requestTokenValue(context);
    if (value === undefined || value === null) return undefined;
    if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
      throw new ConfigurationError(`${streamName} pagination token must be a string, number, or boolean for request parameters, headers, and form bodies`);
    }
    return value;
  };
  const params = (context: HttpRequestContext): Record<string, string | number | boolean> => {
    const result = Object.create(null) as Record<string, string | number | boolean>;
    if (pageSizeOption?.injectInto === 'request_parameter' && pageSizeOption.fieldName !== undefined && pageSize !== undefined) {
      result[pageSizeOption.fieldName] = context.pageSizeOverride ?? pageSize;
    }
    if (pageTokenOption?.injectInto === 'request_parameter' && pageTokenOption.fieldName !== undefined) {
      const value = requestTokenScalar(context);
      if (value !== undefined) result[pageTokenOption.fieldName] = value;
    }
    return result;
  };
  const headers = (context: HttpRequestContext): Record<string, string | number | boolean> => {
    const result = Object.create(null) as Record<string, string | number | boolean>;
    if (pageSizeOption?.injectInto === 'header' && pageSizeOption.fieldName !== undefined && pageSize !== undefined) {
      result[pageSizeOption.fieldName] = context.pageSizeOverride ?? pageSize;
    }
    if (pageTokenOption?.injectInto === 'header' && pageTokenOption.fieldName !== undefined) {
      const value = requestTokenScalar(context);
      if (value !== undefined) result[pageTokenOption.fieldName] = value;
    }
    return result;
  };
  const bodyData = (context: HttpRequestContext): Record<string, string | number | boolean> => {
    const result = Object.create(null) as Record<string, string | number | boolean>;
    if (pageSizeOption?.injectInto === 'body_data' && pageSizeOption.fieldName !== undefined && pageSize !== undefined) {
      result[pageSizeOption.fieldName] = context.pageSizeOverride ?? pageSize;
    }
    if (pageTokenOption?.injectInto === 'body_data' && pageTokenOption.fieldName !== undefined) {
      const value = requestTokenScalar(context);
      if (value !== undefined) result[pageTokenOption.fieldName] = value;
    }
    return result;
  };
  const bodyJson = (context: HttpRequestContext): Array<{ fieldPath: string[]; value: JsonValue }> => {
    const result: Array<{ fieldPath: string[]; value: JsonValue }> = [];
    const append = (option: CompiledPaginationRequestOption | undefined, value: JsonValue | undefined): void => {
      if (option?.injectInto !== 'body_json' || value === undefined) return;
      const fieldPath = option.fieldPath ?? (option.fieldName === undefined ? [] : [option.fieldName]);
      result.push({ fieldPath, value });
    };
    append(pageSizeOption, pageSize === undefined ? undefined : context.pageSizeOverride ?? pageSize);
    append(pageTokenOption, requestTokenValue(context));
    return result;
  };
  const nextPageToken = async (
    body: unknown,
    response: Response,
    context: HttpRequestContext,
    records: JsonObject[],
  ): Promise<JsonObject | undefined> => {
    if (customStrategy !== undefined) {
      const lastRecord = records.at(-1);
      const token = await customStrategy.nextPageToken(body, response, {
        configuration: config,
        streamName,
        streamState: structuredClone(context.streamState),
        currentState: structuredClone(context.currentState ?? context.streamState),
        streamPartition: structuredClone(context.streamPartition ?? {}),
        streamSlice: streamSliceScope(context),
        ...(context.nextPageToken === undefined ? {} : { nextPageToken: structuredClone(context.nextPageToken) }),
        pageNumber: context.pageNumber,
        pageRecordCount: context.pageRecordCount ?? records.length,
        ...(pageSize === undefined ? {} : { pageSize: context.pageSizeOverride ?? pageSize }),
        ...(context.pageSizeOverride === undefined ? {} : { pageSizeOverride: context.pageSizeOverride }),
        ...(lastRecord === undefined ? {} : { lastRecord: structuredClone(lastRecord) }),
      }, records);
      if (token === undefined || token === null) return undefined;
      const normalizedToken = asJsonObject(token, `${streamName} CustomPaginationStrategy next page token`);
      return Object.keys(normalizedToken).length === 0 ? undefined : structuredClone(normalizedToken);
    }
    if (type === 'PageIncrement' || type === 'OffsetIncrement') {
      const pageRecordCount = context.pageRecordCount ?? records.length;
      const currentPageSize = context.pageSizeOverride ?? pageSize;
      if (currentPageSize === undefined || pageRecordCount < currentPageSize) return undefined;
      const current = paginationValue(type, context, currentPageSize, startPage, true);
      const number = typeof current === 'number' ? current : 0;
      return type === 'PageIncrement' ? { page: number + 1 } : { offset: number + pageRecordCount };
    }
    const scope = {
      config: context.config,
      stream_partition: context.streamPartition ?? {},
      response: body,
      headers: headersObject(response.headers),
      last_records: records,
      ...(pageSize === undefined ? {} : { page_size: context.pageSizeOverride ?? pageSize }),
      last_page_size: context.pageRecordCount ?? records.length,
      stream_state: context.streamState,
      next_page_token: context.nextPageToken,
    };
    if (stopCondition !== undefined && evaluateCondition(stopCondition, scope)) return undefined;
    const cursor = renderValue(cursorValue, scope);
    if (cursor === undefined || cursor === null || cursor === '') return undefined;
    if (pageTokenOption?.type === 'RequestPath' && pageTokenOption.fieldName === undefined) {
      return { url: primitiveString(cursor, 'cursor_value') };
    }
    if (typeof cursor !== 'string' && typeof cursor !== 'number') {
      throw new ConfigurationError('CursorPagination cursor_value must resolve to a string or number');
    }
    return { cursor };
  };

  const strategyAdapter: HttpPaginationStrategy = {
    ...(customInitialPageToken === undefined ? {} : { initialPageToken: customInitialPageToken }),
    requestParams: params,
    nextPageToken,
  };
  return {
    strategy: strategyAdapter,
    type,
    ...(pageSize === undefined ? {} : { pageSize }),
    ...(pageSizeOption === undefined ? {} : { pageSizeOption }),
    ...(pageTokenOption === undefined ? {} : { pageTokenOption }),
    ...(stopCondition === undefined ? {} : { stopCondition }),
    streamingSafe: type === 'PageIncrement' || type === 'OffsetIncrement',
    usesBodyData: pageSizeOption?.injectInto === 'body_data' || pageTokenOption?.injectInto === 'body_data',
    usesBodyJson: pageSizeOption?.injectInto === 'body_json' || pageTokenOption?.injectInto === 'body_json',
    params,
    headers,
    bodyData,
    bodyJson,
    nextPageToken,
  };
}

function compilePageSizeReduction(
  value: unknown,
  asyncRetriever: ManifestObject | undefined,
  pagination: CompiledPagination | undefined,
  hasQueryProperties: boolean,
  errorHandler: unknown,
  config: JsonObject,
  streamName: string,
  root: ManifestObject,
): HttpPageSizeReductionOptions | undefined {
  const configured = value !== undefined && value !== null;
  const hasReductionAction = asyncRetriever === undefined
    ? containsPageSizeReductionAction(errorHandler, root)
    : containsPageSizeReductionAction(asyncRetriever, root);

  if (asyncRetriever !== undefined) {
    if (configured || hasReductionAction) {
      throw new ConfigurationError(
        `${streamName} page size reduction is supported on SimpleRetriever streams`,
      );
    }
    return undefined;
  }
  if (!configured) {
    if (hasReductionAction) {
      throw new ConfigurationError(
        `${streamName} uses REDUCE_PAGE_SIZE but has no page_size_reduction block on its SimpleRetriever`,
      );
    }
    return undefined;
  }
  if (!hasReductionAction) {
    throw new ConfigurationError(
      `${streamName} page_size_reduction requires a REDUCE_PAGE_SIZE response filter on its requester`,
    );
  }
  if (hasQueryProperties) {
    throw new ConfigurationError(
      `${streamName} page_size_reduction cannot be combined with query properties`,
    );
  }
  if (pagination === undefined) {
    throw new ConfigurationError(`${streamName} page_size_reduction requires a DefaultPaginator`);
  }
  if (pagination.pageSizeOption === undefined) {
    throw new ConfigurationError(`${streamName} page_size_reduction requires page_size_option`);
  }
  if (pagination.pageSize === undefined) {
    throw new ConfigurationError(`${streamName} page_size_reduction requires page_size on the pagination strategy`);
  }
  if (pagination.pageTokenOption?.type === 'RequestPath') {
    throw new ConfigurationError(
      `${streamName} page_size_reduction cannot use a RequestPath page_token_option`,
    );
  }
  const sizeOption = pagination.pageSizeOption;
  const tokenOption = pagination.pageTokenOption;
  const optionsShareField = tokenOption !== undefined
    && sizeOption.injectInto === tokenOption.injectInto
    && (sizeOption.fieldName !== undefined && sizeOption.fieldName === tokenOption.fieldName
      || sizeOption.fieldPath !== undefined && tokenOption.fieldPath !== undefined
        && sizeOption.fieldPath.join('\u0000') === tokenOption.fieldPath.join('\u0000'));
  if (optionsShareField) {
    throw new ConfigurationError(`${streamName} page_size_option and page_token_option must target different request fields`);
  }
  if (pagination.type === 'PageIncrement') {
    throw new ConfigurationError(
      `${streamName} page_size_reduction cannot use PageIncrement because reducing the page size shifts later page boundaries`,
    );
  }
  if (pagination.type !== 'CursorPagination'
    && pagination.type !== 'OffsetIncrement'
    && pagination.type !== 'CustomPaginationStrategy') {
    throw new ConfigurationError(
      `${streamName} page_size_reduction supports CursorPagination, OffsetIncrement, or CustomPaginationStrategy`,
    );
  }

  const reduction = asObject(value, `${streamName} page_size_reduction`);
  assertType(reduction, 'PageSizeReduction', `${streamName} page_size_reduction`);
  const reductionFactor = renderedNonNegativeNumber(
    reduction.reduction_factor,
    config,
    2,
    `${streamName} page_size_reduction reduction_factor`,
  );
  if (reductionFactor <= 1) {
    throw new ConfigurationError(`${streamName} page_size_reduction reduction_factor must be greater than 1`);
  }
  const minimumPageSize = positiveRenderedInteger(
    reduction.minimum_page_size ?? 1,
    { config },
    `${streamName} page_size_reduction minimum_page_size`,
  );
  if (pagination.pageSize <= minimumPageSize) {
    throw new ConfigurationError(
      `${streamName} page_size_reduction minimum_page_size must be smaller than the configured page_size`,
    );
  }
  const maxAttempts = positiveRenderedInteger(
    reduction.max_attempts ?? 5,
    { config },
    `${streamName} page_size_reduction max_attempts`,
  );
  const backoffSeconds = renderedNonNegativeNumber(
    reduction.backoff_seconds,
    config,
    0.5,
    `${streamName} page_size_reduction backoff_seconds`,
  );
  const retriesValue = renderConfiguredValue(reduction.retries_at_minimum_page_size ?? 0, config);
  const retriesAtMinimumPageSize = nonNegativeInteger(
    typeof retriesValue === 'string' && retriesValue.trim().length > 0 ? Number(retriesValue) : retriesValue,
    0,
    `${streamName} page_size_reduction retries_at_minimum_page_size`,
  );
  const resetPolicy = optionalString(reduction.reset_policy, `${streamName} page_size_reduction reset_policy`)
    ?? 'NEVER';
  if (resetPolicy !== 'NEVER' && resetPolicy !== 'AFTER_SUCCESSFUL_PAGE') {
    throw new ConfigurationError(
      `${streamName} page_size_reduction reset_policy must be NEVER or AFTER_SUCCESSFUL_PAGE`,
    );
  }
  const failureMessage = reduction.failure_message === undefined
    ? undefined
    : requiredRenderedString(
      reduction.failure_message,
      { config },
      `${streamName} page_size_reduction failure_message`,
    );

  if (pagination.type === 'CursorPagination') {
    validatePageSizeReductionStopCondition(pagination.stopCondition, streamName);
  }
  return {
    configuredPageSize: pagination.pageSize,
    reductionFactor,
    minimumPageSize,
    maxAttempts,
    backoffSeconds,
    retriesAtMinimumPageSize,
    resetPolicy,
    ...(failureMessage === undefined ? {} : { failureMessage }),
  };
}

function compilePaginationReset(
  value: unknown,
  asyncRetriever: ManifestObject | undefined,
  cursor: CursorDefinition | undefined,
  hasRecordFilter: boolean,
  errorHandler: unknown,
  config: JsonObject,
  streamName: string,
  root: ManifestObject,
): HttpPaginationResetOptions | undefined {
  const configured = value !== undefined && value !== null;
  const hasResetAction = containsPaginationResetAction(errorHandler, root);
  if (asyncRetriever !== undefined) {
    if (configured || hasResetAction) {
      throw new ConfigurationError(`${streamName} pagination reset is supported on SimpleRetriever streams`);
    }
    return undefined;
  }
  if (!configured) {
    if (hasResetAction) {
      throw new ConfigurationError(
        `${streamName} uses RESET_PAGINATION but has no pagination_reset block on its SimpleRetriever`,
      );
    }
    return undefined;
  }
  const reset = asObject(resolveReferences(value, root), `${streamName} pagination_reset`);
  assertType(reset, 'PaginationReset', `${streamName} pagination_reset`);
  const action = requiredString(reset, 'action', `${streamName} pagination_reset`);
  if (action !== 'RESET' && action !== 'SPLIT_USING_CURSOR') {
    throw new ConfigurationError(`${streamName} pagination_reset action must be RESET or SPLIT_USING_CURSOR`);
  }
  let numberOfRecords: number | undefined;
  if (reset.limits !== undefined && reset.limits !== null) {
    const limits = asObject(
      resolveReferences(reset.limits, root),
      `${streamName} pagination_reset limits`,
    );
    assertType(limits, 'PaginationResetLimits', `${streamName} pagination_reset limits`);
    if (limits.number_of_records !== undefined && limits.number_of_records !== null) {
      numberOfRecords = positiveRenderedInteger(
        limits.number_of_records,
        { config },
        `${streamName} pagination_reset limits number_of_records`,
      );
    }
  }
  if (!hasResetAction && numberOfRecords === undefined) {
    throw new ConfigurationError(
      `${streamName} pagination_reset needs a RESET_PAGINATION response filter or a number_of_records limit`,
    );
  }
  if (numberOfRecords !== undefined && hasRecordFilter) {
    throw new ConfigurationError(`${streamName} pagination_reset limits cannot be combined with record_filter`);
  }
  if (action === 'RESET') {
    return {
      action,
      ...(numberOfRecords === undefined ? {} : { numberOfRecords }),
    };
  }
  if (cursor?.type !== 'DatetimeBasedCursor' || cursor.cursorField === undefined) {
    throw new ConfigurationError(
      `${streamName} SPLIT_USING_CURSOR requires a DatetimeBasedCursor with cursor_field`,
    );
  }
  return {
    action,
    ...(numberOfRecords === undefined ? {} : { numberOfRecords }),
    reduceSlice: (slice, lastRecord) => {
      const currentRange = slice.cursorRange;
      if (currentRange === undefined) {
        throw new ConfigurationError(`${streamName} SPLIT_USING_CURSOR requires a datetime cursor range`);
      }
      const cursorValue = readPath(lastRecord, cursor.cursorField!);
      if (cursorValue === undefined || cursorValue === null) {
        throw new ConfigurationError(`${streamName} SPLIT_USING_CURSOR record is missing its cursor field`);
      }
      const nextStart = parseDatetimeValue(cursorValue, cursor, `${streamName} pagination reset cursor`);
      if (nextStart <= currentRange.start || nextStart > currentRange.end) {
        throw new ConfigurationError(`${streamName} SPLIT_USING_CURSOR cursor did not advance within its datetime range`);
      }
      const startField = cursor.partitionFieldStart ?? 'start_time';
      return {
        ...slice,
        cursorSlice: {
          ...(slice.cursorSlice ?? {}),
          [startField]: formatDatetime(nextStart, cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT),
        },
        cursorRange: { ...currentRange, start: nextStart },
      };
    },
  };
}

function containsPaginationResetAction(value: unknown, root: ManifestObject): boolean {
  const resolved = resolveReferences(value, root);
  if (Array.isArray(resolved)) return resolved.some((entry) => containsPaginationResetAction(entry, root));
  if (!isObject(resolved)) return false;
  if (resolved.action === 'RESET_PAGINATION') return true;
  return Object.values(resolved).some((entry) => containsPaginationResetAction(entry, root));
}

function compileRequestWindowSplitting(
  value: unknown,
  asyncRetriever: ManifestObject | undefined,
  cursor: CursorDefinition | undefined,
  hasQueryProperties: boolean,
  errorHandler: unknown,
  config: JsonObject,
  streamName: string,
  root: ManifestObject,
): HttpRequestWindowSplittingOptions | undefined {
  const configured = value !== undefined && value !== null;
  const hasSplitAction = containsRequestWindowSplitAction(errorHandler, root);
  if (asyncRetriever !== undefined) {
    if (configured || hasSplitAction) {
      throw new ConfigurationError(`${streamName} request window splitting is supported on SimpleRetriever streams`);
    }
    return undefined;
  }
  if (!configured) {
    if (hasSplitAction) {
      throw new ConfigurationError(
        `${streamName} uses SPLIT_REQUEST_WINDOW but has no request_window_splitting block on its SimpleRetriever`,
      );
    }
    return undefined;
  }
  const splitting = asObject(resolveReferences(value, root), `${streamName} request_window_splitting`);
  assertType(splitting, 'RequestWindowSplitting', `${streamName} request_window_splitting`);
  if (hasQueryProperties) {
    throw new ConfigurationError(`${streamName} request_window_splitting cannot be combined with query properties`);
  }
  if (cursor?.type !== 'DatetimeBasedCursor' || cursor.cursorGranularity === undefined) {
    throw new ConfigurationError(
      `${streamName} request_window_splitting requires a DatetimeBasedCursor with cursor_granularity`,
    );
  }
  if (cursor.isClientSideIncremental === true) {
    throw new ConfigurationError(
      `${streamName} request_window_splitting cannot be used with is_client_side_incremental because it does not change the API request`,
    );
  }
  const cursorGranularityMs = fixedIsoDurationMilliseconds(
    cursor.cursorGranularity,
    `${streamName} cursor_granularity`,
  );
  const formatPrecisionMs = smallestDatetimeFormatUnit(cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT);
  if (formatPrecisionMs !== undefined && cursorGranularityMs < formatPrecisionMs) {
    throw new ConfigurationError(
      `${streamName} cursor_granularity must be no finer than datetime_format can represent for request window splitting`,
    );
  }
  const minSplitWindow = optionalRenderedString(
    splitting.min_split_window,
    config,
    `${streamName} request_window_splitting min_split_window`,
  );
  const minSplitWindowMs = minSplitWindow === undefined
    ? undefined
    : fixedIsoDurationMilliseconds(minSplitWindow, `${streamName} min_split_window`);
  const failureMessage = optionalRenderedString(
    splitting.failure_message,
    config,
    `${streamName} request_window_splitting failure_message`,
  );
  return {
    ...(minSplitWindowMs === undefined ? {} : { minSplitWindowMs }),
    ...(failureMessage === undefined ? {} : { failureMessage }),
    splitSlice: (slice) => splitDatetimeCursorSlice(
      slice,
      cursor,
      cursorGranularityMs,
      minSplitWindowMs,
      streamName,
    ),
  };
}

function containsRequestWindowSplitAction(value: unknown, root: ManifestObject): boolean {
  const resolved = resolveReferences(value, root);
  if (Array.isArray(resolved)) return resolved.some((entry) => containsRequestWindowSplitAction(entry, root));
  if (!isObject(resolved)) return false;
  if (resolved.action === 'SPLIT_REQUEST_WINDOW') return true;
  return Object.values(resolved).some((entry) => containsRequestWindowSplitAction(entry, root));
}

function fixedIsoDurationMilliseconds(value: string, name: string): number {
  const duration = parseIsoDuration(value, name);
  if (duration.years !== 0 || duration.months !== 0) {
    throw new ConfigurationError(`${name} must use a fixed duration expressed in days, hours, minutes, or seconds`);
  }
  const milliseconds = duration.days * 86_400_000
    + duration.hours * 3_600_000
    + duration.minutes * 60_000
    + duration.seconds * 1_000
    + duration.milliseconds;
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) {
    throw new ConfigurationError(`${name} must be a positive duration`);
  }
  return milliseconds;
}

function smallestDatetimeFormatUnit(format: string): number | undefined {
  const directives: Array<[string, number]> = [
    ['%s_as_float', 0.001],
    ['%f', 0.001],
    ['%_ms', 1],
    ['%ms', 1],
    ['%S', 1_000],
    ['%s', 1_000],
    ['%M', 60_000],
    ['%H', 3_600_000],
    ['%I', 3_600_000],
    ['%d', 86_400_000],
  ];
  const units = directives.flatMap(([directive, unit]) => format.includes(directive) ? [unit] : []);
  return units.length === 0 ? undefined : Math.min(...units);
}

function splitDatetimeCursorSlice(
  slice: HttpStreamSlice,
  cursor: CursorDefinition,
  cursorGranularityMs: number,
  minSplitWindowMs: number | undefined,
  streamName: string,
): readonly [HttpStreamSlice, HttpStreamSlice] | undefined {
  const range = slice.cursorRange;
  if (range === undefined || range.exclusiveEnd === true) {
    throw new ConfigurationError(`${streamName} request window splitting requires an inclusive datetime cursor range`);
  }
  const span = range.end - range.start;
  if (span <= 0 || minSplitWindowMs !== undefined && span <= minSplitWindowMs) return undefined;
  const totalUnits = Math.floor(span / cursorGranularityMs) + 1;
  if (!Number.isSafeInteger(totalUnits) || totalUnits <= 1) return undefined;
  const halfUnits = Math.floor(totalUnits / 2);
  const firstEnd = range.start + halfUnits * cursorGranularityMs - cursorGranularityMs;
  const secondStart = firstEnd + cursorGranularityMs;
  if (!(range.start <= firstEnd && firstEnd < secondStart && secondStart <= range.end)) return undefined;

  const startField = cursor.partitionFieldStart ?? 'start_time';
  const endField = cursor.partitionFieldEnd ?? 'end_time';
  if (slice.cursorSlice === undefined) {
    throw new ConfigurationError(`${streamName} request window splitting requires cursor slice boundaries`);
  }
  const format = cursor.datetimeFormat ?? DEFAULT_DATETIME_FORMAT;
  const leftEndText = formatDatetime(firstEnd, format);
  const rightStartText = formatDatetime(secondStart, format);
  const leftEnd = parseDatetimeValue(leftEndText, cursor, `${streamName} split boundary`);
  const rightStart = parseDatetimeValue(rightStartText, cursor, `${streamName} split boundary`);
  if (Math.abs(rightStart - leftEnd - cursorGranularityMs) > Math.max(1e-7, cursorGranularityMs * 1e-9)) {
    return undefined;
  }
  const leftStartText = formatDatetime(range.start, format);
  const rightEndText = formatDatetime(range.end, format);
  return [
    {
      ...slice,
      cursorSlice: {
        ...slice.cursorSlice,
        [startField]: leftStartText,
        [endField]: leftEndText,
      },
      cursorRange: { ...range, end: firstEnd },
    },
    {
      ...slice,
      cursorSlice: {
        ...slice.cursorSlice,
        [startField]: rightStartText,
        [endField]: rightEndText,
      },
      cursorRange: { ...range, start: secondStart },
    },
  ];
}

function containsPageSizeReductionAction(value: unknown, root: ManifestObject): boolean {
  const resolved = resolveReferences(value, root);
  if (Array.isArray(resolved)) return resolved.some((entry) => containsPageSizeReductionAction(entry, root));
  if (!isObject(resolved)) return false;
  if (resolved.action === 'REDUCE_PAGE_SIZE') return true;
  return Object.values(resolved).some((entry) => containsPageSizeReductionAction(entry, root));
}

function validatePageSizeReductionStopCondition(value: unknown, streamName: string): void {
  if (value === undefined || value === null || value === '') return;
  if (typeof value !== 'string') return;
  const template = /^\s*\{\{\s*(.*?)\s*\}\}\s*$/su.exec(value);
  const expression = (template?.[1] ?? value).trim();
  const usesPageCount = /\b(?:last_page_size|page_record_count|record_count|count|length)\b/iu.test(expression);
  if (!usesPageCount) return;
  const usesConfiguredPageSize = /\bconfig\s*(?:\.\s*page_size|\[\s*['"]page_size['"]\s*\])/iu.test(expression);
  const comparesRequestedPageSize = /^(?:last_page_size|last_records\s*\|\s*length|response(?:\s*\[[^\]]+\]|\s*\.\s*[\w]+)*\s*\|\s*length)\s*(?:<|<=|>|>=|==|!=)\s*page_size$/iu.test(expression);
  const testsEmptyPage = /^(?:last_page_size|last_records\s*\|\s*length|response(?:\s*\[[^\]]+\]|\s*\.\s*[\w]+)*\s*\|\s*length)\s*(?:==|is)\s*0$/iu.test(expression);
  if (usesConfiguredPageSize || (!comparesRequestedPageSize && !testsEmptyPage)) {
    throw new ConfigurationError(
      `${streamName} page_size_reduction needs a CursorPagination stop_condition that compares its page count with page_size or checks for an empty page`,
    );
  }
}

interface CompiledHttpErrorFilter {
  action: HttpResponseAction;
  failureType?: AirbyteFailureType;
  httpCodes: number[];
  errorMessageContains?: string;
  predicate?: string;
  errorMessage?: string;
}

interface CompiledHttpErrorHandlerGroup {
  filters: CompiledHttpErrorFilter[];
  customHandler?: DeclarativeCustomErrorHandler;
}

interface CompiledHttpBackoffStrategy {
  delayMs(
    response: Response | undefined,
    attempt: number,
    responseBody?: unknown,
    error?: unknown,
  ): number | undefined | Promise<number | undefined>;
}

function compileCustomHttpErrorResolution(value: unknown, path: string): HttpResponseErrorResolution {
  const resolution = asObject(value, path);
  const action = requiredString(resolution, 'action', `${path} action`);
  const actions: HttpResponseAction[] = [
    'SUCCESS',
    'FAIL',
    'IGNORE',
    'RETRY',
    'RATE_LIMITED',
    'REFRESH_TOKEN_THEN_RETRY',
    'REDUCE_PAGE_SIZE',
    'RESET_PAGINATION',
    'SPLIT_REQUEST_WINDOW',
  ];
  if (!actions.includes(action as HttpResponseAction)) {
    throw new ConfigurationError(`${path} action ${action} is unsupported`);
  }
  const failureTypeValue = optionalString(resolution.failureType, `${path} failureType`);
  const failureType: AirbyteFailureType | undefined = failureTypeValue === undefined
    ? undefined
    : failureTypeValue === 'system_error'
      || failureTypeValue === 'config_error'
      || failureTypeValue === 'transient_error' ? failureTypeValue : undefined;
  if (failureTypeValue !== undefined && failureType === undefined) {
    throw new ConfigurationError(`${path} failureType ${failureTypeValue} is unsupported`);
  }
  const message = optionalString(resolution.message, `${path} message`);
  return {
    action: action as HttpResponseAction,
    ...(failureType === undefined ? {} : { failureType }),
    ...(message === undefined ? {} : { message }),
  };
}

function compileHttpErrorHandler(
  value: unknown,
  config: JsonObject,
  streamName: string,
  root: ManifestObject,
  customBackoffStrategyClasses: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>,
  customErrorHandlerClasses: ReadonlyMap<string, DeclarativeCustomErrorHandlerConstructor>,
  baseDirectory: string,
): HttpResponseErrorHandler {
  const groups: CompiledHttpErrorHandlerGroup[] = [];
  const backoffStrategies: CompiledHttpBackoffStrategy[] = [];
  let maxRetries: number | undefined;
  const maxTimesMs: number[] = [];

  const compileHandler = (rawHandler: unknown, path: string): void => {
    const handler = asObject(resolveReferences(rawHandler, root), path);
    const type = optionalString(handler.type, `${path} type`)
      ?? (typeof handler.class_name === 'string' ? 'CustomErrorHandler' : 'DefaultErrorHandler');
    if (type === 'CompositeErrorHandler') {
      if (!Array.isArray(handler.error_handlers) || handler.error_handlers.length === 0) {
        throw new ConfigurationError(`${path} error_handlers must be a non-empty array`);
      }
      handler.error_handlers.forEach((child, index) => compileHandler(child, `${path} error_handlers[${index}]`));
      return;
    }
    if (type === 'CustomErrorHandler') {
      const className = requiredString(handler, 'class_name', path);
      const CustomHandler = customErrorHandlerClasses.get(className);
      if (CustomHandler === undefined) {
        throw new ConfigurationError(`Custom error handler class ${className} is not loaded`);
      }
      const parameters = asJsonObject(
        renderValue(handler.$parameters ?? handler.parameters ?? {}, { config }),
        `${path} parameters`,
      );
      const customHandler = new CustomHandler({
        parameters,
        configuration: config,
        streamName,
        baseDirectory,
      });
      if (typeof customHandler.interpretResponse !== 'function') {
        throw new ConfigurationError(`Custom error handler class ${className} must implement interpretResponse`);
      }
      const handlerRetries = nonNegativeInteger(customHandler.maxRetries, 5, `${path} maxRetries`);
      if (maxRetries === undefined) maxRetries = handlerRetries;
      const maxTimeSeconds = renderedNonNegativeNumber(customHandler.maxTime, config, 600, `${path} maxTime`);
      const handlerMaxTimeMs = maxTimeSeconds * 1000;
      if (!Number.isFinite(handlerMaxTimeMs)) {
        throw new ConfigurationError(`${path} maxTime must resolve to a finite number of seconds`);
      }
      maxTimesMs.push(handlerMaxTimeMs);
      groups.push({
        filters: compileHttpErrorFilters(handler.response_filters, config, path, root),
        customHandler,
      });
      if (typeof customHandler.backoffTime === 'function') {
        backoffStrategies.push({
          delayMs: async (response, attempt, _responseBody, error) => {
            const seconds = await customHandler.backoffTime!({
              configuration: config,
              streamName,
              ...(response === undefined ? {} : { response }),
              ...(error === undefined ? {} : { error }),
              attemptCount: attempt,
            });
            if (seconds === undefined || seconds === null) return undefined;
            if (typeof seconds !== 'number') {
              throw new ConfigurationError(`${path} backoffTime must return seconds or undefined`);
            }
            return checkedBackoffDelay(seconds, undefined, path);
          },
        });
      }
      return;
    }
    if (type !== 'DefaultErrorHandler') {
      throw new ConfigurationError(`${path} uses unsupported error handler ${type}`);
    }

    const retriesValue = handler.max_retries ?? 5;
    const renderedRetries = renderConfiguredValue(retriesValue, config);
    const retries = typeof renderedRetries === 'string' && /^\d+$/u.test(renderedRetries.trim())
      ? Number(renderedRetries)
      : renderedRetries;
    const handlerRetries = nonNegativeInteger(retries, 5, `${path} max_retries`);
    if (maxRetries === undefined) maxRetries = handlerRetries;
    maxTimesMs.push(600_000);
    groups.push({ filters: compileHttpErrorFilters(handler.response_filters, config, path, root) });
    backoffStrategies.push(...compileHttpBackoffStrategies(
      handler.backoff_strategies,
      config,
      path,
      streamName,
      customBackoffStrategyClasses,
      baseDirectory,
    ));
  };

  compileHandler(value ?? { type: 'DefaultErrorHandler' }, `${streamName} error_handler`);
  const retryLimit = maxRetries ?? 5;
  const maxTimeMs = maxTimesMs.length === 0 ? 600_000 : Math.max(...maxTimesMs);

  return {
    maxRetries: retryLimit,
    maxTimeMs,
    resolve: async ({ response, error, attempt }): Promise<HttpResponseErrorResolution> => {
      if (response === undefined) {
        let lastCustomResolution: HttpResponseErrorResolution | undefined;
        for (const group of groups) {
          if (group.customHandler === undefined) continue;
          const resolution = compileCustomHttpErrorResolution(
            await group.customHandler.interpretResponse({
              configuration: config,
              streamName,
              ...(error === undefined ? {} : { error }),
              attemptCount: attempt,
            }),
            `${streamName} CustomErrorHandler resolution`,
          );
          const backoffMs = resolution.action === 'RETRY'
            || resolution.action === 'RATE_LIMITED'
            || resolution.action === 'REFRESH_TOKEN_THEN_RETRY'
            ? await httpErrorBackoff(backoffStrategies, undefined, attempt, {}, error)
            : undefined;
          const result = { ...resolution, ...(backoffMs === undefined ? {} : { backoffMs }) };
          if (resolution.action === 'FAIL'
            || resolution.action === 'RATE_LIMITED'
            || resolution.action === 'REFRESH_TOKEN_THEN_RETRY') {
            lastCustomResolution = result;
            continue;
          }
          return result;
        }
        if (lastCustomResolution !== undefined) return lastCustomResolution;
        const backoffMs = await httpErrorBackoff(backoffStrategies, undefined, attempt, {}, error);
        return {
          action: 'RETRY',
          ...(error === undefined ? {} : { message: declarativeErrorMessage(error) }),
          failureType: 'transient_error',
          ...(backoffMs === undefined ? {} : { backoffMs }),
        };
      }
      const { body: responseBody, jsonBody } = await readHttpErrorResponseBody(response);
      const errorMessage = httpErrorMessage(responseBody);
      const scope = {
        config,
        response: responseBody ?? {},
        headers: headersObject(response.headers),
        request_url: safeResponseUrl(response.url),
      };
      let lastFailure: HttpResponseErrorResolution | undefined;

      for (const group of groups) {
        if (group.customHandler !== undefined) {
          const filter = group.filters.find((candidate) => httpErrorFilterMatches(
            candidate,
            response,
            errorMessage,
            scope,
          ));
          if (filter !== undefined) {
            const message = filter.errorMessage === undefined
              ? (errorMessage || defaultHttpErrorMessage(response))
              : primitiveString(renderValue(filter.errorMessage, scope), `${streamName} error_message`);
            const failureType = filter.failureType ?? defaultHttpFailureType(response.status);
            if (filter.action === 'FAIL') {
              lastFailure = { action: 'FAIL', message, failureType };
              continue;
            }
            const backoffMs = filter.action === 'RETRY'
              || filter.action === 'RATE_LIMITED'
              || filter.action === 'REFRESH_TOKEN_THEN_RETRY'
              ? await httpErrorBackoff(backoffStrategies, response, attempt, jsonBody)
              : undefined;
            return {
              action: filter.action,
              ...(message.length === 0 ? {} : { message }),
              failureType,
              ...(backoffMs === undefined ? {} : { backoffMs }),
            };
          }
          const resolution = compileCustomHttpErrorResolution(
            await group.customHandler.interpretResponse({
              configuration: config,
              streamName,
              response,
              attemptCount: attempt,
            }),
            `${streamName} CustomErrorHandler resolution`,
          );
          const backoffMs = resolution.action === 'RETRY'
            || resolution.action === 'RATE_LIMITED'
            || resolution.action === 'REFRESH_TOKEN_THEN_RETRY'
            ? await httpErrorBackoff(backoffStrategies, response, attempt, jsonBody)
            : undefined;
          const result = { ...resolution, ...(backoffMs === undefined ? {} : { backoffMs }) };
          if (resolution.action === 'FAIL'
            || resolution.action === 'RATE_LIMITED'
            || resolution.action === 'REFRESH_TOKEN_THEN_RETRY') {
            lastFailure = result;
            continue;
          }
          return result;
        }
        const filter = group.filters.find((candidate) => httpErrorFilterMatches(candidate, response, errorMessage, scope));
        if (filter !== undefined) {
          const message = filter.errorMessage === undefined
            ? (errorMessage || defaultHttpErrorMessage(response))
            : primitiveString(renderValue(filter.errorMessage, scope), `${streamName} error_message`);
          const failureType = filter.failureType ?? defaultHttpFailureType(response.status);
          if (filter.action === 'FAIL') {
            lastFailure = { action: 'FAIL', message, failureType };
            continue;
          }
          const backoffMs = filter.action === 'RETRY'
            || filter.action === 'RATE_LIMITED'
            || filter.action === 'REFRESH_TOKEN_THEN_RETRY'
            ? await httpErrorBackoff(backoffStrategies, response, attempt, jsonBody)
            : undefined;
          return {
            action: filter.action,
            ...(message.length === 0 ? {} : { message }),
            failureType,
            ...(backoffMs === undefined ? {} : { backoffMs }),
          };
        }

        const fallbackAction = defaultHttpResponseAction(response.status);
        if (fallbackAction === 'SUCCESS') return { action: 'SUCCESS' };
        if (fallbackAction === 'RETRY' || fallbackAction === 'RATE_LIMITED') {
          const backoffMs = await httpErrorBackoff(backoffStrategies, response, attempt, jsonBody);
          return {
            action: fallbackAction,
            ...(errorMessage.length === 0 ? {} : { message: errorMessage }),
            failureType: defaultHttpFailureType(response.status),
            ...(backoffMs === undefined ? {} : { backoffMs }),
          };
        }
        lastFailure = {
          action: 'FAIL',
          message: errorMessage || defaultHttpErrorMessage(response),
          failureType: defaultHttpFailureType(response.status),
        };
      }

      return lastFailure ?? { action: 'FAIL', message: errorMessage || defaultHttpErrorMessage(response) };
    },
  };
}

function compileHttpErrorFilters(
  value: unknown,
  config: JsonObject,
  handlerPath: string,
  root: ManifestObject,
): CompiledHttpErrorFilter[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new ConfigurationError(`${handlerPath} response_filters must be an array`);
  return value.map((rawFilter, index) => {
    const path = `${handlerPath} response_filters[${index}]`;
    const filter = asObject(resolveReferences(rawFilter, root), path);
    if (filter.type !== undefined) assertType(filter, 'HttpResponseFilter', path);
    const actionValue = requiredString(filter, 'action', path);
    const failureTypeValue = optionalString(filter.failure_type, `${path} failure_type`);
    const failureType: AirbyteFailureType | undefined = failureTypeValue === undefined
      ? undefined
      : failureTypeValue === 'system_error'
        || failureTypeValue === 'config_error'
        || failureTypeValue === 'transient_error' ? failureTypeValue : undefined;
    if (failureTypeValue !== undefined && failureType === undefined) {
      throw new ConfigurationError(`${path} failure_type ${failureTypeValue} is unsupported`);
    }
    const actions: HttpResponseAction[] = [
      'SUCCESS',
      'FAIL',
      'IGNORE',
      'RETRY',
      'RATE_LIMITED',
      'REFRESH_TOKEN_THEN_RETRY',
      'REDUCE_PAGE_SIZE',
      'RESET_PAGINATION',
      'SPLIT_REQUEST_WINDOW',
    ];
    if (!actions.includes(actionValue as HttpResponseAction)) {
      throw new ConfigurationError(`${path} action ${actionValue} is unsupported`);
    }
    const httpCodes = filter.http_codes === undefined
      ? []
      : integerArray(filter.http_codes, `${path} http_codes`);
    const renderedErrorMessageContains = filter.error_message_contains === undefined
      ? undefined
      : primitiveString(renderConfiguredValue(filter.error_message_contains, config), `${path} error_message_contains`);
    const errorMessageContains = renderedErrorMessageContains;
    const predicate = optionalString(filter.predicate, `${path} predicate`);
    const errorMessage = optionalString(filter.error_message, `${path} error_message`);
    if (httpCodes.length === 0 && errorMessageContains === undefined && predicate === undefined) {
      throw new ConfigurationError(`${path} must define http_codes, error_message_contains, or predicate`);
    }
    return {
      action: actionValue as HttpResponseAction,
      ...(failureType === undefined ? {} : { failureType }),
      httpCodes,
      ...(errorMessageContains === undefined ? {} : { errorMessageContains }),
      ...(predicate === undefined ? {} : { predicate }),
      ...(errorMessage === undefined ? {} : { errorMessage }),
    };
  });
}

function compileHttpBackoffStrategies(
  value: unknown,
  config: JsonObject,
  handlerPath: string,
  streamName: string,
  customBackoffStrategyClasses: ReadonlyMap<string, DeclarativeCustomBackoffStrategyConstructor>,
  baseDirectory: string,
): CompiledHttpBackoffStrategy[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new ConfigurationError(`${handlerPath} backoff_strategies must be an array`);
  return value.map((rawStrategy, index) => {
    const path = `${handlerPath} backoff_strategies[${index}]`;
    const strategy = asObject(rawStrategy, path);
    const type = optionalString(strategy.type, `${path} type`)
      ?? (typeof strategy.class_name === 'string' ? 'CustomBackoffStrategy' : undefined);
    if (type === undefined) throw new ConfigurationError(`${path} type must be a string`);
    if (type === 'CustomBackoffStrategy') {
      const className = requiredString(strategy, 'class_name', path);
      const CustomStrategy = customBackoffStrategyClasses.get(className);
      if (CustomStrategy === undefined) {
        throw new ConfigurationError(`Custom backoff strategy class ${className} is not loaded`);
      }
      const parameters = asJsonObject(
        renderValue(strategy.$parameters ?? strategy.parameters ?? {}, { config }),
        `${path} parameters`,
      );
      const customStrategy = new CustomStrategy({
        parameters,
        configuration: config,
        streamName,
        baseDirectory,
      });
      if (typeof customStrategy.backoffTime !== 'function') {
        throw new ConfigurationError(`Custom backoff strategy class ${className} must implement backoffTime`);
      }
      return {
        delayMs: async (response, attempt, _responseBody, error) => {
          const seconds = await customStrategy.backoffTime({
            configuration: config,
            streamName,
            ...(response === undefined ? {} : { response }),
            ...(error === undefined ? {} : { error }),
            attemptCount: attempt,
          });
          if (seconds === undefined || seconds === null) return undefined;
          if (typeof seconds !== 'number') {
            throw new ConfigurationError(`${path} CustomBackoffStrategy must return a number of seconds or undefined`);
          }
          return checkedBackoffDelay(seconds, undefined, path);
        },
      };
    }
    if (type === 'ExponentialBackoffStrategy') {
      const factor = renderedNonNegativeNumber(strategy.factor, config, 5, `${path} factor`);
      const jitter = strategy.jitter_range_in_seconds === undefined
        ? undefined
        : renderedNonNegativeNumber(strategy.jitter_range_in_seconds, config, 0, `${path} jitter_range_in_seconds`);
      return {
        delayMs: (_response, attempt) => {
          const base = factor * 2 ** attempt;
          return (base + (jitter === undefined ? 0 : Math.random() * jitter * 2)) * 1000;
        },
      };
    }
    if (type === 'ConstantBackoffStrategy' || type === 'ConstantBackoff') {
      const seconds = renderedNonNegativeNumber(strategy.backoff_time_in_seconds, config, undefined, `${path} backoff_time_in_seconds`);
      const jitter = strategy.jitter_range_in_seconds === undefined
        ? undefined
        : renderedNonNegativeNumber(strategy.jitter_range_in_seconds, config, 0, `${path} jitter_range_in_seconds`);
      return { delayMs: () => (seconds + (jitter === undefined ? 0 : Math.random() * jitter * 2)) * 1000 };
    }
    if (type === 'WaitTimeFromResponse') {
      const expression = requiredString(strategy, 'wait_time_in_seconds', path);
      const rawParameters = asJsonObject(strategy.$parameters ?? strategy.parameters ?? {}, `${path} parameters`);
      const parameters = asJsonObject(
        renderValue(rawParameters, { config, ...rawParameters, parameters: rawParameters }),
        `${path} parameters`,
      );
      const maxWaitingTimeMs = optionalMaxWaitingTime(strategy, config, path, parameters);
      return {
        delayMs: (response, _attempt, responseBody) => {
          const scope = {
            ...parameters,
            config,
            response: responseBody ?? {},
            headers: response === undefined ? {} : caseInsensitiveHeaders(response.headers),
            parameters,
          };
          let rendered: unknown;
          try {
            rendered = renderValue(expression, scope);
          } catch {
            return undefined;
          }
          if (rendered === undefined || rendered === null || typeof rendered === 'string' && rendered.trim().length === 0) {
            return undefined;
          }
          const seconds = typeof rendered === 'number'
            ? rendered
            : typeof rendered === 'string' ? Number(rendered) : Number.NaN;
          if (!Number.isFinite(seconds) || seconds <= 0) return undefined;
          return checkedResponseBackoffDelay(seconds, maxWaitingTimeMs, path, response?.status);
        },
      };
    }
    if (type === 'WaitTimeFromHeader') {
      const headerName = requiredRenderedString(strategy.header, { config }, `${path} header`);
      const regex = compileHeaderRegex(strategy.regex, config, `${path} regex`);
      const maxWaitingTimeMs = optionalMaxWaitingTime(strategy, config, path);
      return {
        delayMs: (response) => {
          const headerValue = response === undefined ? undefined : extractedHeaderValue(response, headerName, regex);
          if (headerValue === undefined) return undefined;
          const seconds = Number(headerValue);
          if (!Number.isFinite(seconds)) return undefined;
          return checkedBackoffDelay(seconds, maxWaitingTimeMs, path);
        },
      };
    }
    if (type === 'WaitUntilTimeFromHeader') {
      const headerName = requiredRenderedString(strategy.header, { config }, `${path} header`);
      const regex = compileHeaderRegex(strategy.regex, config, `${path} regex`);
      const minWaitMs = strategy.min_wait === undefined
        ? undefined
        : renderedNonNegativeNumber(strategy.min_wait, config, 0, `${path} min_wait`) * 1000;
      const maxWaitingTimeMs = optionalMaxWaitingTime(strategy, config, path);
      return {
        delayMs: (response) => {
          const headerValue = response === undefined ? undefined : extractedHeaderValue(response, headerName, regex);
          if (headerValue === undefined) return minWaitMs;
          const numericTimestamp = Number(headerValue);
          const timestampMs = Number.isFinite(numericTimestamp)
            ? (numericTimestamp > 1_000_000_000_000 ? numericTimestamp : numericTimestamp * 1000)
            : Date.parse(headerValue);
          if (!Number.isFinite(timestampMs)) return minWaitMs;
          const waitMs = timestampMs - Date.now();
          if (waitMs <= 0 && minWaitMs === undefined) return undefined;
          return checkedBackoffDelay(Math.max(waitMs, minWaitMs ?? 0) / 1000, maxWaitingTimeMs, path);
        },
      };
    }
    throw new ConfigurationError(`${path} uses unsupported backoff strategy ${type}`);
  });
}

function httpErrorFilterMatches(
  filter: CompiledHttpErrorFilter,
  response: Response,
  errorMessage: string,
  scope: Record<string, unknown>,
): boolean {
  if (filter.httpCodes.includes(response.status)) return true;
  if (filter.errorMessageContains !== undefined && filter.errorMessageContains.length > 0
    && errorMessage.includes(filter.errorMessageContains)) return true;
  if (filter.predicate !== undefined && filter.predicate.length > 0) {
    return evaluateCondition(filter.predicate, scope);
  }
  return false;
}

async function httpErrorBackoff(
  strategies: CompiledHttpBackoffStrategy[],
  response: Response | undefined,
  attempt: number,
  responseBody: unknown,
  error?: unknown,
): Promise<number | undefined> {
  for (const strategy of strategies) {
    const delayMs = await strategy.delayMs(response, attempt, responseBody, error);
    if (delayMs !== undefined) return delayMs;
  }
  return undefined;
}

function declarativeErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function renderedNonNegativeNumber(
  value: unknown,
  config: JsonObject,
  fallback: number | undefined,
  name: string,
  parameters: JsonObject = {},
): number {
  if (value === undefined && fallback !== undefined) return fallback;
  const rendered = renderConfiguredValue(value, config, parameters);
  const number = typeof rendered === 'number'
    ? rendered
    : typeof rendered === 'string' && rendered.trim().length > 0
      ? Number(rendered)
      : Number.NaN;
  if (!Number.isFinite(number) || number < 0) {
    throw new ConfigurationError(`${name} must resolve to a non-negative finite number`);
  }
  return number;
}

function renderConfiguredValue(value: unknown, config: JsonObject, parameters: JsonObject = {}): unknown {
  return renderValue(value, { ...parameters, config, parameters });
}

function optionalMaxWaitingTime(
  strategy: ManifestObject,
  config: JsonObject,
  path: string,
  parameters: JsonObject = {},
): number | undefined {
  return strategy.max_waiting_time_in_seconds === undefined
    ? undefined
    : renderedNonNegativeNumber(strategy.max_waiting_time_in_seconds, config, 0, `${path} max_waiting_time_in_seconds`, parameters) * 1000;
}

function checkedBackoffDelay(
  seconds: number,
  maxWaitingTimeMs: number | undefined,
  path: string,
): number {
  if (!Number.isFinite(seconds) || seconds < 0) {
    throw new ConfigurationError(`${path} resolved to an invalid wait time`);
  }
  const delayMs = seconds * 1000;
  if (maxWaitingTimeMs !== undefined && delayMs >= maxWaitingTimeMs && delayMs > 0) {
    throw new ConfigurationError(`${path} wait time is at or above max_waiting_time_in_seconds`);
  }
  return delayMs;
}

function checkedResponseBackoffDelay(
  seconds: number,
  maxWaitingTimeMs: number | undefined,
  path: string,
  statusCode: number | undefined,
): number {
  const delayMs = seconds * 1000;
  if (!Number.isFinite(delayMs)) {
    throw new HttpRequestError(`${path} resolved to an invalid wait time`, statusCode, undefined, 'transient_error');
  }
  if (maxWaitingTimeMs !== undefined && delayMs >= maxWaitingTimeMs) {
    throw new HttpRequestError(
      'The rate limit wait time is longer than the connector is allowed to wait.',
      statusCode,
      undefined,
      'transient_error',
    );
  }
  return delayMs;
}

function compileHeaderRegex(value: unknown, config: JsonObject, name: string): RegExp | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  const rendered = renderConfiguredValue(value, config);
  if (typeof rendered !== 'string') throw new ConfigurationError(`${name} must resolve to a string`);
  try {
    return new RegExp(rendered, 'u');
  } catch {
    throw new ConfigurationError(`${name} must be a valid regular expression`);
  }
}

function extractedHeaderValue(response: Response, headerName: string, regex: RegExp | undefined): string | undefined {
  const value = response.headers.get(headerName);
  if (value === null) return undefined;
  if (regex === undefined) return value.trim();
  const match = regex.exec(value);
  return match === null ? undefined : (match[1] ?? match[0]);
}

async function readHttpErrorResponseBody(response: Response): Promise<{ body: unknown; jsonBody: unknown }> {
  try {
    const text = await readErrorResponseBody(response.clone());
    if (text.length === 0) return { body: undefined, jsonBody: {} };
    try {
      const jsonBody = JSON.parse(text) as unknown;
      return { body: jsonBody, jsonBody };
    } catch {
      return { body: text, jsonBody: {} };
    }
  } catch {
    return { body: undefined, jsonBody: {} };
  }
}

function httpErrorMessage(body: unknown): string {
  if (typeof body === 'string') return body;
  if (Array.isArray(body)) {
    for (const item of body) {
      const message = httpErrorMessage(item);
      if (message.length > 0) return message;
    }
  }
  if (isObject(body)) {
    for (const key of ['message', 'error_description', 'detail', 'error', 'errors', 'description']) {
      if (!Object.hasOwn(body, key)) continue;
      const message = httpErrorMessage(body[key]);
      if (message.length > 0) return message;
    }
    return JSON.stringify(body);
  }
  return body === undefined || body === null ? '' : String(body);
}

function defaultHttpErrorMessage(response: Response): string {
  return `HTTP request returned ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`;
}

function safeResponseUrl(value: string): string {
  try {
    const url = new URL(value);
    url.username = '';
    url.password = '';
    url.search = '';
    url.hash = '';
    return url.toString();
  } catch {
    return '';
  }
}

function paginationValue(
  type: string,
  context: HttpRequestContext,
  pageSize: number,
  startPage: number,
  includeZeroOffset: boolean,
): string | number | undefined {
  if (type === 'PageIncrement') {
    if (context.pageNumber === 0 && context.nextPageToken === undefined && !includeZeroOffset) return undefined;
    return typeof context.nextPageToken?.page === 'number'
      ? context.nextPageToken.page
      : startPage + context.pageNumber;
  }
  if (type === 'OffsetIncrement') {
    if (context.pageNumber === 0 && context.nextPageToken === undefined && !includeZeroOffset) return undefined;
    return typeof context.nextPageToken?.offset === 'number'
      ? context.nextPageToken.offset
      : context.pageNumber * pageSize;
  }
  const value = context.nextPageToken?.cursor;
  return typeof value === 'string' || typeof value === 'number' ? value : undefined;
}

function compileRequestOption(value: unknown, name: string, allowRequestPath = false): {
  type: string;
  fieldName?: string;
  fieldPath?: unknown;
  injectInto?: string;
} {
  const option = asObject(value, name);
  const type = typeof option.type === 'string' ? option.type : 'RequestOption';
  if (type !== 'RequestOption' && !(allowRequestPath && type === 'RequestPath')) {
    throw new ConfigurationError(`${name} must use RequestOption${allowRequestPath ? ' or RequestPath' : ''}`);
  }
  const fieldName = optionalString(option.field_name, `${name}.field_name`);
  if (type === 'RequestOption' && fieldName === undefined && option.field_path === undefined) {
    throw new ConfigurationError(`${name} requires field_name or field_path`);
  }
  const injectInto = optionalString(option.inject_into, `${name}.inject_into`);
  return {
    type,
    ...(fieldName === undefined ? {} : { fieldName }),
    ...(option.field_path === undefined ? {} : { fieldPath: option.field_path }),
    ...(injectInto === undefined ? {} : { injectInto }),
  };
}

function encodeFormBody(value: unknown, name: string): URLSearchParams {
  if (typeof value === 'string') return new URLSearchParams(value);
  const entries = requestParameterRecord(value, name);
  const body = new URLSearchParams();
  for (const [key, entry] of Object.entries(entries)) {
    if (Array.isArray(entry)) {
      for (const item of entry) body.append(key, String(item));
    } else {
      body.set(key, String(entry));
    }
  }
  return body;
}

function compileAuthenticator(
  value: unknown,
  context: ManifestAuthenticatorCompileContext,
): ManifestAuthenticator | undefined {
  if (value === undefined || value === null) return undefined;
  const auth = asObject(value, 'authenticator');
  const type = requiredString(auth, 'type', 'authenticator');
  if (type === 'NoAuth') return undefined;
  if (type === 'SelectiveAuthenticator') {
    const selection = resolveSelectiveAuthenticator(
      auth,
      context.configuration,
      context.root,
      context.streamName,
    );
    return compileAuthenticator(selection.definition, context);
  }
  if (type === 'BearerAuthenticator') {
    return new ManifestValueAuthenticator((headers, config) => {
      const token = auth.api_token ?? auth.access_token_value;
      const prefix = optionalString(auth.token_prefix, 'token_prefix') ?? 'Bearer';
      headers.set('authorization', prefix.length === 0
        ? renderedCredential(token, config, 'api_token')
        : `${prefix} ${renderedCredential(token, config, 'api_token')}`);
    });
  }
  if (type === 'BasicHttpAuthenticator') {
    return new ManifestValueAuthenticator((headers, config) => {
      const username = renderedCredential(auth.username, config, 'username');
      const password = auth.password === undefined ? '' : renderedCredential(auth.password, config, 'password');
      headers.set('authorization', `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`);
    });
  }
  if (type === 'ApiKeyAuthenticator') {
    const inject = auth.inject_into === undefined
      ? { type: 'RequestOption', inject_into: 'header', field_name: auth.header }
      : asObject(auth.inject_into, 'ApiKeyAuthenticator inject_into');
    if (auth.inject_into !== undefined && auth.header !== undefined) {
      throw new ConfigurationError('ApiKeyAuthenticator cannot define both header and inject_into');
    }
    const fieldName = requiredString(inject, 'field_name', 'ApiKeyAuthenticator inject_into');
    const injectInto = requiredString(inject, 'inject_into', 'ApiKeyAuthenticator inject_into');
    if (injectInto === 'header') {
      return new ManifestValueAuthenticator((headers, config) => {
        headers.set(fieldName, renderedCredential(auth.api_token, config, 'api_token'));
      });
    }
    if (injectInto === 'request_parameter') {
      return new ManifestValueAuthenticator(undefined, (config) => ({
        [fieldName]: renderedCredential(auth.api_token, config, 'api_token'),
      }));
    }
    throw new ConfigurationError(`Unsupported API key injection target ${injectInto}`);
  }
  if (type === 'OAuthAuthenticator') return compileOAuthAuthenticator(auth, context);
  if (type === 'JwtAuthenticator') {
    return new ManifestJwtAuthenticator(auth, compileJwtRequestOption(auth));
  }
  if (type === 'SessionTokenAuthenticator') {
    return compileSessionTokenAuthenticator(auth, context);
  }
  if (type === 'LegacySessionTokenAuthenticator') {
    return compileLegacySessionTokenAuthenticator(auth, context);
  }
  if (type === 'RateLimitedMultipleTokenAuthenticator') {
    return compileRateLimitedMultipleTokenAuthenticator(auth, context);
  }
  if (type === 'CustomAuthenticator') {
    const className = requiredString(auth, 'class_name', `${context.streamName} CustomAuthenticator`);
    const CustomAuthenticatorClass = context.customAuthenticatorClasses.get(className);
    if (CustomAuthenticatorClass === undefined) {
      throw new ConfigurationError(`Custom authenticator class ${className} is not loaded`);
    }
    const parameters = customComponentParameters(
      auth,
      context.configuration,
      `${context.streamName} CustomAuthenticator parameters`,
    );
    const authenticator = new CustomAuthenticatorClass({
      parameters,
      configuration: context.configuration,
      client: context.client,
      streamName: context.streamName,
      baseDirectory: context.baseDirectory,
      ...(context.onOAuthTokenUpdated === undefined ? {} : { onOAuthTokenUpdated: context.onOAuthTokenUpdated }),
    });
    if (typeof authenticator.apply !== 'function') {
      throw new ConfigurationError(`Custom authenticator class ${className} must implement apply`);
    }
    return authenticator;
  }
  throw new ConfigurationError(`Unsupported declarative authenticator ${type}`);
}

interface SelectiveAuthenticatorResolution {
  definition: unknown;
  selectedKeys: string[];
}

function resolveSelectiveAuthenticator(
  value: unknown,
  configuration: JsonObject,
  root: ManifestObject,
  streamName: string,
): SelectiveAuthenticatorResolution {
  let definition = resolveReferences(value, root);
  const selectedKeys: string[] = [];
  while (isObject(definition) && definition.type === 'SelectiveAuthenticator') {
    const selectionPath = stringArray(
      definition.authenticator_selection_path,
      `${streamName} authenticator_selection_path`,
    );
    const selectionValue = readPath(configuration, selectionPath);
    if (selectionValue === undefined) {
      throw new ConfigurationError('The path from `authenticator_selection_path` is not found in the config.');
    }
    const selectedKey = selectiveAuthenticatorKey(selectionValue, `${streamName} selected authenticator`);
    const authenticators = asObject(definition.authenticators, `${streamName} authenticators`);
    if (!Object.hasOwn(authenticators, selectedKey)) {
      throw new ConfigurationError(`The authenticator \`${selectedKey}\` is not found.`);
    }
    selectedKeys.push(selectedKey);
    definition = resolveReferences(authenticators[selectedKey], root);
  }
  return { definition, selectedKeys };
}

function selectiveAuthenticatorKey(value: unknown, name: string): string {
  if (value === null) return 'None';
  if (typeof value === 'boolean') return value ? 'True' : 'False';
  return primitiveString(value, name);
}

function compileSessionTokenAuthenticator(
  auth: ManifestObject,
  context: ManifestAuthenticatorCompileContext,
): ManifestAuthenticator {
  const loginRequester = asObject(
    resolveReferences(auth.login_requester, context.root),
    `${context.streamName} SessionTokenAuthenticator login_requester`,
  );
  assertType(loginRequester, 'HttpRequester', `${context.streamName} session login_requester`);
  let responseDecoder: CompiledHttpDecoder['decodeResponse'];
  if (auth.decoder !== undefined && auth.decoder !== null) {
    const decoder = asObject(auth.decoder, `${context.streamName} session token decoder`);
    const decoderType = optionalString(decoder.type, `${context.streamName} session token decoder type`);
    if (decoderType !== 'JsonDecoder' && decoderType !== 'XmlDecoder') {
      throw new ConfigurationError(`${context.streamName} SessionTokenAuthenticator decoder must be JsonDecoder or XmlDecoder`);
    }
    const compiledDecoder = compileHttpDecoder(
      decoder,
      context.configuration,
      context.streamName,
      'session token decoder',
      new Map<string, DeclarativeCustomDecoderConstructor>(),
      context.baseDirectory,
    );
    if (compiledDecoder?.decodeResponse === undefined) {
      throw new ConfigurationError(`${context.streamName} SessionTokenAuthenticator decoder must support buffered responses`);
    }
    responseDecoder = compiledDecoder.decodeResponse;
  }
  const requestAuthentication = asObject(
    auth.request_authentication,
    `${context.streamName} SessionTokenAuthenticator request_authentication`,
  );
  const authType = requiredString(
    requestAuthentication,
    'type',
    `${context.streamName} SessionTokenAuthenticator request_authentication`,
  );
  let requestOption: ManifestAuthRequestOption;
  let tokenTemplate: string | undefined;
  if (authType === 'Bearer') {
    requestOption = { injectInto: 'header', fieldName: 'Authorization' };
  } else if (authType === 'ApiKey') {
    requestOption = compileManifestAuthRequestOption(
      requestAuthentication.inject_into,
      `${context.streamName} SessionTokenAuthenticator request_authentication.inject_into`,
    );
    tokenTemplate = optionalString(
      requestAuthentication.api_token,
      `${context.streamName} SessionTokenAuthenticator request_authentication.api_token`,
    ) ?? '{{ session_token }}';
    if (tokenTemplate.length === 0) tokenTemplate = '{{ session_token }}';
  } else {
    throw new ConfigurationError(`${context.streamName} SessionTokenAuthenticator requires Bearer or ApiKey request_authentication`);
  }
  return new ManifestSessionTokenAuthenticator({
    auth,
    loginRequester,
    sessionTokenPath: stringArray(auth.session_token_path, `${context.streamName} session_token_path`),
    requestOption,
    ...(tokenTemplate === undefined ? {} : { tokenTemplate }),
    ...(responseDecoder === undefined ? {} : { responseDecoder }),
    context,
  });
}

function compileLegacySessionTokenAuthenticator(
  auth: ManifestObject,
  context: ManifestAuthenticatorCompileContext,
): ManifestAuthenticator {
  if (context.requester?.url_base === undefined) {
    throw new ConfigurationError(`${context.streamName} LegacySessionTokenAuthenticator requires requester.url_base`);
  }
  return new ManifestLegacySessionTokenAuthenticator(auth, context);
}

function compileManifestAuthRequestOption(value: unknown, name: string): ManifestAuthRequestOption {
  const option = asObject(value, name);
  const type = optionalString(option.type, `${name}.type`) ?? 'RequestOption';
  if (type !== 'RequestOption') throw new ConfigurationError(`${name} must use RequestOption`);
  const injectInto = requiredString(option, 'inject_into', name);
  if (injectInto !== 'header' && injectInto !== 'request_parameter'
    && injectInto !== 'body_data' && injectInto !== 'body_json') {
    throw new ConfigurationError(`${name}.inject_into must be header, request_parameter, body_data, or body_json`);
  }
  const fieldName = optionalString(option.field_name, `${name}.field_name`);
  const fieldPath = option.field_path === undefined
    ? undefined
    : stringArray(option.field_path, `${name}.field_path`);
  if ((fieldName === undefined) === (fieldPath === undefined)) {
    throw new ConfigurationError(`${name} requires exactly one of field_name or field_path`);
  }
  if (fieldPath !== undefined && fieldPath.length === 0) {
    throw new ConfigurationError(`${name}.field_path must not be empty`);
  }
  if (fieldPath !== undefined && injectInto !== 'body_json') {
    throw new ConfigurationError(`${name}.field_path is only supported for body_json`);
  }
  return {
    injectInto,
    ...(fieldName === undefined ? {} : { fieldName }),
    ...(fieldPath === undefined ? {} : { fieldPath }),
  };
}

interface ManifestSessionTokenOptions {
  auth: ManifestObject;
  loginRequester: ManifestObject;
  sessionTokenPath: string[];
  requestOption: ManifestAuthRequestOption;
  tokenTemplate?: string;
  responseDecoder?: (response: Response) => Promise<unknown>;
  context: ManifestAuthenticatorCompileContext;
}

interface ManifestSessionTokenCache {
  token?: string;
  expiresAt?: number;
  pending?: Promise<string>;
}

class ManifestSessionTokenAuthenticator implements ManifestAuthenticator {
  private readonly tokens = new WeakMap<JsonObject, ManifestSessionTokenCache>();
  private readonly loginRequesters = new WeakMap<JsonObject, CompiledAsyncRequester>();

  constructor(private readonly options: ManifestSessionTokenOptions) {}

  get requestBodyTarget(): 'body_data' | 'body_json' | undefined {
    return this.options.requestOption.injectInto === 'body_data' || this.options.requestOption.injectInto === 'body_json'
      ? this.options.requestOption.injectInto
      : undefined;
  }

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    if (this.options.requestOption.injectInto !== 'header') return;
    headers.set(this.fieldName(configuration), await this.value(configuration));
  }

  async requestParams(configuration: JsonObject): Promise<Record<string, string>> {
    if (this.options.requestOption.injectInto !== 'request_parameter') return {};
    return { [this.fieldName(configuration)]: await this.value(configuration) };
  }

  async requestBodyData(configuration: JsonObject): Promise<Record<string, string>> {
    if (this.options.requestOption.injectInto !== 'body_data') return {};
    return { [this.fieldName(configuration)]: await this.value(configuration) };
  }

  async requestBodyJson(configuration: JsonObject): Promise<ManifestJsonBodyInjection | undefined> {
    if (this.options.requestOption.injectInto !== 'body_json') return undefined;
    const scope = manifestAuthScope(this.options.auth, configuration);
    const fieldPath = this.options.requestOption.fieldPath === undefined
      ? [this.fieldName(configuration)]
      : this.options.requestOption.fieldPath.map((segment, index) => renderedManifestString(
        segment,
        scope,
        `${this.options.context.streamName} session request_option.field_path[${index}]`,
        true,
      )!);
    return { fieldPath, value: await this.value(configuration) };
  }

  private fieldName(configuration: JsonObject): string {
    const value = renderedManifestString(
      this.options.requestOption.fieldName,
      manifestAuthScope(this.options.auth, configuration),
      `${this.options.context.streamName} session request_option.field_name`,
      true,
    );
    return value!;
  }

  private async value(configuration: JsonObject): Promise<string> {
    const token = await this.sessionToken(configuration);
    if (this.options.tokenTemplate === undefined) return `Bearer ${token}`;
    const scope = {
      ...manifestAuthScope(this.options.auth, configuration),
      session_token: token,
    };
    return renderedManifestString(
      this.options.tokenTemplate,
      scope,
      `${this.options.context.streamName} session request_authentication.api_token`,
      true,
    )!;
  }

  private async sessionToken(configuration: JsonObject): Promise<string> {
    const expiryValue = renderedManifestString(
      this.options.auth.expiration_duration,
      manifestAuthScope(this.options.auth, configuration),
      `${this.options.context.streamName} session expiration_duration`,
    );
    if (expiryValue === undefined) return this.fetchSessionToken(configuration);
    const duration = parseIsoDuration(expiryValue, `${this.options.context.streamName} session expiration_duration`);
    let cache = this.tokens.get(configuration);
    if (cache === undefined) {
      cache = {};
      this.tokens.set(configuration, cache);
    }
    if (cache.token !== undefined && cache.expiresAt !== undefined && cache.expiresAt > Date.now()) {
      return cache.token;
    }
    if (cache.pending !== undefined) return cache.pending;
    const pending = this.fetchSessionToken(configuration);
    cache.pending = pending;
    try {
      const token = await pending;
      cache.token = token;
      cache.expiresAt = addIsoDuration(Date.now(), duration, 1);
      return token;
    } finally {
      delete cache.pending;
    }
  }

  private async fetchSessionToken(configuration: JsonObject): Promise<string> {
    let requester = this.loginRequesters.get(configuration);
    if (requester === undefined) {
      const loginAuthenticator = compileAuthenticator(
        resolveReferences(this.options.loginRequester.authenticator, this.options.context.root),
        {
          ...this.options.context,
          configuration,
          requester: this.options.loginRequester,
          streamName: `${this.options.context.streamName} session login`,
        },
      );
      requester = compileAsyncRequester(
        this.options.loginRequester,
        configuration,
        this.options.context.streamName,
        'session login_requester',
        this.options.context.root,
        loginAuthenticator,
        this.options.context.customBackoffStrategyClasses,
        this.options.context.customErrorHandlerClasses,
        this.options.context.customRequesterClasses,
        this.options.context.baseDirectory,
      );
      this.loginRequesters.set(configuration, requester);
    }
    const requestContext: HttpRequestContext = {
      config: configuration,
      streamState: {},
      currentState: {},
      syncMode: 'full_refresh',
      pageNumber: 0,
    };
    const response = this.options.responseDecoder === undefined
      ? await requester.send(this.options.context.client, requestContext, [])
      : await this.options.responseDecoder(
        await requester.sendResponse(this.options.context.client, requestContext, []),
      );
    const tokenValue = extractValuesAtPath(response, this.options.sessionTokenPath)[0];
    if (tokenValue === undefined || tokenValue === null) {
      throw new ConfigurationError(`${this.options.context.streamName} session_token_path did not resolve a token`);
    }
    return primitiveString(tokenValue, `${this.options.context.streamName} session token`);
  }
}

interface LegacySessionTokenCache {
  token: string;
  expiresAt: number;
}

class ManifestLegacySessionTokenAuthenticator implements ManifestAuthenticator {
  private readonly generatedTokens = new WeakMap<JsonObject, LegacySessionTokenCache>();
  private readonly pendingTokens = new WeakMap<JsonObject, Promise<string>>();

  constructor(
    private readonly auth: ManifestObject,
    private readonly context: ManifestAuthenticatorCompileContext,
  ) {}

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    const scope = {
      ...manifestAuthScope(this.context.requester ?? {}, configuration),
      ...manifestAuthScope(this.auth, configuration),
    };
    const header = renderedManifestString(this.auth.header, scope, `${this.context.streamName} session header`, true)!;
    headers.set(header, await this.token(configuration, scope, header));
  }

  private async token(
    configuration: JsonObject,
    scope: Record<string, unknown>,
    header: string,
  ): Promise<string> {
    const apiUrl = requiredRenderedString(
      this.context.requester?.url_base,
      scope,
      `${this.context.streamName} LegacySessionTokenAuthenticator url_base`,
    );
    const base = declarativeHttpUrl(apiUrl.endsWith('/') ? apiUrl : `${apiUrl}/`, undefined, `${this.context.streamName} url_base`);
    const requestUrl = (pathValue: unknown, name: string): URL => declarativeHttpUrl(
      requiredRenderedString(pathValue, scope, name),
      base,
      name,
    );
    const configuredToken = renderedManifestString(
      this.auth.session_token,
      scope,
      `${this.context.streamName} session_token`,
    );
    if (configuredToken !== undefined) {
      try {
        const response = await this.context.client.send(
          requestUrl(this.auth.validate_session_url, `${this.context.streamName} validate_session_url`),
          { method: 'GET', headers: { [header]: configuredToken } },
          { retryable: false },
        );
        await response.body?.cancel().catch(() => undefined);
        return configuredToken;
      } catch (error) {
        if (!(error instanceof HttpRequestError) || error.statusCode !== 401) throw error;
      }
    }

    const username = renderedManifestString(this.auth.username, scope, `${this.context.streamName} username`);
    const password = renderedManifestString(this.auth.password, scope, `${this.context.streamName} password`);
    if (username === undefined || password === undefined) {
      throw new ConfigurationError(`${this.context.streamName} requires a valid session_token or username and password`);
    }
    const cached = this.generatedTokens.get(configuration);
    if (cached !== undefined && cached.expiresAt > Date.now()) return cached.token;

    const pending = this.pendingTokens.get(configuration);
    if (pending !== undefined) return pending;
    const login = (async () => {
      const response = await this.context.client.send(
        requestUrl(this.auth.login_url, `${this.context.streamName} login_url`),
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ username, password }),
        },
        { retryable: false },
      );
      const body = await parseAsyncJsonResponse(response, `${this.context.streamName} session login`);
      const responseKey = renderedManifestString(
        this.auth.session_token_response_key,
        scope,
        `${this.context.streamName} session_token_response_key`,
        true,
      )!;
      const tokenValue = isObject(body) && Object.hasOwn(body, responseKey) ? body[responseKey] : undefined;
      if (tokenValue === undefined || tokenValue === null) {
        throw new ConfigurationError(`${this.context.streamName} session login did not return ${responseKey}`);
      }
      const token = primitiveString(tokenValue, `${this.context.streamName} session token`);
      this.generatedTokens.set(configuration, { token, expiresAt: Date.now() + 86_400_000 });
      return token;
    })();
    this.pendingTokens.set(configuration, login);
    try {
      return await login;
    } finally {
      this.pendingTokens.delete(configuration);
    }
  }
}

interface ManifestAuthRequestOption {
  injectInto: 'header' | 'request_parameter' | 'body_data' | 'body_json';
  fieldName?: string;
  fieldPath?: string[];
}

function compileJwtRequestOption(auth: ManifestObject): ManifestAuthRequestOption {
  if (auth.request_option === undefined || auth.request_option === null) {
    return { injectInto: 'header', fieldName: 'Authorization' };
  }
  return compileManifestAuthRequestOption(auth.request_option, 'JwtAuthenticator request_option');
}

class ManifestJwtAuthenticator implements ManifestAuthenticator {
  constructor(
    private readonly auth: ManifestObject,
    private readonly option: ManifestAuthRequestOption,
  ) {}

  get requestBodyTarget(): 'body_data' | 'body_json' | undefined {
    return this.option.injectInto === 'body_data' || this.option.injectInto === 'body_json'
      ? this.option.injectInto
      : undefined;
  }

  apply(headers: Headers, configuration: JsonObject): void {
    if (this.option.injectInto !== 'header') return;
    const fieldName = this.fieldName(configuration);
    headers.set(fieldName, this.token(configuration));
  }

  requestParams(configuration: JsonObject): Record<string, string> {
    if (this.option.injectInto !== 'request_parameter') return {};
    return { [this.fieldName(configuration)]: this.token(configuration) };
  }

  requestBodyData(configuration: JsonObject): Record<string, string> {
    if (this.option.injectInto !== 'body_data') return {};
    return { [this.fieldName(configuration)]: this.token(configuration) };
  }

  requestBodyJson(configuration: JsonObject): ManifestJsonBodyInjection | undefined {
    if (this.option.injectInto !== 'body_json') return undefined;
    const fieldPath = this.option.fieldPath === undefined
      ? [this.fieldName(configuration)]
      : this.option.fieldPath.map((segment, index) => renderedManifestString(
        segment,
        manifestAuthScope(this.auth, configuration),
        `JwtAuthenticator request_option.field_path[${index}]`,
        true,
      )!);
    return { fieldPath, value: this.token(configuration) };
  }

  private fieldName(configuration: JsonObject): string {
    const value = renderedManifestString(
      this.option.fieldName,
      manifestAuthScope(this.auth, configuration),
      'JwtAuthenticator request_option.field_name',
      true,
    );
    return value!;
  }

  private token(configuration: JsonObject): string {
    const token = createJwtToken(this.auth, configuration);
    const prefix = renderedManifestString(
      this.auth.header_prefix,
      manifestAuthScope(this.auth, configuration),
      'JwtAuthenticator header_prefix',
    );
    return prefix === undefined || prefix.length === 0 ? token : `${prefix} ${token}`;
  }
}

function createJwtToken(auth: ManifestObject, configuration: JsonObject): string {
  const scope = manifestAuthScope(auth, configuration);
  const algorithm = renderedManifestString(auth.algorithm, scope, 'JwtAuthenticator algorithm', true)!;
  const headersModel = auth.jwt_headers === undefined || auth.jwt_headers === null
    ? {}
    : asObject(auth.jwt_headers, 'JwtAuthenticator jwt_headers');
  const payloadModel = auth.jwt_payload === undefined || auth.jwt_payload === null
    ? {}
    : asObject(auth.jwt_payload, 'JwtAuthenticator jwt_payload');
  const jwtHeaders = renderedJwtObject(auth.additional_jwt_headers, scope, 'JwtAuthenticator additional_jwt_headers');
  for (const key of ['kid', 'alg', 'typ', 'cty']) {
    if (Object.hasOwn(jwtHeaders, key)) {
      throw new ConfigurationError(`JwtAuthenticator additional_jwt_headers cannot set reserved header ${key}`);
    }
  }
  const kid = renderedManifestString(headersModel.kid, scope, 'JwtAuthenticator jwt_headers.kid');
  const typ = renderedManifestString(
    Object.hasOwn(headersModel, 'typ') ? headersModel.typ : 'JWT',
    scope,
    'JwtAuthenticator jwt_headers.typ',
  );
  const cty = renderedManifestString(headersModel.cty, scope, 'JwtAuthenticator jwt_headers.cty');
  if (kid !== undefined) jwtHeaders.kid = kid;
  if (typ !== undefined) jwtHeaders.typ = typ;
  if (cty !== undefined) jwtHeaders.cty = cty;
  jwtHeaders.alg = algorithm;

  const payload = renderedJwtObject(auth.additional_jwt_payload, scope, 'JwtAuthenticator additional_jwt_payload');
  for (const key of ['iss', 'sub', 'aud', 'iat', 'exp', 'nbf']) {
    if (Object.hasOwn(payload, key)) {
      throw new ConfigurationError(`JwtAuthenticator additional_jwt_payload cannot set reserved claim ${key}`);
    }
  }
  for (const claim of ['iss', 'sub', 'aud'] as const) {
    const value = renderedManifestString(payloadModel[claim], scope, `JwtAuthenticator jwt_payload.${claim}`);
    if (value !== undefined) payload[claim] = value;
  }

  const now = Math.floor(Date.now() / 1_000);
  const tokenDuration = renderedJwtInteger(auth.token_duration, scope, 1_200, 'JwtAuthenticator token_duration', true);
  const backdateSeconds = renderedJwtInteger(auth.iat_backdate_seconds, scope, 0, 'JwtAuthenticator iat_backdate_seconds')!;
  if (backdateSeconds < 0) {
    throw new ConfigurationError('JwtAuthenticator iat_backdate_seconds must be a non-negative integer');
  }
  payload.iat = now - backdateSeconds;
  payload.exp = tokenDuration === null ? now : now + tokenDuration;
  payload.nbf = now - backdateSeconds;

  const encodedHeader = Buffer.from(JSON.stringify(jwtHeaders)).toString('base64url');
  const encodedPayload = Buffer.from(JSON.stringify(payload)).toString('base64url');
  const signingInput = `${encodedHeader}.${encodedPayload}`;
  const secretKey = renderedManifestString(auth.secret_key, scope, 'JwtAuthenticator secret_key', true)!;
  const passphrase = renderedManifestString(auth.passphrase, scope, 'JwtAuthenticator passphrase');
  const base64EncodeSecretKey = renderedJwtBoolean(
    auth.base64_encode_secret_key,
    scope,
    false,
    'JwtAuthenticator base64_encode_secret_key',
  );
  const signature = signJwtManifestData(signingInput, algorithm, secretKey, passphrase, base64EncodeSecretKey);
  return `${signingInput}.${signature.toString('base64url')}`;
}

function manifestAuthScope(auth: ManifestObject, configuration: JsonObject): Record<string, unknown> {
  const rawParameters = auth.$parameters ?? auth.parameters;
  const parameters = rawParameters === undefined || rawParameters === null
    ? {}
    : asObject(rawParameters, 'Authenticator $parameters');
  return { ...parameters, config: configuration };
}

function renderedJwtObject(value: unknown, scope: Record<string, unknown>, name: string): ManifestObject {
  if (value === undefined || value === null) return {};
  const object = asObject(value, name);
  return Object.fromEntries(Object.entries(object).map(([key, entry]) => {
    const renderedKey = renderedManifestString(key, scope, `${name} key`, true)!;
    const renderedValue = renderValue(entry, scope);
    return [renderedKey, asJsonValue(renderedValue, `${name}.${renderedKey}`)];
  }));
}

function renderedManifestString(
  value: unknown,
  scope: Record<string, unknown>,
  name: string,
  required = false,
): string | undefined {
  if (value === undefined || value === null) {
    if (required) throw new ConfigurationError(`${name} is required`);
    return undefined;
  }
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a string`);
  const exact = /^\s*\{\{\s*(.*?)\s*\}\}\s*$/su.exec(value);
  const rendered = exact?.[1] === undefined
    ? renderValue(value, scope)
    : evaluateExpression(exact[1], scope);
  if (rendered === null || rendered === undefined || rendered === '' || rendered === 'None') {
    if (required) throw new ConfigurationError(`${name} must not be empty`);
    return undefined;
  }
  if (typeof rendered === 'string') return rendered;
  return primitiveString(rendered, name);
}

function renderedJwtInteger(
  value: unknown,
  scope: Record<string, unknown>,
  fallback: number,
  name: string,
  nullable = false,
): number | null {
  if (value === undefined) return fallback;
  if (value === null) return nullable ? null : fallback;
  const rendered = renderValue(value, scope);
  const number = typeof rendered === 'number'
    ? rendered
    : typeof rendered === 'string' && rendered.trim().length > 0
      ? Number(rendered)
      : Number.NaN;
  if (!Number.isSafeInteger(number)) throw new ConfigurationError(`${name} must resolve to an integer`);
  return number;
}

function renderedJwtBoolean(
  value: unknown,
  scope: Record<string, unknown>,
  fallback: boolean,
  name: string,
): boolean {
  if (value === undefined || value === null) return fallback;
  const rendered = renderValue(value, scope);
  if (typeof rendered === 'boolean') return rendered;
  if (typeof rendered === 'string') {
    if (rendered.toLowerCase() === 'true') return true;
    if (rendered.toLowerCase() === 'false') return false;
  }
  throw new ConfigurationError(`${name} must resolve to a boolean`);
}

function signJwtManifestData(
  signingInput: string,
  algorithm: string,
  secretKey: string,
  passphrase: string | undefined,
  base64EncodeSecretKey: boolean,
): Buffer {
  const hashes: Record<string, string> = {
    HS256: 'sha256', HS384: 'sha384', HS512: 'sha512',
    ES256: 'sha256', ES256K: 'sha256', ES384: 'sha384', ES512: 'sha512',
    RS256: 'sha256', RS384: 'sha384', RS512: 'sha512',
    PS256: 'sha256', PS384: 'sha384', PS512: 'sha512',
  };
  const hash = hashes[algorithm];
  if (hash === undefined && algorithm !== 'EdDSA') {
    throw new ConfigurationError(`Unsupported JwtAuthenticator algorithm ${algorithm}`);
  }
  const signingBytes = Buffer.from(signingInput, 'utf8');
  const resolvedSecret = passphrase === undefined && base64EncodeSecretKey
    ? Buffer.from(secretKey, 'utf8').toString('base64')
    : secretKey;
  const keyHint = algorithm.startsWith('HS')
    ? 'Check that the secret is set and complete.'
    : 'Check that the complete private key and, when encrypted, its passphrase are set.';
  const keyError = (): ConfigurationError => new ConfigurationError(
    `The key used to sign the JWT could not be used with ${algorithm}. ${keyHint}`,
  );

  if (algorithm.startsWith('HS')) {
    if (passphrase !== undefined) throw keyError();
    return createHmac(hash!, Buffer.from(resolvedSecret, 'utf8')).update(signingBytes).digest();
  }

  let privateKey;
  try {
    privateKey = passphrase === undefined
      ? createPrivateKey(resolvedSecret)
      : createPrivateKey({ key: resolvedSecret, passphrase });
  } catch {
    throw keyError();
  }
  if (privateKey.type !== 'private') throw keyError();
  const keyType = privateKey.asymmetricKeyType;
  try {
    if (algorithm.startsWith('RS')) {
      if (keyType !== 'rsa') throw keyError();
      return signJwtData(hash!, signingBytes, privateKey);
    }
    if (algorithm.startsWith('PS')) {
      if (keyType !== 'rsa' && keyType !== 'rsa-pss') throw keyError();
      const saltLengths: Record<string, number> = { PS256: 32, PS384: 48, PS512: 64 };
      return signJwtData(hash!, signingBytes, {
        key: privateKey,
        padding: cryptoConstants.RSA_PKCS1_PSS_PADDING,
        saltLength: saltLengths[algorithm]!,
      });
    }
    if (algorithm.startsWith('ES')) {
      const expectedCurves: Record<string, string[]> = {
        ES256: ['prime256v1', 'secp256r1'],
        ES256K: ['secp256k1'],
        ES384: ['secp384r1'],
        ES512: ['secp521r1'],
      };
      if (keyType !== 'ec' || !expectedCurves[algorithm]?.includes(privateKey.asymmetricKeyDetails?.namedCurve ?? '')) {
        throw keyError();
      }
      return signJwtData(hash!, signingBytes, { key: privateKey, dsaEncoding: 'ieee-p1363' });
    }
    if (algorithm === 'EdDSA') {
      if (keyType !== 'ed25519' && keyType !== 'ed448') throw keyError();
      return signJwtData(null, signingBytes, privateKey);
    }
  } catch (error) {
    if (error instanceof ConfigurationError) throw error;
    throw keyError();
  }
  throw new ConfigurationError(`Unsupported JwtAuthenticator algorithm ${algorithm}`);
}

class ManifestValueAuthenticator implements ManifestAuthenticator {
  constructor(
    private readonly applyValue?: (headers: Headers, configuration: JsonObject) => void,
    private readonly requestParamsValue?: (configuration: JsonObject) => Record<string, string | number | boolean>,
  ) {}
  apply(headers: Headers, configuration: JsonObject): void {
    this.applyValue?.(headers, configuration);
  }
  requestParams(configuration: JsonObject): Record<string, string | number | boolean> {
    return this.requestParamsValue?.(configuration) ?? {};
  }
}

interface ManifestRateLimitedAuthenticatorOptions {
  client: HttpClient;
  tokens: string[];
  quotas: ManifestTokenQuota[];
  quotaStatusUrl: URL;
  quotaMethod: string;
  quotaHeaders: Record<string, string>;
  unavailableStatusCodes: Set<number>;
  authMethod: string;
  header: string;
  maxWaitMs: number;
  budgetReserveFraction: number;
  budgetMinReserve: number;
}

class ManifestRateLimitedAuthenticator implements ManifestAuthenticator {
  private readonly states = new Map<string, Map<string, ManifestQuotaState>>();
  private activeTokenIndex = 0;
  private initialization: Promise<void> | undefined;
  private refresh: Promise<void> | undefined;

  constructor(private readonly options: ManifestRateLimitedAuthenticatorOptions) {}

  apply(_headers: Headers, _configuration: JsonObject): void {}

  async prepareAttempt(
    input: string | URL,
    init: RequestInit,
    _configuration: JsonObject,
    context: HttpRequestContext,
  ): Promise<RequestInit> {
    await this.ensureInitialized(context.signal);
    const headers = new Headers(init.headers);
    const url = input instanceof URL ? input : new URL(input);
    const quota = this.matchQuota(url, init.method ?? 'GET', headers);
    const token = await this.acquireCall(quota, context.signal);
    headers.set(this.options.header, this.tokenHeader(token));
    return { ...init, headers };
  }

  observeResponse(
    input: string | URL,
    init: RequestInit,
    response: Response,
    _context: HttpRequestContext,
  ): void {
    const url = input instanceof URL ? input : new URL(input);
    const headers = new Headers(init.headers);
    const quota = this.matchQuota(url, init.method ?? 'GET', headers);
    if (quota.remainingHeader === undefined && quota.resetHeader === undefined
      && quota.limitHeader === undefined && quota.exhaustionStatusCodes.size === 0) return;
    const token = this.tokenFromHeaders(headers);
    if (token === undefined) return;
    const state = this.states.get(token)?.get(quota.name);
    if (state === undefined || !state.tracked) return;

    let remaining = quota.remainingHeader === undefined
      ? undefined
      : quotaHeaderInteger(response.headers.get(quota.remainingHeader));
    if (remaining === undefined && quota.exhaustionStatusCodes.has(response.status)) remaining = 0;
    const resetAt = quota.resetHeader === undefined
      ? undefined
      : quotaHeaderDatetime(response.headers.get(quota.resetHeader));
    const limit = quota.limitHeader === undefined
      ? undefined
      : quotaHeaderInteger(response.headers.get(quota.limitHeader));
    if (remaining === undefined && resetAt === undefined && limit === undefined) return;

    if (limit !== undefined && limit > 0 && (resetAt === undefined || resetAt >= state.resetAt)) {
      state.limit = limit;
    }
    if (resetAt !== undefined && resetAt > state.resetAt) {
      state.resetAt = resetAt;
      state.remaining = remaining ?? state.limit;
    } else if (remaining !== undefined && (
      remaining <= 0 && quota.exhaustionStatusCodes.has(response.status)
      || resetAt === undefined
      || resetAt >= state.resetAt - 60_000
    )) {
      state.remaining = Math.min(state.remaining, remaining);
    }
  }

  retryWithoutBackoff(
    input: string | URL,
    init: RequestInit,
    response: Response,
    _context: HttpRequestContext,
  ): boolean {
    const url = input instanceof URL ? input : new URL(input);
    const headers = new Headers(init.headers);
    const quota = this.matchQuota(url, init.method ?? 'GET', headers);
    if (response.status !== 429 && !quota.exhaustionStatusCodes.has(response.status)) return false;
    const token = this.tokenFromHeaders(headers);
    if (token === undefined) return false;
    const senderState = this.states.get(token)?.get(quota.name);
    if (senderState === undefined || !senderState.tracked || senderState.remaining > 0) return false;
    return this.options.tokens.some((otherToken) => (
      otherToken !== token
      && (this.states.get(otherToken)?.get(quota.name)?.remaining ?? 0) > 0
    ));
  }

  private tokenHeader(token: string): string {
    return `${this.options.authMethod} ${token}`.trim();
  }

  private tokenFromHeaders(headers: Headers): string | undefined {
    const value = headers.get(this.options.header);
    if (value === null) return undefined;
    if (this.options.authMethod.length === 0) return this.options.tokens.includes(value.trim()) ? value.trim() : undefined;
    const prefix = `${this.options.authMethod} `;
    if (!value.startsWith(prefix)) return undefined;
    const token = value.slice(prefix.length).trim();
    return this.options.tokens.includes(token) ? token : undefined;
  }

  private matchQuota(url: URL, method: string, headers: Headers): ManifestTokenQuota {
    let defaultQuota: ManifestTokenQuota | undefined;
    const normalizedMethod = method.toUpperCase();
    const normalizedPath = url.pathname.replace(/\/+$/u, '');
    for (const quota of this.options.quotas) {
      if (quota.matchers.length === 0) {
        defaultQuota ??= quota;
        continue;
      }
      if (quota.matchers.some((matcher) => {
        if (matcher.method !== undefined && matcher.method !== normalizedMethod) return false;
        if (matcher.urlOrigin !== undefined && matcher.urlOrigin !== url.origin) return false;
        if (matcher.urlPathPattern !== undefined && !matcher.urlPathPattern.test(normalizedPath)) return false;
        for (const [key, value] of Object.entries(matcher.params)) {
          const candidates = url.searchParams.getAll(key);
          if (candidates.at(-1) !== value) return false;
        }
        for (const [key, value] of Object.entries(matcher.headers)) {
          if (headers.get(key) !== value) return false;
        }
        return true;
      })) return quota;
    }
    return defaultQuota ?? this.options.quotas[0]!;
  }

  private async ensureInitialized(signal?: AbortSignal): Promise<void> {
    if (this.initialization === undefined) {
      this.initialization = this.seedAllTokens(signal).catch((error: unknown) => {
        this.initialization = undefined;
        throw error;
      });
    }
    await this.initialization;
  }

  private async seedAllTokens(signal?: AbortSignal): Promise<void> {
    const states = new Map<string, Map<string, ManifestQuotaState>>();
    const uniqueTokens = [...new Set(this.options.tokens)];
    const fetchedStates = await Promise.all(uniqueTokens.map(async (token) => (
      [token, await this.fetchTokenStates(token, signal)] as const
    )));
    for (const [token, tokenStates] of fetchedStates) states.set(token, tokenStates);
    this.states.clear();
    for (const [token, tokenStates] of states) this.states.set(token, tokenStates);
  }

  private async fetchTokenStates(token: string, signal?: AbortSignal): Promise<Map<string, ManifestQuotaState>> {
    const headers = new Headers(this.options.quotaHeaders);
    headers.set(this.options.header, this.tokenHeader(token));
    const result = await this.options.client.sendWithResult(this.options.quotaStatusUrl, {
      method: this.options.quotaMethod,
      headers,
      ...(signal === undefined ? {} : { signal }),
    }, {
      retryable: false,
      errorHandler: {
        maxRetries: 0,
        maxTimeMs: 0,
        resolve: ({ response }) => ({
          action: response !== undefined && this.options.unavailableStatusCodes.has(response.status)
            ? 'IGNORE'
            : 'SUCCESS',
        }),
      },
    });
    if (result.ignored) return this.untrackedStates();
    if (!result.response.ok) {
      throw new HttpRequestError(
        `Quota status request returned HTTP ${result.response.status}`,
        result.response.status,
      );
    }
    let body: unknown;
    try {
      body = await result.response.json() as unknown;
    } catch (error) {
      throw new ConfigurationError('Quota status response must contain valid JSON', { cause: error });
    }
    if (!isObject(body)) throw new ConfigurationError('Quota status response must contain a JSON object');
    const states = new Map<string, ManifestQuotaState>();
    for (const quota of this.options.quotas) {
      const remaining = quotaIntegerAtPath(body, quota.remainingPath, quota.name, 'remaining');
      const resetAt = quotaDatetimeAtPath(body, quota.resetPath, quota.name, 'reset');
      const limit = quota.limitPath === undefined
        ? remaining
        : quotaIntegerAtPath(body, quota.limitPath, quota.name, 'limit');
      states.set(quota.name, { remaining, resetAt, limit, tracked: true });
    }
    return states;
  }

  private untrackedStates(): Map<string, ManifestQuotaState> {
    const resetAt = Date.now();
    return new Map(this.options.quotas.map((quota) => [
      quota.name,
      { remaining: 0, resetAt, limit: 0, tracked: false },
    ]));
  }

  private async acquireCall(quota: ManifestTokenQuota, signal?: AbortSignal): Promise<string> {
    let exhaustionDeadline: number | undefined;
    while (true) {
      const token = this.options.tokens[this.activeTokenIndex]!;
      const state = this.states.get(token)?.get(quota.name);
      if (state === undefined) throw new ConfigurationError(`Quota state for ${quota.name} was not initialized`);
      if (!state.tracked) {
        this.activeTokenIndex = (this.activeTokenIndex + 1) % this.options.tokens.length;
        return token;
      }
      if (state.remaining > 0) {
        state.remaining -= 1;
        const budgetDelay = this.computeBudgetDelay(quota);
        if (budgetDelay !== undefined && budgetDelay >= 100) await waitForAsyncJob(signal, budgetDelay);
        return token;
      }

      const quotaStates = this.options.tokens.map((candidate) => this.states.get(candidate)?.get(quota.name));
      const allTrackedAndExhausted = quotaStates.every((candidate) => (
        candidate !== undefined && candidate.tracked && candidate.remaining <= 0
      ));
      if (!allTrackedAndExhausted) {
        this.activeTokenIndex = (this.activeTokenIndex + 1) % this.options.tokens.length;
        continue;
      }

      const now = performance.now();
      exhaustionDeadline ??= now + this.options.maxWaitMs;
      const remainingBudget = exhaustionDeadline - now;
      const nextResetAt = Math.min(...quotaStates.map((candidate) => candidate!.resetAt));
      const untilReset = nextResetAt - Date.now();
      if (remainingBudget <= 0 || untilReset >= remainingBudget) {
        throw new HttpRequestError(`Rate limits for all tokens (quota: ${quota.name}) were reached and the next reset exceeds max_wait_time`);
      }
      await waitForAsyncJob(signal, Math.min(Math.max(untilReset, 5_000), remainingBudget));
      await this.refreshAfterExhaustion(quota, signal);
    }
  }

  private computeBudgetDelay(quota: ManifestTokenQuota): number | undefined {
    const states = this.options.tokens.map((token) => this.states.get(token)?.get(quota.name));
    if (states.some((state) => state === undefined || !state.tracked)) return undefined;
    const trackedStates = states as ManifestQuotaState[];
    if (!trackedStates.every((state) => (
      state.remaining <= Math.max(this.options.budgetMinReserve, state.limit * this.options.budgetReserveFraction)
    ))) return undefined;
    const activeState = this.states.get(this.options.tokens[this.activeTokenIndex]!)?.get(quota.name);
    if (activeState === undefined) return undefined;
    const secondsToReset = Math.max((activeState.resetAt - Date.now()) / 1_000, 0);
    const totalRemaining = trackedStates.reduce((total, state) => total + Math.max(state.remaining, 0), 0);
    if (totalRemaining <= 0 || secondsToReset <= 0) return undefined;
    return Math.min(secondsToReset / totalRemaining, 10) * 1_000;
  }

  private async refreshAfterExhaustion(quota: ManifestTokenQuota, signal?: AbortSignal): Promise<void> {
    const stillExhausted = this.options.tokens.every((token) => {
      const state = this.states.get(token)?.get(quota.name);
      return state !== undefined && state.tracked && state.remaining <= 0;
    });
    if (!stillExhausted) return;
    if (this.refresh === undefined) {
      this.refresh = this.seedAllTokens(signal).finally(() => { this.refresh = undefined; });
    }
    await this.refresh;
  }
}

interface ManifestQuotaMatcher {
  method?: string;
  urlOrigin?: string;
  urlPathPattern?: RegExp;
  params: Record<string, string>;
  headers: Record<string, string>;
}

interface ManifestTokenQuota {
  name: string;
  remainingPath: string[];
  resetPath: string[];
  limitPath?: string[];
  matchers: ManifestQuotaMatcher[];
  remainingHeader?: string;
  resetHeader?: string;
  limitHeader?: string;
  exhaustionStatusCodes: Set<number>;
}

interface ManifestQuotaState {
  remaining: number;
  resetAt: number;
  limit: number;
  tracked: boolean;
}

function compileRateLimitedMultipleTokenAuthenticator(
  auth: ManifestObject,
  context: ManifestAuthenticatorCompileContext,
): ManifestAuthenticator {
  const config = context.configuration;
  const tokensValue = renderValue(auth.tokens, { config });
  const delimiter = optionalRenderedString(auth.token_delimiter, config, 'token_delimiter') ?? ',';
  if (delimiter.length === 0) throw new ConfigurationError('token_delimiter must not be empty');
  const tokens = (typeof tokensValue === 'string'
    ? tokensValue.split(delimiter)
    : Array.isArray(tokensValue)
      ? tokensValue.map((token) => quotaString(token, 'tokens'))
      : (() => { throw new ConfigurationError('RateLimitedMultipleTokenAuthenticator tokens must be a string or array'); })())
    .map((token) => token.trim())
    .filter((token) => token.length > 0);
  if (tokens.length === 0) throw new ConfigurationError('RateLimitedMultipleTokenAuthenticator requires at least one token');

  const quotaSource = asObject(
    resolveReferences(auth.quota_status_source, context.root),
    `${context.streamName} quota_status_source`,
  );
  assertType(quotaSource, 'QuotaStatusSource', `${context.streamName} quota_status_source`);
  const quotaStatusUrl = declarativeHttpUrl(
    requiredRenderedString(quotaSource.url, { config }, `${context.streamName} quota_status_source.url`),
    undefined,
    `${context.streamName} quota_status_source.url`,
  );
  const quotaMethod = (optionalRenderedString(
    quotaSource.http_method,
    config,
    `${context.streamName} quota_status_source.http_method`,
  ) ?? 'GET').toUpperCase();
  if (quotaMethod !== 'GET' && quotaMethod !== 'POST') {
    throw new ConfigurationError(`${context.streamName} quota_status_source.http_method must be GET or POST`);
  }
  const quotaHeaders = quotaSource.request_headers === undefined
    ? {}
    : stringRecord(renderValue(quotaSource.request_headers, { config }), `${context.streamName} quota_status_source.request_headers`);
  const unavailableStatusCodes = new Set(integerArray(
    renderValue(quotaSource.unavailable_status_codes ?? [], { config }),
    `${context.streamName} quota_status_source.unavailable_status_codes`,
  ));

  if (!Array.isArray(auth.quotas) || auth.quotas.length === 0) {
    throw new ConfigurationError(`${context.streamName} RateLimitedMultipleTokenAuthenticator requires at least one quota pool`);
  }
  const quotaNames = new Set<string>();
  const quotas = auth.quotas.map((rawQuota, index): ManifestTokenQuota => {
    const quota = asObject(rawQuota, `${context.streamName} quotas[${index}]`);
    assertType(quota, 'TokenQuota', `${context.streamName} quotas[${index}]`);
    const name = requiredString(quota, 'name', `${context.streamName} quotas[${index}]`);
    if (quotaNames.has(name)) throw new ConfigurationError(`${context.streamName} quota pool name ${name} is duplicated`);
    quotaNames.add(name);
    const matcherDefinitions = quota.matchers === undefined || quota.matchers === null
      ? []
      : Array.isArray(quota.matchers)
        ? quota.matchers
        : (() => { throw new ConfigurationError(`${context.streamName} quota ${name} matchers must be an array`); })();
    const exhaustionCodes = quota.exhaustion_status_codes === undefined || quota.exhaustion_status_codes === null
      ? []
      : integerArray(renderValue(quota.exhaustion_status_codes, { config }), `${context.streamName} quota ${name} exhaustion_status_codes`);
    return {
      name,
      remainingPath: stringArray(renderValue(quota.remaining_path, { config }), `${context.streamName} quota ${name} remaining_path`),
      resetPath: stringArray(renderValue(quota.reset_path, { config }), `${context.streamName} quota ${name} reset_path`),
      ...(quota.limit_path === undefined || quota.limit_path === null
        ? {}
        : { limitPath: stringArray(renderValue(quota.limit_path, { config }), `${context.streamName} quota ${name} limit_path`) }),
      matchers: matcherDefinitions.map((matcher, matcherIndex) => compileQuotaMatcher(
        matcher,
        config,
        `${context.streamName} quota ${name} matchers[${matcherIndex}]`,
      )),
      ...(quota.remaining_header === undefined ? {} : { remainingHeader: requiredRenderedString(quota.remaining_header, { config }, `${context.streamName} quota ${name} remaining_header`) }),
      ...(quota.reset_header === undefined ? {} : { resetHeader: requiredRenderedString(quota.reset_header, { config }, `${context.streamName} quota ${name} reset_header`) }),
      ...(quota.limit_header === undefined ? {} : { limitHeader: requiredRenderedString(quota.limit_header, { config }, `${context.streamName} quota ${name} limit_header`) }),
      exhaustionStatusCodes: new Set(exhaustionCodes),
    };
  });
  for (const quota of quotas) {
    if (quota.remainingPath.length === 0 || quota.resetPath.length === 0) {
      throw new ConfigurationError(`${context.streamName} quota ${quota.name} remaining_path and reset_path must not be empty`);
    }
  }

  const authMethod = optionalRenderedString(auth.auth_method, config, `${context.streamName} auth_method`) ?? 'Bearer';
  const header = optionalRenderedString(auth.header, config, `${context.streamName} header`) ?? 'Authorization';
  if (header.trim().length === 0) throw new ConfigurationError(`${context.streamName} rate-limited auth header must not be empty`);
  const maxWaitTime = optionalRenderedString(auth.max_wait_time, config, `${context.streamName} max_wait_time`) ?? 'PT2H';
  const maxWaitDuration = parseIsoDuration(maxWaitTime, `${context.streamName} max_wait_time`);
  if (maxWaitDuration.years !== 0 || maxWaitDuration.months !== 0) {
    throw new ConfigurationError(`${context.streamName} max_wait_time must use a fixed-length ISO 8601 duration`);
  }
  const maxWaitMs = maxWaitDuration.days * 86_400_000
    + maxWaitDuration.hours * 3_600_000
    + maxWaitDuration.minutes * 60_000
    + maxWaitDuration.seconds * 1_000
    + maxWaitDuration.milliseconds;
  const budgetFractionValue = renderValue(auth.budget_reserve_fraction ?? 0.1, { config });
  const budgetReserveFraction = Number(budgetFractionValue);
  if (!Number.isFinite(budgetReserveFraction) || budgetReserveFraction < 0) {
    throw new ConfigurationError(`${context.streamName} budget_reserve_fraction must be a non-negative number`);
  }
  const budgetMinReserveValue = Number(renderValue(auth.budget_min_reserve ?? 50, { config }));
  const budgetMinReserve = nonNegativeInteger(
    Number.isFinite(budgetMinReserveValue) ? budgetMinReserveValue : Number.NaN,
    50,
    `${context.streamName} budget_min_reserve`,
  );

  return new ManifestRateLimitedAuthenticator({
    client: context.client,
    tokens,
    quotas,
    quotaStatusUrl,
    quotaMethod,
    quotaHeaders,
    unavailableStatusCodes,
    authMethod,
    header,
    maxWaitMs,
    budgetReserveFraction,
    budgetMinReserve,
  });
}

function compileQuotaMatcher(value: unknown, config: JsonObject, name: string): ManifestQuotaMatcher {
  const matcher = asObject(value, name);
  const method = optionalRenderedString(matcher.method, config, `${name}.method`);
  const rawUrlBase = optionalRenderedString(matcher.url_base, config, `${name}.url_base`);
  let urlOrigin: string | undefined;
  if (rawUrlBase !== undefined) {
    urlOrigin = declarativeHttpUrl(rawUrlBase, undefined, `${name}.url_base`).origin;
  }
  const rawPathPattern = optionalRenderedString(matcher.url_path_pattern, config, `${name}.url_path_pattern`);
  let urlPathPattern: RegExp | undefined;
  if (rawPathPattern !== undefined) {
    try {
      urlPathPattern = new RegExp(rawPathPattern);
    } catch (error) {
      throw new ConfigurationError(`${name}.url_path_pattern must be a valid regular expression`, { cause: error });
    }
  }
  return {
    ...(method === undefined ? {} : { method: method.toUpperCase() }),
    ...(urlOrigin === undefined ? {} : { urlOrigin }),
    ...(urlPathPattern === undefined ? {} : { urlPathPattern }),
    params: quotaMatcherRecord(matcher.params, config, `${name}.params`),
    headers: quotaMatcherRecord(matcher.headers, config, `${name}.headers`),
  };
}

function quotaMatcherRecord(value: unknown, config: JsonObject, name: string): Record<string, string> {
  if (value === undefined || value === null) return {};
  const rendered = asObject(renderValue(value, { config }), name);
  return Object.fromEntries(Object.entries(rendered).map(([key, entry]) => [key, quotaString(entry, `${name}.${key}`)]));
}

function quotaString(value: unknown, name: string): string {
  if (value === null) return 'None';
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (typeof value === 'object') return JSON.stringify(value);
  throw new ConfigurationError(`${name} must resolve to a scalar value`);
}

function quotaIntegerAtPath(body: unknown, path: string[], quotaName: string, fieldName: string): number {
  const value = readPath(body, path);
  if (value === undefined || value === null) {
    throw new ConfigurationError(`Quota status response does not contain the ${fieldName} path configured for ${quotaName}`);
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (typeof value === 'string' && /^[+-]?\d+$/u.test(value.trim())) {
    const parsed = Number(value);
    if (Number.isSafeInteger(parsed)) return parsed;
  }
  throw new ConfigurationError(`Quota status ${fieldName} for ${quotaName} must be an integer`);
}

function quotaDatetimeAtPath(body: unknown, path: string[], quotaName: string, fieldName: string): number {
  const value = readPath(body, path);
  if (value === undefined || value === null) {
    throw new ConfigurationError(`Quota status response does not contain the ${fieldName} path configured for ${quotaName}`);
  }
  const parsed = quotaDatetime(value);
  if (parsed === undefined) throw new ConfigurationError(`Quota status ${fieldName} for ${quotaName} must be an epoch timestamp or ISO 8601 datetime`);
  return parsed;
}

function quotaDatetime(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return Math.abs(value) < 100_000_000_000 ? value * 1_000 : value;
  if (typeof value !== 'string' || value.trim().length === 0) return undefined;
  const trimmed = value.trim();
  if (/^[+-]?\d+(?:\.\d+)?$/u.test(trimmed)) {
    const numeric = Number(trimmed);
    if (!Number.isFinite(numeric)) return undefined;
    return Math.abs(numeric) < 100_000_000_000 ? numeric * 1_000 : numeric;
  }
  const timestamp = Date.parse(trimmed);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function quotaHeaderInteger(value: string | null): number | undefined {
  if (value === null || !/^[+-]?\d+$/u.test(value.trim())) return undefined;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : undefined;
}

function quotaHeaderDatetime(value: string | null): number | undefined {
  return value === null ? undefined : quotaDatetime(value);
}

function compileOAuthAuthenticator(
  auth: ManifestObject,
  context: ManifestAuthenticatorCompileContext,
): ManifestAuthenticator {
  const tokenUrl = auth.token_refresh_endpoint ?? auth.token_url ?? auth.access_token_url;
  if (typeof tokenUrl !== 'string') throw new ConfigurationError('OAuthAuthenticator requires token_refresh_endpoint');
  const grantType = optionalString(auth.grant_type, 'grant_type') ?? 'refresh_token';
  if (grantType === 'urn:ietf:params:oauth:grant-type:jwt-bearer' && auth.use_profile_assertion === true) {
    const assertion = asObject(resolveReferences(auth.profile_assertion, context.root), 'OAuth profile_assertion');
    assertType(assertion, 'JwtAuthenticator', 'OAuth profile_assertion');
    return new ManifestProfileAssertionAuthenticator(tokenUrl, grantType, assertion, context.client);
  }
  if (grantType !== 'refresh_token' && grantType !== 'client_credentials') {
    throw new ConfigurationError(`Unsupported OAuth grant type ${grantType}`);
  }
  const fields = {
    clientId: credentialConfigPath(auth.client_id, 'client_id'),
    clientSecret: auth.client_secret === undefined ? undefined : credentialConfigPath(auth.client_secret, 'client_secret'),
    refreshToken: auth.refresh_token === undefined ? undefined : credentialConfigPath(auth.refresh_token, 'refresh_token'),
    accessToken: auth.access_token_value === undefined ? undefined : credentialConfigPath(auth.access_token_value, 'access_token_value'),
    expiry: auth.token_expiry_date === undefined ? undefined : credentialConfigPath(auth.token_expiry_date, 'token_expiry_date'),
  };
  const refreshBody = isObject(auth.refresh_request_body) ? auth.refresh_request_body : {};
  const refreshHeaders = isObject(auth.refresh_request_headers) ? auth.refresh_request_headers : undefined;
  const scopes = auth.scopes === undefined
    ? []
    : typeof auth.scopes === 'string' ? [auth.scopes] : stringArray(auth.scopes, 'OAuth scopes');
  const updater = isObject(auth.refresh_token_updater) ? auth.refresh_token_updater : {};
  return new ManifestOAuthAuthenticator({
    auth,
    client: context.client,
    tokenUrl,
    grantType,
    fields,
    refreshBody,
    refreshHeaders,
    scopes,
    updater,
    ...(context.onOAuthTokenUpdated === undefined ? {} : { onOAuthTokenUpdated: context.onOAuthTokenUpdated }),
  });
}

class ManifestProfileAssertionAuthenticator implements ManifestAuthenticator {
  private static readonly tokens = new WeakMap<JsonObject, Map<string, Promise<{ token: string; refreshAt: number }>>>();

  constructor(
    private readonly tokenUrl: string,
    private readonly grantType: string,
    private readonly assertion: ManifestObject,
    private readonly client: HttpClient,
  ) {}

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    const scope = manifestAuthScope(this.assertion, configuration);
    const assertionFields = Object.fromEntries(Object.entries(this.assertion).filter(([key]) => (
      key !== '$parameters' && key !== 'parameters' && key !== 'type'
    )));
    const key = createHash('sha256').update(JSON.stringify([
      this.tokenUrl, this.grantType, renderValue(assertionFields, scope),
    ])).digest('hex');
    let tokens = ManifestProfileAssertionAuthenticator.tokens.get(configuration);
    if (tokens === undefined) {
      tokens = new Map();
      ManifestProfileAssertionAuthenticator.tokens.set(configuration, tokens);
    }
    let pending = tokens.get(key);
    if (pending !== undefined) {
      const cached = await pending;
      if (cached.refreshAt > Date.now()) {
        headers.set('authorization', `Bearer ${cached.token}`);
        return;
      }
      if (tokens.get(key) !== pending) return this.apply(headers, configuration);
    }
    pending = this.refresh(configuration);
    tokens.set(key, pending);
    try {
      headers.set('authorization', `Bearer ${(await pending).token}`);
    } catch (error) {
      if (tokens.get(key) === pending) tokens.delete(key);
      throw error;
    }
  }

  private async refresh(configuration: JsonObject): Promise<{ token: string; refreshAt: number }> {
    const url = declarativeHttpUrl(requiredRenderedString(this.tokenUrl, { config: configuration }, 'token_refresh_endpoint'), undefined, 'token_refresh_endpoint');
    const body = new URLSearchParams({ grant_type: this.grantType, assertion: createJwtToken(this.assertion, configuration) });
    const response = await this.client.send(url, {
      method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body,
    }, { retryable: false });
    const result = asObject(await response.json() as unknown, 'OAuth token response');
    const token = requiredString(result, 'access_token', 'OAuth token response');
    const expiresIn = Number(result.expires_in);
    if (token.length === 0 || !Number.isFinite(expiresIn) || expiresIn <= 0) {
      throw new ConfigurationError('OAuth token response requires an access token and positive expires_in');
    }
    return { token, refreshAt: Date.now() + expiresIn * 1000 - Math.min(60_000, expiresIn * 100) };
  }
}

interface ManifestOAuthOptions {
  auth: ManifestObject;
  client: HttpClient;
  tokenUrl: string;
  grantType: 'refresh_token' | 'client_credentials';
  fields: {
    clientId: string[];
    clientSecret: string[] | undefined;
    refreshToken: string[] | undefined;
    accessToken: string[] | undefined;
    expiry: string[] | undefined;
  };
  refreshBody: ManifestObject;
  refreshHeaders: ManifestObject | undefined;
  scopes: string[];
  updater: ManifestObject;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

class ManifestOAuthAuthenticator implements ManifestAuthenticator {
  private readonly cache = new WeakMap<JsonObject, OAuth2Authenticator>();

  constructor(private readonly options: ManifestOAuthOptions) {}

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    let authenticator = this.cache.get(configuration);
    if (authenticator === undefined) {
      const updaterEnabled = Object.keys(this.options.updater).length > 0;
      const accessPath = updaterEnabled
        ? updaterPath(this.options.updater.access_token_config_path) ?? ['credentials', 'access_token']
        : undefined;
      const refreshPath = updaterEnabled
        ? updaterPath(this.options.updater.refresh_token_config_path) ?? ['credentials', 'refresh_token']
        : undefined;
      const expiryPath = updaterPath(this.options.updater.token_expiry_date_config_path);
      authenticator = new OAuth2Authenticator({
        client: this.options.client,
        tokenUrl: () => requiredRenderedString(this.options.tokenUrl, { config: configuration }, 'token_refresh_endpoint'),
        clientIdField: 'client_id',
        ...(this.options.fields.clientSecret === undefined ? {} : { clientSecretField: 'client_secret' }),
        grantType: this.options.grantType,
        ...(this.options.fields.refreshToken === undefined ? {} : { refreshTokenField: 'refresh_token' }),
        ...(this.options.fields.accessToken === undefined ? {} : { accessTokenField: 'access_token' }),
        ...(this.options.fields.expiry === undefined ? {} : { tokenExpiryDateField: 'expiry' }),
        accessTokenName: optionalString(this.options.auth.access_token_name, 'access_token_name') ?? 'access_token',
        refreshTokenName: optionalString(
          this.options.updater.refresh_token_name ?? this.options.auth.refresh_token_name,
          'refresh_token_name',
        ) ?? 'refresh_token',
        expiresInName: optionalString(this.options.auth.expires_in_name, 'expires_in_name') ?? 'expires_in',
        ...(this.options.auth.send_refresh_request_as_query_params === true ? { sendRefreshRequestAsQueryParams: true } : {}),
        refreshRequestBody: () => scalarRecord(renderValue(this.options.refreshBody, { config: configuration }), 'refresh_request_body'),
        ...(this.options.refreshHeaders === undefined ? {} : {
          refreshRequestHeaders: () => stringRecord(renderValue(this.options.refreshHeaders, { config: configuration }), 'refresh_request_headers'),
        }),
        ...(this.options.scopes.length === 0 ? {} : { scopes: this.options.scopes.map((scope) => requiredRenderedString(scope, { config: configuration }, 'scope')) }),
        onTokenRefreshed: async (update) => {
          if (update.accessToken !== undefined && accessPath !== undefined) writeConfigPath(configuration, accessPath, update.accessToken);
          if (update.refreshToken !== undefined && refreshPath !== undefined) writeConfigPath(configuration, refreshPath, update.refreshToken);
          if (update.expiresAt !== undefined && expiryPath !== undefined) {
            writeConfigPath(configuration, expiryPath, new Date(update.expiresAt).toISOString());
          }
          await this.options.onOAuthTokenUpdated?.(update);
        },
      });
      this.cache.set(configuration, authenticator);
    }
    await authenticator.apply(headers, projectedConfig(configuration, authenticator, this.options.fields));
  }

  async refreshAfterRejection(configuration: JsonObject, headers?: HeadersInit): Promise<void> {
    const authenticator = this.cache.get(configuration);
    if (authenticator === undefined) return;
    await authenticator.refreshAfterRejection(
      projectedConfig(configuration, authenticator, this.options.fields),
      headers,
    );
  }
}

const projectedConfigs = new WeakMap<OAuth2Authenticator, WeakMap<JsonObject, JsonObject>>();

function projectedConfig(
  original: JsonObject,
  authenticator: OAuth2Authenticator,
  fields: ManifestOAuthOptions['fields'],
): JsonObject {
  let configs = projectedConfigs.get(authenticator);
  if (configs === undefined) {
    configs = new WeakMap<JsonObject, JsonObject>();
    projectedConfigs.set(authenticator, configs);
  }
  let projected = configs.get(original);
  if (projected === undefined) {
    projected = {};
    const copy = (field: string, path: string[] | undefined, optional = false): void => {
      if (path === undefined) return;
      const value = readPath(original, path);
      if (value === undefined && optional) return;
      if (typeof value !== 'string') throw new ConfigurationError(`OAuth config value ${path.join('.')} must be a string`);
      projected![field] = value;
    };
    copy('client_id', fields.clientId);
    copy('client_secret', fields.clientSecret);
    copy('refresh_token', fields.refreshToken);
    copy('access_token', fields.accessToken, true);
    copy('expiry', fields.expiry, true);
    configs.set(original, projected);
  }
  return projected;
}

function credentialConfigPath(value: unknown, name: string): string[] {
  if (typeof value !== 'string') throw new ConfigurationError(`OAuthAuthenticator requires ${name}`);
  const expression = /^\s*\{\{\s*(config(?:\[['"][^'"]+['"]\]|\.[A-Za-z_$][\w$]*)+)\s*\}\}\s*$/u.exec(value);
  if (!expression?.[1]) throw new ConfigurationError(`${name} must reference a config field`);
  return expressionPath(expression[1], { config: {} }).slice(1);
}

function updaterPath(value: unknown): string[] | undefined {
  if (value === undefined) return undefined;
  return stringArray(value, 'OAuth refresh token updater path');
}

function writeConfigPath(config: JsonObject, path: string[], value: JsonValue): void {
  let target = config;
  for (const segment of path.slice(0, -1)) {
    const next = Object.hasOwn(target, segment) ? target[segment] : undefined;
    if (!isObject(next)) setJsonObjectField(target, segment, {});
    target = target[segment] as JsonObject;
  }
  const last = path.at(-1);
  if (last !== undefined) setJsonObjectField(target, last, value);
}

function extractValuesAtPath(body: unknown, path: string[]): unknown[] {
  let values: unknown[] = [body];
  for (const segment of path) {
    values = values.flatMap((value) => {
      if (segment === '*') return Array.isArray(value) ? ownArrayValues(value) : [];
      if (Array.isArray(value)) {
        const index = arrayIndex(segment);
        return index !== undefined && index < value.length && Object.hasOwn(value, index) ? [value[index]] : [];
      }
      return isObject(value) && Object.hasOwn(value, segment) ? [value[segment]] : [];
    });
  }
  const result = path.length === 0
    ? Array.isArray(body) ? ownArrayValues(body) : body === null ? [] : [body]
    : values.flatMap((value) => Array.isArray(value) ? ownArrayValues(value) : [value]);
  return result;
}

function requestScope(
  config: JsonObject,
  context: HttpRequestContext,
  rawParameters?: unknown,
): Record<string, unknown> {
  const parameters = rawParameters === undefined || rawParameters === null
    ? {}
    : asObject(rawParameters, 'HttpRequester $parameters');
  return manifestParameterScope(parameters, {
    config,
    stream_partition: context.streamPartition ?? {},
    stream_slice: streamSliceScope(context),
    stream_state: context.streamState,
    current_state: context.currentState,
    next_page_token: context.nextPageToken,
    creation_response: context.creationResponse,
    polling_response: context.pollingResponse,
    download_target: context.downloadTarget,
    page_number: context.pageNumber,
  });
}

function manifestParameterScope(parameters: Record<string, unknown>, context: Record<string, unknown>): Record<string, unknown> {
  const scope: Record<string, unknown> = { ...context };
  const resolved: Record<string, unknown> = {};
  const cache = new Map<string, unknown>();
  const resolving = new Set<string>();
  scope.parameters = resolved;
  for (const key of Object.keys(parameters)) {
    const get = (): unknown => {
      if (cache.has(key)) return cache.get(key);
      if (resolving.has(key)) throw new ConfigurationError(`Circular manifest parameter ${key}`);
      resolving.add(key);
      try {
        const value = renderValue(parameters[key], scope);
        cache.set(key, value);
        return value;
      } finally {
        resolving.delete(key);
      }
    };
    Object.defineProperty(resolved, key, { get, enumerable: true, configurable: true });
    if (!Object.hasOwn(scope, key)) Object.defineProperty(scope, key, { get, enumerable: true });
  }
  return scope;
}

function streamSliceScope(context: HttpRequestContext): JsonObject {
  const partition = { ...(context.streamPartition ?? {}) };
  if (context.streamExtraFields !== undefined) {
    Object.defineProperty(partition, 'extra_fields', { value: context.streamExtraFields });
  }
  const slice: JsonObject = {
    ...partition,
    ...(context.cursorSlice ?? {}),
    ...(context.streamExtraFields === undefined ? {} : { extra_fields: context.streamExtraFields }),
  };
  Object.defineProperty(slice, '_partition', { value: partition });
  return slice;
}

function renderValue(value: unknown, scope: Record<string, unknown>): unknown {
  return renderJinjaValue(value, scope);
}

function evaluateCondition(value: unknown, scope: Record<string, unknown>): boolean {
  if (typeof value !== 'string') return jinjaTruthy(value);
  const result = /\{[{%#]/u.test(value)
    ? renderJinjaValue(value, scope)
    : evaluateJinjaExpression(value, scope);
  if (typeof result === 'string' && ['', 'False', 'false', '{}', '[]', '()', '0', '0.0'].includes(result)) return false;
  return jinjaTruthy(result);
}

function evaluateExpression(expression: string, scope: Record<string, unknown>): unknown {
  return evaluateJinjaExpression(expression, scope);
}

function expressionPath(expression: string, scope: Record<string, unknown>): string[] {
  const rootMatch = /^([A-Za-z_$][\w$]*)(.*)$/su.exec(expression.trim());
  if (!rootMatch?.[1]) throw new ConfigurationError(`Unsupported manifest expression ${expression}`);
  const parts = [rootMatch[1]];
  let rest = rootMatch[2] ?? '';
  const tokenPattern = /^\[['"]([^'"]+)['"]\]|^\[(-?\d+)\]|^\.([A-Za-z_$][\w$]*)/u;
  while (rest.length > 0) {
    const match = tokenPattern.exec(rest);
    if (!match) throw new ConfigurationError(`Unsupported manifest expression ${expression}`);
    parts.push(match[1] ?? match[2] ?? match[3]!);
    rest = rest.slice(match[0].length);
  }
  if (!Object.hasOwn(scope, parts[0]!)) {
    if (parts[0] === 'config' && scope.config !== undefined) return parts;
    throw new ConfigurationError(`Unsupported manifest expression root ${parts[0]}`);
  }
  return parts;
}

function renderedCredential(value: unknown, config: JsonObject, name: string): string {
  return requiredRenderedString(value, { config }, name);
}

function requiredRenderedString(value: unknown, scope: Record<string, unknown>, name: string): string {
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a string`);
  const rendered = renderValue(value, scope);
  if (typeof rendered !== 'string' || rendered.length === 0) throw new ConfigurationError(`${name} must not be empty`);
  return rendered;
}

function scalarRecord(value: unknown, name: string): Record<string, string | number | boolean> {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  const result = Object.create(null) as Record<string, string | number | boolean>;
  for (const [key, entry] of Object.entries(value)) {
    if (typeof entry !== 'string' && typeof entry !== 'number' && typeof entry !== 'boolean') {
      throw new ConfigurationError(`${name}.${key} must resolve to a string, number, or boolean`);
    }
    result[key] = entry;
  }
  return result;
}

function requestParameterRecord(value: unknown, name: string): Record<string, HttpRequestParameterValue> {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  const result = Object.create(null) as Record<string, HttpRequestParameterValue>;
  for (const [key, entry] of Object.entries(value)) {
    if (typeof entry === 'string' || typeof entry === 'number' || typeof entry === 'boolean') {
      result[key] = entry;
      continue;
    }
    if (Array.isArray(entry) && entry.every((item) =>
      typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean')) {
      result[key] = entry as Array<string | number | boolean>;
      continue;
    }
    throw new ConfigurationError(`${name}.${key} must resolve to a scalar or an array of scalars`);
  }
  return result;
}

function stringRecord(value: unknown, name: string): Record<string, string> {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  const result = Object.create(null) as Record<string, string>;
  for (const [key, entry] of Object.entries(value)) {
    if (typeof entry !== 'string') throw new ConfigurationError(`${name}.${key} must resolve to a string`);
    result[key] = entry;
  }
  return result;
}

function headersObject(headers: Headers): Record<string, unknown> {
  return Object.fromEntries(headers.entries());
}

function caseInsensitiveHeaders(headers: Headers): Record<string, unknown> {
  const values = headersObject(headers);
  return new Proxy(values, {
    get(target, property, receiver) {
      if (typeof property !== 'string') return Reflect.get(target, property, receiver);
      if (Object.hasOwn(target, property)) return target[property];
      const match = Object.keys(target).find((key) => key.toLowerCase() === property.toLowerCase());
      return match === undefined ? undefined : target[match];
    },
  });
}

function integerArray(value: unknown, name: string): number[] {
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'number' && Number.isSafeInteger(entry))) {
    throw new ConfigurationError(`${name} must be an array of integers`);
  }
  return value as number[];
}

function stringArray(value: unknown, name: string, fallback?: string[]): string[] {
  if (value === undefined && fallback !== undefined) return [...fallback];
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(`${name} must be an array of strings`);
  }
  return value as string[];
}

function compileDynamicStreamCheckConfigs(value: unknown): DynamicStreamCheckConfig[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new ConfigurationError('check.dynamic_streams_check_configs must be an array');
  }
  return value.map((rawConfig, index) => {
    const name = `check.dynamic_streams_check_configs[${index}]`;
    const checkConfig = asObject(rawConfig, name);
    assertType(checkConfig, 'DynamicStreamCheckConfig', name);
    const dynamicStreamName = requiredString(checkConfig, 'dynamic_stream_name', name);
    const streamCount = checkConfig.stream_count === undefined
      ? undefined
      : positiveInteger(checkConfig.stream_count, `${name}.stream_count`);
    return {
      dynamicStreamName,
      ...(streamCount === undefined ? {} : { streamCount }),
    };
  });
}

function positiveInteger(value: unknown, name: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`${name} must be a positive integer`);
  }
  return value;
}

function nonNegativeInteger(value: unknown, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`${name} must be a non-negative integer`);
  }
  return resolved;
}

function primitiveString(value: unknown, name: string): string {
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return String(value);
  throw new ConfigurationError(`${name} must resolve to a string, number, or boolean`);
}

function renderRequesterPath(value: unknown, scope: Record<string, unknown>, name: string): string {
  if (value === undefined || value === null) return '';
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a string`);
  const rendered = renderValue(value, scope);
  if (typeof rendered !== 'string') throw new ConfigurationError(`${name} must resolve to a string`);
  return rendered;
}

function declarativeRequesterUrl(base: string, path: string, name: string): URL {
  const url = declarativeHttpUrl(base, undefined, `${name} url_base`);
  const relativePath = path.replace(/^\/+/u, '');
  if (relativePath.length === 0) return url;
  if (!url.pathname.endsWith('/')) url.pathname += '/';
  return declarativeHttpUrl(relativePath, url, `${name} path`);
}

function declarativeHttpUrl(value: string, base: URL | undefined, name: string): URL {
  let url: URL;
  try {
    url = base === undefined ? new URL(value) : new URL(value, base);
  } catch {
    throw new ConfigurationError(`${name} must resolve to a valid URL`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new ConfigurationError(`${name} must use HTTP or HTTPS`);
  }
  return url;
}

function readPath(value: unknown, path: string[]): unknown {
  let current = value;
  for (const segment of path) {
    if (Array.isArray(current)) {
      const index = arrayIndex(segment);
      if (index === undefined || !Object.hasOwn(current, index)) return undefined;
      current = current[index];
    } else if (isObject(current) && Object.hasOwn(current, segment)) current = current[segment];
    else return undefined;
  }
  return current;
}

function compileManifestStreamGroups(root: ManifestObject): ReadonlyMap<string, string> {
  if (root.stream_groups === undefined || root.stream_groups === null) return new Map();
  if (!isObject(root.stream_groups)) {
    throw new ConfigurationError('DeclarativeSource stream_groups must be an object');
  }
  const memberships = new Map<string, string>();
  for (const [groupName, rawGroup] of Object.entries(root.stream_groups)) {
    const group = asObject(resolveReferences(rawGroup, root), `stream_groups.${groupName}`);
    if (!Array.isArray(group.streams)) {
      throw new ConfigurationError(`stream_groups.${groupName} streams must be an array`);
    }
    const action = asObject(resolveReferences(group.action, root), `stream_groups.${groupName} action`);
    if (action.type !== 'BlockSimultaneousSyncsAction') {
      throw new ConfigurationError(`stream_groups.${groupName} action type ${String(action.type)} is not supported`);
    }
    for (const [index, rawStream] of group.streams.entries()) {
      const stream = asObject(
        resolveReferences(rawStream, root),
        `stream_groups.${groupName} streams[${index}]`,
      );
      const name = requiredString(
        stream,
        'name',
        `stream_groups.${groupName} streams[${index}]`,
      );
      const namespace = optionalString(stream.namespace, `${name} namespace`);
      memberships.set(JSON.stringify([name, namespace ?? null]), groupName);
    }
  }
  return memberships;
}

function collectParentStreamKeys(value: unknown, root: ManifestObject, config: JsonObject): string[] {
  const dependencies = new Set<string>();
  const visitRouter = (rawRouter: unknown, ancestors: Set<string>): void => {
    if (Array.isArray(rawRouter)) {
      for (const router of rawRouter) visitRouter(router, ancestors);
      return;
    }
    const router = resolveManifestReference(rawRouter, root);
    if (!isObject(router)) return;
    if (router.type === 'SubstreamPartitionRouter' && Array.isArray(router.parent_stream_configs)) {
      for (const rawParentConfig of router.parent_stream_configs) {
        const parentConfig = asObject(
          resolveManifestReference(rawParentConfig, root),
          'SubstreamPartitionRouter parent_stream_config',
        );
        const parent = asObject(resolveManifestReference(parentConfig.stream, root), 'parent stream');
        const name = declarativeStreamName(parent, config);
        const namespace = optionalString(parent.namespace, `${name} namespace`);
        const key = JSON.stringify([name, namespace ?? null]);
        dependencies.add(key);
        if (ancestors.has(key)) continue;
        const nextAncestors = new Set(ancestors);
        nextAncestors.add(key);
        const retriever = resolveManifestReference(parent.retriever, root);
        if (isObject(retriever)) visitRouter(retriever.partition_router, nextAncestors);
      }
      return;
    }
    if (router.type === 'UnionPartitionRouter' && Array.isArray(router.partition_routers)) {
      for (const branch of router.partition_routers) visitRouter(branch, ancestors);
      return;
    }
    if (router.type === 'GroupingPartitionRouter') {
      visitRouter(router.underlying_partition_router, ancestors);
    }
  };
  visitRouter(value, new Set());
  return [...dependencies];
}

function declarativeStreamDefinitionKey(name: string, namespace: string | null | undefined, definition: ManifestObject): string {
  const fingerprint = createHash('sha256').update(JSON.stringify(definition)).digest('base64url');
  return JSON.stringify([name, namespace ?? null, fingerprint]);
}

function declarativeStreamName(definition: ManifestObject, config: JsonObject): string {
  const parameters = asJsonObject(definition.$parameters ?? definition.parameters ?? {}, 'DeclarativeStream parameters');
  const name = definition.name ?? parameters.name;
  const rendered = renderValue(name, manifestParameterScope(parameters, { config }));
  return requiredStreamName(rendered, 'DeclarativeStream.name');
}

function resolveManifestReference(value: unknown, root: ManifestObject): unknown {
  if (typeof value === 'string' && value.startsWith('#/')) value = { $ref: value };
  if (!isObject(value) || typeof value.$ref !== 'string') return value;
  const reference = value.$ref;
  const target = manifestReferenceTarget(reference, root);
  if (!isObject(target)) return target;
  const local = Object.fromEntries(Object.entries(value).filter(([key]) => key !== '$ref'));
  return { ...target, ...local };
}

function manifestReferenceTarget(reference: string, root: ManifestObject): unknown {
  if (!reference.startsWith('#/')) throw new ConfigurationError(`Only local manifest references are supported: ${reference}`);
  let target: unknown = root;
  for (const segment of reference.slice(2).split('/').map((part) => part.replace(/~1/gu, '/').replace(/~0/gu, '~'))) {
    if ((!isObject(target) && !Array.isArray(target)) || !Object.hasOwn(target, segment)) {
      throw new ConfigurationError(`Manifest reference was not found: ${reference}`);
    }
    target = (target as Record<string, unknown>)[segment];
  }
  return target;
}

function resolveReferences(value: unknown, root: ManifestObject, stack: string[] = [], isSpec = false): unknown {
  if (Array.isArray(value)) return value.map((entry) => resolveReferences(entry, root, stack, isSpec));
  if (typeof value === 'string' && value.startsWith('#/')) value = { $ref: value };
  if (!isObject(value)) return value;
  if (typeof value.$ref === 'string') {
    const reference = value.$ref;
    const local = Object.fromEntries(Object.entries(value).filter(([key]) => key !== '$ref'));
    const expansion = JSON.stringify([reference, local]);
    if (stack.includes(expansion)) throw new ConfigurationError(`Circular manifest reference ${reference}`);
    const rawTarget = manifestReferenceTarget(reference, root);
    const target = typeof rawTarget === 'string' && rawTarget.startsWith('#/')
      ? { $ref: rawTarget }
      : rawTarget;
    if (!isObject(target)) {
      if (Object.keys(local).length > 0) throw new ConfigurationError(`Manifest reference cannot be extended: ${reference}`);
      return resolveReferences(target, root, [...stack, expansion]);
    }
    return resolveReferences({ ...target, ...local }, root, [...stack, expansion], isSpec);
  }
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => [
    key,
    isSpec && (key === 'connection_specification' || key === 'connectionSpecification')
      ? resolveConnectionSchemaReferences(entry, root, stack)
      : resolveReferences(entry, root, stack),
  ]));
}

function resolveConnectionSchemaReferences(value: unknown, root: ManifestObject, stack: string[]): unknown {
  const schema = typeof value === 'string' && value.startsWith('#/') ? { $ref: value } : value;
  const visit = (current: unknown, schemaRoot: unknown, references: string[], atRoot: boolean): unknown => {
    if (Array.isArray(current)) return current.map((entry) => visit(entry, schemaRoot, references, false));
    if (!isObject(current)) return current;
    const reference = current.$ref;
    if (typeof reference === 'string' && reference !== '#'
      && resolveLocalPointer(schemaRoot, reference) === undefined) {
      const local = Object.fromEntries(Object.entries(current).filter(([key]) => key !== '$ref'));
      const expansion = JSON.stringify([reference, local]);
      if (references.includes(expansion)) throw new ConfigurationError(`Circular manifest reference ${reference}`);
      const target = manifestReferenceTarget(reference, root);
      if (!isObject(target)) {
        if (Object.keys(local).length > 0) throw new ConfigurationError(`Manifest reference cannot be extended: ${reference}`);
        return target;
      }
      const resolved = { ...target, ...local };
      return visit(resolved, atRoot ? resolved : schemaRoot, [...references, expansion], atRoot);
    }
    return Object.fromEntries(Object.entries(current).map(([key, entry]) => [
      key,
      key === '$ref' ? entry : visit(entry, schemaRoot, references, false),
    ]));
  };
  return visit(schema, schema, stack, true);
}

function inheritManifestParameters(value: unknown, inherited: JsonObject): unknown {
  if (Array.isArray(value)) return value.map((entry) => inheritManifestParameters(entry, inherited));
  if (!isObject(value)) return value;
  const result = Object.fromEntries(Object.entries(value).map(([key, entry]) => [
    key,
    inheritManifestParameters(entry, inherited),
  ])) as ManifestObject;
  if (typeof value.type === 'string') {
    const rawParameters = value.$parameters ?? value.parameters;
    const localParameters = rawParameters === undefined || rawParameters === null
      ? {}
      : asJsonObject(rawParameters, `${value.type} parameters`);
    result.$parameters = { ...inherited, ...localParameters };
  }
  return result;
}

const defaultTypes: Record<string, string> = {
  'DeclarativeSource.config_normalization_rules': 'ConfigNormalizationRules',
  'ConfigNormalizationRules.config_migrations': 'ConfigMigration',
  'DynamicDeclarativeStream.stream_template': 'DeclarativeStream',
  'DynamicDeclarativeStream.components_resolver': 'ConfigComponentsResolver',
  'ConditionalStreams.streams': 'DeclarativeStream',
  'StateDelegatingStream.full_refresh_stream': 'DeclarativeStream',
  'StateDelegatingStream.incremental_stream': 'DeclarativeStream',
  'HttpComponentsResolver.retriever': 'SimpleRetriever',
  'HttpComponentsResolver.components_mapping': 'ComponentMappingDefinition',
  'ConfigComponentsResolver.stream_config': 'StreamConfig',
  'ConfigComponentsResolver.components_mapping': 'ComponentMappingDefinition',
  'ParametrizedComponentsResolver.stream_parameters': 'StreamParametersDefinition',
  'ParametrizedComponentsResolver.components_mapping': 'ComponentMappingDefinition',
  'DeclarativeStream.retriever': 'SimpleRetriever',
  'DeclarativeStream.schema_loader': 'JsonFileSchemaLoader',
  'DeclarativeStream.file_uploader': 'FileUploader',
  'SimpleRetriever.requester': 'HttpRequester',
  'CustomRequester.error_handler': 'DefaultErrorHandler',
  'CustomRequester.authenticator': 'NoAuth',
  'AsyncRetriever.creation_requester': 'HttpRequester',
  'AsyncRetriever.polling_requester': 'HttpRequester',
  'AsyncRetriever.download_requester': 'HttpRequester',
  'AsyncRetriever.download_target_requester': 'HttpRequester',
  'AsyncRetriever.abort_requester': 'HttpRequester',
  'AsyncRetriever.delete_requester': 'HttpRequester',
  'SessionTokenAuthenticator.login_requester': 'HttpRequester',
  'SimpleRetriever.record_selector': 'RecordSelector',
  'SimpleRetriever.pagination_reset': 'PaginationReset',
  'SimpleRetriever.request_window_splitting': 'RequestWindowSplitting',
  'SimpleRetriever.page_size_reduction': 'PageSizeReduction',
  'SimpleRetriever.paginator': 'NoPagination',
  'RecordSelector.extractor': 'DpathExtractor',
  'RecordSelector.record_filter': 'RecordFilter',
  'FileUploader.requester': 'HttpRequester',
  'FileUploader.download_target_extractor': 'DpathExtractor',
  'FileUploader.file_extractor': 'DpathExtractor',
  'HttpRequester.error_handler': 'DefaultErrorHandler',
  'DefaultErrorHandler.response_filters': 'HttpResponseFilter',
  'CompositeErrorHandler.error_handlers': 'CustomErrorHandler',
  'DpathExtractor.record_expander': 'RecordExpander',
  'RecordExpander.parent_fields': 'ParentFieldPath',
  'SubstreamPartitionRouter.parent_stream_configs': 'ParentStreamConfig',
  'ParentStreamConfig.stream': 'DeclarativeStream',
  'ParentStreamConfig.request_option': 'RequestOption',
  'ListPartitionRouter.request_option': 'RequestOption',
  'DefaultPaginator.page_size_option': 'RequestOption',
  'DefaultPaginator.page_token_option': 'RequestOption',
  'DefaultPaginator.decoder': 'JsonDecoder',
  'PaginationReset.limits': 'PaginationResetLimits',
  'AddFields.fields': 'AddedFieldDefinition',
};
const customTypes: Record<string, string> = {
  'DynamicSchemaLoader.schema_transformations': 'CustomTransformation',
  'DeclarativeStream.retriever': 'CustomRetriever',
  'DeclarativeStream.transformations': 'CustomTransformation',
  'DeclarativeStream.schema_loader': 'CustomSchemaLoader',
  'DeclarativeStream.state_migrations': 'CustomStateMigration',
  'ConfigNormalizationRules.transformations': 'CustomConfigTransformation',
  'ConfigMigration.transformations': 'CustomConfigTransformation',
  'DpathValidator.validation_strategy': 'CustomValidationStrategy',
  'PredicateValidator.validation_strategy': 'CustomValidationStrategy',
  'SimpleRetriever.requester': 'CustomRequester',
  'FileUploader.requester': 'CustomRequester',
  'AsyncRetriever.creation_requester': 'CustomRequester',
  'AsyncRetriever.polling_requester': 'CustomRequester',
  'AsyncRetriever.download_requester': 'CustomRequester',
  'AsyncRetriever.download_target_requester': 'CustomRequester',
  'AsyncRetriever.abort_requester': 'CustomRequester',
  'AsyncRetriever.delete_requester': 'CustomRequester',
  'SessionTokenAuthenticator.login_requester': 'CustomRequester',
  'CustomRequester.authenticator': 'CustomAuthenticator',
  'CustomRequester.error_handler': 'CustomErrorHandler',
  'DefaultErrorHandler.backoff_strategies': 'CustomBackoffStrategy',
  'HttpRequester.authenticator': 'CustomAuthenticator',
  'HttpRequester.error_handler': 'CustomErrorHandler',
  'RecordSelector.extractor': 'CustomRecordExtractor',
  'FileUploader.download_target_extractor': 'CustomRecordExtractor',
  'FileUploader.file_extractor': 'CustomRecordExtractor',
  'SimpleRetriever.partition_router': 'CustomPartitionRouter',
  'UnionPartitionRouter.partition_routers': 'CustomPartitionRouter',
  'GroupingPartitionRouter.underlying_partition_router': 'CustomPartitionRouter',
};

function propagateManifestComponentDefaults(
  value: unknown,
  parentFieldIdentifier: string,
  inherited: JsonObject,
  parentParametersWin: boolean,
): unknown {
  if (Array.isArray(value)) {
    return value.map((entry) => propagateManifestComponentDefaults(
      entry,
      parentFieldIdentifier,
      inherited,
      parentParametersWin,
    ));
  }
  if (!isObject(value)) return value;

  const result = { ...value };
  for (const key of ['$parameters', 'parameters']) {
    if (Object.hasOwn(result, key)) result[key] = structuredClone(result[key]);
  }
  const componentType = typeof result.type === 'string'
    ? result.type
    : typeof result.class_name === 'string'
      ? customTypes[parentFieldIdentifier]
      : defaultTypes[parentFieldIdentifier];
  if (componentType !== undefined && result.type === undefined) result.type = componentType;

  const rawParameters = result.$parameters ?? result.parameters;
  const localParameters = rawParameters === undefined || rawParameters === null
    ? {}
    : asJsonObject(rawParameters, `${componentType ?? parentFieldIdentifier} parameters`);
  const parameters = parentParametersWin && parentFieldIdentifier !== 'ParentStreamConfig.stream'
    ? { ...localParameters, ...inherited }
    : { ...inherited, ...localParameters };

  if (typeof result.type === 'string' && result.type !== 'object') {
    if (Object.keys(parameters).length > 0) result.$parameters = parameters;
    for (const [fieldName, fieldValue] of Object.entries(result)) {
      if (fieldName === '$parameters' || fieldName === 'parameters') continue;
      if (Array.isArray(fieldValue) || isObject(fieldValue)) {
        result[fieldName] = propagateManifestComponentDefaults(
          fieldValue,
          `${result.type}.${fieldName}`,
          parameters,
          parentParametersWin,
        );
      }
    }
    return result;
  }

  for (const [fieldName, fieldValue] of Object.entries(result)) {
    if (fieldName === '$parameters' || fieldName === 'parameters') continue;
    if (!Array.isArray(fieldValue) && !isObject(fieldValue)) continue;
    result[fieldName] = propagateManifestComponentDefaults(
      fieldValue,
      parentFieldIdentifier,
      parameters,
      parentParametersWin,
    );
  }
  return result;
}

function mergeDynamicConfigValues(
  existing: JsonObject,
  value: unknown,
  configIndex: number,
  valueIndex: number,
): JsonObject {
  if (isObject(value)) return { ...existing, ...structuredClone(value) as JsonObject };
  return {
    ...existing,
    [`source_config_${configIndex}`]: [valueIndex, structuredClone(value) as JsonValue],
  };
}

function dynamicComponentMappingValue(
  value: unknown,
  valueType: string | undefined,
  name: string,
  parseYamlValue: boolean,
): JsonValue {
  let result = value;
  if (result === undefined) result = null;
  if (parseYamlValue && typeof result === 'string'
    && (valueType !== 'string' || /^(?:"[\s\S]*"|'[\s\S]*')$/u.test(result.trim()))) {
    try {
      result = parseYaml(result) as unknown;
    } catch {
      // A non-YAML string remains a string mapping value.
    }
  }
  if (valueType === undefined) return asJsonValue(result, `${name} ComponentMappingDefinition value`);
  if (valueType === 'string') {
    if (typeof result !== 'string' && typeof result !== 'number' && typeof result !== 'boolean') {
      throw new ConfigurationError(`${name} ComponentMappingDefinition value must resolve to a string`);
    }
    return String(result);
  }
  if (valueType === 'number' || valueType === 'integer') {
    const number = typeof result === 'number' ? result : typeof result === 'string' ? Number(result) : Number.NaN;
    if (!Number.isFinite(number) || valueType === 'integer' && !Number.isInteger(number)) {
      throw new ConfigurationError(`${name} ComponentMappingDefinition value must resolve to a ${valueType}`);
    }
    return number;
  }
  if (valueType === 'boolean') {
    if (typeof result === 'boolean') return result;
    if (typeof result === 'string' && ['true', 'false'].includes(result.trim().toLowerCase())) {
      return result.trim().toLowerCase() === 'true';
    }
    throw new ConfigurationError(`${name} ComponentMappingDefinition value must resolve to a boolean`);
  }
  throw new ConfigurationError(`${name} ComponentMappingDefinition value_type ${valueType} is not supported`);
}

function setDynamicManifestPath(target: ManifestObject, path: string[], value: JsonValue, create: boolean): void {
  const assign = (current: unknown, index: number): number => {
    if (index >= path.length) return 0;
    const segment = path[index]!;
    const isLast = index === path.length - 1;
    if (segment === '**') {
      let changes = assign(current, index + 1);
      const children = Array.isArray(current) ? ownArrayValues(current) : isObject(current) ? Object.values(current) : [];
      for (const child of children) changes += assign(child, index);
      return changes;
    }
    if (segment === '*') {
      if (!Array.isArray(current) && !isObject(current)) return 0;
      let changes = 0;
      if (Array.isArray(current)) {
        for (let itemIndex = 0; itemIndex < current.length; itemIndex += 1) {
          if (isLast) current[itemIndex] = structuredClone(value);
          else if (Object.hasOwn(current, itemIndex)) changes += assign(current[itemIndex], index + 1);
        }
      } else {
        for (const key of Object.keys(current)) {
          if (isLast) {
            Object.defineProperty(current, key, {
              value: structuredClone(value), enumerable: true, configurable: true, writable: true,
            });
          } else changes += assign(current[key], index + 1);
        }
      }
      return changes + (isLast ? Object.keys(current).length : 0);
    }
    if (Array.isArray(current)) {
      const itemIndex = arrayIndex(segment);
      if (itemIndex === undefined || itemIndex > 100_000) return 0;
      if (itemIndex >= current.length) {
        if (!create) return 0;
        while (current.length <= itemIndex) current.push(null);
      }
      if (isLast) {
        current[itemIndex] = structuredClone(value);
        return 1;
      }
      if (!Object.hasOwn(current, itemIndex) || !isContainer(current[itemIndex])) {
        if (!create) return 0;
        current[itemIndex] = pathContainer(path[index + 1]!);
      }
      return assign(current[itemIndex], index + 1);
    }
    if (!isObject(current)) return 0;
    if (isLast) {
      if (!create && !Object.hasOwn(current, segment)) return 0;
      Object.defineProperty(current, segment, {
        value: structuredClone(value), enumerable: true, configurable: true, writable: true,
      });
      return 1;
    }
    if (!Object.hasOwn(current, segment) || !isContainer(current[segment])) {
      if (!create) return 0;
      Object.defineProperty(current, segment, {
        value: pathContainer(path[index + 1]!), enumerable: true, configurable: true, writable: true,
      });
    }
    return assign(current[segment], index + 1);
  };

  assign(target, 0);
}

function assertType(value: ManifestObject, expected: string, name: string): void {
  if (value.type !== expected) throw new ConfigurationError(`${name} type must be ${expected}`);
}

function assertRequesterType(value: ManifestObject, name: string): void {
  const type = optionalString(value.type, `${name} type`)
    ?? (typeof value.class_name === 'string' ? 'CustomRequester' : 'HttpRequester');
  if (type !== 'HttpRequester' && type !== 'CustomRequester') {
    throw new ConfigurationError(`${name} type must be HttpRequester or CustomRequester`);
  }
}

function compileHttpRequesterTransportOptions(
  requester: ManifestObject,
  config: JsonObject,
  name: string,
): Pick<HttpSendOptions, 'connectTimeoutMs' | 'maxResponseBytes' | 'readTimeoutMs' | 'useTcpKeepalive'> {
  const timeoutMs = (value: unknown, field: string): number | undefined => {
    if (value === undefined || value === null) return undefined;
    const rendered = renderValue(value, { config });
    const seconds = typeof rendered === 'number'
      ? rendered
      : typeof rendered === 'string' && rendered.trim().length > 0
        ? Number(rendered)
        : Number.NaN;
    if (!Number.isFinite(seconds) || seconds <= 0) {
      throw new ConfigurationError(`${name} ${field} must resolve to a positive number of seconds`);
    }
    const milliseconds = Math.ceil(seconds * 1000);
    if (!Number.isSafeInteger(milliseconds) || milliseconds > 2_147_483_647) {
      throw new ConfigurationError(`${name} ${field} must resolve to no more than 2147483.647 seconds`);
    }
    return milliseconds;
  };
  const keepalive = requester.use_tcp_keepalive === undefined
    ? false
    : renderValue(requester.use_tcp_keepalive, { config });
  if (typeof keepalive !== 'boolean') {
    throw new ConfigurationError(`${name} use_tcp_keepalive must resolve to a boolean`);
  }
  const connectTimeoutMs = timeoutMs(requester.connect_timeout_in_seconds, 'connect_timeout_in_seconds');
  const readTimeoutMs = timeoutMs(requester.read_timeout_in_seconds, 'read_timeout_in_seconds');
  let maxResponseBytes: number | null | undefined;
  if (requester.max_response_size_bytes === null) {
    maxResponseBytes = null;
  } else if (requester.max_response_size_bytes !== undefined) {
    const rendered = renderValue(requester.max_response_size_bytes, { config });
    const size = typeof rendered === 'number'
      ? rendered
      : typeof rendered === 'string' && rendered.trim().length > 0
        ? Number(rendered)
        : Number.NaN;
    if (!Number.isSafeInteger(size) || size < 1) {
      throw new ConfigurationError(`${name} max_response_size_bytes must resolve to a positive safe integer or null`);
    }
    maxResponseBytes = size;
  }
  return {
    ...(connectTimeoutMs === undefined ? {} : { connectTimeoutMs }),
    ...(maxResponseBytes === undefined ? {} : { maxResponseBytes }),
    ...(readTimeoutMs === undefined ? {} : { readTimeoutMs }),
    useTcpKeepalive: keepalive,
  };
}

function normalizeHttpRequesterBody(requester: ManifestObject, name: string): ManifestObject {
  const rawBody = requester.request_body;
  if (rawBody === undefined || rawBody === null) return requester;
  const requesterType = optionalString(requester.type, `${name} type`)
    ?? (typeof requester.class_name === 'string' ? 'CustomRequester' : 'HttpRequester');
  if (requesterType !== 'HttpRequester') {
    throw new ConfigurationError(`${name} request_body requires an HttpRequester`);
  }
  if (requester.request_body_data !== undefined || requester.request_body_json !== undefined) {
    throw new ConfigurationError(`${name} request_body cannot be combined with request_body_data or request_body_json`);
  }
  const body = asObject(rawBody, `${name} request_body`);
  const type = requiredString(body, 'type', `${name} request_body`);
  if (!Object.hasOwn(body, 'value')) {
    throw new ConfigurationError(`${name} request_body requires value`);
  }
  const normalized: ManifestObject = { ...requester };
  delete normalized.request_body;
  switch (type) {
    case 'RequestBodyPlainText':
      if (typeof body.value !== 'string') {
        throw new ConfigurationError(`${name} RequestBodyPlainText value must be a string`);
      }
      normalized.request_body_data = body.value;
      return normalized;
    case 'RequestBodyUrlEncodedForm':
      normalized.request_body_data = asObject(body.value, `${name} RequestBodyUrlEncodedForm value`);
      return normalized;
    case 'RequestBodyJsonObject':
      normalized.request_body_json = asJsonObject(body.value, `${name} RequestBodyJsonObject value`);
      return normalized;
    case 'RequestBodyGraphQL': {
      const graphqlBody = asObject(body.value, `${name} RequestBodyGraphQL value`);
      if (typeof graphqlBody.query !== 'string') {
        throw new ConfigurationError(`${name} RequestBodyGraphQL value.query must be a string`);
      }
      normalized.request_body_json = graphqlBody;
      return normalized;
    }
    default:
      throw new ConfigurationError(`${name} request_body type ${type} is not supported`);
  }
}

function isPlainTextRequesterBody(requester: ManifestObject): boolean {
  const body = requester.request_body;
  return isObject(body) && body.type === 'RequestBodyPlainText';
}

function renderRequesterBodyData(
  plainTextRequestBody: boolean,
  value: unknown,
  scope: Record<string, unknown>,
  name: string,
): unknown {
  const rendered = renderValue(value, scope);
  if (!plainTextRequestBody || typeof rendered === 'string') return rendered;
  if (typeof rendered === 'number' || typeof rendered === 'boolean') return String(rendered);
  throw new ConfigurationError(`${name} RequestBodyPlainText value must render to text`);
}

function requiredString(value: ManifestObject, key: string, name: string): string {
  const result = value[key];
  if (typeof result !== 'string' || result.trim().length === 0) throw new ConfigurationError(`${name}.${key} must be a non-empty string`);
  return result;
}

function requiredStreamName(value: unknown, name: string): string {
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a string`);
  return value;
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConfigurationError(`${name} must be a string`);
  return value;
}

function asObject(value: unknown, name: string): ManifestObject {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value;
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (!isObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value as JsonObject;
}

function customComponentParameters(component: ManifestObject, config: JsonObject, name: string): JsonObject {
  const directFields = Object.fromEntries(Object.entries(component).filter(([key]) => (
    key !== 'type' && key !== 'class_name' && key !== '$parameters' && key !== 'parameters'
      && key !== 'parent_stream_configs'
  )));
  const parameters = asJsonObject(component.$parameters ?? component.parameters ?? {}, name);
  const scope = manifestParameterScope(parameters, { config });
  const renderAvailable = (value: unknown): unknown => {
    if (Array.isArray(value)) return value.map(renderAvailable);
    if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, renderAvailable(entry)]));
    try {
      return renderValue(value, scope);
    } catch (error) {
      if (error instanceof ConfigurationError && /^Unsupported manifest expression root (stream_slice|stream_partition|stream_state|next_page_token|record|response|current_state)$/u.test(error.message)) return value;
      throw error;
    }
  };
  return asJsonObject(renderAvailable({ ...directFields, ...parameters }), name);
}

function schemaDeclaresProperty(schema: unknown, propertyName: string, root: unknown, referenceStack = new Set<string>()): boolean {
  if (!isObject(schema)) return false;
  if (isObject(schema.properties) && Object.hasOwn(schema.properties, propertyName)) return true;

  const reference = schema.$ref;
  if (typeof reference === 'string' && reference.startsWith('#/') && !referenceStack.has(reference)) {
    const target = resolveLocalPointer(root, reference);
    if (target !== undefined) {
      const nextStack = new Set(referenceStack);
      nextStack.add(reference);
      if (schemaDeclaresProperty(target, propertyName, root, nextStack)) return true;
    }
  }

  for (const keyword of ['allOf', 'anyOf', 'oneOf'] as const) {
    const branches = schema[keyword];
    if (Array.isArray(branches)
      && branches.some((branch) => schemaDeclaresProperty(branch, propertyName, root, referenceStack))) {
      return true;
    }
  }
  return false;
}

function manifestContainsOAuthRefreshTokenUpdater(value: unknown, root: unknown): boolean {
  const visited = new Set<object>();
  const visit = (current: unknown, referenceStack: Set<string>): boolean => {
    if (Array.isArray(current)) return current.some((entry) => visit(entry, referenceStack));
    if (!isObject(current) || visited.has(current)) return false;
    visited.add(current);

    let resolved = current;
    const reference = current.$ref;
    if (typeof reference === 'string' && reference.startsWith('#/') && !referenceStack.has(reference)) {
      const target = resolveLocalPointer(root, reference);
      if (isObject(target)) {
        const local = Object.fromEntries(Object.entries(current).filter(([key]) => key !== '$ref'));
        resolved = { ...target, ...local };
        const nextStack = new Set(referenceStack);
        nextStack.add(reference);
        if (visit(resolved, nextStack)) return true;
      }
    }

    if (resolved.type === 'OAuthAuthenticator'
      && manifestObjectHasProperties(resolved.refresh_token_updater, root)) {
      return true;
    }
    return Object.values(resolved).some((entry) => visit(entry, referenceStack));
  };
  return visit(value, new Set());
}

function manifestObjectHasProperties(value: unknown, root: unknown, referenceStack = new Set<string>()): boolean {
  if (!isObject(value)) return false;
  let resolved = value;
  const reference = value.$ref;
  if (typeof reference === 'string' && reference.startsWith('#/') && !referenceStack.has(reference)) {
    const target = resolveLocalPointer(root, reference);
    if (isObject(target)) {
      const local = Object.fromEntries(Object.entries(value).filter(([key]) => key !== '$ref'));
      resolved = { ...target, ...local };
      const nextStack = new Set(referenceStack);
      nextStack.add(reference);
      return manifestObjectHasProperties(resolved, root, nextStack);
    }
  }
  return Object.keys(resolved).some((key) => key !== '$ref');
}

function resolveLocalPointer(root: unknown, reference: string): unknown {
  if (!reference.startsWith('#/')) return undefined;
  let target = root;
  for (const segment of reference.slice(2).split('/').map((part) => part.replace(/~1/gu, '/').replace(/~0/gu, '~'))) {
    if (Array.isArray(target)) {
      const index = arrayIndex(segment);
      if (index === undefined || !Object.hasOwn(target, index)) return undefined;
      target = target[index];
    } else if (isObject(target) && Object.hasOwn(target, segment)) {
      target = target[segment];
    } else {
      return undefined;
    }
  }
  return target;
}

function isObject(value: unknown): value is ManifestObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function manifestContainsComponentType(value: unknown, componentType: string, visited = new Set<object>()): boolean {
  if (Array.isArray(value)) return value.some((entry) => manifestContainsComponentType(entry, componentType, visited));
  if (!isObject(value) || visited.has(value)) return false;
  visited.add(value);
  if (value.type === componentType) return true;
  return Object.values(value).some((entry) => manifestContainsComponentType(entry, componentType, visited));
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (typeof value === 'object' && value !== null || typeof value === 'function')
    && typeof (value as { then?: unknown }).then === 'function';
}
