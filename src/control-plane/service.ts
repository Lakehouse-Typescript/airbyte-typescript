import { createHash, randomBytes } from 'node:crypto';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { ConfigurationError, ProtocolError } from '../core/errors.js';
import { getJsonProperty, setJsonProperty } from '../core/json-value.js';
import { assertCanResetSelectedState, hasUnselectedState } from '../core/state-reset.js';
import { assertSupportedAirbyteProtocolVersion } from '../protocol/compatibility.js';
import { mergeConfiguration, requireSuccessfulCheck, validateConfiguration } from '../core/config.js';
import { runLocalSync } from '../engine/sync.js';
import { ConnectionStateStore } from './connection-state.js';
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
import type { OAuth2TokenUpdate } from '../connectors/http.js';
import { renderJinjaValue } from '../connectors/jinja.js';
import { stringify as stringifyYaml } from 'yaml';
import {
  AirbyteConnectorRegistry,
  ConnectorRegistryError,
  connectorTypeName,
} from '../connectors/registry.js';
import type {
  AirbyteCatalogRole,
  AirbyteConnectorCatalogEntry,
  AirbyteConnectorCatalogSummary,
} from '../connectors/registry.js';
import { isBuiltinConnector, loadConnector } from '../runtime/load-connector.js';
import {
  dockerConnectorCommand,
  ProcessAirbyteDestination,
  ProcessAirbyteSource,
} from '../runtime/process-actor.js';
import type {
  AirbyteDataChannelConfig,
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestinationSyncMode,
  AirbyteDestination,
  AirbyteFileTransferConfig,
  AirbyteLogEnvelope,
  AirbyteMessage,
  AirbyteRecordMessage,
  AirbyteStateMessage,
  AirbyteSource,
  AirbyteSyncMode,
  AirbyteTraceEnvelope,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  DestinationCatalog,
  JsonObject,
  JsonValue,
  StreamDescriptor,
} from '../protocol/types.js';
import {
  buildConnectionConfiguration,
  compileFieldSelectionTransform,
  mergeSourceCatalogChanges,
  normalizeConnectionConfigurations,
  StreamConfigurationError,
} from './stream-config.js';
import {
  refreshModeSupportsStream,
  preserveCatalogGenerationMetadata,
  streamGenerationKey,
  validateCatalogGenerationMetadata,
} from './catalog-generations.js';
import { compileStreamMappers } from './stream-mappers.js';
import {
  assertMappingJobAllowed,
  mappingRefreshBlocksSync,
  requiredMappingRefreshStreams,
  updateMappingRefreshMetadata,
  withoutMappingRefreshMetadata,
} from './mapping-refresh.js';
import { connectionMapperSecretCoordinates, transformConnectionMapperKeys } from './mapper-secrets.js';
import {
  ConnectionDependencyUnavailableError,
  ConnectionUnavailableError,
  ConnectionUpdateConflictError,
  ConnectionWorkspaceConflictError,
  SourceWorkspaceMoveConflictError,
  WorkspaceUnavailableError,
} from './repository-errors.js';
import { assertSelectedDestinationRoutesUnique, createDestinationRoutingPlan } from './destination-routing.js';
import {
  createSecretTextRedactor,
  maskConfigurationSecrets,
  maskedSecretValue,
  preserveMaskedSecretValues,
} from './secrets.js';
import {
  preserveExternalSecretReferences,
  resolveExternalSecretReferences,
} from './external-secrets.js';
import type { ExternalSecretResolver } from './external-secrets.js';
import type { ControlPlaneRepository } from './sqlite-store.js';
import type {
  ApplicationCredentials,
  ApplicationResource,
  ConnectionResource,
  ConnectionSchedule,
  ConnectionConfigurations,
  ConnectorReference,
  ConnectorDefinitionResource,
  ConnectorDefinitionRole,
  CreateConnectorDefinitionInput,
  CreateDeclarativeSourceDefinitionInput,
  CreateConnectionInput,
  CreateDestinationInput,
  CreateSourceInput,
  DestinationResource,
  DeclarativeSourceDefinitionResource,
  JobApiResource,
  JobListFilter,
  JobResource,
  OAuthActorType,
  Page,
  RefreshMode,
  SchemaChangePolicy,
  SchemaChangeSummary,
  SourceResource,
  TagResource,
  StreamPropertiesResponse,
  WorkspaceResource,
  WorkspaceWebhookEventType,
  NamespaceDefinition,
  NonBreakingSchemaUpdatesBehavior,
} from './types.js';
import { firstScheduledRun, nextScheduledRun } from './scheduling.js';
import { ControlPlaneError } from '../error-definitions.js';


interface StreamCacheEntry {
  expiresAt: number;
  response: StreamPropertiesResponse;
}

const maxControlPlaneCacheEntries = 512;

function getLruCacheValue<K, V>(cache: Map<K, V>, key: K): V | undefined {
  const value = cache.get(key);
  if (value === undefined) return undefined;
  cache.delete(key);
  cache.set(key, value);
  return value;
}

function setLruCacheValue<K, V>(cache: Map<K, V>, key: K, value: V): void {
  cache.delete(key);
  cache.set(key, value);
  while (cache.size > maxControlPlaneCacheEntries) {
    const oldest = cache.keys().next();
    if (oldest.done) break;
    cache.delete(oldest.value);
  }
}

function pruneExpiredStreamCache(cache: Map<string, StreamCacheEntry>, now: number): void {
  for (const [key, entry] of cache) {
    if (entry.expiresAt <= now) cache.delete(key);
  }
}

export { ControlPlaneError } from '../error-definitions.js';

export interface ControlPlaneServiceOptions {
  dataDirectory: string;
  sourceConnectors?: Record<string, AirbyteSource>;
  destinationConnectors?: Record<string, AirbyteDestination>;
  connectorRegistry?: AirbyteConnectorRegistry;
  connectorRegistryUrl?: string;
  connectorRegistryCacheTtlMs?: number;
  socketCount?: number;
  externalSecretResolver?: ExternalSecretResolver;
}

export class ControlPlaneService {
  private readonly sourceConnectors: Map<string, AirbyteSource>;
  private readonly destinationConnectors: Map<string, AirbyteDestination>;
  private readonly sourceConnectorLoads = new Map<string, Promise<AirbyteSource>>();
  private readonly destinationConnectorLoads = new Map<string, Promise<AirbyteDestination>>();
  private readonly connectorRegistry: AirbyteConnectorRegistry;
  private readonly streamCache = new Map<string, StreamCacheEntry>();
  private readonly sourceSpecificationCache = new Map<string, Promise<ConnectorSpecification | undefined>>();
  private readonly destinationSpecificationCache = new Map<string, Promise<ConnectorSpecification | undefined>>();

  constructor(
    readonly repository: ControlPlaneRepository,
    readonly options: ControlPlaneServiceOptions,
  ) {
    this.sourceConnectors = new Map(Object.entries(options.sourceConnectors ?? {}));
    this.destinationConnectors = new Map(Object.entries(options.destinationConnectors ?? {}));
    this.connectorRegistry = options.connectorRegistry ?? new AirbyteConnectorRegistry({
      ...(options.connectorRegistryUrl === undefined ? {} : { url: options.connectorRegistryUrl }),
      ...(options.connectorRegistryCacheTtlMs === undefined
        ? {}
        : { cacheTtlMs: options.connectorRegistryCacheTtlMs }),
    });
  }

  private async getSourceConnector(name: string): Promise<AirbyteSource | undefined> {
    const existing = this.sourceConnectors.get(name);
    if (existing) return existing;
    if (!isBuiltinConnector(name, 'source')) return undefined;
    let pending = this.sourceConnectorLoads.get(name);
    if (!pending) {
      pending = loadConnector(name, 'source').catch((error: unknown) => {
        this.sourceConnectorLoads.delete(name);
        throw error;
      });
      this.sourceConnectorLoads.set(name, pending);
    }
    return pending;
  }

  private async getDestinationConnector(name: string): Promise<AirbyteDestination | undefined> {
    const existing = this.destinationConnectors.get(name);
    if (existing) return existing;
    if (!isBuiltinConnector(name, 'destination')) return undefined;
    let pending = this.destinationConnectorLoads.get(name);
    if (!pending) {
      pending = loadConnector(name, 'destination').catch((error: unknown) => {
        this.destinationConnectorLoads.delete(name);
        throw error;
      });
      this.destinationConnectorLoads.set(name, pending);
    }
    return pending;
  }

  async getDefaultWorkspace(): Promise<WorkspaceResource> {
    return await this.repository.getDefaultWorkspace();
  }

  async hasApplications(): Promise<boolean> {
    return await this.repository.hasApplications();
  }

  async listApplications(): Promise<ApplicationResource[]> {
    return await this.repository.listApplications();
  }

  async getApplication(applicationId: string): Promise<ApplicationResource> {
    const application = await this.repository.getApplication(applicationId);
    if (!application) throw new ControlPlaneError(404, 'Application was not found');
    return application;
  }

  async getApplicationAuthentication(clientId: string): Promise<ApplicationCredentials | undefined> {
    return await this.repository.getApplicationCredentials(clientId);
  }

  async createApplication(value: unknown): Promise<ApplicationResource> {
    const body = objectBody(value, 'Application');
    const application = await this.repository.createApplication(nonBlankString(body, 'name'));
    if (!application) throw new ControlPlaneError(409, 'Only one application can be created in this control plane');
    return application;
  }

  async deleteApplication(applicationId: string): Promise<ApplicationResource> {
    const application = await this.repository.deleteApplication(applicationId);
    if (!application) throw new ControlPlaneError(404, 'Application was not found');
    return application;
  }

  async getWorkspace(workspaceId: string): Promise<WorkspaceResource> {
    const workspace = await this.repository.getWorkspace(workspaceId);
    if (!workspace) throw new ControlPlaneError(404, 'Workspace was not found');
    return workspace;
  }

  async listWorkspaces(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<WorkspaceResource>> {
    return await this.repository.listWorkspaces(workspaceIds, limit, offset, includeDeleted);
  }

  async createWorkspace(value: unknown): Promise<WorkspaceResource> {
    const body = objectBody(value, 'Workspace');
    const notifications = body.notifications === undefined
      ? undefined
      : parseWorkspaceNotifications(body.notifications);
    return await this.repository.createWorkspace(nonBlankString(body, 'name'), notifications);
  }

  async patchWorkspace(workspaceId: string, value: unknown): Promise<WorkspaceResource> {
    const existing = await this.getWorkspace(workspaceId);
    const body = objectBody(value, 'Workspace');
    const updated: WorkspaceResource = {
      ...existing,
      name: body.name === undefined ? existing.name : nonBlankString(body, 'name'),
      ...(body.notifications === undefined
        ? {}
        : { notifications: parseWorkspaceNotifications(body.notifications) }),
    };
    const result = await this.repository.updateWorkspace(updated);
    if (!result) throw new ControlPlaneError(404, 'Workspace was not found');
    return result;
  }

  async deleteWorkspace(workspaceId: string): Promise<void> {
    const result = await this.repository.deleteWorkspace(workspaceId);
    if (result.status === 'missing') throw new ControlPlaneError(404, 'Workspace was not found');
    if (result.status === 'busy') {
      throw new ControlPlaneError(409, 'Workspace has an active or retrying job');
    }
    if (result.status === 'last') {
      throw new ControlPlaneError(409, 'The last workspace cannot be deleted');
    }
    await this.removeConnectionStateFiles(result.connectionIds);
  }

  async setWorkspaceOAuthCredentials(workspaceId: string, value: unknown): Promise<void> {
    await this.getWorkspace(workspaceId);
    const body = objectBody(value, 'Workspace OAuth credentials');
    const actorType = requiredString(body, 'actorType');
    if (actorType !== 'source' && actorType !== 'destination') {
      throw new ControlPlaneError(400, 'actorType must be source or destination');
    }
    await this.repository.setWorkspaceOAuthCredentials(
      workspaceId,
      actorType as OAuthActorType,
      nonBlankString(body, 'name'),
      objectField(body, 'configuration', 'OAuth credential configuration'),
    );
  }

  async initiateSourceOAuth(
    value: unknown,
    callbackUrl: string,
  ): Promise<{ redirect_url: string }> {
    return this.initiateActorOAuth('source', value, callbackUrl);
  }

  async initiateDestinationOAuth(
    value: unknown,
    callbackUrl: string,
  ): Promise<{ redirect_url: string }> {
    return this.initiateActorOAuth('destination', value, callbackUrl);
  }

  private async initiateActorOAuth(
    actorType: OAuthActorType,
    value: unknown,
    callbackUrl: string,
  ): Promise<{ redirect_url: string }> {
    const actorLabel = actorType === 'source' ? 'Source' : 'Destination';
    const body = objectBody(value, actorLabel + ' OAuth request');
    const workspaceId = await this.workspaceId(body.workspaceId);
    const connectorTypeField = actorType + 'Type';
    const connectorType = nonBlankString(body, connectorTypeField);
    const redirectUrl = requiredHttpsUrl(body, 'redirectUrl');
    const connector = await this.connectorReference(undefined, connectorType, actorType);
    let specification: ConnectorSpecification;
    try {
      if (actorType === 'source') {
        const temporarySource: SourceResource = {
          sourceId: 'oauth',
          name: connectorType,
          sourceType: connectorType,
          workspaceId,
          configuration: {},
          connector,
          createdAt: new Date().toISOString(),
        };
        specification = await this.createSourceActor(temporarySource).then((actor) => actor.spec());
      } else {
        const temporaryDestination: DestinationResource = {
          destinationId: 'oauth',
          name: connectorType,
          destinationType: connectorType,
          workspaceId,
          configuration: {},
          connector,
          createdAt: new Date().toISOString(),
        };
        specification = await this.createDestinationActor(temporaryDestination).then((actor) => actor.spec());
      }
    } catch (error) {
      throw new ControlPlaneError(400, 'The ' + actorType + ' OAuth specification could not be loaded', { cause: error });
    }
    const advancedAuth = specification.advanced_auth;
    if (advancedAuth?.auth_flow_type !== undefined && advancedAuth.auth_flow_type !== 'oauth2.0') {
      throw new ControlPlaneError(400, 'Only OAuth 2.0 ' + actorType + ' connectors are supported');
    }
    const oauthConfiguration = advancedAuth?.oauth_config_specification;
    const oauthInput = oauthConfiguration?.oauth_connector_input_specification;
    if (!oauthInput || typeof oauthInput.consent_url !== 'string' || typeof oauthInput.access_token_url !== 'string') {
      throw new ControlPlaneError(400, 'The ' + actorType + ' does not declare an OAuth 2.0 flow');
    }

    const userInputSpecification = oauthConfiguration.oauth_user_input_from_connector_config_specification;
    const serverInputSpecification = oauthConfiguration.complete_oauth_server_input_specification;
    const serverOutputSpecification = oauthConfiguration.complete_oauth_server_output_specification;
    const userInput = parseOAuthInputConfiguration(body.oAuthInputConfiguration);
    validateOAuthConfiguration(userInput, userInputSpecification, 'oAuthInputConfiguration');
    const userConfiguration = mapOAuthConfiguration(userInput, userInputSpecification);
    const serverInput = await this.repository.getWorkspaceOAuthCredentials(workspaceId, actorType, connectorType) ?? {};
    validateOAuthConfiguration(serverInput, serverInputSpecification, 'workspace OAuth credentials');
    validateOAuthConfiguration(serverInput, serverOutputSpecification, 'workspace OAuth credentials');
    const serverConfiguration = mapOAuthConfiguration(serverInput, serverOutputSpecification);
    const configuration = mergeConfiguration(userConfiguration, serverConfiguration);

    const state = createOAuthState(oauthInput.state);
    const templateScope = createOAuthTemplateScope(oauthInput, configuration, serverInput, callbackUrl, state);
    let consentUrl: string;
    try {
      consentUrl = requireRenderedHttpsUrl(
        renderOAuthTemplates(oauthInput.consent_url, templateScope),
        'The ' + actorType + ' OAuth consent URL',
      );
    } catch (error) {
      if (error instanceof ControlPlaneError) throw error;
      throw new ControlPlaneError(400, 'The ' + actorType + ' OAuth consent URL could not be rendered', { cause: error });
    }

    const context: JsonObject = {
      workspaceId,
      actorType,
      [connectorTypeField]: connectorType,
      redirectUrl,
      callbackUrl,
      stateKey: optionalOAuthString(oauthInput.state_key, 'state'),
      authCodeKey: optionalOAuthString(oauthInput.auth_code_key, 'code'),
      accessTokenUrl: oauthInput.access_token_url,
      templateScope,
      configuration,
      ...(oauthInput.access_token_params === undefined
        ? {}
        : { accessTokenParams: oauthInput.access_token_params as JsonObject }),
      ...(oauthInput.access_token_headers === undefined
        ? {}
        : { accessTokenHeaders: oauthInput.access_token_headers as JsonObject }),
      ...(oauthInput.extract_output === undefined ? {} : { extractOutput: oauthInput.extract_output }),
      ...(oauthConfiguration.complete_oauth_output_specification === undefined
        ? {}
        : { completeOAuthOutputSpecification: oauthConfiguration.complete_oauth_output_specification }),
    };
    await this.repository.createOAuthRequest(
      workspaceId,
      state,
      context,
      new Date(Date.now() + 10 * 60_000).toISOString(),
    );
    return { redirect_url: consentUrl };
  }

  async completeSourceOAuthCallback(parameters: URLSearchParams): Promise<string> {
    return this.completeOAuthCallback(parameters);
  }

  async completeOAuthCallback(parameters: URLSearchParams): Promise<string> {
    let state: string | undefined;
    let context: JsonObject | undefined;
    let candidates = 0;
    for (const candidate of parameters.values()) {
      candidates += 1;
      if (candidates > 64 || candidate.length === 0 || candidate.length > 2048) continue;
      const found = await this.repository.consumeOAuthRequest(candidate);
      if (found) {
        state = candidate;
        context = found;
        break;
      }
    }
    if (!state || !context) throw new ControlPlaneError(400, 'OAuth state is missing, expired, or invalid');

    const redirectUrl = requiredContextString(context, 'redirectUrl');
    const redirect = new URL(redirectUrl);
    const workspaceId = requiredContextString(context, 'workspaceId');
    const actorType: OAuthActorType = context.actorType === 'destination' ? 'destination' : 'source';
    const connectorTypeField = actorType + 'Type';
    const connectorType = Object.hasOwn(context, connectorTypeField) && typeof context[connectorTypeField] === 'string'
      ? context[connectorTypeField] as string
      : requiredContextString(context, 'sourceType');
    const providerError = parameters.get('error');
    if (providerError) {
      redirect.searchParams.set('error', /^[\w.-]{1,128}$/u.test(providerError) ? providerError : 'oauth_failed');
      return redirect.toString();
    }

    try {
      const authCodeKey = requiredContextString(context, 'authCodeKey');
      const authCode = parameters.get(authCodeKey);
      if (!authCode) throw new Error('The OAuth provider did not return an authorization code');
      const templateScope = objectField(context, 'templateScope', 'OAuth template context');
      templateScope.auth_code_value = authCode;
      templateScope.auth_code_param = authCodeKey + '=' + encodeURIComponent(authCode);
      const accessTokenUrl = requireRenderedHttpsUrl(
        renderOAuthTemplates(requiredContextString(context, 'accessTokenUrl'), templateScope),
        'The ' + actorType + ' OAuth access token URL',
      );
      const requestHeaders = context.accessTokenHeaders === undefined
        ? {}
        : stringHeaders(renderOAuthTemplates(context.accessTokenHeaders, templateScope));
      const requestParams = context.accessTokenParams === undefined
        ? undefined
        : renderOAuthTemplates(context.accessTokenParams, templateScope);
      if (requestParams !== undefined && !isJsonObject(requestParams)) {
        throw new Error('The OAuth access token parameters must render to an object');
      }
      const response = await fetch(accessTokenUrl, {
        method: 'POST',
        headers: {
          ...(requestParams === undefined ? {} : { 'content-type': 'application/json' }),
          ...requestHeaders,
        },
        ...(requestParams === undefined ? {} : { body: JSON.stringify(requestParams) }),
        signal: AbortSignal.timeout(30_000),
        redirect: 'error',
      });
      const responseText = await readOAuthResponse(response, 1024 * 1024);
      if (!response.ok) throw new Error('The OAuth provider rejected the token exchange');
      let tokenResponse: JsonObject;
      try {
        tokenResponse = objectBody(JSON.parse(responseText) as unknown, 'OAuth token response');
      } catch (error) {
        throw new Error('The OAuth provider returned an invalid token response', { cause: error });
      }

      const configuration = objectField(context, 'configuration', 'OAuth ' + actorType + ' configuration');
      const outputSpecification = context.completeOAuthOutputSpecification;
      const oauthOutput = mapOAuthOutput(tokenResponse, outputSpecification, context.extractOutput);
      const finalConfiguration = mergeConfiguration(configuration, oauthOutput);
      const secretId = await this.repository.createSecret(
        workspaceId,
        JSON.stringify({ [connectorTypeField]: connectorType, configuration: finalConfiguration }),
      );
      redirect.searchParams.set('secret_id', secretId);
      return redirect.toString();
    } catch {
      redirect.searchParams.set('error', 'oauth_failed');
      return redirect.toString();
    }
  }

  async listTags(workspaceIds?: string[]): Promise<TagResource[]> {
    return await this.repository.listTags(workspaceIds);
  }

  async getTag(tagId: string): Promise<TagResource> {
    const tag = await this.repository.getTag(tagId);
    if (!tag) throw new ControlPlaneError(404, 'Tag was not found');
    return tag;
  }

  async createTag(value: unknown): Promise<TagResource> {
    const body = objectBody(value, 'Tag');
    const workspaceId = await this.workspaceId(nonBlankString(body, 'workspaceId'));
    const tag = {
      workspaceId,
      name: tagName(body, 'name'),
      color: tagColor(body, 'color'),
    };
    try {
      const created = await this.repository.createTag(tag);
      if (!created) throw new ControlPlaneError(400, 'A workspace can have at most 100 tags');
      return created;
    } catch (error) {
      if (isUniqueConstraintError(error)) {
        throw new ControlPlaneError(409, 'Tag with same name already exists', { cause: error });
      }
      throw error;
    }
  }

  async updateTag(tagId: string, value: unknown): Promise<TagResource> {
    const existing = await this.getTag(tagId);
    const body = objectBody(value, 'Tag');
    const updated: TagResource = {
      ...existing,
      name: tagName(body, 'name'),
      color: tagColor(body, 'color'),
    };
    try {
      const result = await this.repository.updateTag(updated);
      if (!result) throw new ControlPlaneError(404, 'Tag was not found');
      return result;
    } catch (error) {
      if (isUniqueConstraintError(error)) {
        throw new ControlPlaneError(409, 'Tag with same name already exists', { cause: error });
      }
      throw error;
    }
  }

  private async resolveConnectionTags(workspaceId: string, value: unknown): Promise<TagResource[]> {
    const tagIds = connectionTagIds(value);
    return Promise.all(tagIds.map(async (tagId) => {
      const tag = await this.repository.getTag(tagId);
      if (!tag || tag.workspaceId !== workspaceId) {
        throw new ControlPlaneError(400, 'Every tag must belong to the connection workspace');
      }
      return tag;
    }));
  }

  async deleteTag(tagId: string): Promise<void> {
    if (!await this.repository.deleteTag(tagId)) throw new ControlPlaneError(404, 'Tag was not found');
  }

  async listConnectorCatalog(
    role: AirbyteCatalogRole | undefined,
    search: string | undefined,
    limit: number,
    offset: number,
  ): Promise<Page<AirbyteConnectorCatalogSummary>> {
    const entries = await this.readConnectorCatalog(() => this.connectorRegistry.list(role, search));
    return {
      data: entries.slice(offset, offset + limit),
      total: entries.length,
      limit,
      offset,
    };
  }

  async getConnectorCatalogEntry(definitionId: string): Promise<AirbyteConnectorCatalogEntry> {
    const entry = await this.readConnectorCatalog(
      () => this.connectorRegistry.getByDefinitionId(definitionId),
    );
    if (!entry) throw new ControlPlaneError(404, 'Connector catalog entry was not found');
    return entry;
  }

  async getSourceConnectorSpecification(connectorName: string): Promise<ConnectorSpecification> {
    const connector = await this.getSourceConnector(connectorName);
    if (!connector) throw new ControlPlaneError(404, 'Source connector was not found');
    return withProtocolValidationSource(connector).spec();
  }

  async getDestinationConnectorSpecification(connectorName: string): Promise<ConnectorSpecification> {
    const connector = await this.getDestinationConnector(connectorName);
    if (!connector) throw new ControlPlaneError(404, 'Destination connector was not found');
    return withProtocolValidationDestination(connector).spec();
  }

  async listConnectorDefinitions(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    limit: number,
    offset: number,
  ): Promise<Page<ConnectorDefinitionResource>> {
    const id = await this.workspaceId(workspaceId);
    return await this.repository.listConnectorDefinitions(id, role, limit, offset);
  }

  async getConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): Promise<ConnectorDefinitionResource> {
    const id = await this.workspaceId(workspaceId);
    const definition = await this.repository.getConnectorDefinition(id, role, definitionId);
    if (!definition) throw new ControlPlaneError(404, 'Connector definition was not found');
    return definition;
  }

  async createConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    value: unknown,
  ): Promise<ConnectorDefinitionResource> {
    const body = objectBody(value, 'Connector definition');
    const input: CreateConnectorDefinitionInput = {
      workspaceId: await this.workspaceId(workspaceId),
      role,
      name: nonBlankString(body, 'name'),
      dockerRepository: nonBlankString(body, 'dockerRepository'),
      dockerImageTag: nonBlankString(body, 'dockerImageTag'),
      ...(body.documentationUrl === undefined
        ? {}
        : { documentationUrl: requiredHttpUrl(body, 'documentationUrl') }),
    };
    try {
      return await this.repository.createConnectorDefinition(input);
    } catch (error) {
      if (isUniqueConstraintError(error)) {
        throw new ControlPlaneError(409, 'A connector definition with this name already exists in the workspace', {
          cause: error,
        });
      }
      throw error;
    }
  }

  async updateConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
    value: unknown,
  ): Promise<ConnectorDefinitionResource> {
    const existing = await this.getConnectorDefinition(workspaceId, role, definitionId);
    const body = objectBody(value, 'Connector definition update');
    const updated: ConnectorDefinitionResource = {
      ...existing,
      name: nonBlankString(body, 'name'),
      dockerRepository: body.dockerRepository === undefined
        ? existing.dockerRepository
        : nonBlankString(body, 'dockerRepository'),
      dockerImageTag: nonBlankString(body, 'dockerImageTag'),
      ...(body.documentationUrl === undefined
        ? existing.documentationUrl === undefined ? {} : { documentationUrl: existing.documentationUrl }
        : { documentationUrl: requiredHttpUrl(body, 'documentationUrl') }),
      updatedAt: new Date().toISOString(),
    };
    try {
      const saved = await this.repository.updateConnectorDefinition(updated);
      if (!saved) throw new ControlPlaneError(404, 'Connector definition was not found');
      this.streamCache.clear();
      return saved;
    } catch (error) {
      if (isUniqueConstraintError(error)) {
        throw new ControlPlaneError(409, 'A connector definition with this name already exists in the workspace', {
          cause: error,
        });
      }
      throw error;
    }
  }

  async deleteConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): Promise<ConnectorDefinitionResource> {
    const definition = await this.getConnectorDefinition(workspaceId, role, definitionId);
    const result = await this.repository.deleteConnectorDefinition(
      definition.workspaceId,
      role,
      definition.id,
    );
    if (result === 'in-use') {
      throw new ControlPlaneError(409, 'Connector definition is used by a source or destination');
    }
    if (result === 'missing') throw new ControlPlaneError(404, 'Connector definition was not found');
    this.streamCache.clear();
    return definition;
  }

  async listDeclarativeSourceDefinitions(
    workspaceId: string,
    limit: number,
    offset: number,
  ): Promise<Page<DeclarativeSourceDefinitionResource>> {
    return await this.repository.listDeclarativeSourceDefinitions(await this.workspaceId(workspaceId), limit, offset);
  }

  async parseDeclarativeSourceYaml(workspaceId: string, value: unknown): Promise<JsonObject> {
    await this.workspaceId(workspaceId);
    const body = objectBody(value, 'Declarative source YAML request');
    try {
      const { parseManifest, DeclarativeManifestSource } = await import('../connectors/declarative.js');
      const manifest = parseManifest(nonBlankString(body, 'yaml'));
      new DeclarativeManifestSource(manifest);
      return manifest as unknown as JsonObject;
    } catch (error) {
      throw new ControlPlaneError(
        400,
        error instanceof Error ? error.message : 'Invalid declarative source YAML',
        { cause: error },
      );
    }
  }

  async formatDeclarativeSourceYaml(workspaceId: string, value: unknown): Promise<{ yaml: string }> {
    await this.workspaceId(workspaceId);
    const body = objectBody(value, 'Declarative source YAML format request');
    const manifest = objectField(body, 'manifest', 'Declarative source manifest');
    try {
      const { DeclarativeManifestSource } = await import('../connectors/declarative.js');
      new DeclarativeManifestSource(manifest);
      return { yaml: stringifyYaml(manifest) };
    } catch (error) {
      throw new ControlPlaneError(
        400,
        error instanceof Error ? error.message : 'Invalid declarative source manifest',
        { cause: error },
      );
    }
  }

  async getDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): Promise<DeclarativeSourceDefinitionResource> {
    const id = await this.workspaceId(workspaceId);
    const definition = await this.repository.getDeclarativeSourceDefinition(id, definitionId);
    if (!definition) throw new ControlPlaneError(404, 'Declarative source definition was not found');
    return definition;
  }

  async createDeclarativeSourceDefinition(
    workspaceId: string,
    value: unknown,
  ): Promise<DeclarativeSourceDefinitionResource> {
    const body = objectBody(value, 'Declarative source definition');
    const input: CreateDeclarativeSourceDefinitionInput = {
      workspaceId: await this.workspaceId(workspaceId),
      name: nonBlankString(body, 'name'),
      manifest: objectField(body, 'manifest', 'Declarative source manifest'),
      ...(body.version === undefined ? {} : { version: nonNegativeVersion(body.version, 'version') }),
    };
    try {
      const { DeclarativeManifestSource } = await import('../connectors/declarative.js');
      new DeclarativeManifestSource(input.manifest);
      return await this.repository.createDeclarativeSourceDefinition(input);
    } catch (error) {
      if (isUniqueConstraintError(error)) {
        throw new ControlPlaneError(409, 'A declarative source definition with this name already exists in the workspace', {
          cause: error,
        });
      }
      if (error instanceof ControlPlaneError) throw error;
      throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid declarative source manifest', {
        cause: error,
      });
    }
  }

  async updateDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
    value: unknown,
  ): Promise<DeclarativeSourceDefinitionResource> {
    const existing = await this.getDeclarativeSourceDefinition(workspaceId, definitionId);
    const body = objectBody(value, 'Declarative source definition update');
    const manifest = objectField(body, 'manifest', 'Declarative source manifest');
    const version = body.version === undefined
      ? existing.version + 1
      : nonNegativeVersion(body.version, 'version');
    if (!Number.isSafeInteger(version)) {
      throw new ControlPlaneError(400, 'version must be a non-negative safe integer');
    }
    const updated: DeclarativeSourceDefinitionResource = {
      ...existing,
      manifest,
      version,
      updatedAt: new Date().toISOString(),
    };
    try {
      const { DeclarativeManifestSource } = await import('../connectors/declarative.js');
      new DeclarativeManifestSource(manifest);
      const saved = await this.repository.updateDeclarativeSourceDefinition(updated);
      if (!saved) throw new ControlPlaneError(404, 'Declarative source definition was not found');
      this.streamCache.clear();
      this.sourceSpecificationCache.clear();
      return saved;
    } catch (error) {
      if (error instanceof ControlPlaneError) throw error;
      throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid declarative source manifest', {
        cause: error,
      });
    }
  }

  async deleteDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): Promise<DeclarativeSourceDefinitionResource> {
    const definition = await this.getDeclarativeSourceDefinition(workspaceId, definitionId);
    const result = await this.repository.deleteDeclarativeSourceDefinition(definition.workspaceId, definition.id);
    if (result === 'in-use') {
      throw new ControlPlaneError(409, 'Declarative source definition is used by a source');
    }
    if (result === 'missing') throw new ControlPlaneError(404, 'Declarative source definition was not found');
    this.streamCache.clear();
    return definition;
  }

  async createSource(value: unknown): Promise<SourceResource> {
    const body = objectBody(value, 'Source');
    const workspaceId = await this.workspaceId(body.workspaceId);
    const definitionId = body.definitionId === undefined ? undefined : requiredString(body, 'definitionId');
    if (definitionId !== undefined && body.connector !== undefined) {
      throw new ControlPlaneError(400, 'Provide definitionId or connector, not both');
    }
    const definition = definitionId === undefined
      ? undefined
      : await this.repository.getConnectorDefinition(workspaceId, 'source', definitionId);
    const declarativeDefinition = definitionId === undefined || definition !== undefined
      ? undefined
      : await this.repository.getDeclarativeSourceDefinition(workspaceId, definitionId);
    const catalogEntry = definitionId === undefined || definition !== undefined || declarativeDefinition !== undefined
      ? undefined
      : await this.catalogEntryById(definitionId, 'source');
    if (definitionId !== undefined && definition === undefined
      && declarativeDefinition === undefined && catalogEntry === undefined) {
      throw new ControlPlaneError(404, 'Connector definition was not found');
    }
    const sourceType = body.sourceType === undefined
      ? definition?.name
        ?? declarativeDefinition?.name
        ?? (catalogEntry === undefined ? requiredString(body, 'sourceType') : connectorTypeName(catalogEntry))
      : requiredString(body, 'sourceType');
    const connector = declarativeDefinition !== undefined
      ? { kind: 'declarative' as const, definitionId: declarativeDefinition.id }
      : definition === undefined
      ? catalogEntry === undefined
        ? await this.connectorReference(body.connector, sourceType, 'source')
        : { kind: 'catalog' as const, entry: catalogEntry }
      : { kind: 'definition' as const, definitionId: definition.id };
    let configuration = body.configuration === undefined && body.secretId !== undefined
      ? {}
      : objectField(body, 'configuration', 'Source configuration');
    if (body.secretId !== undefined) {
      const secretId = requiredString(body, 'secretId');
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        workspaceId,
        secretId,
        'source',
        sourceType,
      ));
    }
    const input: CreateSourceInput = {
      name: requiredString(body, 'name'),
      sourceType,
      workspaceId,
      configuration,
      connector,
    };
    try {
      return this.sourceForApi(await this.repository.createSource(input));
    } catch (error) {
      if (error instanceof WorkspaceUnavailableError) throw new ControlPlaneError(404, error.message, { cause: error });
      throw error;
    }
  }

  async getSource(sourceId: string): Promise<SourceResource> {
    const source = await this.repository.getSource(sourceId);
    if (!source || source.deletedAt !== undefined) throw new ControlPlaneError(404, 'Source was not found');
    return source;
  }

  async getSourceForApi(sourceId: string): Promise<SourceResource> {
    return this.sourceForApi(await this.getSource(sourceId));
  }

  async patchSource(sourceId: string, value: unknown): Promise<SourceResource> {
    const body = objectBody(value, 'Source update');
    const existing = await this.getSource(sourceId);
    let configuration = body.configuration === undefined
      ? existing.configuration
      : await this.updatedConfiguration(
        existing.configuration,
        objectField(body, 'configuration', 'Source configuration'),
        await this.sourceSpecification(existing),
        true,
      );
    const workspaceId = body.workspaceId === undefined ? existing.workspaceId : await this.workspaceId(body.workspaceId);
    if (body.secretId !== undefined) {
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        workspaceId,
        requiredString(body, 'secretId'),
        'source',
        existing.sourceType,
      ));
    }
    const updated: SourceResource = {
      ...existing,
      name: body.name === undefined ? existing.name : requiredString(body, 'name'),
      workspaceId,
      configuration,
    };
    const source = await this.saveSourceUpdate(updated);
    this.invalidateSourceStreamCache(sourceId);
    return this.sourceForApi(source);
  }

  async replaceSource(sourceId: string, value: unknown): Promise<SourceResource> {
    const body = objectBody(value, 'Source update');
    const existing = await this.getSource(sourceId);
    let configuration = await this.updatedConfiguration(
      existing.configuration,
      objectField(body, 'configuration', 'Source configuration'),
      await this.sourceSpecification(existing),
      false,
    );
    const workspaceId = body.workspaceId === undefined ? existing.workspaceId : await this.workspaceId(body.workspaceId);
    if (body.secretId !== undefined) {
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        workspaceId,
        requiredString(body, 'secretId'),
        'source',
        existing.sourceType,
      ));
    }
    const source = await this.saveSourceUpdate({
      ...existing,
      name: requiredString(body, 'name'),
      workspaceId,
      configuration,
    });
    this.invalidateSourceStreamCache(sourceId);
    return this.sourceForApi(source);
  }

  private async saveSourceUpdate(source: SourceResource): Promise<SourceResource> {
    const existing = await this.getSource(source.sourceId);
    if (existing.workspaceId !== source.workspaceId && existing.connector.kind === 'definition') {
      const definition = await this.repository.getConnectorDefinition(
        source.workspaceId,
        'source',
        existing.connector.definitionId,
      );
      if (!definition) {
        throw new ControlPlaneError(409, 'The source connector definition must be available in the target workspace');
      }
    }
    if (existing.workspaceId !== source.workspaceId && existing.connector.kind === 'declarative') {
      const definition = await this.repository.getDeclarativeSourceDefinition(
        source.workspaceId,
        existing.connector.definitionId,
      );
      if (!definition) {
        throw new ControlPlaneError(409, 'The declarative source definition must be available in the target workspace');
      }
    }
    try {
      return await this.repository.updateSource(source);
    } catch (error) {
      if (error instanceof WorkspaceUnavailableError) throw new ControlPlaneError(404, error.message, { cause: error });
      if (error instanceof SourceWorkspaceMoveConflictError) {
        throw new ControlPlaneError(409, error.message, { cause: error });
      }
      throw error;
    }
  }

  async listSources(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<SourceResource>> {
    const page = await this.repository.listSources(workspaceIds, limit, offset, includeDeleted);
    return { ...page, data: await Promise.all(page.data.map((source) => this.sourceForApi(source))) };
  }

  async deleteSource(sourceId: string): Promise<void> {
    await this.getSource(sourceId);
    const result = await this.repository.deleteSource(sourceId);
    if (result.status === 'busy') {
      throw new ControlPlaneError(409, 'Source has a connection with an active or retrying job');
    }
    if (result.status === 'missing') throw new ControlPlaneError(404, 'Source was not found');
    this.invalidateSourceStreamCache(sourceId);
    await this.removeConnectionStateFiles(result.connectionIds);
  }

  async createDestination(value: unknown): Promise<DestinationResource> {
    const body = objectBody(value, 'Destination');
    const workspaceId = await this.workspaceId(body.workspaceId);
    const definitionId = body.definitionId === undefined ? undefined : requiredString(body, 'definitionId');
    if (definitionId !== undefined && body.connector !== undefined) {
      throw new ControlPlaneError(400, 'Provide definitionId or connector, not both');
    }
    const definition = definitionId === undefined
      ? undefined
      : await this.repository.getConnectorDefinition(workspaceId, 'destination', definitionId);
    const catalogEntry = definitionId === undefined || definition !== undefined
      ? undefined
      : await this.catalogEntryById(definitionId, 'destination');
    if (definitionId !== undefined && definition === undefined && catalogEntry === undefined) {
      throw new ControlPlaneError(404, 'Connector definition was not found');
    }
    const destinationType = body.destinationType === undefined
      ? definition?.name ?? (catalogEntry === undefined ? requiredString(body, 'destinationType') : connectorTypeName(catalogEntry))
      : requiredString(body, 'destinationType');
    const connector = definition === undefined
      ? catalogEntry === undefined
        ? await this.connectorReference(body.connector, destinationType, 'destination')
        : { kind: 'catalog' as const, entry: catalogEntry }
      : { kind: 'definition' as const, definitionId: definition.id };
    let configuration = body.configuration === undefined && body.secretId !== undefined
      ? {}
      : objectField(body, 'configuration', 'Destination configuration');
    if (body.secretId !== undefined) {
      const secretId = requiredString(body, 'secretId');
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        workspaceId,
        secretId,
        'destination',
        destinationType,
      ));
    }
    const input: CreateDestinationInput = {
      name: requiredString(body, 'name'),
      destinationType,
      workspaceId,
      configuration,
      connector,
    };
    try {
      return this.destinationForApi(await this.repository.createDestination(input));
    } catch (error) {
      if (error instanceof WorkspaceUnavailableError) throw new ControlPlaneError(404, error.message, { cause: error });
      throw error;
    }
  }

  async getDestination(destinationId: string): Promise<DestinationResource> {
    const destination = await this.repository.getDestination(destinationId);
    if (!destination || destination.deletedAt !== undefined) {
      throw new ControlPlaneError(404, 'Destination was not found');
    }
    return destination;
  }

  async getDestinationForApi(destinationId: string): Promise<DestinationResource> {
    return this.destinationForApi(await this.getDestination(destinationId));
  }

  async patchDestination(destinationId: string, value: unknown): Promise<DestinationResource> {
    const body = objectBody(value, 'Destination update');
    const existing = await this.getDestination(destinationId);
    let configuration = body.configuration === undefined
      ? existing.configuration
      : await this.updatedConfiguration(
        existing.configuration,
        objectField(body, 'configuration', 'Destination configuration'),
        await this.destinationSpecification(existing),
        true,
      );
    if (body.secretId !== undefined) {
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        existing.workspaceId,
        requiredString(body, 'secretId'),
        'destination',
        existing.destinationType,
      ));
    }
    const destination = await this.repository.updateDestination({
      ...existing,
      name: body.name === undefined ? existing.name : requiredString(body, 'name'),
      configuration,
    });
    this.invalidateDestinationStreamCache(destinationId);
    return this.destinationForApi(destination);
  }

  async replaceDestination(destinationId: string, value: unknown): Promise<DestinationResource> {
    const body = objectBody(value, 'Destination update');
    const existing = await this.getDestination(destinationId);
    let configuration = await this.updatedConfiguration(
      existing.configuration,
      objectField(body, 'configuration', 'Destination configuration'),
      await this.destinationSpecification(existing),
      false,
    );
    if (body.secretId !== undefined) {
      configuration = mergeConfiguration(configuration, await this.oauthSecretConfiguration(
        existing.workspaceId,
        requiredString(body, 'secretId'),
        'destination',
        existing.destinationType,
      ));
    }
    const destination = await this.repository.updateDestination({
      ...existing,
      name: requiredString(body, 'name'),
      configuration,
    });
    this.invalidateDestinationStreamCache(destinationId);
    return this.destinationForApi(destination);
  }

  async listDestinations(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<DestinationResource>> {
    const page = await this.repository.listDestinations(workspaceIds, limit, offset, includeDeleted);
    return { ...page, data: await Promise.all(page.data.map((destination) => this.destinationForApi(destination))) };
  }

  async deleteDestination(destinationId: string): Promise<void> {
    await this.getDestination(destinationId);
    const result = await this.repository.deleteDestination(destinationId);
    if (result.status === 'busy') {
      throw new ControlPlaneError(409, 'Destination has a connection with an active or retrying job');
    }
    if (result.status === 'missing') throw new ControlPlaneError(404, 'Destination was not found');
    this.invalidateDestinationStreamCache(destinationId);
    await this.removeConnectionStateFiles(result.connectionIds);
  }

  async getSourceSpecification(sourceId: string): Promise<ConnectorSpecification> {
    return (await this.createSourceActor(await this.getSource(sourceId))).spec();
  }

  async getDestinationSpecification(destinationId: string): Promise<ConnectorSpecification> {
    return (await this.createDestinationActor(await this.getDestination(destinationId))).spec();
  }

  async discoverDestinationCatalog(destinationId: string): Promise<DestinationCatalog> {
    const destination = await this.getDestination(destinationId);
    const actor = await this.createDestinationActor(destination);
    const discover = actor.discover;
    if (discover === undefined) {
      throw new ControlPlaneError(
        501,
        'Destination does not support catalog discovery',
        undefined,
        true,
      );
    }

    const specification = await actor.spec();
    assertAirbyteMessage(specEnvelope(specification), 'Destination specification');
    const resolved = await resolveExternalSecretReferences(
      destination.configuration,
      destination.workspaceId,
      this.options.externalSecretResolver,
    );
    const redact = createSecretTextRedactor(
      [{ configuration: resolved.configuration, specification }],
      resolved.secretValues,
    );
    try {
      validateConfiguration(specification, resolved.configuration);
      const catalog = await discover.call(actor, resolved.configuration);
      assertDestinationCatalog(catalog, 'Destination discovery result');
      assertAirbyteMessage(destinationCatalogEnvelope(catalog), 'Destination discovery result');
      return catalog;
    } catch (error) {
      throw redactConnectorError(error, redact);
    }
  }

  async checkSource(sourceId: string): Promise<AirbyteConnectionStatus> {
    const source = await this.getSource(sourceId);
    const actor = await this.createSourceActor(source);
    const specification = await this.sourceSpecification(source, actor);
    const resolved = await resolveExternalSecretReferences(
      source.configuration,
      source.workspaceId,
      this.options.externalSecretResolver,
    );
    const redact = createSecretTextRedactor(
      [{ configuration: resolved.configuration, specification }],
      resolved.secretValues,
    );
    try {
      const status = await actor.check(resolved.configuration);
      return status.message === undefined ? status : { ...status, message: redact(status.message) };
    } catch (error) {
      throw redactConnectorError(error, redact);
    }
  }

  async checkDestination(destinationId: string): Promise<AirbyteConnectionStatus> {
    const destination = await this.getDestination(destinationId);
    const actor = await this.createDestinationActor(destination);
    const specification = await this.destinationSpecification(destination, actor);
    const resolved = await resolveExternalSecretReferences(
      destination.configuration,
      destination.workspaceId,
      this.options.externalSecretResolver,
    );
    const redact = createSecretTextRedactor(
      [{ configuration: resolved.configuration, specification }],
      resolved.secretValues,
    );
    try {
      const status = await actor.check(resolved.configuration);
      return status.message === undefined ? status : { ...status, message: redact(status.message) };
    } catch (error) {
      throw redactConnectorError(error, redact);
    }
  }

  async getStreamProperties(
    sourceId: string,
    destinationId?: string,
    ignoreCache = false,
  ): Promise<StreamPropertiesResponse> {
    const source = await this.getSource(sourceId);
    const destination = destinationId === undefined ? undefined : await this.getDestination(destinationId);
    if (destination && source.workspaceId !== destination.workspaceId) {
      throw new ControlPlaneError(400, 'Source and destination must belong to the same workspace');
    }
    const cacheKey = sourceId + '\u0000' + (destinationId ?? '');
    const now = Date.now();
    const cached = ignoreCache ? undefined : getLruCacheValue(this.streamCache, cacheKey);
    if (cached !== undefined) {
      if (cached.expiresAt > now) return cached.response;
      this.streamCache.delete(cacheKey);
    }

    const sourceActor = await this.createSourceActor(source);
    const sourceSpecification = await this.sourceSpecification(source, sourceActor);
    const sourceConfiguration = await resolveExternalSecretReferences(
      source.configuration,
      source.workspaceId,
      this.options.externalSecretResolver,
    );
    const destinationActor = destination ? await this.createDestinationActor(destination) : undefined;
    const destinationSpecification = destinationActor ? await destinationActor.spec() : undefined;
    const redactText = createSecretTextRedactor([
      { configuration: sourceConfiguration.configuration, specification: sourceSpecification },
      ...(destination === undefined
        ? []
        : [{ configuration: destination.configuration, specification: destinationSpecification }]),
    ], sourceConfiguration.secretValues);
    let discovered: Awaited<ReturnType<AirbyteSource['discover']>>;
    try {
      discovered = await sourceActor.discover(sourceConfiguration.configuration);
    } catch (error) {
      throw redactConnectorError(error, redactText);
    }
    const destinationModes = destinationSpecification?.supported_destination_sync_modes?.length
      ? destinationSpecification.supported_destination_sync_modes
      : ['append' as const];
    const response: StreamPropertiesResponse = {
      streams: discovered.streams.map((stream) => ({
        streamName: stream.name,
        ...(stream.namespace === undefined ? {} : { streamNamespace: stream.namespace }),
        jsonSchema: stream.json_schema,
        syncModes: connectionSyncModes(
          stream.supported_sync_modes?.length ? stream.supported_sync_modes : ['full_refresh'],
          destinationModes,
        ),
        propertyFields: propertyFieldPaths(stream.json_schema),
        supportedSyncModes: stream.supported_sync_modes ?? ['full_refresh'],
        sourceDefinedCursorField: stream.source_defined_cursor ?? false,
        sourceDefinedCursor: stream.source_defined_cursor ?? false,
        defaultCursorField: stream.default_cursor_field ?? [],
        sourceDefinedPrimaryKey: stream.source_defined_primary_key ?? [],
        destinationSyncModes: destinationModes,
      })),
    };
    pruneExpiredStreamCache(this.streamCache, Date.now());
    setLruCacheValue(this.streamCache, cacheKey, { response, expiresAt: Date.now() + 60_000 });
    return response;
  }

  async createConnection(value: unknown): Promise<ConnectionResource> {
    const body = objectBody(value, 'Connection');
    const source = await this.getSource(requiredString(body, 'sourceId'));
    const destination = await this.getDestination(requiredString(body, 'destinationId'));
    if (source.workspaceId !== destination.workspaceId) {
      throw new ControlPlaneError(400, 'Source and destination must belong to the same workspace');
    }
    const tags = body.tagIds === undefined ? [] : await this.resolveConnectionTags(source.workspaceId, body.tagIds);
    if (body.catalog !== undefined && body.configurations !== undefined) {
      throw new ControlPlaneError(400, 'Provide configurations or the local catalog extension, not both');
    }
    const schedule = parseSchedule(body);
    const namespaceDefinition = parseNamespaceDefinition(body.namespaceDefinition, 'destination');
    const namespaceFormat = parseNamespaceFormat(body.namespaceFormat);
    const prefix = parseConnectionPrefix(body.prefix, '');
    const status = connectionStatus(body.status, 'active');
    const schemaChangePolicy = parseConnectionSchemaChangePolicy(body, 'approve_changes');
    let nextRunAt: string | undefined;
    try {
      const firstRun = firstScheduledRun(schedule, new Date());
      nextRunAt = status === 'active' ? firstRun : undefined;
    } catch (error) {
      throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid connection schedule');
    }

    let catalog: ConfiguredAirbyteCatalog | undefined;
    let configurations: ConnectionConfigurations | undefined;
    let sourceCatalog: AirbyteCatalog | undefined;
    if (body.catalog !== undefined) {
      catalog = configuredCatalog(body.catalog);
      try {
        compileStreamMappers(catalog);
      } catch (error) {
        throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid stream mapper configuration');
      }
    } else {
      const sourceActor = await this.createSourceActor(source);
      const destinationActor = await this.createDestinationActor(destination);
      const sourceSpecification = await this.sourceSpecification(source, sourceActor);
      const destinationSpecification = await destinationActor.spec();
      const sourceConfiguration = await resolveExternalSecretReferences(
        source.configuration,
        source.workspaceId,
        this.options.externalSecretResolver,
      );
      const redactText = createSecretTextRedactor([
        { configuration: sourceConfiguration.configuration, specification: sourceSpecification },
        { configuration: destination.configuration, specification: destinationSpecification },
      ], sourceConfiguration.secretValues);
      let discovered: Awaited<ReturnType<AirbyteSource['discover']>>;
      try {
        discovered = await sourceActor.discover(sourceConfiguration.configuration);
      } catch (error) {
        throw redactConnectorError(error, redactText);
      }
      sourceCatalog = discovered;
      try {
        const built = buildConnectionConfiguration(
          body.configurations,
          discovered,
          destinationSpecification,
        );
        catalog = built.catalog;
        configurations = built.configurations;
      } catch (error) {
        if (error instanceof StreamConfigurationError) {
          throw new ControlPlaneError(400, error.message, { cause: error });
        }
        throw error;
      }
    }

    const createdMapperSecrets = new Set<string>();
    const securedMapperConfiguration = await this.persistConnectionMapperSecrets(
      source.workspaceId,
      { ...(catalog === undefined ? {} : { catalog }), ...(configurations === undefined ? {} : { configurations }) },
      undefined,
      createdMapperSecrets,
    );
    catalog = securedMapperConfiguration.catalog;
    configurations = securedMapperConfiguration.configurations;

    const input: CreateConnectionInput = {
      name: optionalString(body.name) ?? source.name + ' -> ' + destination.name,
      sourceId: source.sourceId,
      destinationId: destination.destinationId,
      workspaceId: source.workspaceId,
      tagIds: tags.map((tag) => tag.tagId),
      schedule,
      namespaceDefinition,
      ...(namespaceFormat === undefined ? {} : { namespaceFormat }),
      prefix,
      schemaChangePolicy,
      status,
      ...(nextRunAt === undefined ? {} : { nextRunAt }),
      ...(catalog === undefined ? {} : { catalog }),
      ...(configurations === undefined ? {} : { configurations }),
      ...(sourceCatalog === undefined ? {} : { sourceCatalog }),
    };
    try {
      return this.connectionForApi(await this.repository.createConnection(input));
    } catch (error) {
      if (error instanceof ConnectionDependencyUnavailableError || error instanceof ConnectionWorkspaceConflictError) {
        await this.removeCreatedMapperSecrets(createdMapperSecrets);
        throw new ControlPlaneError(error instanceof ConnectionDependencyUnavailableError ? 404 : 409, error.message, {
          cause: error,
        });
      }
      throw error;
    }
  }

  async getConnection(connectionId: string): Promise<ConnectionResource> {
    const connection = await this.repository.getConnection(connectionId);
    if (!connection) throw new ControlPlaneError(404, 'Connection was not found');
    return connection;
  }

  async getConnectionForApi(connectionId: string): Promise<ConnectionResource> {
    return this.connectionForApi(await this.getConnection(connectionId));
  }

  async updateConnection(connectionId: string, value: unknown): Promise<ConnectionResource> {
    const body = objectBody(value, 'Connection');
    const existing = await this.getConnection(connectionId);
    const tags = body.tagIds === undefined
      ? existing.tags
      : await this.resolveConnectionTags(existing.workspaceId, body.tagIds);
    const name = body.name === undefined ? existing.name : requiredString(body, 'name');
    const status = connectionStatus(body.status, existing.status);
    const schemaChangePolicy = parseConnectionSchemaChangePolicy(body, existing.schemaChangePolicy);
    const namespaceDefinition = parseNamespaceDefinition(
      body.namespaceDefinition,
      existing.namespaceDefinition,
    );
    const namespaceFormat = body.namespaceFormat === undefined
      ? existing.namespaceFormat
      : parseNamespaceFormat(body.namespaceFormat);
    const prefix = parseConnectionPrefix(body.prefix, existing.prefix);
    const scheduleProvided = body.schedule !== undefined || body.scheduleType !== undefined;
    const schedule = scheduleProvided ? parseSchedule(body, existing.schedule) : existing.schedule;
    let nextRunAt = existing.nextRunAt;
    if (scheduleProvided || status !== existing.status) {
      try {
        const firstRun = firstScheduledRun(schedule, new Date());
        nextRunAt = status === 'active' ? firstRun : undefined;
      } catch (error) {
        throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid connection schedule');
      }
    }

    if (body.catalog !== undefined && body.configurations !== undefined) {
      throw new ControlPlaneError(400, 'Provide configurations or the local catalog extension, not both');
    }
    let catalog = existing.catalog;
    let configurations = existing.configurations;
    let sourceCatalog = existing.sourceCatalog;
    if (body.configurations !== undefined) {
      const source = await this.getSource(existing.sourceId);
      const destination = await this.getDestination(existing.destinationId);
      const sourceActor = await this.createSourceActor(source);
      const destinationActor = await this.createDestinationActor(destination);
      const sourceSpecification = await this.sourceSpecification(source, sourceActor);
      const destinationSpecification = await destinationActor.spec();
      const sourceConfiguration = await resolveExternalSecretReferences(
        source.configuration,
        source.workspaceId,
        this.options.externalSecretResolver,
      );
      const redactText = createSecretTextRedactor([
        { configuration: sourceConfiguration.configuration, specification: sourceSpecification },
        { configuration: destination.configuration, specification: destinationSpecification },
      ], sourceConfiguration.secretValues);
      let discovered: Awaited<ReturnType<AirbyteSource['discover']>>;
      try {
        discovered = await sourceActor.discover(sourceConfiguration.configuration);
      } catch (error) {
        throw redactConnectorError(error, redactText);
      }
      sourceCatalog = discovered;
      try {
        const requestedConfigurations = existing.pendingSourceCatalog !== undefined
          && existing.sourceCatalog !== undefined
          ? mergeSourceCatalogChanges(
            normalizeConnectionConfigurations(body.configurations),
            existing.sourceCatalog,
            discovered,
            existing.catalog,
          )
          : undefined;
        if (requestedConfigurations?.breakingChanges.length) {
          throw new StreamConfigurationError(requestedConfigurations.breakingChanges[0] as string);
        }
        const prepared = buildConnectionConfiguration(
          requestedConfigurations?.configurations ?? body.configurations,
          discovered,
          destinationSpecification,
        );
        catalog = preserveCatalogGenerationMetadata(prepared.catalog, existing.catalog);
        configurations = prepared.configurations;
      } catch (error) {
        if (error instanceof StreamConfigurationError) {
          throw new ControlPlaneError(400, error.message, { cause: error });
        }
        throw error;
      }
    } else if (body.catalog !== undefined) {
      catalog = preserveCatalogGenerationMetadata(configuredCatalog(body.catalog), existing.catalog);
      configurations = undefined;
      sourceCatalog = undefined;
      try {
        compileStreamMappers(catalog);
      } catch (error) {
        throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid stream mapper configuration');
      }
    }

    const createdMapperSecrets = new Set<string>();
    if (body.configurations !== undefined || body.catalog !== undefined) {
      const securedMapperConfiguration = await this.persistConnectionMapperSecrets(
        existing.workspaceId,
        { ...(catalog === undefined ? {} : { catalog }), ...(configurations === undefined ? {} : { configurations }) },
        existing,
        createdMapperSecrets,
      );
      catalog = securedMapperConfiguration.catalog;
      configurations = securedMapperConfiguration.configurations;
      if (catalog !== undefined) {
        catalog = updateMappingRefreshMetadata(
          catalog, existing.catalog, existing.configurations, configurations, existing.sourceCatalog,
          body.catalog === undefined ? sourceCatalog : undefined,
        );
      }
    }

    const updated: ConnectionResource = {
      ...existing,
      name,
      tags,
      status,
      schedule,
      namespaceDefinition,
      prefix,
      schemaChangePolicy,
      updatedAt: new Date().toISOString(),
    };
    if (nextRunAt === undefined) delete updated.nextRunAt;
    else updated.nextRunAt = nextRunAt;
    if (namespaceFormat === undefined) delete updated.namespaceFormat;
    else updated.namespaceFormat = namespaceFormat;
    if (body.configurations !== undefined || body.catalog !== undefined) {
      if (catalog === undefined) delete updated.catalog;
      else updated.catalog = catalog;
      if (configurations === undefined) delete updated.configurations;
      else updated.configurations = configurations;
    }
    if (body.configurations !== undefined && sourceCatalog !== undefined) {
      updated.sourceCatalog = sourceCatalog;
      delete updated.pendingSourceCatalog;
    } else if (body.catalog !== undefined) {
      delete updated.sourceCatalog;
      delete updated.pendingSourceCatalog;
    }
    let saved: ConnectionResource;
    try {
      saved = await this.repository.updateConnection(updated, existing);
    } catch (error) {
      if (error instanceof ConnectionUpdateConflictError) {
        await this.removeCreatedMapperSecrets(createdMapperSecrets);
        throw new ControlPlaneError(409, error.message, { cause: error });
      }
      throw error;
    }
    return this.connectionForApi(saved);
  }

  async deleteConnection(connectionId: string): Promise<void> {
    await this.getConnection(connectionId);
    const result = await this.repository.deleteConnection(connectionId);
    if (result === 'busy') {
      throw new ControlPlaneError(409, 'Connection has an active or retrying job');
    }
    if (result === 'missing') throw new ControlPlaneError(404, 'Connection was not found');
    await this.removeConnectionStateFiles([connectionId]);
  }

  private async removeConnectionStateFiles(connectionIds: string[]): Promise<void> {
    for (const connectionId of connectionIds) {
      try {
        await rm(join(this.options.dataDirectory, 'state', connectionId + '.json'), { force: true });
      } catch (error) {
        process.stderr.write(
          'Could not remove state for deleted connection ' + connectionId + ': '
          + (error instanceof Error ? error.message : String(error)) + '\n',
        );
      }
    }
  }

  async listConnections(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<ConnectionResource>> {
    const page = await this.repository.listConnections(workspaceIds, limit, offset, includeDeleted);
    return { ...page, data: await Promise.all(page.data.map((connection) => this.connectionForApi(connection))) };
  }

  async nextRunAt(connectionId: string, after: Date): Promise<string | undefined> {
    const connection = await this.getConnection(connectionId);
    return connection.status === 'active' ? nextScheduledRun(connection.schedule, after) : undefined;
  }

  async createJob(value: unknown): Promise<JobResource> {
    const body = objectBody(value, 'Job');
    const jobType = body.jobType ?? 'sync';
    if (jobType !== 'sync' && jobType !== 'reset' && jobType !== 'clear' && jobType !== 'refresh') {
      throw new ControlPlaneError(400, 'jobType must be sync, reset, clear, or refresh');
    }
    const connectionId = requiredString(body, 'connectionId');
    const connection = await this.getConnection(connectionId);
    if (jobType === 'sync' && mappingRefreshBlocksSync(connection.catalog)) {
      throw new ControlPlaneError(409, 'Updated stream mappings or field selection require a clear or replacement refresh before syncing');
    }
    let streamDescriptors = jobType === 'sync'
      ? undefined
      : parseStreamDescriptors(body.streamDescriptors);
    const refreshMode = jobType === 'refresh' ? parseRefreshMode(body.refreshMode) : undefined;
    if (jobType === 'clear' || jobType === 'reset') {
      if (!connection.catalog || connection.catalog.streams.length === 0) {
        throw new ControlPlaneError(400, 'Connection streams must be configured before clearing data');
      }
      if (streamDescriptors) {
        const configured = new Set(connection.catalog.streams.map((stream) => JSON.stringify([
          stream.stream.name,
          stream.stream.namespace ?? null,
        ])));
        for (const descriptor of streamDescriptors) {
          if (!configured.has(JSON.stringify([descriptor.name, descriptor.namespace ?? null]))) {
            throw new ControlPlaneError(400, `Stream ${descriptor.name} is not enabled on this connection`);
          }
        }
      }
      if (body.refreshMode !== undefined) {
        throw new ControlPlaneError(400, 'refreshMode can only be used with refresh jobs');
      }
    } else if (jobType === 'refresh') {
      if (!connection.catalog || connection.catalog.streams.length === 0) {
        throw new ControlPlaneError(400, 'Connection streams must be configured before refreshing data');
      }
      if (!refreshMode) throw new ControlPlaneError(400, 'refreshMode must be remove_records or retain_records');
      const configured = new Map(connection.catalog.streams.map((stream) => [
        JSON.stringify([stream.stream.name, stream.stream.namespace ?? null]),
        stream,
      ]));
      streamDescriptors ??= connection.catalog.streams
        .filter((stream) => refreshModeSupportsStream(stream, refreshMode))
        .map((stream) => ({
          name: stream.stream.name,
          ...(stream.stream.namespace === undefined ? {} : { namespace: stream.stream.namespace }),
        }));
      if (streamDescriptors.length === 0) {
        throw new ControlPlaneError(400, `No configured streams support ${refreshMode} refreshes`);
      }
      for (const descriptor of streamDescriptors) {
        const stream = configured.get(JSON.stringify([descriptor.name, descriptor.namespace ?? null]));
        if (!stream) {
          throw new ControlPlaneError(400, `Stream ${descriptor.name} is not enabled on this connection`);
        }
        if (!refreshModeSupportsStream(stream, refreshMode)) {
          throw new ControlPlaneError(400, `Stream ${descriptor.name} does not support ${refreshMode} refreshes`);
        }
      }
    } else if (body.streamDescriptors !== undefined || body.refreshMode !== undefined) {
      throw new ControlPlaneError(400, 'streamDescriptors and refreshMode require a reset, clear, or refresh job');
    }
    if (jobType === 'refresh' && refreshMode === 'retain_records') {
      try {
        assertMappingJobAllowed(connection.catalog, connection.catalog, {
          jobType, refreshMode, ...(streamDescriptors === undefined ? {} : { streamDescriptors }),
        });
      } catch (error) {
        if (error instanceof ConfigurationError) throw new ControlPlaneError(409, error.message, { cause: error });
        throw error;
      }
    }
    try {
      return await this.repository.createJob(connectionId, jobType, streamDescriptors, refreshMode);
    } catch (error) {
      if (error instanceof ConnectionUnavailableError) throw new ControlPlaneError(404, error.message, { cause: error });
      throw error;
    }
  }

  async getJob(jobId: string): Promise<JobResource> {
    const job = await this.repository.getJob(jobId);
    if (!job) throw new ControlPlaneError(404, 'Job was not found');
    return job;
  }

  async getJobForApi(jobId: string): Promise<JobApiResource> {
    return this.jobForApi(await this.getJob(jobId));
  }

  async jobForApi(job: JobResource): Promise<JobApiResource> {
    const apiJob: JobApiResource = {
      ...job,
      id: job.jobId,
      startTime: job.startedAt ?? job.createdAt,
      lastUpdatedAt: job.updatedAt,
    };
    if (!job.result) return apiJob;
    const masked = await transformConnectionMapperKeys(
      { catalog: job.result.catalog },
      (key) => typeof key === 'string' || isSecretCoordinate(key) ? maskedSecretValue : key,
    );
    return { ...apiJob, result: { ...job.result, catalog: masked.catalog as ConfiguredAirbyteCatalog } };
  }

  async listJobs(
    filter: JobListFilter,
    limit: number,
    offset: number,
  ): Promise<Page<JobResource>> {
    return await this.repository.listJobs(filter, limit, offset);
  }

  async listJobsForApi(
    filter: JobListFilter,
    limit: number,
    offset: number,
  ): Promise<Page<JobApiResource>> {
    const page = await this.listJobs(filter, limit, offset);
    return { ...page, data: await Promise.all(page.data.map((job) => this.jobForApi(job))) };
  }

  async listJobEvents(jobId: string, limit: number, offset: number) {
    await this.getJob(jobId);
    return await this.repository.listJobEvents(jobId, limit, offset);
  }

  async listJobAttempts(jobId: string) {
    await this.getJob(jobId);
    return await this.repository.listJobAttempts(jobId);
  }

  async runSync(
    job: JobResource,
    signal?: AbortSignal,
    attemptNumber?: number,
  ): Promise<NonNullable<JobResource['result']>> {
    let connection = await this.getConnection(job.connectionId);
    const source = await this.getSource(connection.sourceId);
    const destination = await this.getDestination(connection.destinationId);
    const sourceActor = await this.createSourceActor(source);
    const destinationActor = await this.createDestinationActor(destination);
    const [sourceSpecification, destinationSpecification] = await Promise.all([
      this.sourceSpecification(source, sourceActor),
      this.destinationSpecification(destination, destinationActor),
    ]);
    const [sourceConfiguration, destinationConfiguration] = await Promise.all([
      resolveExternalSecretReferences(
        source.configuration,
        source.workspaceId,
        this.options.externalSecretResolver,
        signal,
      ),
      resolveExternalSecretReferences(
        destination.configuration,
        destination.workspaceId,
        this.options.externalSecretResolver,
        signal,
      ),
    ]);
    const resolvedSecretValues = [
      ...sourceConfiguration.secretValues,
      ...destinationConfiguration.secretValues,
    ];
    let redactText = createSecretTextRedactor([
      { configuration: sourceConfiguration.configuration, specification: sourceSpecification },
      { configuration: destinationConfiguration.configuration, specification: destinationSpecification },
    ], resolvedSecretValues);
    const savedJobCatalog = await this.repository.getJobCatalog(job.jobId);
    assertMappingJobAllowed(connection.catalog, savedJobCatalog, job);
    let catalog = savedJobCatalog ?? connection.catalog;
    let configurations = connection.configurations;
    if (job.jobType === 'sync' && savedJobCatalog === undefined && configurations !== undefined) {
      let discoveredCatalog: AirbyteCatalog | undefined;
      let refreshedConfigurations: ConnectionConfigurations | undefined;
      let schemaChangeDetails: JsonObject = {
        schemaChangePolicy: connection.schemaChangePolicy,
        schemaChanges: {
          addedStreams: [],
          removedStreams: [],
          addedFields: [],
          removedFields: [],
          modifiedFields: [],
          breakingChanges: [],
        },
      };
      try {
        const discovered = await sourceActor.discover(sourceConfiguration.configuration, signal);
        discoveredCatalog = discovered;
        const merged = mergeSourceCatalogChanges(
          configurations,
          connection.sourceCatalog,
          discovered,
          connection.catalog,
          connection.schemaChangePolicy === 'propagate_all',
        );
        refreshedConfigurations = merged.configurations;
        const hasSchemaChanges = connection.sourceCatalog !== undefined && (
          merged.addedStreams.length > 0
          || merged.removedStreams.length > 0
          || merged.addedFields.length > 0
          || merged.removedFields.length > 0
          || merged.modifiedFields.length > 0
        );
        schemaChangeDetails = {
          schemaChangePolicy: connection.schemaChangePolicy,
          schemaChanges: {
            addedStreams: merged.addedStreams,
            removedStreams: merged.removedStreams,
            addedFields: merged.addedFields,
            removedFields: merged.removedFields,
            modifiedFields: merged.modifiedFields,
            breakingChanges: merged.breakingChanges,
          },
        };
        const pauseConnection = async (reason: string): Promise<never> => {
          const message = reason;
          const paused: ConnectionResource = {
            ...connection,
            status: 'inactive',
            pendingSourceCatalog: discovered,
            updatedAt: new Date().toISOString(),
          };
          delete paused.nextRunAt;
          await this.repository.updateConnectionWithNotification(
            paused,
            'connection_update_action_required',
            { ...schemaChangeDetails, reason },
            connection,
          );
          await this.repository.appendJobEvent(job.jobId, {
            type: 'LOG',
            log: { level: 'WARN', message },
          }, attemptNumber);
          throw new ConfigurationError(message);
        };
        if (merged.breakingChanges.length > 0) {
          await pauseConnection('Connection paused because of a breaking source schema change: '
            + merged.breakingChanges[0]);
        }
        if (connection.schemaChangePolicy === 'stop_on_change' && hasSchemaChanges) {
          await pauseConnection('Connection paused because its schema change policy stops syncs when the source schema changes.');
        }

        const approvalRequired = connection.schemaChangePolicy === 'approve_changes' && hasSchemaChanges;
        const sourceCatalogForSync = approvalRequired
          ? connection.sourceCatalog ?? discovered
          : discovered;
        const configurationsForSync = approvalRequired ? configurations : merged.configurations;
        if (!configurationsForSync.streams.some((stream) => stream.selected !== false)) {
          await pauseConnection('Connection paused because no selected streams remain after updating the source catalog.');
        }

        const discoveryDestinationSpecification = destinationSpecification
          ?? await destinationActor.spec(signal);
        const built = buildConnectionConfiguration(
          configurationsForSync,
          sourceCatalogForSync,
          discoveryDestinationSpecification,
        );
        const availableStreams = approvalRequired && merged.removedStreams.length > 0
          ? new Set(discovered.streams.map(streamGenerationKey))
          : undefined;
        const catalogForSync = availableStreams === undefined ? built.catalog : {
          ...built.catalog,
          streams: built.catalog.streams.filter((stream) => availableStreams.has(streamGenerationKey(stream.stream))),
        };
        if (catalogForSync.streams.length === 0) {
          await pauseConnection('Connection paused because no selected streams remain in the source catalog.');
        }
        catalog = await this.repository.prepareSyncJobCatalog(
          job.jobId,
          preserveCatalogGenerationMetadata(catalogForSync, connection.catalog),
          built.configurations,
          sourceCatalogForSync,
          approvalRequired ? discovered : undefined,
          hasSchemaChanges
            ? {
              eventType: approvalRequired ? 'connection_update_action_required' : 'connection_update',
              details: {
                ...schemaChangeDetails,
                status: approvalRequired ? 'action_required' : 'applied',
              },
            }
            : undefined,
          connection,
        );
        configurations = built.configurations;
        const refreshedConnection: ConnectionResource = {
          ...connection,
          catalog,
          configurations,
          sourceCatalog: sourceCatalogForSync,
        };
        if (approvalRequired) refreshedConnection.pendingSourceCatalog = discovered;
        else delete refreshedConnection.pendingSourceCatalog;
        connection = refreshedConnection;

        const changeCounts = [
          merged.addedStreams.length > 0 ? `${merged.addedStreams.length} stream${merged.addedStreams.length === 1 ? '' : 's'} added` : undefined,
          merged.removedStreams.length > 0 ? `${merged.removedStreams.length} stream${merged.removedStreams.length === 1 ? '' : 's'} removed` : undefined,
          merged.addedFields.length > 0 ? `${merged.addedFields.length} field${merged.addedFields.length === 1 ? '' : 's'} added` : undefined,
          merged.removedFields.length > 0 ? `${merged.removedFields.length} field${merged.removedFields.length === 1 ? '' : 's'} removed` : undefined,
          merged.modifiedFields.length > 0 ? `${merged.modifiedFields.length} schema element${merged.modifiedFields.length === 1 ? '' : 's'} changed` : undefined,
        ].filter((entry): entry is string => entry !== undefined);
        if (changeCounts.length > 0) {
          const message = approvalRequired
            ? 'Detected source schema changes: ' + changeCounts.join(', ')
              + '. Syncing with the saved schema until the refreshed schema is saved.'
            : 'Applied source schema changes before sync: ' + changeCounts.join(', ') + '.';
          await this.repository.appendJobEvent(job.jobId, {
            type: 'LOG',
            log: { level: 'INFO', message },
          }, attemptNumber);
        }
      } catch (error) {
        if (signal?.aborted) throw error;
        if (error instanceof ConfigurationError) throw error;
        if (error instanceof StreamConfigurationError && discoveredCatalog !== undefined) {
          const message = 'Connection paused because source schema changes need updated stream settings: '
            + error.message;
          const paused: ConnectionResource = {
            ...connection,
            status: 'inactive',
            pendingSourceCatalog: discoveredCatalog,
            updatedAt: new Date().toISOString(),
            ...(refreshedConfigurations === undefined ? {} : { configurations: refreshedConfigurations }),
          };
          delete paused.nextRunAt;
          await this.repository.updateConnectionWithNotification(
            paused,
            'connection_update_action_required',
            { ...schemaChangeDetails, reason: message },
            connection,
          );
          await this.repository.appendJobEvent(job.jobId, {
            type: 'LOG',
            log: { level: 'WARN', message },
          }, attemptNumber);
          throw new ConfigurationError(message, { cause: error });
        }
        throw redactConnectorError(error, redactText);
      }
    } else if (catalog === undefined && configurations !== undefined) {
      try {
        const discovered = await sourceActor.discover(sourceConfiguration.configuration, signal);
        const discoveryDestinationSpecification = destinationSpecification
          ?? await destinationActor.spec(signal);
        catalog = buildConnectionConfiguration(
          configurations,
          discovered,
          discoveryDestinationSpecification,
        ).catalog;
      } catch (error) {
        if (signal?.aborted) throw error;
        throw redactConnectorError(error, redactText);
      }
    }
    if (job.jobType === 'refresh') {
      const connectionCatalog = catalog;
      catalog = selectRefreshCatalog(job, connectionCatalog);
      if (connectionCatalog !== undefined) {
        assertSelectedDestinationRoutesUnique(connectionCatalog, connection, job.streamDescriptors ?? [],
          destinationActor.destinationObjectKey === undefined ? undefined : (stream) => (
            destinationActor.destinationObjectKey!(stream, destinationConfiguration.configuration)
          ));
      }
    }
    if (catalog !== undefined) catalog = withoutMappingRefreshMetadata(catalog);
    const stateInitialized = await this.repository.isJobStateResetComplete(job.jobId);
    const shouldResetRefreshState = job.jobType === 'refresh' && !stateInitialized;
    const hasMappers = catalog?.streams.some((stream) => stream.mappers?.length) === true
      || configurations?.streams.some((stream) => stream.mappers?.length) === true;
    let mapperPlan: ReturnType<typeof compileStreamMappers> | undefined;
    if (hasMappers && catalog !== undefined) {
      const mapperSecretEntries = await Promise.all(
        connectionMapperSecretCoordinates(connection).map(async (coordinate) => [
          coordinate,
          await this.repository.getSecret(connection.workspaceId, coordinate),
        ] as const),
      );
      const mapperSecrets = new Map(mapperSecretEntries);
      mapperPlan = compileStreamMappers(catalog, configurations, (coordinate) => mapperSecrets.get(coordinate));
    }
    const destinationRouting = (mapperPlan?.destinationCatalog ?? catalog) === undefined
      ? undefined
      : createDestinationRoutingPlan(mapperPlan?.destinationCatalog ?? catalog as ConfiguredAirbyteCatalog, connection);
    const fieldSelectionTransform = catalog === undefined
      ? undefined
      : compileFieldSelectionTransform(catalog, configurations);
    const transformRecord: ((record: AirbyteRecordMessage) => AirbyteRecordMessage | undefined) | undefined =
      fieldSelectionTransform === undefined && mapperPlan === undefined && !destinationRouting?.requiresTransform
        ? undefined
        : (record) => {
          const selectedRecord = fieldSelectionTransform?.(record) ?? record;
          const mappedRecord = mapperPlan === undefined
            ? selectedRecord
            : mapperPlan.transformRecord(selectedRecord);
          return mappedRecord === undefined || !destinationRouting?.requiresTransform
            ? mappedRecord
            : destinationRouting.transformRecord(mappedRecord);
        };

    try {
      return await runLocalSync({
      source: sourceActor,
      destination: destinationActor,
      sourceConfig: sourceConfiguration.configuration,
      destinationConfig: destinationConfiguration.configuration,
      ...(signal === undefined ? {} : { signal }),
      ...(catalog === undefined ? {} : { catalog }),
      ...(shouldResetRefreshState ? {
        stateResetStreams: job.streamDescriptors ?? [],
        onStateResetComplete: async () => {
          signal?.throwIfAborted();
          if (savedJobCatalog !== undefined) await this.repository.activateJobGenerations(job.jobId);
          await this.repository.markJobStateResetComplete(job.jobId);
        },
      } : {}),
      ...(job.jobType === 'sync' && !stateInitialized ? {
        onInitialStateReady: async () => {
          signal?.throwIfAborted();
          if (await this.repository.getJobCatalog(job.jobId) !== undefined) {
            await this.repository.activateJobGenerations(job.jobId);
          }
          await this.repository.markJobStateResetComplete(job.jobId);
        },
      } : {}),
      resumeFromCheckpoint: stateInitialized,
      ...(job.jobType === 'refresh' ? { disableSocketDataChannel: true } : {}),
      ...(this.options.socketCount === undefined ? {} : { socketCount: this.options.socketCount }),
      ...(destinationRouting === undefined ? {} : { destinationCatalog: destinationRouting.catalog }),
      ...(transformRecord === undefined ? {} : { transformRecord }),
      ...(attemptNumber === undefined ? {} : { attemptNumber }),
      stateStore: new ConnectionStateStore(
        this.repository, connection.connectionId, this.options.dataDirectory,
        attemptNumber === undefined ? undefined : { jobId: job.jobId, attemptNumber },
      ),
      onMessage: async ({ message }) => {
        if (message.type === 'LOG' || message.type === 'TRACE') {
          const safeMessage = redactNestedStrings(message, redactText) as AirbyteLogEnvelope | AirbyteTraceEnvelope;
          await this.repository.appendJobEvent(job.jobId, safeMessage, attemptNumber);
        }
      },
      onControlMessage: async ({ actor, configuration }) => {
        try {
          if (actor === 'source') {
            const persistedConfiguration = preserveExternalSecretReferences(
              configuration,
              source.configuration,
              sourceConfiguration.configuration,
            );
            source.configuration = (await this.repository.updateSourceConfiguration(
              source.sourceId,
              persistedConfiguration,
            )).configuration;
            redactText = createSecretTextRedactor([
              { configuration, specification: sourceSpecification },
              { configuration: destinationConfiguration.configuration, specification: destinationSpecification },
            ], resolvedSecretValues);
          } else {
            const persistedConfiguration = preserveExternalSecretReferences(
              configuration,
              destination.configuration,
              destinationConfiguration.configuration,
            );
            destination.configuration = (await this.repository.updateDestinationConfiguration(
              destination.destinationId,
              persistedConfiguration,
            )).configuration;
            redactText = createSecretTextRedactor([
              { configuration: sourceConfiguration.configuration, specification: sourceSpecification },
              { configuration, specification: destinationSpecification },
            ], resolvedSecretValues);
          }
        } catch (error) {
          const actorName = actor === 'source' ? 'Source' : 'Destination';
          const message = redactText(`${actorName} connector configuration update could not be saved: `
            + (error instanceof Error ? error.message : String(error)));
          await this.repository.appendJobEvent(job.jobId, {
            type: 'LOG',
            log: { level: 'WARN', message },
          });
          throw new Error(message, { cause: error });
        }
      },
      });
    } catch (error) {
      if (signal?.aborted) throw error;
      throw redactConnectorError(error, redactText);
    }
  }

  async runClear(
    job: JobResource,
    signal?: AbortSignal,
    attemptNumber?: number,
  ): Promise<NonNullable<JobResource['result']>> {
    const started = new Date();
    signal?.throwIfAborted();
    const connection = await this.getConnection(job.connectionId);
    const destination = await this.getDestination(connection.destinationId);
    const destinationActor = await this.createDestinationActor(destination);
    const savedJobCatalog = await this.repository.getJobCatalog(job.jobId);
    assertMappingJobAllowed(connection.catalog, savedJobCatalog, job);
    const catalog = savedJobCatalog ?? connection.catalog;
    if (!catalog) throw new ConfigurationError('Connection streams must be configured before clearing data');

    const configuredByKey = new Map(catalog.streams.map((configured) => [
      JSON.stringify([configured.stream.name, configured.stream.namespace ?? null]),
      configured,
    ]));
    const selectedDescriptors = job.streamDescriptors;
    const selectedStreams = selectedDescriptors === undefined
      ? catalog.streams
      : selectedDescriptors.map((descriptor) => configuredByKey.get(JSON.stringify([
        descriptor.name,
        descriptor.namespace ?? null,
      ]))).filter((stream) => stream !== undefined);
    if (selectedDescriptors !== undefined && selectedStreams.length !== selectedDescriptors.length) {
      throw new ConfigurationError('A selected stream is no longer enabled on this connection');
    }
    const selectedSourceCatalog: ConfiguredAirbyteCatalog = { ...catalog, streams: selectedStreams };
    if (selectedSourceCatalog.streams.length === 0) {
      throw new ConfigurationError('No configured streams are available to clear');
    }
    // Clear the same destination schema that a sync would write.
    const mappedCatalog = compileStreamMappers(catalog, connection.configurations).destinationCatalog;
    const selectedKeys = new Set(selectedStreams.map((configured) => streamGenerationKey(configured.stream)));
    const selectedMappedCatalog = {
      ...mappedCatalog,
      streams: mappedCatalog.streams.filter((configured) => selectedKeys.has(streamGenerationKey(configured.stream))),
    };
    const selectedCatalog = createDestinationRoutingPlan(
      withoutMappingRefreshMetadata(selectedMappedCatalog), connection,
    ).catalog;

    const specification = await destinationActor.spec(signal);
    const destinationConfiguration = await resolveExternalSecretReferences(
      destination.configuration,
      destination.workspaceId,
      this.options.externalSecretResolver,
      signal,
    );
    if (selectedDescriptors !== undefined) {
      assertSelectedDestinationRoutesUnique(catalog, connection, selectedDescriptors,
        destinationActor.destinationObjectKey === undefined ? undefined : (stream) => (
          destinationActor.destinationObjectKey!(stream, destinationConfiguration.configuration)
        ));
    }
    let redactText = createSecretTextRedactor([{
      configuration: destinationConfiguration.configuration,
      specification,
    }], destinationConfiguration.secretValues);
    validateConfiguration(specification, destinationConfiguration.configuration);
    const clearWithOverwrite = destinationActor.clear === undefined
      && specification.supported_destination_sync_modes?.includes('overwrite') === true;
    if (destinationActor.clear === undefined && !clearWithOverwrite) {
      throw new ConfigurationError(
        'Destination must provide clear() or support overwrite mode to clear data',
      );
    }
    try {
      const check = await destinationActor.check(destinationConfiguration.configuration, signal);
      requireSuccessfulCheck(
        check.message === undefined ? check : { ...check, message: redactText(check.message) },
        'Destination',
      );
    } catch (error) {
      if (signal?.aborted) throw error;
      throw redactConnectorError(error, redactText);
    }
    const stateStore = new ConnectionStateStore(
      this.repository, connection.connectionId, this.options.dataDirectory,
      attemptNumber === undefined ? undefined : { jobId: job.jobId, attemptNumber },
    );
    const previousState = await stateStore.load();
    signal?.throwIfAborted();
    const stateDescriptors = selectedDescriptors === undefined
      || selectedStreams.length === catalog.streams.length && !hasUnselectedState(previousState ?? [], selectedDescriptors)
      ? undefined
      : selectedDescriptors;
    assertCanResetSelectedState(previousState ?? [], stateDescriptors === undefined);
    if (stateDescriptors !== undefined && previousState?.some((state) => (state.type ?? 'LEGACY') === 'LEGACY')) {
      throw new ConfigurationError(
        'Selected stream reset requires per-stream or GLOBAL state. Reset all streams to continue.',
      );
    }
    const resetState = clearStateSnapshot(previousState ?? [], stateDescriptors);

    const onMessage = async (message: AirbyteMessage): Promise<void> => {
      if (message.type === 'LOG' || message.type === 'TRACE') {
        const safeMessage = redactNestedStrings(message, redactText) as AirbyteLogEnvelope | AirbyteTraceEnvelope;
        await this.repository.appendJobEvent(job.jobId, safeMessage, attemptNumber);
      } else if (message.type === 'CONTROL') {
        const update = message.control.connectorConfig?.config;
        if (update) {
          const configuration = mergeConfiguration(destination.configuration, update);
          validateConfiguration(specification, configuration);
          try {
            const persistedConfiguration = preserveExternalSecretReferences(
              configuration,
              destination.configuration,
              destinationConfiguration.configuration,
            );
            destination.configuration = (await this.repository.updateDestinationConfiguration(
              destination.destinationId,
              persistedConfiguration,
            )).configuration;
            redactText = createSecretTextRedactor([{
              configuration,
              specification,
            }], destinationConfiguration.secretValues);
          } catch (error) {
            const messageText = redactText('Destination connector configuration update could not be saved: '
              + (error instanceof Error ? error.message : String(error)));
            await this.repository.appendJobEvent(job.jobId, {
              type: 'LOG',
              log: { level: 'WARN', message: messageText },
            });
            throw new Error(messageText, { cause: error });
          }
        }
      } else if (message.type !== 'STATE') {
        throw new Error(`Destination emitted ${message.type} during clear`);
      }
    };

    // Persist the reset before clearing the destination so an interrupted clear can replay safely.
    await stateStore.save(resetState);
    signal?.throwIfAborted();
    if (savedJobCatalog !== undefined) await this.repository.activateJobGenerations(job.jobId);
    signal?.throwIfAborted();
    try {
      if (destinationActor.clear) {
        await destinationActor.clear(destinationConfiguration.configuration, selectedCatalog, onMessage, signal);
      } else {
        const overwriteCatalog: ConfiguredAirbyteCatalog = {
          ...selectedCatalog,
          streams: selectedCatalog.streams.map((configured) => ({
            ...configured,
            sync_mode: 'full_refresh',
            destination_sync_mode: 'overwrite',
          })),
        };
        const acknowledgements = await destinationActor.write(
          destinationConfiguration.configuration,
          overwriteCatalog,
          noAirbyteMessages(),
          onMessage,
          signal,
        );
        for await (const _state of acknowledgements) {
          signal?.throwIfAborted();
          throw new ConfigurationError('Destination emitted state without a source checkpoint during clear');
        }
      }
    } catch (error) {
      if (signal?.aborted) throw error;
      throw redactConnectorError(error, redactText);
    }

    return {
      status: 'SUCCEEDED',
      recordsCommitted: 0,
      recordsRejected: 0,
      recordsRead: 0,
      recordsPassedToDestination: 0,
      checkpointsCommitted: 0,
      startedAt: started.toISOString(),
      completedAt: new Date().toISOString(),
      catalog: selectedCatalog,
    };
  }

  private async workspaceId(value: unknown): Promise<string> {
    const id = optionalString(value) ?? (await this.getDefaultWorkspace()).workspaceId;
    if (!await this.repository.getWorkspace(id)) throw new ControlPlaneError(404, 'Workspace was not found');
    return id;
  }

  private async readConnectorCatalog<T>(read: () => Promise<T>): Promise<T> {
    try {
      return await read();
    } catch (error) {
      if (error instanceof ConnectorRegistryError) {
        throw new ControlPlaneError(503, error.message, { cause: error });
      }
      throw error;
    }
  }

  private async catalogEntryById(
    definitionId: string,
    role?: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined> {
    return this.readConnectorCatalog(() => this.connectorRegistry.getByDefinitionId(definitionId, role));
  }

  private async catalogEntryByName(
    name: string,
    role: AirbyteCatalogRole,
  ): Promise<AirbyteConnectorCatalogEntry | undefined> {
    return this.readConnectorCatalog(() => this.connectorRegistry.getByName(name, role));
  }

  private invalidateSourceStreamCache(sourceId: string): void {
    const prefix = sourceId + '\u0000';
    for (const key of this.streamCache.keys()) {
      if (key.startsWith(prefix)) this.streamCache.delete(key);
    }
  }

  private invalidateDestinationStreamCache(destinationId: string): void {
    const suffix = '\u0000' + destinationId;
    for (const key of this.streamCache.keys()) {
      if (key.endsWith(suffix)) this.streamCache.delete(key);
    }
  }

  private async oauthSecretConfiguration(
    workspaceId: string,
    secretId: string,
    actorType: OAuthActorType,
    connectorType: string,
  ): Promise<JsonObject> {
    const saved = await this.repository.getSecret(workspaceId, secretId);
    if (saved === undefined) throw new ControlPlaneError(400, 'OAuth secretId was not found in this workspace');
    let envelope: JsonObject;
    try {
      envelope = objectBody(JSON.parse(saved) as unknown, 'OAuth secret');
    } catch (error) {
      throw new ControlPlaneError(400, 'OAuth secretId does not contain ' + actorType + ' credentials', { cause: error });
    }
    const connectorTypeField = actorType + 'Type';
    if (envelope[connectorTypeField] !== connectorType) {
      throw new ControlPlaneError(400, 'OAuth secretId was created for a different ' + actorType + ' type');
    }
    return objectField(envelope, 'configuration', 'OAuth ' + actorType + ' configuration');
  }

  private async updatedConfiguration(
    existing: JsonObject,
    incoming: JsonObject,
    specification: ConnectorSpecification | undefined,
    partial: boolean,
  ): Promise<JsonObject> {
    if (!specification) {
      if (containsMaskedValue(incoming)) {
        throw new ControlPlaneError(
          503,
          'The connector specification is required to preserve masked secret values',
        );
      }
      return partial ? mergeConfiguration(existing, incoming) : incoming;
    }
    try {
      const preserved = preserveMaskedSecretValues(incoming, existing, specification);
      return partial ? mergeConfiguration(existing, preserved) : preserved;
    } catch (error) {
      throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid secret update', {
        cause: error,
      });
    }
  }

  private async persistConnectionMapperSecrets(
    workspaceId: string,
    configuration: Pick<ConnectionResource, 'catalog' | 'configurations'>,
    previous?: ConnectionResource,
    created?: Set<string>,
  ): Promise<Pick<ConnectionResource, 'catalog' | 'configurations'>> {
    const priorConfiguration = previous === undefined
      ? undefined
      : {
        ...(previous.catalog === undefined ? {} : { catalog: previous.catalog }),
        ...(previous.configurations === undefined ? {} : { configurations: previous.configurations }),
      };
    const pendingCoordinates = new Map<string, Promise<string>>();
    const createdCoordinates = new Set<string>();
    try {
      const result = await transformConnectionMapperKeys(configuration, async (key, address, previousKey) => {
        if (key === maskedSecretValue) {
          if (previousKey === undefined) {
            throw new ControlPlaneError(400, 'A masked encryption key has no saved value to preserve');
          }
          const previousCoordinate = secretCoordinate(previousKey);
          if (previousCoordinate !== undefined) {
            if (await this.repository.getSecret(workspaceId, previousCoordinate) === undefined) {
              throw new ControlPlaneError(400, 'The saved encryption key secret coordinate was not found');
            }
            return structuredClone(previousKey);
          }
          if (typeof previousKey !== 'string') {
            throw new ControlPlaneError(400, 'The saved encryption key cannot be preserved');
          }
          key = previousKey;
        }
        if (isSecretCoordinate(key)) {
          if (await this.repository.getSecret(workspaceId, key._secret) === undefined) {
            throw new ControlPlaneError(400, 'Encryption key secret coordinate was not found in this workspace');
          }
          return key;
        }
        if (typeof key !== 'string') return key;

        const previousCoordinate = secretCoordinate(previousKey);
        if (previousCoordinate !== undefined
          && await this.repository.getSecret(workspaceId, previousCoordinate) === key) {
          return { _secret: previousCoordinate };
        }
        const dedupeKey = JSON.stringify([address, key, previousCoordinate]);
        let pending = pendingCoordinates.get(dedupeKey);
        if (!pending) {
          pending = Promise.resolve(this.repository.createSecret(workspaceId, key, previousCoordinate))
            .then((coordinate) => {
              createdCoordinates.add(coordinate);
              return coordinate;
            });
          pendingCoordinates.set(dedupeKey, pending);
        }
        const coordinate = await pending;
        return { _secret: coordinate };
      }, priorConfiguration);
      for (const coordinate of createdCoordinates) created?.add(coordinate);
      return result;
    } catch (error) {
      await this.removeCreatedMapperSecrets(createdCoordinates);
      if (error instanceof ControlPlaneError) throw error;
      throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid encryption mapper key', {
        cause: error,
      });
    }
  }

  private async removeCreatedMapperSecrets(coordinates: Set<string>): Promise<void> {
    await Promise.allSettled([...coordinates].map((coordinate) => (
      Promise.resolve().then(() => this.repository.deleteSecret(coordinate))
    )));
  }

  private async connectionForApi(connection: ConnectionResource): Promise<ConnectionResource> {
    let schemaChangeSummary: SchemaChangeSummary | undefined;
    if (connection.sourceCatalog !== undefined
      && connection.pendingSourceCatalog !== undefined
      && connection.configurations !== undefined) {
      try {
        const changes = mergeSourceCatalogChanges(
          connection.configurations,
          connection.sourceCatalog,
          connection.pendingSourceCatalog,
          connection.catalog,
          false,
        );
        schemaChangeSummary = {
          addedStreams: changes.addedStreams,
          removedStreams: changes.removedStreams,
          addedFields: changes.addedFields,
          removedFields: changes.removedFields,
          modifiedFields: changes.modifiedFields,
          breakingChanges: changes.breakingChanges,
        };
      } catch {
        schemaChangeSummary = undefined;
      }
    }
    const mappingRefreshRequired = requiredMappingRefreshStreams(connection.catalog);
    const apiConnection = {
      ...connection,
      nonBreakingSchemaUpdatesBehavior: toNonBreakingSchemaUpdatesBehavior(connection.schemaChangePolicy),
      schemaChangesPending: connection.pendingSourceCatalog !== undefined,
      ...(schemaChangeSummary === undefined ? {} : { schemaChangeSummary }),
      ...(mappingRefreshRequired.length === 0 ? {} : { mappingRefreshRequired }),
    };
    if (apiConnection.catalog !== undefined) apiConnection.catalog = withoutMappingRefreshMetadata(apiConnection.catalog);
    delete apiConnection.sourceCatalog;
    delete apiConnection.pendingSourceCatalog;
    return transformConnectionMapperKeys(apiConnection, (key) => (
      typeof key === 'string' || isSecretCoordinate(key) ? maskedSecretValue : key
    ));
  }

  private async sourceSpecification(
    source: SourceResource,
    actor?: AirbyteSource,
  ): Promise<ConnectorSpecification | undefined> {
    const definitionVersion = source.connector.kind === 'definition'
      ? (await this.repository.getConnectorDefinition(source.workspaceId, 'source', source.connector.definitionId))?.updatedAt
      : source.connector.kind === 'declarative'
        ? (await this.repository.getDeclarativeSourceDefinition(
          source.workspaceId,
          source.connector.definitionId,
        ))?.updatedAt
        : undefined;
    const key = JSON.stringify([
      source.sourceType,
      connectorSpecificationKey(source.connector),
      definitionVersion,
    ]);
    const cached = getLruCacheValue(this.sourceSpecificationCache, key);
    if (cached) return cached;
    const pending: Promise<ConnectorSpecification | undefined> = Promise.resolve().then(async () => {
      try {
        const specification = await (actor ?? await this.createSourceActor(source)).spec();
        assertAirbyteMessage(specEnvelope(specification), 'Source specification');
        return specification;
      } catch (error) {
        if (this.sourceSpecificationCache.get(key) === pending) this.sourceSpecificationCache.delete(key);
        if (error instanceof ProtocolError) throw error;
        return undefined;
      }
    });
    setLruCacheValue(this.sourceSpecificationCache, key, pending);
    return pending;
  }

  private async destinationSpecification(
    destination: DestinationResource,
    actor?: AirbyteDestination,
  ): Promise<ConnectorSpecification | undefined> {
    const definitionVersion = destination.connector.kind === 'definition'
      ? (await this.repository.getConnectorDefinition(
        destination.workspaceId,
        'destination',
        destination.connector.definitionId,
      ))?.updatedAt
      : undefined;
    const key = JSON.stringify([
      destination.destinationType,
      connectorSpecificationKey(destination.connector),
      definitionVersion,
    ]);
    const cached = getLruCacheValue(this.destinationSpecificationCache, key);
    if (cached) return cached;
    const pending: Promise<ConnectorSpecification | undefined> = Promise.resolve().then(async () => {
      try {
        const specification = await (actor ?? await this.createDestinationActor(destination)).spec();
        assertAirbyteMessage(specEnvelope(specification), 'Destination specification');
        return specification;
      } catch (error) {
        if (this.destinationSpecificationCache.get(key) === pending) this.destinationSpecificationCache.delete(key);
        if (error instanceof ProtocolError) throw error;
        return undefined;
      }
    });
    setLruCacheValue(this.destinationSpecificationCache, key, pending);
    return pending;
  }

  private async sourceForApi(source: SourceResource): Promise<SourceResource> {
    return {
      ...source,
      ...(source.connector.kind === 'definition' || source.connector.kind === 'declarative'
        ? { definitionId: source.connector.definitionId }
        : source.connector.kind === 'catalog'
          ? { definitionId: source.connector.entry.definitionId }
          : {}),
      configuration: maskConfigurationSecrets(source.configuration, await this.sourceSpecification(source)),
    };
  }

  private async destinationForApi(destination: DestinationResource): Promise<DestinationResource> {
    return {
      ...destination,
      configuration: maskConfigurationSecrets(
        destination.configuration,
        await this.destinationSpecification(destination),
      ),
    };
  }

  private async connectorReference(
    value: unknown,
    type: string,
    role: 'source' | 'destination',
  ): Promise<ConnectorReference> {
    if (value === undefined) {
      const registry = role === 'source' ? this.sourceConnectors : this.destinationConnectors;
      if (registry.has(type)) return { kind: 'registered', name: type };
      if (isBuiltinConnector(type, role)) return { kind: 'builtin', id: type };
      const otherRole = role === 'source' ? 'destination' : 'source';
      if (isBuiltinConnector(type, otherRole)) {
        throw new ControlPlaneError(400, 'Built-in connector ' + type + ' is only available for ' + otherRole + 's');
      }
      const catalogEntry = await this.catalogEntryByName(type, role);
      if (catalogEntry) return { kind: 'catalog', entry: catalogEntry };
      throw new ControlPlaneError(
        400,
        'Connector type ' + type + ' needs a catalog entry, registered connector, or connector descriptor',
      );
    }

    const body = objectBody(value, 'Connector descriptor');
    const kind = requiredString(body, 'kind');
    if (kind === 'builtin') {
      const id = requiredString(body, 'id');
      if (!isBuiltinConnector(id, role)) {
        throw new ControlPlaneError(400, 'Built-in connector ' + id + ' is unavailable for ' + role + 's');
      }
      return { kind, id };
    }
    if (kind === 'registered') {
      const name = requiredString(body, 'name');
      const registry = role === 'source' ? this.sourceConnectors : this.destinationConnectors;
      if (!registry.has(name) && !isBuiltinConnector(name, role)) throw new ControlPlaneError(400, 'Registered connector was not found: ' + name);
      return { kind: 'registered', name };
    }
    if (kind === 'catalog') {
      const definitionId = requiredString(body, 'definitionId');
      const catalogEntry = await this.catalogEntryById(definitionId, role);
      if (!catalogEntry) throw new ControlPlaneError(404, 'Connector catalog entry was not found');
      return { kind: 'catalog', entry: catalogEntry };
    }
    if (kind === 'module') return { kind, specifier: requiredString(body, 'specifier') };
    if (kind === 'executable') {
      const args = optionalStringArray(body.args, 'Connector arguments');
      return {
        kind,
        command: requiredString(body, 'command'),
        ...(args === undefined ? {} : { args }),
      };
    }
    if (kind === 'docker') {
      const args = optionalStringArray(body.args, 'Docker arguments');
      const runtime = optionalString(body.runtime);
      const mountPath = optionalString(body.mountPath);
      const user = optionalString(body.user);
      return {
        kind,
        image: requiredString(body, 'image'),
        ...(runtime === undefined ? {} : { runtime }),
        ...(mountPath === undefined ? {} : { mountPath }),
        ...(args === undefined ? {} : { args }),
        ...(user === undefined ? {} : { user }),
      };
    }
    throw new ControlPlaneError(400, 'Unknown connector descriptor kind: ' + kind);
  }

  private async persistSourceOAuthTokens(resource: SourceResource, update: OAuth2TokenUpdate): Promise<void> {
    const resolved = await resolveExternalSecretReferences(
      resource.configuration,
      resource.workspaceId,
      this.options.externalSecretResolver,
    );
    const credentials: JsonObject = { access_token: update.accessToken };
    if (update.refreshToken !== undefined) credentials.refresh_token = update.refreshToken;
    if (update.expiresAt !== undefined) credentials.token_expiry_date = new Date(update.expiresAt).toISOString();
    const updatedConfiguration = mergeConfiguration(resolved.configuration, { credentials });
    if (JSON.stringify(resolved.configuration) === JSON.stringify(updatedConfiguration)) return;
    const persistedConfiguration = preserveExternalSecretReferences(
      updatedConfiguration,
      resource.configuration,
      resolved.configuration,
    );
    resource.configuration = (await this.repository.updateSourceConfiguration(
      resource.sourceId,
      persistedConfiguration,
    )).configuration;
  }

  private async persistAmazonAdsOAuthTokens(resource: SourceResource, update: OAuth2TokenUpdate): Promise<void> {
    if (update.refreshToken === undefined) return;
    const resolved = await resolveExternalSecretReferences(
      resource.configuration,
      resource.workspaceId,
      this.options.externalSecretResolver,
    );
    if (resolved.configuration.refresh_token === update.refreshToken) return;
    const updatedConfiguration = mergeConfiguration(resolved.configuration, {
      refresh_token: update.refreshToken,
    });
    const persistedConfiguration = preserveExternalSecretReferences(
      updatedConfiguration,
      resource.configuration,
      resolved.configuration,
    );
    resource.configuration = (await this.repository.updateSourceConfiguration(
      resource.sourceId,
      persistedConfiguration,
    )).configuration;
  }

  private async persistAmazonSellerPartnerOAuthTokens(resource: SourceResource, update: OAuth2TokenUpdate): Promise<void> {
    if (update.refreshToken === undefined) return;
    const resolved = await resolveExternalSecretReferences(
      resource.configuration,
      resource.workspaceId,
      this.options.externalSecretResolver,
    );
    if (resolved.configuration.refresh_token === update.refreshToken) return;
    const updatedConfiguration = mergeConfiguration(resolved.configuration, {
      refresh_token: update.refreshToken,
    });
    const persistedConfiguration = preserveExternalSecretReferences(
      updatedConfiguration,
      resource.configuration,
      resolved.configuration,
    );
    resource.configuration = (await this.repository.updateSourceConfiguration(
      resource.sourceId,
      persistedConfiguration,
    )).configuration;
  }

  private async persistGoogleSearchConsoleOAuthTokens(resource: SourceResource, update: OAuth2TokenUpdate): Promise<void> {
    const resolved = await resolveExternalSecretReferences(
      resource.configuration,
      resource.workspaceId,
      this.options.externalSecretResolver,
    );
    const authorization: JsonObject = { access_token: update.accessToken };
    if (update.refreshToken !== undefined) authorization.refresh_token = update.refreshToken;
    if (update.expiresAt !== undefined) authorization.token_expiry_date = new Date(update.expiresAt).toISOString();
    const updatedConfiguration = mergeConfiguration(resolved.configuration, { authorization });
    if (JSON.stringify(resolved.configuration) === JSON.stringify(updatedConfiguration)) return;
    const persistedConfiguration = preserveExternalSecretReferences(
      updatedConfiguration,
      resource.configuration,
      resolved.configuration,
    );
    resource.configuration = (await this.repository.updateSourceConfiguration(
      resource.sourceId,
      persistedConfiguration,
    )).configuration;
  }

  private async createSourceActor(resource: SourceResource): Promise<AirbyteSource> {
    return withProtocolValidationSource(await this.createSourceActorImplementation(resource));
  }

  private async createSourceActorImplementation(resource: SourceResource): Promise<AirbyteSource> {
    const reference = resource.connector;
    if (reference.kind === 'builtin') {
      if (!isBuiltinConnector(reference.id, 'source')) {
        throw new ControlPlaneError(400, 'Built-in connector ' + reference.id + ' is unavailable for sources');
      }
      if (reference.id === 'salesforce') {
        return new (await import('../connectors/salesforce.js')).SalesforceSource({
          onRefreshTokenUpdated: async (refreshToken) => {
            const resolved = await resolveExternalSecretReferences(
              resource.configuration,
              resource.workspaceId,
              this.options.externalSecretResolver,
            );
            const updatedConfiguration = mergeConfiguration(resolved.configuration, { refresh_token: refreshToken });
            const persistedConfiguration = preserveExternalSecretReferences(
              updatedConfiguration,
              resource.configuration,
              resolved.configuration,
            );
            resource.configuration = (await this.repository.updateSourceConfiguration(
              resource.sourceId,
              persistedConfiguration,
            )).configuration;
          },
        });
      }
      if (reference.id === 'google-search-console') {
        return new (await import('../connectors/google-search-console.js')).GoogleSearchConsoleSource({
          onOAuthTokenUpdated: (update) => this.persistGoogleSearchConsoleOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'google-analytics-data-api') {
        return new (await import('../connectors/google-analytics-data-api.js')).GoogleAnalyticsDataApiSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'google-ads') {
        return new (await import('../connectors/google-ads.js')).GoogleAdsSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'google-drive') {
        return new (await import('../connectors/google-drive.js')).GoogleDriveSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'gmail') {
        return new (await import('../connectors/gmail.js')).GmailSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'google-calendar') {
        return new (await import('../connectors/google-calendar.js')).GoogleCalendarSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'google-tasks') {
        return new (await import('../connectors/google-tasks.js')).GoogleTasksSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'airtable') {
        return new (await import('../connectors/airtable.js')).AirtableSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'asana') {
        return new (await import('../connectors/asana.js')).AsanaSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'jira') {
        return new (await import('../connectors/jira.js')).JiraSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'linear') {
        return new (await import('../connectors/linear.js')).LinearSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'amazon-ads') {
        return new (await import('../connectors/amazon-ads.js')).AmazonAdsSource({
          onOAuthTokenUpdated: (update) => this.persistAmazonAdsOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'amazon-seller-partner') {
        return new (await import('../connectors/amazon-seller-partner.js')).AmazonSellerPartnerSource({
          onOAuthTokenUpdated: (update) => this.persistAmazonSellerPartnerOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'gitlab') {
        return new (await import('../connectors/gitlab.js')).GitLabSource({
          onOAuthTokenUpdated: (update) => this.persistSourceOAuthTokens(resource, update),
        });
      }
      if (reference.id === 'zendesk') {
        return new (await import('../connectors/zendesk.js')).ZendeskSource({
          onRefreshTokenUpdated: async (refreshToken) => {
            const resolved = await resolveExternalSecretReferences(
              resource.configuration,
              resource.workspaceId,
              this.options.externalSecretResolver,
            );
            if (resolved.configuration.refresh_token === refreshToken) return;
            const updatedConfiguration = mergeConfiguration(resolved.configuration, { refresh_token: refreshToken });
            const persistedConfiguration = preserveExternalSecretReferences(
              updatedConfiguration,
              resource.configuration,
              resolved.configuration,
            );
            resource.configuration = (await this.repository.updateSourceConfiguration(
              resource.sourceId,
              persistedConfiguration,
            )).configuration;
          },
        });
      }
      return loadConnector(reference.id, 'source');
    }
    if (reference.kind === 'registered') {
      const connector = await this.getSourceConnector(reference.name);
      if (!connector) throw new ControlPlaneError(400, 'Registered source connector was not found');
      return connector;
    }
    if (reference.kind === 'catalog') {
      return new ProcessAirbyteSource(
        dockerConnectorCommand(`${reference.entry.dockerRepository}:${reference.entry.dockerImageTag}`),
        reference.entry.specification,
        reference.entry.connectorIPCOptions,
        reference.entry.supportsFileTransfer,
      );
    }
    if (reference.kind === 'definition') {
      const definition = await this.getConnectorDefinition(resource.workspaceId, 'source', reference.definitionId);
      return new ProcessAirbyteSource(dockerConnectorCommand(
        `${definition.dockerRepository}:${definition.dockerImageTag}`,
      ));
    }
    if (reference.kind === 'declarative') {
      const definition = await this.getDeclarativeSourceDefinition(resource.workspaceId, reference.definitionId);
      const { loadDeclarativeSourceFromManifest } = await import('../connectors/declarative.js');
      return loadDeclarativeSourceFromManifest(definition.manifest);
    }
    if (reference.kind === 'module') return loadConnector(reference.specifier, 'source');
    if (reference.kind === 'executable') {
      return new ProcessAirbyteSource({
        command: reference.command,
        ...(reference.args === undefined ? {} : { args: reference.args }),
      });
    }
    return new ProcessAirbyteSource(dockerConnectorCommand(reference.image, {
      ...(reference.runtime === undefined ? {} : { runtime: reference.runtime }),
      ...(reference.mountPath === undefined ? {} : { mountPath: reference.mountPath }),
      ...(reference.args === undefined ? {} : { args: reference.args }),
      ...(reference.user === undefined ? {} : { user: reference.user }),
    }));
  }

  private async createDestinationActor(resource: DestinationResource): Promise<AirbyteDestination> {
    return withProtocolValidationDestination(await this.createDestinationActorImplementation(resource));
  }

  private async createDestinationActorImplementation(resource: DestinationResource): Promise<AirbyteDestination> {
    const reference = resource.connector;
    if (reference.kind === 'builtin') {
      if (!isBuiltinConnector(reference.id, 'destination')) {
        throw new ControlPlaneError(400, 'Built-in connector ' + reference.id + ' is unavailable for destinations');
      }
      return loadConnector(reference.id, 'destination');
    }
    if (reference.kind === 'registered') {
      const connector = await this.getDestinationConnector(reference.name);
      if (!connector) throw new ControlPlaneError(400, 'Registered destination connector was not found');
      return connector;
    }
    if (reference.kind === 'catalog') {
      return new ProcessAirbyteDestination(
        dockerConnectorCommand(`${reference.entry.dockerRepository}:${reference.entry.dockerImageTag}`),
        reference.entry.specification,
        reference.entry.connectorIPCOptions,
        reference.entry.supportsFileTransfer,
      );
    }
    if (reference.kind === 'definition') {
      const definition = await this.getConnectorDefinition(resource.workspaceId, 'destination', reference.definitionId);
      return new ProcessAirbyteDestination(dockerConnectorCommand(
        `${definition.dockerRepository}:${definition.dockerImageTag}`,
      ));
    }
    if (reference.kind === 'declarative') {
      throw new ControlPlaneError(400, 'Declarative source definitions can only be used by sources');
    }
    if (reference.kind === 'module') return loadConnector(reference.specifier, 'destination');
    if (reference.kind === 'executable') {
      return new ProcessAirbyteDestination({
        command: reference.command,
        ...(reference.args === undefined ? {} : { args: reference.args }),
      });
    }
    return new ProcessAirbyteDestination(dockerConnectorCommand(reference.image, {
      ...(reference.runtime === undefined ? {} : { runtime: reference.runtime }),
      ...(reference.mountPath === undefined ? {} : { mountPath: reference.mountPath }),
      ...(reference.args === undefined ? {} : { args: reference.args }),
      ...(reference.user === undefined ? {} : { user: reference.user }),
    }));
  }
}

function withProtocolValidationSource(actor: AirbyteSource): AirbyteSource {
  const validated = Object.create(actor) as AirbyteSource;
  const loadSpecification = actorSpecificationLoader(actor, 'Source');
  const spec = (signal?: AbortSignal) => loadSpecification(signal);
  const assertCompatible = async (signal?: AbortSignal): Promise<void> => {
    assertSupportedAirbyteProtocolVersion(await loadSpecification(signal), 'Source');
  };
  const check = async (configuration: JsonObject, signal?: AbortSignal) => {
    await assertCompatible(signal);
    const status = await actor.check(configuration, signal);
    assertAirbyteMessage(checkEnvelope(status), 'Source connection check');
    return status;
  };
  const discover = async (configuration: JsonObject, signal?: AbortSignal) => {
    await assertCompatible(signal);
    const catalog = await actor.discover(configuration, signal);
    assertAirbyteMessage(catalogEnvelope(catalog), 'Source discovery catalog');
    return catalog;
  };
  validated.spec = spec;
  if (actor.localFilePath !== undefined) validated.localFilePath = actor.localFilePath.bind(actor);
  validated.check = check;
  validated.discover = discover;
  validated.read = async (configuration, catalog, state, signal, dataChannel, fileTransfer) => {
    await assertCompatible(signal);
    return actor.read(configuration, catalog, state, signal, dataChannel, fileTransfer);
  };
  return validated;
}

function withProtocolValidationDestination(actor: AirbyteDestination): AirbyteDestination {
  const validated = Object.create(actor) as AirbyteDestination;
  const loadSpecification = actorSpecificationLoader(actor, 'Destination');
  const spec = (signal?: AbortSignal) => loadSpecification(signal);
  if (actor.localFilePath !== undefined) validated.localFilePath = actor.localFilePath.bind(actor);
  if (actor.localFileLockPath !== undefined) validated.localFileLockPath = actor.localFileLockPath.bind(actor);
  const assertCompatible = async (signal?: AbortSignal): Promise<void> => {
    assertSupportedAirbyteProtocolVersion(await loadSpecification(signal), 'Destination');
  };
  const check = async (configuration: JsonObject, signal?: AbortSignal) => {
    await assertCompatible(signal);
    const status = await actor.check(configuration, signal);
    assertAirbyteMessage(checkEnvelope(status), 'Destination connection check');
    return status;
  };
  const discover = actor.discover;
  const validatedDiscover = discover === undefined ? undefined : async (
    configuration: JsonObject,
    signal?: AbortSignal,
  ) => {
    await assertCompatible(signal);
    const catalog = await discover.call(actor, configuration, signal);
    assertDestinationCatalog(catalog, 'Destination discovery result');
    assertAirbyteMessage(destinationCatalogEnvelope(catalog), 'Destination discovery result');
    return catalog;
  };

  const clear = actor.clear;
  const validatedClear = clear === undefined ? undefined : async (
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ) => {
    await assertCompatible(signal);
    await clear.call(
      actor,
      configuration,
      catalog,
      protocolValidatedCallback(onMessage, 'Destination clear message'),
      signal,
    );
  };

  const write = async (
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ) => {
    await assertCompatible(signal);
    const acknowledgements = await actor.write(
      configuration,
      catalog,
      messages,
      protocolValidatedCallback(onMessage, 'Destination message'),
      signal,
      dataChannel,
      fileTransfer,
    );
    return (async function* () {
      for await (const state of acknowledgements) {
        assertAirbyteMessage(stateEnvelope(state), 'Destination state acknowledgement');
        yield state;
      }
    })();
  };

  validated.spec = spec;
  validated.check = check;
  if (validatedDiscover !== undefined) validated.discover = validatedDiscover;
  if (validatedClear !== undefined) validated.clear = validatedClear;
  validated.write = write;
  return validated;
}

function actorSpecificationLoader(
  actor: AirbyteSource | AirbyteDestination,
  label: 'Source' | 'Destination',
): (signal?: AbortSignal) => Promise<ConnectorSpecification> {
  let pending: Promise<ConnectorSpecification> | undefined;
  return (signal) => {
    if (pending !== undefined) return pending;
    pending = Promise.resolve()
      .then(() => actor.spec(signal))
      .then((specification) => {
        assertAirbyteMessage(specEnvelope(specification), `${label} specification`);
        return specification;
      })
      .catch((error: unknown) => {
        pending = undefined;
        throw error;
      });
    return pending;
  };
}


function protocolValidatedCallback(
  onMessage: ((message: AirbyteMessage) => void | Promise<void>) | undefined,
  label: string,
): ((message: AirbyteMessage) => Promise<void>) | undefined {
  if (onMessage === undefined) return undefined;
  return async (message) => {
    assertAirbyteMessage(message, label);
    await onMessage(message);
  };
}

function objectBody(value: unknown, label: string): JsonObject {
  try {
    return asJsonObject(value, label);
  } catch (error) {
    throw new ControlPlaneError(400, error instanceof Error ? error.message : label + ' must be a JSON object');
  }
}

function parseWorkspaceNotifications(value: unknown): JsonObject {
  const notifications = objectBody(value, 'Workspace notifications');
  const normalized: JsonObject = { ...notifications };
  const eventTypes: WorkspaceWebhookEventType[] = [
    'success',
    'failure',
    'connection_update',
    'connection_update_action_required',
  ];
  for (const eventType of eventTypes) {
    const eventValue = notifications[eventType];
    if (eventValue === undefined) continue;
    const eventSettings = objectBody(eventValue, `notifications.${eventType}`);
    if (eventSettings.webhook === undefined) continue;
    const webhook = objectBody(eventSettings.webhook, `notifications.${eventType}.webhook`);
    if (webhook.enabled !== undefined && typeof webhook.enabled !== 'boolean') {
      throw new ControlPlaneError(400, `notifications.${eventType}.webhook.enabled must be a boolean`);
    }
    const urlValue = webhook.url;
    if (urlValue !== undefined && typeof urlValue !== 'string') {
      throw new ControlPlaneError(400, `notifications.${eventType}.webhook.url must be a string`);
    }
    const url = typeof urlValue === 'string' ? urlValue.trim() : '';
    if (url.length > 0) {
      try {
        const parsed = new URL(url);
        if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:')
          || parsed.username !== '' || parsed.password !== '') {
          throw new Error('URL must use HTTP or HTTPS without embedded credentials');
        }
      } catch (error) {
        throw new ControlPlaneError(
          400,
          `notifications.${eventType}.webhook.url must be an absolute HTTP or HTTPS URL without embedded credentials`,
          { cause: error },
        );
      }
    }
    if (webhook.enabled === true && url.length === 0) {
      throw new ControlPlaneError(400, `notifications.${eventType}.webhook.url is required when enabled`);
    }
    normalized[eventType] = {
      ...eventSettings,
      webhook: { ...webhook, ...(urlValue === undefined ? {} : { url }) },
    };
  }
  return normalized;
}

function requiredString(body: JsonObject, key: string): string {
  const value = body[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ControlPlaneError(400, 'Field ' + key + ' must be a non-empty string');
  }
  return value;
}

function nonBlankString(body: JsonObject, key: string): string {
  const value = requiredString(body, key).trim();
  if (value.length === 0) throw new ControlPlaneError(400, 'Field ' + key + ' must not be blank');
  return value;
}

function tagName(body: JsonObject, key: string): string {
  const name = nonBlankString(body, key);
  if ([...name].length > 30) throw new ControlPlaneError(400, 'Tag names can contain at most 30 characters');
  return name;
}

function connectionTagIds(value: unknown): string[] {
  if (!Array.isArray(value)) throw new ControlPlaneError(400, 'Field tagIds must be an array');
  if (value.length > 10) throw new ControlPlaneError(400, 'A connection can have at most 10 tags');
  const tagIds = value.map((entry) => {
    if (typeof entry !== 'string' || entry.trim().length === 0) {
      throw new ControlPlaneError(400, 'Each tagIds entry must be a non-empty string');
    }
    return entry.trim();
  });
  if (new Set(tagIds).size !== tagIds.length) {
    throw new ControlPlaneError(400, 'Field tagIds cannot contain duplicates');
  }
  return tagIds;
}

function tagColor(body: JsonObject, key: string): string {
  const value = nonBlankString(body, key);
  const hex = value.startsWith('#') ? value.slice(1) : value;
  if (!/^[\da-f]{6}$/iu.test(hex)) {
    throw new ControlPlaneError(400, 'Field color must be a 6-digit hexadecimal color');
  }
  return hex.toUpperCase();
}

function nonNegativeVersion(value: unknown, key: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new ControlPlaneError(400, 'Field ' + key + ' must be a non-negative safe integer');
  }
  return value;
}

function requiredHttpUrl(body: JsonObject, key: string): string {
  const value = nonBlankString(body, key);
  let url: URL;
  try {
    url = new URL(value);
  } catch (error) {
    throw new ControlPlaneError(400, 'Field ' + key + ' must be an absolute URL', { cause: error });
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new ControlPlaneError(400, 'Field ' + key + ' must use HTTP or HTTPS');
  }
  return value;
}

function requiredHttpsUrl(body: JsonObject, key: string): string {
  const value = nonBlankString(body, key);
  try {
    const url = new URL(value);
    if (url.protocol !== 'https:' || url.username || url.password) {
      throw new ControlPlaneError(400, `Field ${key} must use HTTPS without embedded credentials`);
    }
    return url.toString();
  } catch (error) {
    if (error instanceof ControlPlaneError) throw error;
    throw new ControlPlaneError(400, `Field ${key} must be an absolute HTTPS URL`, { cause: error });
  }
}

function isUniqueConstraintError(error: unknown): boolean {
  return typeof error === 'object'
    && error !== null
    && 'code' in error
    && typeof error.code === 'string'
    && (error.code === '23505' || error.code.startsWith('SQLITE_CONSTRAINT_UNIQUE'));
}

function connectionStatus(
  value: unknown,
  fallback: ConnectionResource['status'],
): ConnectionResource['status'] {
  if (value === undefined) return fallback;
  if (value === 'active' || value === 'inactive' || value === 'deprecated') return value;
  throw new ControlPlaneError(400, 'status must be active, inactive, or deprecated');
}

function parseSchemaChangePolicy(value: unknown, fallback: SchemaChangePolicy): SchemaChangePolicy {
  if (value === undefined) return fallback;
  if (value === 'propagate_all'
    || value === 'propagate_fields'
    || value === 'approve_changes'
    || value === 'stop_on_change') return value;
  throw new ControlPlaneError(
    400,
    'schemaChangePolicy must be propagate_all, propagate_fields, approve_changes, or stop_on_change',
  );
}

function parseConnectionSchemaChangePolicy(
  body: JsonObject,
  fallback: SchemaChangePolicy,
): SchemaChangePolicy {
  const localPolicy = body.schemaChangePolicy === undefined
    ? undefined
    : parseSchemaChangePolicy(body.schemaChangePolicy, fallback);
  const airbytePolicy = body.nonBreakingSchemaUpdatesBehavior === undefined
    ? undefined
    : schemaChangePolicyFromAirbyteBehavior(body.nonBreakingSchemaUpdatesBehavior);
  if (localPolicy !== undefined && airbytePolicy !== undefined && localPolicy !== airbytePolicy) {
    throw new ControlPlaneError(
      400,
      'schemaChangePolicy and nonBreakingSchemaUpdatesBehavior must describe the same behavior',
    );
  }
  return airbytePolicy ?? localPolicy ?? fallback;
}

function schemaChangePolicyFromAirbyteBehavior(value: unknown): SchemaChangePolicy {
  if (value === 'ignore') return 'approve_changes';
  if (value === 'disable_connection') return 'stop_on_change';
  if (value === 'propagate_columns') return 'propagate_fields';
  if (value === 'propagate_fully') return 'propagate_all';
  throw new ControlPlaneError(
    400,
    'nonBreakingSchemaUpdatesBehavior must be ignore, disable_connection, propagate_columns, or propagate_fully',
  );
}

function toNonBreakingSchemaUpdatesBehavior(
  policy: SchemaChangePolicy,
): NonBreakingSchemaUpdatesBehavior {
  switch (policy) {
    case 'approve_changes': return 'ignore';
    case 'stop_on_change': return 'disable_connection';
    case 'propagate_fields': return 'propagate_columns';
    case 'propagate_all': return 'propagate_fully';
  }
}

function parseNamespaceDefinition(
  value: unknown,
  fallback: NamespaceDefinition,
): NamespaceDefinition {
  if (value === undefined) return fallback;
  if (value === 'source' || value === 'destination' || value === 'custom_format') return value;
  throw new ControlPlaneError(400, 'namespaceDefinition must be source, destination, or custom_format');
}

function parseNamespaceFormat(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ControlPlaneError(400, 'namespaceFormat must be a string');
  for (const match of value.matchAll(/\$\{([^}]+)\}/gu)) {
    if (match[1] !== 'SOURCE_NAMESPACE') {
      throw new ControlPlaneError(400, 'namespaceFormat supports the ${SOURCE_NAMESPACE} variable');
    }
  }
  return value;
}

function parseConnectionPrefix(value: unknown, fallback: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string') throw new ControlPlaneError(400, 'prefix must be a string');
  return value;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ControlPlaneError(400, 'Expected a string value');
  return value;
}

function objectField(body: JsonObject, key: string, label: string): JsonObject {
  try {
    return asJsonObject(body[key], label);
  } catch (error) {
    throw new ControlPlaneError(400, error instanceof Error ? error.message : label + ' must be a JSON object');
  }
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseOAuthInputConfiguration(value: unknown): JsonObject {
  if (value === undefined || value === null || value === '') return {};
  if (typeof value === 'string') {
    try {
      return objectBody(JSON.parse(value) as unknown, 'oAuthInputConfiguration');
    } catch (error) {
      if (error instanceof ControlPlaneError) throw error;
      throw new ControlPlaneError(400, 'oAuthInputConfiguration must contain valid JSON', { cause: error });
    }
  }
  return objectBody(value, 'oAuthInputConfiguration');
}

function oauthSpecificationProperties(specification: unknown): Array<[string, JsonObject]> {
  if (!isJsonObject(specification)) return [];
  const properties = isJsonObject(specification.properties)
    ? specification.properties
    : Object.fromEntries(Object.entries(specification).filter(([key]) => ![
      'type', '$schema', 'required', 'additionalProperties', 'title', 'description', 'examples',
    ].includes(key)));
  return Object.entries(properties).flatMap(([key, value]) => isJsonObject(value) ? [[key, value]] : []);
}

function oauthRequiredFields(specification: unknown): string[] {
  if (!isJsonObject(specification) || !Array.isArray(specification.required)) return [];
  return specification.required.filter((value): value is string => typeof value === 'string');
}

function validateOAuthConfiguration(value: JsonObject, specification: unknown, label: string): void {
  if (specification === undefined) {
    if (Object.keys(value).length > 0) throw new ControlPlaneError(400, `${label} is not declared by the connector`);
    return;
  }
  const properties = new Map(oauthSpecificationProperties(specification));
  for (const key of oauthRequiredFields(specification)) {
      if (!Object.hasOwn(value, key) || value[key] === null || value[key] === '') {
      throw new ControlPlaneError(400, `${label} requires ${key}`);
    }
  }
  if (isJsonObject(specification) && specification.additionalProperties === false) {
    for (const key of Object.keys(value)) {
      if (!properties.has(key)) throw new ControlPlaneError(400, `${label} contains an undeclared field: ${key}`);
    }
  }
  for (const [key, field] of properties) {
    if (!Object.hasOwn(value, key)) continue;
    const expected = field.type;
    if (expected === undefined) continue;
    const accepted = Array.isArray(expected) ? expected : [expected];
    if (!accepted.some((type) => oauthTypeMatches(value[key], type))) {
      throw new ControlPlaneError(400, `${label} field ${key} has an invalid type`);
    }
  }
}

function oauthTypeMatches(value: unknown, type: unknown): boolean {
  if (type === 'null') return value === null;
  if (type === 'object') return isJsonObject(value);
  if (type === 'array') return Array.isArray(value);
  if (type === 'string') return typeof value === 'string';
  if (type === 'boolean') return typeof value === 'boolean';
  if (type === 'integer') return typeof value === 'number' && Number.isInteger(value);
  if (type === 'number') return typeof value === 'number' && Number.isFinite(value);
  return true;
}

function mapOAuthConfiguration(value: JsonObject, specification: unknown): JsonObject {
  const result: JsonObject = {};
  for (const [name, field] of oauthSpecificationProperties(specification)) {
    if (!Object.hasOwn(value, name)) continue;
    setJsonPath(result, oauthConnectorConfigPath(field.path_in_connector_config, name), value[name]!);
  }
  return result;
}

function oauthConnectorConfigPath(value: unknown, fallback: string): string[] {
  if (value === undefined) return [fallback];
  if (!Array.isArray(value) || value.length === 0
    || !value.every((part) => typeof part === 'string' && part.length > 0)) {
    throw new ControlPlaneError(400, 'OAuth connector configuration paths must be non-empty string arrays');
  }
  return value as string[];
}

function setJsonPath(target: JsonObject, path: string[], value: JsonValue): void {
  let current = target;
  for (const key of path.slice(0, -1)) {
    const previous = getJsonProperty(current, key);
    if (previous !== undefined && !isJsonObject(previous)) {
      throw new ControlPlaneError(400, `OAuth connector configuration path conflicts at ${key}`);
    }
    if (previous === undefined) {
      const child: JsonObject = {};
      setJsonProperty(current, key, child);
      current = child;
    } else {
      current = previous;
    }
  }
  const last = path[path.length - 1];
  if (last === undefined) throw new ControlPlaneError(400, 'OAuth connector configuration path is empty');
  setJsonProperty(current, last, value);
}

function createOAuthState(value: unknown): string {
  const state = isJsonObject(value) ? value : {};
  const min = state.min === undefined ? 10 : state.min;
  const max = state.max === undefined ? 64 : state.max;
  if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max)
    || (min as number) < 1 || (max as number) < (min as number) || (max as number) > 2048) {
    throw new ControlPlaneError(400, 'The source OAuth state length constraints are invalid');
  }
  const length = Math.max(min as number, Math.min(32, max as number));
  return randomBytes(length).toString('base64url').slice(0, length);
}

function optionalOAuthString(value: unknown, fallback: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ControlPlaneError(400, 'OAuth connector key overrides must be non-empty strings');
  }
  return value;
}

function createOAuthTemplateScope(
  oauthInput: Record<string, unknown>,
  configuration: JsonObject,
  serverInput: JsonObject,
  callbackUrl: string,
  state: string,
): JsonObject {
  const clientIdKey = optionalOAuthString(oauthInput.client_id_key, 'client_id');
  const clientSecretKey = optionalOAuthString(oauthInput.client_secret_key, 'client_secret');
  const redirectUriKey = optionalOAuthString(oauthInput.redirect_uri_key, 'redirect_uri');
  const scopeKey = optionalOAuthString(oauthInput.scope_key, 'scope');
  const stateKey = optionalOAuthString(oauthInput.state_key, 'state');
  const authCodeKey = optionalOAuthString(oauthInput.auth_code_key, 'code');
  const tokenExpiryKey = optionalOAuthString(oauthInput.token_expiry_key, 'expires_in');
  const clientId = oauthTemplateValue(serverInput, configuration, clientIdKey);
  const clientSecret = oauthTemplateValue(serverInput, configuration, clientSecretKey);
  const scopeValue = typeof oauthInput.scope === 'string'
    ? oauthInput.scope
    : oauthTemplateValue(configuration, configuration, scopeKey);
  return {
    config: configuration,
    client_id_key: clientIdKey,
    client_id_value: clientId ?? '',
    client_id_param: oauthParameter(clientIdKey, clientId),
    client_secret_key: clientSecretKey,
    client_secret_value: clientSecret ?? '',
    client_secret_param: oauthParameter(clientSecretKey, clientSecret),
    redirect_uri_key: redirectUriKey,
    redirect_uri_value: callbackUrl,
    redirect_uri_param: oauthParameter(redirectUriKey, callbackUrl),
    scope_key: scopeKey,
    scope_value: scopeValue ?? '',
    scope_param: oauthParameter(scopeKey, scopeValue),
    state_key: stateKey,
    state_value: state,
    state_param: oauthParameter(stateKey, state),
    state,
    auth_code_key: authCodeKey,
    auth_code_value: '',
    auth_code_param: oauthParameter(authCodeKey, ''),
    token_expiry_key: tokenExpiryKey,
  };
}

function oauthTemplateValue(primary: JsonObject, fallback: JsonObject, key: string): JsonValue | undefined {
  if (Object.hasOwn(primary, key)) return primary[key];
  if (Object.hasOwn(fallback, key)) return fallback[key];
  const path = key.split('.');
  return getJsonPath(fallback, path);
}

function oauthParameter(key: string, value: unknown): string {
  const serialized = value === undefined || value === null
    ? ''
    : typeof value === 'string' ? value : JSON.stringify(value);
  return key + '=' + encodeURIComponent(serialized);
}

function getJsonPath(value: unknown, path: Array<string | number>): JsonValue | undefined {
  let current: unknown = value;
  for (const key of path) {
    if (Array.isArray(current) && typeof key === 'number' && Object.hasOwn(current, key)) current = current[key];
    else if (isJsonObject(current) && typeof key === 'string' && Object.hasOwn(current, key)) current = current[key];
    else return undefined;
  }
  return current as JsonValue | undefined;
}

function renderOAuthTemplates(value: unknown, scope: Record<string, unknown>): unknown {
  if (typeof value === 'string') return renderJinjaValue(value, scope);
  if (Array.isArray(value)) return value.map((entry) => renderOAuthTemplates(entry, scope));
  if (!isJsonObject(value)) return value;
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => {
    const renderedKey = renderJinjaValue(key, scope);
    if (typeof renderedKey !== 'string') throw new Error('OAuth template keys must render to strings');
    return [renderedKey, renderOAuthTemplates(entry, scope)];
  }));
}

function requireRenderedHttpsUrl(value: unknown, label: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new ControlPlaneError(400, `${label} must render to a URL`);
  let url: URL;
  try {
    url = new URL(value);
  } catch (error) {
    throw new ControlPlaneError(400, `${label} must be an absolute HTTPS URL`, { cause: error });
  }
  if (url.protocol !== 'https:' || url.username || url.password) {
    throw new ControlPlaneError(400, `${label} must use HTTPS without embedded credentials`);
  }
  return url.toString();
}

function stringHeaders(value: unknown): Record<string, string> {
  if (!isJsonObject(value)) throw new ControlPlaneError(400, 'OAuth access token headers must render to an object');
  const headers: Record<string, string> = {};
  for (const [key, headerValue] of Object.entries(value)) {
    if (typeof headerValue !== 'string') throw new ControlPlaneError(400, 'OAuth access token header values must render to strings');
    setJsonProperty(headers, key, headerValue);
  }
  return headers;
}

function requiredContextString(context: JsonObject, key: string): string {
  const value = context[key];
  if (typeof value !== 'string' || value.length === 0) throw new ControlPlaneError(400, 'OAuth request context is invalid');
  return value;
}

async function readOAuthResponse(response: Response, maximumBytes: number): Promise<string> {
  if (!response.body) return '';
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let bytes = 0;
  let text = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return text + decoder.decode();
      bytes += value.byteLength;
      if (bytes > maximumBytes) {
        void reader.cancel().catch(() => undefined);
        throw new Error('OAuth token response is too large');
      }
      text += decoder.decode(value, { stream: true });
    }
  } finally {
    reader.releaseLock();
  }
}

function mapOAuthOutput(response: JsonObject, specification: unknown, extractOutput: unknown): JsonObject {
  const result: JsonObject = {};
  const properties = oauthSpecificationProperties(specification);
  const propertyNames = new Set(properties.map(([name]) => name));
  for (const [name, field] of properties) {
    const responsePath = Array.isArray(field.path_in_oauth_response)
      && field.path_in_oauth_response.every((part) => typeof part === 'string' || typeof part === 'number')
      ? field.path_in_oauth_response as Array<string | number>
      : [name];
    const output = getJsonPath(response, responsePath);
    if (output === undefined || output === null) {
      if (oauthRequiredFields(specification).includes(name)) {
        throw new Error(`OAuth token response is missing ${name}`);
      }
      continue;
    }
    setJsonPath(result, oauthConnectorConfigPath(field.path_in_connector_config, name), output);
  }
  if (Array.isArray(extractOutput)) {
    for (const name of extractOutput) {
      if (typeof name !== 'string' || propertyNames.has(name)) continue;
      const value = getJsonProperty(response, name);
      if (value !== undefined) setJsonProperty(result, name, value);
    }
  }
  if (properties.length === 0) {
    for (const name of oauthRequiredFields(specification)) {
      const value = getJsonProperty(response, name);
      if (value === undefined || value === null) throw new Error(`OAuth token response is missing ${name}`);
      setJsonProperty(result, name, value);
    }
  }
  return result;
}

function optionalStringArray(value: unknown, label: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ControlPlaneError(400, label + ' must be an array of strings');
  }
  return value;
}

function configuredCatalog(value: unknown): ConfiguredAirbyteCatalog {
  const body = objectBody(value, 'Catalog');
  try {
    assertConfiguredAirbyteCatalog(body, 'Catalog');
  } catch (error) {
    throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Catalog is invalid', { cause: error });
  }
  const catalog = body as unknown as ConfiguredAirbyteCatalog;
  try {
    validateCatalogGenerationMetadata(catalog);
  } catch (error) {
    throw new ControlPlaneError(400, error instanceof Error ? error.message : 'Invalid catalog generation metadata', {
      cause: error,
    });
  }
  return withoutMappingRefreshMetadata(catalog);
}

function parseSchedule(body: JsonObject, previous?: ConnectionSchedule): ConnectionSchedule {
  const scheduleBody = body.schedule === undefined
    ? body
    : objectBody(body.schedule, 'Schedule');
  const scheduleType = optionalString(scheduleBody.scheduleType) ?? 'manual';
  if (scheduleType === 'manual') return { scheduleType };
  if (scheduleType === 'cron') {
    const cronExpression = requiredString(scheduleBody, 'cronExpression');
    const timeZone = optionalString(scheduleBody.timeZone);
    const requestedDialect = optionalString(scheduleBody.cronDialect);
    if (requestedDialect !== undefined && requestedDialect !== 'quartz' && requestedDialect !== 'unix') {
      throw new ControlPlaneError(400, 'cronDialect must be quartz or unix');
    }
    const cronDialect = requestedDialect ?? (previous?.scheduleType === 'cron'
      ? previous.cronDialect ?? 'unix'
      : cronExpression.trim().split(/\s+/u).length >= 6 ? 'quartz' : 'unix');
    return { scheduleType, cronExpression, cronDialect, ...(timeZone === undefined ? {} : { timeZone }) };
  }
  if (scheduleType === 'basic') {
    const basicTiming = requiredString(scheduleBody, 'basicTiming');
    return { scheduleType, basicTiming };
  }
  throw new ControlPlaneError(400, 'scheduleType must be manual, basic, or cron');
}

function connectionSyncModes(
  sourceModes: AirbyteSyncMode[],
  destinationModes: AirbyteDestinationSyncMode[],
): string[] {
  const result = new Set<string>();
  for (const sourceMode of sourceModes) {
    for (const destinationMode of destinationModes) {
      if (sourceMode === 'full_refresh') {
        const compositeMode: Partial<Record<AirbyteDestinationSyncMode, string>> = {
          overwrite: 'full_refresh_overwrite',
          append: 'full_refresh_append',
          append_dedup: 'full_refresh_overwrite_deduped',
          update: 'full_refresh_update',
          soft_delete: 'full_refresh_soft_delete',
        };
        const mode = compositeMode[destinationMode];
        if (mode) result.add(mode);
      } else {
        const compositeMode: Partial<Record<AirbyteDestinationSyncMode, string>> = {
          append: 'incremental_append',
          append_dedup: 'incremental_deduped_history',
          update: 'incremental_update',
          soft_delete: 'incremental_soft_delete',
        };
        const mode = compositeMode[destinationMode];
        if (mode) result.add(mode);
      }
    }
  }
  return [...result];
}

function propertyFieldPaths(schema: JsonObject): string[][] {
  const properties = schemaObject(schema.properties);
  if (!properties) return [];
  const paths: string[][] = [];
  for (const [name, property] of Object.entries(properties)) {
    paths.push([name]);
    for (const nested of propertyNestedPaths(property)) {
      paths.push([name, ...nested]);
    }
  }
  return paths;
}

function propertyNestedPaths(schema: unknown): string[][] {
  const object = schemaObject(schema);
  if (!object) return [];
  const properties = schemaObject(object.properties);
  if (properties) {
    const paths: string[][] = [];
    for (const [name, property] of Object.entries(properties)) {
      paths.push([name]);
      for (const nested of propertyNestedPaths(property)) paths.push([name, ...nested]);
    }
    return paths;
  }
  return propertyNestedPaths(object.items);
}

function schemaObject(value: unknown): JsonObject | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as JsonObject
    : undefined;
}

function containsMaskedValue(value: JsonValue): boolean {
  if (value === maskedSecretValue) return true;
  if (Array.isArray(value)) return value.some(containsMaskedValue);
  if (typeof value !== 'object' || value === null) return false;
  return Object.values(value).some(containsMaskedValue);
}

function isSecretCoordinate(value: unknown): value is { _secret: string } {
  return typeof value === 'object'
    && value !== null
    && !Array.isArray(value)
    && '_secret' in value
    && typeof value._secret === 'string';
}

function secretCoordinate(value: JsonValue | undefined): string | undefined {
  return isSecretCoordinate(value) ? value._secret : undefined;
}

function connectorSpecificationKey(connector: ConnectorReference): unknown {
  if (connector.kind === 'catalog') {
    return {
      kind: connector.kind,
      definitionId: connector.entry.definitionId,
      dockerRepository: connector.entry.dockerRepository,
      dockerImageTag: connector.entry.dockerImageTag,
      specificationHash: createHash('sha256')
        .update(JSON.stringify(connector.entry.specification), 'utf8')
        .digest('hex'),
    };
  }
  if (connector.kind === 'definition') {
    return { kind: connector.kind, definitionId: connector.definitionId };
  }
  return connector;
}

function redactNestedStrings(value: unknown, redact: (text: string) => string): unknown {
  if (typeof value === 'string') return redact(value);
  if (Array.isArray(value)) return value.map((child) => redactNestedStrings(child, redact));
  if (typeof value !== 'object' || value === null) return value;
  return Object.fromEntries(Object.entries(value).map(([key, child]) => [
    key,
    redactNestedStrings(child, redact),
  ]));
}

function redactConnectorError(error: unknown, redact: (text: string) => string): Error {
  const message = error instanceof Error ? error.message : String(error);
  return new Error(redact(message), { cause: error });
}

function parseStreamDescriptors(value: unknown): StreamDescriptor[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.length === 0) {
    throw new ControlPlaneError(400, 'streamDescriptors must be a non-empty array');
  }
  const descriptors = value.map((entry) => {
    const body = objectBody(entry, 'Stream descriptor');
    if (typeof body.name !== 'string') {
      throw new ControlPlaneError(400, 'Stream descriptor name must be a string');
    }
    if (body.namespace !== undefined && body.namespace !== null && typeof body.namespace !== 'string') {
      throw new ControlPlaneError(400, 'Stream descriptor namespace must be a string or null');
    }
    return body as StreamDescriptor;
  });
  const keys = descriptors.map((descriptor) => JSON.stringify([
    descriptor.name,
    descriptor.namespace ?? null,
  ]));
  if (new Set(keys).size !== keys.length) {
    throw new ControlPlaneError(400, 'streamDescriptors cannot contain duplicates');
  }
  return descriptors;
}

function parseRefreshMode(value: unknown): RefreshMode | undefined {
  if (value === undefined) return undefined;
  if (value === 'remove_records' || value === 'retain_records') return value;
  throw new ControlPlaneError(400, 'refreshMode must be remove_records or retain_records');
}

function selectRefreshCatalog(job: JobResource, catalog: ConfiguredAirbyteCatalog | undefined): ConfiguredAirbyteCatalog {
  if (!catalog) throw new ConfigurationError('Connection streams must be configured before refreshing data');
  if (!job.refreshMode) throw new ConfigurationError('Refresh job does not have a valid refresh mode');
  const descriptors = job.streamDescriptors ?? [];
  if (descriptors.length === 0) throw new ConfigurationError('Refresh job does not select any streams');
  const configured = new Map(catalog.streams.map((stream) => [
    JSON.stringify([stream.stream.name, stream.stream.namespace ?? null]),
    stream,
  ]));
  for (const descriptor of descriptors) {
    const stream = configured.get(JSON.stringify([descriptor.name, descriptor.namespace ?? null]));
    if (!stream || !refreshModeSupportsStream(stream, job.refreshMode)) {
      throw new ConfigurationError(`Stream ${descriptor.name} is no longer eligible for this refresh`);
    }
  }
  const selected = new Set(descriptors.map(streamGenerationKey));
  return { ...catalog, streams: catalog.streams.filter((stream) => selected.has(streamGenerationKey(stream.stream))) };
}

async function* noAirbyteMessages(): AsyncGenerator<AirbyteMessage> {
  return;
}

function clearStateSnapshot(
  states: AirbyteStateMessage[],
  streamDescriptors: StreamDescriptor[] | undefined,
): AirbyteStateMessage[] {
  if (streamDescriptors === undefined) return [];
  const selected = new Set(streamDescriptors.map((descriptor) => JSON.stringify([
    descriptor.name,
    descriptor.namespace ?? null,
  ])));
  return states.flatMap((state) => {
    if (state.type === 'STREAM' && state.stream) {
      const key = JSON.stringify([
        state.stream.stream_descriptor.name,
        state.stream.stream_descriptor.namespace ?? null,
      ]);
      return selected.has(key) ? [] : [state];
    }
    if (state.type === 'GLOBAL' && state.global) {
      return [{
        ...state,
        global: {
          ...state.global,
          stream_states: state.global.stream_states.filter((streamState) => !selected.has(JSON.stringify([
            streamState.stream_descriptor.name,
            streamState.stream_descriptor.namespace ?? null,
          ]))),
        },
      }];
    }
    return [];
  });
}
