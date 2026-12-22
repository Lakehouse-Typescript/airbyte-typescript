import { ConfigurationError } from '../../core/errors.js';
import { compareIsoDatetimes } from '../../core/iso-datetime.js';
import { setJsonProperty } from '../../core/json-value.js';
import type { JsonObject, JsonValue } from '../../protocol/types.js';
import type {
  DeclarativeCustomAuthenticatorContext,
  DeclarativeCustomAuthenticator,
  DeclarativeCustomPartitionRouter,
  DeclarativeCustomPartitionRouterStreamContext,
  DeclarativeCustomRecordComponentInitContext,
  DeclarativeCustomRecordExtractor,
  DeclarativeCustomStateMigration,
  DeclarativeCustomTransformation,
  DeclarativeCustomValidationStrategy,
  DeclarativeOAuthTokenUpdateCallback,
} from '../declarative.js';
import type { HttpClient, HttpStreamSlice } from '../http.js';

const JIRA_OAUTH_TOKEN_URL = 'https://auth.atlassian.com/oauth/token';
const JIRA_ACCESSIBLE_RESOURCES_URL = 'https://api.atlassian.com/oauth/token/accessible-resources';
const OAUTH_REFRESH_SKEW_MS = 60_000;

interface JiraOAuthToken {
  accessToken: string;
  refreshToken: string;
  expiresAt: number;
}

const jiraOAuthTokens = new WeakMap<JsonObject, JiraOAuthToken>();
const jiraOAuthRefreshes = new WeakMap<JsonObject, Promise<JiraOAuthToken>>();

export class JiraOAuthAuthenticator implements DeclarativeCustomAuthenticator {
  private readonly client: HttpClient;
  private readonly onOAuthTokenUpdated: DeclarativeOAuthTokenUpdateCallback | undefined;

  constructor(context: DeclarativeCustomAuthenticatorContext) {
    this.client = context.client;
    this.onOAuthTokenUpdated = context.onOAuthTokenUpdated;
  }

  async apply(headers: Headers, configuration: JsonObject): Promise<void> {
    const credentials = credentialsFrom(configuration);
    if (!nonEmptyString(credentials.cloud_id)) {
      throw new ConfigurationError('Jira Cloud ID could not be resolved for OAuth authentication');
    }
    headers.set('authorization', `Bearer ${await jiraAccessToken(
      configuration,
      this.client,
      this.onOAuthTokenUpdated,
    )}`);
  }

  async refreshAfterRejection(configuration: JsonObject, requestHeaders?: HeadersInit): Promise<void> {
    const sentAuthorization = new Headers(requestHeaders).get('authorization');
    const current = cachedJiraOAuthToken(configuration);
    if (current !== undefined && sentAuthorization !== null
      && sentAuthorization !== `Bearer ${current.accessToken}`) return;
    await jiraAccessToken(configuration, this.client, this.onOAuthTokenUpdated, true);
  }
}

export class JiraServiceAccountAuthenticator implements DeclarativeCustomAuthenticator {
  apply(headers: Headers, configuration: JsonObject): void {
    const credentials = credentialsFrom(configuration);
    if (!nonEmptyString(credentials.cloud_id)) {
      throw new ConfigurationError('Jira Cloud ID could not be resolved for service account authentication');
    }
    headers.set('authorization', `Bearer ${requiredString(credentials.service_account_token, 'service_account_token')}`);
  }
}

export class ValidateJiraDomain implements DeclarativeCustomValidationStrategy {
  validate(value: unknown): void {
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new ConfigurationError('Domain cannot be empty.');
    }
    if (/\s/u.test(value)) throw new ConfigurationError('Domain must not contain whitespace.');
    if (/^https?:\/\//iu.test(value)) {
      throw new ConfigurationError("Do not include 'https://'. Enter just the host, e.g. acme.atlassian.net.");
    }
    if (/[/?#]/u.test(value)) throw new ConfigurationError("Domain must be a hostname only — remove any '/', '?', or '#'.");
    if (!value.includes('.')) {
      throw new ConfigurationError('Domain must include the full host. Examples: acme.atlassian.net, jira.your-domain.com.');
    }
    const hostnamePattern = /^([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\.)+[A-Za-z]{2,}$/u;
    if (!hostnamePattern.test(value)) {
      throw new ConfigurationError('Domain must be a valid hostname. Examples: acme.atlassian.net, jira.your-domain.com.');
    }
  }
}

export class LabelsRecordExtractor implements DeclarativeCustomRecordExtractor {
  private readonly fieldPath: string[];

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.fieldPath = stringArray(context.parameters.field_path, 'LabelsRecordExtractor field_path');
  }

  extractRecords(body: unknown): JsonObject[] {
    const values = readPath(body, this.fieldPath);
    if (!Array.isArray(values)) return [];
    return values.map((value) => ({ label: jsonValue(value, 'Jira label') }));
  }
}

export class RemoveEmptyFields implements DeclarativeCustomTransformation {
  private readonly fieldPointers: string[];

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.fieldPointers = stringArray(context.parameters.field_pointers, 'RemoveEmptyFields field_pointers');
  }

  transform(record: JsonObject): JsonObject {
    for (const field of this.fieldPointers) {
      const value = Object.hasOwn(record, field) ? record[field] : undefined;
      if (isJsonObject(value)) {
        setJsonProperty(record, field, Object.fromEntries(Object.entries(value).filter(([, child]) => child !== null)));
      }
    }
    return record;
  }
}

export class SubstreamOrSinglePartitionRouter implements DeclarativeCustomPartitionRouter {
  async *streamSlices(context: DeclarativeCustomPartitionRouterStreamContext): AsyncGenerator<HttpStreamSlice> {
    const projects = context.configuration.projects;
    if (!Array.isArray(projects) || projects.length === 0) {
      yield { partition: {} };
      return;
    }
    const parent = context.parentStreamConfigs?.[0];
    if (parent === undefined || context.readParentStreamRecords === undefined) {
      throw new ConfigurationError('Jira issue partitioning requires the projects parent stream');
    }
    for await (const parentRecord of context.readParentStreamRecords(0)) {
      const value = readPath(parentRecord.record, parent.parentKey);
      if (!isPartitionValue(value)) continue;
      yield { partition: { [parent.partitionField]: value } };
    }
  }
}

export class SprintIssuesSubstreamPartitionRouter implements DeclarativeCustomPartitionRouter {
  async *streamSlices(context: DeclarativeCustomPartitionRouterStreamContext): AsyncGenerator<HttpStreamSlice> {
    const parentConfigs = context.parentStreamConfigs ?? [];
    const readParentStreamRecords = context.readParentStreamRecords;
    if (parentConfigs.length < 2 || readParentStreamRecords === undefined) {
      throw new ConfigurationError('Jira sprint issue partitioning requires the issue fields and sprints parent streams');
    }

    const fieldConfig = parentConfigs[0]!;
    const sprintConfig = parentConfigs[1]!;
    const fields: JsonValue[] = [];
    for await (const parentRecord of readParentStreamRecords(0)) {
      const value = readPath(parentRecord.record, fieldConfig.parentKey);
      if (!isPartitionValue(value)) continue;
      fields.push(value);
    }
    fields.push('key', 'status', 'created', 'updated');

    for await (const sprintRecord of readParentStreamRecords(1)) {
      const sprintId = readPath(sprintRecord.record, sprintConfig.parentKey);
      if (!isPartitionValue(sprintId)) continue;
      yield {
        partition: {
          [sprintConfig.partitionField]: sprintId,
          parent_slice: { ...sprintRecord.streamPartition },
        },
        extraFields: { fields },
      };
    }
  }
}

export class SprintIssuesStateMigration implements DeclarativeCustomStateMigration {
  shouldMigrate(state: JsonObject): boolean {
    return Array.isArray(state.states) && state.states.some((entry) => isJsonObject(entry)
      && isJsonObject(entry.partition) && Object.hasOwn(entry.partition, 'field_id')
      && Object.hasOwn(entry.partition, 'sprint_id'));
  }

  migrate(state: JsonObject): JsonObject {
    if (!Array.isArray(state.states)) return structuredClone(state);
    const states: JsonValue[] = [];
    const partitions = new Map<string, { index: number; legacy: boolean }>();
    for (const entry of state.states) {
      if (!isJsonObject(entry) || !isJsonObject(entry.partition) || !Object.hasOwn(entry.partition, 'sprint_id')) {
        states.push(structuredClone(entry));
        continue;
      }
      const partition = structuredClone(entry.partition);
      const legacy = Object.hasOwn(partition, 'field_id');
      delete partition.field_id;
      const key = JSON.stringify(partition, (_key, value: unknown) => isJsonObject(value)
        ? Object.fromEntries(Object.entries(value).sort(([left], [right]) => left.localeCompare(right)))
        : value);
      const previous = partitions.get(key);
      if (previous !== undefined && (legacy || previous.legacy)) {
        const existing = states[previous.index] as JsonObject;
        existing.cursor = earlierSprintCursor(existing.cursor, entry.cursor);
        previous.legacy = true;
      } else {
        const normalized = legacy
          ? { ...structuredClone(entry), partition, cursor: earlierSprintCursor(entry.cursor, entry.cursor) }
          : structuredClone(entry);
        partitions.set(key, { index: states.length, legacy });
        states.push(normalized);
      }
    }
    return { ...structuredClone(state), states };
  }
}

function earlierSprintCursor(left: JsonValue | undefined, right: JsonValue | undefined): JsonObject {
  if (!isJsonObject(left) || !isJsonObject(right) || typeof left.updated !== 'string' || typeof right.updated !== 'string') {
    return {};
  }
  const comparison = compareIsoDatetimes(left.updated, right.updated);
  if (comparison === undefined) return {};
  return structuredClone(comparison <= 0 ? left : right);
}

export async function prepareJiraConfiguration(
  configuration: JsonObject,
  client: HttpClient,
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback,
  signal?: AbortSignal,
): Promise<void> {
  const rawDomain = requiredString(configuration.domain, 'domain');
  const domain = rawDomain.split('://').at(-1)!.replace(/\/+$/u, '');
  configuration.domain = domain;
  new ValidateJiraDomain().validate(domain);

  if (!isJsonObject(configuration.credentials)) return;
  const credentials = configuration.credentials;
  const authType = credentials.auth_type;
  if (authType === 'Service Account' && !nonEmptyString(credentials.cloud_id)) {
    const response = await client.send(`https://${domain}/_edge/tenant_info`, {
      ...(signal === undefined ? {} : { signal }),
    });
    const tenantInfo = asJsonObject(await response.json(), 'Jira tenant information');
    const cloudId = tenantInfo.cloudId;
    if (!nonEmptyString(cloudId)) {
      throw new ConfigurationError(`Could not resolve Cloud ID from https://${domain}/_edge/tenant_info. Verify the domain is a valid Jira Cloud site.`);
    }
    credentials.cloud_id = cloudId;
    return;
  }
  if (authType === 'OAuth2.0' && !nonEmptyString(credentials.cloud_id)) {
    const token = await jiraAccessToken(configuration, client, onOAuthTokenUpdated, false, signal);
    const response = await client.send(JIRA_ACCESSIBLE_RESOURCES_URL, {
      headers: { authorization: `Bearer ${token}` },
      ...(signal === undefined ? {} : { signal }),
    });
    const resources = await response.json();
    if (!Array.isArray(resources)) throw new ConfigurationError('Jira OAuth accessible resources response was not an array');
    const match = resources.find((resource) => {
      if (!isJsonObject(resource) || typeof resource.url !== 'string') return false;
      try {
        return new URL(resource.url).hostname.toLowerCase() === domain.toLowerCase();
      } catch {
        return false;
      }
    });
    if (!isJsonObject(match) || !nonEmptyString(match.id)) {
      const available = resources
        .filter(isJsonObject)
        .map((resource) => typeof resource.url === 'string' ? resource.url : undefined)
        .filter((value): value is string => value !== undefined);
      throw new ConfigurationError(`No Jira Cloud instance found for domain '${domain}'. Available: ${available.join(', ')}`);
    }
    credentials.cloud_id = match.id;
  }
}

async function jiraAccessToken(
  configuration: JsonObject,
  client: HttpClient,
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback,
  forceRefresh = false,
  signal?: AbortSignal,
): Promise<string> {
  const credentials = credentialsFrom(configuration);
  const cached = cachedJiraOAuthToken(configuration);
  if (!forceRefresh && cached !== undefined && cached.expiresAt - OAUTH_REFRESH_SKEW_MS > Date.now()) {
    return cached.accessToken;
  }

  const pending = jiraOAuthRefreshes.get(configuration);
  if (pending !== undefined) return (await pending).accessToken;

  const refresh = refreshJiraOAuthToken(configuration, credentials, client, onOAuthTokenUpdated, signal);
  jiraOAuthRefreshes.set(configuration, refresh);
  try {
    return (await refresh).accessToken;
  } finally {
    if (jiraOAuthRefreshes.get(configuration) === refresh) jiraOAuthRefreshes.delete(configuration);
  }
}

async function refreshJiraOAuthToken(
  configuration: JsonObject,
  credentials: JsonObject,
  client: HttpClient,
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback,
  signal?: AbortSignal,
): Promise<JiraOAuthToken> {
  const refreshToken = requiredString(credentials.refresh_token, 'refresh_token');
  const requestBody = new URLSearchParams({
    grant_type: 'refresh_token',
    client_id: requiredString(credentials.client_id, 'client_id'),
    client_secret: requiredString(credentials.client_secret, 'client_secret'),
    refresh_token: refreshToken,
  });
  const response = await client.send(JIRA_OAUTH_TOKEN_URL, {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: requestBody,
    ...(signal === undefined ? {} : { signal }),
  }, { retryable: false });
  const tokenResponse = asJsonObject(await response.json(), 'Jira OAuth token response');
  const accessToken = requiredString(tokenResponse.access_token, 'access_token');
  const updatedRefreshToken = nonEmptyString(tokenResponse.refresh_token)
    ? tokenResponse.refresh_token
    : refreshToken;
  const expiresIn = typeof tokenResponse.expires_in === 'number' && Number.isFinite(tokenResponse.expires_in)
    ? tokenResponse.expires_in
    : 3600;
  const expiresAt = Date.now() + Math.max(0, expiresIn) * 1000;
  credentials.access_token = accessToken;
  credentials.refresh_token = updatedRefreshToken;
  credentials.token_expiry_date = new Date(expiresAt).toISOString();
  const token: JiraOAuthToken = { accessToken, refreshToken: updatedRefreshToken, expiresAt };
  jiraOAuthTokens.set(configuration, token);
  await onOAuthTokenUpdated?.({ accessToken, refreshToken: updatedRefreshToken, expiresAt });
  return token;
}

function cachedJiraOAuthToken(configuration: JsonObject): JiraOAuthToken | undefined {
  const cached = jiraOAuthTokens.get(configuration);
  if (cached !== undefined) return cached;
  const credentials = credentialsFrom(configuration);
  if (!nonEmptyString(credentials.access_token) || !nonEmptyString(credentials.refresh_token)) return undefined;
  const expiryDate = credentials.token_expiry_date;
  const expiresAt = typeof expiryDate === 'string' ? Date.parse(expiryDate) : Number.NaN;
  if (!Number.isFinite(expiresAt)) return undefined;
  const token = {
    accessToken: credentials.access_token,
    refreshToken: credentials.refresh_token,
    expiresAt,
  };
  jiraOAuthTokens.set(configuration, token);
  return token;
}

function credentialsFrom(configuration: JsonObject): JsonObject {
  return asJsonObject(configuration.credentials, 'Jira credentials');
}

function asJsonObject(value: unknown, name: string): JsonObject {
  if (!isJsonObject(value)) throw new ConfigurationError(`${name} must be an object`);
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Jira ${name} is required`);
  }
  return value;
}

function nonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

function isPartitionValue(value: JsonValue | undefined): value is string | number | boolean {
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
}

function stringArray(value: unknown, name: string): string[] {
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === 'string')) {
    throw new ConfigurationError(`${name} must be an array of strings`);
  }
  return value;
}

function readPath(value: unknown, path: string[]): JsonValue | undefined {
  let current: unknown = value;
  for (const segment of path) {
    if (Array.isArray(current) && segment === '*') {
      return Object.hasOwn(current, 0) ? current[0] as JsonValue : undefined;
    }
    if (!isJsonObject(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current as JsonValue | undefined;
}

function jsonValue(value: unknown, name: string): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean'
    || Array.isArray(value) || isJsonObject(value)) return value as JsonValue;
  throw new ConfigurationError(`${name} is not a JSON value`);
}
