import { ConfigurationError, SyncError } from '../core/errors.js';
import { compareIsoDatetimes, shiftIsoDatetimeSeconds } from '../core/iso-datetime.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import type {
  AirbyteJsonSchema,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import {
  BearerTokenAuthenticator,
  HttpApiSource,
  HttpClient,
  HttpRequestError,
  HttpStream,
} from './http.js';
import type {
  HttpPartitionProviderContext,
  HttpRequestContext,
  HttpRequestParameterValue,
  HttpResponseErrorHandler,
  HttpStreamSlice,
} from './http.js';

const GITHUB_API_URL = 'https://api.github.com/';
const GITHUB_API_VERSION = '2022-11-28';
const DEFAULT_LOOKBACK_MINUTES = 5;
const GITHUB_RATE_LIMIT_ERROR_HANDLER: HttpResponseErrorHandler = {
  maxRetries: 8,
  maxTimeMs: 60 * 60 * 1_000,
  resolve: ({ response }) => {
    if (response === undefined) return { action: 'RETRY' };
    if (response.status >= 200 && response.status < 300) return { action: 'SUCCESS' };
    if (response.status === 429 || response.status === 403 && isGithubRateLimited(response)) {
      return { action: 'RATE_LIMITED', backoffMs: githubRateLimitWaitMs(response) };
    }
    if (response.status >= 500 && response.status < 600) return { action: 'RETRY' };
    return { action: 'FAIL' };
  },
};

const githubRecordProperties: JsonObject = {
  id: { type: ['integer', 'string'] },
  node_id: { type: 'string' },
  name: { type: 'string' },
  full_name: { type: 'string' },
  sha: { type: 'string' },
  html_url: { type: 'string' },
  url: { type: 'string' },
  created_at: { type: 'string' },
  updated_at: { type: 'string' },
  published_at: { type: 'string' },
  starred_at: { type: 'string' },
  commit: {
    type: 'object',
    properties: {
      committer: { type: 'object', properties: { date: { type: 'string' } }, additionalProperties: true },
    },
    additionalProperties: true,
  },
};

const githubSourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/github',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['access_token', 'start_date'],
    anyOf: [
      { required: ['repositories'] },
      { required: ['repository'], properties: { repository: { minLength: 1 } } },
    ],
    additionalProperties: false,
    properties: {
      access_token: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'GitHub personal access token with access to the selected repositories.',
      },
      repositories: {
        type: 'array',
        minItems: 1,
        uniqueItems: true,
        items: {
          type: 'string',
          minLength: 1,
          pattern: '^(\\*|[^/]+/(\\*|[^/]+))$',
        },
        description: 'Repositories as owner/repository, owner/* for an account or organization, or * for accessible repositories.',
      },
      repository: {
        type: 'string',
        description: 'Space-separated repository patterns from earlier configurations.',
      },
      start_date: {
        type: 'string',
        minLength: 1,
        description: 'Initial lower bound for incremental streams in ISO 8601 format.',
      },
      api_url: {
        type: 'string',
        format: 'uri',
        default: GITHUB_API_URL,
        description: 'GitHub REST API base URL. Use the REST base URL for GitHub Enterprise Server.',
      },
      allow_insecure_http: {
        type: 'boolean',
        default: false,
        description: 'Allow API requests to use HTTP for trusted private or local endpoints.',
      },
      lookback_window_minutes: {
        type: 'integer',
        minimum: 0,
        default: DEFAULT_LOOKBACK_MINUTES,
        description: 'Minutes to re-read before the saved cursor for incremental streams.',
      },
    },
  },
};

export interface GithubSourceOptions {
  fetcher?: typeof fetch;
}

interface GithubRepositoryPattern {
  kind: 'all' | 'owner' | 'repository';
  owner?: string;
  repository?: string;
}

interface GithubStreamDefinition {
  name: string;
  path: (context: HttpRequestContext) => string;
  primaryKey: string;
  cursorField?: string[];
  sinceParameter?: string;
  queryParameters?: Record<string, HttpRequestParameterValue>;
  collection?: boolean;
  responsePath?: string[];
  objectResponse?: boolean;
  parseRecords?(body: unknown, context: HttpRequestContext): JsonObject[];
  schema?: AirbyteJsonSchema;
}

class GithubRepositoryResolver {
  private readonly resolved = new WeakMap<JsonObject, Promise<JsonObject[]>>();

  resolve(context: HttpPartitionProviderContext): Promise<JsonObject[]> {
    let repositories = this.resolved.get(context.config);
    if (repositories === undefined) {
      repositories = this.load(context);
      this.resolved.set(context.config, repositories);
    }
    return repositories;
  }

  private async load(context: HttpPartitionProviderContext): Promise<JsonObject[]> {
    const patterns = readRepositoryPatterns(context.config);
    const repositories = new Map<string, JsonObject>();
    for (const pattern of patterns) {
      const names = pattern.kind === 'repository'
        ? [`${pattern.owner}/${pattern.repository}`]
        : pattern.kind === 'owner'
          ? await this.listOwnerRepositories(context, pattern.owner!)
          : await this.listAuthenticatedRepositories(context);
      for (const fullName of names) {
        const partition = repositoryPartition(fullName);
        repositories.set(fullName.toLowerCase(), partition);
      }
    }
    return [...repositories.values()].sort((left, right) => (
      String(left.full_name).localeCompare(String(right.full_name))
    ));
  }

  private async listOwnerRepositories(
    context: HttpPartitionProviderContext,
    owner: string,
  ): Promise<string[]> {
    const encodedOwner = encodeURIComponent(owner);
    try {
      return await this.listRepositoryCollection(context, `orgs/${encodedOwner}/repos?type=all`);
    } catch (error) {
      if (!(error instanceof HttpRequestError) || error.statusCode !== 404) throw error;
      return this.listRepositoryCollection(context, `users/${encodedOwner}/repos?type=owner`);
    }
  }

  private listAuthenticatedRepositories(context: HttpPartitionProviderContext): Promise<string[]> {
    return this.listRepositoryCollection(
      context,
      'user/repos?affiliation=owner,collaborator,organization&visibility=all',
    );
  }

  private async listRepositoryCollection(
    context: HttpPartitionProviderContext,
    path: string,
  ): Promise<string[]> {
    const base = githubApiBase(context.config);
    let url = new URL(path, base);
    url.searchParams.set('per_page', '100');
    const seenPageUrls = new Set<string>([url.toString()]);
    const names = new Set<string>();
    let page = 0;
    while (true) {
      const response = await sendGithubRequest(context, url);
      const body: unknown = await response.json();
      if (!Array.isArray(body)) {
        throw new ConfigurationError('GitHub repository listing must return an array');
      }
      for (const item of body) {
        if (!isJsonObject(item) || typeof item.full_name !== 'string') {
          throw new ConfigurationError('GitHub repository listing returned an item without full_name');
        }
        names.add(item.full_name);
      }
      const next = githubNextPage(response.headers.get('link'));
      if (next === undefined) return [...names];
      const nextUrl = validatedGithubNextUrl(next, base);
      const serializedNextUrl = nextUrl.toString();
      if (seenPageUrls.has(serializedNextUrl)) {
        throw new SyncError('GitHub repository listing returned a repeated pagination URL', undefined, 'transient_error');
      }
      seenPageUrls.add(serializedNextUrl);
      url = nextUrl;
      page += 1;
      if (page > 10_000) throw new ConfigurationError('GitHub repository listing exceeded the 10,000 page limit');
    }
  }
}

export class GithubSource extends HttpApiSource {
  constructor(options: GithubSourceOptions = {}) {
    const client = new HttpClient({
      ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
      maxRetries: GITHUB_RATE_LIMIT_ERROR_HANDLER.maxRetries,
      retryBaseDelayMs: 1_000,
      retryMaxDelayMs: 60 * 60 * 1_000,
    });
    const repositories = new GithubRepositoryResolver();
    super({
      specification: githubSourceSpecification,
      authenticator: new BearerTokenAuthenticator('access_token'),
      client,
      streams: () => createGithubStreams(repositories),
    });
  }
}

function createGithubStreams(repositories: GithubRepositoryResolver): HttpStream[] {
  const partitionProvider = async function* (
    context: HttpPartitionProviderContext,
  ): AsyncGenerator<HttpStreamSlice> {
    for (const partition of await repositories.resolve(context)) yield { partition };
  };
  const repositoryPath = (context: HttpRequestContext): string => {
    const partition = context.streamPartition;
    if (!isJsonObject(partition)
      || typeof partition.owner !== 'string'
      || typeof partition.repository !== 'string') {
      throw new ConfigurationError('GitHub stream is missing its repository partition');
    }
    return `repos/${encodeURIComponent(partition.owner)}/${encodeURIComponent(partition.repository)}`;
  };
  const definitions: GithubStreamDefinition[] = [
    {
      name: 'repositories',
      path: repositoryPath,
      primaryKey: 'id',
      objectResponse: true,
    },
    {
      name: 'issues',
      path: (context) => `${repositoryPath(context)}/issues`,
      primaryKey: 'id',
      cursorField: ['updated_at'],
      sinceParameter: 'since',
      queryParameters: { state: 'all', sort: 'updated', direction: 'asc' },
      collection: true,
      parseRecords: (body) => githubArray(body).filter((record) => !Object.hasOwn(record, 'pull_request')),
    },
    {
      name: 'comments',
      path: (context) => `${repositoryPath(context)}/issues/comments`,
      primaryKey: 'id',
      cursorField: ['updated_at'],
      sinceParameter: 'since',
      queryParameters: { sort: 'updated', direction: 'asc' },
      collection: true,
    },
    {
      name: 'pull_requests',
      path: (context) => `${repositoryPath(context)}/pulls`,
      primaryKey: 'id',
      cursorField: ['updated_at'],
      queryParameters: { state: 'all', sort: 'updated', direction: 'desc' },
      collection: true,
      parseRecords: (body, context) => filterDescendingCursorRecords(
        githubArray(body), context, ['updated_at'],
      ),
    },
    {
      name: 'review_comments',
      path: (context) => `${repositoryPath(context)}/pulls/comments`,
      primaryKey: 'id',
      cursorField: ['updated_at'],
      sinceParameter: 'since',
      queryParameters: { sort: 'updated', direction: 'asc' },
      collection: true,
    },
    {
      name: 'commits',
      path: (context) => `${repositoryPath(context)}/commits`,
      primaryKey: 'sha',
      cursorField: ['commit', 'committer', 'date'],
      sinceParameter: 'since',
      collection: true,
      schema: githubSchema({
        commit: {
          type: 'object',
          properties: {
            committer: {
              type: 'object',
              properties: { date: { type: 'string', format: 'date-time' } },
              additionalProperties: true,
            },
          },
          additionalProperties: true,
        },
      }),
    },
    {
      name: 'assignees',
      path: (context) => `${repositoryPath(context)}/assignees`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'branches',
      path: (context) => `${repositoryPath(context)}/branches`,
      primaryKey: 'name',
      collection: true,
    },
    {
      name: 'collaborators',
      path: (context) => `${repositoryPath(context)}/collaborators`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'issue_labels',
      path: (context) => `${repositoryPath(context)}/labels`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'issue_milestones',
      path: (context) => `${repositoryPath(context)}/milestones`,
      primaryKey: 'id',
      queryParameters: { state: 'all' },
      collection: true,
    },
    {
      name: 'tags',
      path: (context) => `${repositoryPath(context)}/tags`,
      primaryKey: 'name',
      collection: true,
    },
    {
      name: 'releases',
      path: (context) => `${repositoryPath(context)}/releases`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'deployments',
      path: (context) => `${repositoryPath(context)}/deployments`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'events',
      path: (context) => `${repositoryPath(context)}/events`,
      primaryKey: 'id',
      collection: true,
    },
    {
      name: 'workflows',
      path: (context) => `${repositoryPath(context)}/actions/workflows`,
      primaryKey: 'id',
      collection: true,
      responsePath: ['workflows'],
    },
  ];
  return definitions.map((definition) => buildGithubStream(definition, partitionProvider));
}

function buildGithubStream(
  definition: GithubStreamDefinition,
  partitionProvider: (context: HttpPartitionProviderContext) => AsyncIterable<HttpStreamSlice>,
): HttpStream {
  return new HttpStream({
    name: definition.name,
    url: (context) => githubRequestUrl(context, definition.path(context)),
    jsonSchema: definition.schema ?? githubSchema(),
    primaryKey: [[definition.primaryKey]],
    ...(definition.cursorField === undefined ? {} : {
      cursorField: definition.cursorField,
      catalogCursorField: definition.cursorField,
      supportsIncremental: true,
    }),
    sourceDefinedCursor: definition.cursorField !== undefined,
    statePartitioned: true,
    requestPartitioned: true,
    partitionProvider,
    requestHeaders: () => ({
      accept: 'application/vnd.github+json',
      'x-github-api-version': GITHUB_API_VERSION,
    }),
    requestParams: (context) => {
      if (!definition.collection || context.nextPageToken?.url !== undefined) return {};
      const parameters: Record<string, HttpRequestParameterValue> = {
        per_page: 100,
        ...definition.queryParameters,
      };
      if (definition.sinceParameter !== undefined && context.syncMode === 'incremental') {
        parameters[definition.sinceParameter] = githubSinceParameter(
          context,
          definition.cursorField!,
        );
      }
      return parameters;
    },
    parseResponse: (body, _response, context) => {
      if (definition.parseRecords !== undefined) {
        const records = definition.parseRecords(body, context);
        return definition.sinceParameter === undefined ? records
          : filterGithubCursorRecords(records, context, definition.cursorField!);
      }
      if (definition.objectResponse) {
        if (!isJsonObject(body)) throw new ConfigurationError(`GitHub ${definition.name} response must be an object`);
        return [body];
      }
      const records = definition.responsePath === undefined
        ? body
        : readJsonPath(body, definition.responsePath);
      const items = githubArray(records);
      return definition.sinceParameter === undefined ? items
        : filterGithubCursorRecords(items, context, definition.cursorField!);
    },
    nextPageToken: (_body, response) => {
      const next = githubNextPage(response.headers.get('link'));
      return next === undefined ? undefined : { url: next };
    },
    errorHandler: GITHUB_RATE_LIMIT_ERROR_HANDLER,
  });
}

function githubSchema(properties: JsonObject = {}): AirbyteJsonSchema {
  return {
    type: 'object',
    properties: { ...githubRecordProperties, ...properties },
    additionalProperties: true,
  };
}

function githubRequestUrl(context: HttpRequestContext, path: string): URL {
  const base = githubApiBase(context.config);
  const pageUrl = context.nextPageToken?.url;
  if (typeof pageUrl === 'string') return validatedGithubNextUrl(pageUrl, base);
  return new URL(path, base);
}

function githubApiBase(config: JsonObject): URL {
  const configured = config.api_url;
  const value = typeof configured === 'string' && configured.trim().length > 0
    ? configured.trim()
    : GITHUB_API_URL;
  let base: URL;
  try {
    base = new URL(value);
  } catch {
    throw new ConfigurationError('GitHub api_url must be an absolute URL');
  }
  assertSecureApiUrl(base, config, 'GitHub api_url');
  if ((base.protocol !== 'https:' && base.protocol !== 'http:')
    || base.username.length > 0 || base.password.length > 0 || base.search.length > 0 || base.hash.length > 0) {
    throw new ConfigurationError('GitHub api_url must be an HTTP or HTTPS API base URL without credentials, query, or fragment');
  }
  if (!base.pathname.endsWith('/')) base.pathname += '/';
  return base;
}

function validatedGithubNextUrl(value: string, base: URL): URL {
  let url: URL;
  try {
    url = new URL(value, base);
  } catch {
    throw new ConfigurationError('GitHub returned an invalid pagination URL');
  }
  if (url.origin !== base.origin || !url.pathname.startsWith(base.pathname)) {
    throw new ConfigurationError('GitHub pagination URL must remain within the configured API base URL');
  }
  return url;
}

function githubNextPage(linkHeader: string | null): string | undefined {
  if (linkHeader === null) return undefined;
  for (const link of linkHeader.split(/,(?=\s*<)/u)) {
    const match = /^\s*<([^>]+)>\s*;(.*)$/u.exec(link);
    if (match?.[2] !== undefined && /(?:^|;)\s*rel="?next"?(?:;|$)/iu.test(match[2])) {
      return match[1];
    }
  }
  return undefined;
}

function readRepositoryPatterns(config: JsonObject): GithubRepositoryPattern[] {
  const repositories = config.repositories === undefined && typeof config.repository === 'string'
    ? [...new Set(config.repository.split(' ').filter((value) => value.length > 0))].sort()
    : config.repositories;
  if (!Array.isArray(repositories) || repositories.length === 0) {
    throw new ConfigurationError('GitHub repositories must contain at least one repository or repository pattern');
  }
  return repositories.map((value) => {
    if (typeof value !== 'string' || value.trim() !== value || value.length === 0) {
      throw new ConfigurationError('Each GitHub repository must be a non-empty owner/repository pattern');
    }
    if (value === '*') return { kind: 'all' };
    const parts = value.split('/');
    if (parts.length !== 2 || parts[0]!.length === 0 || parts[1]!.length === 0) {
      throw new ConfigurationError(`GitHub repository pattern ${value} must use owner/repository format`);
    }
    if (parts[1] === '*') return { kind: 'owner', owner: parts[0]! };
    if (parts[1]!.includes('*') || parts[0]!.includes('*')) {
      throw new ConfigurationError(`GitHub repository pattern ${value} supports * only as the complete repository name`);
    }
    return { kind: 'repository', owner: parts[0]!, repository: parts[1]! };
  });
}

function repositoryPartition(fullName: string): JsonObject {
  const parts = fullName.split('/');
  if (parts.length !== 2 || parts.some((part) => part.length === 0)) {
    throw new ConfigurationError(`GitHub returned an invalid repository name: ${fullName}`);
  }
  return { owner: parts[0]!, repository: parts[1]!, full_name: fullName };
}

async function sendGithubRequest(
  context: HttpPartitionProviderContext,
  url: URL,
): Promise<Response> {
  if (context.authenticator === undefined) throw new ConfigurationError('GitHub access token authentication is unavailable');
  const headers = new Headers({
    accept: 'application/vnd.github+json',
    'x-github-api-version': GITHUB_API_VERSION,
  });
  await context.authenticator.apply(headers, context.config);
  return context.client.send(url, {
    method: 'GET',
    headers,
    ...(context.signal === undefined ? {} : { signal: context.signal }),
  }, {
    errorHandler: GITHUB_RATE_LIMIT_ERROR_HANDLER,
    ...(context.requestConcurrencyLimiter === undefined
      ? {}
      : { concurrencyLimiter: context.requestConcurrencyLimiter }),
    context: { config: context.config, streamState: {}, pageNumber: 0 },
  });
}

function githubArray(value: unknown): JsonObject[] {
  if (!Array.isArray(value)) throw new ConfigurationError('GitHub collection response must be an array');
  return value.map((item) => {
    if (!isJsonObject(item)) throw new ConfigurationError('GitHub collection response contains a non-object record');
    return item;
  });
}

function readJsonPath(value: unknown, path: string[]): unknown {
  let current = value;
  for (const part of path) {
    if (!isJsonObject(current) || !Object.hasOwn(current, part)) return undefined;
    current = current[part];
  }
  return current;
}

function githubCursorLowerBound(context: HttpRequestContext, cursorField: string[]): string {
  const saved = readJsonPath(context.streamState, cursorField);
  const value = typeof saved === 'string' ? saved : context.config.start_date;
  if (typeof value !== 'string' || compareIsoDatetimes(value, value) === undefined) {
    throw new ConfigurationError('GitHub start_date and saved cursors must be valid ISO 8601 dates');
  }
  const minutes = context.config.lookback_window_minutes;
  const lookbackMinutes = minutes === undefined ? DEFAULT_LOOKBACK_MINUTES : minutes;
  if (typeof lookbackMinutes !== 'number' || !Number.isSafeInteger(lookbackMinutes) || lookbackMinutes < 0) {
    throw new ConfigurationError('GitHub lookback_window_minutes must be a non-negative integer');
  }
  const lowerBound = shiftIsoDatetimeSeconds(value, -lookbackMinutes * 60);
  if (lowerBound === undefined) throw new ConfigurationError('GitHub lookback window is too large');
  return lowerBound;
}

function githubSinceParameter(context: HttpRequestContext, cursorField: string[]): string {
  const lowerBound = githubCursorLowerBound(context, cursorField);
  // GitHub documents whole seconds and describes since as exclusive. Re-read the boundary locally.
  const requestBound = lowerBound.endsWith('.000Z') ? shiftIsoDatetimeSeconds(lowerBound, -1) : lowerBound;
  if (requestBound === undefined) throw new ConfigurationError('GitHub since timestamp is out of range');
  return `${requestBound.slice(0, 19)}Z`;
}

function filterGithubCursorRecords(
  records: JsonObject[],
  context: HttpRequestContext,
  cursorField: string[],
): JsonObject[] {
  if (context.syncMode !== 'incremental') return records;
  const lowerBound = githubCursorLowerBound(context, cursorField);
  return records.filter((record) => {
    const cursor = readJsonPath(record, cursorField);
    const comparison = typeof cursor === 'string' ? compareIsoDatetimes(cursor, lowerBound) : undefined;
    return comparison === undefined || comparison >= 0;
  });
}

function filterDescendingCursorRecords(
  records: JsonObject[],
  context: HttpRequestContext,
  cursorField: string[],
): JsonObject[] {
  if (context.syncMode !== 'incremental') return records;
  const lowerBound = githubCursorLowerBound(context, cursorField);
  const included: JsonObject[] = [];
  for (const record of records) {
    const cursor = readJsonPath(record, cursorField);
    const comparison = typeof cursor === 'string' ? compareIsoDatetimes(cursor, lowerBound) : undefined;
    if (comparison === undefined) {
      included.push(record);
      continue;
    }
    if (comparison < 0) {
      context.stopPagination = true;
      continue;
    }
    included.push(record);
  }
  return included;
}

function isGithubRateLimited(response: Response): boolean {
  return response.headers.get('x-ratelimit-remaining') === '0'
    || response.headers.has('retry-after');
}

function githubRateLimitWaitMs(response: Response): number {
  const retryAfter = response.headers.get('retry-after');
  if (retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(1_000, seconds * 1_000);
    const date = Date.parse(retryAfter);
    if (Number.isFinite(date)) return Math.max(1_000, date - Date.now());
  }
  const reset = Number(response.headers.get('x-ratelimit-reset'));
  if (Number.isFinite(reset) && reset > 0) return Math.max(1_000, reset * 1_000 - Date.now() + 1_000);
  return 60_000;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
