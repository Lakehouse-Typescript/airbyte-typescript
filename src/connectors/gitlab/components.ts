import { ConfigurationError } from '../../core/errors.js';
import type { JsonObject, JsonValue } from '../../protocol/types.js';
import { assertSecureApiUrl } from '../secure-api-url.js';
import type {
  DeclarativeCustomPartitionRouter,
  DeclarativeCustomPartitionRouterStreamContext,
  DeclarativeCustomRecordComponentInitContext,
  DeclarativeCustomValidationStrategy,
} from '../declarative.js';
import type { HttpStreamSlice } from '../http.js';
export { PipelinesSourcePartitionStateMigration } from '../declarative-upstream-migrations.js';

export class ValidateApiUrl implements DeclarativeCustomValidationStrategy {
  constructor(private readonly context: DeclarativeCustomRecordComponentInitContext) {}

  validate(value: unknown): void {
    const url = parseGitlabUrl(value, 'API URL');
    assertSecureApiUrl(url, this.context.configuration, 'GitLab API URL');
    if (url.pathname !== '/' || url.search.length > 0 || url.hash.length > 0) {
      throw new ConfigurationError('GitLab API URL must contain a host only, without a path, query, or fragment');
    }
  }
}

export class ValidateOAuthApiUrl implements DeclarativeCustomValidationStrategy {
  constructor(private readonly context: DeclarativeCustomRecordComponentInitContext) {}

  validate(value: unknown): void {
    const url = parseGitlabUrl(value, 'OAuth API URL');
    assertSecureApiUrl(url, this.context.configuration, 'GitLab OAuth API URL');
    if (url.hostname.toLowerCase() !== 'gitlab.com' || url.pathname !== '/' || url.search.length > 0 || url.hash.length > 0) {
      throw new ConfigurationError('GitLab OAuth is available for gitlab.com only');
    }
  }
}

export class GroupStreamsPartitionRouter implements DeclarativeCustomPartitionRouter {
  async *streamSlices(context: DeclarativeCustomPartitionRouterStreamContext): AsyncGenerator<HttpStreamSlice> {
    const parents = context.parentStreamConfigs ?? [];
    const readParent = context.readParentStreamRecords;
    if (parents.length === 0 || readParent === undefined) {
      throw new ConfigurationError('GitLab group streams require the group discovery streams');
    }

    const groupPaths = context.configuration.groups_list;
    const parentIndex = Array.isArray(groupPaths) && groupPaths.length > 0 ? 1 : 0;
    const parent = parents[parentIndex];
    if (parent === undefined) throw new ConfigurationError('GitLab group discovery stream is unavailable');
    const seen = new Set<string>();
    for await (const parentRecord of readParent(parentIndex)) {
      const id = readPath(parentRecord.record, parent.parentKey);
      if (!isPartitionValue(id)) continue;
      const key = `${typeof id}:${String(id)}`;
      if (seen.has(key)) continue;
      seen.add(key);
      yield { partition: { [parent.partitionField]: id } };
    }
  }
}

export class ConfiguredProjectPathPartitionRouter implements DeclarativeCustomPartitionRouter {
  async *streamSlices(context: DeclarativeCustomPartitionRouterStreamContext): AsyncGenerator<HttpStreamSlice> {
    for (const path of configuredProjectPaths(context.configuration)) {
      yield { partition: { path: encodeURIComponent(path) } };
    }
  }
}

export class ProjectStreamsPartitionRouter implements DeclarativeCustomPartitionRouter {
  async *streamSlices(context: DeclarativeCustomPartitionRouterStreamContext): AsyncGenerator<HttpStreamSlice> {
    const parents = context.parentStreamConfigs ?? [];
    const readParent = context.readParentStreamRecords;
    if (parents.length < 2 || readParent === undefined) {
      throw new ConfigurationError('GitLab project streams require group and configured project discovery streams');
    }

    const requestedPaths = configuredProjectPaths(context.configuration);
    const requested = new Set(requestedPaths.map(normalizeProjectPath));
    const missing = new Set(requested);
    const projectIds = new Map<string, { field: string; value: JsonValue }>();
    for await (const parentRecord of readParent(0)) {
      const project = parentRecord.record;
      const path = typeof project.path_with_namespace === 'string'
        ? normalizeProjectPath(project.path_with_namespace)
        : undefined;
      if (requested.size > 0 && (path === undefined || !requested.has(path))) continue;
      addProjectId(projectIds, project, parents[0]!.partitionField);
      if (path !== undefined && isPartitionValue(project.id)) missing.delete(path);
    }

    if (missing.size > 0) {
      for await (const parentRecord of readParent(1)) {
        addProjectId(projectIds, parentRecord.record, parents[1]!.partitionField);
      }
    }

    for (const project of projectIds.values()) {
      yield { partition: { [project.field]: project.value } };
    }
  }
}

function parseGitlabUrl(value: unknown, label: string): URL {
  if (typeof value !== 'string' || value.trim().length === 0 || /\s/u.test(value)) {
    throw new ConfigurationError(`GitLab ${label} must be a non-empty host or URL`);
  }
  let url: URL;
  try {
    url = new URL(/^[a-z][a-z0-9+.-]*:\/\//iu.test(value) ? value : `https://${value}`);
  } catch (error) {
    throw new ConfigurationError(`GitLab ${label} must be a valid host or URL`, { cause: error });
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new ConfigurationError(`GitLab ${label} must use http or https`);
  }
  if (url.hostname.length === 0 || url.username.length > 0 || url.password.length > 0) {
    throw new ConfigurationError(`GitLab ${label} must contain a valid host`);
  }
  return url;
}

function configuredProjectPaths(configuration: JsonObject): string[] {
  const value = configuration.projects_list ?? configuration.projects;
  if (Array.isArray(value)) {
    return value.filter((path): path is string => typeof path === 'string' && path.trim().length > 0)
      .map((path) => path.trim());
  }
  if (typeof value === 'string') return value.split(/\s+/u).filter((path) => path.length > 0);
  return [];
}

function normalizeProjectPath(path: string): string {
  return path.trim().replace(/^\/+|\/+$/gu, '').toLowerCase();
}

function readPath(record: JsonObject, path: string[]): unknown {
  let current: unknown = record;
  for (const segment of path) {
    if (!isJsonObject(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function isPartitionValue(value: unknown): value is string | number {
  return typeof value === 'string' && value.length > 0
    || typeof value === 'number' && Number.isFinite(value);
}

function addProjectId(
  projectIds: Map<string, { field: string; value: JsonValue }>,
  record: JsonObject,
  partitionField: string,
): void {
  const id = record.id;
  if (!isPartitionValue(id)) return;
  const key = `${typeof id}:${String(id)}`;
  if (!projectIds.has(key)) projectIds.set(key, { field: partitionField, value: id });
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
