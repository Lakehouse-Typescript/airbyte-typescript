import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { ControlPlaneError, ControlPlaneService } from './service.js';
import { ProtocolCompatibilityError } from '../core/errors.js';
import { JsonNumberPrecisionError, parseJsonWithNumberFidelity } from '../core/json.js';
import { SyncJobRunner } from './job-runner.js';
import type { ConnectorDefinitionRole, JobListFilter, JobStatus, Page } from './types.js';
import type { AirbyteCatalogRole } from '../connectors/registry.js';
import {
  createApiAccessToken,
  getApiAccessTokenSubject,
  isApiAccessTokenValid,
} from './api-auth.js';
import type { ApiAuthenticationOptions } from './api-auth.js';

const maxBodyBytes = 10 * 1024 * 1024;
const maxTokenRequestBodyBytes = 64 * 1024;
const jobStatuses = new Set(['pending', 'running', 'succeeded', 'failed', 'incomplete', 'cancelled']);
const jobTypes = new Set(['sync', 'reset', 'clear', 'refresh']);

export interface ControlPlaneHttpOptions {
  service: ControlPlaneService;
  jobRunner: SyncJobRunner;
  basePath?: string;
  apiAuthentication?: ApiAuthenticationOptions;
  authenticationRequired?: boolean;
  authenticationDisabled?: boolean;
  allowApplicationBootstrap?: boolean;
  publicUrl?: string;
}

export function createControlPlaneHttpServer(options: ControlPlaneHttpOptions): Server {
  const basePath = normalizeBasePath(options.basePath ?? '/api/public/v1');
  return createServer((request, response) => {
    void handleRequest(request, response, options, basePath).catch((error: unknown) => {
      const statusCode = error instanceof ControlPlaneError
        ? error.statusCode
        : error instanceof ProtocolCompatibilityError ? 400 : 500;
      const internalMessage = error instanceof Error ? error.message : String(error);
      const exposeMessage = error instanceof ControlPlaneError
        ? error.exposeMessageToClient
        : error instanceof ProtocolCompatibilityError;
      if (statusCode >= 500 && !exposeMessage) {
        const detail = internalMessage.slice(0, 2_048).replace(/[\r\n]+/gu, ' ');
        process.stderr.write(`Control plane request failed (${statusCode}): ${detail}\n`);
      }
      const message = statusCode >= 500 && !exposeMessage
        ? 'The control plane could not complete this request'
        : internalMessage;
      if (statusCode === 401) response.setHeader('www-authenticate', 'Bearer');
      sendProblemJson(response, statusCode, {
        title: problemTitle(statusCode),
        detail: message,
        type: statusCode === 401
          ? 'https://reference.airbyte.com/reference/errors#invalid-api-key'
          : 'about:blank',
        status: String(statusCode),
        message,
      });
    });
  });
}

async function handleRequest(
  request: IncomingMessage,
  response: ServerResponse,
  options: ControlPlaneHttpOptions,
  basePath: string,
): Promise<void> {
  const url = new URL(request.url ?? '/', 'http://127.0.0.1');
  const paginationBase = options.publicUrl === undefined ? undefined : new URL(options.publicUrl);
  const method = request.method ?? 'GET';
  if (method === 'GET' && (url.pathname === '/health' || url.pathname === basePath + '/health')) {
    sendJson(response, 200, { status: 'ok' });
    return;
  }
  if (method === 'GET' && await serveUiAsset(url.pathname, response)) return;
  if (url.pathname !== basePath && !url.pathname.startsWith(basePath + '/')) {
    throw new ControlPlaneError(404, 'Route was not found');
  }
  const segments = url.pathname.slice(basePath.length).split('/').filter(Boolean).map(decodeSegment);

  if (segments.length === 2
    && segments[0] === 'applications'
    && segments[1] === 'token'
    && method === 'POST') {
    const apiAuthentication = options.apiAuthentication;
    const value = await readTokenRequestBody(request);
    if (!isObject(value)) throw new ControlPlaneError(400, 'Token request must be a JSON object');
    const clientId = typeof value.client_id === 'string' ? value.client_id : undefined;
    const clientSecret = typeof value.client_secret === 'string' ? value.client_secret : undefined;
    const grantType = value['grant-type'] ?? value.grant_type;
    if (clientId === undefined || clientSecret === undefined || typeof grantType !== 'string') {
      throw new ControlPlaneError(400, 'Token request requires client_id, client_secret, and grant-type');
    }
    if (grantType !== 'client_credentials') {
      throw new ControlPlaneError(400, 'grant-type must be client_credentials');
    }
    const storedAuthentication = await options.service.getApplicationAuthentication(clientId);
    const fallbackAuthentication = !await options.service.hasApplications()
      && apiAuthentication?.clientId === clientId
      ? apiAuthentication
      : undefined;
    const token = storedAuthentication
      ? createApiAccessToken(storedAuthentication, clientId, clientSecret, grantType)
      : fallbackAuthentication
        ? createApiAccessToken(fallbackAuthentication, clientId, clientSecret, grantType)
        : undefined;
    if (!token) throw new ControlPlaneError(401, 'Client credentials are invalid');
    sendJson(response, 200, token);
    return;
  }

  if (method === 'GET' && segments.length === 2
    && segments[0] === 'oauth' && segments[1] === 'callback') {
    const redirectUrl = await options.service.completeOAuthCallback(url.searchParams);
    response.writeHead(303, { location: redirectUrl, 'cache-control': 'no-store' }).end();
    return;
  }

  const hasApplications = await options.service.hasApplications();
  const canBootstrapApplication = segments.length === 1
    && segments[0] === 'applications'
    && (method === 'GET' || method === 'POST')
    && !hasApplications
    && options.allowApplicationBootstrap === true;
  const authenticationRequired = options.authenticationDisabled !== true
    && options.authenticationRequired !== false;
  if (authenticationRequired && !canBootstrapApplication) {
    const authorization = request.headers.authorization;
    const match = typeof authorization === 'string'
      ? /^Bearer\s+([^\s]+)$/iu.exec(authorization)
      : null;
    const token = match?.[1] ?? '';
    const tokenSubject = getApiAccessTokenSubject(token);
    const storedAuthentication = tokenSubject
      ? await options.service.getApplicationAuthentication(tokenSubject)
      : undefined;
    const fallbackAuthentication = !hasApplications
      && tokenSubject
      && options.apiAuthentication?.clientId === tokenSubject
      ? options.apiAuthentication
      : undefined;
    const valid = Boolean(token && (
      (storedAuthentication && isApiAccessTokenValid(token, storedAuthentication))
      || (fallbackAuthentication && isApiAccessTokenValid(token, fallbackAuthentication))
    ));
    if (!valid) {
      throw new ControlPlaneError(401, 'A valid bearer access token is required');
    }
  }

  if (segments.length === 1 && segments[0] === 'metrics' && method === 'GET') {
    sendPrometheusMetrics(response, await options.jobRunner.prometheusMetrics());
    return;
  }

  if (segments.length === 1 && segments[0] === 'applications') {
    if (method === 'GET') {
      sendJson(response, 200, { data: await options.service.listApplications() });
      return;
    }
    if (method === 'POST') {
      sendJson(response, 200, await options.service.createApplication(await readJsonBody(request)));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'applications') {
    const applicationId = segments[1] ?? '';
    if (method === 'GET') {
      sendJson(response, 200, await options.service.getApplication(applicationId));
      return;
    }
    if (method === 'DELETE') {
      if (hasApplications && authenticationRequired
        && options.allowApplicationBootstrap !== true
        && options.apiAuthentication === undefined
        && await options.service.hasApplications()) {
        throw new ControlPlaneError(409, 'Configure a bootstrap application before deleting the only application');
      }
      sendJson(response, 200, await options.service.deleteApplication(applicationId));
      return;
    }
  }

  if (segments.length === 3
    && segments[0] === 'workspaces'
    && segments[2] === 'oauthCredentials'
    && method === 'PUT') {
    await options.service.setWorkspaceOAuthCredentials(segments[1] ?? '', await readJsonBody(request));
    sendJson(response, 200, { status: 'ok' });
    return;
  }

  if (segments.length === 1 && segments[0] === 'tags') {
    if (method === 'GET') {
      sendJson(response, 200, { data: await options.service.listTags(workspaceIds(url)) });
      return;
    }
    if (method === 'POST') {
      sendJson(response, 200, await options.service.createTag(await readJsonBody(request)));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'tags') {
    const tagId = segments[1] ?? '';
    if (method === 'GET') {
      sendJson(response, 200, await options.service.getTag(tagId));
      return;
    }
    if (method === 'PATCH') {
      sendJson(response, 200, await options.service.updateTag(tagId, await readJsonBody(request)));
      return;
    }
    if (method === 'DELETE') {
      await options.service.deleteTag(tagId);
      response.writeHead(204).end();
      return;
    }
  }

  if (segments.length === 1 && segments[0] === 'workspaces' && method === 'GET') {
    const includeDeleted = parseBoolean(url.searchParams.get('includeDeleted'), 'includeDeleted');
    const page = await options.service.listWorkspaces(
      workspaceIds(url),
      ...pageParameters(url),
      includeDeleted,
    );
    sendJson(response, 200, pageResponse(page, url, paginationBase));
    return;
  }
  if (segments.length === 1 && segments[0] === 'workspaces' && method === 'POST') {
    sendJson(response, 200, await options.service.createWorkspace(await readJsonBody(request)));
    return;
  }
  if (segments.length === 2 && segments[0] === 'workspaces' && method === 'GET') {
    sendJson(response, 200, await options.service.getWorkspace(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'workspaces' && method === 'PATCH') {
    sendJson(
      response,
      200,
      await options.service.patchWorkspace(segments[1] ?? '', await readJsonBody(request)),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'workspaces' && method === 'DELETE') {
    await options.service.deleteWorkspace(segments[1] ?? '');
    response.writeHead(204).end();
    return;
  }
  if (segments.length === 1 && segments[0] === 'connector_catalog' && method === 'GET') {
    const page = await options.service.listConnectorCatalog(
      catalogRole(url.searchParams.get('role')),
      url.searchParams.get('search') ?? undefined,
      ...pageParameters(url),
    );
    sendJson(response, 200, pageResponse(page, url, paginationBase));
    return;
  }
  if (segments.length === 2 && segments[0] === 'connector_catalog' && method === 'GET') {
    sendJson(response, 200, await options.service.getConnectorCatalogEntry(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'source_specifications' && method === 'GET') {
    sendJson(response, 200, await options.service.getSourceConnectorSpecification(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'destination_specifications' && method === 'GET') {
    sendJson(response, 200, await options.service.getDestinationConnectorSpecification(segments[1] ?? ''));
    return;
  }
  if (
    (segments.length === 4 || segments.length === 5)
    && segments[0] === 'workspaces'
    && segments[2] === 'definitions'
    && segments[3] === 'declarative_sources'
  ) {
    const workspaceId = segments[1] ?? '';
    if (segments.length === 4) {
      if (method === 'GET') {
        const page = await options.service.listDeclarativeSourceDefinitions(
          workspaceId,
          ...pageParameters(url),
        );
        sendJson(response, 200, pageResponse(page, url, paginationBase));
        return;
      }
      if (method === 'POST') {
        sendJson(
          response,
          200,
          await options.service.createDeclarativeSourceDefinition(workspaceId, await readJsonBody(request)),
        );
        return;
      }
    }
    if (segments.length === 5) {
      const definitionId = segments[4] ?? '';
      if (method === 'POST' && definitionId === 'parse') {
        sendJson(
          response,
          200,
          await options.service.parseDeclarativeSourceYaml(workspaceId, await readJsonBody(request)),
        );
        return;
      }
      if (method === 'POST' && definitionId === 'format') {
        sendJson(
          response,
          200,
          await options.service.formatDeclarativeSourceYaml(workspaceId, await readJsonBody(request)),
        );
        return;
      }
      if (method === 'GET') {
        sendJson(response, 200, await options.service.getDeclarativeSourceDefinition(workspaceId, definitionId));
        return;
      }
      if (method === 'PUT') {
        sendJson(
          response,
          200,
          await options.service.updateDeclarativeSourceDefinition(
            workspaceId,
            definitionId,
            await readJsonBody(request),
          ),
        );
        return;
      }
      if (method === 'DELETE') {
        sendJson(response, 200, await options.service.deleteDeclarativeSourceDefinition(workspaceId, definitionId));
        return;
      }
    }
  }
  if (
    (segments.length === 4 || segments.length === 5)
    && segments[0] === 'workspaces'
    && segments[2] === 'definitions'
  ) {
    const workspaceId = segments[1] ?? '';
    const role = connectorDefinitionRole(segments[3]);
    if (!role) throw new ControlPlaneError(404, 'Route was not found');
    if (segments.length === 4) {
      if (method === 'GET') {
        const page = await options.service.listConnectorDefinitions(
          workspaceId,
          role,
          ...pageParameters(url),
        );
        sendJson(response, 200, pageResponse(page, url, paginationBase));
        return;
      }
      if (method === 'POST') {
        sendJson(response, 200, await options.service.createConnectorDefinition(
          workspaceId,
          role,
          await readJsonBody(request),
        ));
        return;
      }
    }
    if (segments.length === 5) {
      const definitionId = segments[4] ?? '';
      if (method === 'GET') {
        sendJson(response, 200, await options.service.getConnectorDefinition(workspaceId, role, definitionId));
        return;
      }
      if (method === 'PUT') {
        sendJson(response, 200, await options.service.updateConnectorDefinition(
          workspaceId,
          role,
          definitionId,
          await readJsonBody(request),
        ));
        return;
      }
      if (method === 'DELETE') {
        sendJson(response, 200, await options.service.deleteConnectorDefinition(workspaceId, role, definitionId));
        return;
      }
    }
  }
  if (segments.length === 1 && segments[0] === 'streams' && method === 'GET') {
    const sourceId = requiredQuery(url, 'sourceId');
    const destinationId = url.searchParams.get('destinationId') ?? undefined;
    const ignoreCache = parseBoolean(url.searchParams.get('ignoreCache'), 'ignoreCache');
    sendJson(
      response,
      200,
      await options.service.getStreamProperties(sourceId, destinationId, ignoreCache),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'sources' && segments[1] === 'check_connection' && method === 'POST') {
    const body = await readJsonBody(request);
    if (typeof body !== 'object' || body === null || Array.isArray(body)) {
      throw new ControlPlaneError(400, 'Check request must contain a sourceId');
    }
    const sourceId = (body as Record<string, unknown>).sourceId;
    if (typeof sourceId !== 'string' || sourceId.length === 0) {
      throw new ControlPlaneError(400, 'Check request must contain a sourceId');
    }
    sendJson(response, 200, await options.service.checkSource(sourceId));
    return;
  }
  if (segments.length === 2 && (segments[0] === 'sources' || segments[0] === 'destinations')
    && segments[1] === 'initiateOAuth' && method === 'POST') {
    const actorType = segments[0] === 'sources' ? 'source' : 'destination';
    if (!options.publicUrl) {
      throw new ControlPlaneError(
        503,
        'Configure AIRBYTE_PUBLIC_URL to enable ' + actorType + ' OAuth',
        undefined,
        true,
      );
    }
    const publicBase = new URL(options.publicUrl);
    const callbackPath = publicBase.pathname.replace(/\/+$/u, '') + basePath + '/oauth/callback';
    const redirectUrl = new URL(callbackPath, publicBase.origin).toString();
    sendJson(
      response,
      200,
      actorType === 'source'
        ? await options.service.initiateSourceOAuth(await readJsonBody(request), redirectUrl)
        : await options.service.initiateDestinationOAuth(await readJsonBody(request), redirectUrl),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'destinations' && segments[1] === 'check_connection' && method === 'POST') {
    const body = await readJsonBody(request);
    if (typeof body !== 'object' || body === null || Array.isArray(body)) {
      throw new ControlPlaneError(400, 'Check request must contain a destinationId');
    }
    const destinationId = (body as Record<string, unknown>).destinationId;
    if (typeof destinationId !== 'string' || destinationId.length === 0) {
      throw new ControlPlaneError(400, 'Check request must contain a destinationId');
    }
    sendJson(response, 200, await options.service.checkDestination(destinationId));
    return;
  }
  if (segments.length === 1 && segments[0] === 'sources') {
    if (method === 'GET') {
      const includeDeleted = parseBoolean(url.searchParams.get('includeDeleted'), 'includeDeleted');
      const page = await options.service.listSources(
        workspaceIds(url),
        ...pageParameters(url),
        includeDeleted,
      );
      sendJson(response, 200, pageResponse(page, url, paginationBase));
      return;
    }
    if (method === 'POST') {
      sendJson(response, 200, await options.service.createSource(await readJsonBody(request)));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'sources' && method === 'GET') {
    sendJson(response, 200, await options.service.getSourceForApi(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'sources' && method === 'PATCH') {
    sendJson(response, 200, await options.service.patchSource(segments[1] ?? '', await readJsonBody(request)));
    return;
  }
  if (segments.length === 2 && segments[0] === 'sources' && method === 'PUT') {
    sendJson(response, 200, await options.service.replaceSource(segments[1] ?? '', await readJsonBody(request)));
    return;
  }
  if (segments.length === 2 && segments[0] === 'sources' && method === 'DELETE') {
    await options.service.deleteSource(segments[1] ?? '');
    response.writeHead(204).end();
    return;
  }
  if (segments.length === 3 && segments[0] === 'sources' && segments[2] === 'spec' && method === 'GET') {
    sendJson(response, 200, await options.service.getSourceSpecification(segments[1] ?? ''));
    return;
  }
  if (segments.length === 3 && segments[0] === 'sources' && segments[2] === 'check' && method === 'POST') {
    sendJson(response, 200, await options.service.checkSource(segments[1] ?? ''));
    return;
  }
  if (segments.length === 1 && segments[0] === 'destinations') {
    if (method === 'GET') {
      const includeDeleted = parseBoolean(url.searchParams.get('includeDeleted'), 'includeDeleted');
      const page = await options.service.listDestinations(
        workspaceIds(url),
        ...pageParameters(url),
        includeDeleted,
      );
      sendJson(response, 200, pageResponse(page, url, paginationBase));
      return;
    }
    if (method === 'POST') {
      sendJson(response, 200, await options.service.createDestination(await readJsonBody(request)));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'destinations' && method === 'GET') {
    sendJson(response, 200, await options.service.getDestinationForApi(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'destinations' && method === 'PATCH') {
    sendJson(
      response,
      200,
      await options.service.patchDestination(segments[1] ?? '', await readJsonBody(request)),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'destinations' && method === 'PUT') {
    sendJson(
      response,
      200,
      await options.service.replaceDestination(segments[1] ?? '', await readJsonBody(request)),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'destinations' && method === 'DELETE') {
    await options.service.deleteDestination(segments[1] ?? '');
    response.writeHead(204).end();
    return;
  }
  if (segments.length === 3 && segments[0] === 'destinations' && segments[2] === 'spec' && method === 'GET') {
    sendJson(response, 200, await options.service.getDestinationSpecification(segments[1] ?? ''));
    return;
  }
  if (segments.length === 3 && segments[0] === 'destinations'
    && segments[2] === 'catalog' && method === 'GET') {
    sendJson(response, 200, await options.service.discoverDestinationCatalog(segments[1] ?? ''));
    return;
  }
  if (segments.length === 3 && segments[0] === 'destinations' && segments[2] === 'check' && method === 'POST') {
    sendJson(response, 200, await options.service.checkDestination(segments[1] ?? ''));
    return;
  }
  if (segments.length === 1 && segments[0] === 'connections') {
    if (method === 'GET') {
      const includeDeleted = parseBoolean(url.searchParams.get('includeDeleted'), 'includeDeleted');
      const page = await options.service.listConnections(
        workspaceIds(url),
        ...pageParameters(url),
        includeDeleted,
      );
      sendJson(response, 200, pageResponse(page, url, paginationBase));
      return;
    }
    if (method === 'POST') {
      sendJson(response, 200, await options.service.createConnection(await readJsonBody(request)));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'connections' && method === 'GET') {
    sendJson(response, 200, await options.service.getConnectionForApi(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'connections' && method === 'PATCH') {
    sendJson(
      response,
      200,
      await options.service.updateConnection(segments[1] ?? '', await readJsonBody(request)),
    );
    return;
  }
  if (segments.length === 2 && segments[0] === 'connections' && method === 'DELETE') {
    await options.service.deleteConnection(segments[1] ?? '');
    response.writeHead(204).end();
    return;
  }
  if (segments.length === 1 && segments[0] === 'jobs') {
    if (method === 'GET') {
      const filter = jobFilter(url);
      const page = await options.service.listJobsForApi(filter, ...pageParameters(url));
      sendJson(response, 200, pageResponse(page, url, paginationBase));
      return;
    }
    if (method === 'POST') {
      const job = await options.service.createJob(await readJsonBody(request));
      options.jobRunner.notify();
      sendJson(response, 200, await options.service.jobForApi(job));
      return;
    }
  }
  if (segments.length === 2 && segments[0] === 'jobs' && method === 'GET') {
    sendJson(response, 200, await options.service.getJobForApi(segments[1] ?? ''));
    return;
  }
  if (segments.length === 2 && segments[0] === 'jobs' && method === 'DELETE') {
    const job = await options.jobRunner.cancelJob(segments[1] ?? '');
    sendJson(response, 200, await options.service.jobForApi(job));
    return;
  }
  if (
    segments.length === 3
    && segments[0] === 'jobs'
    && segments[2] === 'attempts'
    && method === 'GET'
  ) {
    sendJson(response, 200, await options.service.listJobAttempts(segments[1] ?? ''));
    return;
  }
  if (
    segments.length === 3
    && segments[0] === 'jobs'
    && segments[2] === 'events'
    && method === 'GET'
  ) {
    const page = await options.service.listJobEvents(segments[1] ?? '', ...pageParameters(url));
    sendJson(response, 200, pageResponse(page, url, paginationBase));
    return;
  }
  throw new ControlPlaneError(404, 'Route was not found');
}

async function readTokenRequestBody(request: IncomingMessage): Promise<unknown> {
  const contentType = request.headers['content-type']?.split(';', 1)[0]?.trim().toLowerCase();
  if (contentType === 'application/x-www-form-urlencoded') {
    const body = await readRequestBody(
      request,
      maxTokenRequestBodyBytes,
      'Token request body exceeds 64 KiB',
    );
    if (!body) throw new ControlPlaneError(400, 'Token request body cannot be empty');
    return Object.fromEntries(new URLSearchParams(body));
  }
  return readJsonBody(request, maxTokenRequestBodyBytes, 'Token request body exceeds 64 KiB');
}

async function readJsonBody(
  request: IncomingMessage,
  maxBytes = maxBodyBytes,
  tooLargeMessage = 'Request body exceeds 10 MiB',
): Promise<unknown> {
  const body = await readRequestBody(request, maxBytes, tooLargeMessage);
  if (!body) throw new ControlPlaneError(400, 'Request body must contain JSON');
  try {
    return parseJsonWithNumberFidelity(body);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new ControlPlaneError(400, error.message, { cause: error });
    }
    throw new ControlPlaneError(400, 'Request body must contain valid JSON', { cause: error });
  }
}

async function readRequestBody(
  request: IncomingMessage,
  maxBytes = maxBodyBytes,
  tooLargeMessage = 'Request body exceeds 10 MiB',
): Promise<string> {
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    bytes += buffer.byteLength;
    if (bytes > maxBytes) throw new ControlPlaneError(413, tooLargeMessage);
    chunks.push(buffer);
  }
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(Buffer.concat(chunks));
  } catch (error) {
    throw new ControlPlaneError(400, 'Request body must contain valid UTF-8', { cause: error });
  }
}

function pageParameters(url: URL): [number, number] {
  return [parseLimit(url.searchParams.get('limit')), parseOffset(url.searchParams.get('offset'))];
}

function parseLimit(value: string | null): number {
  if (value === null) return 20;
  const limit = Number(value);
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
    throw new ControlPlaneError(400, 'limit must be an integer from 1 to 100');
  }
  return limit;
}

function parseOffset(value: string | null): number {
  if (value === null) return 0;
  const offset = Number(value);
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new ControlPlaneError(400, 'offset must be a non-negative integer');
  }
  return offset;
}

function requiredQuery(url: URL, name: string): string {
  const value = url.searchParams.get(name);
  if (!value) throw new ControlPlaneError(400, 'Query parameter ' + name + ' is required');
  return value;
}

function parseBoolean(value: string | null, name: string): boolean {
  if (value === null || value === 'false') return false;
  if (value === 'true') return true;
  throw new ControlPlaneError(400, name + ' must be true or false');
}

function workspaceIds(url: URL): string[] | undefined {
  const value = url.searchParams.get('workspaceIds');
  if (value === null || value.trim().length === 0) return undefined;
  const ids = value.split(',').map((entry) => entry.trim()).filter(Boolean);
  return ids.length ? ids : undefined;
}

function connectorDefinitionRole(value: string | undefined): ConnectorDefinitionRole | undefined {
  if (value === 'sources') return 'source';
  if (value === 'destinations') return 'destination';
  return undefined;
}

function catalogRole(value: string | null): AirbyteCatalogRole | undefined {
  if (value === null) return undefined;
  if (value === 'source' || value === 'destination') return value;
  throw new ControlPlaneError(400, 'role must be source or destination');
}

function jobFilter(url: URL): JobListFilter {
  const connectionId = url.searchParams.get('connectionId') ?? undefined;
  const requestedWorkspaceIds = workspaceIds(url);
  const rawJobType = url.searchParams.get('jobType') ?? undefined;
  const rawStatus = url.searchParams.get('status') ?? undefined;
  if (rawJobType !== undefined && !jobTypes.has(rawJobType)) {
    throw new ControlPlaneError(400, 'jobType must be sync, reset, clear, or refresh');
  }
  if (rawStatus !== undefined && !jobStatuses.has(rawStatus)) {
    throw new ControlPlaneError(400, 'status is not a recognized job status');
  }
  const status = rawStatus as JobStatus | undefined;
  const createdAtStart = jobTimestamp(url.searchParams.get('createdAtStart'), 'createdAtStart');
  const createdAtEnd = jobTimestamp(url.searchParams.get('createdAtEnd'), 'createdAtEnd');
  const updatedAtStart = jobTimestamp(url.searchParams.get('updatedAtStart'), 'updatedAtStart');
  const updatedAtEnd = jobTimestamp(url.searchParams.get('updatedAtEnd'), 'updatedAtEnd');
  const orderBy = jobOrderBy(url.searchParams.get('orderBy'));
  return {
    ...(connectionId === undefined ? {} : { connectionId }),
    ...(connectionId === undefined && requestedWorkspaceIds !== undefined
      ? { workspaceIds: requestedWorkspaceIds }
      : {}),
    ...(rawJobType === undefined
      ? {}
      : { jobType: rawJobType as NonNullable<JobListFilter['jobType']> }),
    ...(status === undefined ? {} : { status }),
    ...(createdAtStart === undefined ? {} : { createdAtStart }),
    ...(createdAtEnd === undefined ? {} : { createdAtEnd }),
    ...(updatedAtStart === undefined ? {} : { updatedAtStart }),
    ...(updatedAtEnd === undefined ? {} : { updatedAtEnd }),
    ...(orderBy === undefined ? {} : { orderBy }),
  };
}

function jobTimestamp(value: string | null, name: string): string | undefined {
  if (value === null) return undefined;
  const normalized = value.trim();
  const milliseconds = /^\d{10,16}$/u.test(normalized)
    ? Number(normalized)
    : Date.parse(normalized);
  const timestamp = new Date(milliseconds);
  if (!normalized || !Number.isFinite(milliseconds) || !Number.isFinite(timestamp.getTime())) {
    throw new ControlPlaneError(400, name + ' must be a valid date-time');
  }
  return timestamp.toISOString();
}

function jobOrderBy(value: string | null): JobListFilter['orderBy'] | undefined {
  if (value === null) return undefined;
  const [field, rawDirection, extra] = value.split('|');
  if (
    (field !== 'createdAt' && field !== 'updatedAt')
    || (rawDirection !== undefined && rawDirection !== 'ASC' && rawDirection !== 'DESC')
    || extra !== undefined
  ) {
    throw new ControlPlaneError(400, 'orderBy must use createdAt|ASC, createdAt|DESC, updatedAt|ASC, or updatedAt|DESC');
  }
  return { field, direction: rawDirection ?? 'DESC' };
}

function pageResponse<T>(page: Page<T>, url: URL, publicBase: URL | undefined): {
  data: T[];
  next?: string;
  previous?: string;
} {
  const nextOffset = page.offset + page.limit;
  const previousOffset = Math.max(0, page.offset - page.limit);
  const pageUrl = (offset: number): string => {
    const query = new URLSearchParams(url.searchParams);
    query.set('limit', String(page.limit));
    query.set('offset', String(offset));
    const pathPrefix = publicBase?.pathname.replace(/\/+$/u, '') ?? '';
    const pagePath = pathPrefix + url.pathname + '?' + query.toString();
    return publicBase === undefined ? pagePath : new URL(pagePath, publicBase.origin).toString();
  };
  return {
    data: page.data,
    ...(page.offset > 0
      ? { previous: pageUrl(previousOffset) }
      : {}),
    ...(nextOffset < page.total
      ? { next: pageUrl(nextOffset) }
      : {}),
  };
}

function normalizeBasePath(path: string): string {
  const normalized = '/' + path.split('/').filter(Boolean).join('/');
  return normalized === '/' ? '' : normalized;
}

function decodeSegment(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (error) {
    throw new ControlPlaneError(400, 'Route contains invalid URL encoding', { cause: error });
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function sendJson(response: ServerResponse, statusCode: number, value: unknown): void {
  if (response.headersSent) {
    response.destroy();
    return;
  }
  const body = JSON.stringify(value);
  response.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  response.end(body);
}

function sendProblemJson(response: ServerResponse, statusCode: number, value: unknown): void {
  if (response.headersSent) {
    response.destroy();
    return;
  }
  const body = JSON.stringify(value);
  response.writeHead(statusCode, {
    'content-type': 'application/problem+json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  response.end(body);
}

function problemTitle(statusCode: number): string {
  switch (statusCode) {
    case 400: return 'invalid-request';
    case 401: return 'invalid-access-token';
    case 403: return 'access-denied';
    case 404: return 'resource-not-found';
    case 409: return 'conflict';
    case 413: return 'request-too-large';
    case 422: return 'unprocessable-entity';
    case 429: return 'rate-limit-exceeded';
    case 501: return 'not-implemented';
    case 503: return 'service-unavailable';
    default: return statusCode >= 500 ? 'internal-server-error' : 'api-error';
  }
}

function sendPrometheusMetrics(response: ServerResponse, body: string): void {
  response.writeHead(200, {
    'content-type': 'text/plain; version=0.0.4; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  response.end(body);
}

async function serveUiAsset(pathname: string, response: ServerResponse): Promise<boolean> {
  const assets: Record<string, { file: string; contentType: string }> = {
    '/': { file: '../ui/index.html', contentType: 'text/html; charset=utf-8' },
    '/ui': { file: '../ui/index.html', contentType: 'text/html; charset=utf-8' },
    '/ui/': { file: '../ui/index.html', contentType: 'text/html; charset=utf-8' },
    '/ui/index.html': { file: '../ui/index.html', contentType: 'text/html; charset=utf-8' },
    '/ui/app.js': { file: '../ui/app.js', contentType: 'text/javascript; charset=utf-8' },
    '/core/json.js': { file: '../core/json.js', contentType: 'text/javascript; charset=utf-8' },
    '/ui/styles.css': { file: '../ui/styles.css', contentType: 'text/css; charset=utf-8' },
    '/ui/favicon.svg': { file: '../ui/favicon.svg', contentType: 'image/svg+xml' },
  };
  const asset = assets[pathname];
  if (!asset) return false;
  const body = await readFile(new URL(asset.file, import.meta.url));
  response.writeHead(200, {
    'content-type': asset.contentType,
    'content-length': body.byteLength,
    'cache-control': pathname === '/' || pathname === '/ui' || pathname === '/ui/'
      ? 'no-store'
      : 'public, max-age=300',
    'x-content-type-options': 'nosniff',
    'referrer-policy': 'no-referrer',
    ...(asset.contentType.startsWith('text/html')
      ? { 'content-security-policy': "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'" }
      : {}),
  });
  response.end(body);
  return true;
}
