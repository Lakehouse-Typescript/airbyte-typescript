import { join, resolve } from 'node:path';
import { SyncJobRunner } from './job-runner.js';
import type { JobRetryPolicy } from './job-runner.js';
import { createControlPlaneHttpServer } from './http-server.js';
import { ControlPlaneService } from './service.js';
import { migrateLegacyConnectionStates } from './connection-state.js';
import type { ControlPlaneRepository } from './sqlite-store.js';
import type { AirbyteDestination, AirbyteSource } from '../protocol/types.js';
import {
  apiAuthenticationFromEnvironment,
  isLoopbackHost,
  validateApiAuthenticationOptions,
} from './api-auth.js';
import type { ApiAuthenticationOptions } from './api-auth.js';
import type { ExternalSecretResolver } from './external-secrets.js';
import { maximumJobConcurrency } from './job-limits.js';
import { rethrowAfterCleanup, runCleanups, runConcurrentCleanups } from '../core/cleanup.js';

export interface StartControlPlaneOptions {
  host?: string;
  port?: number;
  databasePath?: string;
  databaseUrl?: string;
  databasePoolMax?: number;
  repository?: ControlPlaneRepository;
  dataDirectory?: string;
  jobConcurrency?: number;
  jobTimeoutMs?: number;
  jobRetryPolicy?: Partial<JobRetryPolicy>;
  allowPrivateWebhookTargets?: boolean;
  sourceConnectors?: Record<string, AirbyteSource>;
  destinationConnectors?: Record<string, AirbyteDestination>;
  connectorRegistryUrl?: string;
  connectorRegistryCacheTtlMs?: number;
  socketCount?: number;
  externalSecretResolver?: ExternalSecretResolver;
  apiAuthentication?: ApiAuthenticationOptions | false;
  publicUrl?: string;
}

export interface ControlPlaneHandle {
  url: string;
  close(): Promise<void>;
}

export async function startControlPlane(
  options: StartControlPlaneOptions = {},
): Promise<ControlPlaneHandle> {
  if (options.socketCount !== undefined
    && (!Number.isSafeInteger(options.socketCount) || options.socketCount < 1 || options.socketCount > 1024)) {
    throw new TypeError('socketCount must be a whole number from 1 to 1024');
  }
  if (options.jobConcurrency !== undefined
    && (!Number.isSafeInteger(options.jobConcurrency)
      || options.jobConcurrency < 1
      || options.jobConcurrency > maximumJobConcurrency)) {
    throw new TypeError(`jobConcurrency must be a whole number from 1 to ${maximumJobConcurrency}`);
  }
  if (options.databasePoolMax !== undefined
    && (!Number.isSafeInteger(options.databasePoolMax) || options.databasePoolMax < 1)) {
    throw new TypeError('databasePoolMax must be a positive whole number');
  }
  if (options.allowPrivateWebhookTargets !== undefined && typeof options.allowPrivateWebhookTargets !== 'boolean') {
    throw new TypeError('allowPrivateWebhookTargets must be a boolean');
  }
  const allowPrivateWebhookTargets = options.allowPrivateWebhookTargets
    ?? allowPrivateWebhookTargetsFromEnvironment()
    ?? false;
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? 8000;
  const authenticationDisabled = options.apiAuthentication === false;
  const apiAuthentication = options.apiAuthentication === false
    ? undefined
    : options.apiAuthentication ?? apiAuthenticationFromEnvironment();
  if (apiAuthentication) validateApiAuthenticationOptions(apiAuthentication);
  const publicUrl = normalizePublicUrl(options.publicUrl ?? process.env.AIRBYTE_PUBLIC_URL);
  const dataDirectory = resolve(options.dataDirectory ?? '.airbyte');
  const configuredDatabasePath = options.databasePath ?? join(dataDirectory, 'airbyte.db');
  const postgresDatabaseUrl = options.databaseUrl
    ?? (options.databasePath === undefined ? process.env.AIRBYTE_DATABASE_URL : undefined);
  const databasePath = configuredDatabasePath === ':memory:'
    ? configuredDatabasePath
    : resolve(configuredDatabasePath);
  if (options.repository !== undefined
    && (options.databasePath !== undefined || options.databaseUrl !== undefined)) {
    throw new TypeError('Provide repository, databasePath, or databaseUrl');
  }
  if (options.databasePath !== undefined && options.databaseUrl !== undefined) {
    throw new TypeError('Provide databasePath or databaseUrl, not both');
  }
  if (options.repository === undefined && postgresDatabaseUrl && options.databasePoolMax === 1) {
    throw new TypeError('databasePoolMax must be at least 2 for PostgreSQL worker ownership');
  }
  let store: ControlPlaneRepository;
  if (options.repository) {
    store = options.repository;
  } else if (postgresDatabaseUrl) {
    const { PostgresControlPlaneStore } = await import('./postgres-store.js');
    store = await PostgresControlPlaneStore.connect({
      connectionString: postgresDatabaseUrl,
      ...(options.databasePoolMax === undefined ? {} : { poolMax: options.databasePoolMax }),
    });
  } else {
    const { SqliteControlPlaneStore } = await import('./sqlite-store.js');
    store = new SqliteControlPlaneStore(databasePath);
  }
  const authenticationRequired = !authenticationDisabled;
  try {
    if (apiAuthentication && (await store.listApplications()).length === 0) {
      await store.createApplication('Default application', apiAuthentication);
    }
    if (!isLoopbackHost(host)
      && (!authenticationRequired || (apiAuthentication === undefined && !(await store.hasApplications())))) {
      throw new TypeError('Create or configure an application before binding outside localhost');
    }
  } catch (error) {
    return rethrowAfterCleanup(error, () => store.close());
  }
  let service: ControlPlaneService;
  let jobRunner: SyncJobRunner | undefined;
  try {
    await migrateLegacyConnectionStates(store, dataDirectory);
    service = new ControlPlaneService(store, {
      dataDirectory,
      ...(options.sourceConnectors === undefined ? {} : { sourceConnectors: options.sourceConnectors }),
      ...(options.destinationConnectors === undefined
        ? {}
        : { destinationConnectors: options.destinationConnectors }),
      ...(options.connectorRegistryUrl === undefined
        ? {}
        : { connectorRegistryUrl: options.connectorRegistryUrl }),
      ...(options.connectorRegistryCacheTtlMs === undefined
        ? {}
        : { connectorRegistryCacheTtlMs: options.connectorRegistryCacheTtlMs }),
      ...(options.socketCount === undefined ? {} : { socketCount: options.socketCount }),
      ...(options.externalSecretResolver === undefined
        ? {}
        : { externalSecretResolver: options.externalSecretResolver }),
    });
    jobRunner = new SyncJobRunner(
      store,
      service,
      options.jobConcurrency ?? 2,
      options.jobRetryPolicy,
      options.jobTimeoutMs,
      allowPrivateWebhookTargets,
    );
    await jobRunner.start();
  } catch (error) {
    return rethrowAfterCleanup(error, () => jobRunner?.close(), () => store.close());
  }
  const runner = jobRunner;

  let server: ReturnType<typeof createControlPlaneHttpServer>;
  try {
    server = createControlPlaneHttpServer({
      service,
      jobRunner: runner,
      ...(apiAuthentication === undefined ? {} : { apiAuthentication }),
      authenticationRequired,
      authenticationDisabled,
      allowApplicationBootstrap: isLoopbackHost(host),
      ...(publicUrl === undefined ? {} : { publicUrl }),
    });
    await new Promise<void>((resolveListen, rejectListen) => {
      const onError = (error: Error) => rejectListen(error);
      server.once('error', onError);
      server.listen(port, host, () => {
        server.off('error', onError);
        resolveListen();
      });
    });
  } catch (error) {
    return rethrowAfterCleanup(error, () => runner.close(), () => store.close());
  }

  const address = server.address();
  const actualPort = typeof address === 'object' && address !== null ? address.port : port;
  const urlHost = host.includes(':') ? '[' + host + ']' : host;
  const url = 'http://' + urlHost + ':' + actualPort + '/api/public/v1';
  let closing: Promise<void> | undefined;

  return {
    url,
    close() {
      if (!closing) {
        closing = runCleanups(
          () => runConcurrentCleanups(
            () => new Promise<void>((resolveClose, rejectClose) => {
              server.close((error) => {
                if (error) rejectClose(error);
                else resolveClose();
              });
            }),
            () => runner.close(),
          ),
          () => store.close(),
        );
      }
      return closing;
    },
  };
}

function allowPrivateWebhookTargetsFromEnvironment(): boolean | undefined {
  const value = process.env.AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS;
  if (value === undefined) return undefined;
  const normalized = value.trim().toLowerCase();
  if (normalized === 'true') return true;
  if (normalized === 'false') return false;
  throw new TypeError('AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS must be true or false');
}

function normalizePublicUrl(value: string | undefined): string | undefined {
  if (value === undefined || value.trim().length === 0) return undefined;
  let url: URL;
  try {
    url = new URL(value);
  } catch (error) {
    throw new TypeError('AIRBYTE_PUBLIC_URL must be an absolute HTTPS URL', { cause: error });
  }
  if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) {
    throw new TypeError('AIRBYTE_PUBLIC_URL must be an absolute HTTPS URL without credentials, query, or fragment');
  }
  return url.toString().replace(/\/$/u, '');
}
