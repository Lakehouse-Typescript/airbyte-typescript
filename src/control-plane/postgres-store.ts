import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
  randomUUID,
} from 'node:crypto';
import { hostname } from 'node:os';
import { Pool } from 'pg';
import type { PoolClient, QueryResult, QueryResultRow } from 'pg';
import { rethrowAfterCleanup, runCleanups } from '../core/cleanup.js';
import { observePostgresClient, observePostgresPool, withPostgresTransaction } from './postgres-client.js';
import type { PostgresClientGuard } from './postgres-client.js';
import type { SyncProgress } from '../engine/sync.js';
import type {
  ApplicationCredentials,
  ApplicationResource,
  ConnectionConfigurations,
  ConnectionResource,
  ConnectionSchedule,
  CreateConnectionInput,
  JobAttemptResource,
  JobEvent,
  JobListFilter,
  JobResource,
  JobRetryState,
  JobStatus,
  Page,
  PendingWebhookDelivery,
  SchemaChangePolicy,
  TagResource,
  WorkspaceResource,
  OAuthActorType,
  ConnectorDefinitionResource,
  ConnectorDefinitionRole,
  CreateConnectorDefinitionInput,
  CreateDeclarativeSourceDefinitionInput,
  CreateDestinationInput,
  CreateSourceInput,
  DeclarativeSourceDefinitionResource,
  DestinationResource,
  SourceResource,
  WorkspaceWebhookEventType,
} from './types.js';
import type {
  AirbyteFailureType,
  AirbyteCatalog,
  ConfiguredAirbyteCatalog,
  AirbyteLogEnvelope,
  AirbyteStateMessage,
  AirbyteTraceEnvelope,
  JsonObject,
  StreamDescriptor,
} from '../protocol/types.js';
import type {
  ClaimedJob,
  ControlPlaneMetricsSnapshot,
  ControlPlaneRepository,
  JobCompletion,
  JobFailureCompletion,
  UnstartedJobFailure,
  ActorDeletionResult,
  WorkspaceDeletionResult,
} from './sqlite-store.js';
import {
  assertConnectionSnapshot,
  ConnectionDependencyUnavailableError,
  ConnectionUnavailableError,
  ConnectionWorkspaceConflictError,
  SourceWorkspaceMoveConflictError,
  WorkspaceUnavailableError,
} from './repository-errors.js';
import { decodeConnectionState } from './connection-state.js';
import { previousClaimState } from './job-claim.js';
import type { JobAttemptReference } from './job-claim.js';
import { nextJobRetryState, workerOwnershipLostMessage, workerStoppedMessage } from './job-retry.js';
import { completeMappingRefresh, mappingRefreshBlocksSync, requiredMappingRefreshStreams } from './mapping-refresh.js';
import { missingScheduledRunsPage, recoverNextScheduledRun } from './schedule-recovery.js';
import { nextScheduledRunAfterJob } from './scheduling.js';
import {
  activateJobCatalogGenerations,
  maximumSyncId,
  prepareClearCatalog,
  prepareRefreshCatalog,
  prepareSyncCatalog,
  preserveCatalogGenerationMetadata,
} from './catalog-generations.js';
import type { StreamGenerationMap } from './catalog-generations.js';
import { migratePostgresControlPlane } from './postgres-migrations.js';
import { scopedAdvisoryKey, scopedAdvisoryKeyFor } from './postgres-locks.js';

type PgRow = QueryResultRow;
type RepositoryBase = ControlPlaneRepository;

export interface PostgresControlPlaneStoreOptions {
  connectionString?: string;
  pool?: Pool;
  poolMax?: number;
  secretsKey?: string;
  closePool?: boolean;
}

const encryptedConfigurationMarker = '__airbyte_typescript_encrypted_configuration_v1';
const oauthStateHash = (state: string) => createHash('sha256').update(state, 'utf8').digest('hex');
const jobAdvisoryLockKey = (jobId: string) => 'airbyte_typescript_sync_job:' + jobId;
const webhookAdvisoryLockKey = (deliveryId: string) => 'airbyte_typescript_webhook_delivery:' + deliveryId;

export class PostgresControlPlaneStore implements RepositoryBase {
  readonly pool: Pool;
  private readonly configurationKey: Buffer;
  private readonly closePoolOnClose: boolean;
  private ownedWorkerId: string | undefined;
  private jobOwnershipClient: PoolClient | undefined;
  private ownershipClientGuard: PostgresClientGuard | undefined;
  private jobOwnershipClientPromise: Promise<PoolClient> | undefined;
  private readonly claimedJobIds = new Set<string>();
  private readonly claimedWebhookDeliveryIds = new Set<string>();
  private readonly ownershipLostListeners = new Set<() => void>();
  private ownershipOperations = 0;
  private releasingWorker = false;
  private workerAcquisition: { ownerId: string; promise: Promise<boolean> } | undefined;
  private closing: Promise<void> | undefined;
  private readonly stopObservingPool: () => void;

  constructor(options: PostgresControlPlaneStoreOptions = {}) {
    const secretsKey = options.secretsKey ?? process.env.AIRBYTE_SECRETS_KEY;
    if (!secretsKey || secretsKey.length < 32) {
      throw new Error('AIRBYTE_SECRETS_KEY must contain at least 32 characters');
    }
    if (options.pool === undefined && !options.connectionString) {
      throw new TypeError('Provide a PostgreSQL connectionString or pool');
    }
    this.configurationKey = createHash('sha256').update(secretsKey, 'utf8').digest();
    this.pool = options.pool ?? new Pool({
      connectionString: options.connectionString,
      ...(options.poolMax === undefined ? {} : { max: options.poolMax }),
      application_name: 'airbyte-typescript-control-plane',
    });
    this.closePoolOnClose = options.closePool ?? options.pool === undefined;
    this.stopObservingPool = observePostgresPool(this.pool);
  }

  static async connect(options: PostgresControlPlaneStoreOptions): Promise<PostgresControlPlaneStore> {
    const store = new PostgresControlPlaneStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      return rethrowAfterCleanup(error, () => store.close());
    }
  }

  async initialize(): Promise<void> {
    await migratePostgresControlPlane(this.pool);
    await this.transaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(${scopedAdvisoryKey})`, ['airbyte_typescript_default_workspace']);
      const existing = await client.query(
        'SELECT workspace_id FROM workspaces WHERE deleted_at IS NULL ORDER BY created_at, workspace_id LIMIT 1 FOR UPDATE',
      );
      if (existing.rowCount) return;
      await client.query(
        'INSERT INTO workspaces (workspace_id, name, created_at) VALUES ($1, $2, $3)',
        [randomUUID(), 'Default Workspace', new Date().toISOString()],
      );
    });
    await this.transaction(async (client) => {
      const rows = await client.query(
        'SELECT connection_id, catalog_json FROM connections WHERE mapping_refresh_required <> 0 FOR UPDATE',
      );
      for (const row of rows.rows) {
        const catalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
        await client.query(
          'UPDATE connections SET mapping_refresh_required = $1 WHERE connection_id = $2',
          [mappingRefreshBlocksSync(catalog) ? 1 : 0, stringField(row, 'connection_id')],
        );
      }
    });
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    if (this.ownershipOperations > 0 || this.releasingWorker
      || this.claimedJobIds.size > 0 || this.claimedWebhookDeliveryIds.size > 0) {
      return Promise.reject(new Error('Cannot close the PostgreSQL store while ownership operations or claims are active'));
    }
    this.closing = this.closeStore();
    return this.closing;
  }

  private async closeStore(): Promise<void> {
    await runCleanups(
      () => this.ownedWorkerId === undefined ? undefined : this.releaseWorkerOwnership(this.ownedWorkerId),
      () => {
        const client = this.jobOwnershipClient;
        if (client) this.discardOwnershipClient(client, new Error('Discarding the PostgreSQL ownership connection'));
      },
      () => this.closePoolOnClose ? this.pool.end() : undefined,
      () => this.stopObservingPool(),
      () => this.ownershipLostListeners.clear(),
    );
  }

  private withOwnershipOperation<T>(operation: () => Promise<T>): Promise<T> {
    if (this.closing || this.releasingWorker) {
      return Promise.reject(new Error('The PostgreSQL store is releasing worker ownership'));
    }
    this.ownershipOperations++;
    return Promise.resolve().then(operation).finally(() => { this.ownershipOperations--; });
  }

  acquireWorkerOwnership(ownerId: string): Promise<boolean> {
    if (this.closing || this.releasingWorker) {
      return Promise.reject(new Error('The PostgreSQL store is releasing worker ownership'));
    }
    if (this.workerAcquisition) {
      return this.workerAcquisition.ownerId === ownerId ? this.workerAcquisition.promise : Promise.resolve(false);
    }
    const acquisition = this.withOwnershipOperation(() => this.acquireWorkerOwnershipInternal(ownerId));
    const pending = acquisition.finally(() => { this.workerAcquisition = undefined; });
    this.workerAcquisition = { ownerId, promise: pending };
    return pending;
  }

  private async acquireWorkerOwnershipInternal(ownerId: string): Promise<boolean> {
    if (this.ownedWorkerId === ownerId) return true;
    if (this.ownedWorkerId !== undefined) return false;
    const client = await this.getJobOwnershipClient();
    try {
      const lock = await client.query<{ acquired: boolean }>(
        `SELECT pg_try_advisory_lock_shared(${scopedAdvisoryKey}) AS acquired`,
        ['airbyte_typescript_sync_runner'],
      );
      if (lock.rows[0]?.acquired !== true) {
        if (this.jobOwnershipClient === client) {
          this.releaseOwnershipClient(client);
        }
        return false;
      }
      const now = new Date().toISOString();
      await this.query(
        'INSERT INTO worker_ownership (owner_key, owner_id, process_id, host_name, started_at) ' +
        'VALUES ($1, $2, $3, $4, $5) ON CONFLICT (owner_key, owner_id) DO UPDATE SET ' +
        'process_id = EXCLUDED.process_id, host_name = EXCLUDED.host_name, started_at = EXCLUDED.started_at',
        ['sync_runner', ownerId, process.pid, hostname(), now],
      );
      if (this.jobOwnershipClient !== client) throw new Error('The PostgreSQL worker ownership connection was lost');
      this.ownedWorkerId = ownerId;
      return true;
    } catch (error) {
      this.discardOwnershipClient(client, error);
      throw error;
    }
  }

  private discardOwnershipClient(client: PoolClient, error: unknown): void {
    if (this.jobOwnershipClient !== client) return;
    const hadWorkerOwnership = this.ownedWorkerId !== undefined;
    this.jobOwnershipClientPromise = undefined;
    this.ownedWorkerId = undefined;
    this.claimedJobIds.clear();
    this.claimedWebhookDeliveryIds.clear();
    try {
      this.releaseOwnershipClient(client, error instanceof Error ? error : new Error(String(error)));
    } finally {
      if (hadWorkerOwnership) {
        for (const listener of this.ownershipLostListeners) {
          try { listener(); } catch (listenerError) {
            process.emitWarning(`PostgreSQL ownership listener failed (${String(listenerError)}).`);
          }
        }
      }
    }
  }

  onWorkerOwnershipLost(listener: () => void): () => void {
    this.ownershipLostListeners.add(listener);
    return () => { this.ownershipLostListeners.delete(listener); };
  }

  private releaseOwnershipClient(client: PoolClient, error?: Error): void {
    if (this.jobOwnershipClient !== client) return;
    const guard = this.ownershipClientGuard;
    this.jobOwnershipClient = undefined;
    this.ownershipClientGuard = undefined;
    if (guard) guard.release(error);
    else client.release(error);
  }

  private assertOwnershipClient(client: PoolClient): void {
    if (this.jobOwnershipClient !== client || this.ownedWorkerId === undefined) {
      throw new Error('The PostgreSQL worker ownership connection was lost');
    }
  }

  private async tryClaimLock(client: PoolClient, key: string): Promise<boolean> {
    try {
      const result = await client.query<{ acquired: boolean }>(
        `SELECT pg_try_advisory_lock(${scopedAdvisoryKey}) AS acquired`, [key],
      );
      this.assertOwnershipClient(client);
      return result.rows[0]?.acquired === true;
    } catch (error) {
      this.discardOwnershipClient(client, error);
      throw error;
    }
  }

  async releaseWorkerOwnership(ownerId: string): Promise<void> {
    if (this.ownershipOperations > 0 || this.releasingWorker) {
      throw new Error('Cannot release worker ownership while ownership operations are active');
    }
    if (this.ownedWorkerId !== ownerId) return;
    if (this.claimedJobIds.size > 0 || this.claimedWebhookDeliveryIds.size > 0) {
      throw new Error('Cannot release worker ownership while jobs or webhook deliveries are active');
    }
    const client = this.jobOwnershipClient;
    if (!client) throw new Error('The PostgreSQL worker ownership connection was lost');
    this.releasingWorker = true;
    try {
      await client.query(
        'DELETE FROM worker_ownership WHERE owner_key = $1 AND owner_id = $2',
        ['sync_runner', ownerId],
      );
      const unlock = await client.query<{ unlocked: boolean }>(
        `SELECT pg_advisory_unlock_shared(${scopedAdvisoryKey}) AS unlocked`,
        ['airbyte_typescript_sync_runner'],
      );
      if (unlock.rows[0]?.unlocked !== true) throw new Error('The PostgreSQL worker lock was not held');
      this.ownedWorkerId = undefined;
      this.claimedWebhookDeliveryIds.clear();
      this.releaseOwnershipClient(client);
    } catch (error) {
      this.discardOwnershipClient(client, error);
      throw error;
    } finally {
      this.releasingWorker = false;
    }
  }

  verifyWorkerOwnership(): Promise<boolean> {
    return this.withOwnershipOperation(() => this.verifyWorkerOwnershipInternal());
  }

  private async verifyWorkerOwnershipInternal(): Promise<boolean> {
    const client = this.jobOwnershipClient;
    if (!client || this.ownedWorkerId === undefined) return false;
    try {
      await client.query('SELECT 1');
      return this.jobOwnershipClient === client && this.ownedWorkerId !== undefined;
    } catch (error) {
      this.discardOwnershipClient(client, error);
      return false;
    }
  }

  private async getJobOwnershipClient(): Promise<PoolClient> {
    if (this.jobOwnershipClient) return this.jobOwnershipClient;
    if (this.pool.options.max < 2) {
      throw new Error('PostgreSQL worker concurrency requires a connection pool size of at least 2');
    }
    if (!this.jobOwnershipClientPromise) {
      const opening = this.pool.connect().then((client) => {
        this.jobOwnershipClient = client;
        this.ownershipClientGuard = observePostgresClient(client, (error) => {
          if (this.jobOwnershipClient !== client) return;
          this.discardOwnershipClient(client, error);
          process.emitWarning(`PostgreSQL worker ownership connection failed (${error.message}).`);
        });
        return client;
      });
      this.jobOwnershipClientPromise = opening;
    }
    const opening = this.jobOwnershipClientPromise;
    try {
      return await opening;
    } finally {
      if (this.jobOwnershipClientPromise === opening) this.jobOwnershipClientPromise = undefined;
    }
  }

  async releaseJobClaim(jobId: string): Promise<void> {
    if (!this.claimedJobIds.has(jobId)) return;
    const client = this.jobOwnershipClient;
    if (!client) {
      this.claimedJobIds.delete(jobId);
      return;
    }
    try {
      const unlocked = await client.query<{ unlocked: boolean }>(
        `SELECT pg_advisory_unlock(${scopedAdvisoryKey}) AS unlocked`,
        [jobAdvisoryLockKey(jobId)],
      );
      if (unlocked.rows[0]?.unlocked !== true) throw new Error('The PostgreSQL job lock was not held');
      this.assertOwnershipClient(client);
    } catch (error) {
      this.discardOwnershipClient(client, error);
      throw error;
    }
    this.claimedJobIds.delete(jobId);
    if (this.claimedJobIds.size === 0 && this.ownedWorkerId === undefined
      && this.jobOwnershipClient === client) {
      this.releaseOwnershipClient(client);
    }
  }

  async hasApplications(): Promise<boolean> {
    return (await this.query('SELECT 1 FROM applications LIMIT 1')).rowCount !== 0;
  }

  async listApplications(): Promise<ApplicationResource[]> {
    const rows = await this.rows('SELECT * FROM applications ORDER BY created_at, application_id');
    return rows.map((row) => applicationFromRow(row, this.configurationKey));
  }

  async getApplication(applicationId: string): Promise<ApplicationResource | undefined> {
    const row = await this.one('SELECT * FROM applications WHERE application_id = $1', [applicationId]);
    return row ? applicationFromRow(row, this.configurationKey) : undefined;
  }

  async getApplicationByClientId(clientId: string): Promise<ApplicationResource | undefined> {
    const row = await this.one('SELECT * FROM applications WHERE client_id = $1', [clientId]);
    return row ? applicationFromRow(row, this.configurationKey) : undefined;
  }

  async getApplicationCredentials(clientId: string): Promise<ApplicationCredentials | undefined> {
    const row = await this.one(
      'SELECT client_id, credentials_json FROM applications WHERE client_id = $1',
      [clientId],
    );
    if (!row) return undefined;
    const credentials = decryptConfiguration(stringField(row, 'credentials_json'), this.configurationKey);
    const tokenSigningKey = credentials.tokenSigningKey;
    return {
      clientId: stringField(row, 'client_id'),
      clientSecret: requiredJsonString(credentials, 'clientSecret'),
      ...(typeof tokenSigningKey === 'string' && tokenSigningKey.length > 0 ? { tokenSigningKey } : {}),
    };
  }

  async createApplication(
    name: string,
    credentials?: ApplicationCredentials,
  ): Promise<ApplicationResource | undefined> {
    return this.transaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(${scopedAdvisoryKey})`, ['airbyte_typescript_application_bootstrap']);
      const exists = await client.query('SELECT 1 FROM applications LIMIT 1');
      if (exists.rowCount) return undefined;
      const application: ApplicationResource = {
        id: randomUUID(),
        name,
        clientId: credentials?.clientId ?? randomUUID(),
        clientSecret: credentials?.clientSecret ?? randomBytes(32).toString('base64url'),
        createdAt: Date.now(),
      };
      const credentialsJson = encryptConfiguration({
        clientSecret: application.clientSecret,
        ...(credentials?.tokenSigningKey === undefined ? {} : { tokenSigningKey: credentials.tokenSigningKey }),
      }, this.configurationKey);
      await client.query(
        'INSERT INTO applications (application_id, name, client_id, credentials_json, created_at) ' +
        'VALUES ($1, $2, $3, $4, $5)',
        [application.id, application.name, application.clientId, credentialsJson, application.createdAt],
      );
      return application;
    });
  }

  async deleteApplication(applicationId: string): Promise<ApplicationResource | undefined> {
    return this.transaction(async (client) => {
      const row = await this.one(
        'SELECT * FROM applications WHERE application_id = $1 FOR UPDATE',
        [applicationId],
        client,
      );
      if (!row) return undefined;
      await client.query('DELETE FROM applications WHERE application_id = $1', [applicationId]);
      return applicationFromRow(row, this.configurationKey);
    });
  }

  async getDefaultWorkspace(): Promise<WorkspaceResource> {
    const row = await this.one(
      'SELECT * FROM workspaces WHERE deleted_at IS NULL ORDER BY created_at, workspace_id LIMIT 1',
    );
    if (!row) throw new Error('The local workspace has not been initialized');
    return workspaceFromRow(row, this.configurationKey);
  }

  async getWorkspace(workspaceId: string): Promise<WorkspaceResource | undefined> {
    const row = await this.one(
      'SELECT * FROM workspaces WHERE workspace_id = $1 AND deleted_at IS NULL',
      [workspaceId],
    );
    return row ? workspaceFromRow(row, this.configurationKey) : undefined;
  }

  async listWorkspaces(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted: boolean,
  ): Promise<Page<WorkspaceResource>> {
    const parameters: unknown[] = [];
    const filters: string[] = [];
    if (workspaceIds?.length) {
      parameters.push(workspaceIds);
      filters.push('workspace_id = ANY($' + parameters.length + ')');
    }
    if (!includeDeleted) filters.push('deleted_at IS NULL');
    return this.page(
      'workspaces',
      filters,
      parameters,
      'ORDER BY created_at, workspace_id',
      limit,
      offset,
      (row) => workspaceFromRow(row, this.configurationKey),
    );
  }

  async createWorkspace(name: string, notifications?: JsonObject): Promise<WorkspaceResource> {
    const workspace: WorkspaceResource = {
      workspaceId: randomUUID(),
      name,
      ...(notifications === undefined ? {} : { notifications }),
      createdAt: new Date().toISOString(),
    };
    await this.query(
      'INSERT INTO workspaces (workspace_id, name, notifications_json, created_at) VALUES ($1, $2, $3, $4)',
      [
        workspace.workspaceId,
        workspace.name,
        workspace.notifications === undefined
          ? null
          : encryptConfiguration(workspace.notifications, this.configurationKey),
        workspace.createdAt,
      ],
    );
    return workspace;
  }

  async updateWorkspace(workspace: WorkspaceResource): Promise<WorkspaceResource | undefined> {
    const result = await this.query(
      'UPDATE workspaces SET name = $1, notifications_json = $2 ' +
      'WHERE workspace_id = $3 AND deleted_at IS NULL',
      [
        workspace.name,
        workspace.notifications === undefined
          ? null
          : encryptConfiguration(workspace.notifications, this.configurationKey),
        workspace.workspaceId,
      ],
    );
    return result.rowCount === 1 ? this.getWorkspace(workspace.workspaceId) : undefined;
  }

  claimWebhookDeliveries(now: string, limit: number): Promise<PendingWebhookDelivery[]> {
    return this.withOwnershipOperation(() => this.claimWebhookDeliveriesInternal(now, limit));
  }

  private async claimWebhookDeliveriesInternal(now: string, limit: number): Promise<PendingWebhookDelivery[]> {
    if (this.ownedWorkerId === undefined) throw new Error('This PostgreSQL store does not own a worker slot');
    const ownershipClient = await this.getJobOwnershipClient();
    const acquiredLocks: string[] = [];
    const releaseAfterCommit: string[] = [];
    let committed = false;
    let deliveries: PendingWebhookDelivery[];
    try {
      deliveries = await this.transaction(async (client) => {
        const result = await client.query(
          'SELECT delivery_id, delivery_json, attempt_count FROM webhook_deliveries ' +
          'WHERE status = $1 AND next_attempt_at <= $2 ORDER BY created_at, delivery_id ' +
          'LIMIT $3 FOR UPDATE SKIP LOCKED',
          ['pending', now, limit],
        );
        const claimed: PendingWebhookDelivery[] = [];
        for (const row of result.rows) {
          const deliveryId = stringField(row, 'delivery_id');
          if (this.claimedWebhookDeliveryIds.has(deliveryId)) continue;
          if (!await this.tryClaimLock(ownershipClient, webhookAdvisoryLockKey(deliveryId))) continue;
          acquiredLocks.push(deliveryId);
          this.claimedWebhookDeliveryIds.add(deliveryId);
          const updated = await client.query(
            'UPDATE webhook_deliveries SET status = $1, attempt_count = attempt_count + 1, updated_at = $2 ' +
            'WHERE delivery_id = $3 AND status = $4',
            ['sending', now, deliveryId, 'pending'],
          );
          if (updated.rowCount !== 1) {
            releaseAfterCommit.push(deliveryId);
            continue;
          }
          const delivery = decryptConfiguration(stringField(row, 'delivery_json'), this.configurationKey);
          if (typeof delivery.url !== 'string' || !isJsonObject(delivery.payload)) {
            await client.query(
              'UPDATE webhook_deliveries SET status = $1, last_error = $2, updated_at = $3 WHERE delivery_id = $4',
              ['failed', 'Stored webhook delivery is invalid', now, deliveryId],
            );
            releaseAfterCommit.push(deliveryId);
            continue;
          }
          claimed.push({
            deliveryId,
            url: delivery.url,
            payload: delivery.payload,
            attemptCount: integerField(row, 'attempt_count') + 1,
          });
        }
        return claimed;
      });
      this.assertOwnershipClient(ownershipClient);
      committed = true;
    } catch (error) {
      for (const deliveryId of this.jobOwnershipClient === ownershipClient ? acquiredLocks : []) {
        try {
          await this.releaseWebhookDeliveryClaim(deliveryId, ownershipClient);
        } catch {
          break;
        }
      }
      throw error;
    }
    try {
      this.assertOwnershipClient(ownershipClient);
      for (const deliveryId of releaseAfterCommit) await this.releaseWebhookDeliveryClaim(deliveryId, ownershipClient);
      return deliveries;
    } catch (error) {
      if (committed && this.jobOwnershipClient === ownershipClient) {
        for (const deliveryId of acquiredLocks) {
          try {
            await this.releaseWebhookDeliveryClaim(deliveryId, ownershipClient);
          } catch {
            break;
          }
        }
      }
      throw error;
    }
  }

  async completeWebhookDelivery(deliveryId: string): Promise<void> {
    const client = this.webhookClaimClient(deliveryId);
    const now = new Date().toISOString();
    try {
      await client.query(
        'UPDATE webhook_deliveries SET status = $1, delivered_at = $2, updated_at = $3, last_error = NULL ' +
        'WHERE delivery_id = $4 AND status = $5',
        ['delivered', now, now, deliveryId, 'sending'],
      );
      this.assertOwnershipClient(client);
    } catch (error) {
      return rethrowAfterCleanup(error, () => this.releaseWebhookDeliveryClaim(deliveryId, client));
    }
    await this.releaseWebhookDeliveryClaim(deliveryId, client);
  }

  async retryWebhookDelivery(
    deliveryId: string,
    nextAttemptAt: string,
    message: string,
    exhausted: boolean,
  ): Promise<void> {
    const client = this.webhookClaimClient(deliveryId);
    const now = new Date().toISOString();
    try {
      await client.query(
        'UPDATE webhook_deliveries SET status = $1, next_attempt_at = $2, updated_at = $3, last_error = $4 ' +
        'WHERE delivery_id = $5 AND status = $6',
        [exhausted ? 'failed' : 'pending', nextAttemptAt, now, message, deliveryId, 'sending'],
      );
      this.assertOwnershipClient(client);
    } catch (error) {
      return rethrowAfterCleanup(error, () => this.releaseWebhookDeliveryClaim(deliveryId, client));
    }
    await this.releaseWebhookDeliveryClaim(deliveryId, client);
  }

  async recoverWebhookDeliveries(): Promise<void> {
    if (this.ownedWorkerId === undefined) throw new Error('This PostgreSQL store does not own a worker slot');
    const now = new Date().toISOString();
    await this.transaction(async (client) => {
      // Guard the lock call so it runs only for eligible deliveries, regardless of query plan.
      const sending = await client.query(
        'SELECT delivery_id FROM webhook_deliveries WHERE status = $1 ' +
        'AND CASE WHEN status = $1 AND NOT (delivery_id = ANY($2::text[])) ' +
        'THEN pg_try_advisory_xact_lock(' + scopedAdvisoryKeyFor('$3::text || delivery_id') + ') ' +
        'ELSE false END ' +
        'ORDER BY created_at FOR UPDATE SKIP LOCKED',
        ['sending', [...this.claimedWebhookDeliveryIds], webhookAdvisoryLockKey('')],
      );
      for (const row of sending.rows) {
        await client.query(
          'UPDATE webhook_deliveries SET status = $1, next_attempt_at = $2, updated_at = $3 ' +
          'WHERE delivery_id = $4 AND status = $5',
          ['pending', now, now, stringField(row, 'delivery_id'), 'sending'],
        );
      }
    });
  }

  private webhookClaimClient(deliveryId: string): PoolClient {
    const client = this.jobOwnershipClient;
    if (!client || !this.claimedWebhookDeliveryIds.has(deliveryId)) {
      throw new Error('The PostgreSQL webhook delivery claim was lost');
    }
    this.assertOwnershipClient(client);
    return client;
  }

  private async releaseWebhookDeliveryClaim(deliveryId: string, expectedClient: PoolClient): Promise<void> {
    if (this.jobOwnershipClient !== expectedClient) return;
    if (!this.claimedWebhookDeliveryIds.has(deliveryId)) return;
    const client = this.jobOwnershipClient;
    if (!client) {
      this.claimedWebhookDeliveryIds.delete(deliveryId);
      return;
    }
    try {
      const unlocked = await client.query<{ unlocked: boolean }>(
        `SELECT pg_advisory_unlock(${scopedAdvisoryKey}) AS unlocked`,
        [webhookAdvisoryLockKey(deliveryId)],
      );
      if (unlocked.rows[0]?.unlocked !== true) throw new Error('The PostgreSQL webhook delivery lock was not held');
      this.assertOwnershipClient(client);
      this.claimedWebhookDeliveryIds.delete(deliveryId);
    } catch (error) {
      this.discardOwnershipClient(client, error);
      throw error;
    }
  }

  async deleteWorkspace(workspaceId: string): Promise<WorkspaceDeletionResult> {
    return this.transaction(async (client) => {
      const workspaces = await client.query(
        'SELECT workspace_id FROM workspaces WHERE deleted_at IS NULL ORDER BY workspace_id FOR UPDATE',
      );
      if (!workspaces.rows.some((row) => row.workspace_id === workspaceId)) {
        return { status: 'missing', connectionIds: [] };
      }
      if (workspaces.rowCount === 1) return { status: 'last', connectionIds: [] };

      // Match actor deletion's lock order before locking connections and checking jobs.
      await client.query('SELECT source_id FROM sources WHERE workspace_id = $1 ORDER BY source_id FOR UPDATE', [workspaceId]);
      await client.query('SELECT destination_id FROM destinations WHERE workspace_id = $1 ORDER BY destination_id FOR UPDATE', [workspaceId]);
      const connectionRows = await client.query(
        'SELECT connection_id FROM connections WHERE workspace_id = $1 ORDER BY connection_id FOR UPDATE',
        [workspaceId],
      );
      const connectionIds = connectionRows.rows.map((row) => stringField(row, 'connection_id'));
      const activeJob = await client.query(
        'SELECT 1 FROM jobs WHERE connection_id IN (' +
        'SELECT connection_id FROM connections WHERE workspace_id = $1) AND ' +
        '(status IN ($2, $3) OR (status = $4 AND next_attempt_at IS NOT NULL)) LIMIT 1',
        [workspaceId, 'pending', 'running', 'incomplete'],
      );
      if (activeJob.rowCount) return { status: 'busy', connectionIds: [] };

      await client.query(
        'DELETE FROM jobs WHERE connection_id IN (SELECT connection_id FROM connections WHERE workspace_id = $1)',
        [workspaceId],
      );
      await client.query('DELETE FROM connections WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM sources WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM destinations WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM connector_definitions WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM declarative_source_definitions WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM tags WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM workspace_oauth_credentials WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM oauth_requests WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM airbyte_secrets WHERE workspace_id = $1', [workspaceId]);
      await client.query('DELETE FROM webhook_deliveries WHERE workspace_id = $1', [workspaceId]);
      await client.query(
        'UPDATE workspaces SET notifications_json = NULL, deleted_at = $1 WHERE workspace_id = $2',
        [new Date().toISOString(), workspaceId],
      );
      return { status: 'deleted', connectionIds };
    });
  }

  async setWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
    configuration: JsonObject,
  ): Promise<void> {
    const now = new Date().toISOString();
    await this.query(
      'INSERT INTO workspace_oauth_credentials ' +
      '(workspace_id, actor_type, name, configuration_json, created_at, updated_at) ' +
      'VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (workspace_id, actor_type, name) DO UPDATE SET ' +
      'configuration_json = EXCLUDED.configuration_json, updated_at = EXCLUDED.updated_at',
      [workspaceId, actorType, name, encryptConfiguration(configuration, this.configurationKey), now, now],
    );
  }

  async getWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
  ): Promise<JsonObject | undefined> {
    const row = await this.one(
      'SELECT configuration_json FROM workspace_oauth_credentials ' +
      'WHERE workspace_id = $1 AND actor_type = $2 AND name = $3',
      [workspaceId, actorType, name],
    );
    return row === undefined
      ? undefined
      : decryptConfiguration(stringField(row, 'configuration_json'), this.configurationKey);
  }

  async createOAuthRequest(
    workspaceId: string,
    state: string,
    context: JsonObject,
    expiresAt: string,
  ): Promise<void> {
    const now = new Date().toISOString();
    await this.transaction(async (client) => {
      await client.query('DELETE FROM oauth_requests WHERE expires_at <= $1', [now]);
      await client.query(
        'INSERT INTO oauth_requests (state_hash, workspace_id, context_json, expires_at, created_at) ' +
        'VALUES ($1, $2, $3, $4, $5)',
        [
          oauthStateHash(state),
          workspaceId,
          encryptConfiguration(context, this.configurationKey),
          expiresAt,
          now,
        ],
      );
    });
  }

  async consumeOAuthRequest(state: string): Promise<JsonObject | undefined> {
    const stateHash = oauthStateHash(state);
    return this.transaction(async (client) => {
      const row = await this.one(
        'SELECT context_json, expires_at FROM oauth_requests WHERE state_hash = $1 FOR UPDATE',
        [stateHash],
        client,
      );
      if (!row) return undefined;
      await client.query('DELETE FROM oauth_requests WHERE state_hash = $1', [stateHash]);
      const expiresAt = Date.parse(stringField(row, 'expires_at'));
      if (!Number.isFinite(expiresAt) || expiresAt <= Date.now()) return undefined;
      return decryptConfiguration(stringField(row, 'context_json'), this.configurationKey);
    });
  }

  async createTag(tag: Omit<TagResource, 'tagId'>): Promise<TagResource | undefined> {
    const resource: TagResource = { ...tag, tagId: randomUUID() };
    return this.transaction(async (client) => {
      const workspace = await this.one(
        'SELECT workspace_id FROM workspaces WHERE workspace_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [resource.workspaceId],
        client,
      );
      if (!workspace) return undefined;
      const row = await this.one(
        'SELECT COUNT(*) AS total FROM tags WHERE workspace_id = $1',
        [resource.workspaceId],
        client,
      );
      if (row && integerField(row, 'total') >= 100) return undefined;
      await client.query(
        'INSERT INTO tags (tag_id, workspace_id, name, color) VALUES ($1, $2, $3, $4)',
        [resource.tagId, resource.workspaceId, resource.name, resource.color],
      );
      return resource;
    });
  }

  async getTag(tagId: string): Promise<TagResource | undefined> {
    const row = await this.one('SELECT * FROM tags WHERE tag_id = $1', [tagId]);
    return row ? tagFromRow(row) : undefined;
  }

  async listTags(workspaceIds?: string[]): Promise<TagResource[]> {
    const parameters = workspaceIds?.length ? [workspaceIds] : [];
    const filter = parameters.length ? ' WHERE workspace_id = ANY($1)' : '';
    const rows = await this.rows(
      'SELECT * FROM tags' + filter + ' ORDER BY lower(name), tag_id',
      parameters,
    );
    return rows.map(tagFromRow);
  }

  async updateTag(tag: TagResource): Promise<TagResource | undefined> {
    const result = await this.query(
      'UPDATE tags SET name = $1, color = $2 WHERE tag_id = $3',
      [tag.name, tag.color, tag.tagId],
    );
    return result.rowCount === 1 ? this.getTag(tag.tagId) : undefined;
  }

  async deleteTag(tagId: string): Promise<boolean> {
    const result = await this.query('DELETE FROM tags WHERE tag_id = $1', [tagId]);
    return result.rowCount === 1;
  }

  async createConnectorDefinition(
    input: CreateConnectorDefinitionInput,
  ): Promise<ConnectorDefinitionResource> {
    const now = new Date().toISOString();
    const definition: ConnectorDefinitionResource = {
      id: randomUUID(),
      workspaceId: input.workspaceId,
      role: input.role,
      name: input.name,
      dockerRepository: input.dockerRepository,
      dockerImageTag: input.dockerImageTag,
      ...(input.documentationUrl === undefined ? {} : { documentationUrl: input.documentationUrl }),
      createdAt: now,
      updatedAt: now,
    };
    await this.query(
      'INSERT INTO connector_definitions ' +
      '(definition_id, workspace_id, role, name, docker_repository, docker_image_tag, documentation_url, created_at, updated_at) ' +
      'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)',
      [
        definition.id,
        definition.workspaceId,
        definition.role,
        definition.name,
        definition.dockerRepository,
        definition.dockerImageTag,
        definition.documentationUrl ?? null,
        definition.createdAt,
        definition.updatedAt,
      ],
    );
    return definition;
  }

  async getConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): Promise<ConnectorDefinitionResource | undefined> {
    const row = await this.one(
      'SELECT * FROM connector_definitions WHERE workspace_id = $1 AND role = $2 AND definition_id = $3',
      [workspaceId, role, definitionId],
    );
    return row ? connectorDefinitionFromRow(row) : undefined;
  }

  async updateConnectorDefinition(
    definition: ConnectorDefinitionResource,
  ): Promise<ConnectorDefinitionResource | undefined> {
    const result = await this.query(
      'UPDATE connector_definitions SET name = $1, docker_repository = $2, docker_image_tag = $3, ' +
      'documentation_url = $4, updated_at = $5 ' +
      'WHERE workspace_id = $6 AND role = $7 AND definition_id = $8',
      [
        definition.name,
        definition.dockerRepository,
        definition.dockerImageTag,
        definition.documentationUrl ?? null,
        definition.updatedAt,
        definition.workspaceId,
        definition.role,
        definition.id,
      ],
    );
    if (result.rowCount !== 1) return undefined;
    return this.getConnectorDefinition(definition.workspaceId, definition.role, definition.id);
  }

  async deleteConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): Promise<'deleted' | 'in-use' | 'missing'> {
    return this.transaction(async (client) => {
      const definition = await this.one(
        'SELECT definition_id FROM connector_definitions ' +
        'WHERE workspace_id = $1 AND role = $2 AND definition_id = $3 FOR UPDATE',
        [workspaceId, role, definitionId],
        client,
      );
      if (!definition) return 'missing';
      const table = role === 'source' ? 'sources' : 'destinations';
      const used = await this.one(
        'SELECT 1 FROM ' + table + ' WHERE connector_definition_id = $1 LIMIT 1',
        [definitionId],
        client,
      );
      if (used) return 'in-use';
      await client.query(
        'DELETE FROM connector_definitions WHERE workspace_id = $1 AND role = $2 AND definition_id = $3',
        [workspaceId, role, definitionId],
      );
      return 'deleted';
    });
  }

  async listConnectorDefinitions(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    limit: number,
    offset: number,
  ): Promise<Page<ConnectorDefinitionResource>> {
    return this.page(
      'connector_definitions',
      ['workspace_id = $1', 'role = $2'],
      [workspaceId, role],
      'ORDER BY created_at, definition_id',
      limit,
      offset,
      connectorDefinitionFromRow,
    );
  }

  async createDeclarativeSourceDefinition(
    input: CreateDeclarativeSourceDefinitionInput,
  ): Promise<DeclarativeSourceDefinitionResource> {
    const now = new Date().toISOString();
    const definition: DeclarativeSourceDefinitionResource = {
      id: randomUUID(),
      workspaceId: input.workspaceId,
      name: input.name,
      manifest: input.manifest,
      version: input.version ?? 0,
      createdAt: now,
      updatedAt: now,
    };
    await this.query(
      'INSERT INTO declarative_source_definitions ' +
      '(definition_id, workspace_id, name, manifest_json, version, created_at, updated_at) ' +
      'VALUES ($1, $2, $3, $4, $5, $6, $7)',
      [
        definition.id,
        definition.workspaceId,
        definition.name,
        encryptConfiguration(definition.manifest, this.configurationKey),
        definition.version,
        definition.createdAt,
        definition.updatedAt,
      ],
    );
    return definition;
  }

  async getDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): Promise<DeclarativeSourceDefinitionResource | undefined> {
    const row = await this.one(
      'SELECT * FROM declarative_source_definitions WHERE workspace_id = $1 AND definition_id = $2',
      [workspaceId, definitionId],
    );
    return row ? declarativeSourceDefinitionFromRow(row, this.configurationKey) : undefined;
  }

  async updateDeclarativeSourceDefinition(
    definition: DeclarativeSourceDefinitionResource,
  ): Promise<DeclarativeSourceDefinitionResource | undefined> {
    const result = await this.query(
      'UPDATE declarative_source_definitions SET name = $1, manifest_json = $2, version = $3, updated_at = $4 ' +
      'WHERE workspace_id = $5 AND definition_id = $6',
      [
        definition.name,
        encryptConfiguration(definition.manifest, this.configurationKey),
        definition.version,
        definition.updatedAt,
        definition.workspaceId,
        definition.id,
      ],
    );
    if (result.rowCount !== 1) return undefined;
    return this.getDeclarativeSourceDefinition(definition.workspaceId, definition.id);
  }

  async deleteDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): Promise<'deleted' | 'in-use' | 'missing'> {
    return this.transaction(async (client) => {
      const definition = await this.one(
        'SELECT definition_id FROM declarative_source_definitions ' +
        'WHERE workspace_id = $1 AND definition_id = $2 FOR UPDATE',
        [workspaceId, definitionId],
        client,
      );
      if (!definition) return 'missing';
      const used = await this.one(
        'SELECT 1 FROM sources WHERE declarative_source_definition_id = $1 LIMIT 1',
        [definitionId],
        client,
      );
      if (used) return 'in-use';
      await client.query(
        'DELETE FROM declarative_source_definitions WHERE workspace_id = $1 AND definition_id = $2',
        [workspaceId, definitionId],
      );
      return 'deleted';
    });
  }

  async listDeclarativeSourceDefinitions(
    workspaceId: string,
    limit: number,
    offset: number,
  ): Promise<Page<DeclarativeSourceDefinitionResource>> {
    return this.page(
      'declarative_source_definitions',
      ['workspace_id = $1'],
      [workspaceId],
      'ORDER BY created_at, definition_id',
      limit,
      offset,
      (row) => declarativeSourceDefinitionFromRow(row, this.configurationKey),
    );
  }

  async createSource(input: CreateSourceInput): Promise<SourceResource> {
    const resource: SourceResource = {
      sourceId: randomUUID(),
      name: input.name,
      sourceType: input.sourceType,
      workspaceId: input.workspaceId,
      configuration: input.configuration,
      connector: input.connector,
      createdAt: new Date().toISOString(),
    };
    const inserted = await this.query(
      'INSERT INTO sources ' +
      '(source_id, name, source_type, workspace_id, configuration_json, connector_json, ' +
      'connector_definition_id, declarative_source_definition_id, created_at) ' +
      'SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9 WHERE EXISTS ' +
      '(SELECT 1 FROM workspaces WHERE workspace_id = $4 AND deleted_at IS NULL FOR SHARE)',
      [
        resource.sourceId,
        resource.name,
        resource.sourceType,
        resource.workspaceId,
        encryptConfiguration(resource.configuration, this.configurationKey),
        JSON.stringify(resource.connector),
        resource.connector.kind === 'definition' ? resource.connector.definitionId : null,
        resource.connector.kind === 'declarative' ? resource.connector.definitionId : null,
        resource.createdAt,
      ],
    );
    if (inserted.rowCount !== 1) throw new WorkspaceUnavailableError();
    return resource;
  }

  async getSource(sourceId: string): Promise<SourceResource | undefined> {
    const row = await this.one('SELECT * FROM sources WHERE source_id = $1', [sourceId]);
    return row ? sourceFromRow(row, this.configurationKey) : undefined;
  }

  async updateSource(source: SourceResource): Promise<SourceResource> {
    return this.transaction(async (client) => {
      const workspace = await this.one(
        'SELECT 1 FROM workspaces WHERE workspace_id = $1 AND deleted_at IS NULL FOR SHARE',
        [source.workspaceId],
        client,
      );
      if (!workspace) throw new WorkspaceUnavailableError();
      const existingRow = await this.one(
        'SELECT * FROM sources WHERE source_id = $1 FOR UPDATE',
        [source.sourceId],
        client,
      );
      if (!existingRow) throw new Error('Source disappeared during update');
      const existing = sourceFromRow(existingRow, this.configurationKey);
      if (existing.workspaceId !== source.workspaceId) {
        const connection = await this.one(
          'SELECT 1 FROM connections WHERE source_id = $1 LIMIT 1',
          [source.sourceId],
          client,
        );
        if (connection) throw new SourceWorkspaceMoveConflictError();
      }
      const result = await client.query(
        'UPDATE sources SET name = $1, workspace_id = $2, configuration_json = $3 WHERE source_id = $4',
        [
          source.name,
          source.workspaceId,
          encryptConfiguration(source.configuration, this.configurationKey),
          source.sourceId,
        ],
      );
      if (result.rowCount !== 1) throw new Error('Source disappeared during update');
      const updated = await this.one('SELECT * FROM sources WHERE source_id = $1', [source.sourceId], client);
      if (!updated) throw new Error('Source disappeared after update');
      return sourceFromRow(updated, this.configurationKey);
    });
  }

  async updateSourceConfiguration(sourceId: string, configuration: JsonObject): Promise<SourceResource> {
    const result = await this.query(
      'UPDATE sources SET configuration_json = $1 WHERE source_id = $2',
      [encryptConfiguration(configuration, this.configurationKey), sourceId],
    );
    if (result.rowCount !== 1) throw new Error('Source disappeared during configuration update');
    const updated = await this.getSource(sourceId);
    if (!updated) throw new Error('Source disappeared after configuration update');
    return updated;
  }

  async listSources(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<SourceResource>> {
    const values: unknown[] = [];
    const filters: string[] = [];
    if (workspaceIds?.length) {
      values.push(workspaceIds);
      filters.push('workspace_id = ANY($' + values.length + ')');
    }
    if (!includeDeleted) filters.push('deleted_at IS NULL');
    return this.page(
      'sources',
      filters,
      values,
      'ORDER BY created_at, source_id',
      limit,
      offset,
      (row) => sourceFromRow(row, this.configurationKey),
    );
  }

  async deleteSource(sourceId: string): Promise<ActorDeletionResult> {
    return this.deleteActorAndConnections('sources', 'source_id', sourceId);
  }

  async createDestination(input: CreateDestinationInput): Promise<DestinationResource> {
    const resource: DestinationResource = {
      destinationId: randomUUID(),
      name: input.name,
      destinationType: input.destinationType,
      workspaceId: input.workspaceId,
      configuration: input.configuration,
      connector: input.connector,
      createdAt: new Date().toISOString(),
    };
    const inserted = await this.query(
      'INSERT INTO destinations ' +
      '(destination_id, name, destination_type, workspace_id, configuration_json, connector_json, ' +
      'connector_definition_id, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, $8 WHERE EXISTS ' +
      '(SELECT 1 FROM workspaces WHERE workspace_id = $4 AND deleted_at IS NULL FOR SHARE)',
      [
        resource.destinationId,
        resource.name,
        resource.destinationType,
        resource.workspaceId,
        encryptConfiguration(resource.configuration, this.configurationKey),
        JSON.stringify(resource.connector),
        resource.connector.kind === 'definition' ? resource.connector.definitionId : null,
        resource.createdAt,
      ],
    );
    if (inserted.rowCount !== 1) throw new WorkspaceUnavailableError();
    return resource;
  }

  async getDestination(destinationId: string): Promise<DestinationResource | undefined> {
    const row = await this.one('SELECT * FROM destinations WHERE destination_id = $1', [destinationId]);
    return row ? destinationFromRow(row, this.configurationKey) : undefined;
  }

  async updateDestination(destination: DestinationResource): Promise<DestinationResource> {
    const result = await this.query(
      'UPDATE destinations SET name = $1, configuration_json = $2 WHERE destination_id = $3',
      [
        destination.name,
        encryptConfiguration(destination.configuration, this.configurationKey),
        destination.destinationId,
      ],
    );
    if (result.rowCount !== 1) throw new Error('Destination disappeared during update');
    const updated = await this.getDestination(destination.destinationId);
    if (!updated) throw new Error('Destination disappeared after update');
    return updated;
  }

  async updateDestinationConfiguration(
    destinationId: string,
    configuration: JsonObject,
  ): Promise<DestinationResource> {
    const result = await this.query(
      'UPDATE destinations SET configuration_json = $1 WHERE destination_id = $2',
      [encryptConfiguration(configuration, this.configurationKey), destinationId],
    );
    if (result.rowCount !== 1) throw new Error('Destination disappeared during configuration update');
    const updated = await this.getDestination(destinationId);
    if (!updated) throw new Error('Destination disappeared after update');
    return updated;
  }

  async listDestinations(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<DestinationResource>> {
    const values: unknown[] = [];
    const filters: string[] = [];
    if (workspaceIds?.length) {
      values.push(workspaceIds);
      filters.push('workspace_id = ANY($' + values.length + ')');
    }
    if (!includeDeleted) filters.push('deleted_at IS NULL');
    return this.page(
      'destinations',
      filters,
      values,
      'ORDER BY created_at, destination_id',
      limit,
      offset,
      (row) => destinationFromRow(row, this.configurationKey),
    );
  }

  async deleteDestination(destinationId: string): Promise<ActorDeletionResult> {
    return this.deleteActorAndConnections('destinations', 'destination_id', destinationId);
  }

  async createSecret(workspaceId: string, value: string, previousCoordinate?: string): Promise<string> {
    let secretId: string = randomUUID();
    let version = 1;
    const prefix = 'airbyte_workspace_' + workspaceId + '_secret_';
    if (previousCoordinate?.startsWith(prefix)) {
      const match = /^([0-9a-f-]+)_v(\d+)$/u.exec(previousCoordinate.slice(prefix.length));
      if (match) {
        secretId = match[1] ?? secretId;
        version = Number(match[2]) + 1;
      }
    }
    const encrypted = encryptConfiguration({ value }, this.configurationKey);
    while (Number.isSafeInteger(version)) {
      const coordinate = prefix + secretId + '_v' + version;
      const inserted = await this.query(
        'INSERT INTO airbyte_secrets (secret_coordinate, workspace_id, secret_json, created_at) ' +
        'VALUES ($1, $2, $3, $4) ON CONFLICT (secret_coordinate) DO NOTHING',
        [coordinate, workspaceId, encrypted, new Date().toISOString()],
      );
      if (inserted.rowCount === 1) return coordinate;
      version += 1;
    }
    throw new Error('Secret version limit exceeded');
  }

  async getSecret(workspaceId: string, coordinate: string): Promise<string | undefined> {
    const row = await this.one(
      'SELECT workspace_id, secret_json FROM airbyte_secrets WHERE secret_coordinate = $1',
      [coordinate],
    );
    if (!row || stringField(row, 'workspace_id') !== workspaceId) return undefined;
    const value = decryptConfiguration(stringField(row, 'secret_json'), this.configurationKey).value;
    return typeof value === 'string' ? value : undefined;
  }

  async deleteSecret(coordinate: string): Promise<void> {
    await this.query('DELETE FROM airbyte_secrets WHERE secret_coordinate = $1', [coordinate]);
  }

  async createConnection(input: CreateConnectionInput): Promise<ConnectionResource> {
    const now = new Date().toISOString();
    const resource: ConnectionResource = {
      connectionId: randomUUID(),
      name: input.name,
      sourceId: input.sourceId,
      destinationId: input.destinationId,
      workspaceId: input.workspaceId,
      tags: [],
      schedule: input.schedule,
      namespaceDefinition: input.namespaceDefinition ?? 'destination',
      ...(input.namespaceFormat === undefined ? {} : { namespaceFormat: input.namespaceFormat }),
      prefix: input.prefix ?? '',
      schemaChangePolicy: input.schemaChangePolicy ?? 'propagate_all',
      ...(input.nextRunAt === undefined ? {} : { nextRunAt: input.nextRunAt }),
      status: input.status ?? 'active',
      ...(input.catalog === undefined ? {} : { catalog: input.catalog }),
      ...(input.configurations === undefined ? {} : { configurations: input.configurations }),
      ...(input.sourceCatalog === undefined ? {} : { sourceCatalog: input.sourceCatalog }),
      createdAt: now,
      updatedAt: now,
    };
    await this.transaction(async (client) => {
      const workspace = await this.one(
        'SELECT 1 FROM workspaces WHERE workspace_id = $1 AND deleted_at IS NULL FOR SHARE',
        [resource.workspaceId],
        client,
      );
      if (!workspace) throw new ConnectionDependencyUnavailableError('Workspace');
      const source = await this.one(
        'SELECT workspace_id FROM sources WHERE source_id = $1 AND deleted_at IS NULL FOR SHARE',
        [resource.sourceId],
        client,
      );
      if (!source) throw new ConnectionDependencyUnavailableError('Source');
      const destination = await this.one(
        'SELECT workspace_id FROM destinations WHERE destination_id = $1 AND deleted_at IS NULL FOR SHARE',
        [resource.destinationId],
        client,
      );
      if (!destination) throw new ConnectionDependencyUnavailableError('Destination');
      if (stringField(source, 'workspace_id') !== resource.workspaceId
        || stringField(destination, 'workspace_id') !== resource.workspaceId) {
        throw new ConnectionWorkspaceConflictError();
      }
      await client.query(
        'INSERT INTO connections (connection_id, name, source_id, destination_id, workspace_id, ' +
        'schedule_type, schedule_json, next_run_at, status, schema_change_policy, namespace_definition, ' +
        'namespace_format, prefix, catalog_json, configurations_json, source_catalog_json, ' +
        'pending_source_catalog_json, created_at, updated_at) ' +
        'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)',
        [
          resource.connectionId,
          resource.name,
          resource.sourceId,
          resource.destinationId,
          resource.workspaceId,
          resource.schedule.scheduleType,
          JSON.stringify(resource.schedule),
          resource.nextRunAt ?? null,
          resource.status,
          resource.schemaChangePolicy,
          resource.namespaceDefinition,
          resource.namespaceFormat ?? null,
          resource.prefix,
          resource.catalog === undefined
            ? null
            : encryptConfiguration(resource.catalog as unknown as JsonObject, this.configurationKey),
          resource.configurations === undefined
            ? null
            : encryptConfiguration(resource.configurations, this.configurationKey),
          resource.sourceCatalog === undefined
            ? null
            : encryptConfiguration(resource.sourceCatalog as unknown as JsonObject, this.configurationKey),
          null,
          resource.createdAt,
          resource.updatedAt,
        ],
      );
      await this.replaceConnectionTags(
        resource.connectionId,
        resource.workspaceId,
        input.tagIds ?? [],
        client,
      );
    });
    return await this.getConnection(resource.connectionId) ?? resource;
  }

  async getConnection(connectionId: string): Promise<ConnectionResource | undefined> {
    const row = await this.one(
      'SELECT * FROM connections WHERE connection_id = $1 AND deleted_at IS NULL',
      [connectionId],
    );
    if (!row) return undefined;
    const connection = connectionFromRow(row, this.configurationKey);
    connection.tags = await this.connectionTagsByConnection(connectionId);
    return connection;
  }

  async getConnectionState(connectionId: string): Promise<AirbyteStateMessage[] | undefined> {
    const row = await this.one('SELECT state_json FROM connection_states WHERE connection_id = $1', [connectionId]);
    return row ? decodeConnectionState(decryptConfiguration(stringField(row, 'state_json'), this.configurationKey)) : undefined;
  }

  async saveConnectionState(connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference): Promise<void> {
    await this.writeConnectionState(connectionId, states, false, attempt);
  }

  async initializeConnectionState(
    connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference,
  ): Promise<AirbyteStateMessage[]> {
    return this.writeConnectionState(connectionId, states, true, attempt);
  }

  private async writeConnectionState(
    connectionId: string,
    states: AirbyteStateMessage[],
    initialize: boolean,
    attempt?: JobAttemptReference,
  ): Promise<AirbyteStateMessage[]> {
    return this.transaction(async (client) => {
      if (attempt !== undefined) {
        const job = await client.query(
          "SELECT 1 FROM jobs WHERE job_id = $1 AND connection_id = $2 AND status = 'running' FOR UPDATE",
          [attempt.jobId, connectionId],
        );
        const activeAttempt = job.rowCount === 0 ? undefined : await client.query(
          "SELECT 1 FROM job_attempts WHERE job_id = $1 AND attempt_number = $2 AND status = 'running' FOR UPDATE",
          [attempt.jobId, attempt.attemptNumber],
        );
        if (job.rowCount !== 1 || activeAttempt?.rowCount !== 1) {
          throw new Error('The job attempt is no longer running; its checkpoint was not saved');
        }
      }
      const connection = await this.one(
        'SELECT 1 FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId],
        client,
      );
      if (!connection) throw new Error('Connection was not found while saving its state');
      await client.query(
        'INSERT INTO connection_states (connection_id, state_json) VALUES ($1, $2) ' +
        'ON CONFLICT (connection_id) ' + (initialize ? 'DO NOTHING' : 'DO UPDATE SET state_json = EXCLUDED.state_json'),
        [connectionId, encryptConfiguration({ states } as unknown as JsonObject, this.configurationKey)],
      );
      if (!initialize) return states;
      const row = await this.one(
        'SELECT state_json FROM connection_states WHERE connection_id = $1',
        [connectionId],
        client,
      );
      if (!row) throw new Error('Connection state disappeared while saving');
      return decodeConnectionState(decryptConfiguration(stringField(row, 'state_json'), this.configurationKey));
    });
  }

  async updateConnection(connection: ConnectionResource, expected?: ConnectionResource): Promise<ConnectionResource> {
    await this.transaction(async (client) => {
      await this.checkConnectionSnapshot(connection.connectionId, expected, client);
      await this.persistConnection(connection, client);
      await this.replaceConnectionTags(
        connection.connectionId,
        connection.workspaceId,
        connection.tags.map((tag) => tag.tagId),
        client,
      );
    });
    const updated = await this.getConnection(connection.connectionId);
    if (!updated) throw new Error('Connection disappeared after update');
    return updated;
  }

  async updateConnectionWithNotification(
    connection: ConnectionResource,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    expected?: ConnectionResource,
  ): Promise<ConnectionResource> {
    await this.transaction(async (client) => {
      await this.checkConnectionSnapshot(connection.connectionId, expected, client);
      await this.persistConnection(connection, client);
      await this.replaceConnectionTags(
        connection.connectionId,
        connection.workspaceId,
        connection.tags.map((tag) => tag.tagId),
        client,
      );
      await this.enqueueConnectionWebhook(connection.connectionId, eventType, details, client);
    });
    const updated = await this.getConnection(connection.connectionId);
    if (!updated) throw new Error('Connection disappeared after update');
    return updated;
  }

  async prepareSyncJobCatalog(
    jobId: string,
    catalog: ConfiguredAirbyteCatalog,
    configurations: ConnectionConfigurations,
    sourceCatalog: AirbyteCatalog,
    pendingSourceCatalog?: AirbyteCatalog,
    notification?: { eventType: WorkspaceWebhookEventType; details: JsonObject },
    expected?: ConnectionResource,
  ): Promise<ConfiguredAirbyteCatalog> {
    return this.transaction(async (client) => {
      const job = await this.one(
        'SELECT connection_id, job_type, status FROM jobs WHERE job_id = $1 FOR UPDATE',
        [jobId],
        client,
      );
      if (!job || stringField(job, 'job_type') !== 'sync' || stringField(job, 'status') !== 'running') {
        throw new Error('Sync job is no longer running');
      }
      const connectionId = stringField(job, 'connection_id');
      const row = await this.one(
        'SELECT * FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId],
        client,
      );
      if (!row) throw new Error('Connection disappeared while preparing its sync catalog');
      await this.checkConnectionSnapshot(connectionId, expected, client, row);
      const previousCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(
        row,
        'catalog_json',
        this.configurationKey,
      );
      const preservedCatalog = preserveCatalogGenerationMetadata(catalog, previousCatalog);
      const generations = nullableJsonField<StreamGenerationMap>(row, 'stream_generations_json') ?? {};
      const syncId = Math.max(
        integerField(row, 'sync_id'),
        previousCatalog === undefined ? 0 : maximumSyncId(previousCatalog),
      ) + 1;
      const prepared = prepareSyncCatalog(preservedCatalog, generations, syncId);
      const now = new Date().toISOString();
      await client.query(
        'UPDATE connections SET catalog_json = $1, configurations_json = $2, source_catalog_json = $3, ' +
        'pending_source_catalog_json = $4, sync_id = $5, stream_generations_json = $6, updated_at = $7 ' +
        'WHERE connection_id = $8',
        [
          encryptConfiguration(preservedCatalog as unknown as JsonObject, this.configurationKey),
          encryptConfiguration(configurations, this.configurationKey),
          encryptConfiguration(sourceCatalog as unknown as JsonObject, this.configurationKey),
          pendingSourceCatalog === undefined
            ? null
            : encryptConfiguration(pendingSourceCatalog as unknown as JsonObject, this.configurationKey),
          syncId,
          JSON.stringify(generations),
          now,
          connectionId,
        ],
      );
      const jobUpdate = await client.query(
        'UPDATE jobs SET catalog_json = $1, updated_at = $2 WHERE job_id = $3 AND status = $4',
        [encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey), now, jobId, 'running'],
      );
      if (jobUpdate.rowCount !== 1) throw new Error('Sync job is no longer running');
      if (notification) {
        await this.enqueueConnectionWebhook(
          connectionId,
          notification.eventType,
          notification.details,
          client,
        );
      }
      return prepared.catalog;
    });
  }

  async deleteConnection(connectionId: string): Promise<'deleted' | 'busy' | 'missing'> {
    return this.transaction(async (client) => {
      const connection = await this.one(
        'SELECT connection_id FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId],
        client,
      );
      if (!connection) return 'missing';
      const activeJob = await this.one(
        'SELECT 1 FROM jobs WHERE connection_id = $1 AND (status IN ($2, $3) OR ' +
        '(status = $4 AND next_attempt_at IS NOT NULL)) LIMIT 1',
        [connectionId, 'pending', 'running', 'incomplete'],
        client,
      );
      if (activeJob) return 'busy';
      const deletedAt = new Date().toISOString();
      const result = await client.query(
        'UPDATE connections SET deleted_at = $1, next_run_at = NULL, updated_at = $2 ' +
        'WHERE connection_id = $3 AND deleted_at IS NULL',
        [deletedAt, deletedAt, connectionId],
      );
      if (result.rowCount === 1) {
        await client.query('DELETE FROM connection_states WHERE connection_id = $1', [connectionId]);
      }
      return result.rowCount === 1 ? 'deleted' : 'missing';
    });
  }

  async listConnections(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Promise<Page<ConnectionResource>> {
    const values: unknown[] = [];
    const filters: string[] = [];
    if (workspaceIds?.length) {
      values.push(workspaceIds);
      filters.push('workspace_id = ANY($' + values.length + ')');
    }
    if (!includeDeleted) filters.push('deleted_at IS NULL');
    const page = await this.page(
      'connections',
      filters,
      values,
      'ORDER BY created_at, connection_id',
      limit,
      offset,
      (row) => connectionFromRow(row, this.configurationKey),
    );
    const tags = await this.connectionTagsByConnections(page.data.map((connection) => connection.connectionId));
    return {
      ...page,
      data: page.data.map((connection) => ({
        ...connection,
        tags: tags.get(connection.connectionId) ?? [],
      })),
    };
  }

  private async persistConnection(connection: ConnectionResource, client: PoolClient): Promise<void> {
    const result = await client.query(
      'UPDATE connections SET name = $1, schedule_type = $2, schedule_json = $3, next_run_at = $4, ' +
      'status = $5, schema_change_policy = $6, namespace_definition = $7, namespace_format = $8, prefix = $9, ' +
      'catalog_json = $10, configurations_json = $11, source_catalog_json = $12, ' +
      'pending_source_catalog_json = $13, updated_at = $14, mapping_refresh_required = $16, ' +
      'schedule_exhausted = CASE WHEN schedule_json <> $3 OR $4::text IS NOT NULL THEN 0 ELSE schedule_exhausted END ' +
      'WHERE connection_id = $15',
      [
        connection.name,
        connection.schedule.scheduleType,
        JSON.stringify(connection.schedule),
        connection.nextRunAt ?? null,
        connection.status,
        connection.schemaChangePolicy,
        connection.namespaceDefinition,
        connection.namespaceFormat ?? null,
        connection.prefix,
        connection.catalog === undefined
          ? null
          : encryptConfiguration(connection.catalog as unknown as JsonObject, this.configurationKey),
        connection.configurations === undefined
          ? null
          : encryptConfiguration(connection.configurations, this.configurationKey),
        connection.sourceCatalog === undefined
          ? null
          : encryptConfiguration(connection.sourceCatalog as unknown as JsonObject, this.configurationKey),
        connection.pendingSourceCatalog === undefined
          ? null
          : encryptConfiguration(connection.pendingSourceCatalog as unknown as JsonObject, this.configurationKey),
        connection.updatedAt,
        connection.connectionId,
        mappingRefreshBlocksSync(connection.catalog) ? 1 : 0,
      ],
    );
    if (result.rowCount !== 1) throw new Error('Connection disappeared during update');
  }

  private async replaceConnectionTags(
    connectionId: string,
    workspaceId: string,
    tagIds: string[],
    client: PoolClient,
  ): Promise<void> {
    await client.query('DELETE FROM connection_tags WHERE connection_id = $1', [connectionId]);
    for (const tagId of tagIds) {
      await client.query(
        'INSERT INTO connection_tags (connection_id, tag_id, workspace_id) VALUES ($1, $2, $3)',
        [connectionId, tagId, workspaceId],
      );
    }
  }

  private async checkConnectionSnapshot(
    connectionId: string,
    expected: ConnectionResource | undefined,
    client: PoolClient,
    lockedRow?: PgRow,
  ): Promise<void> {
    if (!expected) return;
    const row = lockedRow ?? await this.one(
      'SELECT * FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
      [connectionId],
      client,
    );
    if (!row) {
      assertConnectionSnapshot(undefined, expected);
      return;
    }
    const current = connectionFromRow(row, this.configurationKey);
    const tags = await client.query(
      'SELECT tags.* FROM tags JOIN connection_tags ON connection_tags.tag_id = tags.tag_id ' +
      'WHERE connection_tags.connection_id = $1 ORDER BY lower(tags.name), tags.tag_id',
      [connectionId],
    );
    current.tags = tags.rows.map(tagFromRow);
    assertConnectionSnapshot(current, expected);
  }

  private async connectionTagsByConnection(connectionId: string): Promise<TagResource[]> {
    const result = await this.rows(
      'SELECT tags.* FROM tags JOIN connection_tags ON connection_tags.tag_id = tags.tag_id ' +
      'WHERE connection_tags.connection_id = $1 ORDER BY lower(tags.name), tags.tag_id',
      [connectionId],
    );
    return result.map(tagFromRow);
  }

  private async connectionTagsByConnections(connectionIds: string[]): Promise<Map<string, TagResource[]>> {
    const result = new Map<string, TagResource[]>();
    if (connectionIds.length === 0) return result;
    const rows = await this.rows(
      'SELECT connection_tags.connection_id AS assigned_connection_id, tags.* ' +
      'FROM tags JOIN connection_tags ON connection_tags.tag_id = tags.tag_id ' +
      'WHERE connection_tags.connection_id = ANY($1) ORDER BY lower(tags.name), tags.tag_id',
      [connectionIds],
    );
    for (const row of rows) {
      const connectionId = stringField(row, 'assigned_connection_id');
      const tags = result.get(connectionId) ?? [];
      tags.push(tagFromRow(row));
      result.set(connectionId, tags);
    }
    return result;
  }

  private async enqueueConnectionWebhook(
    connectionId: string,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    client: PoolClient,
  ): Promise<void> {
    const context = await this.one(
      'SELECT w.workspace_id, w.name AS workspace_name, w.notifications_json, ' +
      'c.connection_id, c.name AS connection_name, s.source_id, s.name AS source_name, ' +
      'd.destination_id, d.name AS destination_name ' +
      'FROM connections AS c JOIN workspaces AS w ON w.workspace_id = c.workspace_id ' +
      'JOIN sources AS s ON s.source_id = c.source_id ' +
      'JOIN destinations AS d ON d.destination_id = c.destination_id ' +
      'WHERE c.connection_id = $1 AND c.deleted_at IS NULL',
      [connectionId],
      client,
    );
    if (context) await this.enqueueConfiguredWebhook(context, eventType, details, client);
  }

  private async enqueueJobWebhook(
    jobId: string,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    client: PoolClient,
  ): Promise<void> {
    const job = await this.one('SELECT connection_id FROM jobs WHERE job_id = $1', [jobId], client);
    if (job) {
      await this.enqueueConnectionWebhook(stringField(job, 'connection_id'), eventType, details, client);
    }
  }

  private async enqueueConfiguredWebhook(
    context: PgRow,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    client: PoolClient,
  ): Promise<void> {
    const notifications = nullableEncryptedJsonField<JsonObject>(
      context,
      'notifications_json',
      this.configurationKey,
    );
    const eventSettings = notifications?.[eventType];
    if (!isJsonObject(eventSettings) || !isJsonObject(eventSettings.webhook)) return;
    const webhook = eventSettings.webhook;
    if (webhook.enabled !== true || typeof webhook.url !== 'string') return;
    const url = webhook.url.trim();
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(url);
    } catch {
      return;
    }
    if ((parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:')
      || parsedUrl.username !== '' || parsedUrl.password !== '') return;

    const connectionName = stringField(context, 'connection_name');
    const text = eventType === 'success'
      ? `Sync succeeded for connection "${connectionName}".`
      : eventType === 'failure'
        ? `Sync failed for connection "${connectionName}".`
        : eventType === 'connection_update'
          ? `Connection "${connectionName}" schema was updated.`
          : `Connection "${connectionName}" schema update requires action.`;
    const payload: JsonObject = {
      notificationType: eventType,
      text,
      data: {
        workspace: {
          id: stringField(context, 'workspace_id'),
          name: stringField(context, 'workspace_name'),
        },
        connection: {
          id: stringField(context, 'connection_id'),
          name: connectionName,
        },
        source: {
          id: stringField(context, 'source_id'),
          name: stringField(context, 'source_name'),
        },
        destination: {
          id: stringField(context, 'destination_id'),
          name: stringField(context, 'destination_name'),
        },
        ...details,
      },
    };
    const now = new Date().toISOString();
    await client.query(
      'INSERT INTO webhook_deliveries ' +
      '(delivery_id, workspace_id, event_type, status, delivery_json, attempt_count, ' +
      'next_attempt_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8)',
      [
        randomUUID(),
        stringField(context, 'workspace_id'),
        eventType,
        'pending',
        encryptConfiguration({ url, payload }, this.configurationKey),
        now,
        now,
        now,
      ],
    );
  }

  private async deleteActorAndConnections(
    table: 'sources' | 'destinations',
    actorIdColumn: 'source_id' | 'destination_id',
    actorId: string,
  ): Promise<ActorDeletionResult> {
    return this.transaction(async (client) => {
      const actor = await this.one(
        'SELECT deleted_at FROM ' + table + ' WHERE ' + actorIdColumn + ' = $1 FOR UPDATE',
        [actorId],
        client,
      );
      if (!actor || nullableStringField(actor, 'deleted_at') !== undefined) {
        return { status: 'missing', connectionIds: [] };
      }
      const connections = await client.query(
        'SELECT connection_id FROM connections WHERE ' + actorIdColumn + ' = $1 AND deleted_at IS NULL FOR UPDATE',
        [actorId],
      );
      const connectionIds = connections.rows.map((row) => stringField(row, 'connection_id'));
      if (connectionIds.length > 0) {
        const activeJob = await this.one(
          'SELECT 1 FROM jobs WHERE connection_id = ANY($1) AND (status IN ($2, $3) ' +
          'OR (status = $4 AND next_attempt_at IS NOT NULL)) LIMIT 1',
          [connectionIds, 'pending', 'running', 'incomplete'],
          client,
        );
        if (activeJob) return { status: 'busy', connectionIds: [] };
      }
      const deletedAt = new Date().toISOString();
      if (connectionIds.length > 0) {
        await client.query('DELETE FROM connection_states WHERE connection_id = ANY($1)', [connectionIds]);
        await client.query(
          'UPDATE connections SET deleted_at = $1, next_run_at = NULL, updated_at = $2 ' +
          'WHERE ' + actorIdColumn + ' = $3 AND deleted_at IS NULL',
          [deletedAt, deletedAt, actorId],
        );
      }
      const actorUpdate = await client.query(
        'UPDATE ' + table + ' SET deleted_at = $1 WHERE ' + actorIdColumn + ' = $2 AND deleted_at IS NULL',
        [deletedAt, actorId],
      );
      if (actorUpdate.rowCount !== 1) return { status: 'missing', connectionIds: [] };
      return { status: 'deleted', connectionIds };
    });
  }

  async createJob(
    connectionId: string,
    jobType: JobResource['jobType'] = 'sync',
    streamDescriptors?: StreamDescriptor[],
    refreshMode?: JobResource['refreshMode'],
    triggeredBy: JobResource['triggeredBy'] = 'manual',
  ): Promise<JobResource> {
    const now = new Date().toISOString();
    const resource: JobResource = {
      jobId: randomUUID(),
      connectionId,
      jobType,
      ...(streamDescriptors === undefined ? {} : { streamDescriptors }),
      ...(refreshMode === undefined ? {} : { refreshMode }),
      triggeredBy,
      status: 'pending',
      createdAt: now,
      updatedAt: now,
      attempts: [],
    };
    await this.transaction(async (client) => {
      const connection = await this.one(
        'SELECT connection_id FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId],
        client,
      );
      if (!connection) throw new ConnectionUnavailableError();
      await client.query(
        'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at, ' +
        'stream_descriptors_json, refresh_mode) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)',
        [
          resource.jobId,
          resource.connectionId,
          resource.jobType,
          resource.status,
          resource.triggeredBy,
          now,
          now,
          streamDescriptors === undefined ? null : JSON.stringify(streamDescriptors),
          refreshMode ?? null,
        ],
      );
    });
    return resource;
  }

  async getJob(jobId: string): Promise<JobResource | undefined> {
    const row = await this.one('SELECT * FROM jobs WHERE job_id = $1', [jobId]);
    return row
      ? { ...jobFromRow(row, this.configurationKey), attempts: await this.listJobAttempts(jobId) }
      : undefined;
  }

  async getJobCatalog(jobId: string): Promise<ConfiguredAirbyteCatalog | undefined> {
    const row = await this.one('SELECT catalog_json FROM jobs WHERE job_id = $1', [jobId]);
    return row
      ? nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey)
      : undefined;
  }

  async activateJobGenerations(jobId: string): Promise<void> {
    await this.transaction(async (client) => {
      const job = await this.one(
        "SELECT connection_id, job_type, catalog_json, stream_descriptors_json FROM jobs " +
        "WHERE job_id = $1 AND status = 'running' AND cancel_requested_at IS NULL FOR UPDATE",
        [jobId], client,
      );
      const type = job === undefined ? undefined : stringField(job, 'job_type');
      if (!job || (type !== 'sync' && type !== 'clear' && type !== 'reset' && type !== 'refresh')) {
        throw new Error('Job is no longer available to activate its generations');
      }
      const jobCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(job, 'catalog_json', this.configurationKey);
      if (!jobCatalog) throw new Error('Job does not have a prepared catalog');
      const connectionId = stringField(job, 'connection_id');
      const row = await this.one(
        'SELECT catalog_json, stream_generations_json FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId], client,
      );
      const catalog = row && nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
      if (!row || !catalog) throw new Error('Connection disappeared while activating job generations');
      const prepared = activateJobCatalogGenerations(
        catalog, nullableJsonField<StreamGenerationMap>(row, 'stream_generations_json') ?? {},
        jobCatalog, type, nullableJsonField<StreamDescriptor[]>(job, 'stream_descriptors_json'),
      );
      await client.query(
        'UPDATE connections SET catalog_json = $1, stream_generations_json = $2 WHERE connection_id = $3',
        [encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey),
          JSON.stringify(prepared.generations), connectionId],
      );
    });
  }

  async isJobStateResetComplete(jobId: string): Promise<boolean> {
    const row = await this.one(
      'SELECT state_reset_complete FROM jobs WHERE job_id = $1 AND job_type IN ($2, $3)',
      [jobId, 'sync', 'refresh'],
    );
    return row !== undefined && integerField(row, 'state_reset_complete') === 1;
  }

  async markJobStateResetComplete(jobId: string): Promise<void> {
    const result = await this.query(
      'UPDATE jobs SET state_reset_complete = 1 WHERE job_id = $1 AND job_type IN ($2, $3)',
      [jobId, 'sync', 'refresh'],
    );
    if (result.rowCount !== 1) throw new Error('Sync job was not found while saving its state reset');
  }

  async listJobs(filter: JobListFilter, limit: number, offset: number): Promise<Page<JobResource>> {
    const clauses: string[] = [];
    const parameters: unknown[] = [];
    const add = (sql: (position: number) => string, value: unknown) => {
      parameters.push(value);
      clauses.push(sql(parameters.length));
    };
    if (filter.connectionId) add((position) => 'connection_id = $' + position, filter.connectionId);
    if (!filter.connectionId && filter.workspaceIds?.length) {
      add(
        (position) => 'connection_id IN (SELECT connection_id FROM connections WHERE workspace_id = ANY($' + position + '))',
        filter.workspaceIds,
      );
    }
    if (filter.jobType === 'reset') {
      clauses.push("job_type IN ('reset', 'clear')");
    } else if (filter.jobType) {
      add((position) => 'job_type = $' + position, filter.jobType);
    }
    if (filter.status) add((position) => 'status = $' + position, filter.status);
    if (filter.createdAtStart) add((position) => 'created_at >= $' + position, filter.createdAtStart);
    if (filter.createdAtEnd) add((position) => 'created_at <= $' + position, filter.createdAtEnd);
    if (filter.updatedAtStart) add((position) => 'updated_at >= $' + position, filter.updatedAtStart);
    if (filter.updatedAtEnd) add((position) => 'updated_at <= $' + position, filter.updatedAtEnd);
    const orderColumn = filter.orderBy?.field === 'updatedAt' ? 'updated_at' : 'created_at';
    const orderDirection = filter.orderBy?.direction ?? 'DESC';
    return this.page(
      'jobs',
      clauses,
      parameters,
      'ORDER BY ' + orderColumn + ' ' + orderDirection + ', job_id',
      limit,
      offset,
      (row) => jobFromRow(row, this.configurationKey),
    );
  }

  async listJobEvents(jobId: string, limit: number, offset: number): Promise<Page<JobEvent>> {
    const rows = await this.rows(
      'SELECT * FROM job_events WHERE job_id = $1 ORDER BY sequence LIMIT $2 OFFSET $3',
      [jobId, limit, offset],
    );
    const total = await this.one('SELECT COUNT(*) AS total FROM job_events WHERE job_id = $1', [jobId]);
    return {
      data: rows.map(eventFromRow),
      total: total ? integerField(total, 'total') : 0,
      limit,
      offset,
    };
  }

  async listJobAttempts(jobId: string): Promise<JobAttemptResource[]> {
    const rows = await this.rows(
      'SELECT * FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number',
      [jobId],
    );
    return rows.map(jobAttemptFromRow);
  }

  async getOperationalMetrics(): Promise<ControlPlaneMetricsSnapshot> {
    const jobsByStatus = statusCounts<JobStatus>(
      await this.rows('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status'),
      ['pending', 'running', 'succeeded', 'failed', 'incomplete', 'cancelled'],
    );
    const attemptsByStatus = statusCounts<JobAttemptResource['status']>(
      await this.rows('SELECT status, COUNT(*) AS count FROM job_attempts GROUP BY status'),
      ['running', 'succeeded', 'failed', 'cancelled'],
    );
    const connectionsByStatus = statusCounts<ConnectionResource['status']>(
      await this.rows(
        'SELECT status, COUNT(*) AS count FROM connections WHERE deleted_at IS NULL GROUP BY status',
      ),
      ['active', 'inactive', 'deprecated'],
    );
    const now = new Date().toISOString();
    const queue = await this.one(
      'SELECT COALESCE(SUM(CASE WHEN status = $1 OR (status = $2 AND next_attempt_at IS NOT NULL ' +
      'AND next_attempt_at <= $3) THEN 1 ELSE 0 END), 0) AS queued_jobs, ' +
      'COALESCE(SUM(CASE WHEN status = $2 AND next_attempt_at > $3 THEN 1 ELSE 0 END), 0) ' +
      'AS retry_waiting_jobs, MIN(CASE WHEN status = $1 OR (status = $2 AND next_attempt_at IS NOT NULL ' +
      'AND next_attempt_at <= $3) THEN created_at ELSE NULL END) AS oldest_queued_at FROM jobs',
      ['pending', 'incomplete', now],
    );
    const progress = await this.one(
      'SELECT COALESCE(SUM(records_read), 0) AS records_read, ' +
      'COALESCE(SUM(records_passed_to_destination), 0) AS records_passed_to_destination, ' +
      'COALESCE(SUM(records_committed), 0) AS records_committed, ' +
      'COALESCE(SUM(records_rejected), 0) AS records_rejected, ' +
      'COALESCE(SUM(checkpoints_committed), 0) AS checkpoints_committed, ' +
      "COALESCE(SUM(CASE WHEN record_counts_scope = 'checkpointed' THEN 1 ELSE 0 END), 0) " +
      'AS checkpointed_record_count_attempts FROM job_attempts',
    );
    const webhookDeliveriesByStatus = statusCounts<'pending' | 'sending' | 'delivered' | 'failed'>(
      await this.rows('SELECT status, COUNT(*) AS count FROM webhook_deliveries GROUP BY status'),
      ['pending', 'sending', 'delivered', 'failed'],
    );
    if (!queue || !progress) throw new Error('Could not collect control-plane metrics');
    const oldestQueuedAt = nullableStringField(queue, 'oldest_queued_at');
    return {
      jobsByStatus,
      attemptsByStatus,
      connectionsByStatus,
      queuedJobs: integerField(queue, 'queued_jobs'),
      retryWaitingJobs: integerField(queue, 'retry_waiting_jobs'),
      ...(oldestQueuedAt === undefined ? {} : { oldestQueuedAt }),
      recordsRead: integerField(progress, 'records_read'),
      checkpointedRecordCountAttempts: integerField(progress, 'checkpointed_record_count_attempts'),
      recordsPassedToDestination: integerField(progress, 'records_passed_to_destination'),
      recordsCommitted: integerField(progress, 'records_committed'),
      recordsRejected: integerField(progress, 'records_rejected'),
      checkpointsCommitted: integerField(progress, 'checkpoints_committed'),
      webhookDeliveriesByStatus,
    };
  }

  async startJobAttempt(jobId: string, attemptNumber: number): Promise<JobAttemptResource> {
    const now = new Date().toISOString();
    return this.transaction(async (client) => {
      const job = await client.query(
        "SELECT 1 FROM jobs WHERE job_id = $1 AND status = 'running' FOR UPDATE", [jobId],
      );
      if (job.rowCount !== 1) throw new Error('Job is no longer running');
      const previous = await this.one(
        "SELECT COALESCE(MAX(attempt_number), 0) AS last_attempt, COALESCE(MAX(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0) AS running " +
        'FROM job_attempts WHERE job_id = $1', [jobId], client,
      );
      if (!previous || integerField(previous, 'running') !== 0 || attemptNumber !== integerField(previous, 'last_attempt') + 1) {
        throw new Error('Job attempt is out of sequence or another attempt is running');
      }
      await client.query(
        'INSERT INTO job_attempts (job_id, attempt_number, status, started_at, updated_at) ' +
        'VALUES ($1, $2, $3, $4, $5)',
        [jobId, attemptNumber, 'running', now, now],
      );
      if (attemptNumber === 1) {
        await client.query(
          'UPDATE connections SET next_run_at = NULL, updated_at = $1 WHERE connection_id = ' +
          "(SELECT connection_id FROM jobs WHERE job_id = $2 AND status = 'running' AND job_type IN ('sync', 'refresh')) " +
          "AND status = 'active' AND schedule_type IN ('basic', 'cron') AND deleted_at IS NULL",
          [now, jobId],
        );
      }
      const row = await this.one(
        'SELECT * FROM job_attempts WHERE job_id = $1 AND attempt_number = $2',
        [jobId, attemptNumber], client,
      );
      if (!row) throw new Error('Job attempt disappeared after it was created');
      return jobAttemptFromRow(row);
    });
  }

  async finishJobAttempt(
    jobId: string,
    attemptNumber: number,
    status: Extract<JobAttemptResource['status'], 'succeeded' | 'failed' | 'cancelled'>,
    progress: SyncProgress,
    errorMessage?: string,
    failureType?: AirbyteFailureType,
    client?: PoolClient,
  ): Promise<void> {
    const now = new Date().toISOString();
    const result = await this.query(
      'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $3, ' +
      'records_read = $4, records_passed_to_destination = $5, records_committed = $6, ' +
      'records_rejected = $7, checkpoints_committed = $8, error_message = $9, failure_type = $10, ' +
      'record_counts_scope = $11 WHERE job_id = $12 AND attempt_number = $13 AND status = $14',
      [
        status,
        now,
        now,
        progress.recordsRead,
        progress.recordsPassedToDestination,
        progress.recordsCommitted,
        progress.recordsRejected,
        progress.checkpointsCommitted,
        errorMessage ?? null,
        failureType ?? null,
        progress.recordCountsScope ?? null,
        jobId,
        attemptNumber,
        'running',
      ],
      client,
    );
    if (result.rowCount !== 1) throw new Error('Job attempt is no longer running');
  }

  claimNextJob(): Promise<ClaimedJob | undefined> {
    return this.withOwnershipOperation(() => this.claimNextJobInternal());
  }

  private async claimNextJobInternal(): Promise<ClaimedJob | undefined> {
    if (this.ownedWorkerId === undefined) throw new Error('This PostgreSQL store does not own a worker slot');
    const ownershipClient = await this.getJobOwnershipClient();
    let lockJobId: string | undefined;
    try {
      const claimed = await this.transaction(async (client) => {
        const now = new Date().toISOString();
        // Recover a connection before allowing a later job to replace its checkpoint.
        const candidate = await this.one(
          'SELECT candidate.job_id, candidate.connection_id, candidate.created_at, candidate.triggered_by FROM jobs AS candidate ' +
          'WHERE (candidate.status = $1 OR (candidate.status = $2 AND candidate.next_attempt_at IS NOT NULL ' +
          'AND candidate.next_attempt_at <= $3)) AND NOT (candidate.job_id = ANY($5::text[])) AND NOT EXISTS (' +
          'SELECT 1 FROM jobs AS active WHERE active.connection_id = candidate.connection_id ' +
          'AND active.job_id <> candidate.job_id AND (active.status = $4 OR ' +
          '(active.status = $2 AND active.next_attempt_at IS NOT NULL))' +
          ") AND (candidate.triggered_by = 'recovery' OR NOT EXISTS (" +
          'SELECT 1 FROM jobs AS recovery WHERE recovery.connection_id = candidate.connection_id ' +
          "AND recovery.status = 'pending' AND recovery.triggered_by = 'recovery')) " +
          'ORDER BY candidate.created_at, candidate.job_id LIMIT 1 FOR UPDATE OF candidate SKIP LOCKED',
          ['pending', 'incomplete', now, 'running', [...this.claimedJobIds]],
          client,
        );
        if (!candidate) return undefined;
        const jobId = stringField(candidate, 'job_id');
        const connectionId = stringField(candidate, 'connection_id');
        await client.query(
          'SELECT connection_id FROM connections WHERE connection_id = $1 FOR UPDATE',
          [connectionId],
        );
        const activeSibling = await client.query(
          'SELECT 1 FROM jobs WHERE connection_id = $1 AND job_id <> $2 AND ' +
          '(status = $3 OR (status = $4 AND next_attempt_at IS NOT NULL) OR ' +
          '(status = $5 AND ((CASE WHEN triggered_by = $7 THEN 0 ELSE 1 END, created_at, job_id) < ' +
          '(CASE WHEN $8 = $7 THEN 0 ELSE 1 END, $6, $2)))) LIMIT 1',
          [connectionId, jobId, 'running', 'incomplete', 'pending', stringField(candidate, 'created_at'),
            'recovery', stringField(candidate, 'triggered_by')],
        );
        if (activeSibling.rowCount !== 0) return undefined;
        if (!await this.tryClaimLock(ownershipClient, jobAdvisoryLockKey(jobId))) return undefined;
        lockJobId = jobId;

        const jobRow = await this.one('SELECT * FROM jobs WHERE job_id = $1', [jobId], client);
        if (!jobRow) return undefined;
        const jobCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(
          jobRow,
          'catalog_json',
          this.configurationKey,
        );
        const connectionRow = await this.one(
          'SELECT * FROM connections WHERE connection_id = $1',
          [connectionId],
          client,
        );
        const jobType = stringField(jobRow, 'job_type') as JobResource['jobType'];
        const discoverSourceCatalog = jobType === 'sync'
          && connectionRow !== undefined
          && nullableStringField(connectionRow, 'configurations_json') !== undefined;
        if (jobCatalog === undefined && !discoverSourceCatalog) {
          const connectionCatalog = connectionRow
            ? nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(
              connectionRow,
              'catalog_json',
              this.configurationKey,
            )
            : undefined;
          if (connectionRow && connectionCatalog) {
            const generations = nullableJsonField<StreamGenerationMap>(
              connectionRow,
              'stream_generations_json',
            ) ?? {};
            const isClearJob = jobType === 'clear' || jobType === 'reset';
            const syncId = !isClearJob
              ? Math.max(integerField(connectionRow, 'sync_id'), maximumSyncId(connectionCatalog)) + 1
              : integerField(connectionRow, 'sync_id');
            const refreshMode = nullableStringField(jobRow, 'refresh_mode');
            if (jobType === 'refresh'
              && refreshMode !== 'remove_records'
              && refreshMode !== 'retain_records') {
              throw new Error('Refresh job does not have a valid refresh mode');
            }
            const prepared = isClearJob
              ? prepareClearCatalog(
                connectionCatalog,
                generations,
                nullableJsonField<StreamDescriptor[]>(jobRow, 'stream_descriptors_json'),
              )
              : jobType === 'refresh'
                ? prepareRefreshCatalog(
                  connectionCatalog,
                  generations,
                  syncId,
                  nullableJsonField<StreamDescriptor[]>(jobRow, 'stream_descriptors_json') ?? [],
                  refreshMode as 'remove_records' | 'retain_records',
                )
                : prepareSyncCatalog(connectionCatalog, generations, syncId);
            // Reserve the sync ID while keeping the next generations in the job snapshot.
            await client.query('UPDATE connections SET sync_id = $1 WHERE connection_id = $2', [syncId, connectionId]);
            await client.query(
              'UPDATE jobs SET catalog_json = $1 WHERE job_id = $2',
              [encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey), jobId],
            );
          }
        }
        const status = stringField(jobRow, 'status');
        const updated = await client.query(
          'UPDATE jobs SET status = $1, started_at = COALESCE(started_at, $2), updated_at = $3, ' +
          'next_attempt_at = NULL, cancel_requested_at = NULL WHERE job_id = $4 AND status = $5 AND ' +
          '(status = $6 OR next_attempt_at <= $7)',
          ['running', now, now, jobId, status, 'pending', now],
        );
        if (updated.rowCount !== 1) return undefined;
        const claimedRow = await this.one('SELECT * FROM jobs WHERE job_id = $1', [jobId], client);
        const retryState = await this.getJobRetryState(jobId, client);
        if (!claimedRow || !retryState) throw new Error('Claimed job disappeared before it could be read');
        const attempts = await this.listJobAttemptsForClient(jobId, client);
        this.assertOwnershipClient(ownershipClient);
        this.claimedJobIds.add(jobId);
        return {
          job: { ...jobFromRow(claimedRow, this.configurationKey), attempts },
          retryState,
          previous: previousClaimState(jobRow),
        };
      });
      this.assertOwnershipClient(ownershipClient);
      if (!claimed && lockJobId) {
        this.claimedJobIds.delete(lockJobId);
        const unlocked = await ownershipClient.query<{ unlocked: boolean }>(
          `SELECT pg_advisory_unlock(${scopedAdvisoryKey}) AS unlocked`,
          [jobAdvisoryLockKey(lockJobId)],
        );
        if (unlocked.rows[0]?.unlocked !== true) throw new Error('The PostgreSQL job lock was not held');
        lockJobId = undefined;
      }
      return claimed;
    } catch (error) {
      if (lockJobId && this.jobOwnershipClient === ownershipClient) {
        this.claimedJobIds.delete(lockJobId);
        try {
          const unlocked = await ownershipClient.query<{ unlocked: boolean }>(
            `SELECT pg_advisory_unlock(${scopedAdvisoryKey}) AS unlocked`,
            [jobAdvisoryLockKey(lockJobId)],
          );
          if (unlocked.rows[0]?.unlocked !== true) throw new Error('The PostgreSQL job lock was not held');
        } catch (unlockError) {
          this.discardOwnershipClient(ownershipClient, unlockError);
        }
      }
      throw error;
    } finally {
      if (this.claimedJobIds.size === 0 && this.ownedWorkerId === undefined
        && this.jobOwnershipClient === ownershipClient) {
        this.releaseOwnershipClient(ownershipClient);
      }
    }
  }

  async returnUnstartedJob({ job, previous }: ClaimedJob, cancelled = false): Promise<void> {
    const now = new Date().toISOString();
    const result = await this.query(
      'UPDATE jobs SET status = CASE WHEN cancel_requested_at IS NULL THEN $1 ELSE $2 END, ' +
      'started_at = $3, next_attempt_at = CASE WHEN cancel_requested_at IS NULL THEN $4 ELSE NULL END, ' +
      'ended_at = CASE WHEN cancel_requested_at IS NULL THEN COALESCE($5, ended_at) ELSE $6 END, ' +
      'cancel_requested_at = NULL, updated_at = $6 WHERE job_id = $7 AND status = $8 ' +
      'AND NOT EXISTS (SELECT 1 FROM job_attempts WHERE job_id = $7 AND status = $9)',
      [cancelled ? 'cancelled' : previous.status, 'cancelled', previous.startedAt ?? null,
        cancelled ? null : previous.nextAttemptAt ?? null, cancelled ? now : null,
        now, job.jobId, 'running', 'running'],
    );
    if (result.rowCount !== 1) throw new Error('Unstarted job is no longer available to return');
  }

  async recordUnstartedJobFailure(jobId: string, failure: UnstartedJobFailure): Promise<void> {
    await this.transaction(async (client) => {
      const job = await this.one(
        "SELECT cancel_requested_at FROM jobs WHERE job_id = $1 AND status = 'running' FOR UPDATE",
        [jobId], client,
      );
      const running = await this.one(
        "SELECT 1 FROM job_attempts WHERE job_id = $1 AND status = 'running'", [jobId], client,
      );
      if (!job || running) throw new Error('Job attempt may already be running');
      const now = new Date().toISOString();
      if (nullableStringField(job, 'cancel_requested_at') !== undefined) {
        await client.query(
          "UPDATE jobs SET status = 'cancelled', error_message = NULL, next_attempt_at = NULL, " +
          'cancel_requested_at = NULL, ended_at = $1, updated_at = $1 WHERE job_id = $2',
          [now, jobId],
        );
        return;
      }
      await client.query(
        'UPDATE jobs SET complete_failures = $1, partial_failures = $2, successive_complete_failures = $3, ' +
        'updated_at = $4 WHERE job_id = $5',
        [failure.retryState.completeFailures, failure.retryState.partialFailures,
          failure.retryState.successiveCompleteFailures, now, jobId],
      );
      if (failure.nextAttemptAt === undefined) {
        await this.failJobWithClient(jobId, failure.message, undefined, client);
        return;
      }
      await client.query(
        "UPDATE jobs SET status = 'incomplete', next_attempt_at = $1, error_message = $2 WHERE job_id = $3",
        [failure.nextAttemptAt, failure.message, jobId],
      );
      await client.query(
        'INSERT INTO job_events (job_id, created_at, message_json, attempt_number) VALUES ($1, $2, $3, NULL)',
        [jobId, now, JSON.stringify({ type: 'LOG', log: { level: 'WARN',
          message: `${failure.message} Retrying at ${failure.nextAttemptAt}.` } })],
      );
    });
  }

  async scheduleJobRetry(
    jobId: string,
    retryState: JobRetryState,
    nextAttemptAt: string,
    errorMessage: string,
    attemptNumber: number,
    completion?: JobFailureCompletion,
  ): Promise<void> {
    const now = new Date().toISOString();
    await this.transaction(async (client) => {
      const current = await this.one(
        'SELECT cancel_requested_at FROM jobs WHERE job_id = $1 AND status = $2 FOR UPDATE',
        [jobId, 'running'],
        client,
      );
      if (!current) throw new Error('Job is no longer running');
      if (completion) {
        const cancelled = nullableStringField(current, 'cancel_requested_at') !== undefined;
        await this.finishJobAttempt(
          jobId, completion.attemptNumber, cancelled ? 'cancelled' : 'failed', completion.progress,
          cancelled ? undefined : errorMessage, cancelled ? undefined : completion.failureType, client,
        );
      }
      if (nullableStringField(current, 'cancel_requested_at') !== undefined) {
        await client.query(
          'UPDATE jobs SET status = $1, ended_at = $2, updated_at = $2, error_message = NULL, ' +
          'next_attempt_at = NULL, cancel_requested_at = NULL WHERE job_id = $3 AND status = $4',
          ['cancelled', now, jobId, 'running'],
        );
        await client.query(
          'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $2, ' +
          'error_message = NULL, failure_type = NULL WHERE job_id = $3 AND attempt_number = $4 AND status = $5',
          ['cancelled', now, jobId, attemptNumber, 'failed'],
        );
        return;
      }
      const update = await client.query(
        'UPDATE jobs SET status = $1, updated_at = $2, next_attempt_at = $3, error_message = $4, ' +
        'complete_failures = $5, partial_failures = $6, successive_complete_failures = $7, ' +
        'cancel_requested_at = NULL WHERE job_id = $8 AND status = $9',
        [
          'incomplete',
          now,
          nextAttemptAt,
          errorMessage,
          retryState.completeFailures,
          retryState.partialFailures,
          retryState.successiveCompleteFailures,
          jobId,
          'running',
        ],
      );
      if (update.rowCount !== 1) throw new Error('Job is no longer running');
      await client.query(
        'INSERT INTO job_events (job_id, created_at, message_json, attempt_number) ' +
        'VALUES ($1, $2, $3, $4)',
        [
          jobId,
          now,
          JSON.stringify({
            type: 'LOG',
            log: {
              level: 'WARN',
              message: `${errorMessage} Retrying after attempt ${attemptNumber} at ${nextAttemptAt}.`,
            },
          }),
          attemptNumber,
        ],
      );
    });
  }

  async recoverRunningJobs(): Promise<void> {
    if (this.ownedWorkerId === undefined) throw new Error('This PostgreSQL store does not own a worker slot');
    await this.transaction(async (client) => {
      // Guard the lock call so it runs only for eligible jobs, regardless of query plan.
      const interrupted = await client.query(
        'SELECT job_id, connection_id, job_type, catalog_json, stream_descriptors_json, refresh_mode, ' +
        'state_reset_complete, cancel_requested_at, complete_failures, partial_failures, ' +
        'successive_complete_failures FROM jobs WHERE status = $1 ' +
        'AND CASE WHEN status = $1 AND NOT (job_id = ANY($2::text[])) ' +
        'THEN pg_try_advisory_xact_lock(' + scopedAdvisoryKeyFor('$3::text || job_id') + ') ' +
        'ELSE false END ' +
        'ORDER BY created_at FOR UPDATE SKIP LOCKED',
        ['running', [...this.claimedJobIds], jobAdvisoryLockKey('')],
      );
      const now = new Date().toISOString();
      for (const row of interrupted.rows) {
        const jobId = stringField(row, 'job_id');
        if (nullableStringField(row, 'cancel_requested_at') !== undefined) {
          await client.query(
            'UPDATE jobs SET status = $1, ended_at = $2, updated_at = $3, error_message = NULL, ' +
            'next_attempt_at = NULL, cancel_requested_at = NULL WHERE job_id = $4 AND status = $5',
            ['cancelled', now, now, jobId, 'running'],
          );
          await client.query(
            'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $3, ' +
            'error_message = NULL, failure_type = NULL WHERE job_id = $4 AND attempt_number = ' +
            '(SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = $4) ' +
            'AND status IN ($5, $6, $7)',
            ['cancelled', now, now, jobId, 'running', 'failed', 'succeeded'],
          );
          continue;
        }

        await client.query(
          'UPDATE jobs SET status = $1, ended_at = $2, updated_at = $3, error_message = $4, ' +
          'cancel_requested_at = NULL WHERE job_id = $5 AND status = $6',
          [
            'incomplete',
            now,
            now,
            'A new attempt was queued from the last acknowledged state',
            jobId,
            'running',
          ],
        );
        const interruptedAttempts = await client.query(
          'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $3, error_message = $4, failure_type = $5 ' +
          'WHERE job_id = $6 AND status = $7 RETURNING records_committed, records_rejected',
          ['failed', now, now, 'The worker stopped before the attempt completed', 'transient_error', jobId, 'running'],
        );
        const retry = {
          completeFailures: integerField(row, 'complete_failures'),
          partialFailures: integerField(row, 'partial_failures'),
          successiveCompleteFailures: integerField(row, 'successive_complete_failures'),
        };
        const interruptedAttempt = interruptedAttempts.rows[0] as PgRow | undefined;
        const previousAttempt = interruptedAttempt === undefined ? await this.one(
          'SELECT status, error_message, records_committed, records_rejected FROM job_attempts ' +
          'WHERE job_id = $1 ORDER BY attempt_number DESC LIMIT 1',
          [jobId], client,
        ) : undefined;
        const stoppedGracefully = previousAttempt?.status === 'failed' && previousAttempt.error_message === workerStoppedMessage;
        const progress = interruptedAttempt ?? (previousAttempt?.error_message === workerOwnershipLostMessage ? previousAttempt : undefined);
        const nextRetry = stoppedGracefully ? retry : nextJobRetryState(retry, progress !== undefined
          && (integerField(progress, 'records_committed') > 0 || integerField(progress, 'records_rejected') > 0));
        await client.query(
          'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at, ' +
          'catalog_json, stream_descriptors_json, refresh_mode, state_reset_complete, ' +
          'complete_failures, partial_failures, successive_complete_failures) ' +
          'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)',
          [
            randomUUID(),
            stringField(row, 'connection_id'),
            stringField(row, 'job_type'),
            'pending',
            'recovery',
            now,
            now,
            nullableStringField(row, 'catalog_json') ?? null,
            nullableStringField(row, 'stream_descriptors_json') ?? null,
            nullableStringField(row, 'refresh_mode') ?? null,
            integerField(row, 'state_reset_complete'),
            nextRetry.completeFailures,
            nextRetry.partialFailures,
            nextRetry.successiveCompleteFailures,
          ],
        );
      }
    });
  }

  async recoverOrphanedJobs(): Promise<void> {
    const results = await Promise.allSettled([this.recoverRunningJobs(), this.recoverWebhookDeliveries()]);
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
  }

  async claimDueSchedules(now: string, limit: number): Promise<JobResource[]> {
    return this.transaction(async (client) => {
      let cursor: string | undefined;
      let restored = 0;
      while (restored < limit) {
        const pageSize = Math.min(100, limit);
        const page = await client.query(missingScheduledRunsPage(cursor !== undefined, true),
          cursor === undefined ? [pageSize] : [cursor, pageSize]);
        if (page.rows.length === 0) break;
        for (const row of page.rows) {
          if (restored >= limit) break;
          cursor = stringField(row, 'connection_id');
          const next = recoverNextScheduledRun(cursor, stringField(row, 'schedule_json'),
            stringField(row, 'schedule_type'), stringField(row, 'schedule_from'));
          if (next === undefined) continue;
          await client.query('UPDATE connections SET next_run_at = $1, schedule_exhausted = $2, updated_at = $3 WHERE connection_id = $4',
            [next, next === null ? 1 : 0, now, cursor]);
          restored += 1;
        }
        if (page.rows.length < pageSize) break;
      }
      const due = await client.query(
        'SELECT candidate.connection_id FROM connections AS candidate ' +
        "WHERE candidate.deleted_at IS NULL AND candidate.mapping_refresh_required = 0 AND candidate.status = $1 AND candidate.schedule_type IN ('basic', 'cron') " +
        'AND candidate.next_run_at IS NOT NULL AND candidate.next_run_at <= $2 ' +
        'AND NOT EXISTS (SELECT 1 FROM jobs AS active WHERE active.connection_id = candidate.connection_id ' +
        'AND (active.status IN ($3, $4) OR (active.status = $5 AND active.next_attempt_at IS NOT NULL))) ' +
        'ORDER BY candidate.next_run_at, candidate.connection_id LIMIT $6 ' +
        'FOR UPDATE OF candidate SKIP LOCKED',
        ['active', now, 'pending', 'running', 'incomplete', limit],
      );
      const jobs: JobResource[] = [];
      for (const row of due.rows) {
        const jobId = randomUUID();
        const connectionId = stringField(row, 'connection_id');
        await client.query(
          'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at) ' +
          'VALUES ($1, $2, $3, $4, $5, $6, $7)',
          [jobId, connectionId, 'sync', 'pending', 'scheduled', now, now],
        );
        await client.query(
          'UPDATE connections SET next_run_at = NULL, updated_at = $1 WHERE connection_id = $2',
          [now, connectionId],
        );
        const job = await this.one('SELECT * FROM jobs WHERE job_id = $1', [jobId], client);
        if (job) jobs.push({ ...jobFromRow(job, this.configurationKey), attempts: [] });
      }
      return jobs;
    });
  }

  async setNextRunAt(connectionId: string, nextRunAt: string | undefined): Promise<void> {
    await this.query(
      'UPDATE connections SET next_run_at = CASE WHEN status = $1 THEN $2 ELSE NULL END, ' +
      'schedule_exhausted = 0, updated_at = $3 WHERE connection_id = $4 AND deleted_at IS NULL',
      ['active', nextRunAt ?? null, new Date().toISOString(), connectionId],
    );
  }

  async rescheduleConnection(connectionId: string, after: Date, startedAt?: Date): Promise<void> {
    await this.transaction(async (client) => {
      const result = await client.query(
        'SELECT schedule_json, status, next_run_at FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
        [connectionId],
      );
      const row = result.rows[0];
      if (!row) return;
      const next = stringField(row, 'status') === 'active'
        ? nextScheduledRunAfterJob(jsonField<ConnectionSchedule>(row, 'schedule_json'), after, startedAt,
          nullableStringField(row, 'next_run_at')) : undefined;
      await client.query('UPDATE connections SET next_run_at = $1, schedule_exhausted = $2, updated_at = $3 WHERE connection_id = $4',
        [next ?? null, stringField(row, 'status') === 'active' && next === undefined ? 1 : 0,
          new Date().toISOString(), connectionId]);
    });
  }

  async completeJob(jobId: string, result: NonNullable<JobResource['result']>, completion?: JobCompletion): Promise<void> {
    const now = new Date().toISOString();
    await this.transaction(async (client) => {
      const job = await this.one(
        'SELECT * FROM jobs WHERE job_id = $1 AND status = $2 FOR UPDATE',
        [jobId, 'running'],
        client,
      );
      if (!job) return;
      const cancelled = nullableStringField(job, 'cancel_requested_at') !== undefined;
      if (completion) {
        await this.finishJobAttempt(
          jobId, completion.attemptNumber, cancelled ? 'cancelled' : 'succeeded',
          completion.progress, undefined, undefined, client,
        );
      }
      const update = await client.query(
        'UPDATE jobs SET status = $1, result_json = $2, error_message = NULL, next_attempt_at = NULL, ' +
        'ended_at = $3, updated_at = $4, cancel_requested_at = NULL WHERE job_id = $5 AND status = $6',
        [
          cancelled ? 'cancelled' : 'succeeded',
          cancelled ? null : encryptConfiguration(result as unknown as JsonObject, this.configurationKey),
          now,
          now,
          jobId,
          'running',
        ],
      );
      if (update.rowCount !== 1) return;
      if (cancelled) {
        await client.query(
          'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $2, ' +
          'error_message = NULL, failure_type = NULL WHERE job_id = $3 ' +
          'AND attempt_number = (SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = $3) AND status = $4',
          ['cancelled', now, jobId, 'succeeded'],
        );
        return;
      }
      const preparedCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(job, 'catalog_json', this.configurationKey);
      if (result.recordsRejected === 0 && requiredMappingRefreshStreams(preparedCatalog).length > 0) {
        const connectionId = stringField(job, 'connection_id');
        const row = await this.one(
          'SELECT catalog_json FROM connections WHERE connection_id = $1 AND deleted_at IS NULL FOR UPDATE',
          [connectionId], client,
        );
        const catalog = row && nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
        if (catalog) {
          const refreshed = completeMappingRefresh(catalog, preparedCatalog, jobFromRow(job, this.configurationKey));
          if (refreshed !== catalog) {
            await client.query(
              'UPDATE connections SET catalog_json = $1, mapping_refresh_required = $2, updated_at = $3 WHERE connection_id = $4',
              [encryptConfiguration(refreshed as unknown as JsonObject, this.configurationKey),
                mappingRefreshBlocksSync(refreshed) ? 1 : 0, now, connectionId],
            );
          }
        }
      }
      if (stringField(job, 'job_type') !== 'sync') return;
      await this.enqueueJobWebhook(jobId, 'success', {
        jobId,
        startedAt: result.startedAt,
        finishedAt: result.completedAt,
        recordsEmitted: result.recordsRead,
        ...(result.recordCountsScope === undefined ? {} : { recordCountsScope: result.recordCountsScope }),
        recordsPassedToDestination: result.recordsPassedToDestination,
        recordsCommitted: result.recordsCommitted,
        recordsRejected: result.recordsRejected,
        checkpointsCommitted: result.checkpointsCommitted,
        success: true,
      }, client);
    });
  }

  async failJob(jobId: string, message: string, completion?: JobFailureCompletion): Promise<void> {
    await this.transaction((client) => this.failJobWithClient(jobId, message, completion, client));
  }

  private async failJobWithClient(
    jobId: string,
    message: string,
    completion: JobFailureCompletion | undefined,
    client: PoolClient,
  ): Promise<void> {
    const now = new Date().toISOString();
    const job = await this.one(
      'SELECT job_type, started_at, cancel_requested_at FROM jobs ' +
      'WHERE job_id = $1 AND status = $2 FOR UPDATE',
      [jobId, 'running'],
      client,
    );
    if (!job) return;
    const cancelled = nullableStringField(job, 'cancel_requested_at') !== undefined;
    if (completion) {
      await this.finishJobAttempt(
        jobId, completion.attemptNumber, cancelled ? 'cancelled' : 'failed', completion.progress,
        cancelled ? undefined : message, cancelled ? undefined : completion.failureType, client,
      );
    }
    const update = await client.query(
      'UPDATE jobs SET status = $1, error_message = $2, next_attempt_at = NULL, ended_at = $3, ' +
      'updated_at = $4, cancel_requested_at = NULL WHERE job_id = $5 AND status = $6',
      [cancelled ? 'cancelled' : 'failed', cancelled ? null : message, now, now, jobId, 'running'],
    );
    if (update.rowCount !== 1) return;
    if (cancelled) {
      await client.query(
        'UPDATE job_attempts SET status = $1, updated_at = $2, ended_at = $2, ' +
        'error_message = NULL, failure_type = NULL WHERE job_id = $3 ' +
        'AND attempt_number = (SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = $3) AND status = $4',
        ['cancelled', now, jobId, 'failed'],
      );
      return;
    }
    if (stringField(job, 'job_type') !== 'sync') return;
    const progress = await this.one(
      'SELECT COALESCE(SUM(records_read), 0) AS records_read, ' +
      'COALESCE(SUM(records_passed_to_destination), 0) AS records_passed_to_destination, ' +
      'COALESCE(SUM(records_committed), 0) AS records_committed, ' +
      'COALESCE(SUM(records_rejected), 0) AS records_rejected, ' +
      'COALESCE(SUM(checkpoints_committed), 0) AS checkpoints_committed, ' +
      'MAX(record_counts_scope) AS record_counts_scope ' +
      'FROM job_attempts WHERE job_id = $1',
      [jobId],
      client,
    );
    const failureType = await this.one(
      'SELECT failure_type FROM job_attempts WHERE job_id = $1 AND failure_type IS NOT NULL ' +
      'ORDER BY attempt_number DESC LIMIT 1',
      [jobId],
      client,
    );
    if (!progress) throw new Error('Could not collect job failure metrics');
    const failureTypeValue = failureType === undefined
      ? undefined
      : nullableStringField(failureType, 'failure_type');
    await this.enqueueJobWebhook(jobId, 'failure', {
      jobId,
      startedAt: nullableStringField(job, 'started_at') ?? now,
      finishedAt: now,
      recordsEmitted: integerField(progress, 'records_read'),
      ...(nullableStringField(progress, 'record_counts_scope') === 'checkpointed'
        ? { recordCountsScope: 'checkpointed' } : {}),
      recordsPassedToDestination: integerField(progress, 'records_passed_to_destination'),
      recordsCommitted: integerField(progress, 'records_committed'),
      recordsRejected: integerField(progress, 'records_rejected'),
      checkpointsCommitted: integerField(progress, 'checkpoints_committed'),
      success: false,
      error: message,
      ...(failureTypeValue === undefined ? {} : { errorOrigin: failureTypeValue }),
    }, client);
  }

  async cancelQueuedJob(jobId: string): Promise<boolean> {
    const now = new Date().toISOString();
    const result = await this.query(
      'UPDATE jobs SET status = $1, error_message = NULL, next_attempt_at = NULL, ended_at = $2, ' +
      'updated_at = $3, cancel_requested_at = NULL WHERE job_id = $4 AND ' +
      '(status = $5 OR (status = $6 AND next_attempt_at IS NOT NULL))',
      ['cancelled', now, now, jobId, 'pending', 'incomplete'],
    );
    return result.rowCount === 1;
  }

  async requestJobCancellation(jobId: string): Promise<boolean> {
    const now = new Date().toISOString();
    const result = await this.query(
      'UPDATE jobs SET cancel_requested_at = COALESCE(cancel_requested_at, $1), updated_at = $1 ' +
      'WHERE job_id = $2 AND status = $3',
      [now, jobId, 'running'],
    );
    return result.rowCount === 1;
  }

  async getRequestedCancellationJobIds(jobIds: string[]): Promise<string[]> {
    if (jobIds.length === 0) return [];
    const rows = await this.rows(
      'SELECT job_id FROM jobs WHERE job_id = ANY($1::text[]) AND status = $2 ' +
      'AND cancel_requested_at IS NOT NULL',
      [jobIds, 'running'],
    );
    return rows.map((row) => stringField(row, 'job_id'));
  }

  async cancelJob(jobId: string, completion?: JobCompletion): Promise<boolean> {
    const now = new Date().toISOString();
    return this.transaction(async (client) => {
      const result = await client.query(
        'UPDATE jobs SET status = $1, error_message = NULL, next_attempt_at = NULL, ended_at = $2, ' +
        'updated_at = $3, cancel_requested_at = NULL WHERE job_id = $4 AND status = $5',
        ['cancelled', now, now, jobId, 'running'],
      );
      if (result.rowCount !== 1) return false;
      if (completion) {
        await this.finishJobAttempt(jobId, completion.attemptNumber, 'cancelled',
          completion.progress, undefined, undefined, client);
      }
      return true;
    });
  }

  async appendJobEvent(
    jobId: string,
    message: AirbyteLogEnvelope | AirbyteTraceEnvelope,
    attemptNumber?: number,
  ): Promise<void> {
    await this.query(
      'INSERT INTO job_events (job_id, created_at, message_json, attempt_number) VALUES ($1, $2, $3, $4)',
      [jobId, new Date().toISOString(), JSON.stringify(message), attemptNumber ?? null],
    );
  }

  private async getJobRetryState(jobId: string, client?: PoolClient): Promise<JobRetryState | undefined> {
    const row = await this.one(
      'SELECT complete_failures, partial_failures, successive_complete_failures FROM jobs WHERE job_id = $1',
      [jobId],
      client,
    );
    if (!row) return undefined;
    return {
      completeFailures: integerField(row, 'complete_failures'),
      partialFailures: integerField(row, 'partial_failures'),
      successiveCompleteFailures: integerField(row, 'successive_complete_failures'),
    };
  }

  private async listJobAttemptsForClient(jobId: string, client: PoolClient): Promise<JobAttemptResource[]> {
    const rows = await this.rows(
      'SELECT * FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number',
      [jobId],
      client,
    );
    return rows.map(jobAttemptFromRow);
  }

  private async transaction<T>(work: (client: PoolClient) => Promise<T>): Promise<T> {
    return withPostgresTransaction(this.pool, work);
  }

  private async query(sql: string, values: unknown[] = [], client?: PoolClient): Promise<QueryResult<PgRow>> {
    const executor = client ?? this.pool;
    return await executor.query(sql, values) as QueryResult<PgRow>;
  }

  private async rows(sql: string, values: unknown[] = [], client?: PoolClient): Promise<PgRow[]> {
    return (await this.query(sql, values, client)).rows;
  }

  private async one(sql: string, values: unknown[] = [], client?: PoolClient): Promise<PgRow | undefined> {
    return (await this.query(sql, values, client)).rows[0];
  }

  private async page<T>(
    table: string,
    filters: string[],
    filterValues: unknown[],
    orderBy: string,
    limit: number,
    offset: number,
    convert: (row: PgRow) => T,
  ): Promise<Page<T>> {
    const where = filters.length ? ' WHERE ' + filters.join(' AND ') : '';
    const pageValues = [...filterValues, limit, offset];
    const limitPosition = filterValues.length + 1;
    const rows = await this.rows(
      'SELECT * FROM ' + table + where + ' ' + orderBy +
      ' LIMIT $' + limitPosition + ' OFFSET $' + (limitPosition + 1),
      pageValues,
    );
    const count = await this.one(
      'SELECT COUNT(*) AS total FROM ' + table + where,
      filterValues,
    );
    return {
      data: rows.map(convert),
      total: count ? integerField(count, 'total') : 0,
      limit,
      offset,
    };
  }
}

function encryptConfiguration(configuration: JsonObject, key: Buffer): string {
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, iv);
  const ciphertext = Buffer.concat([
    cipher.update(JSON.stringify(configuration), 'utf8'),
    cipher.final(),
  ]);
  return JSON.stringify({
    [encryptedConfigurationMarker]: 1,
    iv: iv.toString('base64'),
    tag: cipher.getAuthTag().toString('base64'),
    data: ciphertext.toString('base64'),
  });
}

function decryptConfiguration(serialized: string, key: Buffer): JsonObject {
  let parsed: unknown;
  try {
    parsed = JSON.parse(serialized);
  } catch {
    throw new Error('Stored connector configuration is not valid JSON');
  }
  if (!isJsonObject(parsed)) throw new Error('Stored connector configuration must be an object');
  if (parsed[encryptedConfigurationMarker] !== 1) return parsed;
  const { iv, tag, data } = parsed;
  if (typeof iv !== 'string' || typeof tag !== 'string' || typeof data !== 'string') {
    throw new Error('Stored encrypted connector configuration is invalid');
  }
  try {
    const decipher = createDecipheriv('aes-256-gcm', key, Buffer.from(iv, 'base64'));
    decipher.setAuthTag(Buffer.from(tag, 'base64'));
    const plaintext = Buffer.concat([
      decipher.update(Buffer.from(data, 'base64')),
      decipher.final(),
    ]).toString('utf8');
    const configuration: unknown = JSON.parse(plaintext);
    if (!isJsonObject(configuration)) throw new Error('Configuration must be an object');
    return configuration;
  } catch {
    throw new Error('Could not decrypt connector configuration; confirm AIRBYTE_SECRETS_KEY matches');
  }
}

function applicationFromRow(row: PgRow, key: Buffer): ApplicationResource {
  const credentials = decryptConfiguration(stringField(row, 'credentials_json'), key);
  return {
    id: stringField(row, 'application_id'),
    name: stringField(row, 'name'),
    clientId: stringField(row, 'client_id'),
    clientSecret: requiredJsonString(credentials, 'clientSecret'),
    createdAt: integerField(row, 'created_at'),
  };
}

function workspaceFromRow(row: PgRow, key: Buffer): WorkspaceResource {
  const notificationsJson = nullableStringField(row, 'notifications_json');
  const notifications = notificationsJson === undefined
    ? undefined
    : decryptConfiguration(notificationsJson, key);
  return {
    workspaceId: stringField(row, 'workspace_id'),
    name: stringField(row, 'name'),
    ...(notifications === undefined ? {} : { notifications }),
    createdAt: stringField(row, 'created_at'),
    ...(nullableStringField(row, 'deleted_at') === undefined ? {} : { tombstone: true }),
  };
}

function tagFromRow(row: PgRow): TagResource {
  return {
    tagId: stringField(row, 'tag_id'),
    name: stringField(row, 'name'),
    color: stringField(row, 'color'),
    workspaceId: stringField(row, 'workspace_id'),
  };
}

function connectorDefinitionFromRow(row: PgRow): ConnectorDefinitionResource {
  const documentationUrl = nullableStringField(row, 'documentation_url');
  return {
    id: stringField(row, 'definition_id'),
    workspaceId: stringField(row, 'workspace_id'),
    role: stringField(row, 'role') as ConnectorDefinitionRole,
    name: stringField(row, 'name'),
    dockerRepository: stringField(row, 'docker_repository'),
    dockerImageTag: stringField(row, 'docker_image_tag'),
    ...(documentationUrl === undefined ? {} : { documentationUrl }),
    createdAt: stringField(row, 'created_at'),
    updatedAt: stringField(row, 'updated_at'),
  };
}

function declarativeSourceDefinitionFromRow(
  row: PgRow,
  key: Buffer,
): DeclarativeSourceDefinitionResource {
  return {
    id: stringField(row, 'definition_id'),
    workspaceId: stringField(row, 'workspace_id'),
    name: stringField(row, 'name'),
    manifest: decryptConfiguration(stringField(row, 'manifest_json'), key),
    version: integerField(row, 'version'),
    createdAt: stringField(row, 'created_at'),
    updatedAt: stringField(row, 'updated_at'),
  };
}

function sourceFromRow(row: PgRow, key: Buffer): SourceResource {
  const deletedAt = nullableStringField(row, 'deleted_at');
  return {
    sourceId: stringField(row, 'source_id'),
    name: stringField(row, 'name'),
    sourceType: stringField(row, 'source_type'),
    workspaceId: stringField(row, 'workspace_id'),
    configuration: decryptConfiguration(stringField(row, 'configuration_json'), key),
    connector: JSON.parse(stringField(row, 'connector_json')) as SourceResource['connector'],
    createdAt: stringField(row, 'created_at'),
    ...(deletedAt === undefined ? {} : { deletedAt }),
  };
}

function destinationFromRow(row: PgRow, key: Buffer): DestinationResource {
  const deletedAt = nullableStringField(row, 'deleted_at');
  return {
    destinationId: stringField(row, 'destination_id'),
    name: stringField(row, 'name'),
    destinationType: stringField(row, 'destination_type'),
    workspaceId: stringField(row, 'workspace_id'),
    configuration: decryptConfiguration(stringField(row, 'configuration_json'), key),
    connector: JSON.parse(stringField(row, 'connector_json')) as DestinationResource['connector'],
    createdAt: stringField(row, 'created_at'),
    ...(deletedAt === undefined ? {} : { deletedAt }),
  };
}

function connectionFromRow(row: PgRow, key: Buffer): ConnectionResource {
  const catalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', key);
  const configurations = nullableEncryptedJsonField<ConnectionConfigurations>(row, 'configurations_json', key);
  const sourceCatalog = nullableEncryptedJsonField<AirbyteCatalog>(row, 'source_catalog_json', key);
  const pendingSourceCatalog = nullableEncryptedJsonField<AirbyteCatalog>(row, 'pending_source_catalog_json', key);
  const nextRunAt = nullableStringField(row, 'next_run_at');
  const deletedAt = nullableStringField(row, 'deleted_at');
  const namespaceFormat = nullableStringField(row, 'namespace_format');
  return {
    connectionId: stringField(row, 'connection_id'),
    name: stringField(row, 'name'),
    sourceId: stringField(row, 'source_id'),
    destinationId: stringField(row, 'destination_id'),
    workspaceId: stringField(row, 'workspace_id'),
    tags: [],
    schedule: jsonField<ConnectionSchedule>(row, 'schedule_json'),
    namespaceDefinition: stringField(row, 'namespace_definition') as ConnectionResource['namespaceDefinition'],
    ...(namespaceFormat === undefined ? {} : { namespaceFormat }),
    prefix: stringField(row, 'prefix'),
    schemaChangePolicy: stringField(row, 'schema_change_policy') as SchemaChangePolicy,
    ...(nextRunAt === undefined ? {} : { nextRunAt }),
    status: stringField(row, 'status') as ConnectionResource['status'],
    ...(deletedAt === undefined ? {} : { deletedAt }),
    ...(catalog === undefined ? {} : { catalog }),
    ...(configurations === undefined ? {} : { configurations }),
    ...(sourceCatalog === undefined ? {} : { sourceCatalog }),
    ...(pendingSourceCatalog === undefined ? {} : { pendingSourceCatalog }),
    createdAt: stringField(row, 'created_at'),
    updatedAt: stringField(row, 'updated_at'),
  };
}

function jobFromRow(row: PgRow, key: Buffer): JobResource {
  const startedAt = nullableStringField(row, 'started_at');
  const cancelRequestedAt = nullableStringField(row, 'cancel_requested_at');
  const nextAttemptAt = nullableStringField(row, 'next_attempt_at');
  const endedAt = nullableStringField(row, 'ended_at');
  const result = nullableEncryptedJsonField<NonNullable<JobResource['result']>>(row, 'result_json', key);
  const errorMessage = nullableStringField(row, 'error_message');
  const streamDescriptors = nullableJsonField<StreamDescriptor[]>(row, 'stream_descriptors_json');
  const refreshModeValue = nullableStringField(row, 'refresh_mode');
  const refreshMode = refreshModeValue === 'remove_records' || refreshModeValue === 'retain_records'
    ? refreshModeValue
    : undefined;
  return {
    jobId: stringField(row, 'job_id'),
    connectionId: stringField(row, 'connection_id'),
    jobType: stringField(row, 'job_type') as JobResource['jobType'],
    ...(streamDescriptors === undefined ? {} : { streamDescriptors }),
    ...(refreshMode === undefined ? {} : { refreshMode }),
    triggeredBy: stringField(row, 'triggered_by') as JobResource['triggeredBy'],
    status: stringField(row, 'status') as JobResource['status'],
    createdAt: stringField(row, 'created_at'),
    updatedAt: stringField(row, 'updated_at'),
    ...(startedAt === undefined ? {} : { startedAt }),
    ...(cancelRequestedAt === undefined ? {} : { cancelRequestedAt }),
    ...(nextAttemptAt === undefined ? {} : { nextAttemptAt }),
    ...(endedAt === undefined ? {} : { endedAt }),
    ...(result === undefined ? {} : { result }),
    ...(errorMessage === undefined ? {} : { errorMessage }),
  };
}

function eventFromRow(row: PgRow): JobEvent {
  const attemptNumber = nullableIntegerField(row, 'attempt_number');
  return {
    jobId: stringField(row, 'job_id'),
    sequence: integerField(row, 'sequence'),
    createdAt: stringField(row, 'created_at'),
    message: jsonField(row, 'message_json'),
    ...(attemptNumber === undefined ? {} : { attemptNumber }),
  };
}

function jobAttemptFromRow(row: PgRow): JobAttemptResource {
  const endedAt = nullableStringField(row, 'ended_at');
  const errorMessage = nullableStringField(row, 'error_message');
  const failureType = nullableStringField(row, 'failure_type');
  return {
    jobId: stringField(row, 'job_id'),
    attemptNumber: integerField(row, 'attempt_number'),
    status: stringField(row, 'status') as JobAttemptResource['status'],
    startedAt: stringField(row, 'started_at'),
    ...(endedAt === undefined ? {} : { endedAt }),
    ...(nullableStringField(row, 'record_counts_scope') === 'checkpointed'
      ? { recordCountsScope: 'checkpointed' as const } : {}),
    recordsRead: integerField(row, 'records_read'),
    recordsPassedToDestination: integerField(row, 'records_passed_to_destination'),
    recordsCommitted: integerField(row, 'records_committed'),
    recordsRejected: integerField(row, 'records_rejected'),
    checkpointsCommitted: integerField(row, 'checkpoints_committed'),
    ...(errorMessage === undefined ? {} : { errorMessage }),
    ...(failureType === undefined ? {} : { failureType: failureType as AirbyteFailureType }),
  };
}

function jsonField<T>(row: PgRow, key: string): T {
  const value = row[key];
  if (typeof value !== 'string') throw new TypeError('Invalid PostgreSQL row field: ' + key);
  return JSON.parse(value) as T;
}

function nullableJsonField<T>(row: PgRow, key: string): T | undefined {
  const value = nullableStringField(row, key);
  return value === undefined ? undefined : JSON.parse(value) as T;
}

function nullableEncryptedJsonField<T>(row: PgRow, key: string, secretKey: Buffer): T | undefined {
  const value = nullableStringField(row, key);
  return value === undefined ? undefined : decryptConfiguration(value, secretKey) as T;
}

function requiredJsonString(value: JsonObject, key: string): string {
  const field = value[key];
  if (typeof field !== 'string') throw new Error('Stored application credentials are invalid');
  return field;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function stringField(row: PgRow, key: string): string {
  const value = row[key];
  if (typeof value !== 'string') throw new TypeError('Invalid PostgreSQL row field: ' + key);
  return value;
}

function nullableStringField(row: PgRow, key: string): string | undefined {
  const value = row[key];
  if (value === null || value === undefined) return undefined;
  if (typeof value !== 'string') throw new TypeError('Invalid PostgreSQL row field: ' + key);
  return value;
}

function integerField(row: PgRow, key: string): number {
  const value = row[key];
  const number = typeof value === 'string' && /^-?\d+$/u.test(value) ? Number(value) : value;
  if (typeof number !== 'number' || !Number.isSafeInteger(number)) {
    throw new TypeError('Invalid PostgreSQL row field: ' + key);
  }
  return number;
}

function nullableIntegerField(row: PgRow, key: string): number | undefined {
  if (row[key] === null || row[key] === undefined) return undefined;
  return integerField(row, key);
}

function statusCounts<T extends string>(rows: PgRow[], statuses: readonly T[]): Record<T, number> {
  const counts = Object.fromEntries(statuses.map((status) => [status, 0])) as Record<T, number>;
  for (const row of rows) {
    const status = stringField(row, 'status');
    if (Object.hasOwn(counts, status)) counts[status as T] = integerField(row, 'count');
  }
  return counts;
}
