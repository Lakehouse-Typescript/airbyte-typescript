import Database from 'better-sqlite3';
import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { hostname } from 'node:os';
import { dirname, resolve } from 'node:path';
import type { SyncProgress, SyncResult } from '../engine/sync.js';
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
import { missingScheduledRunsPage, recoverNextScheduledRun } from './schedule-recovery.js';
import { nextScheduledRunAfterJob } from './scheduling.js';
import type { JobAttemptReference, PreviousJobClaim } from './job-claim.js';
export { SourceWorkspaceMoveConflictError } from './repository-errors.js';
import type {
  ApplicationCredentials,
  ApplicationResource,
  ConnectionResource,
  ConnectionConfigurations,
  ConnectionSchedule,
  ConnectorDefinitionResource,
  ConnectorDefinitionRole,
  CreateConnectorDefinitionInput,
  CreateDeclarativeSourceDefinitionInput,
  CreateConnectionInput,
  CreateDestinationInput,
  CreateSourceInput,
  DestinationResource,
  JobAttemptResource,
  JobEvent,
  JobListFilter,
  JobResource,
  JobRetryState,
  JobStatus,
  OAuthActorType,
  Page,
  PendingWebhookDelivery,
  SchemaChangePolicy,
  SourceResource,
  TagResource,
  WorkspaceResource,
  WorkspaceWebhookEventType,
  DeclarativeSourceDefinitionResource,
} from './types.js';
import type {
  AirbyteFailureType,
  AirbyteCatalog,
  AirbyteLogEnvelope,
  AirbyteStateMessage,
  AirbyteTraceEnvelope,
  ConfiguredAirbyteCatalog,
  JsonObject,
  StreamDescriptor,
} from '../protocol/types.js';
import {
  activateJobCatalogGenerations,
  maximumSyncId,
  prepareClearCatalog,
  prepareRefreshCatalog,
  prepareSyncCatalog,
  preserveCatalogGenerationMetadata,
} from './catalog-generations.js';
import type { StreamGenerationMap } from './catalog-generations.js';
import { nextJobRetryState, workerOwnershipLostMessage, workerStoppedMessage } from './job-retry.js';
import { completeMappingRefresh, mappingRefreshBlocksSync, requiredMappingRefreshStreams } from './mapping-refresh.js';

type SqlRow = Record<string, unknown>;
const encryptedConfigurationMarker = '__airbyte_typescript_encrypted_configuration_v1';

export interface ClaimedJob {
  job: JobResource;
  retryState: JobRetryState;
  previous: PreviousJobClaim;
}

export interface JobCompletion {
  attemptNumber: number;
  progress: SyncProgress;
}

export interface JobFailureCompletion extends JobCompletion {
  failureType?: AirbyteFailureType;
}

export interface UnstartedJobFailure {
  message: string;
  retryState: JobRetryState;
  nextAttemptAt?: string;
}

export interface ControlPlaneMetricsSnapshot {
  jobsByStatus: Record<JobStatus, number>;
  attemptsByStatus: Record<JobAttemptResource['status'], number>;
  connectionsByStatus: Record<ConnectionResource['status'], number>;
  queuedJobs: number;
  retryWaitingJobs: number;
  oldestQueuedAt?: string;
  recordsRead: number;
  checkpointedRecordCountAttempts: number;
  recordsPassedToDestination: number;
  recordsCommitted: number;
  recordsRejected: number;
  checkpointsCommitted: number;
  webhookDeliveriesByStatus: Record<'pending' | 'sending' | 'delivered' | 'failed', number>;
}

export interface ActorDeletionResult {
  status: 'deleted' | 'busy' | 'missing';
  connectionIds: string[];
}

export interface WorkspaceDeletionResult {
  status: 'deleted' | 'busy' | 'last' | 'missing';
  connectionIds: string[];
}

export type Awaitable<T> = T | Promise<T>;

export interface ControlPlaneSyncRepository {
  close(): void;
  acquireWorkerOwnership(ownerId: string): boolean;
  releaseWorkerOwnership(ownerId: string): void;
  verifyWorkerOwnership?(): boolean;
  getOperationalMetrics(): ControlPlaneMetricsSnapshot;
  hasApplications(): boolean;
  listApplications(): ApplicationResource[];
  getApplication(applicationId: string): ApplicationResource | undefined;
  getApplicationByClientId(clientId: string): ApplicationResource | undefined;
  getApplicationCredentials(clientId: string): ApplicationCredentials | undefined;
  createApplication(name: string, credentials?: ApplicationCredentials): ApplicationResource | undefined;
  deleteApplication(applicationId: string): ApplicationResource | undefined;
  getDefaultWorkspace(): WorkspaceResource;
  getWorkspace(workspaceId: string): WorkspaceResource | undefined;
  listWorkspaces(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted: boolean,
  ): Page<WorkspaceResource>;
  createWorkspace(name: string, notifications?: JsonObject): WorkspaceResource;
  updateWorkspace(workspace: WorkspaceResource): WorkspaceResource | undefined;
  claimWebhookDeliveries(now: string, limit: number): PendingWebhookDelivery[];
  completeWebhookDelivery(deliveryId: string): void;
  retryWebhookDelivery(
    deliveryId: string,
    nextAttemptAt: string,
    message: string,
    exhausted: boolean,
  ): void;
  recoverWebhookDeliveries(): void;
  deleteWorkspace(workspaceId: string): WorkspaceDeletionResult;
  setWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
    configuration: JsonObject,
  ): void;
  getWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
  ): JsonObject | undefined;
  createOAuthRequest(workspaceId: string, state: string, context: JsonObject, expiresAt: string): void;
  consumeOAuthRequest(state: string): JsonObject | undefined;
  createTag(tag: Omit<TagResource, 'tagId'>): TagResource | undefined;
  getTag(tagId: string): TagResource | undefined;
  listTags(workspaceIds?: string[]): TagResource[];
  updateTag(tag: TagResource): TagResource | undefined;
  deleteTag(tagId: string): boolean;
  createConnectorDefinition(input: CreateConnectorDefinitionInput): ConnectorDefinitionResource;
  getConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): ConnectorDefinitionResource | undefined;
  updateConnectorDefinition(definition: ConnectorDefinitionResource): ConnectorDefinitionResource | undefined;
  deleteConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): 'deleted' | 'in-use' | 'missing';
  listConnectorDefinitions(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    limit: number,
    offset: number,
  ): Page<ConnectorDefinitionResource>;
  createDeclarativeSourceDefinition(
    input: CreateDeclarativeSourceDefinitionInput,
  ): DeclarativeSourceDefinitionResource;
  getDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): DeclarativeSourceDefinitionResource | undefined;
  updateDeclarativeSourceDefinition(
    definition: DeclarativeSourceDefinitionResource,
  ): DeclarativeSourceDefinitionResource | undefined;
  deleteDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): 'deleted' | 'in-use' | 'missing';
  listDeclarativeSourceDefinitions(
    workspaceId: string,
    limit: number,
    offset: number,
  ): Page<DeclarativeSourceDefinitionResource>;
  createSource(input: CreateSourceInput): SourceResource;
  getSource(sourceId: string): SourceResource | undefined;
  updateSource(source: SourceResource): SourceResource;
  updateSourceConfiguration(sourceId: string, configuration: JsonObject): SourceResource;
  deleteSource(sourceId: string): ActorDeletionResult;
  listSources(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted?: boolean,
  ): Page<SourceResource>;
  createDestination(input: CreateDestinationInput): DestinationResource;
  getDestination(destinationId: string): DestinationResource | undefined;
  updateDestination(destination: DestinationResource): DestinationResource;
  updateDestinationConfiguration(destinationId: string, configuration: JsonObject): DestinationResource;
  deleteDestination(destinationId: string): ActorDeletionResult;
  listDestinations(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted?: boolean,
  ): Page<DestinationResource>;
  createSecret(workspaceId: string, value: string, previousCoordinate?: string): string;
  getSecret(workspaceId: string, coordinate: string): string | undefined;
  deleteSecret(coordinate: string): void;
  createConnection(input: CreateConnectionInput): ConnectionResource;
  getConnection(connectionId: string): ConnectionResource | undefined;
  getConnectionState(connectionId: string): AirbyteStateMessage[] | undefined;
  saveConnectionState(connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference): void;
  initializeConnectionState(connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference): AirbyteStateMessage[];
  updateConnection(connection: ConnectionResource, expected?: ConnectionResource): ConnectionResource;
  updateConnectionWithNotification(
    connection: ConnectionResource,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    expected?: ConnectionResource,
  ): ConnectionResource;
  prepareSyncJobCatalog(
    jobId: string,
    catalog: ConfiguredAirbyteCatalog,
    configurations: ConnectionConfigurations,
    sourceCatalog: AirbyteCatalog,
    pendingSourceCatalog?: AirbyteCatalog,
    notification?: { eventType: WorkspaceWebhookEventType; details: JsonObject },
    expected?: ConnectionResource,
  ): ConfiguredAirbyteCatalog;
  deleteConnection(connectionId: string): 'deleted' | 'busy' | 'missing';
  listConnections(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted?: boolean,
  ): Page<ConnectionResource>;
  createJob(
    connectionId: string,
    jobType?: JobResource['jobType'],
    streamDescriptors?: StreamDescriptor[],
    refreshMode?: JobResource['refreshMode'],
    triggeredBy?: JobResource['triggeredBy'],
  ): JobResource;
  getJob(jobId: string): JobResource | undefined;
  getJobCatalog(jobId: string): ConfiguredAirbyteCatalog | undefined;
  activateJobGenerations(jobId: string): void;
  isJobStateResetComplete(jobId: string): boolean;
  markJobStateResetComplete(jobId: string): void;
  listJobs(filter: JobListFilter, limit: number, offset: number): Page<JobResource>;
  listJobEvents(jobId: string, limit: number, offset: number): Page<JobEvent>;
  listJobAttempts(jobId: string): JobAttemptResource[];
  startJobAttempt(jobId: string, attemptNumber: number): JobAttemptResource;
  finishJobAttempt(
    jobId: string,
    attemptNumber: number,
    status: Extract<JobAttemptResource['status'], 'succeeded' | 'failed' | 'cancelled'>,
    progress: SyncProgress,
    errorMessage?: string,
    failureType?: AirbyteFailureType,
  ): void;
  claimNextJob(): ClaimedJob | undefined;
  returnUnstartedJob(claim: ClaimedJob, cancelled?: boolean): void;
  recordUnstartedJobFailure?(jobId: string, failure: UnstartedJobFailure): void;
  releaseJobClaim?(jobId: string): void;
  requestJobCancellation?(jobId: string): boolean;
  getRequestedCancellationJobIds?(jobIds: string[]): string[];
  scheduleJobRetry(
    jobId: string,
    retryState: JobRetryState,
    nextAttemptAt: string,
    errorMessage: string,
    attemptNumber: number,
    completion?: JobFailureCompletion,
  ): void;
  recoverRunningJobs(): void;
  recoverOrphanedJobs?(): void;
  claimDueSchedules(now: string, limit: number): JobResource[];
  setNextRunAt(connectionId: string, nextRunAt: string | undefined): void;
  rescheduleConnection(connectionId: string, after: Date, startedAt?: Date): void;
  completeJob(jobId: string, result: NonNullable<JobResource['result']>, completion?: JobCompletion): void;
  failJob(jobId: string, message: string, completion?: JobFailureCompletion): void;
  cancelQueuedJob(jobId: string): boolean;
  cancelJob(jobId: string, completion?: JobCompletion): boolean;
  appendJobEvent(
    jobId: string,
    message: AirbyteLogEnvelope | AirbyteTraceEnvelope,
    attemptNumber?: number,
  ): void;
}

type AwaitableRepositoryMethod<Method> = NonNullable<Method> extends (...args: infer Args) => infer Result
  ? (...args: Args) => Awaitable<Result>
  : never;

export type ControlPlaneRepository = {
  [Method in keyof ControlPlaneSyncRepository]: AwaitableRepositoryMethod<ControlPlaneSyncRepository[Method]>;
} & {
  onWorkerOwnershipLost?(listener: () => void): () => void;
};

export class SqliteControlPlaneStore implements ControlPlaneSyncRepository, ControlPlaneRepository {
  private readonly database: Database.Database;
  private readonly configurationKey: Buffer;
  private readonly claimedJobIds = new Set<string>();
  private readonly claimedWebhookDeliveryIds = new Set<string>();
  private ownedWorkerId: string | undefined;

  constructor(readonly path: string, secretsKey = process.env.AIRBYTE_SECRETS_KEY) {
    if (!secretsKey || secretsKey.length < 32) {
      throw new Error('AIRBYTE_SECRETS_KEY must contain at least 32 characters');
    }
    this.configurationKey = createHash('sha256').update(secretsKey, 'utf8').digest();
    if (path !== ':memory:') mkdirSync(dirname(resolve(path)), { recursive: true });
    this.database = new Database(path);
    this.database.pragma('foreign_keys = ON');
    this.database.pragma('journal_mode = WAL');
    this.database.pragma('synchronous = FULL');
    this.database.pragma('busy_timeout = 5000');
    this.database.exec(
      'CREATE TABLE IF NOT EXISTS applications (' +
      'application_id TEXT PRIMARY KEY, slot INTEGER NOT NULL DEFAULT 1 UNIQUE CHECK (slot = 1), ' +
      'name TEXT NOT NULL, client_id TEXT NOT NULL UNIQUE, credentials_json TEXT NOT NULL, ' +
      'created_at INTEGER NOT NULL);' +
      'CREATE TABLE IF NOT EXISTS workspaces (' +
      'workspace_id TEXT PRIMARY KEY, name TEXT NOT NULL, notifications_json TEXT, created_at TEXT NOT NULL, deleted_at TEXT);' +
      'CREATE TABLE IF NOT EXISTS tags (' +
      'tag_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'name TEXT NOT NULL, color TEXT NOT NULL, UNIQUE (workspace_id, name));' +
      'CREATE INDEX IF NOT EXISTS tags_workspace_idx ON tags(workspace_id, name, tag_id);' +
      'CREATE UNIQUE INDEX IF NOT EXISTS tags_id_workspace_uidx ON tags(tag_id, workspace_id);' +
      'CREATE TABLE IF NOT EXISTS workspace_oauth_credentials (' +
      'workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), actor_type TEXT NOT NULL, ' +
      'name TEXT NOT NULL, configuration_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, ' +
      'PRIMARY KEY (workspace_id, actor_type, name));' +
      'CREATE TABLE IF NOT EXISTS oauth_requests (' +
      'state_hash TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'context_json TEXT NOT NULL, expires_at TEXT NOT NULL, created_at TEXT NOT NULL);' +
      'CREATE TABLE IF NOT EXISTS connector_definitions (' +
      'definition_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'role TEXT NOT NULL, name TEXT NOT NULL, docker_repository TEXT NOT NULL, docker_image_tag TEXT NOT NULL, ' +
      'documentation_url TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, ' +
      'UNIQUE (workspace_id, role, name));' +
      'CREATE INDEX IF NOT EXISTS connector_definitions_workspace_idx ' +
      'ON connector_definitions(workspace_id, role, created_at, definition_id);' +
      'CREATE TABLE IF NOT EXISTS declarative_source_definitions (' +
      'definition_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'name TEXT NOT NULL, manifest_json TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 0, ' +
      'created_at TEXT NOT NULL, updated_at TEXT NOT NULL, UNIQUE (workspace_id, name));' +
      'CREATE INDEX IF NOT EXISTS declarative_source_definitions_workspace_idx ' +
      'ON declarative_source_definitions(workspace_id, created_at, definition_id);' +
      'CREATE TABLE IF NOT EXISTS sources (' +
      'source_id TEXT PRIMARY KEY, name TEXT NOT NULL, source_type TEXT NOT NULL, ' +
      'workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'configuration_json TEXT NOT NULL, connector_json TEXT NOT NULL, ' +
      'connector_definition_id TEXT REFERENCES connector_definitions(definition_id), ' +
      'declarative_source_definition_id TEXT REFERENCES declarative_source_definitions(definition_id), ' +
      'created_at TEXT NOT NULL, deleted_at TEXT);' +
      'CREATE INDEX IF NOT EXISTS sources_workspace_idx ON sources(workspace_id, created_at);' +
      'CREATE TABLE IF NOT EXISTS destinations (' +
      'destination_id TEXT PRIMARY KEY, name TEXT NOT NULL, destination_type TEXT NOT NULL, ' +
      'workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'configuration_json TEXT NOT NULL, connector_json TEXT NOT NULL, ' +
      'connector_definition_id TEXT REFERENCES connector_definitions(definition_id), created_at TEXT NOT NULL, deleted_at TEXT);' +
      'CREATE INDEX IF NOT EXISTS destinations_workspace_idx ON destinations(workspace_id, created_at);' +
      'CREATE TABLE IF NOT EXISTS airbyte_secrets (' +
      'secret_coordinate TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), ' +
      'secret_json TEXT NOT NULL, created_at TEXT NOT NULL);' +
      'CREATE TABLE IF NOT EXISTS connections (' +
      'connection_id TEXT PRIMARY KEY, name TEXT NOT NULL, source_id TEXT NOT NULL REFERENCES sources(source_id), ' +
      'destination_id TEXT NOT NULL REFERENCES destinations(destination_id), ' +
      'workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id), schedule_type TEXT NOT NULL, ' +
      'schedule_json TEXT NOT NULL, next_run_at TEXT, schedule_exhausted INTEGER NOT NULL DEFAULT 0, ' +
      'status TEXT NOT NULL, schema_change_policy TEXT NOT NULL DEFAULT \'propagate_all\', ' +
      'namespace_definition TEXT NOT NULL DEFAULT \'destination\', namespace_format TEXT, prefix TEXT NOT NULL DEFAULT \'\', ' +
      'catalog_json TEXT, configurations_json TEXT, source_catalog_json TEXT, pending_source_catalog_json TEXT, ' +
      'sync_id INTEGER NOT NULL DEFAULT 0, stream_generations_json TEXT NOT NULL DEFAULT \'{}\', deleted_at TEXT, ' +
      'created_at TEXT NOT NULL, updated_at TEXT NOT NULL);' +
      'CREATE INDEX IF NOT EXISTS connections_workspace_idx ON connections(workspace_id, created_at);' +
      'CREATE UNIQUE INDEX IF NOT EXISTS connections_id_workspace_uidx ON connections(connection_id, workspace_id);' +
      'CREATE TABLE IF NOT EXISTS connection_states (' +
      'connection_id TEXT PRIMARY KEY REFERENCES connections(connection_id) ON DELETE CASCADE, state_json TEXT NOT NULL);' +
      'CREATE TABLE IF NOT EXISTS connection_tags (' +
      'connection_id TEXT NOT NULL, tag_id TEXT NOT NULL, workspace_id TEXT NOT NULL, ' +
      'PRIMARY KEY (connection_id, tag_id), ' +
      'FOREIGN KEY (connection_id, workspace_id) REFERENCES connections(connection_id, workspace_id) ON DELETE CASCADE, ' +
      'FOREIGN KEY (tag_id, workspace_id) REFERENCES tags(tag_id, workspace_id) ON DELETE CASCADE);' +
      'CREATE INDEX IF NOT EXISTS connection_tags_workspace_tag_idx ON connection_tags(workspace_id, tag_id, connection_id);' +
      'CREATE TABLE IF NOT EXISTS jobs (' +
      'job_id TEXT PRIMARY KEY, connection_id TEXT NOT NULL REFERENCES connections(connection_id), ' +
      'job_type TEXT NOT NULL, status TEXT NOT NULL, triggered_by TEXT NOT NULL DEFAULT \'manual\', ' +
      'created_at TEXT NOT NULL, updated_at TEXT NOT NULL, ' +
      'started_at TEXT, next_attempt_at TEXT, ended_at TEXT, result_json TEXT, error_message TEXT, cancel_requested_at TEXT, ' +
      'catalog_json TEXT, stream_descriptors_json TEXT, refresh_mode TEXT, ' +
      'state_reset_complete INTEGER NOT NULL DEFAULT 0, ' +
      'complete_failures INTEGER NOT NULL DEFAULT 0, partial_failures INTEGER NOT NULL DEFAULT 0, ' +
      'successive_complete_failures INTEGER NOT NULL DEFAULT 0);' +
      'CREATE INDEX IF NOT EXISTS jobs_queue_idx ON jobs(status, created_at);' +
      'CREATE INDEX IF NOT EXISTS jobs_connection_idx ON jobs(connection_id, created_at);' +
      'CREATE TABLE IF NOT EXISTS job_events (' +
      'sequence INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE, ' +
      'created_at TEXT NOT NULL, message_json TEXT NOT NULL, attempt_number INTEGER);' +
      'CREATE INDEX IF NOT EXISTS job_events_job_idx ON job_events(job_id, sequence);',
    );
    this.database.exec(
      'CREATE TABLE IF NOT EXISTS job_attempts (' +
      'job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE, attempt_number INTEGER NOT NULL, ' +
      'status TEXT NOT NULL, started_at TEXT NOT NULL, updated_at TEXT NOT NULL, ended_at TEXT, ' +
      'records_read INTEGER NOT NULL DEFAULT 0, records_passed_to_destination INTEGER NOT NULL DEFAULT 0, ' +
      'records_committed INTEGER NOT NULL DEFAULT 0, records_rejected INTEGER NOT NULL DEFAULT 0, ' +
      'checkpoints_committed INTEGER NOT NULL DEFAULT 0, error_message TEXT, failure_type TEXT, ' +
      'PRIMARY KEY (job_id, attempt_number));' +
      'CREATE INDEX IF NOT EXISTS job_attempts_job_idx ON job_attempts(job_id, attempt_number);',
    );
    this.database.exec(
      'CREATE TABLE IF NOT EXISTS webhook_deliveries (' +
      'delivery_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE, ' +
      'event_type TEXT NOT NULL, status TEXT NOT NULL, delivery_json TEXT NOT NULL, ' +
      'attempt_count INTEGER NOT NULL DEFAULT 0, next_attempt_at TEXT NOT NULL, ' +
      'created_at TEXT NOT NULL, updated_at TEXT NOT NULL, delivered_at TEXT, last_error TEXT);' +
      'CREATE INDEX IF NOT EXISTS webhook_deliveries_queue_idx ' +
      'ON webhook_deliveries(status, next_attempt_at, created_at);',
    );
    this.database.exec(
      'CREATE TABLE IF NOT EXISTS worker_ownership (' +
      'owner_key TEXT PRIMARY KEY CHECK (owner_key = \'sync_runner\'), owner_id TEXT NOT NULL, ' +
      'process_id INTEGER NOT NULL, host_name TEXT NOT NULL, started_at TEXT NOT NULL);',
    );
    this.ensureColumn('connections', 'schedule_json', "TEXT NOT NULL DEFAULT '{\"scheduleType\":\"manual\"}'");
    this.ensureColumn('connections', 'next_run_at', 'TEXT');
    this.ensureColumn('connections', 'schedule_exhausted', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('connections', 'mapping_refresh_required', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('connections', 'configurations_json', 'TEXT');
    this.ensureColumn('connections', 'schema_change_policy', "TEXT NOT NULL DEFAULT 'propagate_all'");
    this.ensureColumn('connections', 'namespace_definition', "TEXT NOT NULL DEFAULT 'destination'");
    this.ensureColumn('connections', 'namespace_format', 'TEXT');
    this.ensureColumn('connections', 'prefix', "TEXT NOT NULL DEFAULT ''");
    this.ensureColumn('connections', 'source_catalog_json', 'TEXT');
    this.ensureColumn('connections', 'pending_source_catalog_json', 'TEXT');
    this.ensureColumn('connections', 'sync_id', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('connections', 'stream_generations_json', "TEXT NOT NULL DEFAULT '{}'");
    this.ensureColumn('connections', 'deleted_at', 'TEXT');
    this.ensureColumn('workspaces', 'notifications_json', 'TEXT');
    this.ensureColumn('workspaces', 'deleted_at', 'TEXT');
    this.ensureColumn(
      'sources',
      'connector_definition_id',
      'TEXT REFERENCES connector_definitions(definition_id)',
    );
    this.ensureColumn(
      'sources',
      'declarative_source_definition_id',
      'TEXT REFERENCES declarative_source_definitions(definition_id)',
    );
    this.ensureColumn('sources', 'deleted_at', 'TEXT');
    this.ensureColumn(
      'destinations',
      'connector_definition_id',
      'TEXT REFERENCES connector_definitions(definition_id)',
    );
    this.ensureColumn('destinations', 'deleted_at', 'TEXT');
    this.ensureColumn('jobs', 'triggered_by', "TEXT NOT NULL DEFAULT 'manual'");
    this.ensureColumn('jobs', 'catalog_json', 'TEXT');
    this.ensureColumn('jobs', 'stream_descriptors_json', 'TEXT');
    this.ensureColumn('jobs', 'refresh_mode', 'TEXT');
    this.ensureColumn('jobs', 'state_reset_complete', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('jobs', 'next_attempt_at', 'TEXT');
    this.ensureColumn('jobs', 'cancel_requested_at', 'TEXT');
    this.ensureColumn('jobs', 'complete_failures', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('jobs', 'partial_failures', 'INTEGER NOT NULL DEFAULT 0');
    this.ensureColumn('jobs', 'successive_complete_failures', 'INTEGER NOT NULL DEFAULT 0');
    this.database.exec(
      'CREATE INDEX IF NOT EXISTS jobs_retry_idx ON jobs(status, next_attempt_at, created_at)',
    );
    this.ensureColumn('job_events', 'attempt_number', 'INTEGER');
    this.ensureColumn('job_attempts', 'record_counts_scope', 'TEXT');
    this.ensureDefaultWorkspace();
    this.migrateConfigurationStorage();
    this.reconcileMappingRefreshScheduleStatus();
  }

  /** Calls `close()` at the end of a `using` scope. */
  [Symbol.dispose](): void {
    this.close();
  }

  close(): void {
    this.database.close();
  }

  acquireWorkerOwnership(ownerId: string): boolean {
    const acquire = this.database.transaction((id: string, processId: number, hostName: string) => {
      const existing = this.database.prepare(
        'SELECT owner_id, process_id, host_name FROM worker_ownership WHERE owner_key = ?',
      ).get('sync_runner') as SqlRow | undefined;
      const now = new Date().toISOString();
      if (!existing) {
        this.database.prepare(
          'INSERT INTO worker_ownership (owner_key, owner_id, process_id, host_name, started_at) ' +
          'VALUES (?, ?, ?, ?, ?)',
        ).run('sync_runner', id, processId, hostName, now);
        return true;
      }

      if (stringField(existing, 'owner_id') === id) return true;
      if (stringField(existing, 'host_name') !== hostName
        || isOwnerProcessRunning(integerField(existing, 'process_id'))) {
        return false;
      }

      return this.database.prepare(
        'UPDATE worker_ownership SET owner_id = ?, process_id = ?, host_name = ?, started_at = ? ' +
        'WHERE owner_key = ?',
      ).run(id, processId, hostName, now, 'sync_runner').changes === 1;
    });
    const acquired = acquire.immediate(ownerId, process.pid, hostname());
    if (acquired) this.ownedWorkerId = ownerId;
    return acquired;
  }

  releaseWorkerOwnership(ownerId: string): void {
    this.database.prepare(
      'DELETE FROM worker_ownership WHERE owner_key = ? AND owner_id = ?',
    ).run('sync_runner', ownerId);
    if (this.ownedWorkerId === ownerId) this.ownedWorkerId = undefined;
  }

  verifyWorkerOwnership(): boolean {
    if (this.ownedWorkerId === undefined) return false;
    const row = this.database.prepare(
      'SELECT owner_id FROM worker_ownership WHERE owner_key = ?',
    ).get('sync_runner') as SqlRow | undefined;
    return row?.owner_id === this.ownedWorkerId;
  }

  hasApplications(): boolean {
    return this.database.prepare('SELECT 1 FROM applications LIMIT 1').get() !== undefined;
  }

  listApplications(): ApplicationResource[] {
    const rows = this.database.prepare(
      'SELECT * FROM applications ORDER BY created_at, application_id',
    ).all() as SqlRow[];
    return rows.map((row) => applicationFromRow(row, this.configurationKey));
  }

  getApplication(applicationId: string): ApplicationResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM applications WHERE application_id = ?',
    ).get(applicationId) as SqlRow | undefined;
    return row ? applicationFromRow(row, this.configurationKey) : undefined;
  }

  getApplicationByClientId(clientId: string): ApplicationResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM applications WHERE client_id = ?',
    ).get(clientId) as SqlRow | undefined;
    return row ? applicationFromRow(row, this.configurationKey) : undefined;
  }

  getApplicationCredentials(clientId: string): ApplicationCredentials | undefined {
    const row = this.database.prepare(
      'SELECT client_id, credentials_json FROM applications WHERE client_id = ?',
    ).get(clientId) as SqlRow | undefined;
    if (!row) return undefined;
    const credentials = decryptConfiguration(stringField(row, 'credentials_json'), this.configurationKey);
    const tokenSigningKey = credentials.tokenSigningKey;
    return {
      clientId: stringField(row, 'client_id'),
      clientSecret: requiredJsonString(credentials, 'clientSecret'),
      ...(typeof tokenSigningKey === 'string' && tokenSigningKey.length > 0 ? { tokenSigningKey } : {}),
    };
  }

  createApplication(name: string, credentials?: ApplicationCredentials): ApplicationResource | undefined {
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
    const create = this.database.transaction((): ApplicationResource | undefined => {
      const existing = this.database.prepare('SELECT 1 FROM applications LIMIT 1').get();
      if (existing) return undefined;
      this.database.prepare(
        'INSERT INTO applications (application_id, name, client_id, credentials_json, created_at) ' +
        'VALUES (?, ?, ?, ?, ?)',
      ).run(application.id, application.name, application.clientId, credentialsJson, application.createdAt);
      return application;
    });
    return create.immediate();
  }

  deleteApplication(applicationId: string): ApplicationResource | undefined {
    const remove = this.database.transaction((id: string): ApplicationResource | undefined => {
      const application = this.getApplication(id);
      if (!application) return undefined;
      this.database.prepare('DELETE FROM applications WHERE application_id = ?').run(id);
      return application;
    });
    return remove.immediate(applicationId);
  }

  getDefaultWorkspace(): WorkspaceResource {
    const row = this.database.prepare(
      'SELECT * FROM workspaces WHERE deleted_at IS NULL ORDER BY created_at, workspace_id LIMIT 1',
    ).get() as SqlRow | undefined;
    if (!row) throw new Error('The local workspace has not been initialized');
    return workspaceFromRow(row, this.configurationKey);
  }

  getWorkspace(workspaceId: string): WorkspaceResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL',
    ).get(workspaceId) as SqlRow | undefined;
    return row ? workspaceFromRow(row, this.configurationKey) : undefined;
  }

  listWorkspaces(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted: boolean,
  ): Page<WorkspaceResource> {
    const filter = workspaceFilter('workspace_id', workspaceIds);
    const deletedFilter = includeDeleted
      ? ''
      : filter.sql.length === 0 ? ' WHERE deleted_at IS NULL' : ' AND deleted_at IS NULL';
    return this.page(
      'workspaces',
      'SELECT * FROM workspaces' + filter.sql + deletedFilter + ' ORDER BY created_at, workspace_id',
      filter.parameters,
      limit,
      offset,
      (row) => workspaceFromRow(row, this.configurationKey),
    );
  }

  createWorkspace(name: string, notifications?: JsonObject): WorkspaceResource {
    const workspace: WorkspaceResource = {
      workspaceId: randomUUID(),
      name,
      ...(notifications === undefined ? {} : { notifications }),
      createdAt: new Date().toISOString(),
    };
    this.database.prepare(
      'INSERT INTO workspaces (workspace_id, name, notifications_json, created_at) VALUES (?, ?, ?, ?)',
    ).run(
      workspace.workspaceId,
      workspace.name,
      workspace.notifications === undefined
        ? null
        : encryptConfiguration(workspace.notifications, this.configurationKey),
      workspace.createdAt,
    );
    return workspace;
  }

  updateWorkspace(workspace: WorkspaceResource): WorkspaceResource | undefined {
    const result = this.database.prepare(
      'UPDATE workspaces SET name = ?, notifications_json = ? WHERE workspace_id = ? AND deleted_at IS NULL',
    ).run(
      workspace.name,
      workspace.notifications === undefined
        ? null
        : encryptConfiguration(workspace.notifications, this.configurationKey),
      workspace.workspaceId,
    );
    return result.changes === 1 ? this.getWorkspace(workspace.workspaceId) : undefined;
  }

  claimWebhookDeliveries(now: string, limit: number): PendingWebhookDelivery[] {
    const claim = this.database.transaction(() => {
      const rows = this.database.prepare(
        'SELECT delivery_id, delivery_json, attempt_count FROM webhook_deliveries ' +
        'WHERE status = ? AND next_attempt_at <= ? ORDER BY created_at, delivery_id LIMIT ?',
      ).all('pending', now, limit) as SqlRow[];
      const deliveries: PendingWebhookDelivery[] = [];
      const update = this.database.prepare(
        'UPDATE webhook_deliveries SET status = ?, attempt_count = attempt_count + 1, updated_at = ? ' +
        'WHERE delivery_id = ? AND status = ?',
      );
      for (const row of rows) {
        const deliveryId = stringField(row, 'delivery_id');
        const result = update.run('sending', now, deliveryId, 'pending');
        if (result.changes !== 1) continue;
        const delivery = decryptConfiguration(stringField(row, 'delivery_json'), this.configurationKey);
        if (typeof delivery.url !== 'string' || !isJsonObject(delivery.payload)) {
          this.database.prepare(
            'UPDATE webhook_deliveries SET status = ?, last_error = ?, updated_at = ? WHERE delivery_id = ?',
          ).run('failed', 'Stored webhook delivery is invalid', now, deliveryId);
          continue;
        }
        deliveries.push({
          deliveryId,
          url: delivery.url,
          payload: delivery.payload,
          attemptCount: integerField(row, 'attempt_count') + 1,
        });
      }
      return deliveries;
    });
    const deliveries = claim.immediate();
    for (const delivery of deliveries) this.claimedWebhookDeliveryIds.add(delivery.deliveryId);
    return deliveries;
  }

  completeWebhookDelivery(deliveryId: string): void {
    const now = new Date().toISOString();
    try {
      this.database.prepare(
        'UPDATE webhook_deliveries SET status = ?, delivered_at = ?, updated_at = ?, last_error = NULL ' +
        'WHERE delivery_id = ? AND status = ?',
      ).run('delivered', now, now, deliveryId, 'sending');
    } finally {
      this.claimedWebhookDeliveryIds.delete(deliveryId);
    }
  }

  retryWebhookDelivery(
    deliveryId: string,
    nextAttemptAt: string,
    message: string,
    exhausted: boolean,
  ): void {
    const now = new Date().toISOString();
    try {
      this.database.prepare(
        'UPDATE webhook_deliveries SET status = ?, next_attempt_at = ?, updated_at = ?, last_error = ? ' +
        'WHERE delivery_id = ? AND status = ?',
      ).run(exhausted ? 'failed' : 'pending', nextAttemptAt, now, message, deliveryId, 'sending');
    } finally {
      this.claimedWebhookDeliveryIds.delete(deliveryId);
    }
  }

  recoverWebhookDeliveries(): void {
    const recover = this.database.transaction(() => {
      if (!this.verifyWorkerOwnership()) return;
      const now = new Date().toISOString();
      const sending = this.database.prepare(
        'SELECT delivery_id FROM webhook_deliveries WHERE status = ?',
      ).all('sending') as SqlRow[];
      const update = this.database.prepare(
        'UPDATE webhook_deliveries SET status = ?, next_attempt_at = ?, updated_at = ? ' +
        'WHERE delivery_id = ? AND status = ?',
      );
      for (const row of sending) {
        const deliveryId = stringField(row, 'delivery_id');
        if (!this.claimedWebhookDeliveryIds.has(deliveryId)) update.run('pending', now, now, deliveryId, 'sending');
      }
    });
    recover.immediate();
  }

  deleteWorkspace(workspaceId: string): WorkspaceDeletionResult {
    const remove = this.database.transaction((id: string): WorkspaceDeletionResult => {
      const workspace = this.database.prepare(
        'SELECT 1 FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL',
      ).get(id);
      if (!workspace) return { status: 'missing', connectionIds: [] };

      const anotherWorkspace = this.database.prepare(
        'SELECT 1 FROM workspaces WHERE workspace_id <> ? AND deleted_at IS NULL LIMIT 1',
      ).get(id);
      if (!anotherWorkspace) return { status: 'last', connectionIds: [] };

      const connectionRows = this.database.prepare(
        'SELECT connection_id FROM connections WHERE workspace_id = ?',
      ).all(id) as SqlRow[];
      const connectionIds = connectionRows.map((row) => stringField(row, 'connection_id'));
      const activeJob = this.database.prepare(
        'SELECT 1 FROM jobs WHERE connection_id IN (' +
        'SELECT connection_id FROM connections WHERE workspace_id = ?) AND ' +
        '(status IN (?, ?) OR (status = ? AND next_attempt_at IS NOT NULL)) LIMIT 1',
      ).get(id, 'pending', 'running', 'incomplete');
      if (activeJob) return { status: 'busy', connectionIds: [] };

      this.database.prepare(
        'DELETE FROM jobs WHERE connection_id IN (' +
        'SELECT connection_id FROM connections WHERE workspace_id = ?)',
      ).run(id);
      this.database.prepare('DELETE FROM connections WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM sources WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM destinations WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM connector_definitions WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM declarative_source_definitions WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM tags WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM workspace_oauth_credentials WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM oauth_requests WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM airbyte_secrets WHERE workspace_id = ?').run(id);
      this.database.prepare('DELETE FROM webhook_deliveries WHERE workspace_id = ?').run(id);
      this.database.prepare(
        'UPDATE workspaces SET notifications_json = NULL, deleted_at = ? WHERE workspace_id = ?',
      ).run(new Date().toISOString(), id);
      return { status: 'deleted', connectionIds };
    });
    return remove.immediate(workspaceId);
  }

  setWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
    configuration: JsonObject,
  ): void {
    const now = new Date().toISOString();
    this.database.prepare(
      'INSERT INTO workspace_oauth_credentials ' +
      '(workspace_id, actor_type, name, configuration_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ' +
      'ON CONFLICT (workspace_id, actor_type, name) DO UPDATE SET ' +
      'configuration_json = excluded.configuration_json, updated_at = excluded.updated_at',
    ).run(
      workspaceId,
      actorType,
      name,
      encryptConfiguration(configuration, this.configurationKey),
      now,
      now,
    );
  }

  getWorkspaceOAuthCredentials(
    workspaceId: string,
    actorType: OAuthActorType,
    name: string,
  ): JsonObject | undefined {
    const row = this.database.prepare(
      'SELECT configuration_json FROM workspace_oauth_credentials ' +
      'WHERE workspace_id = ? AND actor_type = ? AND name = ?',
    ).get(workspaceId, actorType, name) as SqlRow | undefined;
    return row === undefined
      ? undefined
      : decryptConfiguration(stringField(row, 'configuration_json'), this.configurationKey);
  }

  createOAuthRequest(workspaceId: string, state: string, context: JsonObject, expiresAt: string): void {
    const now = new Date().toISOString();
    this.database.prepare('DELETE FROM oauth_requests WHERE expires_at <= ?').run(now);
    this.database.prepare(
      'INSERT INTO oauth_requests (state_hash, workspace_id, context_json, expires_at, created_at) ' +
      'VALUES (?, ?, ?, ?, ?)',
    ).run(
      createHash('sha256').update(state, 'utf8').digest('hex'),
      workspaceId,
      encryptConfiguration(context, this.configurationKey),
      expiresAt,
      now,
    );
  }

  consumeOAuthRequest(state: string): JsonObject | undefined {
    const stateHash = createHash('sha256').update(state, 'utf8').digest('hex');
    const consume = this.database.transaction((): JsonObject | undefined => {
      const row = this.database.prepare(
        'SELECT context_json, expires_at FROM oauth_requests WHERE state_hash = ?',
      ).get(stateHash) as SqlRow | undefined;
      if (row === undefined) return undefined;
      this.database.prepare('DELETE FROM oauth_requests WHERE state_hash = ?').run(stateHash);
      const expiresAt = Date.parse(stringField(row, 'expires_at'));
      if (!Number.isFinite(expiresAt) || expiresAt <= Date.now()) return undefined;
      return decryptConfiguration(stringField(row, 'context_json'), this.configurationKey);
    });
    return consume.immediate();
  }

  createTag(tag: Omit<TagResource, 'tagId'>): TagResource | undefined {
    const resource: TagResource = { ...tag, tagId: randomUUID() };
    const create = this.database.transaction(() => {
      const row = this.database.prepare(
        'SELECT COUNT(*) AS total FROM tags WHERE workspace_id = ?',
      ).get(resource.workspaceId) as SqlRow | undefined;
      if (row && integerField(row, 'total') >= 100) return undefined;
      this.database.prepare(
        'INSERT INTO tags (tag_id, workspace_id, name, color) VALUES (?, ?, ?, ?)',
      ).run(resource.tagId, resource.workspaceId, resource.name, resource.color);
      return resource;
    });
    return create.immediate();
  }

  getTag(tagId: string): TagResource | undefined {
    const row = this.database.prepare('SELECT * FROM tags WHERE tag_id = ?').get(tagId) as SqlRow | undefined;
    return row ? tagFromRow(row) : undefined;
  }

  listTags(workspaceIds?: string[]): TagResource[] {
    const filter = workspaceFilter('workspace_id', workspaceIds);
    const rows = this.database.prepare(
      'SELECT * FROM tags' + filter.sql + ' ORDER BY name COLLATE NOCASE, tag_id',
    ).all(...filter.parameters) as SqlRow[];
    return rows.map(tagFromRow);
  }

  updateTag(tag: TagResource): TagResource | undefined {
    const result = this.database.prepare(
      'UPDATE tags SET name = ?, color = ? WHERE tag_id = ?',
    ).run(tag.name, tag.color, tag.tagId);
    return result.changes === 1 ? this.getTag(tag.tagId) : undefined;
  }

  deleteTag(tagId: string): boolean {
    const result = this.database.prepare('DELETE FROM tags WHERE tag_id = ?').run(tagId);
    return result.changes === 1;
  }

  createConnectorDefinition(input: CreateConnectorDefinitionInput): ConnectorDefinitionResource {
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
    this.database.prepare(
      'INSERT INTO connector_definitions (' +
      'definition_id, workspace_id, role, name, docker_repository, docker_image_tag, documentation_url, created_at, updated_at' +
      ') VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(
      definition.id,
      definition.workspaceId,
      definition.role,
      definition.name,
      definition.dockerRepository,
      definition.dockerImageTag,
      definition.documentationUrl ?? null,
      definition.createdAt,
      definition.updatedAt,
    );
    return definition;
  }

  getConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): ConnectorDefinitionResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM connector_definitions WHERE workspace_id = ? AND role = ? AND definition_id = ?',
    ).get(workspaceId, role, definitionId) as SqlRow | undefined;
    return row ? connectorDefinitionFromRow(row) : undefined;
  }

  updateConnectorDefinition(
    definition: ConnectorDefinitionResource,
  ): ConnectorDefinitionResource | undefined {
    const result = this.database.prepare(
      'UPDATE connector_definitions SET name = ?, docker_repository = ?, docker_image_tag = ?, ' +
      'documentation_url = ?, updated_at = ? ' +
      'WHERE workspace_id = ? AND role = ? AND definition_id = ?',
    ).run(
      definition.name,
      definition.dockerRepository,
      definition.dockerImageTag,
      definition.documentationUrl ?? null,
      definition.updatedAt,
      definition.workspaceId,
      definition.role,
      definition.id,
    );
    if (result.changes !== 1) return undefined;
    return this.getConnectorDefinition(definition.workspaceId, definition.role, definition.id);
  }

  deleteConnectorDefinition(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    definitionId: string,
  ): 'deleted' | 'in-use' | 'missing' {
    const remove = this.database.transaction((id: string): 'deleted' | 'in-use' | 'missing' => {
      const definition = this.database.prepare(
        'SELECT 1 FROM connector_definitions WHERE workspace_id = ? AND role = ? AND definition_id = ?',
      ).get(workspaceId, role, id);
      if (!definition) return 'missing';
      const table = role === 'source' ? 'sources' : 'destinations';
      const used = this.database.prepare(
        'SELECT 1 FROM ' + table + ' WHERE connector_definition_id = ? LIMIT 1',
      ).get(id);
      if (used) return 'in-use';
      this.database.prepare(
        'DELETE FROM connector_definitions WHERE workspace_id = ? AND role = ? AND definition_id = ?',
      ).run(workspaceId, role, id);
      return 'deleted';
    });
    return remove.immediate(definitionId);
  }

  listConnectorDefinitions(
    workspaceId: string,
    role: ConnectorDefinitionRole,
    limit: number,
    offset: number,
  ): Page<ConnectorDefinitionResource> {
    return this.page(
      'connector_definitions',
      'SELECT * FROM connector_definitions WHERE workspace_id = ? AND role = ? ' +
      'ORDER BY created_at, definition_id',
      [workspaceId, role],
      limit,
      offset,
      connectorDefinitionFromRow,
    );
  }

  createDeclarativeSourceDefinition(
    input: CreateDeclarativeSourceDefinitionInput,
  ): DeclarativeSourceDefinitionResource {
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
    this.database.prepare(
      'INSERT INTO declarative_source_definitions (' +
      'definition_id, workspace_id, name, manifest_json, version, created_at, updated_at' +
      ') VALUES (?, ?, ?, ?, ?, ?, ?)',
    ).run(
      definition.id,
      definition.workspaceId,
      definition.name,
      encryptConfiguration(definition.manifest, this.configurationKey),
      definition.version,
      definition.createdAt,
      definition.updatedAt,
    );
    return definition;
  }

  getDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): DeclarativeSourceDefinitionResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM declarative_source_definitions WHERE workspace_id = ? AND definition_id = ?',
    ).get(workspaceId, definitionId) as SqlRow | undefined;
    return row ? declarativeSourceDefinitionFromRow(row, this.configurationKey) : undefined;
  }

  updateDeclarativeSourceDefinition(
    definition: DeclarativeSourceDefinitionResource,
  ): DeclarativeSourceDefinitionResource | undefined {
    const result = this.database.prepare(
      'UPDATE declarative_source_definitions SET name = ?, manifest_json = ?, version = ?, updated_at = ? ' +
      'WHERE workspace_id = ? AND definition_id = ?',
    ).run(
      definition.name,
      encryptConfiguration(definition.manifest, this.configurationKey),
      definition.version,
      definition.updatedAt,
      definition.workspaceId,
      definition.id,
    );
    if (result.changes !== 1) return undefined;
    return this.getDeclarativeSourceDefinition(definition.workspaceId, definition.id);
  }

  deleteDeclarativeSourceDefinition(
    workspaceId: string,
    definitionId: string,
  ): 'deleted' | 'in-use' | 'missing' {
    const remove = this.database.transaction((id: string): 'deleted' | 'in-use' | 'missing' => {
      const definition = this.database.prepare(
        'SELECT 1 FROM declarative_source_definitions WHERE workspace_id = ? AND definition_id = ?',
      ).get(workspaceId, id);
      if (!definition) return 'missing';
      const used = this.database.prepare(
        'SELECT 1 FROM sources WHERE declarative_source_definition_id = ? LIMIT 1',
      ).get(id);
      if (used) return 'in-use';
      this.database.prepare(
        'DELETE FROM declarative_source_definitions WHERE workspace_id = ? AND definition_id = ?',
      ).run(workspaceId, id);
      return 'deleted';
    });
    return remove.immediate(definitionId);
  }

  listDeclarativeSourceDefinitions(
    workspaceId: string,
    limit: number,
    offset: number,
  ): Page<DeclarativeSourceDefinitionResource> {
    return this.page(
      'declarative_source_definitions',
      'SELECT * FROM declarative_source_definitions WHERE workspace_id = ? ' +
      'ORDER BY created_at, definition_id',
      [workspaceId],
      limit,
      offset,
      (row) => declarativeSourceDefinitionFromRow(row, this.configurationKey),
    );
  }

  createSource(input: CreateSourceInput): SourceResource {
    const resource: SourceResource = {
      sourceId: randomUUID(),
      name: input.name,
      sourceType: input.sourceType,
      workspaceId: input.workspaceId,
      configuration: input.configuration,
      connector: input.connector,
      createdAt: new Date().toISOString(),
    };
    const inserted = this.database.prepare(
      'INSERT INTO sources (' +
      'source_id, name, source_type, workspace_id, configuration_json, connector_json, ' +
      'connector_definition_id, declarative_source_definition_id, created_at' +
      ') SELECT ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE EXISTS ' +
      '(SELECT 1 FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL)',
    ).run(
      resource.sourceId,
      resource.name,
      resource.sourceType,
      resource.workspaceId,
      encryptConfiguration(resource.configuration, this.configurationKey),
      JSON.stringify(resource.connector),
      resource.connector.kind === 'definition' ? resource.connector.definitionId : null,
      resource.connector.kind === 'declarative' ? resource.connector.definitionId : null,
      resource.createdAt,
      resource.workspaceId,
    );
    if (inserted.changes !== 1) throw new WorkspaceUnavailableError();
    return resource;
  }

  getSource(sourceId: string): SourceResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM sources WHERE source_id = ?',
    ).get(sourceId) as SqlRow | undefined;
    return row ? sourceFromRow(row, this.configurationKey) : undefined;
  }

  updateSource(source: SourceResource): SourceResource {
    const update = this.database.transaction((resource: SourceResource) => {
      const workspace = this.database.prepare(
        'SELECT 1 FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL',
      ).get(resource.workspaceId);
      if (!workspace) throw new WorkspaceUnavailableError();
      const existing = this.getSource(resource.sourceId);
      if (!existing) throw new Error('Source disappeared during update');
      if (existing.workspaceId !== resource.workspaceId) {
        const connection = this.database.prepare(
          'SELECT 1 FROM connections WHERE source_id = ? LIMIT 1',
        ).get(resource.sourceId);
        if (connection) throw new SourceWorkspaceMoveConflictError();
      }
      const result = this.database.prepare(
        'UPDATE sources SET name = ?, workspace_id = ?, configuration_json = ? WHERE source_id = ?',
        ).run(
          resource.name,
          resource.workspaceId,
          encryptConfiguration(resource.configuration, this.configurationKey),
          resource.sourceId,
        );
      if (result.changes !== 1) throw new Error('Source disappeared during update');
      const updated = this.getSource(resource.sourceId);
      if (!updated) throw new Error('Source disappeared after update');
      return updated;
    });
    return update.immediate(source);
  }

  updateSourceConfiguration(sourceId: string, configuration: JsonObject): SourceResource {
    const result = this.database.prepare(
      'UPDATE sources SET configuration_json = ? WHERE source_id = ?',
    ).run(encryptConfiguration(configuration, this.configurationKey), sourceId);
    if (result.changes !== 1) throw new Error('Source disappeared during configuration update');
    const updated = this.getSource(sourceId);
    if (!updated) throw new Error('Source disappeared after configuration update');
    return updated;
  }

  listSources(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Page<SourceResource> {
    const filter = workspaceFilter('workspace_id', workspaceIds);
    const deletedFilter = includeDeleted
      ? ''
      : filter.sql.length > 0 ? ' AND deleted_at IS NULL' : ' WHERE deleted_at IS NULL';
    return this.page(
      'sources',
      'SELECT * FROM sources' + filter.sql + deletedFilter + ' ORDER BY created_at, source_id',
      filter.parameters,
      limit,
      offset,
      (row) => sourceFromRow(row, this.configurationKey),
    );
  }

  deleteSource(sourceId: string): ActorDeletionResult {
    return this.deleteActorAndConnections('sources', 'source_id', sourceId);
  }

  createDestination(input: CreateDestinationInput): DestinationResource {
    const resource: DestinationResource = {
      destinationId: randomUUID(),
      name: input.name,
      destinationType: input.destinationType,
      workspaceId: input.workspaceId,
      configuration: input.configuration,
      connector: input.connector,
      createdAt: new Date().toISOString(),
    };
    const inserted = this.database.prepare(
      'INSERT INTO destinations (' +
      'destination_id, name, destination_type, workspace_id, configuration_json, connector_json, ' +
      'connector_definition_id, created_at) SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE EXISTS ' +
      '(SELECT 1 FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL)',
    ).run(
      resource.destinationId,
      resource.name,
      resource.destinationType,
      resource.workspaceId,
      encryptConfiguration(resource.configuration, this.configurationKey),
      JSON.stringify(resource.connector),
      resource.connector.kind === 'definition' ? resource.connector.definitionId : null,
      resource.createdAt,
      resource.workspaceId,
    );
    if (inserted.changes !== 1) throw new WorkspaceUnavailableError();
    return resource;
  }

  getDestination(destinationId: string): DestinationResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM destinations WHERE destination_id = ?',
    ).get(destinationId) as SqlRow | undefined;
    return row ? destinationFromRow(row, this.configurationKey) : undefined;
  }

  updateDestination(destination: DestinationResource): DestinationResource {
    const result = this.database.prepare(
      'UPDATE destinations SET name = ?, configuration_json = ? WHERE destination_id = ?',
    ).run(
      destination.name,
      encryptConfiguration(destination.configuration, this.configurationKey),
      destination.destinationId,
    );
    if (result.changes !== 1) throw new Error('Destination disappeared during update');
    const updated = this.getDestination(destination.destinationId);
    if (!updated) throw new Error('Destination disappeared after update');
    return updated;
  }

  updateDestinationConfiguration(destinationId: string, configuration: JsonObject): DestinationResource {
    const result = this.database.prepare(
      'UPDATE destinations SET configuration_json = ? WHERE destination_id = ?',
    ).run(encryptConfiguration(configuration, this.configurationKey), destinationId);
    if (result.changes !== 1) throw new Error('Destination disappeared during configuration update');
    const updated = this.getDestination(destinationId);
    if (!updated) throw new Error('Destination disappeared after configuration update');
    return updated;
  }

  listDestinations(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Page<DestinationResource> {
    const filter = workspaceFilter('workspace_id', workspaceIds);
    const deletedFilter = includeDeleted
      ? ''
      : filter.sql.length > 0 ? ' AND deleted_at IS NULL' : ' WHERE deleted_at IS NULL';
    return this.page(
      'destinations',
      'SELECT * FROM destinations' + filter.sql + deletedFilter + ' ORDER BY created_at, destination_id',
      filter.parameters,
      limit,
      offset,
      (row) => destinationFromRow(row, this.configurationKey),
    );
  }

  deleteDestination(destinationId: string): ActorDeletionResult {
    return this.deleteActorAndConnections('destinations', 'destination_id', destinationId);
  }

  createSecret(workspaceId: string, value: string, previousCoordinate?: string): string {
    let secretId: string = randomUUID();
    let version = 1;
    if (previousCoordinate?.startsWith('airbyte_workspace_' + workspaceId + '_secret_')) {
      const match = /^([0-9a-f-]+)_v(\d+)$/u.exec(
        previousCoordinate.slice(('airbyte_workspace_' + workspaceId + '_secret_').length),
      );
      if (match) {
        secretId = match[1] ?? secretId;
        version = Number(match[2]) + 1;
      }
    }
    const insert = this.database.prepare(
      'INSERT INTO airbyte_secrets (secret_coordinate, workspace_id, secret_json, created_at) VALUES (?, ?, ?, ?) ' +
      'ON CONFLICT(secret_coordinate) DO NOTHING',
    );
    const encrypted = encryptConfiguration({ value }, this.configurationKey);
    while (Number.isSafeInteger(version)) {
      const coordinate = 'airbyte_workspace_' + workspaceId + '_secret_' + secretId + '_v' + version;
      if (insert.run(coordinate, workspaceId, encrypted, new Date().toISOString()).changes === 1) return coordinate;
      version += 1;
    }
    throw new Error('Secret version limit exceeded');
  }

  getSecret(workspaceId: string, coordinate: string): string | undefined {
    const row = this.database.prepare(
      'SELECT workspace_id, secret_json FROM airbyte_secrets WHERE secret_coordinate = ?',
    ).get(coordinate) as SqlRow | undefined;
    if (!row) return undefined;
    if (stringField(row, 'workspace_id') !== workspaceId) return undefined;
    const value = decryptConfiguration(stringField(row, 'secret_json'), this.configurationKey).value;
    return typeof value === 'string' ? value : undefined;
  }

  deleteSecret(coordinate: string): void {
    this.database.prepare('DELETE FROM airbyte_secrets WHERE secret_coordinate = ?').run(coordinate);
  }

  createConnection(input: CreateConnectionInput): ConnectionResource {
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
    const create = this.database.transaction(() => {
      const workspace = this.database.prepare(
        'SELECT 1 FROM workspaces WHERE workspace_id = ? AND deleted_at IS NULL',
      ).get(resource.workspaceId);
      if (!workspace) throw new ConnectionDependencyUnavailableError('Workspace');
      const source = this.database.prepare(
        'SELECT workspace_id FROM sources WHERE source_id = ? AND deleted_at IS NULL',
      ).get(resource.sourceId) as SqlRow | undefined;
      if (!source) throw new ConnectionDependencyUnavailableError('Source');
      const destination = this.database.prepare(
        'SELECT workspace_id FROM destinations WHERE destination_id = ? AND deleted_at IS NULL',
      ).get(resource.destinationId) as SqlRow | undefined;
      if (!destination) throw new ConnectionDependencyUnavailableError('Destination');
      if (stringField(source, 'workspace_id') !== resource.workspaceId
        || stringField(destination, 'workspace_id') !== resource.workspaceId) {
        throw new ConnectionWorkspaceConflictError();
      }
      this.database.prepare(
        'INSERT INTO connections (connection_id, name, source_id, destination_id, workspace_id, ' +
        'schedule_type, schedule_json, next_run_at, status, schema_change_policy, namespace_definition, ' +
        'namespace_format, prefix, catalog_json, configurations_json, ' +
        'source_catalog_json, pending_source_catalog_json, created_at, updated_at) ' +
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      ).run(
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
        resource.pendingSourceCatalog === undefined
          ? null
          : encryptConfiguration(resource.pendingSourceCatalog as unknown as JsonObject, this.configurationKey),
        resource.createdAt,
        resource.updatedAt,
      );
      this.replaceConnectionTags(resource.connectionId, resource.workspaceId, input.tagIds ?? []);
    });
    create.immediate();
    return this.getConnection(resource.connectionId) ?? resource;
  }

  getConnection(connectionId: string): ConnectionResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
    ).get(connectionId) as SqlRow | undefined;
    return row ? this.connectionWithTags(row) : undefined;
  }

  getConnectionState(connectionId: string): AirbyteStateMessage[] | undefined {
    const row = this.database.prepare(
      'SELECT state_json FROM connection_states WHERE connection_id = ?',
    ).get(connectionId) as SqlRow | undefined;
    return row ? decodeConnectionState(decryptConfiguration(stringField(row, 'state_json'), this.configurationKey)) : undefined;
  }

  saveConnectionState(connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference): void {
    this.writeConnectionState(connectionId, states, false, attempt);
  }

  initializeConnectionState(connectionId: string, states: AirbyteStateMessage[], attempt?: JobAttemptReference): AirbyteStateMessage[] {
    return this.writeConnectionState(connectionId, states, true, attempt);
  }

  private writeConnectionState(
    connectionId: string,
    states: AirbyteStateMessage[],
    initialize: boolean,
    attempt?: JobAttemptReference,
  ): AirbyteStateMessage[] {
    const write = this.database.transaction(() => {
      if (attempt !== undefined && !this.database.prepare(
        'SELECT 1 FROM jobs AS job JOIN job_attempts AS attempt ON attempt.job_id = job.job_id ' +
        "WHERE job.job_id = ? AND job.connection_id = ? AND job.status = 'running' " +
        "AND attempt.attempt_number = ? AND attempt.status = 'running'",
      ).get(attempt.jobId, connectionId, attempt.attemptNumber)) {
        throw new Error('The job attempt is no longer running; its checkpoint was not saved');
      }
      const connection = this.database.prepare(
        'SELECT 1 FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
      ).get(connectionId);
      if (!connection) throw new Error('Connection was not found while saving its state');
      const serialized = encryptConfiguration({ states } as unknown as JsonObject, this.configurationKey);
      this.database.prepare(
        'INSERT INTO connection_states (connection_id, state_json) VALUES (?, ?) ' +
        'ON CONFLICT (connection_id) ' + (initialize ? 'DO NOTHING' : 'DO UPDATE SET state_json = excluded.state_json'),
      ).run(connectionId, serialized);
      if (!initialize) return states;
      return this.getConnectionState(connectionId) as AirbyteStateMessage[];
    });
    return write.immediate();
  }

  private connectionWithTags(row: SqlRow): ConnectionResource {
    const connection = connectionFromRow(row, this.configurationKey);
    connection.tags = this.connectionTagsByConnection([connection.connectionId]).get(connection.connectionId) ?? [];
    return connection;
  }

  private connectionTagsByConnection(connectionIds: string[]): Map<string, TagResource[]> {
    const result = new Map<string, TagResource[]>();
    if (connectionIds.length === 0) return result;
    const placeholders = connectionIds.map(() => '?').join(', ');
    const rows = this.database.prepare(
      'SELECT connection_tags.connection_id AS assigned_connection_id, tags.* ' +
      'FROM tags JOIN connection_tags ON connection_tags.tag_id = tags.tag_id ' +
      `WHERE connection_tags.connection_id IN (${placeholders}) ` +
      'ORDER BY tags.name COLLATE NOCASE, tags.tag_id',
    ).all(...connectionIds) as SqlRow[];
    for (const row of rows) {
      const connectionId = stringField(row, 'assigned_connection_id');
      const tags = result.get(connectionId) ?? [];
      tags.push(tagFromRow(row));
      result.set(connectionId, tags);
    }
    return result;
  }

  private replaceConnectionTags(connectionId: string, workspaceId: string, tagIds: string[]): void {
    this.database.prepare('DELETE FROM connection_tags WHERE connection_id = ?').run(connectionId);
    const insert = this.database.prepare(
      'INSERT INTO connection_tags (connection_id, tag_id, workspace_id) VALUES (?, ?, ?)',
    );
    for (const tagId of tagIds) insert.run(connectionId, tagId, workspaceId);
  }

  updateConnection(connection: ConnectionResource, expected?: ConnectionResource): ConnectionResource {
    const update = this.database.transaction(() => {
      if (expected) assertConnectionSnapshot(this.getConnection(connection.connectionId), expected);
      this.persistConnection(connection);
      this.replaceConnectionTags(
        connection.connectionId,
        connection.workspaceId,
        connection.tags.map((tag) => tag.tagId),
      );
    });
    update.immediate();
    const updated = this.getConnection(connection.connectionId);
    if (!updated) throw new Error('Connection disappeared after update');
    return updated;
  }

  updateConnectionWithNotification(
    connection: ConnectionResource,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
    expected?: ConnectionResource,
  ): ConnectionResource {
    const update = this.database.transaction(() => {
      if (expected) assertConnectionSnapshot(this.getConnection(connection.connectionId), expected);
      this.persistConnection(connection);
      this.replaceConnectionTags(
        connection.connectionId,
        connection.workspaceId,
        connection.tags.map((tag) => tag.tagId),
      );
      this.enqueueConnectionWebhook(connection.connectionId, eventType, details);
    });
    update.immediate();
    const updated = this.getConnection(connection.connectionId);
    if (!updated) throw new Error('Connection disappeared after update');
    return updated;
  }

  prepareSyncJobCatalog(
    jobId: string,
    catalog: ConfiguredAirbyteCatalog,
    configurations: ConnectionConfigurations,
    sourceCatalog: AirbyteCatalog,
    pendingSourceCatalog?: AirbyteCatalog,
    notification?: { eventType: WorkspaceWebhookEventType; details: JsonObject },
    expected?: ConnectionResource,
  ): ConfiguredAirbyteCatalog {
    const prepare = this.database.transaction(() => {
      const job = this.database.prepare(
        'SELECT connection_id, job_type, status FROM jobs WHERE job_id = ?',
      ).get(jobId) as SqlRow | undefined;
      if (!job || stringField(job, 'job_type') !== 'sync' || stringField(job, 'status') !== 'running') {
        throw new Error('Sync job is no longer running');
      }
      const connectionId = stringField(job, 'connection_id');
      const row = this.database.prepare(
        'SELECT * FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
      ).get(connectionId) as SqlRow | undefined;
      if (!row) throw new Error('Connection disappeared while preparing its sync catalog');
      if (expected) assertConnectionSnapshot(this.connectionWithTags(row), expected);

      const previousCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
      const preservedCatalog = preserveCatalogGenerationMetadata(catalog, previousCatalog);
      const generations = nullableJsonField<StreamGenerationMap>(row, 'stream_generations_json') ?? {};
      const syncId = Math.max(
        integerField(row, 'sync_id'),
        previousCatalog === undefined ? 0 : maximumSyncId(previousCatalog),
      ) + 1;
      const prepared = prepareSyncCatalog(preservedCatalog, generations, syncId);
      const now = new Date().toISOString();
      this.database.prepare(
        'UPDATE connections SET catalog_json = ?, configurations_json = ?, source_catalog_json = ?, ' +
        'pending_source_catalog_json = ?, sync_id = ?, stream_generations_json = ?, updated_at = ? WHERE connection_id = ?',
      ).run(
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
      );
      const jobUpdate = this.database.prepare(
        'UPDATE jobs SET catalog_json = ?, updated_at = ? WHERE job_id = ? AND status = ?',
      ).run(
        encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey),
        now,
        jobId,
        'running',
      );
      if (jobUpdate.changes !== 1) throw new Error('Sync job is no longer running');
      if (notification) this.enqueueConnectionWebhook(connectionId, notification.eventType, notification.details);
      return prepared.catalog;
    });
    return prepare.immediate();
  }

  private persistConnection(connection: ConnectionResource): void {
    const result = this.database.prepare(
      'UPDATE connections SET name = ?, schedule_type = ?, schedule_json = ?, next_run_at = ?, ' +
      'status = ?, schema_change_policy = ?, namespace_definition = ?, namespace_format = ?, prefix = ?, ' +
      'catalog_json = ?, configurations_json = ?, source_catalog_json = ?, ' +
      'pending_source_catalog_json = ?, updated_at = ?, mapping_refresh_required = ?, ' +
      'schedule_exhausted = CASE WHEN schedule_json <> ? OR ? IS NOT NULL THEN 0 ELSE schedule_exhausted END ' +
      'WHERE connection_id = ?',
    ).run(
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
      mappingRefreshBlocksSync(connection.catalog) ? 1 : 0,
      JSON.stringify(connection.schedule),
      connection.nextRunAt ?? null,
      connection.connectionId,
    );
    if (result.changes !== 1) throw new Error('Connection disappeared during update');
  }

  private enqueueConnectionWebhook(
    connectionId: string,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
  ): void {
    const row = this.database.prepare(
      'SELECT w.workspace_id, w.name AS workspace_name, w.notifications_json, ' +
      'c.connection_id, c.name AS connection_name, s.source_id, s.name AS source_name, ' +
      'd.destination_id, d.name AS destination_name ' +
      'FROM connections AS c JOIN workspaces AS w ON w.workspace_id = c.workspace_id ' +
      'JOIN sources AS s ON s.source_id = c.source_id ' +
      'JOIN destinations AS d ON d.destination_id = c.destination_id ' +
      'WHERE c.connection_id = ? AND c.deleted_at IS NULL',
    ).get(connectionId) as SqlRow | undefined;
    if (!row) return;
    this.enqueueConfiguredWebhook(row, eventType, details);
  }

  private enqueueJobWebhook(
    jobId: string,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
  ): void {
    const job = this.database.prepare(
      'SELECT connection_id FROM jobs WHERE job_id = ?',
    ).get(jobId) as SqlRow | undefined;
    if (!job) return;
    this.enqueueConnectionWebhook(stringField(job, 'connection_id'), eventType, details);
  }

  private enqueueConfiguredWebhook(
    context: SqlRow,
    eventType: WorkspaceWebhookEventType,
    details: JsonObject,
  ): void {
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
    this.database.prepare(
      'INSERT INTO webhook_deliveries ' +
      '(delivery_id, workspace_id, event_type, status, delivery_json, attempt_count, ' +
      'next_attempt_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?)',
    ).run(
      randomUUID(),
      stringField(context, 'workspace_id'),
      eventType,
      'pending',
      encryptConfiguration({ url, payload }, this.configurationKey),
      now,
      now,
      now,
    );
  }

  deleteConnection(connectionId: string): 'deleted' | 'busy' | 'missing' {
    const remove = this.database.transaction((id: string): 'deleted' | 'busy' | 'missing' => {
      const deletedAt = new Date().toISOString();
      const activeJob = this.database.prepare(
        'SELECT 1 FROM jobs WHERE connection_id = ? AND (status IN (?, ?) OR ' +
        '(status = ? AND next_attempt_at IS NOT NULL)) LIMIT 1',
      ).get(id, 'pending', 'running', 'incomplete');
      if (activeJob) return 'busy';
      const result = this.database.prepare(
        'UPDATE connections SET deleted_at = ?, next_run_at = NULL, updated_at = ? ' +
        'WHERE connection_id = ? AND deleted_at IS NULL',
      ).run(deletedAt, deletedAt, id);
      if (result.changes === 1) {
        this.database.prepare('DELETE FROM connection_states WHERE connection_id = ?').run(id);
      }
      return result.changes === 1 ? 'deleted' : 'missing';
    });
    return remove.immediate(connectionId);
  }

  private deleteActorAndConnections(
    table: 'sources' | 'destinations',
    actorIdColumn: 'source_id' | 'destination_id',
    actorId: string,
  ): ActorDeletionResult {
    const remove = this.database.transaction((id: string): ActorDeletionResult => {
      const actor = this.database.prepare(
        `SELECT deleted_at FROM ${table} WHERE ${actorIdColumn} = ?`,
      ).get(id) as SqlRow | undefined;
      if (!actor || nullableStringField(actor, 'deleted_at') !== undefined) {
        return { status: 'missing', connectionIds: [] };
      }

      const connections = this.database.prepare(
        `SELECT connection_id FROM connections WHERE ${actorIdColumn} = ? AND deleted_at IS NULL`,
      ).all(id) as SqlRow[];
      const connectionIds = connections.map((row) => stringField(row, 'connection_id'));
      if (connectionIds.length > 0) {
        const placeholders = connectionIds.map(() => '?').join(', ');
        const activeJob = this.database.prepare(
          `SELECT 1 FROM jobs WHERE connection_id IN (${placeholders}) AND (status IN (?, ?) ` +
          'OR (status = ? AND next_attempt_at IS NOT NULL)) LIMIT 1',
        ).get(...connectionIds, 'pending', 'running', 'incomplete');
        if (activeJob) return { status: 'busy', connectionIds: [] };
      }

      const deletedAt = new Date().toISOString();
      if (connectionIds.length > 0) {
        this.database.prepare(
          'DELETE FROM connection_states WHERE connection_id IN (' +
          `SELECT connection_id FROM connections WHERE ${actorIdColumn} = ? AND deleted_at IS NULL)`,
        ).run(id);
        this.database.prepare(
          `UPDATE connections SET deleted_at = ?, next_run_at = NULL, updated_at = ? ` +
          `WHERE ${actorIdColumn} = ? AND deleted_at IS NULL`,
        ).run(deletedAt, deletedAt, id);
      }
      const actorUpdate = this.database.prepare(
        `UPDATE ${table} SET deleted_at = ? WHERE ${actorIdColumn} = ? AND deleted_at IS NULL`,
      ).run(deletedAt, id);
      if (actorUpdate.changes !== 1) return { status: 'missing', connectionIds: [] };
      return { status: 'deleted', connectionIds };
    });
    return remove.immediate(actorId);
  }

  listConnections(
    workspaceIds: string[] | undefined,
    limit: number,
    offset: number,
    includeDeleted = false,
  ): Page<ConnectionResource> {
    const filter = workspaceFilter('workspace_id', workspaceIds);
    const deletedFilter = includeDeleted
      ? ''
      : filter.sql.length > 0 ? ' AND deleted_at IS NULL' : ' WHERE deleted_at IS NULL';
    const page = this.page(
      'connections',
      'SELECT * FROM connections' + filter.sql + deletedFilter + ' ORDER BY created_at, connection_id',
      filter.parameters,
      limit,
      offset,
      (row) => connectionFromRow(row, this.configurationKey),
    );
    const tagsByConnection = this.connectionTagsByConnection(
      page.data.map((connection) => connection.connectionId),
    );
    return {
      ...page,
      data: page.data.map((connection) => ({
        ...connection,
        tags: tagsByConnection.get(connection.connectionId) ?? [],
      })),
    };
  }

  createJob(
    connectionId: string,
    jobType: JobResource['jobType'] = 'sync',
    streamDescriptors?: StreamDescriptor[],
    refreshMode?: JobResource['refreshMode'],
    triggeredBy: JobResource['triggeredBy'] = 'manual',
  ): JobResource {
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
    const enqueue = this.database.transaction(() => {
      const connection = this.database.prepare(
        'SELECT 1 FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
      ).get(connectionId);
      if (!connection) throw new ConnectionUnavailableError();
      this.database.prepare(
        'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at, ' +
        'stream_descriptors_json, refresh_mode) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
      ).run(
        resource.jobId,
        resource.connectionId,
        resource.jobType,
        resource.status,
        resource.triggeredBy,
        now,
        now,
        streamDescriptors === undefined ? null : JSON.stringify(streamDescriptors),
        refreshMode ?? null,
      );
    });
    enqueue.immediate();
    return resource;
  }

  getJob(jobId: string): JobResource | undefined {
    const row = this.database.prepare(
      'SELECT * FROM jobs WHERE job_id = ?',
    ).get(jobId) as SqlRow | undefined;
    return row ? { ...jobFromRow(row, this.configurationKey), attempts: this.listJobAttempts(jobId) } : undefined;
  }

  getJobCatalog(jobId: string): ConfiguredAirbyteCatalog | undefined {
    const row = this.database.prepare(
      'SELECT catalog_json FROM jobs WHERE job_id = ?',
    ).get(jobId) as SqlRow | undefined;
    return row ? nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey) : undefined;
  }

  activateJobGenerations(jobId: string): void {
    const activate = this.database.transaction(() => {
      const job = this.database.prepare(
        'SELECT connection_id, job_type, catalog_json, stream_descriptors_json FROM jobs ' +
        "WHERE job_id = ? AND status = 'running' AND cancel_requested_at IS NULL",
      ).get(jobId) as SqlRow | undefined;
      const type = job === undefined ? undefined : stringField(job, 'job_type');
      if (!job || (type !== 'sync' && type !== 'clear' && type !== 'reset' && type !== 'refresh')) {
        throw new Error('Job is no longer available to activate its generations');
      }
      const jobCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(job, 'catalog_json', this.configurationKey);
      if (!jobCatalog) throw new Error('Job does not have a prepared catalog');
      const connectionId = stringField(job, 'connection_id');
      const row = this.database.prepare(
        'SELECT catalog_json, stream_generations_json FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
      ).get(connectionId) as SqlRow | undefined;
      const catalog = row && nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
      if (!row || !catalog) throw new Error('Connection disappeared while activating job generations');
      const prepared = activateJobCatalogGenerations(
        catalog, nullableJsonField<StreamGenerationMap>(row, 'stream_generations_json') ?? {},
        jobCatalog, type, nullableJsonField<StreamDescriptor[]>(job, 'stream_descriptors_json'),
      );
      this.database.prepare(
        'UPDATE connections SET catalog_json = ?, stream_generations_json = ? WHERE connection_id = ?',
      ).run(encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey),
        JSON.stringify(prepared.generations), connectionId);
    });
    activate.immediate();
  }

  isJobStateResetComplete(jobId: string): boolean {
    const row = this.database.prepare(
      "SELECT state_reset_complete FROM jobs WHERE job_id = ? AND job_type IN ('sync', 'refresh')",
    ).get(jobId) as SqlRow | undefined;
    return row !== undefined && integerField(row, 'state_reset_complete') === 1;
  }

  markJobStateResetComplete(jobId: string): void {
    const result = this.database.prepare(
      "UPDATE jobs SET state_reset_complete = 1 WHERE job_id = ? AND job_type IN ('sync', 'refresh')",
    ).run(jobId);
    if (result.changes !== 1) throw new Error('Sync job was not found while saving its state reset');
  }

  listJobs(filter: JobListFilter, limit: number, offset: number): Page<JobResource> {
    const clauses: string[] = [];
    const parameters: (string | number)[] = [];
    if (filter.connectionId) {
      clauses.push('connection_id = ?');
      parameters.push(filter.connectionId);
    }
    if (!filter.connectionId && filter.workspaceIds?.length) {
      clauses.push(
        'connection_id IN (SELECT connection_id FROM connections WHERE workspace_id IN (' +
        filter.workspaceIds.map(() => '?').join(', ') + '))',
      );
      parameters.push(...filter.workspaceIds);
    }
    if (filter.jobType === 'reset') {
      clauses.push("job_type IN ('reset', 'clear')");
    } else if (filter.jobType) {
      clauses.push('job_type = ?');
      parameters.push(filter.jobType);
    }
    if (filter.status) {
      clauses.push('status = ?');
      parameters.push(filter.status);
    }
    if (filter.createdAtStart) {
      clauses.push('created_at >= ?');
      parameters.push(filter.createdAtStart);
    }
    if (filter.createdAtEnd) {
      clauses.push('created_at <= ?');
      parameters.push(filter.createdAtEnd);
    }
    if (filter.updatedAtStart) {
      clauses.push('updated_at >= ?');
      parameters.push(filter.updatedAtStart);
    }
    if (filter.updatedAtEnd) {
      clauses.push('updated_at <= ?');
      parameters.push(filter.updatedAtEnd);
    }
    const where = clauses.length ? ' WHERE ' + clauses.join(' AND ') : '';
    const orderColumn = filter.orderBy?.field === 'updatedAt' ? 'updated_at' : 'created_at';
    const orderDirection = filter.orderBy?.direction ?? 'DESC';
    return this.page(
      'jobs',
      'SELECT * FROM jobs' + where + ' ORDER BY ' + orderColumn + ' ' + orderDirection + ', job_id',
      parameters,
      limit,
      offset,
      (row) => jobFromRow(row, this.configurationKey),
    );
  }

  listJobEvents(jobId: string, limit: number, offset: number): Page<JobEvent> {
    const where = ' WHERE job_id = ?';
    const rows = this.database.prepare(
      'SELECT * FROM job_events' + where + ' ORDER BY sequence LIMIT ? OFFSET ?',
    ).all(jobId, limit, offset) as SqlRow[];
    const totalRow = this.database.prepare(
      'SELECT COUNT(*) AS total FROM job_events' + where,
    ).get(jobId) as SqlRow;
    return {
      data: rows.map(eventFromRow),
      total: integerField(totalRow, 'total'),
      limit,
      offset,
    };
  }

  listJobAttempts(jobId: string): JobAttemptResource[] {
    const rows = this.database.prepare(
      'SELECT * FROM job_attempts WHERE job_id = ? ORDER BY attempt_number',
    ).all(jobId) as SqlRow[];
    return rows.map(jobAttemptFromRow);
  }

  getOperationalMetrics(): ControlPlaneMetricsSnapshot {
    const jobsByStatus = statusCounts<JobStatus>(
      this.database.prepare('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status').all() as SqlRow[],
      ['pending', 'running', 'succeeded', 'failed', 'incomplete', 'cancelled'],
    );
    const attemptsByStatus = statusCounts<JobAttemptResource['status']>(
      this.database.prepare('SELECT status, COUNT(*) AS count FROM job_attempts GROUP BY status').all() as SqlRow[],
      ['running', 'succeeded', 'failed', 'cancelled'],
    );
    const connectionsByStatus = statusCounts<ConnectionResource['status']>(
      this.database.prepare(
        'SELECT status, COUNT(*) AS count FROM connections WHERE deleted_at IS NULL GROUP BY status',
      ).all() as SqlRow[],
      ['active', 'inactive', 'deprecated'],
    );
    const now = new Date().toISOString();
    const queue = this.database.prepare(
      'SELECT COALESCE(SUM(CASE WHEN status = ? OR (status = ? AND next_attempt_at IS NOT NULL ' +
      'AND next_attempt_at <= ?) THEN 1 ELSE 0 END), 0) AS queued_jobs, ' +
      'COALESCE(SUM(CASE WHEN status = ? AND next_attempt_at > ? THEN 1 ELSE 0 END), ' +
      '0) AS retry_waiting_jobs, ' +
      'MIN(CASE WHEN status = ? OR (status = ? AND next_attempt_at IS NOT NULL ' +
      'AND next_attempt_at <= ?) THEN created_at ELSE NULL END) AS oldest_queued_at FROM jobs',
    ).get('pending', 'incomplete', now, 'incomplete', now, 'pending', 'incomplete', now) as SqlRow;
    const progress = this.database.prepare(
      'SELECT COALESCE(SUM(records_read), 0) AS records_read, ' +
      'COALESCE(SUM(records_passed_to_destination), 0) AS records_passed_to_destination, ' +
      'COALESCE(SUM(records_committed), 0) AS records_committed, ' +
      'COALESCE(SUM(records_rejected), 0) AS records_rejected, ' +
      'COALESCE(SUM(checkpoints_committed), 0) AS checkpoints_committed, ' +
      "COALESCE(SUM(CASE WHEN record_counts_scope = 'checkpointed' THEN 1 ELSE 0 END), 0) " +
      'AS checkpointed_record_count_attempts FROM job_attempts',
    ).get() as SqlRow;
    const webhookDeliveriesByStatus = statusCounts<'pending' | 'sending' | 'delivered' | 'failed'>(
      this.database.prepare(
        'SELECT status, COUNT(*) AS count FROM webhook_deliveries GROUP BY status',
      ).all() as SqlRow[],
      ['pending', 'sending', 'delivered', 'failed'],
    );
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

  startJobAttempt(jobId: string, attemptNumber: number): JobAttemptResource {
    const now = new Date().toISOString();
    const start = this.database.transaction(() => {
      if (!this.database.prepare("SELECT 1 FROM jobs WHERE job_id = ? AND status = 'running'").get(jobId)) {
        throw new Error('Job is no longer running');
      }
      const previous = this.database.prepare(
        "SELECT COALESCE(MAX(attempt_number), 0) AS last_attempt, COALESCE(MAX(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0) AS running " +
        'FROM job_attempts WHERE job_id = ?',
      ).get(jobId) as SqlRow;
      if (integerField(previous, 'running') !== 0 || attemptNumber !== integerField(previous, 'last_attempt') + 1) {
        throw new Error('Job attempt is out of sequence or another attempt is running');
      }
      this.database.prepare(
        'INSERT INTO job_attempts (job_id, attempt_number, status, started_at, updated_at) ' +
        'VALUES (?, ?, ?, ?, ?)',
      ).run(jobId, attemptNumber, 'running', now, now);
      if (attemptNumber === 1) {
        this.database.prepare(
          'UPDATE connections SET next_run_at = NULL, updated_at = ? WHERE connection_id = ' +
          "(SELECT connection_id FROM jobs WHERE job_id = ? AND status = 'running' AND job_type IN ('sync', 'refresh')) " +
          "AND status = 'active' AND schedule_type IN ('basic', 'cron') AND deleted_at IS NULL",
        ).run(now, jobId);
      }
      const row = this.database.prepare(
        'SELECT * FROM job_attempts WHERE job_id = ? AND attempt_number = ?',
      ).get(jobId, attemptNumber) as SqlRow | undefined;
      if (!row) throw new Error('Job attempt disappeared after it was created');
      return jobAttemptFromRow(row);
    });
    return start.immediate();
  }

  finishJobAttempt(
    jobId: string,
    attemptNumber: number,
    status: Extract<JobAttemptResource['status'], 'succeeded' | 'failed' | 'cancelled'>,
    progress: SyncProgress,
    errorMessage?: string,
    failureType?: AirbyteFailureType,
  ): void {
    const now = new Date().toISOString();
    const result = this.database.prepare(
      'UPDATE job_attempts SET status = ?, updated_at = ?, ended_at = ?, ' +
      'records_read = ?, records_passed_to_destination = ?, records_committed = ?, ' +
      'records_rejected = ?, checkpoints_committed = ?, error_message = ?, failure_type = ?, record_counts_scope = ? ' +
      'WHERE job_id = ? AND attempt_number = ? AND status = ?',
    ).run(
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
    );
    if (result.changes !== 1) throw new Error('Job attempt is no longer running');
  }

  claimNextJob(): ClaimedJob | undefined {
    const claim = this.database.transaction(() => {
      const now = new Date().toISOString();
      // Recover a connection before allowing a later job to replace its checkpoint.
      const row = this.database.prepare(
        'SELECT candidate.job_id FROM jobs AS candidate ' +
        'WHERE (candidate.status = ? OR (candidate.status = ? AND candidate.next_attempt_at IS NOT NULL ' +
        'AND candidate.next_attempt_at <= ?)) AND NOT EXISTS (' +
        'SELECT 1 FROM jobs AS active WHERE active.connection_id = candidate.connection_id ' +
        'AND active.job_id <> candidate.job_id AND (active.status = ? OR ' +
        '(active.status = ? AND active.next_attempt_at IS NOT NULL))' +
        ") AND (candidate.triggered_by = 'recovery' OR NOT EXISTS (" +
        'SELECT 1 FROM jobs AS recovery WHERE recovery.connection_id = candidate.connection_id ' +
        "AND recovery.status = 'pending' AND recovery.triggered_by = 'recovery')) " +
        'ORDER BY candidate.created_at, candidate.job_id LIMIT 1',
      ).get('pending', 'incomplete', now, 'running', 'incomplete') as SqlRow | undefined;
      if (!row) return undefined;
      const jobId = stringField(row, 'job_id');
      const jobRow = this.database.prepare(
        'SELECT * FROM jobs WHERE job_id = ?',
      ).get(jobId) as SqlRow | undefined;
      if (!jobRow) return undefined;
      const jobCatalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(
        jobRow,
        'catalog_json',
        this.configurationKey,
      );
      const connectionId = stringField(jobRow, 'connection_id');
      const connectionRow = this.database.prepare(
        'SELECT * FROM connections WHERE connection_id = ?',
      ).get(connectionId) as SqlRow | undefined;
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
            ? Math.max(
              integerField(connectionRow, 'sync_id'),
              maximumSyncId(connectionCatalog),
            ) + 1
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
            : prepareSyncCatalog(
              connectionCatalog,
              generations,
              syncId,
            );
          // Reserve the sync ID while keeping the next generations in the job snapshot.
          this.database.prepare('UPDATE connections SET sync_id = ? WHERE connection_id = ?').run(syncId, connectionId);
          this.database.prepare(
            'UPDATE jobs SET catalog_json = ? WHERE job_id = ?',
          ).run(encryptConfiguration(prepared.catalog as unknown as JsonObject, this.configurationKey), jobId);
        }
      }
      const status = stringField(jobRow, 'status');
      const update = this.database.prepare(
        'UPDATE jobs SET status = ?, started_at = COALESCE(started_at, ?), updated_at = ?, ' +
        'next_attempt_at = NULL WHERE job_id = ? AND status = ? ' +
        'AND (status = ? OR next_attempt_at <= ?)',
      ).run('running', now, now, jobId, status, 'pending', now);
      if (update.changes !== 1) return undefined;
      const job = this.getJob(jobId);
      const retryState = this.getJobRetryState(jobId);
      return job && retryState ? { job, retryState, previous: previousClaimState(jobRow) } : undefined;
    });
    const claimed = claim.immediate();
    if (claimed) this.claimedJobIds.add(claimed.job.jobId);
    return claimed;
  }

  returnUnstartedJob({ job, previous }: ClaimedJob, cancelled = false): void {
    const now = new Date().toISOString();
    const result = this.database.prepare(
      'UPDATE jobs SET status = CASE WHEN cancel_requested_at IS NULL THEN ? ELSE ? END, started_at = ?, ' +
      'next_attempt_at = CASE WHEN cancel_requested_at IS NULL THEN ? ELSE NULL END, ' +
      'ended_at = CASE WHEN cancel_requested_at IS NULL THEN COALESCE(?, ended_at) ELSE ? END, ' +
      'cancel_requested_at = NULL, updated_at = ? ' +
      'WHERE job_id = ? AND status = ? AND NOT EXISTS (' +
      'SELECT 1 FROM job_attempts WHERE job_id = ? AND status = ?)',
    ).run(
      cancelled ? 'cancelled' : previous.status, 'cancelled', previous.startedAt ?? null,
      cancelled ? null : previous.nextAttemptAt ?? null, cancelled ? now : null, now, now,
      job.jobId, 'running', job.jobId, 'running',
    );
    if (result.changes !== 1) throw new Error('Unstarted job is no longer available to return');
  }

  recordUnstartedJobFailure(jobId: string, failure: UnstartedJobFailure): void {
    const record = this.database.transaction(() => {
      const job = this.database.prepare(
        "SELECT cancel_requested_at FROM jobs WHERE job_id = ? AND status = 'running'",
      ).get(jobId) as SqlRow | undefined;
      const running = this.database.prepare(
        "SELECT 1 FROM job_attempts WHERE job_id = ? AND status = 'running'",
      ).get(jobId);
      if (!job || running) throw new Error('Job attempt may already be running');
      if (nullableStringField(job, 'cancel_requested_at') !== undefined) {
        this.cancelJob(jobId);
        return;
      }
      const now = new Date().toISOString();
      this.database.prepare(
        'UPDATE jobs SET complete_failures = ?, partial_failures = ?, successive_complete_failures = ?, ' +
        'updated_at = ? WHERE job_id = ?',
      ).run(failure.retryState.completeFailures, failure.retryState.partialFailures,
        failure.retryState.successiveCompleteFailures, now, jobId);
      if (failure.nextAttemptAt === undefined) {
        this.failJob(jobId, failure.message);
        return;
      }
      this.database.prepare(
        "UPDATE jobs SET status = 'incomplete', next_attempt_at = ?, error_message = ? WHERE job_id = ?",
      ).run(failure.nextAttemptAt, failure.message, jobId);
      this.appendJobEvent(jobId, { type: 'LOG', log: { level: 'WARN',
        message: `${failure.message} Retrying at ${failure.nextAttemptAt}.` } });
    });
    record.immediate();
  }

  releaseJobClaim(jobId: string): void {
    this.claimedJobIds.delete(jobId);
  }

  requestJobCancellation(jobId: string): boolean {
    const now = new Date().toISOString();
    return this.database.prepare(
      'UPDATE jobs SET cancel_requested_at = COALESCE(cancel_requested_at, ?), updated_at = ? ' +
      'WHERE job_id = ? AND status = ?',
    ).run(now, now, jobId, 'running').changes === 1;
  }

  getRequestedCancellationJobIds(jobIds: string[]): string[] {
    if (jobIds.length === 0) return [];
    const requested = this.database.prepare(
      'SELECT job_id FROM jobs WHERE status = ? AND cancel_requested_at IS NOT NULL AND job_id IN (' +
      jobIds.map(() => '?').join(', ') + ')',
    ).all('running', ...jobIds) as SqlRow[];
    return requested.map((row) => stringField(row, 'job_id'));
  }

  scheduleJobRetry(
    jobId: string,
    retryState: JobRetryState,
    nextAttemptAt: string,
    errorMessage: string,
    attemptNumber: number,
    completion?: JobFailureCompletion,
  ): void {
    const now = new Date().toISOString();
    const schedule = this.database.transaction(() => {
      if (this.isJobCancellationRequested(jobId)) {
        if (completion) this.finishJobAttempt(jobId, completion.attemptNumber, 'cancelled', completion.progress);
        this.finishRequestedCancellation(jobId, now);
        return;
      }
      const update = this.database.prepare(
        'UPDATE jobs SET status = ?, updated_at = ?, next_attempt_at = ?, error_message = ?, ' +
        'complete_failures = ?, partial_failures = ?, successive_complete_failures = ? ' +
        'WHERE job_id = ? AND status = ?',
      ).run(
        'incomplete',
        now,
        nextAttemptAt,
        errorMessage,
        retryState.completeFailures,
        retryState.partialFailures,
        retryState.successiveCompleteFailures,
        jobId,
        'running',
      );
      if (update.changes !== 1) throw new Error('Job is no longer running');
      if (completion) {
        this.finishJobAttempt(jobId, completion.attemptNumber, 'failed', completion.progress, errorMessage, completion.failureType);
      }
      this.database.prepare(
        'INSERT INTO job_events (job_id, created_at, message_json, attempt_number) VALUES (?, ?, ?, ?)',
      ).run(jobId, now, JSON.stringify({
        type: 'LOG',
        log: {
          level: 'WARN',
          message: `${errorMessage} Retrying after attempt ${attemptNumber} at ${nextAttemptAt}.`,
        },
      }), attemptNumber);
    });
    schedule.immediate();
  }

  private getJobRetryState(jobId: string): JobRetryState | undefined {
    const row = this.database.prepare(
      'SELECT complete_failures, partial_failures, successive_complete_failures FROM jobs WHERE job_id = ?',
    ).get(jobId) as SqlRow | undefined;
    if (!row) return undefined;
    return {
      completeFailures: integerField(row, 'complete_failures'),
      partialFailures: integerField(row, 'partial_failures'),
      successiveCompleteFailures: integerField(row, 'successive_complete_failures'),
    };
  }

  recoverRunningJobs(): void {
    this.recoverJobs(false);
  }

  private recoverJobs(preserveActiveClaims: boolean): void {
    const recover = this.database.transaction(() => {
      if (preserveActiveClaims && !this.verifyWorkerOwnership()) return [];
      const interrupted = this.database.prepare(
        'SELECT job_id, connection_id, job_type, catalog_json, stream_descriptors_json, refresh_mode, ' +
        'state_reset_complete, cancel_requested_at, complete_failures, partial_failures, successive_complete_failures ' +
        'FROM jobs WHERE status = ? ORDER BY created_at',
      ).all('running') as SqlRow[];
      const now = new Date().toISOString();
      const update = this.database.prepare(
        'UPDATE jobs SET status = ?, ended_at = ?, updated_at = ?, error_message = ? WHERE job_id = ?',
      );
      const insertRetry = this.database.prepare(
        'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at, ' +
        'catalog_json, stream_descriptors_json, refresh_mode, state_reset_complete, ' +
        'complete_failures, partial_failures, successive_complete_failures) ' +
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      );
      const failAttempt = this.database.prepare(
        'UPDATE job_attempts SET status = ?, updated_at = ?, ended_at = ?, error_message = ?, failure_type = ? ' +
        'WHERE job_id = ? AND status = ? RETURNING records_committed, records_rejected',
      );
      const lastAttempt = this.database.prepare(
        'SELECT status, error_message, records_committed, records_rejected FROM job_attempts ' +
        'WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1',
      );
      const recovered: string[] = [];
      for (const row of interrupted) {
        const jobId = stringField(row, 'job_id');
        if (preserveActiveClaims && this.claimedJobIds.has(jobId)) continue;
        if (nullableStringField(row, 'cancel_requested_at') !== undefined) {
          this.finishRequestedCancellation(jobId, now);
          recovered.push(jobId);
          continue;
        }
        update.run(
          'incomplete',
          now,
          now,
          'A new attempt was queued from the last acknowledged state',
          jobId,
        );
        const interruptedAttempt = failAttempt.get(
          'failed',
          now,
          now,
          workerStoppedMessage,
          'transient_error',
          jobId,
          'running',
        ) as SqlRow | undefined;
        const retry = {
          completeFailures: integerField(row, 'complete_failures'),
          partialFailures: integerField(row, 'partial_failures'),
          successiveCompleteFailures: integerField(row, 'successive_complete_failures'),
        };
        const previousAttempt = interruptedAttempt === undefined ? lastAttempt.get(jobId) as SqlRow | undefined : undefined;
        const stoppedGracefully = previousAttempt?.status === 'failed'
          && previousAttempt.error_message === workerStoppedMessage;
        const progress = interruptedAttempt ?? (previousAttempt?.error_message === workerOwnershipLostMessage ? previousAttempt : undefined);
        const nextRetry = stoppedGracefully ? retry : nextJobRetryState(retry, progress !== undefined
          && (integerField(progress, 'records_committed') > 0 || integerField(progress, 'records_rejected') > 0));
        insertRetry.run(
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
        );
        recovered.push(jobId);
      }
      return recovered;
    });
    for (const jobId of recover.immediate()) this.claimedJobIds.delete(jobId);
  }

  recoverOrphanedJobs(): void {
    this.recoverJobs(true);
    this.recoverWebhookDeliveries();
  }

  claimDueSchedules(now: string, limit: number): JobResource[] {
    const claim = this.database.transaction(() => {
      const restore = this.database.prepare('UPDATE connections SET next_run_at = ?, schedule_exhausted = ?, updated_at = ? WHERE connection_id = ?');
      let cursor: string | undefined;
      let restored = 0;
      while (restored < limit) {
        const pageSize = Math.min(100, limit);
        const page = this.database.prepare(missingScheduledRunsPage(cursor !== undefined, false))
          .all(...(cursor === undefined ? [pageSize] : [cursor, pageSize])) as SqlRow[];
        if (page.length === 0) break;
        for (const row of page) {
          if (restored >= limit) break;
          cursor = stringField(row, 'connection_id');
          const next = recoverNextScheduledRun(cursor, stringField(row, 'schedule_json'),
            stringField(row, 'schedule_type'), stringField(row, 'schedule_from'));
          if (next === undefined) continue;
          restore.run(next, next === null ? 1 : 0, now, cursor);
          restored += 1;
        }
        if (page.length < pageSize) break;
      }
      const due = this.database.prepare(
        'SELECT connection_id FROM connections AS candidate ' +
        'WHERE candidate.deleted_at IS NULL AND candidate.mapping_refresh_required = 0 AND candidate.status = ? AND candidate.schedule_type IN (\'basic\', \'cron\') ' +
        'AND candidate.next_run_at IS NOT NULL AND candidate.next_run_at <= ? ' +
        'AND NOT EXISTS (SELECT 1 FROM jobs AS active WHERE active.connection_id = candidate.connection_id ' +
        'AND (active.status IN (?, ?) OR (active.status = ? AND active.next_attempt_at IS NOT NULL))) ' +
        'ORDER BY candidate.next_run_at LIMIT ?',
      ).all('active', now, 'pending', 'running', 'incomplete', limit) as SqlRow[];
      const jobs: JobResource[] = [];
      const insert = this.database.prepare(
        'INSERT INTO jobs (job_id, connection_id, job_type, status, triggered_by, created_at, updated_at) ' +
        'VALUES (?, ?, ?, ?, ?, ?, ?)',
      );
      const clearSchedule = this.database.prepare(
        'UPDATE connections SET next_run_at = NULL, updated_at = ? WHERE connection_id = ?',
      );
      for (const row of due) {
        const jobId = randomUUID();
        const connectionId = stringField(row, 'connection_id');
        insert.run(jobId, connectionId, 'sync', 'pending', 'scheduled', now, now);
        clearSchedule.run(now, connectionId);
        const job = this.getJob(jobId);
        if (job) jobs.push(job);
      }
      return jobs;
    });
    return claim.immediate();
  }

  setNextRunAt(connectionId: string, nextRunAt: string | undefined): void {
    this.database.prepare(
      'UPDATE connections SET next_run_at = CASE WHEN status = ? THEN ? ELSE NULL END, ' +
      'schedule_exhausted = 0, updated_at = ? WHERE connection_id = ? AND deleted_at IS NULL',
    ).run('active', nextRunAt ?? null, new Date().toISOString(), connectionId);
  }

  rescheduleConnection(connectionId: string, after: Date, startedAt?: Date): void {
    const reschedule = this.database.transaction(() => {
      const row = this.database.prepare(
        'SELECT schedule_json, status, next_run_at FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
      ).get(connectionId) as SqlRow | undefined;
      if (!row) return;
      const next = stringField(row, 'status') === 'active'
        ? nextScheduledRunAfterJob(jsonField<ConnectionSchedule>(row, 'schedule_json'), after, startedAt,
          nullableStringField(row, 'next_run_at')) : undefined;
      this.setNextRunAt(connectionId, next);
      if (stringField(row, 'status') === 'active' && next === undefined) {
        this.database.prepare('UPDATE connections SET schedule_exhausted = 1 WHERE connection_id = ?').run(connectionId);
      }
    });
    reschedule.immediate();
  }

  completeJob(jobId: string, result: NonNullable<JobResource['result']>, completion?: JobCompletion): void {
    const now = new Date().toISOString();
    const complete = this.database.transaction(() => {
      if (this.isJobCancellationRequested(jobId)) {
        if (completion) this.finishJobAttempt(jobId, completion.attemptNumber, 'cancelled', completion.progress);
        this.finishRequestedCancellation(jobId, now);
        return;
      }
      const update = this.database.prepare(
        'UPDATE jobs SET status = ?, result_json = ?, error_message = NULL, next_attempt_at = NULL, ' +
        'ended_at = ?, updated_at = ? WHERE job_id = ? AND status = ?',
      ).run(
        'succeeded',
        encryptConfiguration(result as unknown as JsonObject, this.configurationKey),
        now,
        now,
        jobId,
        'running',
      );
      if (update.changes !== 1) return;
      if (completion) {
        this.finishJobAttempt(jobId, completion.attemptNumber, 'succeeded', completion.progress);
      }
      const job = this.database.prepare('SELECT * FROM jobs WHERE job_id = ?').get(jobId) as SqlRow | undefined;
      const preparedCatalog = job
        ? nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(job, 'catalog_json', this.configurationKey)
        : undefined;
      if (job && result.recordsRejected === 0 && requiredMappingRefreshStreams(preparedCatalog).length > 0) {
        const connectionId = stringField(job, 'connection_id');
        const row = this.database.prepare(
          'SELECT catalog_json FROM connections WHERE connection_id = ? AND deleted_at IS NULL',
        ).get(connectionId) as SqlRow | undefined;
        const catalog = row && nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
        if (catalog) {
          const refreshed = completeMappingRefresh(catalog, preparedCatalog, jobFromRow(job, this.configurationKey));
          if (refreshed !== catalog) {
            this.database.prepare(
              'UPDATE connections SET catalog_json = ?, mapping_refresh_required = ?, updated_at = ? WHERE connection_id = ?',
            ).run(encryptConfiguration(refreshed as unknown as JsonObject, this.configurationKey),
              mappingRefreshBlocksSync(refreshed) ? 1 : 0, now, connectionId);
          }
        }
      }
      if (!job || stringField(job, 'job_type') !== 'sync') return;
      this.enqueueJobWebhook(jobId, 'success', {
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
      });
    });
    complete.immediate();
  }

  failJob(jobId: string, message: string, completion?: JobFailureCompletion): void {
    const now = new Date().toISOString();
    const fail = this.database.transaction(() => {
      if (this.isJobCancellationRequested(jobId)) {
        if (completion) this.finishJobAttempt(jobId, completion.attemptNumber, 'cancelled', completion.progress);
        this.finishRequestedCancellation(jobId, now);
        return;
      }
      const update = this.database.prepare(
        'UPDATE jobs SET status = ?, error_message = ?, next_attempt_at = NULL, ended_at = ?, updated_at = ? ' +
        'WHERE job_id = ? AND status = ?',
      ).run('failed', message, now, now, jobId, 'running');
      if (update.changes !== 1) return;
      if (completion) {
        this.finishJobAttempt(jobId, completion.attemptNumber, 'failed', completion.progress, message, completion.failureType);
      }
      const job = this.database.prepare(
        'SELECT connection_id, job_type, started_at FROM jobs WHERE job_id = ?',
      ).get(jobId) as SqlRow | undefined;
      if (!job || stringField(job, 'job_type') !== 'sync') return;
      const progress = this.database.prepare(
        'SELECT COALESCE(SUM(records_read), 0) AS records_read, ' +
        'COALESCE(SUM(records_passed_to_destination), 0) AS records_passed_to_destination, ' +
        'COALESCE(SUM(records_committed), 0) AS records_committed, ' +
        'COALESCE(SUM(records_rejected), 0) AS records_rejected, ' +
        'COALESCE(SUM(checkpoints_committed), 0) AS checkpoints_committed, ' +
        'MAX(record_counts_scope) AS record_counts_scope ' +
        'FROM job_attempts WHERE job_id = ?',
      ).get(jobId) as SqlRow;
      const failureType = this.database.prepare(
        'SELECT failure_type FROM job_attempts WHERE job_id = ? AND failure_type IS NOT NULL ' +
        'ORDER BY attempt_number DESC LIMIT 1',
      ).get(jobId) as SqlRow | undefined;
      this.enqueueJobWebhook(jobId, 'failure', {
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
        ...(failureType === undefined || nullableStringField(failureType, 'failure_type') === undefined
          ? {}
          : { errorOrigin: nullableStringField(failureType, 'failure_type') as string }),
      });
    });
    fail.immediate();
  }

  cancelQueuedJob(jobId: string): boolean {
    const now = new Date().toISOString();
    const result = this.database.prepare(
      'UPDATE jobs SET status = ?, error_message = NULL, next_attempt_at = NULL, cancel_requested_at = NULL, ' +
      'ended_at = ?, updated_at = ? ' +
      'WHERE job_id = ? AND (status = ? OR (status = ? AND next_attempt_at IS NOT NULL))',
    ).run('cancelled', now, now, jobId, 'pending', 'incomplete');
    return result.changes === 1;
  }

  cancelJob(jobId: string, completion?: JobCompletion): boolean {
    const now = new Date().toISOString();
    const cancel = this.database.transaction(() => {
      const result = this.database.prepare(
        'UPDATE jobs SET status = ?, error_message = NULL, next_attempt_at = NULL, cancel_requested_at = NULL, ' +
        'ended_at = ?, updated_at = ? ' +
        'WHERE job_id = ? AND status = ?',
      ).run('cancelled', now, now, jobId, 'running');
      if (result.changes !== 1) return false;
      if (completion) this.finishJobAttempt(jobId, completion.attemptNumber, 'cancelled', completion.progress);
      return true;
    });
    return cancel.immediate();
  }

  private isJobCancellationRequested(jobId: string): boolean {
    return this.database.prepare(
      'SELECT 1 FROM jobs WHERE job_id = ? AND status = ? AND cancel_requested_at IS NOT NULL',
    ).get(jobId, 'running') !== undefined;
  }

  private finishRequestedCancellation(jobId: string, now: string): void {
    this.database.prepare(
      'UPDATE jobs SET status = ?, error_message = NULL, next_attempt_at = NULL, cancel_requested_at = NULL, ' +
      'ended_at = ?, updated_at = ? WHERE job_id = ? AND status = ?',
    ).run('cancelled', now, now, jobId, 'running');
    this.database.prepare(
      'UPDATE job_attempts SET status = ?, updated_at = ?, ended_at = ?, error_message = NULL, failure_type = NULL ' +
      'WHERE job_id = ? AND attempt_number = (SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = ?) ' +
      'AND status IN (?, ?, ?)',
    ).run('cancelled', now, now, jobId, jobId, 'running', 'failed', 'succeeded');
  }

  appendJobEvent(
    jobId: string,
    message: AirbyteLogEnvelope | AirbyteTraceEnvelope,
    attemptNumber?: number,
  ): void {
    this.database.prepare(
      'INSERT INTO job_events (job_id, created_at, message_json, attempt_number) VALUES (?, ?, ?, ?)',
    ).run(jobId, new Date().toISOString(), JSON.stringify(message), attemptNumber ?? null);
  }

  private ensureDefaultWorkspace(): void {
    const ensure = this.database.transaction(() => {
      const existing = this.database.prepare(
        'SELECT workspace_id FROM workspaces WHERE deleted_at IS NULL LIMIT 1',
      ).get();
      if (existing) return;
      this.database.prepare(
        'INSERT INTO workspaces (workspace_id, name, created_at) VALUES (?, ?, ?)',
      ).run(randomUUID(), 'Default Workspace', new Date().toISOString());
    });
    ensure.immediate();
  }

  private ensureColumn(table: string, column: string, definition: string): void {
    const hasColumn = (): boolean => {
      const columns = this.database.pragma('table_info(' + table + ')') as SqlRow[];
      return columns.some((row) => row.name === column);
    };
    if (hasColumn()) return;
    const addColumn = this.database.transaction(() => {
      if (!hasColumn()) this.database.exec('ALTER TABLE ' + table + ' ADD COLUMN ' + column + ' ' + definition);
    });
    addColumn.immediate();
  }

  private reconcileMappingRefreshScheduleStatus(): void {
    const rows = this.database.prepare(
      'SELECT connection_id, catalog_json FROM connections WHERE mapping_refresh_required <> 0',
    ).all() as SqlRow[];
    const update = this.database.prepare(
      'UPDATE connections SET mapping_refresh_required = ? WHERE connection_id = ?',
    );
    const reconcile = this.database.transaction(() => {
      for (const row of rows) {
        const catalog = nullableEncryptedJsonField<ConfiguredAirbyteCatalog>(row, 'catalog_json', this.configurationKey);
        update.run(mappingRefreshBlocksSync(catalog) ? 1 : 0, stringField(row, 'connection_id'));
      }
    });
    reconcile.immediate();
  }

  private migrateConfigurationStorage(): void {
    const migrateColumn = (
      table: 'sources' | 'destinations' | 'connections' | 'jobs' | 'airbyte_secrets' | 'workspaces',
      column: string,
    ) => {
      const rows = this.database.prepare(
        'SELECT rowid, ' + column + ' AS serialized_json FROM ' + table + ' WHERE ' + column + ' IS NOT NULL',
      ).all() as SqlRow[];
      const update = this.database.prepare(
        'UPDATE ' + table + ' SET ' + column + ' = ? WHERE rowid = ?',
      );
      for (const row of rows) {
        const serialized = stringField(row, 'serialized_json');
        const configuration = decryptConfiguration(serialized, this.configurationKey);
        if (!isEncryptedConfiguration(serialized)) {
          update.run(encryptConfiguration(configuration, this.configurationKey), integerField(row, 'rowid'));
        }
      }
    };
    const migrate = this.database.transaction(() => {
      migrateColumn('workspaces', 'notifications_json');
      migrateColumn('sources', 'configuration_json');
      migrateColumn('destinations', 'configuration_json');
      migrateColumn('airbyte_secrets', 'secret_json');
      migrateColumn('connections', 'catalog_json');
      migrateColumn('connections', 'configurations_json');
      migrateColumn('connections', 'pending_source_catalog_json');
      migrateColumn('connections', 'source_catalog_json');
      migrateColumn('jobs', 'catalog_json');
      migrateColumn('jobs', 'result_json');
    });
    migrate.immediate();
  }

  private page<T>(
    table: string,
    select: string,
    parameters: (string | number)[],
    limit: number,
    offset: number,
    convert: (row: SqlRow) => T,
  ): Page<T> {
    const rows = this.database.prepare(select + ' LIMIT ? OFFSET ?').all(
      ...parameters,
      limit,
      offset,
    ) as SqlRow[];
    const countSelect = 'SELECT COUNT(*) AS total FROM ' + table + suffixFromSelect(select);
    const count = this.database.prepare(countSelect).get(...parameters) as SqlRow;
    return {
      data: rows.map(convert),
      total: integerField(count, 'total'),
      limit,
      offset,
    };
  }
}

function workspaceFilter(column: string, workspaceIds: string[] | undefined): {
  sql: string;
  parameters: string[];
} {
  if (!workspaceIds?.length) return { sql: '', parameters: [] };
  return {
    sql: ' WHERE ' + column + ' IN (' + workspaceIds.map(() => '?').join(', ') + ')',
    parameters: workspaceIds,
  };
}

function suffixFromSelect(select: string): string {
  const whereIndex = select.indexOf(' WHERE ');
  if (whereIndex < 0) return '';
  const orderIndex = select.indexOf(' ORDER BY ', whereIndex);
  return orderIndex < 0 ? select.slice(whereIndex) : select.slice(whereIndex, orderIndex);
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

function isEncryptedConfiguration(serialized: string): boolean {
  try {
    const parsed: unknown = JSON.parse(serialized);
    return isJsonObject(parsed) && parsed[encryptedConfigurationMarker] === 1;
  } catch {
    return false;
  }
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function requiredJsonString(value: JsonObject, key: string): string {
  const field = value[key];
  if (typeof field !== 'string') throw new Error('Stored application credentials are invalid');
  return field;
}

function applicationFromRow(row: SqlRow, key: Buffer): ApplicationResource {
  const credentials = decryptConfiguration(stringField(row, 'credentials_json'), key);
  return {
    id: stringField(row, 'application_id'),
    name: stringField(row, 'name'),
    clientId: stringField(row, 'client_id'),
    clientSecret: requiredJsonString(credentials, 'clientSecret'),
    createdAt: integerField(row, 'created_at'),
  };
}

function workspaceFromRow(row: SqlRow, secretKey: Buffer): WorkspaceResource {
  const notifications = nullableEncryptedJsonField<JsonObject>(row, 'notifications_json', secretKey);
  const tombstone = nullableStringField(row, 'deleted_at');
  return {
    workspaceId: stringField(row, 'workspace_id'),
    name: stringField(row, 'name'),
    ...(notifications === undefined ? {} : { notifications }),
    createdAt: stringField(row, 'created_at'),
    ...(tombstone === undefined ? {} : { tombstone: true }),
  };
}

function tagFromRow(row: SqlRow): TagResource {
  return {
    tagId: stringField(row, 'tag_id'),
    name: stringField(row, 'name'),
    color: stringField(row, 'color'),
    workspaceId: stringField(row, 'workspace_id'),
  };
}

function connectorDefinitionFromRow(row: SqlRow): ConnectorDefinitionResource {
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
  row: SqlRow,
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

function sourceFromRow(row: SqlRow, key: Buffer): SourceResource {
  const deletedAt = nullableStringField(row, 'deleted_at');
  return {
    sourceId: stringField(row, 'source_id'),
    name: stringField(row, 'name'),
    sourceType: stringField(row, 'source_type'),
    workspaceId: stringField(row, 'workspace_id'),
    configuration: decryptConfiguration(stringField(row, 'configuration_json'), key),
    connector: jsonField(row, 'connector_json'),
    createdAt: stringField(row, 'created_at'),
    ...(deletedAt === undefined ? {} : { deletedAt }),
  };
}

function destinationFromRow(row: SqlRow, key: Buffer): DestinationResource {
  const deletedAt = nullableStringField(row, 'deleted_at');
  return {
    destinationId: stringField(row, 'destination_id'),
    name: stringField(row, 'name'),
    destinationType: stringField(row, 'destination_type'),
    workspaceId: stringField(row, 'workspace_id'),
    configuration: decryptConfiguration(stringField(row, 'configuration_json'), key),
    connector: jsonField(row, 'connector_json'),
    createdAt: stringField(row, 'created_at'),
    ...(deletedAt === undefined ? {} : { deletedAt }),
  };
}

function connectionFromRow(row: SqlRow, key: Buffer): ConnectionResource {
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

function jobFromRow(row: SqlRow, key: Buffer): JobResource {
  const startedAt = nullableStringField(row, 'started_at');
  const cancelRequestedAt = nullableStringField(row, 'cancel_requested_at');
  const nextAttemptAt = nullableStringField(row, 'next_attempt_at');
  const endedAt = nullableStringField(row, 'ended_at');
  const result = nullableEncryptedJsonField<SyncResult>(row, 'result_json', key);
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

function eventFromRow(row: SqlRow): JobEvent {
  const attemptNumber = nullableIntegerField(row, 'attempt_number');
  return {
    jobId: stringField(row, 'job_id'),
    sequence: integerField(row, 'sequence'),
    createdAt: stringField(row, 'created_at'),
    message: jsonField(row, 'message_json'),
    ...(attemptNumber === undefined ? {} : { attemptNumber }),
  };
}

function jobAttemptFromRow(row: SqlRow): JobAttemptResource {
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

function stringField(row: SqlRow, key: string): string {
  const value = row[key];
  if (typeof value !== 'string') throw new TypeError('Invalid SQLite row field: ' + key);
  return value;
}

function nullableStringField(row: SqlRow, key: string): string | undefined {
  const value = row[key];
  if (value === null || value === undefined) return undefined;
  if (typeof value !== 'string') throw new TypeError('Invalid SQLite row field: ' + key);
  return value;
}

function nullableIntegerField(row: SqlRow, key: string): number | undefined {
  const value = row[key];
  if (value === null || value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    throw new TypeError('Invalid SQLite row field: ' + key);
  }
  return value;
}

function integerField(row: SqlRow, key: string): number {
  const value = row[key];
  if (typeof value !== 'number') throw new TypeError('Invalid SQLite row field: ' + key);
  return value;
}

function jsonField<T>(row: SqlRow, key: string): T {
  const value = row[key];
  if (typeof value !== 'string') throw new TypeError('Invalid SQLite row field: ' + key);
  return JSON.parse(value) as T;
}

function nullableJsonField<T>(row: SqlRow, key: string): T | undefined {
  const value = row[key];
  if (value === null || value === undefined) return undefined;
  if (typeof value !== 'string') throw new TypeError('Invalid SQLite row field: ' + key);
  return JSON.parse(value) as T;
}

function nullableEncryptedJsonField<T>(row: SqlRow, key: string, secretKey: Buffer): T | undefined {
  const value = nullableStringField(row, key);
  return value === undefined ? undefined : decryptConfiguration(value, secretKey) as T;
}

function statusCounts<T extends string>(rows: SqlRow[], statuses: readonly T[]): Record<T, number> {
  const counts = Object.fromEntries(statuses.map((status) => [status, 0])) as Record<T, number>;
  for (const row of rows) {
    const status = stringField(row, 'status');
    if (Object.hasOwn(counts, status)) counts[status as T] = integerField(row, 'count');
  }
  return counts;
}

function isOwnerProcessRunning(processId: number): boolean {
  if (!Number.isSafeInteger(processId) || processId < 1) return false;
  try {
    process.kill(processId, 0);
    return true;
  } catch (error) {
    return typeof error === 'object'
      && error !== null
      && 'code' in error
      && error.code === 'EPERM';
  }
}
