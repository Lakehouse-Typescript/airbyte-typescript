import type { SyncResult } from '../engine/sync.js';
import type { AirbyteConnectorCatalogEntry } from '../connectors/registry.js';
import type { BuiltinConnectorName } from '../runtime/load-connector.js';
import type {
  AirbyteFailureType,
  AirbyteDestinationSyncMode,
  AirbyteLogEnvelope,
  AirbyteCatalog,
  AirbyteSyncMode,
  AirbyteTraceEnvelope,
  ConfiguredAirbyteCatalog,
  JsonObject,
  StreamDescriptor,
} from '../protocol/types.js';

export interface ApplicationResource {
  id: string;
  name: string;
  clientId: string;
  clientSecret: string;
  createdAt: number;
}

export interface ApplicationCredentials {
  clientId: string;
  clientSecret: string;
  tokenSigningKey?: string;
}

export interface WorkspaceResource {
  workspaceId: string;
  name: string;
  notifications?: JsonObject;
  createdAt: string;
  tombstone?: boolean;
}

export type WorkspaceWebhookEventType =
  | 'success'
  | 'failure'
  | 'connection_update'
  | 'connection_update_action_required';

export interface PendingWebhookDelivery {
  deliveryId: string;
  url: string;
  payload: JsonObject;
  attemptCount: number;
}

export interface TagResource {
  tagId: string;
  name: string;
  color: string;
  workspaceId: string;
}

export type OAuthActorType = 'source' | 'destination';

export type ConnectorDefinitionRole = 'source' | 'destination';

export interface ConnectorDefinitionResource {
  id: string;
  workspaceId: string;
  role: ConnectorDefinitionRole;
  name: string;
  dockerRepository: string;
  dockerImageTag: string;
  documentationUrl?: string;
  createdAt: string;
  updatedAt: string;
}

export interface DeclarativeSourceDefinitionResource {
  id: string;
  workspaceId: string;
  name: string;
  manifest: JsonObject;
  version: number;
  createdAt: string;
  updatedAt: string;
}

export interface CreateDeclarativeSourceDefinitionInput {
  workspaceId: string;
  name: string;
  manifest: JsonObject;
  version?: number;
}

export interface CreateConnectorDefinitionInput {
  workspaceId: string;
  role: ConnectorDefinitionRole;
  name: string;
  dockerRepository: string;
  dockerImageTag: string;
  documentationUrl?: string;
}

export type ConnectorReference =
  | { kind: 'builtin'; id: BuiltinConnectorName }
  | { kind: 'registered'; name: string }
  | { kind: 'definition'; definitionId: string }
  | { kind: 'declarative'; definitionId: string }
  | { kind: 'catalog'; entry: AirbyteConnectorCatalogEntry }
  | { kind: 'module'; specifier: string }
  | { kind: 'executable'; command: string; args?: string[] }
  | {
    kind: 'docker';
    image: string;
    runtime?: string;
    mountPath?: string;
    args?: string[];
    user?: string;
  };

export interface SourceResource {
  sourceId: string;
  definitionId?: string;
  name: string;
  sourceType: string;
  workspaceId: string;
  configuration: JsonObject;
  connector: ConnectorReference;
  createdAt: string;
  deletedAt?: string;
}

export interface DestinationResource {
  destinationId: string;
  name: string;
  destinationType: string;
  workspaceId: string;
  configuration: JsonObject;
  connector: ConnectorReference;
  createdAt: string;
  deletedAt?: string;
}

export type CronDialect = 'quartz' | 'unix';

export type ConnectionSchedule =
  | { scheduleType: 'manual' }
  | { scheduleType: 'cron'; cronExpression: string; timeZone?: string; cronDialect?: CronDialect }
  | { scheduleType: 'basic'; basicTiming: string };

export type SchemaChangePolicy =
  | 'propagate_all'
  | 'propagate_fields'
  | 'approve_changes'
  | 'stop_on_change';

export type NonBreakingSchemaUpdatesBehavior =
  | 'ignore'
  | 'disable_connection'
  | 'propagate_columns'
  | 'propagate_fully';

export type NamespaceDefinition = 'source' | 'destination' | 'custom_format';

export interface SchemaChangeSummary {
  addedStreams: string[];
  removedStreams: string[];
  addedFields: string[];
  removedFields: string[];
  modifiedFields: string[];
  breakingChanges: string[];
}

export interface SelectedFieldConfiguration extends JsonObject {
  fieldPath?: string[];
  field_path?: string[];
}

export interface ConnectionStreamConfiguration extends JsonObject {
  name?: string;
  namespace?: string | null;
  streamName?: string;
  streamNamespace?: string | null;
  selected?: boolean;
  syncMode?: string;
  sync_mode?: string;
  cursorField?: string[];
  cursor_field?: string[];
  primaryKey?: string[][];
  primary_key?: string[][];
  destinationSyncMode?: AirbyteDestinationSyncMode;
  destination_sync_mode?: AirbyteDestinationSyncMode;
  generationId?: number | null;
  generation_id?: number | null;
  minimumGenerationId?: number | null;
  minimum_generation_id?: number | null;
  syncId?: number | null;
  sync_id?: number | null;
  destinationObjectName?: string;
  destination_object_name?: string;
  includeFiles?: boolean;
  include_files?: boolean;
  mappers?: JsonObject[];
  selectedFields?: Array<SelectedFieldConfiguration | string[]>;
  selected_fields?: Array<SelectedFieldConfiguration | string[]>;
}

export interface ConnectionConfigurations extends JsonObject {
  streams: ConnectionStreamConfiguration[];
}

export interface ConnectionResource {
  connectionId: string;
  name: string;
  sourceId: string;
  destinationId: string;
  workspaceId: string;
  tags: TagResource[];
  schedule: ConnectionSchedule;
  namespaceDefinition: NamespaceDefinition;
  namespaceFormat?: string;
  prefix: string;
  schemaChangePolicy: SchemaChangePolicy;
  nonBreakingSchemaUpdatesBehavior?: NonBreakingSchemaUpdatesBehavior;
  nextRunAt?: string;
  status: 'active' | 'inactive' | 'deprecated';
  deletedAt?: string;
  catalog?: ConfiguredAirbyteCatalog;
  mappingRefreshRequired?: StreamDescriptor[];
  configurations?: ConnectionConfigurations;
  sourceCatalog?: AirbyteCatalog;
  pendingSourceCatalog?: AirbyteCatalog;
  schemaChangesPending?: boolean;
  schemaChangeSummary?: SchemaChangeSummary;
  createdAt: string;
  updatedAt: string;
}

export type JobStatus =
  | 'pending'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'incomplete'
  | 'cancelled';

export interface JobRetryState {
  completeFailures: number;
  partialFailures: number;
  successiveCompleteFailures: number;
}

export type RefreshMode = 'remove_records' | 'retain_records';

export interface JobResource {
  jobId: string;
  connectionId: string;
  jobType: 'sync' | 'reset' | 'clear' | 'refresh';
  streamDescriptors?: StreamDescriptor[];
  refreshMode?: RefreshMode;
  triggeredBy: 'manual' | 'scheduled' | 'recovery';
  status: JobStatus;
  createdAt: string;
  updatedAt: string;
  startedAt?: string;
  cancelRequestedAt?: string;
  nextAttemptAt?: string;
  endedAt?: string;
  result?: SyncResult;
  errorMessage?: string;
  attempts?: JobAttemptResource[];
}

export interface JobApiResource extends JobResource {
  id: string;
  startTime: string;
  lastUpdatedAt: string;
}

export interface JobAttemptResource {
  jobId: string;
  attemptNumber: number;
  status: 'running' | 'succeeded' | 'failed' | 'cancelled';
  startedAt: string;
  endedAt?: string;
  recordCountsScope?: 'checkpointed';
  recordsRead: number;
  recordsPassedToDestination: number;
  recordsCommitted: number;
  recordsRejected: number;
  checkpointsCommitted: number;
  errorMessage?: string;
  failureType?: AirbyteFailureType;
}

export interface JobEvent {
  jobId: string;
  sequence: number;
  createdAt: string;
  message: AirbyteLogEnvelope | AirbyteTraceEnvelope;
  attemptNumber?: number;
}

export interface StreamProperty {
  streamName: string;
  streamNamespace?: string | null;
  jsonSchema: JsonObject;
  syncModes: string[];
  propertyFields: string[][];
  supportedSyncModes: AirbyteSyncMode[];
  sourceDefinedCursorField: boolean;
  sourceDefinedCursor: boolean;
  defaultCursorField: string[];
  sourceDefinedPrimaryKey: string[][];
  destinationSyncModes: AirbyteDestinationSyncMode[];
}

export interface StreamPropertiesResponse {
  streams: StreamProperty[];
}

export interface Page<T> {
  data: T[];
  total: number;
  limit: number;
  offset: number;
}

export interface CreateSourceInput {
  name: string;
  sourceType: string;
  workspaceId: string;
  configuration: JsonObject;
  connector: ConnectorReference;
}

export interface CreateDestinationInput {
  name: string;
  destinationType: string;
  workspaceId: string;
  configuration: JsonObject;
  connector: ConnectorReference;
}

export interface CreateConnectionInput {
  name: string;
  sourceId: string;
  destinationId: string;
  workspaceId: string;
  tagIds?: string[];
  schedule: ConnectionSchedule;
  namespaceDefinition?: NamespaceDefinition;
  namespaceFormat?: string;
  prefix?: string;
  schemaChangePolicy?: SchemaChangePolicy;
  status?: ConnectionResource['status'];
  nextRunAt?: string;
  catalog?: ConfiguredAirbyteCatalog;
  configurations?: ConnectionConfigurations;
  sourceCatalog?: AirbyteCatalog;
}

export interface JobListFilter {
  connectionId?: string;
  workspaceIds?: string[];
  jobType?: JobResource['jobType'];
  status?: JobStatus;
  createdAtStart?: string;
  createdAtEnd?: string;
  updatedAtStart?: string;
  updatedAtEnd?: string;
  orderBy?: {
    field: 'createdAt' | 'updatedAt';
    direction: 'ASC' | 'DESC';
  };
}
