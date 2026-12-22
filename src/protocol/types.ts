export const AIRBYTE_PROTOCOL_VERSION = '0.19.0' as const;

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonObject | JsonValue[];
export interface JsonObject {
  [key: string]: JsonValue;
}

export type AirbyteSyncMode = 'full_refresh' | 'incremental';
export type AirbyteDestinationSyncMode = 'append' | 'overwrite' | 'append_dedup' | 'update' | 'soft_delete';
export type AirbyteStateType = 'GLOBAL' | 'STREAM' | 'LEGACY';
export type AirbyteLogLevel = 'FATAL' | 'ERROR' | 'WARN' | 'INFO' | 'DEBUG' | 'TRACE';
export type AirbyteRecordMessageMetaChangeType = 'NULLED' | 'TRUNCATED';
export type AirbyteRecordMessageMetaChangeReason =
  | 'SOURCE_RECORD_SIZE_LIMITATION'
  | 'DESTINATION_RECORD_SIZE_LIMITATION'
  | 'PLATFORM_RECORD_SIZE_LIMITATION'
  | 'SOURCE_FIELD_SIZE_LIMITATION'
  | 'DESTINATION_FIELD_SIZE_LIMITATION'
  | 'PLATFORM_FIELD_SIZE_LIMITATION'
  | 'SOURCE_SERIALIZATION_ERROR'
  | 'DESTINATION_SERIALIZATION_ERROR'
  | 'PLATFORM_SERIALIZATION_ERROR'
  | 'SOURCE_RETRIEVAL_ERROR'
  | 'DESTINATION_TYPECAST_ERROR';
export type AirbyteTraceType = 'ERROR' | 'ESTIMATE' | 'STREAM_STATUS' | 'ANALYTICS';
export type AirbyteEstimateType = 'STREAM' | 'SYNC';
export type AirbyteStreamStatus = 'STARTED' | 'RUNNING' | 'COMPLETE' | 'INCOMPLETE';
export type AirbyteStreamStatusReasonType = 'RATE_LIMITED';
export type AirbyteAdvancedAuthFlowType = 'oauth2.0' | 'oauth1.0';

export interface AirbyteJsonSchema extends JsonObject {}

export interface ConnectorSpecification {
  connectionSpecification: JsonObject;
  protocol_version?: string;
  documentationUrl?: string;
  changelogUrl?: string;
  supportsIncremental?: boolean;
  supportsNormalization?: boolean;
  supportsDBT?: boolean;
  supportsRefreshes?: boolean;
  supported_destination_sync_modes?: AirbyteDestinationSyncMode[];
  advanced_auth?: AdvancedAuthSpecification;
  authSpecification?: AirbyteAuthSpecification;
  [key: string]: unknown;
}

export interface OAuth2Specification {
  rootObject?: Array<string | number>;
  oauthFlowInitParameters?: string[][];
  oauthFlowOutputParameters?: string[][];
  [key: string]: unknown;
}

export interface AirbyteAuthSpecification {
  auth_type?: 'oauth2.0';
  oauth2Specification?: OAuth2Specification;
  [key: string]: unknown;
}

export interface OAuthConnectorInputSpecification {
  consent_url: string;
  access_token_url: string;
  scope?: string;
  access_token_headers?: JsonObject;
  access_token_params?: JsonObject;
  extract_output?: string[];
  state?: {
    min?: number;
    max?: number;
    [key: string]: unknown;
  };
  client_id_key?: string;
  client_secret_key?: string;
  scope_key?: string;
  state_key?: string;
  auth_code_key?: string;
  redirect_uri_key?: string;
  token_expiry_key?: string;
  [key: string]: unknown;
}

export interface OAuthConfigSpecification {
  oauth_user_input_from_connector_config_specification?: JsonObject;
  oauth_connector_input_specification?: OAuthConnectorInputSpecification;
  complete_oauth_output_specification?: JsonObject;
  complete_oauth_server_input_specification?: JsonObject;
  complete_oauth_server_output_specification?: JsonObject;
  [key: string]: unknown;
}

export interface AdvancedAuthSpecification {
  auth_flow_type?: AirbyteAdvancedAuthFlowType;
  predicate_key?: string[];
  predicate_value?: string;
  oauth_config_specification?: OAuthConfigSpecification;
  [key: string]: unknown;
}

export interface AirbyteConnectionStatus {
  status: 'SUCCEEDED' | 'FAILED';
  message?: string;
  [key: string]: unknown;
}

export interface AirbyteCatalog {
  streams: AirbyteStream[];
  [key: string]: unknown;
}

export interface AirbyteStream {
  name: string;
  json_schema: AirbyteJsonSchema;
  supported_sync_modes: AirbyteSyncMode[];
  source_defined_cursor?: boolean;
  default_cursor_field?: string[];
  source_defined_primary_key?: string[][];
  namespace?: string | null;
  is_resumable?: boolean;
  is_file_based?: boolean;
  [key: string]: unknown;
}

export interface ConfiguredAirbyteCatalog {
  streams: ConfiguredAirbyteStream[];
  [key: string]: unknown;
}

export interface ConfiguredAirbyteStream {
  stream: AirbyteStream;
  sync_mode: AirbyteSyncMode;
  destination_sync_mode: AirbyteDestinationSyncMode;
  destination_object_name?: string;
  cursor_field?: string[];
  primary_key?: string[][];
  mappers?: JsonObject[];
  generation_id?: number | null;
  minimum_generation_id?: number | null;
  sync_id?: number | null;
  include_files?: boolean;
  [key: string]: unknown;
}

export interface StreamDescriptor {
  name: string;
  namespace?: string | null;
  [key: string]: unknown;
}

export interface AirbyteStateStream {
  stream_descriptor: StreamDescriptor;
  stream_state?: JsonObject | null;
  [key: string]: unknown;
}

export interface AirbyteGlobalState {
  shared_state?: JsonObject | null;
  stream_states: AirbyteStateStream[];
  [key: string]: unknown;
}

export interface AirbyteStateStats {
  recordCount?: number;
  rejectedRecordCount?: number;
  additionalStats?: Record<string, number>;
  [key: string]: unknown;
}

export interface AirbyteStateMessage {
  type?: AirbyteStateType;
  stream?: AirbyteStateStream | null;
  global?: AirbyteGlobalState | null;
  data?: JsonObject | null;
  sourceStats?: AirbyteStateStats | null;
  destinationStats?: AirbyteStateStats | null;
  [key: string]: unknown;
}

export interface AirbyteRecordMessage {
  stream: string;
  data: JsonObject;
  emitted_at: number;
  namespace?: string | null;
  meta?: AirbyteRecordMessageMeta;
  file_reference?: AirbyteRecordMessageFileReference;
  [key: string]: unknown;
}

export interface AirbyteRecordMessageMetaChange {
  field: string;
  change: AirbyteRecordMessageMetaChangeType;
  reason: AirbyteRecordMessageMetaChangeReason;
  [key: string]: unknown;
}

export interface AirbyteRecordMessageMeta {
  changes?: AirbyteRecordMessageMetaChange[];
  [key: string]: unknown;
}

export interface AirbyteRecordMessageFileReference {
  staging_file_url?: string;
  source_file_relative_path?: string;
  file_size_bytes?: number;
  [key: string]: unknown;
}

export interface AirbyteLogMessage {
  level: AirbyteLogLevel;
  message: string;
  stack_trace?: string;
  [key: string]: unknown;
}

export type AirbyteFailureType = 'system_error' | 'config_error' | 'transient_error';

export interface AirbyteErrorTraceMessage {
  message: string;
  internal_message?: string;
  stack_trace?: string;
  failure_type?: AirbyteFailureType;
  stream_descriptor?: StreamDescriptor;
  [key: string]: unknown;
}

export interface AirbyteEstimateTraceMessage {
  name: string;
  type: AirbyteEstimateType;
  namespace?: string | null;
  row_estimate?: number;
  byte_estimate?: number;
  [key: string]: unknown;
}

export interface AirbyteStreamStatusRateLimitedReason {
  quota_reset?: number;
  [key: string]: unknown;
}

export interface AirbyteStreamStatusReason {
  type: AirbyteStreamStatusReasonType;
  rate_limited?: AirbyteStreamStatusRateLimitedReason;
  [key: string]: unknown;
}

export interface AirbyteStreamStatusTraceMessage {
  stream_descriptor: StreamDescriptor;
  status: AirbyteStreamStatus;
  reasons?: AirbyteStreamStatusReason[];
  [key: string]: unknown;
}

export interface AirbyteAnalyticsTraceMessage {
  type: string;
  value?: string;
  [key: string]: unknown;
}

export interface AirbyteTraceMessage {
  type: AirbyteTraceType;
  emitted_at: number;
  error?: AirbyteErrorTraceMessage;
  estimate?: AirbyteEstimateTraceMessage;
  stream_status?: AirbyteStreamStatusTraceMessage;
  analytics?: AirbyteAnalyticsTraceMessage;
  [key: string]: unknown;
}

export interface AirbyteControlMessage {
  type: 'CONNECTOR_CONFIG';
  emitted_at: number;
  connectorConfig?: AirbyteControlConnectorConfigMessage;
  [key: string]: unknown;
}

export interface AirbyteControlConnectorConfigMessage {
  config: JsonObject;
  [key: string]: unknown;
}

export interface DestinationCatalog {
  operations: DestinationOperation[];
  [key: string]: unknown;
}

export interface DestinationOperation {
  object_name: string;
  sync_mode: AirbyteDestinationSyncMode;
  json_schema: AirbyteJsonSchema;
  matching_keys?: string[][];
  [key: string]: unknown;
}

export interface AirbyteMessageBase {
  type: AirbyteMessageType;
  [key: string]: unknown;
}

export type AirbyteMessageType =
  | 'RECORD'
  | 'STATE'
  | 'LOG'
  | 'SPEC'
  | 'CONNECTION_STATUS'
  | 'CATALOG'
  | 'TRACE'
  | 'CONTROL'
  | 'DESTINATION_CATALOG';

export interface AirbyteRecordEnvelope extends AirbyteMessageBase {
  type: 'RECORD';
  record: AirbyteRecordMessage;
}

export interface AirbyteStateEnvelope extends AirbyteMessageBase {
  type: 'STATE';
  state: AirbyteStateMessage;
}

export interface AirbyteLogEnvelope extends AirbyteMessageBase {
  type: 'LOG';
  log: AirbyteLogMessage;
}

export interface AirbyteSpecEnvelope extends AirbyteMessageBase {
  type: 'SPEC';
  spec: ConnectorSpecification;
}

export interface AirbyteConnectionStatusEnvelope extends AirbyteMessageBase {
  type: 'CONNECTION_STATUS';
  connectionStatus: AirbyteConnectionStatus;
}

export interface AirbyteCatalogEnvelope extends AirbyteMessageBase {
  type: 'CATALOG';
  catalog: AirbyteCatalog;
}

export interface AirbyteTraceEnvelope extends AirbyteMessageBase {
  type: 'TRACE';
  trace: AirbyteTraceMessage;
}

export interface AirbyteControlEnvelope extends AirbyteMessageBase {
  type: 'CONTROL';
  control: AirbyteControlMessage;
}

export interface AirbyteDestinationCatalogEnvelope extends AirbyteMessageBase {
  type: 'DESTINATION_CATALOG';
  destination_catalog: DestinationCatalog;
}

export type AirbyteMessage =
  | AirbyteRecordEnvelope
  | AirbyteStateEnvelope
  | AirbyteLogEnvelope
  | AirbyteSpecEnvelope
  | AirbyteConnectionStatusEnvelope
  | AirbyteCatalogEnvelope
  | AirbyteTraceEnvelope
  | AirbyteControlEnvelope
  | AirbyteDestinationCatalogEnvelope;

export interface AirbyteDataChannelConfig {
  medium: 'SOCKET';
  format: 'PROTOBUF' | 'JSONL';
  directory: string;
  socketPaths: string[];
  signal?: AbortSignal;
  abort?: () => void;
  dispose?: () => void;
}

export interface AirbyteFileTransferConfig {
  directory: string;
  stagingDirectory: string;
}

export interface AirbyteSource {
  supportsFileTransfer?: boolean;
  cpuLimit?: number;
  localFilePath?(config: JsonObject): string;
  spec(signal?: AbortSignal): ConnectorSpecification | Promise<ConnectorSpecification>;
  check(config: JsonObject, signal?: AbortSignal): AirbyteConnectionStatus | Promise<AirbyteConnectionStatus>;
  discover(config: JsonObject, signal?: AbortSignal): AirbyteCatalog | Promise<AirbyteCatalog>;
  read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncIterable<AirbyteMessage> | Promise<AsyncIterable<AirbyteMessage>>;
}

export interface AirbyteDestination {
  supportsFileTransfer?: boolean;
  cpuLimit?: number;
  destinationObjectKey?(stream: ConfiguredAirbyteStream, config: JsonObject): string;
  localFilePath?(config: JsonObject): string;
  localFileLockPath?(config: JsonObject): Promise<string>;
  spec(signal?: AbortSignal): ConnectorSpecification | Promise<ConnectorSpecification>;
  check(config: JsonObject, signal?: AbortSignal): AirbyteConnectionStatus | Promise<AirbyteConnectionStatus>;
  discover?(config: JsonObject, signal?: AbortSignal): DestinationCatalog | Promise<DestinationCatalog>;
  clear?(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): void | Promise<void>;
  write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncIterable<AirbyteStateMessage> | Promise<AsyncIterable<AirbyteStateMessage>>;
}
