export {
  ElasticsearchJsonPrecisionError,
  ElasticsearchJsonResponseError,
} from './connectors/elasticsearch-destination.js';
export {
  ElasticsearchRecoveryError,
} from './connectors/elasticsearch-publication.js';
export {
  HttpRequestError,
  HttpResponseSizeLimitError,
} from './connectors/http.js';

export {
  ConfigurationError,
  ProtocolCompatibilityError,
  ProtocolError,
  SyncError,
} from './core/errors.js';

export { SyncAttemptError } from './engine/sync.js';
export {
  AirbyteError,
  ConnectionDependencyUnavailableError,
  ConnectionUnavailableError,
  ConnectionUpdateConflictError,
  ConnectionWorkspaceConflictError,
  ConnectorRegistryError,
  ControlPlaneError,
  JsonNumberPrecisionError,
  PageSizeReductionRequiredError,
  PaginationResetRequiredError,
  RequestWindowSplitRequiredError,
  SchemaProjectionError,
  SourceWorkspaceMoveConflictError,
  StreamConfigurationError,
  StreamMapperError,
  Utf8DecodingError,
  WebhookTargetPolicyError,
  WorkspaceUnavailableError,
} from './error-definitions.js';
export { isControlPlaneError } from './error-definitions.js';
