export class AirbyteError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class ConnectionDependencyUnavailableError extends Error {
  constructor(readonly dependency: 'Source' | 'Destination' | 'Workspace') {
    super(dependency + ' was not found');
    this.name = 'ConnectionDependencyUnavailableError';
  }
}

export class ConnectionUnavailableError extends Error {
  constructor() {
    super('Connection was not found');
    this.name = 'ConnectionUnavailableError';
  }
}

export class ConnectionUpdateConflictError extends Error {
  constructor() {
    super(
      'The connection changed while the update was being prepared. Retry with the latest settings.',
    );
    this.name = 'ConnectionUpdateConflictError';
  }
}

export class ConnectionWorkspaceConflictError extends Error {
  constructor() {
    super(
      'Source and destination must belong to the connection workspace. Retry with the latest settings.',
    );
    this.name = 'ConnectionWorkspaceConflictError';
  }
}

export class ConnectorRegistryError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ConnectorRegistryError';
  }
}

export class ControlPlaneError extends Error {
  constructor(
    readonly statusCode: number,
    message: string,
    options?: ErrorOptions,
    readonly exposeMessageToClient = statusCode < 500,
  ) {
    super(message, options);
    this.name = 'ControlPlaneError';
  }
}

/** A JSON number whose decimal value would change when serialized by JavaScript. */
export class JsonNumberPrecisionError extends RangeError {
  constructor(position?: number) {
    super(
      'JSON number cannot be represented without losing precision' +
        (position === undefined ? '' : ` at character ${position}`),
    );
    this.name = 'JsonNumberPrecisionError';
  }
}

export class PageSizeReductionRequiredError extends Error {
  constructor(
    message: string,
    readonly statusCode?: number,
  ) {
    super(message);
    this.name = 'PageSizeReductionRequiredError';
  }
}

export class PaginationResetRequiredError extends Error {
  constructor(
    message = 'The response requested a pagination reset',
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'PaginationResetRequiredError';
  }
}

export class RequestWindowSplitRequiredError extends Error {
  constructor(
    message = 'The response requested a request window split',
    readonly statusCode?: number,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'RequestWindowSplitRequiredError';
  }
}

export class SchemaProjectionError extends Error {}

export class SourceWorkspaceMoveConflictError extends Error {
  constructor() {
    super(
      'A source with existing connections cannot be moved to another workspace',
    );
    this.name = 'SourceWorkspaceMoveConflictError';
  }
}

export class StreamConfigurationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'StreamConfigurationError';
  }
}

export class StreamMapperError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'StreamMapperError';
  }
}

export class Utf8DecodingError extends SyntaxError {}

export class WebhookTargetPolicyError extends Error {
  constructor() {
    super('Webhook target must resolve to a public IP address');
    this.name = 'WebhookTargetPolicyError';
  }
}

export class WorkspaceUnavailableError extends Error {
  constructor() {
    super('Workspace was not found');
    this.name = 'WorkspaceUnavailableError';
  }
}

/** Match ControlPlaneError and optionally narrow its statusCode. */
export function isControlPlaneError<
  Value extends ControlPlaneError['statusCode'],
>(
  error: unknown, status: Value, ...others: Value[]
): error is ControlPlaneError & { readonly statusCode: Value };
export function isControlPlaneError(
  error: unknown, ...statuses: ControlPlaneError['statusCode'][]
): error is ControlPlaneError;
export function isControlPlaneError(
  error: unknown, ...statuses: ControlPlaneError['statusCode'][]
): error is ControlPlaneError {
  return error instanceof ControlPlaneError &&
    (statuses.length === 0 || statuses.includes(error.statusCode));
}
