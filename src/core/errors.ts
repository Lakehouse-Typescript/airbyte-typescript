import type { AirbyteFailureType } from '../protocol/types.js';
import { AirbyteError } from '../error-definitions.js';


export { AirbyteError } from '../error-definitions.js';

export class ConfigurationError extends AirbyteError {}
export class ProtocolError extends AirbyteError {}
export class ProtocolCompatibilityError extends ProtocolError {}
export class SyncError extends AirbyteError {
  constructor(message: string, options?: ErrorOptions, readonly failureType?: AirbyteFailureType) {
    super(message, options);
  }
}
