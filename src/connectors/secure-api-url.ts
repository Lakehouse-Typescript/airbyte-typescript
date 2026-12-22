import { ConfigurationError } from '../core/errors.js';
import type { JsonObject } from '../protocol/types.js';

export function assertSecureApiUrl(url: URL, configuration: JsonObject, field: string): void {
  const allowInsecureHttp = configuration.allow_insecure_http;
  if (allowInsecureHttp !== undefined && typeof allowInsecureHttp !== 'boolean') {
    throw new ConfigurationError('allow_insecure_http must be a boolean');
  }
  if (url.protocol !== 'https:' && url.protocol !== 'http:') {
    throw new ConfigurationError(`${field} must use HTTP or HTTPS`);
  }
  if (url.protocol === 'http:' && allowInsecureHttp !== true) {
    throw new ConfigurationError(`${field} must use HTTPS. Set allow_insecure_http to true for a trusted HTTP endpoint.`);
  }
}
