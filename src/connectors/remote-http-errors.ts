import { ConfigurationError, SyncError } from '../core/errors.js';

export function remoteHttpStatusError(status: number, message: string): ConfigurationError | SyncError {
  return isTransientHttpStatus(status)
    ? new SyncError(message, undefined, 'transient_error')
    : new ConfigurationError(message);
}

export function remoteOperationError(error: unknown, message: string): ConfigurationError | SyncError {
  return isTransientRemoteError(error)
    ? new SyncError(message, { cause: error }, 'transient_error')
    : new ConfigurationError(message, { cause: error });
}

function isTransientRemoteError(error: unknown): boolean {
  if (error instanceof SyncError && error.failureType === 'transient_error') return true;

  const status = remoteErrorStatus(error);
  if (status !== undefined) return isTransientHttpStatus(status);

  let current: unknown = error;
  for (let depth = 0; depth < 4 && isObject(current); depth += 1) {
    if (current instanceof TypeError || current.name === 'TimeoutError' || current.name === 'AbortError') return true;
    if (typeof current.code === 'string' && TRANSIENT_NETWORK_CODES.has(current.code)) return true;
    current = current.cause;
  }
  return false;
}

function remoteErrorStatus(error: unknown): number | undefined {
  let current: unknown = error;
  for (let depth = 0; depth < 4 && isObject(current); depth += 1) {
    const response = isObject(current.response) ? current.response : undefined;
    const metadata = isObject(current.$metadata) ? current.$metadata : undefined;
    for (const candidate of [
      current.status,
      current.statusCode,
      current.code,
      response?.status,
      response?.statusCode,
      metadata?.httpStatusCode,
    ]) {
      const status = typeof candidate === 'number'
        ? candidate
        : typeof candidate === 'string' && /^\d{3}$/u.test(candidate) ? Number(candidate) : undefined;
      if (status !== undefined && Number.isInteger(status) && status >= 100 && status <= 599) return status;
    }
    current = current.cause;
  }
  return undefined;
}

function isTransientHttpStatus(status: number): boolean {
  return status === 408 || status === 429 || status >= 500 && status < 600;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

const TRANSIENT_NETWORK_CODES = new Set([
  'ECONNABORTED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EPIPE',
  'ETIMEDOUT',
  'ERR_STREAM_PREMATURE_CLOSE',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
]);
