import type {
  DeclarativeCustomErrorHandler,
  DeclarativeCustomErrorHandlerContext,
  DeclarativeCustomRecordComponentInitContext,
} from '../declarative.js';
import { defaultHttpFailureType, defaultHttpResponseAction } from '../http.js';
export { SubstreamStateMigration } from '../declarative-upstream-migrations.js';

export class ErrorHandlerWithRateLimiter implements DeclarativeCustomErrorHandler {
  readonly maxRetries = 5;
  readonly maxTime = 600;

  constructor(_context: DeclarativeCustomRecordComponentInitContext) {}

  interpretResponse(context: DeclarativeCustomErrorHandlerContext) {
    if (context.response === undefined) {
      return { action: 'RETRY' as const, failureType: 'transient_error' as const };
    }
    const action = defaultHttpResponseAction(context.response.status);
    return action === 'SUCCESS'
      ? { action }
      : { action, failureType: defaultHttpFailureType(context.response.status) };
  }

  backoffTime(context: DeclarativeCustomErrorHandlerContext): number | undefined {
    const response = context.response;
    if (response === undefined || response.status !== 429) return undefined;

    const retryAfter = response.headers.get('retry-after');
    if (retryAfter !== null) {
      const seconds = Number(retryAfter);
      if (Number.isFinite(seconds) && seconds >= 0) return seconds;
      const retryAt = Date.parse(retryAfter);
      if (Number.isFinite(retryAt)) return Math.max(0, (retryAt - Date.now()) / 1_000);
    }

    const reset = response.headers.get('x-ratelimit-reset');
    if (reset === null || reset.trim().length === 0) return undefined;
    const resetAt = Number(reset);
    if (Number.isSafeInteger(resetAt) && resetAt >= 0) {
      return Math.max(0, resetAt - Date.now() / 1_000);
    }
    return undefined;
  }
}

