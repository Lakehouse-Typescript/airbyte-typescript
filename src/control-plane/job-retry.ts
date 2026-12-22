import type { JobRetryState } from './types.js';

export const workerStoppedMessage = 'The worker stopped before the attempt completed';
export const workerOwnershipLostMessage = 'The worker lost ownership before the attempt completed';

export function nextJobRetryState(current: JobRetryState, partial: boolean): JobRetryState {
  return partial
    ? { ...current, partialFailures: current.partialFailures + 1, successiveCompleteFailures: 0 }
    : { ...current, completeFailures: current.completeFailures + 1,
      successiveCompleteFailures: current.successiveCompleteFailures + 1 };
}
